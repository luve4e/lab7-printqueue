// helper_link.cpp — реалізація helper_link.h: зв'язок сервера з помічником (PrinterSimulator)
// через ДВА АНОНІМНІ КАНАЛИ (транспорт №2). Студент 3.
//
//   command: сервер --(command[1])--> [ядро] --(command[0] = stdin helper)--> helper
//   reply:   helper --(reply[1] = stdout helper)--> [ядро] --(reply[0])--> сервер
//
// Розподіл кінців після fork (Таблиця 4 методички):
//   кінець       | сервер (батько)        | helper (дитина)
//   command[0]   | закрити                | dup2 -> STDIN_FILENO, потім закрити
//   command[1]   | залишити (запис)       | закрити
//   reply[0]     | залишити (читання)     | закрити
//   reply[1]     | закрити                | dup2 -> STDOUT_FILENO, потім закрити
// Якщо сервер не закриє свою копію reply[1], він НІКОЛИ не побачить EOF після смерті helper
// (канал вважається відкритим на запис, поки живий хоч один дескриптор запису).
//
// Потоки:
//   * потік-читач (reader_loop) — ЄДИНИЙ, хто читає reply[0]: розбирає ACK / STARTED / DONE,
//     викликає колбеки сервера; при EOF/помилці фіксує смерть helper і забирає його waitpid().
//   * write_mu — один писач у command[1] у кожну мить (рядки PROBE/PRINT/END не перемішуються).
//   * probe_mu — серіалізує PROBE: у каналі одночасно не більше одного незавершеного PROBE.
//   * st_mu + cv — очікування ACK потоком клієнта (з тайм-аутом, без busy-wait).

#include "helper_link.h"

#include <fcntl.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "logger.h"

namespace {

constexpr size_t kMaxLine = 512;          // максимальний рядок внутрішнього протоколу
constexpr int kExitWaitMs = 3000;         // скільки чекати завершення helper після END

std::vector<std::string> split(const std::string& s, char d) {
    std::vector<std::string> out;
    std::string cur;
    for (char c : s) {
        if (c == d) { out.push_back(cur); cur.clear(); }
        else cur += c;
    }
    out.push_back(cur);
    return out;
}

bool parse_long(const std::string& s, long& out) {
    if (s.empty() || s.size() > 18) return false;
    for (char c : s)
        if (c < '0' || c > '9') return false;
    out = std::strtol(s.c_str(), nullptr, 10);
    return true;
}

void close_fd(int& fd) {
    if (fd >= 0) { ::close(fd); fd = -1; }
}

}  // namespace

struct HelperLink::Impl {
    HelperEvents ev;
    pid_t pid = -1;
    int cmd_w = -1;     // command[1]: сервер пише команди
    int rep_r = -1;     // reply[0]:   сервер читає відповіді
    std::thread reader;

    std::mutex write_mu;           // один писач у command[1]
    std::timed_mutex probe_mu;     // один незавершений PROBE
    std::mutex st_mu;              // стан нижче
    std::condition_variable cv;
    std::string wait_token;        // token PROBE, на який зараз чекаємо ACK
    bool ack_got = false;
    bool exited = false;           // helper завершився і його забрано waitpid()

    std::atomic<bool> alive{false};
    std::atomic<bool> stopping{false};   // shutdown(): смерть helper очікувана, on_dead не кличемо
    std::atomic<bool> shut_done{false};

    // Записати один рядок у command[1] повністю (часткові write, EINTR).
    // SIGPIPE сервер ігнорує (signal(SIGPIPE, SIG_IGN) у main), тому при смерті helper
    // write() поверне -1 з errno == EPIPE, а не вб'є сервер.
    bool write_line(const std::string& s) {
        std::string line = s + "\n";
        std::lock_guard<std::mutex> lk(write_mu);
        if (cmd_w < 0) return false;
        const char* p = line.data();
        size_t n = line.size();
        while (n > 0) {
            ssize_t w = ::write(cmd_w, p, n);
            if (w < 0) {
                if (errno == EINTR) continue;
                int e = errno;
                logx::log("-", "HELPER", "PIPE_WRITE",
                          std::string("FAIL: ") + std::strerror(e) + (e == EPIPE ? " (EPIPE)" : ""));
                mark_dead();
                return false;
            }
            p += w;
            n -= static_cast<size_t>(w);
        }
        return true;
    }

    // Позначити канал недоступним і розбудити всіх, хто чекає ACK.
    void mark_dead() {
        alive = false;
        std::lock_guard<std::mutex> lk(st_mu);
        cv.notify_all();
    }

    void handle_line(const std::string& line) {
        const std::vector<std::string> f = split(line, ';');
        if (f[0] == "ACK" && f.size() == 2) {
            std::lock_guard<std::mutex> lk(st_mu);
            if (!wait_token.empty() && f[1] == wait_token) {
                ack_got = true;
                cv.notify_all();
            }
            // ACK без очікувача (запізнілий після тайм-ауту) просто ігнорується.
            return;
        }
        long slot = 0, hpid = 0;
        if (f[0] == "STARTED" && f.size() == 4 && parse_long(f[2], slot) && parse_long(f[3], hpid)) {
            if (ev.on_started) ev.on_started(f[1], static_cast<int>(slot), hpid);
            return;
        }
        if (f[0] == "DONE" && f.size() == 3 && parse_long(f[2], slot)) {
            if (ev.on_done) ev.on_done(f[1], static_cast<int>(slot));
            return;
        }
        logx::log("-", "HELPER", "PIPE_PROTO", "unexpected line from helper: " + line);
    }

    // Потік-читач: накопичує байти до LF (один read() != одне повідомлення).
    void reader_loop() {
        std::string buf, reason;
        char chunk[512];
        bool discarding = false;
        for (;;) {
            ssize_t n = ::read(rep_r, chunk, sizeof chunk);
            if (n < 0) {
                if (errno == EINTR) continue;
                reason = std::string("read error: ") + std::strerror(errno);
                break;
            }
            if (n == 0) {  // EOF: helper закрив stdout (завершився або вбитий)
                reason = "EOF on reply pipe";
                break;
            }
            buf.append(chunk, static_cast<size_t>(n));
            size_t pos;
            while ((pos = buf.find('\n')) != std::string::npos) {
                std::string line = buf.substr(0, pos);
                buf.erase(0, pos + 1);
                if (discarding) { discarding = false; continue; }
                if (!line.empty() && line.back() == '\r') line.pop_back();
                if (!line.empty()) handle_line(line);
            }
            if (buf.size() > kMaxLine) { buf.clear(); discarding = true; }
        }

        mark_dead();

        // Забираємо статус завершеного нащадка, щоб не залишився зомбі (і після T6 теж).
        int status = 0;
        pid_t r;
        do { r = ::waitpid(pid, &status, 0); } while (r < 0 && errno == EINTR);
        std::string how = "waitpid failed";
        if (r == pid) {
            if (WIFEXITED(status)) how = "exit=" + std::to_string(WEXITSTATUS(status));
            else if (WIFSIGNALED(status)) how = "signal=" + std::to_string(WTERMSIG(status));
        }
        logx::log("-", "HELPER", "HELPER_EXIT", "pid=" + std::to_string(pid) + " " + how);
        {
            std::lock_guard<std::mutex> lk(st_mu);
            exited = true;
            cv.notify_all();
        }

        // Неочікувана смерть (не з shutdown) — повідомляємо сервер.
        if (!stopping && ev.on_dead) ev.on_dead(reason + ", " + how);
    }
};

HelperLink::HelperLink() : impl_(new Impl) {}

HelperLink::~HelperLink() { shutdown(); }

bool HelperLink::start(const std::string& helper_path, const HelperEvents& events) {
    Impl& m = *impl_;
    if (m.pid > 0) return false;  // уже запущено
    m.ev = events;

    // Перевіряємо наперед, щоб помилка шляху була видна одразу, а не лише як EOF.
    if (::access(helper_path.c_str(), X_OK) != 0) {
        logx::log("-", "HELPER", "HELPER_START", "FAIL: " + helper_path + ": " + std::strerror(errno));
        return false;
    }

    // O_CLOEXEC: жоден з чотирьох дескрипторів не "просочиться" через exec у helper
    // (у helper потраплять лише копії, які dup2 зробить на 0 і 1 — вони без FD_CLOEXEC).
    int cmd[2], rep[2];
    if (::pipe2(cmd, O_CLOEXEC) != 0) {
        logx::log("-", "HELPER", "HELPER_START", std::string("FAIL pipe2: ") + std::strerror(errno));
        return false;
    }
    if (::pipe2(rep, O_CLOEXEC) != 0) {
        logx::log("-", "HELPER", "HELPER_START", std::string("FAIL pipe2: ") + std::strerror(errno));
        ::close(cmd[0]); ::close(cmd[1]);
        return false;
    }

    pid_t pid = ::fork();
    if (pid < 0) {
        logx::log("-", "HELPER", "HELPER_START", std::string("FAIL fork: ") + std::strerror(errno));
        ::close(cmd[0]); ::close(cmd[1]); ::close(rep[0]); ::close(rep[1]);
        return false;
    }

    if (pid == 0) {
        // ---- дитина: лише async-signal-safe виклики до exec ----
        if (::dup2(cmd[0], STDIN_FILENO) == -1 || ::dup2(rep[1], STDOUT_FILENO) == -1) _exit(126);
        ::close(cmd[0]); ::close(cmd[1]);
        ::close(rep[0]); ::close(rep[1]);
        // stderr (2) лишається спільним із сервером — це канал діагностики, не протоколу.
        ::execl(helper_path.c_str(), "helper", static_cast<char*>(nullptr));
        _exit(127);  // exec повертається лише при помилці
    }

    // ---- батько: залишаємо command[1] (запис) і reply[0] (читання) ----
    ::close(cmd[0]);
    ::close(rep[1]);
    m.pid = pid;
    m.cmd_w = cmd[1];
    m.rep_r = rep[0];
    m.alive = true;
    m.reader = std::thread([&m] { m.reader_loop(); });
    logx::log("-", "HELPER", "HELPER_START", "pid=" + std::to_string(pid) + " path=" + helper_path);
    return true;
}

ProbeResult HelperLink::probe(const std::string& token, int timeout_ms) {
    Impl& m = *impl_;
    if (!m.alive) return ProbeResult::DEAD;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

    // Черга PROBE: чекаємо своєї черги не довше за власний дедлайн.
    std::unique_lock<std::timed_mutex> turn(m.probe_mu, std::defer_lock);
    if (!turn.try_lock_until(deadline)) return m.alive ? ProbeResult::TIMEOUT : ProbeResult::DEAD;

    {
        std::lock_guard<std::mutex> lk(m.st_mu);
        m.wait_token = token;
        m.ack_got = false;
    }
    if (!m.write_line("PROBE;" + token)) {
        std::lock_guard<std::mutex> lk(m.st_mu);
        m.wait_token.clear();
        return ProbeResult::DEAD;
    }

    std::unique_lock<std::mutex> lk(m.st_mu);
    m.cv.wait_until(lk, deadline, [&] { return m.ack_got || !m.alive; });
    ProbeResult res = m.ack_got ? ProbeResult::OK : (m.alive ? ProbeResult::TIMEOUT : ProbeResult::DEAD);
    m.wait_token.clear();
    m.ack_got = false;
    if (res == ProbeResult::TIMEOUT)
        logx::log("-", "HELPER", "PROBE_TIMEOUT", "token=" + token + " no ACK in " +
                                                   std::to_string(timeout_ms) + " ms");
    return res;
}

bool HelperLink::print(const std::string& job, int slot, int pages) {
    Impl& m = *impl_;
    if (!m.alive) return false;
    // Не чекаємо ні потоку-читача, ні завершення друку: STARTED/DONE прийдуть колбеками.
    return m.write_line("PRINT;" + std::to_string(slot) + ";" + job + ";" + std::to_string(pages));
}

bool HelperLink::alive() const { return impl_->alive; }

pid_t HelperLink::pid() const { return impl_->pid; }

void HelperLink::shutdown() {
    Impl& m = *impl_;
    if (m.shut_done.exchange(true)) return;  // ідемпотентно
    if (m.pid <= 0) return;                  // start() не був успішним
    m.stopping = true;

    // 1) END — helper завершує роботу; 2) закриваємо command[1] — helper побачить EOF,
    //    навіть якщо END не дійшов.
    if (m.alive) m.write_line("END");
    {
        std::lock_guard<std::mutex> lk(m.write_mu);
        close_fd(m.cmd_w);
    }

    // 3) Чекаємо, поки потік-читач побачить EOF і забере helper через waitpid().
    {
        std::unique_lock<std::mutex> lk(m.st_mu);
        if (!m.cv.wait_for(lk, std::chrono::milliseconds(kExitWaitMs), [&] { return m.exited; })) {
            // helper завис: примусово завершуємо ВЛАСНИЙ дочірній процес
            logx::log("-", "HELPER", "HELPER_KILL", "no exit after END, SIGKILL pid=" + std::to_string(m.pid));
            ::kill(m.pid, SIGKILL);
        }
    }
    if (m.reader.joinable()) m.reader.join();
    close_fd(m.rep_r);
}
