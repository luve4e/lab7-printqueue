// helper.cpp — PrinterSimulator (варіант 3, PrintQueue). Студент 3.
// Запускається сервером через fork() + execl("./helper") (див. helper_link.cpp).
// stdin  = кінець читання каналу command (сервер -> helper), після dup2.
// stdout = кінець запису каналу reply   (helper -> сервер), після dup2.
// stderr = діагностика; у stdout пишемо ТІЛЬКИ протокольні рядки.
//
// Внутрішній протокол (ASCII, поля через ';', кінець рядка LF):
//   сервер -> helper: PROBE;token | PRINT;slot;job_id;pages | END
//   helper -> сервер: ACK;token  | STARTED;job_id;slot;pid  | DONE;job_id;slot
// slot = 1 (принтер P1) або 2 (принтер P2).
//
// Два потоки-принтери P1 і P2, у кожного своя черга.
// Друк = 200 мс на сторінку реальним очікуванням (condition_variable::wait_until),
// а не busy-wait: потік спить і не витрачає CPU.
// Завершення: команда END або EOF на stdin (сервер закрив канал / помер).
//
// Результати:
//   print.csv   — по рядку на кожне завдання (job_id,printer,helper_pid,pages,model_ms,start,end,
//                 actual_ms,state); перезаписується при кожному запуску helper;
//   journal.csv — спільний журнал (роль "helper"): STARTUP, PRINT_START, PRINT_END, END/EOF, EXIT.
//   Шлях журналу сервер передає через змінну середовища LAB7_JOURNAL; print.csv лежить
//   у тому самому каталозі.

#include <fcntl.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "logger.h"

namespace {

constexpr size_t kMaxLine   = 512;  // максимальна довжина внутрішнього рядка
constexpr int    kMsPerPage = 200;  // модельний час друку однієї сторінки
constexpr int    kMaxPages  = 100;  // pages 1..100 (як у варіанті 3)

std::atomic<bool> g_stop{false};    // спільний прапорець завершення
std::mutex g_out_mu;                // один mutex запису в stdout: рядки від
                                    // P1, P2 і головного потоку не перемішаються

struct Job {
    std::string id;
    std::string slot;   // повертаємо серверу рівно в тому вигляді, як отримали
    int pages = 0;
};

struct Printer {
    std::string name;              // "P1" або "P2"
    std::deque<Job> queue;
    std::mutex mu;
    std::condition_variable cv;
    std::thread th;
};

Printer g_printers[2];

void log_err(const std::string& msg) {
    // stderr не буферизований; сервер його не читає як протокол
    std::fprintf(stderr, "[helper %d] %s\n", (int)getpid(), msg.c_str());
}

// Повний запис: write() може записати менше, ніж просили, або перерватися сигналом.
bool write_all(int fd, const char* p, size_t n) {
    while (n > 0) {
        ssize_t w = ::write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR) continue;   // перервано сигналом: повторити
            return false;                   // EPIPE: сервер закрив канал reply
        }
        p += w;
        n -= static_cast<size_t>(w);
    }
    return true;
}

// ---------------------------------------------------------------- print.csv
std::mutex g_csv_mu;
int g_csv_fd = -1;

std::string now_str() {
    timeval tv{};
    gettimeofday(&tv, nullptr);
    tm t{};
    localtime_r(&tv.tv_sec, &t);
    char buf[96];
    std::snprintf(buf, sizeof buf, "%04d-%02d-%02d %02d:%02d:%02d.%03ld", t.tm_year + 1900,
                  t.tm_mon + 1, t.tm_mday, t.tm_hour, t.tm_min, t.tm_sec,
                  static_cast<long>(tv.tv_usec / 1000));
    return buf;
}

void csv_open(const std::string& path) {
    // O_TRUNC: кожен запуск helper починає print.csv з чистого аркуша (один сеанс = один файл)
    g_csv_fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (g_csv_fd < 0) { log_err("cannot open " + path + ": " + std::strerror(errno)); return; }
    static const char kHeader[] =
        "job_id,printer,helper_pid,pages,model_ms,start,end,actual_ms,state\n";
    write_all(g_csv_fd, kHeader, sizeof(kHeader) - 1);
}

void csv_row(const Job& j, const std::string& printer, const std::string& start,
             const std::string& end, long actual_ms, const char* state) {
    std::lock_guard<std::mutex> lk(g_csv_mu);
    if (g_csv_fd < 0) return;
    std::string line = j.id + "," + printer + "," + std::to_string(getpid()) + "," +
                       std::to_string(j.pages) + "," + std::to_string(j.pages * kMsPerPage) + "," +
                       start + "," + end + "," + std::to_string(actual_ms) + "," + state + "\n";
    write_all(g_csv_fd, line.data(), line.size());
}

// ---------------------------------------------------------------- протокол
void request_stop() {
    g_stop = true;
    // Будимо обидва принтери; блокуємо їхні mutex, щоб не загубити notify
    for (auto& p : g_printers) {
        std::lock_guard<std::mutex> lk(p.mu);
        p.cv.notify_all();
    }
}

// Надіслати один протокольний рядок серверу (thread-safe).
bool send_line(const std::string& s) {
    std::string line = s + "\n";
    bool ok;
    {
        std::lock_guard<std::mutex> lk(g_out_mu);
        ok = write_all(STDOUT_FILENO, line.data(), line.size());
    }
    if (!ok) {
        log_err(std::string("write to server failed: ") + std::strerror(errno));
        logx::log("-", "-", "PIPE_WRITE", std::string("FAIL: ") + std::strerror(errno));
        request_stop();   // сервера немає: далі працювати немає сенсу
    }
    return ok;
}

std::vector<std::string> split(const std::string& s, char sep) {
    std::vector<std::string> out;
    std::string cur;
    for (char c : s) {
        if (c == sep) { out.push_back(cur); cur.clear(); }
        else cur += c;
    }
    out.push_back(cur);
    return out;
}

// "1" або "P1" -> 0 (принтер P1); "2" або "P2" -> 1 (принтер P2); інакше -1.
int slot_index(const std::string& slot) {
    if (slot == "1" || slot == "P1") return 0;
    if (slot == "2" || slot == "P2") return 1;
    return -1;
}

bool parse_pages(const std::string& s, int& out) {
    if (s.empty() || s.size() > 3) return false;
    for (char c : s) if (c < '0' || c > '9') return false;
    int v = std::atoi(s.c_str());
    if (v < 1 || v > kMaxPages) return false;
    out = v;
    return true;
}

// Потік одного віртуального принтера.
void printer_worker(Printer* p) {
    for (;;) {
        Job job;
        {
            std::unique_lock<std::mutex> lk(p->mu);
            p->cv.wait(lk, [&] { return g_stop.load() || !p->queue.empty(); });
            if (g_stop) return;
            job = p->queue.front();
            p->queue.pop_front();
        }   // mutex відпущено ДО запису в канал (не тримаємо lock під час I/O)

        const std::string start = now_str();
        const auto t0 = std::chrono::steady_clock::now();
        logx::log("-", job.id, "PRINT_START", p->name + " pages=" + std::to_string(job.pages));
        if (!send_line("STARTED;" + job.id + ";" + job.slot + ";" + std::to_string(getpid())))
            return;

        // Реальна затримка pages*200 мс. wait_until спить у ядрі (без busy-wait)
        // і прокидається раніше тільки при g_stop.
        const auto deadline = t0 + std::chrono::milliseconds(job.pages * kMsPerPage);
        bool interrupted;
        {
            std::unique_lock<std::mutex> lk(p->mu);
            interrupted = p->cv.wait_until(lk, deadline, [] { return g_stop.load(); });
        }
        const long actual = static_cast<long>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                                  std::chrono::steady_clock::now() - t0).count());
        if (interrupted) {
            // Завершення під час друку: DONE не надсилаємо, результат невизначений.
            log_err("job " + job.id + " interrupted on " + p->name);
            logx::log("-", job.id, "PRINT_END", p->name + " INTERRUPTED");
            csv_row(job, p->name, start, now_str(), actual, "INTERRUPTED");
            return;
        }
        csv_row(job, p->name, start, now_str(), actual, "DONE");
        logx::log("-", job.id, "PRINT_END", p->name + " DONE actual_ms=" + std::to_string(actual));
        if (!send_line("DONE;" + job.id + ";" + job.slot)) return;
    }
}

// Обробка однієї команди. Повертає false, якщо треба завершитися (END).
bool handle_line(const std::string& line) {
    auto f = split(line, ';');
    const std::string& cmd = f[0];

    if (cmd == "PROBE" && f.size() == 2 && !f[1].empty()) {
        send_line("ACK;" + f[1]);   // повертаємо той самий token
        return true;
    }
    if (cmd == "PRINT" && f.size() == 4) {
        int idx = slot_index(f[1]);
        int pages = 0;
        if (idx < 0 || f[2].empty() || !parse_pages(f[3], pages)) {
            log_err("bad PRINT: " + line);
            logx::log("-", "-", "BAD_COMMAND", line);
            return true;
        }
        Printer& p = g_printers[idx];
        {
            std::lock_guard<std::mutex> lk(p.mu);
            p.queue.push_back(Job{f[2], f[1], pages});
        }
        p.cv.notify_one();
        return true;
    }
    if (cmd == "END" && f.size() == 1) {
        log_err("END received");
        logx::log("-", "-", "END", "received from server");
        return false;
    }
    log_err("unknown command: " + line);
    logx::log("-", "-", "BAD_COMMAND", line);
    return true;
}

} // namespace

int main() {
    // Якщо сервер закрив reply, write() поверне -1/EPIPE замість убивства процесу
    std::signal(SIGPIPE, SIG_IGN);

    const char* env = std::getenv("LAB7_JOURNAL");
    const std::string journal = (env && *env) ? env : "journal.csv";
    const size_t slash = journal.rfind('/');
    const std::string dir = (slash == std::string::npos) ? "" : journal.substr(0, slash + 1);
    if (!logx::init(journal, "helper")) log_err("cannot open journal " + journal);
    csv_open(dir + "print.csv");

    g_printers[0].name = "P1";
    g_printers[1].name = "P2";
    for (auto& p : g_printers) p.th = std::thread(printer_worker, &p);

    log_err("started");
    logx::log("-", "-", "STARTUP", "printers=P1,P2 ms_per_page=" + std::to_string(kMsPerPage));

    std::string buf;
    char chunk[256];
    bool discarding = false;   // пропускаємо надто довгий рядок до наступного LF
    bool running = true;

    while (running) {
        ssize_t r = ::read(STDIN_FILENO, chunk, sizeof chunk);
        if (r < 0) {
            if (errno == EINTR) continue;
            log_err(std::string("read failed: ") + std::strerror(errno));
            logx::log("-", "-", "PIPE_READ", std::string("FAIL: ") + std::strerror(errno));
            break;
        }
        if (r == 0) {              // EOF: усі кінці запису command закриті
            log_err("EOF on stdin");
            logx::log("-", "-", "EOF", "command pipe closed");
            break;
        }
        buf.append(chunk, static_cast<size_t>(r));

        // Один read() != одне повідомлення: виділяємо всі повні рядки до LF
        size_t pos;
        while ((pos = buf.find('\n')) != std::string::npos) {
            std::string line = buf.substr(0, pos);
            buf.erase(0, pos + 1);
            if (discarding) { discarding = false; continue; }
            if (!line.empty() && line.back() == '\r') line.pop_back();
            if (line.empty()) continue;
            if (!handle_line(line)) { running = false; break; }
        }
        if (buf.size() > kMaxLine) {   // немає LF занадто довго
            log_err("line too long, discarded");
            buf.clear();
            discarding = true;
        }
    }

    request_stop();
    for (auto& p : g_printers) p.th.join();
    if (g_csv_fd >= 0) ::close(g_csv_fd);
    log_err("exit");
    logx::log("-", "-", "EXIT", "normal");
    logx::close();
    return 0;
}
