// server.cpp — Spooler (Варіант 3, PrintQueue). Студент 1.
//
// Архітектура:
//   * TCP loopback 127.0.0.1 (транспорт №1): головний потік приймає з'єднання,
//     на кожного клієнта — окремий потік (постійні сеанси).
//   * Анонімні канали (транспорт №2) до PrinterSimulator інкапсульовано в HelperLink.
//   * Spooler — єдиний власник прикладного стану (черга завдань, слоти принтерів).
//
// Синхронізація (див. також README):
//   mu_ (Spooler)   — захищає jobs_, slot_job_, started_. НІКОЛИ не тримається під час
//                     мережевого вводу-виводу, запису в канал помічника чи очікування ACK.
//   Client::wmu     — окремий mutex запису на сокет: відповіді різних потоків не перемішуються.
//   reg_mu_ (Server)— реєстр клієнтів і зайнятих client_id.
//   Вибір завдання й перехід у PRINTING — одна дія під mu_ (Spooler::dispatch).

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "helper_link.h"
#include "logger.h"
#include "protocol.h"

namespace {

// ---------------------------------------------------------------- константи / ліміти
constexpr int kDefaultPort    = 50707;
constexpr int kMaxJobs        = 20;     // ліміт таблиці завдань (черга + історія); далі ERR BUSY
constexpr int kMaxClients     = 32;     // ліміт одночасних з'єднань; далі ERR BUSY і закриття
constexpr int kNumSlots       = 2;      // віртуальні принтери P1, P2
constexpr int kProbeTimeoutMs = 10000;  // до 10 с для PROBE (розділ 13)
constexpr int kSendTimeoutSec = 5;      // політика повільного клієнта: send > 5 с => від'єднання

volatile sig_atomic_t g_stop = 0;
void on_signal(int) { g_stop = 1; }

// ---------------------------------------------------------------- метрики (T7: CPU / RAM)
long long cpu_time_ms() {  // user+kernel усіх потоків процесу
    timespec ts{};
    if (clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts) != 0) return -1;
    return static_cast<long long>(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

long rss_kb() {  // VmRSS з /proc/self/status
    std::ifstream f("/proc/self/status");
    std::string line;
    while (std::getline(f, line)) {
        if (line.compare(0, 6, "VmRSS:") == 0) return std::strtol(line.c_str() + 6, nullptr, 10);
    }
    return -1;
}

// ---------------------------------------------------------------- валідація
bool parse_int(const std::string& s, int lo, int hi, int& out) {
    if (s.empty() || s.size() > 6) return false;
    for (char ch : s)
        if (ch < '0' || ch > '9') return false;
    int v = std::atoi(s.c_str());
    if (v < lo || v > hi) return false;
    out = v;
    return true;
}

bool valid_name(const std::string& s, size_t max_len) {  // [A-Za-z0-9_-]{1,max_len}
    if (s.empty() || s.size() > max_len) return false;
    for (char ch : s) {
        bool ok = (ch >= '0' && ch <= '9') || (ch >= 'A' && ch <= 'Z') ||
                  (ch >= 'a' && ch <= 'z') || ch == '_' || ch == '-';
        if (!ok) return false;
    }
    return true;
}

bool valid_client_id(const std::string& s) {  // A, B, C або L1..L10
    if (s == "A" || s == "B" || s == "C") return true;
    int n = 0;
    return s.size() >= 2 && s[0] == 'L' && s[1] != '0' && parse_int(s.substr(1), 1, 10, n);
}

// ---------------------------------------------------------------- Spooler: прикладний стан
enum class JobState { QUEUED, PRINTING, DONE, CANCELLED };

const char* state_name(JobState s) {
    switch (s) {
        case JobState::QUEUED:    return "QUEUED";
        case JobState::PRINTING:  return "PRINTING";
        case JobState::DONE:      return "DONE";
        case JobState::CANCELLED: return "CANCELLED";
    }
    return "?";
}

struct Job {
    std::string id;
    int pages = 0;
    char prio = 'L';        // 'H' або 'L'
    std::string owner;      // client_id, що подав завдання
    JobState state = JobState::QUEUED;
    int slot = 0;           // 1..kNumSlots, коли PRINTING
    unsigned long seq = 0;  // порядок подання (FIFO в межах пріоритету)
};

class Spooler {
public:
    explicit Spooler(HelperLink& helper) : helper_(helper) {}

    bool helper_ok() const { return !helper_dead_.load(); }

    // Усі методи, що змінюють стан, повертають "" при успіху або код помилки.
    std::string submit(const std::string& owner, const std::string& id, int pages, char prio) {
        if (helper_dead_) return "HELPER_ERROR";
        bool run;
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (find(id)) return "DUPLICATE";
            if (static_cast<int>(jobs_.size()) >= kMaxJobs) return "BUSY";
            Job j;
            j.id = id; j.pages = pages; j.prio = prio; j.owner = owner; j.seq = next_seq_++;
            jobs_.push_back(j);
            logx::log(owner, "-", "ENQUEUE",
                      id + " pages=" + std::to_string(pages) + " prio=" + std::string(1, prio));
            run = started_;
        }
        if (run) dispatch();
        return "";
    }

    std::string cancel(const std::string& who, const std::string& id) {
        std::lock_guard<std::mutex> lk(mu_);
        Job* j = find(id);
        if (!j) return "NOT_FOUND";
        if (j->owner != who) return "CONFLICT";             // лише власник
        if (j->state != JobState::QUEUED) return "BAD_STATE";  // лише QUEUED
        j->state = JobState::CANCELLED;
        logx::log(who, "-", "CANCEL", id);
        return "";
    }

    std::string start(const std::string& who) {
        if (helper_dead_) return "HELPER_ERROR";
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (!started_) logx::log(who, "-", "START", "dispatcher running");
            started_ = true;
        }
        dispatch();
        return "";
    }

    std::vector<std::string> list() const {
        std::lock_guard<std::mutex> lk(mu_);
        std::string items;
        for (const Job& j : jobs_) {
            if (!items.empty()) items += ',';
            items += j.id + ":" + state_name(j.state) + ":" +
                     (j.state == JobState::PRINTING ? "P" + std::to_string(j.slot) : "-");
        }
        if (items.empty()) items = "-";
        return {started_ ? "RUNNING" : "PAUSED", items};
    }

    // --- події від помічника (викликаються з потоку-читача HelperLink) ---
    void on_started(const std::string& job, int slot, long helper_pid) {
        logx::log("-", "STARTED", "PRINT_STARTED",
                  job + " P" + std::to_string(slot) + " helper_pid=" + std::to_string(helper_pid));
    }

    void on_done(const std::string& job, int slot) {
        {
            std::lock_guard<std::mutex> lk(mu_);
            Job* j = find(job);
            if (j && j->state == JobState::PRINTING) j->state = JobState::DONE;
            if (slot >= 1 && slot <= kNumSlots && slot_job_[slot] == job) slot_job_[slot].clear();
            logx::log("-", "DONE", "PRINT_DONE", job + " P" + std::to_string(slot));
        }
        dispatch();  // звільнений принтер — беремо наступне завдання
    }

    void on_helper_dead(const std::string& reason) {
        std::lock_guard<std::mutex> lk(mu_);
        if (helper_dead_.exchange(true)) return;  // ідемпотентно
        std::string lost;
        for (const Job& j : jobs_)
            if (j.state == JobState::PRINTING) lost += (lost.empty() ? "" : ",") + j.id;
        // Політика: сервер залишається працювати; залежні операції (PROBE/SUBMIT/START) дають
        // ERR HELPER_ERROR; безпечні (LIST/CANCEL QUEUED/METRICS/QUIT) працюють.
        // Результат завдань, що друкувалися, НЕВИЗНАЧЕНИЙ (не видаємо за успішний).
        logx::log("-", "HELPER_DEAD", "HELPER_DEAD",
                  reason + " undefined_jobs=" + (lost.empty() ? "-" : lost));
    }

private:
    Job* find(const std::string& id) {
        for (Job& j : jobs_)
            if (j.id == id) return &j;
        return nullptr;
    }

    // Призначає вільним принтерам найпріоритетніші QUEUED-завдання.
    // КРИТИЧНА ДІЯ: вибір завдання + перехід у PRINTING + займання слота виконуються
    // під одним lock — два потоки не можуть призначити одне завдання двічі.
    // Надсилання PRINT у канал — ПІСЛЯ відпускання mu_.
    void dispatch() {
        struct Cmd { std::string id; int slot; int pages; };
        std::vector<Cmd> cmds;
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (!started_ || helper_dead_) return;
            for (;;) {
                int slot = 0;
                for (int s = 1; s <= kNumSlots; ++s)
                    if (slot_job_[s].empty()) { slot = s; break; }
                if (slot == 0) break;  // усі принтери зайняті

                Job* best = nullptr;   // H перед L, у межах пріоритету — FIFO за seq
                for (Job& j : jobs_) {
                    if (j.state != JobState::QUEUED) continue;
                    if (!best || j.prio < best->prio ||
                        (j.prio == best->prio && j.seq < best->seq))
                        best = &j;          // 'H' < 'L' у ASCII
                }
                if (!best) break;

                best->state = JobState::PRINTING;
                best->slot = slot;
                slot_job_[slot] = best->id;
                // Журналюємо порядок призначення саме тут, під lock (детермінований порядок).
                logx::log(best->owner, "-", "ASSIGN", best->id + "->P" + std::to_string(slot));
                cmds.push_back({best->id, slot, best->pages});
            }
        }
        for (const Cmd& c : cmds) {
            if (!helper_.print(c.id, c.slot, c.pages)) {
                logx::log("-", "-", "PRINT_SEND", "FAIL job=" + c.id);
                on_helper_dead("write to helper failed");
                break;
            }
        }
    }

    HelperLink& helper_;
    mutable std::mutex mu_;
    std::vector<Job> jobs_;
    std::string slot_job_[kNumSlots + 1];  // індекс 1..kNumSlots; порожній рядок = вільний
    bool started_ = false;                 // диспетчер спочатку призупинений до START
    std::atomic<bool> helper_dead_{false};
    unsigned long next_seq_ = 1;
};

// ---------------------------------------------------------------- Server: клієнтські сеанси
struct Client {
    int fd = -1;
    std::string peer;
    std::string id;        // після HELLO
    bool hello = false;
    std::set<long long> used_ids;  // request_id унікальні в межах з'єднання
    std::mutex wmu;                // mutex запису на сокет
    std::atomic<bool> dead{false};
};

struct Reply {
    std::string frame;
    std::string result;  // для журналу
};

Reply ok(long long id, const std::vector<std::string>& data = {}) {
    return {proto::make_ok(id, data), "OK"};
}
Reply fail(long long id, const char* code) {
    return {proto::make_err(id, code), std::string("ERR:") + code};
}

class Server {
public:
    Server(Spooler& sp, HelperLink& hl) : spooler_(sp), helper_(hl) {}

    bool listen_on(int port) {
        lfd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);  // CLOEXEC: helper не успадкує
        if (lfd_ < 0) { perror("socket"); return false; }
        int one = 1;
        setsockopt(lfd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(port));
        if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {  // тільки loopback
            fprintf(stderr, "inet_pton failed\n");
            return false;
        }
        if (bind(lfd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) { perror("bind"); return false; }
        if (listen(lfd_, 16) != 0) { perror("listen"); return false; }
        return true;
    }

    void run() {  // цикл accept, поки не надійде SIGINT/SIGTERM
        while (!g_stop) {
            pollfd pf{lfd_, POLLIN, 0};
            int r = poll(&pf, 1, 200);  // таймаут, щоб перевіряти g_stop
            if (r < 0) { if (errno == EINTR) continue; perror("poll"); break; }
            if (r == 0) continue;
            int fd = accept4(lfd_, nullptr, nullptr, SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EINTR || errno == EAGAIN || errno == ECONNABORTED) continue;
                perror("accept");
                continue;
            }
            admit(fd);
        }
    }

    void shutdown_all() {
        if (lfd_ >= 0) { ::close(lfd_); lfd_ = -1; }
        std::unique_lock<std::mutex> lk(reg_mu_);
        for (auto& kv : clients_) ::shutdown(kv.first, SHUT_RDWR);  // будимо потоки з recv
        cv_.wait_for(lk, std::chrono::seconds(5), [&] { return clients_.empty(); });
    }

private:
    void admit(int fd) {
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));  // малі кадри без затримки
        timeval tv{kSendTimeoutSec, 0};
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));      // політика повільного клієнта

        auto c = std::make_shared<Client>();
        c->fd = fd;
        {
            std::lock_guard<std::mutex> lk(reg_mu_);
            if (static_cast<int>(clients_.size()) >= kMaxClients) {
                std::string f = proto::make_err(0, "BUSY");
                proto::send_all(fd, f);
                ::close(fd);
                logx::log("-", "0", "ACCEPT", "ERR:BUSY (too many clients)");
                return;
            }
            clients_[fd] = c;
        }
        std::thread([this, c] { session(c); }).detach();
    }

    bool send_frame(Client& c, const std::string& frame) {
        std::lock_guard<std::mutex> lk(c.wmu);  // один писач на сокет в кожну мить
        if (c.dead) return false;
        if (!proto::send_all(c.fd, frame)) {
            c.dead = true;
            ::shutdown(c.fd, SHUT_RDWR);  // розбудити читача; сеанс завершиться
            logx::log(c.hello ? c.id : "-", "-", "SEND", "FAIL: client slow/broken, disconnected");
            return false;
        }
        return true;
    }

    void session(std::shared_ptr<Client> c) {
        logx::log("-", "-", "CONNECT", "fd=" + std::to_string(c->fd));
        proto::LineReader reader(c->fd, proto::MAX_REQUEST_BYTES);
        std::string line;
        bool quit = false;

        while (!quit && !g_stop && !c->dead) {
            auto r = reader.read_line(line);
            if (r == proto::LineReader::Result::CLOSED) {
                logx::log(label(*c), "-", "DISCONNECT", "EOF without QUIT");
                break;
            }
            if (r == proto::LineReader::Result::ERROR) {
                logx::log(label(*c), "-", "DISCONNECT", std::string("recv error: ") + strerror(errno));
                break;
            }
            if (r == proto::LineReader::Result::TOO_LONG) {
                logx::log(label(*c), "-", "REQUEST", "ERR:BAD_REQUEST (frame > 512 bytes)");
                if (!send_frame(*c, proto::make_err(0, "BAD_REQUEST"))) break;
                continue;
            }

            proto::Request rq;
            if (!proto::parse_request(line, rq)) {
                logx::log(label(*c), std::to_string(rq.id), "REQUEST", "ERR:BAD_REQUEST (syntax)");
                if (!send_frame(*c, proto::make_err(rq.id, "BAD_REQUEST"))) break;
                continue;
            }

            // Обробка запиту; mutex стану тут НЕ тримається (лише всередині Spooler).
            Reply rep = execute(*c, rq, quit);
            logx::log(label(*c), std::to_string(rq.id), rq.op, rep.result);
            if (!send_frame(*c, rep.frame)) break;
        }

        // Звільнення ресурсів сеансу: client_id, запис у реєстрі, сокет.
        {
            std::lock_guard<std::mutex> lk(reg_mu_);
            if (c->hello) active_ids_.erase(c->id);
            clients_.erase(c->fd);
            cv_.notify_all();
        }
        logx::log(label(*c), "-", "SESSION_END", "resources released");
        ::close(c->fd);
    }

    static std::string label(const Client& c) { return c.hello ? c.id : "-"; }

    Reply execute(Client& c, const proto::Request& rq, bool& quit) {
        const long long id = rq.id;
        const std::string& op = rq.op;
        const auto& a = rq.args;

        if (!c.used_ids.insert(id).second) return fail(id, "DUPLICATE");  // повтор request_id

        if (op == "QUIT") {
            if (!a.empty()) return fail(id, "BAD_REQUEST");
            quit = true;  // підтвердити й закрити
            return ok(id);
        }

        if (!c.hello) {  // до HELLO дозволено лише HELLO
            if (op != "HELLO") return fail(id, "BAD_STATE");
            if (!a.empty() || !valid_client_id(rq.client_id)) return fail(id, "BAD_REQUEST");
            std::lock_guard<std::mutex> lk(reg_mu_);
            if (!active_ids_.insert(rq.client_id).second) return fail(id, "DUPLICATE");  // ID зайнятий
            c.id = rq.client_id;
            c.hello = true;
            return ok(id, {std::to_string(getpid())});  // повертаємо PID сервера (для T1)
        }

        if (rq.client_id != c.id) return fail(id, "BAD_REQUEST");  // client_id має збігатися з HELLO
        if (op == "HELLO") return fail(id, "BAD_STATE");

        if (op == "PROBE") {
            if (a.size() != 1 || !valid_name(a[0], 32)) return fail(id, "BAD_REQUEST");
            if (!spooler_.helper_ok()) return fail(id, "HELPER_ERROR");
            // probe() внутрішньо серіалізує обмін із помічником; наш mutex стану тут не тримається.
            ProbeResult pr = helper_.probe(a[0], kProbeTimeoutMs);
            if (pr != ProbeResult::OK) {
                if (pr == ProbeResult::DEAD) spooler_.on_helper_dead("probe: helper dead");
                return fail(id, "HELPER_ERROR");
            }
            return ok(id, {a[0]});
        }

        if (op == "SUBMIT") {
            int pages = 0;
            if (a.size() != 3 || !valid_name(a[0], 16) || !parse_int(a[1], 1, 100, pages) ||
                (a[2] != "H" && a[2] != "L"))
                return fail(id, "BAD_REQUEST");
            std::string e = spooler_.submit(c.id, a[0], pages, a[2][0]);
            if (!e.empty()) return fail(id, e.c_str());
            return ok(id, {"QUEUED"});  // відповідаємо про прийняття, не чекаючи друку
        }

        if (op == "CANCEL") {
            if (a.size() != 1 || !valid_name(a[0], 16)) return fail(id, "BAD_REQUEST");
            std::string e = spooler_.cancel(c.id, a[0]);
            if (!e.empty()) return fail(id, e.c_str());
            return ok(id, {"CANCELLED"});
        }

        if (op == "START") {
            if (!a.empty()) return fail(id, "BAD_REQUEST");
            std::string e = spooler_.start(c.id);
            if (!e.empty()) return fail(id, e.c_str());
            return ok(id, {"RUNNING"});
        }

        if (op == "LIST") {
            if (!a.empty()) return fail(id, "BAD_REQUEST");
            return ok(id, spooler_.list());  // не чекає завершення друку
        }

        if (op == "METRICS") {  // діагностика для T7: cpu_ms (user+kernel), rss_kb (VmRSS)
            if (!a.empty()) return fail(id, "BAD_REQUEST");
            return ok(id, {std::to_string(cpu_time_ms()), std::to_string(rss_kb())});
        }

        return fail(id, "UNKNOWN_OP");
    }

    Spooler& spooler_;
    HelperLink& helper_;
    int lfd_ = -1;
    std::mutex reg_mu_;
    std::condition_variable cv_;
    std::map<int, std::shared_ptr<Client>> clients_;
    std::set<std::string> active_ids_;
};

}  // namespace

// ---------------------------------------------------------------- main
int main(int argc, char** argv) {
    int port = kDefaultPort;
    std::string helper_path = "./helper";
    std::string journal_path = "journal.csv";

    for (int i = 1; i < argc; ++i) {
        std::string k = argv[i];
        if (k == "--port" && i + 1 < argc) {
            if (!parse_int(argv[++i], 1024, 65535, port)) { fprintf(stderr, "bad --port\n"); return 2; }
        } else if (k == "--helper" && i + 1 < argc) {
            helper_path = argv[++i];
        } else if (k == "--journal" && i + 1 < argc) {
            journal_path = argv[++i];
        } else {
            fprintf(stderr, "usage: %s [--port N] [--helper PATH] [--journal FILE]\n", argv[0]);
            return 2;
        }
    }

    // SIGPIPE ігноруємо: розрив сокета/каналу дає EPIPE, який обробляємо кодом.
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa{};
    sa.sa_handler = on_signal;  // без SA_RESTART: poll() переривається й ми бачимо g_stop
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    if (!logx::init(journal_path, "server")) { fprintf(stderr, "cannot open journal %s\n", journal_path.c_str()); return 1; }

    HelperLink helper;
    Spooler spooler(helper);
    Server server(spooler, helper);

    HelperEvents ev;
    ev.on_started = [&](const std::string& j, int s, long p) { spooler.on_started(j, s, p); };
    ev.on_done    = [&](const std::string& j, int s) { spooler.on_done(j, s); };
    ev.on_dead    = [&](const std::string& r) { spooler.on_helper_dead(r); };

    // Helper запускаємо ДО створення клієнтських потоків (fork у багатопотоковому процесі небезпечний).
    if (!helper.start(helper_path, ev)) {
        fprintf(stderr, "cannot start helper '%s'\n", helper_path.c_str());
        logx::log("-", "-", "STARTUP", "ERR: helper start failed");
        logx::close();
        return 1;
    }
    if (!server.listen_on(port)) {
        helper.shutdown();
        logx::close();
        return 1;
    }

    printf("server pid=%d listening on 127.0.0.1:%d helper pid=%d\n",
           static_cast<int>(getpid()), port, static_cast<int>(helper.pid()));
    fflush(stdout);
    logx::log("-", "-", "STARTUP",
              "port=" + std::to_string(port) + " helper_pid=" + std::to_string(helper.pid()));

    server.run();

    // Контрольоване завершення: клієнти -> помічник -> журнал.
    logx::log("-", "-", "SHUTDOWN",
              "cpu_ms=" + std::to_string(cpu_time_ms()) + " rss_kb=" + std::to_string(rss_kb()));
    server.shutdown_all();
    helper.shutdown();  // END, закриття каналів, waitpid
    logx::close();
    return 0;
}
