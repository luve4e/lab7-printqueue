// client.cpp — клієнт PrintQueue (Варіант 3). Студент 2.
//
// Режими:
//   client --port 50707 --id A                      інтерактивний (команди зі stdin)
//   client --port 50707 --id A --script file.txt    скриптовий (T2, T4)
//   client --port 50707 --t7 N                      вимірювання продуктивності (T7), N = 1..10
//
// Архітектура з'єднання (клас Conn):
//   * головний потік надсилає запит і чекає відповідь (один незавершений REQ на з'єднання);
//   * ОКРЕМИЙ ПОТІК ЧИТАННЯ безперервно читає сокет через LineReader і розрізняє кадри:
//       RES  -> за request_id віддається потоку, що чекає (через condition_variable);
//       EVT  -> за типом, друкується одразу (подій у цьому варіанті немає, але структура є);
//   * очікування відповіді має скінченний тайм-аут 10 с (wait_for), а не довільний sleep.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "protocol.h"

namespace {

using Clock = std::chrono::steady_clock;  // монотонний годинник: не залежить від зміни системного часу

constexpr int kDefaultPort = 50707;
constexpr int kReplyTimeoutMs = 10000;  // тайм-аут очікування відповіді (10 с для PROBE)
constexpr int kProbesPerClient = 50;    // T7: 50 PROBE на клієнта

// ---------------------------------------------------------------- допоміжне
std::mutex g_out;  // потік читання й головний потік друкують у stdout: серіалізуємо вивід
void say(const std::string& s) {
    std::lock_guard<std::mutex> lk(g_out);
    std::cout << s << std::endl;
}

std::vector<std::string> split(const std::string& s, char d) {
    std::vector<std::string> out;
    std::string cur;
    for (char ch : s) {
        if (ch == d) { out.push_back(cur); cur.clear(); }
        else cur += ch;
    }
    out.push_back(cur);
    return out;
}

std::vector<std::string> split_ws(const std::string& s) {
    std::vector<std::string> out;
    std::istringstream is(s);
    std::string w;
    while (is >> w) out.push_back(w);
    return out;
}

std::string trim(const std::string& s) {
    size_t b = s.find_first_not_of(" \t\r\n");
    if (b == std::string::npos) return "";
    size_t e = s.find_last_not_of(" \t\r\n");
    return s.substr(b, e - b + 1);
}

std::string upper(std::string s) {
    for (char& ch : s)
        if (ch >= 'a' && ch <= 'z') ch = static_cast<char>(ch - 'a' + 'A');
    return s;
}

bool valid_client_id(const std::string& s) {  // A, B, C або L1..L10
    if (s == "A" || s == "B" || s == "C") return true;
    if (s.size() < 2 || s[0] != 'L') return false;
    for (size_t i = 1; i < s.size(); ++i)
        if (s[i] < '0' || s[i] > '9') return false;
    int n = std::atoi(s.c_str() + 1);
    return s[1] != '0' && n >= 1 && n <= 10;
}

// ---------------------------------------------------------------- результат запиту
struct Reply {
    enum class Kind {
        OK,         // RES;id;OK;...
        ERR,        // RES;id;ERR;code
        TIMEOUT,    // відповіді немає за відведений час
        CLOSED,     // з'єднання закрито (recv == 0 або помилка)
        SEND_FAIL,  // не вдалося надіслати
        LOCAL_ERR   // запит відхилено клієнтом до надсилання
    };
    Kind kind = Kind::LOCAL_ERR;
    long long id = -1;
    std::string frame;              // RES-рядок або текстовий опис помилки
    std::vector<std::string> data;  // OK: поля після OK; ERR: {код}

    bool ok() const { return kind == Kind::OK; }
    bool lost() const { return kind == Kind::CLOSED || kind == Kind::SEND_FAIL; }
};

Reply make_reply(Reply::Kind k, std::string text) {
    Reply r;
    r.kind = k;
    r.frame = std::move(text);
    return r;
}

// ---------------------------------------------------------------- з'єднання
class Conn {
public:
    explicit Conn(std::string label) : label_(std::move(label)) {}
    Conn(const Conn&) = delete;
    Conn& operator=(const Conn&) = delete;
    ~Conn() { close_conn(); }

    bool open(int port, std::string& err) {
        fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd_ < 0) { err = std::strerror(errno); return false; }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(port));
        inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);  // лише loopback
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            err = std::strerror(errno);
            ::close(fd_);
            fd_ = -1;
            return false;
        }
        int one = 1;
        setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));  // малі кадри без затримки
        reader_ = std::thread(&Conn::reader_loop, this);
        return true;
    }

    void close_conn() {
        if (fd_ < 0) return;
        closing_ = true;
        ::shutdown(fd_, SHUT_RDWR);  // будить потік читання, який чекає в recv()
        if (reader_.joinable()) reader_.join();
        ::close(fd_);
        fd_ = -1;
    }

    void expect_close() { expected_close_ = true; }  // після QUIT закриття сервером — норма
    bool closed() {
        std::lock_guard<std::mutex> lk(mu_);
        return closed_;
    }
    bool lost_unexpectedly() const { return lost_; }
    long long take_id() {
        std::lock_guard<std::mutex> lk(mu_);
        return next_id_++;
    }
    const std::string& label() const { return label_; }

    // Звичайний запит: REQ;<n>;<id>;<OP>;<args...>. n унікальні й зростають з 1.
    // chunk > 0: надіслати частинами по chunk байтів з паузою (для T4: запит частинами).
    Reply request(const std::string& op, const std::vector<std::string>& args,
                  int timeout_ms = kReplyTimeoutMs, size_t chunk = 0, int pause_ms = 0) {
        for (const std::string& a : args)
            if (a.find_first_of(";\r\n") != std::string::npos)
                return make_reply(Reply::Kind::LOCAL_ERR, "<локально: аргумент містить ; CR або LF>");
        const long long id = take_id();
        std::string text = "REQ;" + std::to_string(id) + ";" + label_ + ";" + op;
        for (const std::string& a : args) text += ";" + a;
        if (text.size() + 1 > proto::MAX_REQUEST_BYTES)  // +1 за LF
            return make_reply(Reply::Kind::LOCAL_ERR, "<локально: запит > 512 байтів із LF>");
        return exchange(text, id, timeout_ms, chunk, pause_ms);
    }

    // Сирий рядок (без обгортки REQ): для T4. Чекає ПЕРШУ RES будь-якого id.
    Reply request_text(const std::string& text, int timeout_ms = kReplyTimeoutMs) {
        return exchange(text, -1, timeout_ms, 0, 0);
    }

private:
    Reply exchange(const std::string& text, long long pending, int timeout_ms, size_t chunk,
                   int pause_ms) {
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (closed_) return make_reply(Reply::Kind::CLOSED, "<з'єднання закрито>");
            pending_ = pending;  // реєструємо очікування ДО send, щоб не втратити швидку відповідь
            have_reply_ = false;
        }
        const std::string frame = text + "\n";
        bool sent = true;
        if (chunk == 0) {
            sent = proto::send_all(fd_, frame);
        } else {
            for (size_t off = 0; off < frame.size() && sent; off += chunk) {
                sent = proto::send_all(fd_, frame.substr(off, chunk));
                if (sent && off + chunk < frame.size())
                    std::this_thread::sleep_for(std::chrono::milliseconds(pause_ms));
            }
        }
        std::unique_lock<std::mutex> lk(mu_);
        if (!sent) {
            pending_ = 0;
            return make_reply(Reply::Kind::SEND_FAIL, std::string("<send: ") + std::strerror(errno) + ">");
        }
        cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms), [&] { return have_reply_ || closed_; });
        pending_ = 0;
        if (have_reply_) return reply_;
        if (closed_) return make_reply(Reply::Kind::CLOSED, "<з'єднання закрито сервером>");
        return make_reply(Reply::Kind::TIMEOUT,
                          "<TIMEOUT: немає відповіді за " + std::to_string(timeout_ms / 1000) + " с>");
    }

    // Потік читання: безперервно виділяє рядки з потоку байтів і розносить RES / EVT.
    void reader_loop() {
        // Відповідь може бути до 4096 байтів, тому ліміт читання — MAX_RESPONSE_BYTES.
        proto::LineReader lr(fd_, proto::MAX_RESPONSE_BYTES);
        std::string line;
        std::string why;
        for (;;) {
            auto r = lr.read_line(line);
            if (r == proto::LineReader::Result::LINE) { on_line(line); continue; }
            if (r == proto::LineReader::Result::TOO_LONG) {
                say("[" + label_ + "] ! кадр від сервера довший за 4096 байтів, відкинуто");
                continue;
            }
            why = (r == proto::LineReader::Result::CLOSED)
                      ? "сервер закрив з'єднання (recv == 0)"
                      : std::string("помилка читання: ") + std::strerror(errno);
            break;
        }
        {
            std::lock_guard<std::mutex> lk(mu_);
            closed_ = true;
            if (!expected_close_ && !closing_) lost_ = true;
            cv_.notify_all();  // розбудити головний потік, що чекає відповідь
        }
        if (!expected_close_ && !closing_) say("[" + label_ + "] ! " + why + ". Завершую роботу.");
    }

    void on_line(const std::string& line) {
        const std::vector<std::string> f = split(line, ';');
        if (f[0] == "EVT") {  // подія: не відповідь на запит, розрізняємо за типом
            say("[" + label_ + "] EVT " + line);
            return;
        }
        if (f[0] == "RES" && f.size() >= 3 && (f[2] == "OK" || f[2] == "ERR")) {
            Reply r;
            r.id = std::strtoll(f[1].c_str(), nullptr, 10);
            r.frame = line;
            r.kind = (f[2] == "OK") ? Reply::Kind::OK : Reply::Kind::ERR;
            r.data.assign(f.begin() + 3, f.end());
            bool taken = false;
            {
                std::lock_guard<std::mutex> lk(mu_);
                // RES;0;... — сервер не зміг розібрати наш кадр і не знає id: теж віддаємо.
                if (pending_ != 0 && (pending_ == -1 || r.id == pending_ || r.id == 0)) {
                    reply_ = r;
                    have_reply_ = true;
                    pending_ = 0;
                    taken = true;
                    cv_.notify_all();
                }
            }
            if (!taken) say("[" + label_ + "] ! відповідь без активного запиту проігноровано: " + line);
            return;
        }
        say("[" + label_ + "] ! невідомий кадр: " + line);
    }

    std::string label_;
    int fd_ = -1;
    std::thread reader_;
    std::mutex mu_;
    std::condition_variable cv_;
    long long next_id_ = 1;
    long long pending_ = 0;  // 0 — не чекаємо; -1 — будь-яка RES; >0 — конкретний id
    bool have_reply_ = false;
    Reply reply_;
    bool closed_ = false;
    std::atomic<bool> expected_close_{false};
    std::atomic<bool> closing_{false};
    std::atomic<bool> lost_{false};
};

bool do_hello(Conn& c, std::string& pid, std::string& why) {
    Reply r = c.request("HELLO", {});
    if (r.ok() && !r.data.empty()) { pid = r.data[0]; return true; }
    why = r.frame;
    return false;
}

// ---------------------------------------------------------------- синхронізація скриптів (FIFO)
// SIGNAL/WAIT дозволяють узгодити кроки різних клієнтів за ПОДІЯМИ (отримана відповідь),
// а не за sleep. Кожне ім'я — іменований канал у каталозі --sync-dir.
bool sync_path(const std::string& dir, const std::string& name, std::string& path) {
    ::mkdir(dir.c_str(), 0777);
    path = dir + "/" + name;
    return ::mkfifo(path.c_str(), 0600) == 0 || errno == EEXIST;
}

bool sync_signal(const std::string& dir, const std::string& name, int timeout_ms = 60000) {
    std::string path;
    if (!sync_path(dir, name, path)) return false;
    const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
    while (Clock::now() < deadline) {
        int fd = ::open(path.c_str(), O_WRONLY | O_NONBLOCK | O_CLOEXEC);  // ENXIO, поки читача немає
        if (fd >= 0) {
            ssize_t n = ::write(fd, "1", 1);
            ::close(fd);
            return n == 1;
        }
        if (errno != ENXIO && errno != EINTR) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
}

bool sync_wait(const std::string& dir, const std::string& name, int timeout_ms = 60000) {
    std::string path;
    if (!sync_path(dir, name, path)) return false;
    int fd = ::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    if (fd < 0) return false;
    const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
    bool got = false;
    while (!got) {
        auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
        if (left <= 0) break;
        pollfd pf{fd, POLLIN, 0};
        int r = ::poll(&pf, 1, static_cast<int>(left));
        if (r < 0 && errno == EINTR) continue;
        if (r < 0) break;
        if (r == 0) continue;
        char ch;
        ssize_t n = ::read(fd, &ch, 1);
        if (n == 1) got = true;
        else std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ::close(fd);
    return got;
}

// ---------------------------------------------------------------- виконання команд (інтерактив / скрипт)
struct Ctx {
    explicit Ctx(Conn& c) : conn(c) {}
    Conn& conn;
    bool echo = false;  // у скриптовому режимі друкуємо кожну команду
    std::string sync_dir = "sync";
    Reply last;
    int passed = 0;
    int failed = 0;
    bool stop = false;
};

void show(Ctx& x, const Reply& r) {
    say("[" + x.conn.label() + "] < " + r.frame);
    x.last = r;
    if (r.lost()) { say("[" + x.conn.label() + "] ! з'єднання з сервером втрачено"); x.stop = true; }
}

void print_help() {
    say("Команди: PROBE token | SUBMIT id pages H|L | CANCEL id | START | LIST | METRICS | QUIT\n"
        "Тестові:  <будь-яка інша OP args> (напр. FOO -> UNKNOWN_OP)\n"
        "          RAW <рядок>          надіслати рядок як є (без REQ), чекати першу RES\n"
        "          LONG [байтів=600]    надмірно довгий запит (>512)\n"
        "          SPLIT OP args...     запит частинами по 4 байти з паузою 150 мс\n"
        "          EXPECT <текст>       перевірити, що остання відповідь містить текст\n"
        "          LIST_WAIT_DONE       повторювати LIST, доки не лишиться QUEUED/PRINTING\n"
        "          SIGNAL <ім'я> | WAIT <ім'я>   синхронізація між клієнтами\n"
        "          # коментар");
}

void exec_command(Ctx& x, const std::string& raw) {
    const std::string line = trim(raw);
    if (line.empty() || line[0] == '#') return;
    if (x.echo) say("[" + x.conn.label() + "] > " + line);

    std::istringstream is(line);
    std::string cmd;
    is >> cmd;
    std::string rest;
    std::getline(is, rest);
    rest = trim(rest);
    const std::vector<std::string> args = split_ws(rest);
    cmd = upper(cmd);

    if (cmd == "HELP") { print_help(); return; }

    if (cmd == "QUIT") {
        x.conn.expect_close();  // після OK сервер закриє з'єднання: це не помилка
        show(x, x.conn.request("QUIT", {}));
        x.stop = true;
        return;
    }
    if (cmd == "RAW") { show(x, x.conn.request_text(rest)); return; }
    if (cmd == "LONG") {
        size_t n = args.empty() ? 600 : static_cast<size_t>(std::strtoul(args[0].c_str(), nullptr, 10));
        std::string t = "REQ;" + std::to_string(x.conn.take_id()) + ";" + x.conn.label() + ";PROBE;";
        if (t.size() < n) t.append(n - t.size(), 'x');
        say("[" + x.conn.label() + "] (надсилаю " + std::to_string(t.size()) + " байтів + LF)");
        show(x, x.conn.request_text(t));
        return;
    }
    if (cmd == "SPLIT") {
        if (args.empty()) { say("SPLIT потребує OP"); return; }
        show(x, x.conn.request(upper(args[0]), std::vector<std::string>(args.begin() + 1, args.end()),
                               kReplyTimeoutMs, 4, 150));
        return;
    }
    if (cmd == "SIGNAL" || cmd == "WAIT") {
        if (args.size() != 1) { say(cmd + " потребує ім'я"); return; }
        bool ok = (cmd == "SIGNAL") ? sync_signal(x.sync_dir, args[0]) : sync_wait(x.sync_dir, args[0]);
        if (!ok) { say("[" + x.conn.label() + "] ! " + cmd + " " + args[0] + ": тайм-аут або помилка"); ++x.failed; x.stop = true; }
        return;
    }
    if (cmd == "EXPECT") {
        const bool pass = x.last.frame.find(rest) != std::string::npos;
        pass ? ++x.passed : ++x.failed;
        say("[" + x.conn.label() + "]   " + (pass ? "[PASS] " : "[FAIL] ") + "очікувалось \"" + rest + "\"");
        return;
    }
    if (cmd == "LIST_WAIT_DONE") {
        const auto deadline = Clock::now() + std::chrono::seconds(30);
        for (;;) {
            Reply r = x.conn.request("LIST", {});
            show(x, r);
            if (!r.ok() || x.stop) return;
            bool busy = false;
            if (r.data.size() >= 2)
                for (const std::string& item : split(r.data[1], ',')) {
                    const std::vector<std::string> p = split(item, ':');
                    if (p.size() >= 2 && (p[1] == "QUEUED" || p[1] == "PRINTING")) busy = true;
                }
            if (!busy) return;
            if (Clock::now() > deadline) { say("! LIST_WAIT_DONE: тайм-аут 30 с"); ++x.failed; return; }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));  // період опитування стану
        }
    }
    // Будь-яка інша команда — звичайний REQ (PROBE, SUBMIT, CANCEL, START, LIST, METRICS, невідома...).
    show(x, x.conn.request(cmd, args));
}

// Читання рядків зі stdin з опитуванням, щоб помітити розрив з'єднання під час очікування вводу.
class StdinLines {
public:
    bool next(std::string& line, Conn& c) {
        for (;;) {
            size_t pos = buf_.find('\n');
            if (pos != std::string::npos) { line = buf_.substr(0, pos); buf_.erase(0, pos + 1); return true; }
            if (eof_) {
                if (buf_.empty()) return false;
                line = buf_;
                buf_.clear();
                return true;
            }
            pollfd pf{STDIN_FILENO, POLLIN, 0};
            int r = ::poll(&pf, 1, 200);
            if (r < 0 && errno != EINTR) return false;
            if (c.closed()) return false;
            if (r <= 0) continue;
            char tmp[512];
            ssize_t n = ::read(STDIN_FILENO, tmp, sizeof(tmp));
            if (n > 0) buf_.append(tmp, static_cast<size_t>(n));
            else if (n == 0) eof_ = true;
        }
    }

private:
    std::string buf_;
    bool eof_ = false;
};

int run_session(int port, const std::string& id, const std::string& script, const std::string& sync_dir) {
    Conn conn(id);
    std::string err;
    if (!conn.open(port, err)) {
        say("Не вдалося підключитися до 127.0.0.1:" + std::to_string(port) + ": " + err +
            " (чи запущено сервер?)");
        return 3;
    }
    std::string pid, why;
    if (!do_hello(conn, pid, why)) {  // перший запит завжди HELLO
        say("[" + id + "] HELLO відхилено: " + why);
        return 3;
    }
    say("[" + id + "] підключено, PID сервера = " + pid);

    Ctx x(conn);
    x.sync_dir = sync_dir;
    if (!script.empty()) {
        std::ifstream f(script);
        if (!f) { say("Не вдалося відкрити скрипт " + script); return 2; }
        x.echo = true;
        std::string line;
        while (!x.stop && std::getline(f, line)) exec_command(x, line);
    } else {
        say("Введіть команду (HELP — довідка, Ctrl+D — вихід).");
        StdinLines in;
        std::string line;
        while (!x.stop && in.next(line, conn)) exec_command(x, line);
    }

    if (!x.stop && !conn.closed()) {  // чистий вихід: підтвердити завершення сеансу
        conn.expect_close();
        show(x, conn.request("QUIT", {}));
    }
    const bool lost = conn.lost_unexpectedly();
    conn.close_conn();
    if (!script.empty()) say("[" + id + "] EXPECT: пройшло " + std::to_string(x.passed) +
                             ", провалено " + std::to_string(x.failed));
    if (lost) return 3;
    return x.failed > 0 ? 1 : 0;
}

// ---------------------------------------------------------------- режим T7
bool get_metrics(Conn& c, long long& cpu_ms, long long& rss_kb) {
    Reply r = c.request("METRICS", {});
    if (!r.ok() || r.data.size() < 2) return false;
    cpu_ms = std::strtoll(r.data[0].c_str(), nullptr, 10);
    rss_kb = std::strtoll(r.data[1].c_str(), nullptr, 10);
    return true;
}

int run_t7(int port, int n) {
    // 1) N з'єднань L1..LN, HELLO усіх (поза вимірюванням).
    std::vector<std::unique_ptr<Conn>> conns;
    for (int i = 1; i <= n; ++i) {
        conns.push_back(std::make_unique<Conn>("L" + std::to_string(i)));
        std::string err, pid, why;
        if (!conns.back()->open(port, err)) { say("L" + std::to_string(i) + ": connect: " + err); return 3; }
        if (!do_hello(*conns.back(), pid, why)) { say("L" + std::to_string(i) + ": HELLO: " + why); return 3; }
    }

    std::vector<int> s(n, 0), e(n, 0);
    std::vector<double> rtt_sum(n, 0.0);
    std::vector<Clock::time_point> t_end(n);

    std::mutex m;
    std::condition_variable cv;
    int ready = 0;
    bool go = false;

    // 2) По потоку на клієнта; кожен чекає на бар'єр (mutex + condition_variable, C++17).
    auto worker = [&](int i) {
        {
            std::unique_lock<std::mutex> lk(m);
            ++ready;
            cv.notify_all();
            cv.wait(lk, [&] { return go; });
        }
        for (int k = 1; k <= kProbesPerClient; ++k) {
            const std::string token = "t" + std::to_string(i + 1) + "_" + std::to_string(k);
            const auto t1 = Clock::now();  // від надсилання...
            Reply r = conns[i]->request("PROBE", {token});
            const auto t2 = Clock::now();  // ...до повної відповіді
            if (r.ok() && !r.data.empty() && r.data[0] == token) {  // відповідь має містити наш token
                ++s[i];
                rtt_sum[i] += std::chrono::duration<double, std::milli>(t2 - t1).count();
            } else {
                ++e[i];
                if (r.lost()) { e[i] += kProbesPerClient - k; break; }  // решта — помилки, S+E = 50
            }
        }
        t_end[i] = Clock::now();
    };

    std::vector<std::thread> th;
    for (int i = 0; i < n; ++i) th.emplace_back(worker, i);
    {
        std::unique_lock<std::mutex> lk(m);
        cv.wait(lk, [&] { return ready == n; });
    }

    // 3) Усі готові: METRICS на початку (CPU), далі старт відліку й відпускання бар'єра.
    long long cpu0 = -1, rss0 = -1, cpu1 = -1, rss1 = -1;
    if (!get_metrics(*conns[0], cpu0, rss0)) say("! METRICS (початок) не вдалося");
    const auto t0 = Clock::now();
    {
        std::lock_guard<std::mutex> lk(m);
        go = true;
    }
    cv.notify_all();
    for (auto& t : th) t.join();

    // 4) Після серії, ДО відключення клієнтів: METRICS вдруге (CPU на кінці, RAM).
    if (!get_metrics(*conns[0], cpu1, rss1)) say("! METRICS (кінець) не вдалося");

    int S = 0, E = 0;
    double rtt_total = 0;
    auto last = t_end[0];
    for (int i = 0; i < n; ++i) {
        S += s[i];
        E += e[i];
        rtt_total += rtt_sum[i];
        if (t_end[i] > last) last = t_end[i];
    }
    const double T = std::chrono::duration<double>(last - t0).count();  // до завершення останнього клієнта
    const double rtt = S > 0 ? rtt_total / S : 0.0;                     // лише успішні
    const double thr = T > 0 ? S / T : 0.0;
    const long long dcpu = (cpu0 >= 0 && cpu1 >= 0) ? cpu1 - cpu0 : -1;
    const double cpu_pct = (dcpu >= 0 && T > 0) ? 100.0 * dcpu / (T * 1000.0) : -1.0;

    char buf[256];
    std::snprintf(buf, sizeof(buf), "T7 N=%d: S=%d E=%d (S+E=%d, очікувалось %d: %s)", n, S, E, S + E,
                  kProbesPerClient * n, (S + E == kProbesPerClient * n) ? "OK" : "НЕ ЗБІГАЄТЬСЯ");
    say(buf);
    std::snprintf(buf, sizeof(buf), "  T=%.3f с  RTT сер.=%.3f мс  S/T=%.1f зап./с", T, rtt, thr);
    say(buf);
    std::snprintf(buf, sizeof(buf), "  ΔCPU=%lld мс (CPU%%=%.1f)  RAM(VmRSS)=%lld КБ", dcpu, cpu_pct, rss1);
    say(buf);
    // Рядок для скрипта t7.sh: N,S,E,T,RTT,S/T,CPU,RAM,CPU%
    std::snprintf(buf, sizeof(buf), "CSV,%d,%d,%d,%.3f,%.3f,%.1f,%lld,%lld,%.1f", n, S, E, T, rtt, thr, dcpu,
                  rss1, cpu_pct);
    say(buf);

    // 5) Відключення (HELLO/QUIT у вимірювання не входять).
    for (auto& c : conns) {
        c->expect_close();
        c->request("QUIT", {});
        c->close_conn();
    }
    return (S + E == kProbesPerClient * n) ? 0 : 1;
}

void usage(const char* prog) {
    std::fprintf(stderr,
                 "usage:\n  %s --port N --id A|B|C|L1..L10 [--script FILE] [--sync-dir DIR]\n"
                 "  %s --port N --t7 N   (N = 1..10)\n",
                 prog, prog);
}

}  // namespace

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN);  // розрив дає EPIPE, який обробляє send_all
    int port = kDefaultPort;
    int t7 = 0;
    std::string id, script, sync_dir = "sync";

    for (int i = 1; i < argc; ++i) {
        const std::string k = argv[i];
        if (k == "--port" && i + 1 < argc) {
            port = std::atoi(argv[++i]);
            if (port < 1024 || port > 65535) { std::fprintf(stderr, "bad --port\n"); return 2; }
        } else if (k == "--id" && i + 1 < argc) {
            id = argv[++i];
        } else if (k == "--script" && i + 1 < argc) {
            script = argv[++i];
        } else if (k == "--sync-dir" && i + 1 < argc) {
            sync_dir = argv[++i];
        } else if (k == "--t7" && i + 1 < argc) {
            t7 = std::atoi(argv[++i]);
            if (t7 < 1 || t7 > 10) { std::fprintf(stderr, "--t7 N: N = 1..10\n"); return 2; }
        } else {
            usage(argv[0]);
            return 2;
        }
    }
    if (t7 > 0) return run_t7(port, t7);
    if (!valid_client_id(id)) {
        std::fprintf(stderr, "потрібен --id: A, B, C або L1..L10\n");
        usage(argv[0]);
        return 2;
    }
    return run_session(port, id, script, sync_dir);
}
