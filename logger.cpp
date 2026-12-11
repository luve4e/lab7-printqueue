// logger.cpp — реалізація logger.h (журнал journal.csv). Студент 3.
//
// Формат рядка CSV: time,pid,role,client_id,ref,operation,result
//   time — локальний час з мілісекундами: 2026-12-11 14:03:05.123 (однаково в усіх процесах)
//   pid  — getpid() процесу, що пише (server і helper пишуть у той самий файл)
//
// Як кілька процесів пишуть в один файл без перемішування рядків:
//   * файл відкривається з O_APPEND: ядро атомарно переносить позицію в кінець перед кожним write();
//   * кожен рядок формується повністю в пам'яті й записується ОДНИМ викликом write()
//     (для звичайного файлу на Linux такий запис не перемішується з записами інших процесів);
//   * усередині процесу потоки серіалізуються mutex-ом.
//
// O_CLOEXEC: дескриптор журналу сервера не успадковується помічником після execl().
// Шлях журналу сервер передає помічнику через змінну середовища LAB7_JOURNAL (див. init).

#include "logger.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <mutex>

namespace logx {
namespace {

std::mutex g_mu;          // потокобезпечність усередині процесу
int g_fd = -1;            // -1: журнал не відкрито або вже закрито (log() — no-op)
std::string g_role = "-";

// Повний запис: write() може записати менше або бути перерваним сигналом.
bool write_all(int fd, const char* p, size_t n) {
    while (n > 0) {
        ssize_t w = ::write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        p += w;
        n -= static_cast<size_t>(w);
    }
    return true;
}

// Екранування поля CSV: CR/LF замінюємо пробілом; якщо є кома або лапки —
// беремо поле в лапки й подвоюємо внутрішні лапки (стандарт RFC 4180).
std::string csv_field(const std::string& s) {
    std::string clean;
    clean.reserve(s.size());
    bool quote = false;
    for (char c : s) {
        if (c == '\r' || c == '\n') c = ' ';
        if (c == ',' || c == '"') quote = true;
        clean += c;
    }
    if (clean.empty()) return "-";
    if (!quote) return clean;
    std::string out = "\"";
    for (char c : clean) {
        if (c == '"') out += '"';
        out += c;
    }
    out += '"';
    return out;
}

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

}  // namespace

bool init(const std::string& path, const std::string& role) {
    std::lock_guard<std::mutex> lk(g_mu);
    if (g_fd >= 0) ::close(g_fd);
    g_fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (g_fd < 0) return false;
    g_role = role.empty() ? "-" : role;

    // Заголовок — лише якщо файл порожній (дописування до існуючого журналу).
    struct stat st{};
    if (fstat(g_fd, &st) == 0 && st.st_size == 0) {
        static const char kHeader[] = "time,pid,role,client_id,ref,operation,result\n";
        write_all(g_fd, kHeader, sizeof(kHeader) - 1);
    }

    // Сервер повідомляє шлях журналу своїм нащадкам (helper) через середовище.
    // init() викликається на початку main(), ще до створення потоків, тому setenv() безпечний.
    if (g_role == "server") ::setenv("LAB7_JOURNAL", path.c_str(), 1);
    return true;
}

void log(const std::string& client_id, const std::string& ref, const std::string& operation,
         const std::string& result) {
    std::lock_guard<std::mutex> lk(g_mu);
    if (g_fd < 0) return;  // після close() — no-op
    std::string line = now_str() + "," + std::to_string(::getpid()) + "," + csv_field(g_role) +
                       "," + csv_field(client_id) + "," + csv_field(ref) + "," +
                       csv_field(operation) + "," + csv_field(result) + "\n";
    write_all(g_fd, line.data(), line.size());  // один рядок — один write()
}

void close() {
    std::lock_guard<std::mutex> lk(g_mu);
    if (g_fd >= 0) {
        ::close(g_fd);
        g_fd = -1;
    }
}

}  // namespace logx
