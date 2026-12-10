// protocol.cpp — реалізація protocol.h (текстовий протокол REQ/RES/EVT). Студент 2.
//
// TCP — це ПОТІК БАЙТІВ: межі окремих send() не збігаються з межами recv().
// Тому кадри розділяються символом LF, а LineReader накопичує байти, поки не побачить LF.

#include "protocol.h"

#include <sys/socket.h>
#include <sys/types.h>

#include <cerrno>
#include <cstdlib>

namespace proto {
namespace {

// Ділить рядок за роздільником; порожні поля зберігаються ("a;;b" -> a, "", b).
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

// Додатне ціле лише з цифр, до 18 цифр (без переповнення long long).
bool parse_positive(const std::string& s, long long& v) {
    if (s.empty() || s.size() > 18) return false;
    for (char ch : s)
        if (ch < '0' || ch > '9') return false;
    v = std::strtoll(s.c_str(), nullptr, 10);
    return v > 0;
}

std::string with_data(std::string head, const std::vector<std::string>& data) {
    for (const std::string& d : data) { head += ';'; head += d; }
    head += '\n';  // кожен кадр завершується LF
    return head;
}

}  // namespace

bool parse_request(const std::string& line, Request& out) {
    out = Request{};  // id = 0, поки не прочитано
    const std::vector<std::string> f = split(line, ';');

    // 1) Пробуємо витягти id незалежно від решти помилок: сервер відповість RES з цим id.
    long long id = 0;
    if (f.size() >= 2 && parse_positive(f[1], id)) out.id = id;

    // 2) Синтаксичні перевірки.
    if (line.find_first_of("\r\n") != std::string::npos) return false;  // поля без CR/LF
    if (f[0] != "REQ") return false;
    if (out.id == 0) return false;                  // id відсутній або не додатне ціле
    if (f.size() < 4) return false;                 // немає client_id або OP
    if (f[2].empty() || f[3].empty()) return false;

    out.client_id = f[2];
    out.op = f[3];
    out.args.assign(f.begin() + 4, f.end());
    return true;
}

std::string make_ok(long long id, const std::vector<std::string>& data) {
    return with_data("RES;" + std::to_string(id) + ";OK", data);
}

std::string make_err(long long id, const std::string& code) {
    return "RES;" + std::to_string(id) + ";ERR;" + code + "\n";
}

std::string make_evt(const std::string& type, const std::vector<std::string>& data) {
    return with_data("EVT;" + type, data);
}

bool send_all(int fd, const std::string& frame) {
    const char* p = frame.data();
    size_t left = frame.size();
    while (left > 0) {
        // MSG_NOSIGNAL: при розриві отримаємо EPIPE, а не вбивчий SIGPIPE.
        ssize_t n = send(fd, p, left, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;  // перервано сигналом — повторити
        if (n <= 0) return false;               // помилка або розрив (errno від send)
        p += n;                                 // send може передати лише частину
        left -= static_cast<size_t>(n);
    }
    return true;
}

LineReader::LineReader(int fd, size_t max_line_bytes) : fd_(fd), max_(max_line_bytes) {}

LineReader::Result LineReader::read_line(std::string& line) {
    for (;;) {
        // Спершу дивимось у вже накопичений буфер: після попереднього recv там могло
        // лишитися кілька кадрів або початок наступного.
        const size_t pos = buf_.find('\n');
        if (pos != std::string::npos) {
            if (discarding_) {  // це кінець надто довгого рядка, початок якого вже викинуто
                buf_.erase(0, pos + 1);
                discarding_ = false;
                return Result::TOO_LONG;
            }
            if (pos + 1 > max_) {  // ліміт рахується РАЗОМ із LF
                buf_.erase(0, pos + 1);
                return Result::TOO_LONG;
            }
            line.assign(buf_, 0, pos);
            buf_.erase(0, pos + 1);  // залишок після LF лишається для наступного виклику
            if (!line.empty() && line.back() == '\r') line.pop_back();  // один CR перед LF
            return Result::LINE;
        }

        // LF ще немає. Якщо вже назбирано max_ байтів без LF, то навіть найближчий LF
        // зробить рядок довшим за ліміт: переходимо в режим відкидання до LF.
        if (discarding_) buf_.clear();
        else if (buf_.size() >= max_) { discarding_ = true; buf_.clear(); }

        char tmp[1024];
        const ssize_t n = recv(fd_, tmp, sizeof(tmp), 0);
        if (n == 0) return Result::CLOSED;  // peer закрив з'єднання
        if (n < 0) {
            if (errno == EINTR) continue;   // перервано сигналом — повторити
            return Result::ERROR;           // errno зберігається для викликача
        }
        buf_.append(tmp, static_cast<size_t>(n));
    }
}

}  // namespace proto
