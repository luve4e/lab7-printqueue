// protocol.h — узгоджений ІНТЕРФЕЙС текстового протоколу (контракт, розділ 11).
// Оголошення фіксує Студент 1 (бо від нього залежить сервер);
// РЕАЛІЗАЦІЮ (protocol.cpp) пише й відповідає за неї Студент 2.
#pragma once

#include <cstddef>
#include <string>
#include <vector>

namespace proto {

// Ліміти з контракту (розмір рахується разом із завершальним LF).
constexpr size_t MAX_REQUEST_BYTES  = 512;
constexpr size_t MAX_RESPONSE_BYTES = 4096;

struct Request {
    long long id = 0;                // request_id; 0, якщо його не вдалося прочитати
    std::string client_id;           // третє поле REQ
    std::string op;                  // назва операції
    std::vector<std::string> args;   // решта полів
};

// Розбирає ОДИН рядок БЕЗ завершального LF/CR:  REQ;<id>;<client_id>;<OP>;<arg>...
// Повертає false при синтаксичній помилці (не "REQ", id не є додатним цілим,
// порожні client_id/OP тощо). Якщо id вдалося прочитати, його записують в out.id,
// щоб сервер міг відповісти RES з цим id; інакше out.id == 0.
bool parse_request(const std::string& line, Request& out);

// Формують готові кадри ЗІ завершальним LF.
std::string make_ok(long long id, const std::vector<std::string>& data = {});  // RES;id;OK;data...
std::string make_err(long long id, const std::string& code);                    // RES;id;ERR;code
std::string make_evt(const std::string& type,
                     const std::vector<std::string>& data = {});                // EVT;type;data...

// Надсилає весь кадр: цикл по send(), повторення при EINTR, MSG_NOSIGNAL.
// true — усе передано; false — помилка/розрив (errno залишається від send).
bool send_all(int fd, const std::string& frame);

// Виділяє рядки з потоку байтів TCP (накопичує фрагменти до LF).
class LineReader {
public:
    enum class Result {
        LINE,      // отримано повний рядок (без LF і без одного CR перед LF)
        CLOSED,    // peer коректно закрив з'єднання (recv == 0)
        TOO_LONG,  // рядок перевищив max_line_bytes; надлишок ДОЧИТАНО до LF й відкинуто
        ERROR      // помилка recv (errno збережено)
    };
    LineReader(int fd, size_t max_line_bytes);
    Result read_line(std::string& line);   // блокуюча; залишок після LF зберігає для наступного виклику

private:
    int fd_;
    size_t max_;
    std::string buf_;
    bool discarding_ = false;
};

}  // namespace proto
