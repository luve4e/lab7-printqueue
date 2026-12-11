// helper_link.h — узгоджений ІНТЕРФЕЙС зв'язку сервера з помічником (транспорт №2: анонімні канали).
// Оголошення фіксує Студент 1; РЕАЛІЗАЦІЮ (helper_link.cpp) пише Студент 3.
//
// Внутрішній протокол по каналах (рядки, ';', LF; формат "з коду" Студент 3 може уточнити):
//   сервер -> helper:  PROBE;<token> | PRINT;<slot>;<job_id>;<pages> | END
//   helper -> сервер:  ACK;<token>   | STARTED;<job_id>;<slot>;<pid> | DONE;<job_id>;<slot>
#pragma once

#include <functional>
#include <memory>
#include <string>
#include <sys/types.h>

enum class ProbeResult {
    OK,       // отримано ACK з тим самим token
    TIMEOUT,  // ACK не надійшов за timeout_ms
    DEAD      // помічник завершився / канал розірвано
};

// Колбеки викликаються з ВЛАСНОГО потоку-читача HelperLink (не з потоків клієнтів).
// Вони можуть викликати HelperLink::print(); print() не повинен чекати потоку-читача.
struct HelperEvents {
    std::function<void(const std::string& job, int slot, long helper_pid)> on_started;
    std::function<void(const std::string& job, int slot)> on_done;
    std::function<void(const std::string& reason)> on_dead;   // EOF, помилка read/write, тайм-аут
};

class HelperLink {
public:
    HelperLink();
    ~HelperLink();                       // має викликати shutdown(), якщо ще не викликано
    HelperLink(const HelperLink&) = delete;
    HelperLink& operator=(const HelperLink&) = delete;

    // pipe2(O_CLOEXEC) x2, fork, dup2 на 0/1, execl(path). Запускає потік-читач.
    // Викликається ДО створення інших потоків сервера. false — помилка (ресурси закриті).
    bool start(const std::string& helper_path, const HelperEvents& events);

    // Потокобезпечна (клієнти можуть викликати одночасно): внутрішньо серіалізує обмін.
    // Надсилає PROBE;token і чекає ACK;token не довше timeout_ms.
    ProbeResult probe(const std::string& token, int timeout_ms);

    // Надсилає PRINT;slot;job;pages. Не чекає завершення друку. false — канал недоступний.
    bool print(const std::string& job, int slot, int pages);

    bool alive() const;
    pid_t pid() const;                   // PID процесу-помічника (для діагностики/T1)

    // Надсилає END, закриває канали, чекає потік-читач, waitpid(). Ідемпотентна.
    void shutdown();

private:
    // Стан (дескриптори каналів, PID, потік-читач, mutex-и) прихований у helper_link.cpp
    // (ідіома pimpl): публічний інтерфейс, який викликає сервер, не змінюється.
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

