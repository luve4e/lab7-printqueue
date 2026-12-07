// logger.h — узгоджений ІНТЕРФЕЙС журналу journal.csv.
// Оголошення фіксує Студент 1; РЕАЛІЗАЦІЮ (logger.cpp) пише Студент 3.
//
// Формат рядка CSV: time,pid,role,client_id,ref,operation,result
//   time   — час (UTC або локальний, одним форматом у всіх процесів, бажано з мілісекундами)
//   pid    — getpid() процесу, що пише
//   role   — "server" / "helper" / "client"
//   ref    — request_id або тип події ("-" якщо немає)
// Вимоги: потокобезпечність (внутрішній mutex), файл відкрито з O_CLOEXEC (щоб не успадкувався
// помічником), коми/лапки/переноси у полях екранувати або замінювати, log() після close() — no-op.
#pragma once

#include <string>

namespace logx {

// Відкриває (дописує) файл і за потреби пише заголовок. false — не вдалося відкрити.
bool init(const std::string& path, const std::string& role);

void log(const std::string& client_id,
         const std::string& ref,
         const std::string& operation,
         const std::string& result);

void close();

}  // namespace logx
