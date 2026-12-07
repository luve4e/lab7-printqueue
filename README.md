# PrintQueue (Варіант 3), ЛР №7 — Spooler + клієнти + PrinterSimulator

Локальна багатопроцесна служба черги друку. Процеси: `server` (Spooler), ≥3 `client`, `helper`
(PrinterSimulator з двома потоками-принтерами P1, P2).

## 0. Транспорти IPC
| № | Між ким | Механізм |
|---|---------|----------|
| 1 | клієнти ↔ сервер | TCP loopback `127.0.0.1` (постійні з'єднання) |
| 2 | сервер ↔ helper | два анонімні канали (`pipe2`, `fork`, `dup2`, `execl`) |

Спільна пам'ять не використовується.

## 1. Формат повідомлень
ASCII/UTF-8, роздільник `;`, завершення LF. Поля не містять `;`, CR, LF.

    REQ;<request_id>;<client_id>;<OP>;<arg1>;...
    RES;<request_id>;OK;<data1>;...
    RES;<request_id>;ERR;<error_code>
    EVT;<event_type>;<data1>;...      (у цьому варіанті сервер EVT не надсилає)

## 2. Правила
- `request_id` — додатне ціле, унікальне в межах з'єднання; `RES` повторює його. Повтор → `ERR DUPLICATE`.
- Один незавершений `REQ` на з'єднання.
- Запит ≤ **512** байтів, відповідь ≤ **4096** байтів (разом із LF). Надмірний кадр → `RES;0;ERR;BAD_REQUEST`
  (надлишок відкидається до LF, з'єднання залишається робочим).
- Синтаксична помилка, у якої не вдалося прочитати id → `RES;0;ERR;BAD_REQUEST`.
- Перший запит — `HELLO`: прив'язує `client_id` (`A`, `B`, `C`, `L1`…`L10`) до з'єднання. Далі `client_id`
  у кожному `REQ` має збігатися, інакше `BAD_REQUEST`. Зайнятий ID → `DUPLICATE`. Це мітка, не автентифікація.
- До `HELLO` дозволені лише `HELLO` та `QUIT`; інше → `BAD_STATE`.

## 3. Операції
| Операція | Аргументи | Успішна відповідь | Примітка |
|----------|-----------|-------------------|----------|
| `HELLO` | — | `OK;<server_pid>` | прив'язка ID |
| `PROBE` | `token` (`[A-Za-z0-9_-]`, ≤32) | `OK;<token>` | проходить через helper; без зміни стану |
| `SUBMIT` | `id pages priority` (`id` ≤16 симв., `pages` 1…100, `H`/`L`) | `OK;QUEUED` | відповідь до початку друку |
| `CANCEL` | `id` | `OK;CANCELLED` | лише власник і лише `QUEUED` |
| `START` | — | `OK;RUNNING` | вмикає диспетчер; повторний виклик ідемпотентний |
| `LIST` | — | `OK;<PAUSED\|RUNNING>;<id:STATE:Pn\|->,...>` | не чекає друку; порожній список = `-` |
| `METRICS` | — | `OK;<cpu_ms>;<rss_kb>` | діагностика для T7 (user+kernel CPU сервера, VmRSS) |
| `QUIT` | — | `OK`, далі закриття | |

## 4. Стани завдань
`QUEUED → PRINTING → DONE`, або `QUEUED → CANCELLED`. Диспетчер спочатку **призупинений** до `START`.
Порядок вибору: `H` перед `L`, у межах пріоритету FIFO. Вибір завдання, перехід у `PRINTING` і зайняття
принтера — одна серіалізована дія під mutex.

## 5. Коди помилок
| Код | Коли |
|-----|------|
| `BAD_REQUEST` | синтаксис, кількість/формат аргументів, pages поза 1…100, priority ≠ H/L, надмірний кадр, чужий `client_id`, неприпустимий `client_id` у HELLO |
| `UNKNOWN_OP` | невідома операція |
| `NOT_FOUND` | `CANCEL` неіснуючого завдання |
| `CONFLICT` | `CANCEL` не власником |
| `BAD_STATE` | `CANCEL` завдання не в `QUEUED`; запит до `HELLO`; повторний `HELLO` |
| `DUPLICATE` | повторний `request_id`; повторний `SUBMIT` з тим самим id; зайнятий `client_id` |
| `HELPER_ERROR` | helper завершився / не відповів за 10 с (`PROBE`, `SUBMIT`, `START`) |
| `BUSY` | таблиця завдань заповнена (20) або забагато з'єднань (32) |

## 6. Ліміти
- Таблиця завдань (черга + історія): **20**; наступний `SUBMIT` → `ERR BUSY`.
- Одночасних з'єднань: **32**; зайвому клієнту `RES;0;ERR;BUSY` і закриття.
- `PROBE`: тайм-аут очікування ACK **10 с**.
- Простій постійного сеансу без запитів помилкою не є.

## 7. Транспорт №1: TCP
Сервер: `socket → bind(127.0.0.1) → listen → accept` (головний потік), **потік на клієнта**.
Клієнт: `socket → connect → send/recv`. Вхідні байти буферизуються до LF (часткові `recv`), передача —
`send_all` (цикл, `EINTR`, `MSG_NOSIGNAL`). `TCP_NODELAY`; `SOCK_CLOEXEC` на всіх сокетах сервера.
На Windows: `WSAStartup`, `SOCKET`, `closesocket`, `WSAGetLastError`.

## 8. Транспорт №2: анонімні канали
TODO (Студент 3): `pipe2(O_CLOEXEC)` ×2, `fork`, `dup2` на 0/1, `execl`, закриття зайвих кінців, `waitpid`.

## 9. Внутрішній протокол сервер ↔ helper
TODO (Студент 3) — звірити з кодом. Орієнтовно:
`сервер → helper: PROBE;token | PRINT;slot;job_id;pages | END`
`helper → сервер: ACK;token | STARTED;job_id;slot;pid | DONE;job_id;slot`

## 10. Політики
- **Смерть helper** (EOF / помилка запису / тайм-аут): сервер **не завершується**; `PROBE`, `SUBMIT`, `START`
  → `ERR HELPER_ERROR`; безпечні операції (`LIST`, `CANCEL` для `QUEUED`, `METRICS`, `QUIT`) працюють.
  Завдання, що друкувалися, мають невизначений результат (фіксується в журналі `HELPER_DEAD ... undefined_jobs=`).
  Автоматичного перезапуску немає.
- **Повільний клієнт:** `send` обмежений 5 с (`SO_SNDTIMEO`); при невдачі клієнта від'єднують із записом у журнал.
- **Розрив клієнта без QUIT:** EOF фіксується в журналі, `client_id` звільняється, сокет закривається;
  завдання клієнта лишаються в черзі (їх може скасувати той самий ID після повторного підключення).
- **Завершення сервера** (`SIGINT`/`SIGTERM`): закрити слухаючий сокет → від'єднати клієнтів → `END` helper →
  `waitpid` → закрити журнал.

## 11. CLI
    server --port 50707 [--helper ./helper] [--journal journal.csv]
    client --port 50707 --id A
    client --port 50707 --id B
    client --port 50707 --id C

## 12. Журнал `journal.csv`
`time,pid,role,client_id,ref,operation,result` (ref = request_id або тип події). Події сервера: `CONNECT`,
`DISCONNECT`, `ENQUEUE`, `ASSIGN` (порядок призначення), `PRINT_STARTED`, `PRINT_DONE`, `HELPER_DEAD`,
`SESSION_END`, `STARTUP`, `SHUTDOWN` (із cpu_ms/rss_kb).
