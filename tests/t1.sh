#!/usr/bin/env bash
# T1. IPC: A, B, C підключені одночасно; PROBE від кожного проходить сервер -> helper -> сервер,
# відповідь містить той самий token. Показати PID (>= 5 процесів) і докази двох різних IPC.
source "$(dirname "$0")/common.sh"
init_test T1
start_server
for id in A B C; do start_client "$id"; done

# Усі три PROBE надсилаємо одразу, сеанси відкриті одночасно
for id in A B C; do send "$id" "PROBE tok_$id"; done
for id in A B C; do
  check "клієнт $id: PROBE tok_$id -> OK;tok_$id" wait_for "$OUT/client_$id.log" "OK;tok_$id" 10
done

show_procs
check ">= 5 процесів (server, helper, 3 client)" \
  test "$(ps -o pid= -C server,client,helper | wc -l)" -ge 5
check "helper — дочірній процес сервера (PPID helper = PID server)" \
  test "$(ps -o ppid= -p "$HPID" | tr -d ' ')" = "$SPID"

note "  --- IPC №1: TCP loopback (ss -tnp) ---"
ss -tnp 2>/dev/null | grep ":$PORT" | tee -a "$REPORT"
check "3 TCP-з'єднання на 127.0.0.1:$PORT" \
  test "$(ss -tn state established "( sport = :$PORT )" 2>/dev/null | grep -c 127.0.0.1)" -ge 3

note "  --- IPC №2: анонімні канали (ls -l /proc/<pid>/fd) ---"
note "  server ($SPID):"; ls -l /proc/"$SPID"/fd | grep -E "pipe|socket" | tee -a "$REPORT"
note "  helper ($HPID):"; ls -l /proc/"$HPID"/fd | tee -a "$REPORT"
check "у helper stdin (0) і stdout (1) — канали pipe" \
  bash -c "readlink /proc/$HPID/fd/0 | grep -q pipe && readlink /proc/$HPID/fd/1 | grep -q pipe"
check "у helper немає успадкованих сокетів (CLOEXEC)" \
  bash -c "! ls -l /proc/$HPID/fd | grep -q socket"

for id in A B C; do close_client "$id"; done
stop_server
note "  --- журнал (PROBE, HELLO) ---"
grep -E "PROBE|HELLO" "$OUT/journal.csv" | tee -a "$REPORT"
finish
