#!/usr/bin/env bash
# T5. Розрив: клієнт B завершується БЕЗ QUIT (SIGKILL). Сервер бачить EOF, звільняє ресурси
# (потік, сокет, client_id), A і C працюють далі.
source "$(dirname "$0")/common.sh"
init_test T5
start_server
for id in A B C; do start_client "$id"; done
send B "PROBE before_kill"; wait_for "$OUT/client_B.log" "OK;before_kill" 10

fd_before=$(ls /proc/"$SPID"/fd | wc -l)
note "  дескрипторів сервера до розриву: $fd_before"
kill_client B
check "журнал: DISCONNECT B (EOF without QUIT)" wait_for "$OUT/journal.csv" ",B,-,DISCONNECT," 5
check "журнал: SESSION_END B (ресурси звільнено)" wait_for "$OUT/journal.csv" ",B,-,SESSION_END," 5
fd_after=$(ls /proc/"$SPID"/fd | wc -l)
note "  дескрипторів сервера після розриву: $fd_after"
check "сокет B закрито (дескрипторів стало менше)" test "$fd_after" -lt "$fd_before"
note "  --- ss -tnp після розриву ---"; ss -tnp 2>/dev/null | grep ":$PORT" | tee -a "$REPORT"

send A "PROBE alive_A"; send C "LIST"
check "A працює після розриву B" wait_for "$OUT/client_A.log" "OK;alive_A" 10
check "C працює після розриву B" wait_for "$OUT/client_C.log" "OK;PAUSED" 5
# client_id B звільнено: повторне підключення з тим самим ID приймається
mv "$OUT/client_B.log" "$OUT/client_B_killed.log"
start_client B
check "повторне підключення B прийнято (ID звільнено)" grep -q "підключено" "$OUT/client_B.log"
for id in A B C; do close_client "$id"; done
stop_server
finish
