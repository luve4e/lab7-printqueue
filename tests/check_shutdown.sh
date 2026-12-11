#!/usr/bin/env bash
# Перевірка коректного завершення: клієнти роблять QUIT, сервер отримує SIGTERM.
# Очікування: helper завершився по END (exit=0), сервер зробив waitpid, немає зомбі й висячих
# процесів, порт звільнено, канали закрито.
source "$(dirname "$0")/common.sh"
init_test SHUTDOWN
start_server
for id in A B C; do start_client "$id"; send "$id" "PROBE bye_$id"; done
for id in A B C; do wait_for "$OUT/client_$id.log" "OK;bye_$id" 10; done
for id in A B C; do close_client "$id"; done      # EOF stdin -> клієнт надсилає QUIT
check "усі клієнти завершили сеанс через QUIT" test "$(grep -c ',QUIT,OK' "$OUT/journal.csv")" -eq 3

stop_server
check "сервер завершився з кодом 0" test "$SRC" -eq 0
check "журнал: SHUTDOWN" grep -q ",SHUTDOWN," "$OUT/journal.csv"
check "helper отримав END" grep -q "helper,-,-,END," "$OUT/journal.csv"
check "helper завершився сам: HELPER_EXIT exit=0 (waitpid)" grep -q "HELPER_EXIT,pid=$HPID exit=0" "$OUT/journal.csv"
check "процесу helper більше немає" bash -c "! kill -0 $HPID"
check "процесу server більше немає" bash -c "! kill -0 $SPID"
check "немає зомбі (defunct)" no_zombies
check "порт $PORT звільнено (ss -tln)" bash -c "! ss -tln | grep -q ':$PORT '"
note "  --- хвіст журналу ---"; tail -8 "$OUT/journal.csv" | tee -a "$REPORT"
finish
