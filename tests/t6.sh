#!/usr/bin/env bash
# T6. Помічник: вбити власний helper (SIGKILL), надіслати PROBE і залежні запити.
# Очікування: ERR;HELPER_ERROR без зависання (<= 10 с), запис HELPER_DEAD/HELPER_EXIT у журналі,
# безпечні операції працюють, зомбі немає, сервер завершується коректно.
source "$(dirname "$0")/common.sh"
init_test T6
start_server
start_client A
send A "SUBMIT K1 3 L"; wait_for "$OUT/client_A.log" "OK;QUEUED" 5

note "  вбиваємо helper pid=$HPID"
kill -KILL "$HPID"
check "журнал: HELPER_DEAD" wait_for "$OUT/journal.csv" ",HELPER_DEAD," 5
check "журнал: HELPER_EXIT signal=9 (waitpid забрав нащадка)" wait_for "$OUT/journal.csv" "HELPER_EXIT,.*signal=9" 5
check "helper не залишився зомбі" no_zombies

t0=$(date +%s%N)
send A "PROBE after_death"
check "PROBE -> ERR;HELPER_ERROR" wait_for "$OUT/client_A.log" "ERR;HELPER_ERROR" 10
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
note "  час відповіді на PROBE після смерті helper: $ms мс"
check "відповідь без зависання (< 10000 мс)" test "$ms" -lt 10000
send A "SUBMIT K2 1 L"; send A "START"
check "SUBMIT і START -> HELPER_ERROR" \
  bash -c "for i in \$(seq 100); do [ \$(grep -c 'ERR;HELPER_ERROR' '$OUT/client_A.log') -ge 3 ] && exit 0; sleep 0.05; done; exit 1"
send A "LIST"
check "безпечна операція LIST працює (K1 лишився QUEUED, не видається за надрукований)" \
  wait_for "$OUT/client_A.log" "K1:QUEUED" 5
send A "CANCEL K1"
check "CANCEL QUEUED працює" wait_for "$OUT/client_A.log" "OK;CANCELLED" 5
close_client A
stop_server
check "сервер завершився з кодом 0 після смерті helper" test "$SRC" -eq 0
check "немає зомбі після завершення" no_zombies
grep -E "HELPER|ERR:HELPER" "$OUT/journal.csv" | tee -a "$REPORT" >/dev/null
finish
