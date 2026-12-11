#!/usr/bin/env bash
# T4. Валідація: обгортка над scripts/t4.sh (Студент 2) на свіжому сервері + перевірка, що сервер живий.
source "$(dirname "$0")/common.sh"
init_test T4
start_server
bash scripts/t4.sh "$PORT" "$OUT" > "$OUT/t4_client.txt" 2>&1
check "усі EXPECT T4 пройшли (провалено 0)" grep -q "провалено 0" "$OUT/t4_client.txt"
check "сервер не впав після некоректних запитів" kill -0 "$SPID"
start_client B; send B "PROBE after_t4"
check "новий сеанс після T4 працює (PROBE)" wait_for "$OUT/client_B.log" "OK;after_t4" 10
close_client B
stop_server
grep -E "ERR:" "$OUT/journal.csv" | tee -a "$REPORT" >/dev/null
note "  помилок ERR у журналі: $(grep -c 'ERR:' "$OUT/journal.csv")"
finish
