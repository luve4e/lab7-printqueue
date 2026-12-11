#!/usr/bin/env bash
# T2. Контрольний сценарій варіанта 3 (скрипти Студента 2 у scripts/) + перевірка файлів:
# порядок призначення J2 -> J1 -> J3, J4 не друкувався, print.csv: 3 завдання, 10 сторінок, 2000 мс.
source "$(dirname "$0")/common.sh"
init_test T2
start_server
bash scripts/t2.sh "$PORT" "$OUT" > "$OUT/t2_clients.txt" 2>&1
check "усі EXPECT клієнтів A, B, C пройшли (scripts/t2.sh)" grep -q "усі EXPECT пройшли" "$OUT/t2_clients.txt"
stop_server

order=$(grep ",ASSIGN," "$OUT/journal.csv" | sed 's/.*ASSIGN,\([A-Za-z0-9_-]*\)->.*/\1/' | tr '\n' ' ')
note "  порядок призначення за журналом: $order"
check "порядок призначення J2 J1 J3" test "$order" = "J2 J1 J3 "
check "до START нічого не друкувалось (START у журналі раніше за перший ASSIGN)" \
  bash -c "awk -F, '/,START,/{if(!s)s=NR} /,ASSIGN,/{if(!a)a=NR} END{exit !(s && a && s<a)}' '$OUT/journal.csv'"
check "J4 жодного разу не друкувався" bash -c "! grep -E 'ASSIGN,J4|PRINT_START' '$OUT/journal.csv' | grep -q J4"

note "  --- print.csv ---"; cat "$OUT/print.csv" | tee -a "$REPORT"
read -r jobs pages model <<<"$(awk -F, 'NR>1 && $9=="DONE"{j++; p+=$4; m+=$5} END{print j+0, p+0, m+0}' "$OUT/print.csv")"
note "  print.csv: завдань=$jobs сторінок=$pages модельних_мс=$model"
check "print.csv: 3 виконані завдання" test "$jobs" -eq 3
check "print.csv: 10 сторінок" test "$pages" -eq 10
check "print.csv: 2000 мс модельної роботи" test "$model" -eq 2000
check "print.csv: J4 відсутній" bash -c "! grep -q '^J4,' '$OUT/print.csv'"
check "реальна затримка: фактичний час кожного завдання >= модельного" \
  bash -c "awk -F, 'NR>1 && \$8 < \$5 {bad=1} END{exit bad}' '$OUT/print.csv'"
check "J1 і J2 друкувались на різних принтерах" \
  bash -c "test \"\$(grep -E '^(J1|J2),' '$OUT/print.csv' | cut -d, -f2 | sort -u | wc -l)\" -eq 2"
finish
