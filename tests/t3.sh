#!/usr/bin/env bash
# T3. Конкурентність: A і B майже одночасно надсилають SUBMIT, C тим часом робить LIST і PROBE.
# Перевірка: стан узгоджений, жодне завдання не призначене двічі, LIST не чекає друку.
source "$(dirname "$0")/common.sh"
init_test T3
start_server
for id in A B C; do start_client "$id"; done

send A "START"; wait_for "$OUT/client_A.log" "OK;RUNNING" 5
# два SUBMIT без очікування між ними + одразу LIST і PROBE від C
send A "SUBMIT X1 5 L"; send B "SUBMIT X2 5 L"; send C "LIST"; send C "PROBE t3c"
check "A: SUBMIT X1 -> OK;QUEUED" wait_for "$OUT/client_A.log" "OK;QUEUED" 5
check "B: SUBMIT X2 -> OK;QUEUED" wait_for "$OUT/client_B.log" "OK;QUEUED" 5
check "C: PROBE під час друку -> OK;t3c" wait_for "$OUT/client_C.log" "OK;t3c" 10
send C "LIST"
check "C: LIST повертається під час друку (є PRINTING)" wait_for "$OUT/client_C.log" "PRINTING" 5
check "обидва завдання надруковано (2 x PRINT_DONE)" \
  bash -c "for i in \$(seq 100); do [ \$(grep -c ',PRINT_DONE,' '$OUT/journal.csv') -ge 2 ] && exit 0; sleep 0.05; done; exit 1"
send C "LIST"
check "C: фінальний LIST: X1 і X2 DONE" wait_for "$OUT/client_C.log" "X1:DONE.*X2:DONE|X2:DONE.*X1:DONE" 5
for id in A B C; do close_client "$id"; done
stop_server

note "  --- ASSIGN / PRINT у журналі ---"; grep -E "ASSIGN|PRINT_" "$OUT/journal.csv" | tee -a "$REPORT"
check "кожне завдання призначене рівно один раз" \
  bash -c "test \"\$(grep ',ASSIGN,' '$OUT/journal.csv' | sed 's/.*ASSIGN,\([^-]*\)->.*/\1/' | sort | uniq -d | wc -l)\" -eq 0"
check "X1 і X2 — на різних принтерах" \
  bash -c "test \"\$(grep ',ASSIGN,' '$OUT/journal.csv' | sed 's/.*->//' | sort -u | wc -l)\" -eq 2"
finish
