#!/usr/bin/env bash
# Запуск усіх тестів по черзі з кореня репозиторію:  bash tests/run_all.sh
# Результати: results/T1 ... results/T6, results/SHUTDOWN, підсумок у results/summary.txt
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT" || exit 1
make >/dev/null || { echo "make failed"; exit 1; }
mkdir -p results
: > results/summary.txt
for t in t1 t2 t3 t4 t5 t6 check_shutdown; do
  if bash "tests/$t.sh"; then r=PASS; else r=FAIL; fi
  echo "$t: $r" | tee -a results/summary.txt
  echo
done
echo "=== Підсумок ==="; cat results/summary.txt
! grep -q FAIL results/summary.txt
