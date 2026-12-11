#!/usr/bin/env bash
# tests/common.sh — спільні функції для тестів T1–T6 і перевірки завершення. Студент 3.
# Підключається з інших скриптів:  source "$(dirname "$0")/common.sh"
#
# Принципи:
#   * кожен тест запускає СВІЖИЙ сервер (чистий стан) і зупиняє його через SIGTERM;
#   * усі файли тесту — у results/<TEST>/ (journal.csv, print.csv, server.out, client_*.log, report.txt);
#   * очікування — за ФАКТИЧНОЮ подією (рядок у журналі/виводі) з тайм-аутом, а не довільний sleep;
#   * інтерактивні клієнти отримують команди через іменований канал (FIFO) на stdin,
#     тому всі три сеанси лишаються відкритими одночасно.

set -u
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
PORT=${PORT:-50707}
cd "$ROOT" || exit 1

declare -A CPID   # PID процесу клієнта за його ID
declare -A CFD    # дескриптор запису у FIFO клієнта
FAILS=0
PASSES=0

# init_test NAME — підготувати каталог результатів
init_test() {
  TEST=$1
  OUT="$ROOT/results/$TEST"
  rm -rf "$OUT"; mkdir -p "$OUT"
  REPORT="$OUT/report.txt"
  : > "$REPORT"
  note "===== $TEST  ($(date '+%F %T'))  port=$PORT ====="
}

note() { echo "$*" | tee -a "$REPORT"; }

check() {  # check "опис" команда...  -> PASS/FAIL
  local what=$1; shift
  if "$@" >/dev/null 2>&1; then PASSES=$((PASSES+1)); note "  [PASS] $what"
  else FAILS=$((FAILS+1)); note "  [FAIL] $what"; fi
}

# wait_for FILE PATTERN [TIMEOUT_S] — чекати, поки в файлі з'явиться рядок (grep -E)
wait_for() {
  local file=$1 pat=$2 t=${3:-10} i=0
  while [ $i -lt $((t*20)) ]; do
    grep -Eq -- "$pat" "$file" 2>/dev/null && return 0
    sleep 0.05; i=$((i+1))
  done
  return 1
}

# start_server — запустити ./server; встановлює SPID і HPID (PID помічника)
start_server() {
  if ss -tln 2>/dev/null | grep -q ":$PORT "; then
    echo "Порт $PORT зайнятий (старий сервер?). Зупиніть його: pkill -x server"; exit 1
  fi
  ./server --port "$PORT" --journal "$OUT/journal.csv" > "$OUT/server.out" 2>&1 &
  SPID=$!
  if ! wait_for "$OUT/server.out" "listening" 5; then
    note "  [FAIL] сервер не запустився"; cat "$OUT/server.out"; exit 1
  fi
  HPID=$(sed -n 's/.*helper pid=\([0-9]*\).*/\1/p' "$OUT/server.out" | head -1)
  note "  server pid=$SPID, helper pid=$HPID"
}

# stop_server — SIGTERM і очікування завершення; SRC = код виходу сервера
stop_server() {
  kill -TERM "$SPID" 2>/dev/null
  wait "$SPID" 2>/dev/null; SRC=$?
  note "  server завершився, код виходу $SRC"
}

# start_client ID — інтерактивний клієнт; команди подаються через FIFO $OUT/in_ID
start_client() {
  local id=$1 fifo="$OUT/in_$1" fd
  rm -f "$fifo"; mkfifo "$fifo"
  # Підоболонка спершу закриває успадковані кінці запису FIFO ІНШИХ клієнтів, інакше
  # той клієнт ніколи не отримає EOF (та сама проблема, що й з незакритими кінцями pipe).
  (
    for f in "${CFD[@]}"; do eval "exec $f>&-"; done
    exec ./client --port "$PORT" --id "$id" < "$fifo" > "$OUT/client_$id.log" 2>&1
  ) &
  CPID[$id]=$!
  exec {fd}>"$fifo"          # відкриваємо FIFO на запис: клієнт стартує й чекає команд
  CFD[$id]=$fd
  wait_for "$OUT/client_$id.log" "підключено|відхилено|Не вдалося" 5
}

send() { echo "$2" >&"${CFD[$1]}"; }        # send ID "КОМАНДА"

# close_client ID — закрити stdin клієнта (EOF): клієнт сам надішле QUIT і завершиться
close_client() {
  local id=$1
  if [ -n "${CFD[$id]:-}" ]; then local fd=${CFD[$id]}; exec {fd}>&-; unset "CFD[$id]"; fi
  wait "${CPID[$id]}" 2>/dev/null
}

# kill_client ID — завершити клієнта БЕЗ QUIT (SIGKILL), для T5
kill_client() {
  local id=$1
  kill -KILL "${CPID[$id]}" 2>/dev/null
  wait "${CPID[$id]}" 2>/dev/null
  if [ -n "${CFD[$id]:-}" ]; then local fd=${CFD[$id]}; exec {fd}>&-; unset "CFD[$id]"; fi
}

show_procs() {  # PID усіх компонентів (T1, звіт)
  note "  --- процеси (ps) ---"
  ps -o pid,ppid,stat,cmd -C server,client,helper | tee -a "$REPORT"
}

no_zombies() { ! ps -eo stat,comm | awk '$1 ~ /^Z/' | grep -Eq 'server|client|helper'; }

finish() {
  note "  Підсумок $TEST: PASS=$PASSES FAIL=$FAILS"
  [ "$FAILS" -eq 0 ]
}
