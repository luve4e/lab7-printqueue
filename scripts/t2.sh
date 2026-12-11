#!/usr/bin/env bash
# T2: контрольний сценарій. Запуск з кореня репозиторію, сервер уже працює на ЧИСТОМУ стані:
#   ./server --port 50707 &      далі:  bash scripts/t2.sh [порт] [каталог_результатів]
set -u
PORT=${1:-50707}
OUT=${2:-results/T2}
DIR=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
rm -rf "$OUT/sync"
pids=()
for id in A B C; do
  ./client --port "$PORT" --id "$id" --script "$DIR/t2_$id.txt" --sync-dir "$OUT/sync" \
      > "$OUT/client_$id.log" 2>&1 &
  pids+=($!)
done
rc=0
for p in "${pids[@]}"; do wait "$p" || rc=1; done
for id in A B C; do echo "=== client $id ==="; cat "$OUT/client_$id.log"; done
[ $rc -eq 0 ] && echo "T2: усі EXPECT пройшли" || echo "T2: є провали (див. $OUT)"
exit $rc
