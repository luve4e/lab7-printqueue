#!/usr/bin/env bash
# T4: валідація. Сервер має бути запущений на ЧИСТОМУ стані (таблиця завдань порожня).
#   bash scripts/t4.sh [порт] [каталог_результатів]
PORT=${1:-50707}
OUT=${2:-results/T4}
DIR=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
./client --port "$PORT" --id A --script "$DIR/t4.txt" 2>&1 | tee "$OUT/client_A.log"
exit "${PIPESTATUS[0]}"
