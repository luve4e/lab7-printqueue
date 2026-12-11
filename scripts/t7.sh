#!/usr/bin/env bash
# T7: для N = 1, 5, 10 по RUNS прогонів; ПЕРЕД КОЖНИМ прогоном сервер перезапускається.
# Запуск з кореня репозиторію після make:  bash scripts/t7.sh     (PORT, RUNS, OUT — змінні середовища)
set -u
PORT=${PORT:-50707}
RUNS=${RUNS:-3}
OUT=${OUT:-results/T7}
mkdir -p "$OUT"
echo "N,run,S,E,T_s,rtt_ms,S_per_s,cpu_ms,rss_kb,cpu_pct" > "$OUT/runs.csv"
for N in 1 5 10; do
  for r in $(seq 1 "$RUNS"); do
    tag="${N}_${r}"
    ./server --port "$PORT" --journal "$OUT/journal_$tag.csv" > "$OUT/server_$tag.out" 2>&1 &
    SPID=$!
    # чекаємо фактичної готовності сервера (рядок "listening" у його виводі)
    until grep -q listening "$OUT/server_$tag.out" 2>/dev/null; do
      kill -0 "$SPID" 2>/dev/null || { echo "сервер не запустився"; exit 1; }
      sleep 0.05
    done
    ./client --port "$PORT" --t7 "$N" | tee "$OUT/client_$tag.txt"
    echo "$N,$r,$(grep '^CSV,' "$OUT/client_$tag.txt" | cut -d, -f3-)" >> "$OUT/runs.csv"
    kill -TERM "$SPID"; wait "$SPID" 2>/dev/null
  done
done
echo; echo "=== Середнє за прогонами (таблиця 19) ==="
awk -F, 'NR>1 { n=$1; c[n]++; for(i=3;i<=10;i++) s[n,i]+=$i;
                if(!(n in mn)||$6<mn[n]) mn[n]=$6; if($6>mx[n]) mx[n]=$6 }
         END { printf "%-3s %-9s %-8s %-10s %-9s %-8s %-9s %-7s %s\n","N","S/E","T,с","RTT,мс","S/T","CPU,мс","RAM,КБ","CPU%","RTT[min-max]";
               for(n in c) printf "%-3s %-9s %-8.3f %-10.3f %-9.1f %-8.0f %-9.0f %-7.1f %.3f-%.3f\n", n, sprintf("%.0f/%.0f",s[n,3]/c[n],s[n,4]/c[n]), s[n,5]/c[n], s[n,6]/c[n], s[n,7]/c[n], s[n,8]/c[n], s[n,9]/c[n], s[n,10]/c[n], mn[n], mx[n] }' "$OUT/runs.csv" | sort -n
