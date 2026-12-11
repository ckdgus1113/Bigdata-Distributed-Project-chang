#!/usr/bin/env bash
# 전체 파이프라인: 월별 [수집 → Parquet 변환 → (기준 월만) 성능 비교 → 원본 삭제] → 분석 → 그래프
# 사용: ./run_all.sh                       (기본: 2026-01, 2026-02)
#       MONTHS="2026-01 2026-02 2026-03" ./run_all.sh   (3월까지 확장)
#       nohup ./run_all.sh > logs/run_all.log 2>&1 &   (백그라운드로 밤새 실행)
#       HOURS=0-0 ./run_all.sh                (리허설: 날마다 0시 파일 1개만, 약 2GB)
set -euo pipefail
cd "$(dirname "$0")"

MONTHS="${MONTHS:-2026-01 2026-02}"
BENCH_MONTH="${BENCH_MONTH:-2026-01}"   # JSON 원본이 필요한 성능 비교는 이 달 원본을 지우기 전에 실행
REPEAT="${REPEAT:-3}"
HOURS="${HOURS:-0-23}"                 # 하루 중 받을 시간 범위
KEEP_RAW="${KEEP_RAW:-0}"               # 1이면 원본을 지우지 않음
METRIC="${METRIC:-events}"              # 성능 비교 Top 10 기준: events(WatchEvent 건수) 또는 stars(analyze.py와 같은 기준)
MAX_CORES="${MAX_CORES:-}"              # 예: 4 → 1·2·4코어만 그린 그래프(results/figures_4core/)도 만듦
PY="${PY:-python}"
mkdir -p logs results

for m in $MONTHS; do
  echo "===== $m: 수집 ($(date '+%F %T')) ====="
  $PY src/download.py --month "$m" --hours "$HOURS" 2>&1 | tee -a "logs/download_$m.log"
  echo "===== $m: Parquet 변환 ($(date '+%F %T')) ====="
  $PY src/convert.py --month "$m" 2>&1 | grep --line-buffered -v "JAVA_TOOL_OPTIONS" | tee -a "logs/convert_$m.log"
  if [ "$m" = "$BENCH_MONTH" ]; then
    echo "===== $m: 성능 비교 ($(date '+%F %T')) ====="
    $PY src/benchmark.py --month "$m" --repeat "$REPEAT" --metric "$METRIC" 2>&1 | grep --line-buffered -v "JAVA_TOOL_OPTIONS" | tee -a logs/benchmark.log
  fi
  if [ "$KEEP_RAW" != "1" ]; then
    echo "===== $m: 원본 삭제 (디스크 사용량을 한 달 분량으로 제한) ====="
    rm -f data/raw/"$m"-*.json.gz
  fi
done

echo "===== 분석 ($(date '+%F %T')) ====="
$PY src/analyze.py --compare-methods 2>&1 | grep --line-buffered -v "JAVA_TOOL_OPTIONS" | tee logs/analyze.log
$PY src/plots.py ${MAX_CORES:+--max-cores "$MAX_CORES"}
echo "===== 끝 ($(date '+%F %T')): results/summary.md, results/figures/ 확인 ====="
