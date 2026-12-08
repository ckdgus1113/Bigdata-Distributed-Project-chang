"""시간별 gzip JSON → 월별 Parquet 변환 (명시적 스키마, 필요한 이벤트·컬럼만).

예)
  python src/convert.py --month 2026-01
  python src/convert.py --month 2026-01 --delete-raw       # 변환 성공 후 그 달 원본 삭제
  python src/convert.py --start 2026-01-15 --end 2026-01-15  # 하루치 시험 변환

출력: data/parquet/events/month=YYYY-MM/date=YYYY-MM-DD/part-*.parquet
      (WatchEvent, ForkEvent만, 컬럼 9개)
기록: results/convert_log.csv (파일 수, 입력·출력 용량, 행 수, 걸린 시간)
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
import time
from datetime import datetime

sys.path.insert(0, os.path.dirname(__file__))
from common import (TARGET_TYPES, event_schema, get_spark, human_bytes,  # noqa: E402
                    month_range, parse_day, raw_files)


def dir_size(path: str) -> int:
    total = 0
    for root, _, files in os.walk(path):
        total += sum(os.path.getsize(os.path.join(root, f)) for f in files)
    return total


def build_events(spark, files: list[str]):
    from pyspark.sql import functions as F

    df = (spark.read.schema(event_schema())
          .option("mode", "DROPMALFORMED")  # 깨진 줄은 버린다
          .json(files))
    ts = F.to_timestamp("created_at")
    return (df.where(F.col("type").isin(*TARGET_TYPES))
              .select(
                  F.col("id").alias("event_id"),
                  "type",
                  F.col("actor.id").alias("actor_id"),
                  F.col("actor.login").alias("actor_login"),
                  F.col("repo.id").alias("repo_id"),
                  F.col("repo.name").alias("repo_name"),
                  ts.alias("created_at"),
                  F.date_format(ts, "yyyy-MM").alias("month"),
                  F.to_date(ts).cast("string").alias("date"),
              ))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--month")
    ap.add_argument("--start")
    ap.add_argument("--end")
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--out", default="data/parquet/events")
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--driver-memory", default="4g")
    ap.add_argument("--dedup", action="store_true", help="event_id 기준 중복 제거 (셔플 추가)")
    ap.add_argument("--delete-raw", action="store_true", help="변환 성공 후 해당 기간 원본 삭제")
    ap.add_argument("--log", default="results/convert_log.csv")
    args = ap.parse_args()

    if args.month:
        start, end = month_range(args.month)
    elif args.start:
        start = parse_day(args.start)
        end = parse_day(args.end) if args.end else start
    else:
        ap.error("--month 또는 --start 를 지정하세요")

    files = raw_files(args.raw, start, end)
    if not files:
        sys.exit(f"[convert] {args.raw}에 {start}~{end} 파일이 없습니다")
    in_bytes = sum(os.path.getsize(f) for f in files)
    print(f"[convert] {start}~{end}: 파일 {len(files)}개, {human_bytes(in_bytes)}")

    spark = get_spark("gharchive-convert", args.master, args.driver_memory)
    t0 = time.time()
    events = build_events(spark, files)
    if args.dedup:
        events = events.dropDuplicates(["event_id"])
    # gzip은 분할이 안 되므로 입력 파티션 = 파일 수. 날짜별 폴더로 나눠 쓰면 이후 1일/1주 선택이 쉽다.
    (events.repartition("month", "date")
           .write.mode("overwrite")
           .partitionBy("month", "date")
           .parquet(args.out))
    elapsed = time.time() - t0

    from pyspark.sql import functions as F
    written = spark.read.parquet(args.out).where(
        (F.col("date") >= start.isoformat()) & (F.col("date") <= end.isoformat()))
    by_type = {r["type"]: r["count"] for r in written.groupBy("type").count().collect()}
    rows = sum(by_type.values())
    months = sorted({start.isoformat()[:7], end.isoformat()[:7]})
    out_bytes = sum(dir_size(os.path.join(args.out, f"month={m}")) for m in months)
    spark.stop()

    print(f"[convert] {elapsed:.1f}s, 출력 {rows:,}행 {by_type}, Parquet {human_bytes(out_bytes)} "
          f"(입력 대비 {out_bytes / in_bytes:.1%})")

    os.makedirs(os.path.dirname(args.log) or ".", exist_ok=True)
    new = not os.path.exists(args.log)
    with open(args.log, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["start", "end", "files", "input_bytes", "rows", "watch_events", "fork_events",
                        "parquet_bytes_month", "seconds", "master", "logged_at"])
        w.writerow([start, end, len(files), in_bytes, rows, by_type.get("WatchEvent", 0),
                    by_type.get("ForkEvent", 0), out_bytes, round(elapsed, 2), args.master,
                    datetime.now().isoformat(timespec="seconds")])

    if args.delete_raw:
        for f in files:
            os.remove(f)
        print(f"[convert] 원본 {len(files)}개 삭제 ({human_bytes(in_bytes)} 확보)")


if __name__ == "__main__":
    main()
