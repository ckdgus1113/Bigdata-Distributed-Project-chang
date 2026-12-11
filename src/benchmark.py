"""pandas 대 Spark 성능 비교, 코어 수·셔플 파티션 수에 따른 속도 향상 측정.

모든 실험은 같은 집계를 한다: 저장소 이름별로 세어 Top 10 (동점은 이름순).
엔진마다 결과 Top 10이 같은지도 확인한다. 세는 기준은 --metric 으로 고른다.
  events (기본)  WatchEvent 건수, 봇 포함. results/benchmark.csv의 본 실행 수치는 이 기준으로 쟀다.
  stars          analyze.py와 같은 기준: 로그인이 [bot]으로 끝나는 계정 제외, 고유 사용자 수(중복 스타 1회).
                 1개월 Top 10이 results/monthly_top.csv의 그 달 Top 10과 같아진다
                 (analyze.py는 repo_id로 묶으므로 이름이 바뀐 저장소가 있으면 드물게 다를 수 있음).

실험 종류 (--exp, 여러 개 가능)
  size        pandas/Spark × JSON/Parquet × 1일/1주/1개월, 코어 전부 사용
  cores       Spark, 1개월, local[1], local[2], local[4] ... → 속도 향상 S=T1/Tp, 효율 E=S/p
  partitions  Spark, 1개월, spark.sql.shuffle.partitions = 1,4,16,64,200 ...

예)
  python src/benchmark.py --month 2026-01 --exp size cores partitions
  python src/benchmark.py --month 2026-01 --exp size --skip pandas-json-month   # 오래 걸리는 조합 제외

- JSON 실험은 원본(data/raw)이 그 달 분량만큼 남아 있어야 한다 → run_all.sh는 1월 원본을
  벤치마크가 끝난 뒤에 지운다.
- 각 측정은 별도 프로세스(새 JVM)에서 실행한다. local[N]은 실행 중에 바꿀 수 없기 때문이다.
- 시간은 세션 시작(JVM 기동)을 뺀 집계 자체의 시간이고, startup_s 열에 기동 시간을 따로 남긴다.
- 결과: results/benchmark.csv (실행마다 한 줄, 같은 조건은 --repeat 번 반복), --metric stars면 benchmark_stars.csv
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import time
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(__file__))
from common import month_range, parse_day, raw_files  # noqa: E402

TOPK = 10


# --------------------------------------------------------------------------- 집계 구현
METRIC = "events"  # worker()가 --metric 값으로 바꾼다


def _not_bot_pd(login):
    """analyze.py와 같게: 로그인이 [bot]으로 끝나면 제외, 로그인이 비어 있는 줄도 제외(Spark 필터와 동일)."""
    return login.str.endswith("[bot]").eq(False)


def pandas_json(files, start, end, parquet):
    """pandas 단일 프로세스: gzip JSON을 10만 줄씩 읽어 WatchEvent를 저장소별로 센다.
    (한 번에 다 읽으면 1개월 분량은 메모리가 부족하므로 청크 단위로 처리)"""
    import pandas as pd
    parts, rows = [], 0
    for f in files:
        for chunk in pd.read_json(f, lines=True, compression="gzip", chunksize=100_000, dtype=False):
            w = chunk.loc[chunk["type"] == "WatchEvent"]
            repo = w["repo"].str.get("name")
            if METRIC == "events":
                rows += len(repo)
                parts.append(repo.value_counts())
            else:
                login = w["actor"].str.get("login")
                keep = _not_bot_pd(login)
                pairs = pd.DataFrame({"repo": repo[keep], "actor_id": w.loc[keep, "actor"].str.get("id")})
                rows += len(pairs)
                parts.append(pairs.drop_duplicates())  # 청크마다 줄여 두고 마지막에 한 번 더 중복 제거
    if METRIC == "events":
        counts = pd.concat(parts).groupby(level=0).sum()
    else:
        counts = pd.concat(parts).drop_duplicates()["repo"].value_counts()
    return _pandas_top(counts), rows, None


def pandas_parquet(files, start, end, parquet):
    import pandas as pd
    cols = ["repo_name"] if METRIC == "events" else ["repo_name", "actor_id", "actor_login"]
    df = pd.read_parquet(parquet, columns=cols,
                         filters=[("type", "==", "WatchEvent"),
                                  ("date", ">=", start.isoformat()), ("date", "<=", end.isoformat())])
    if METRIC == "events":
        return _pandas_top(df["repo_name"].value_counts()), len(df), None
    df = df[_not_bot_pd(df["actor_login"])]
    counts = df[["repo_name", "actor_id"]].drop_duplicates()["repo_name"].value_counts()
    return _pandas_top(counts), len(df), None


def _pandas_top(counts):
    s = counts.rename_axis("repo").reset_index(name="n")
    s = s.sort_values(["n", "repo"], ascending=[False, True]).head(TOPK)
    return [(r.repo, int(r.n)) for r in s.itertuples()]


def spark_json(spark, files, start, end, parquet):
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType
    fields = [StructField("type", StringType()),
              StructField("repo", StructType([StructField("name", StringType())]))]
    if METRIC == "stars":
        fields.append(StructField("actor", StructType([StructField("id", LongType()),
                                                       StructField("login", StringType())])))
    df = spark.read.schema(StructType(fields)).json(files).where(F.col("type") == "WatchEvent")
    cols = [F.col("repo.name").alias("repo")]
    if METRIC == "stars":
        cols += [F.col("actor.id").alias("actor_id"), F.col("actor.login").alias("actor_login")]
    return _spark_top(df.select(*cols))


def spark_parquet(spark, files, start, end, parquet):
    from pyspark.sql import functions as F
    df = (spark.read.parquet(parquet)
          .where((F.col("type") == "WatchEvent")
                 & (F.col("date") >= start.isoformat()) & (F.col("date") <= end.isoformat())))
    cols = [F.col("repo_name").alias("repo")]
    if METRIC == "stars":
        cols += ["actor_id", "actor_login"]
    return _spark_top(df.select(*cols))


def _spark_top(df):
    from pyspark.sql import functions as F
    if METRIC == "events":
        counts = df.groupBy("repo").agg(F.count("*").alias("n")).cache()
        rows = counts.agg(F.sum("n")).first()[0] or 0
    else:  # analyze.py와 같은 기준: 봇 제외, 고유 사용자 수
        df = df.where(~F.col("actor_login").endswith("[bot]"))
        counts = df.groupBy("repo").agg(F.countDistinct("actor_id").alias("n"),
                                        F.count("*").alias("events")).cache()
        rows = counts.agg(F.sum("events")).first()[0] or 0
    top = counts.orderBy(F.desc("n"), F.asc("repo")).limit(TOPK).collect()
    counts.unpersist()
    return [(r["repo"], int(r["n"])) for r in top], int(rows), df.rdd.getNumPartitions()


# --------------------------------------------------------------------------- 한 번 측정 (자식 프로세스)
def worker(cfg: dict):
    global METRIC
    METRIC = cfg.get("metric", "events")
    start, end = parse_day(cfg["start"]), parse_day(cfg["end"])
    files = raw_files(cfg["raw"], start, end) if cfg["fmt"] == "json" else []
    out = []
    if cfg["engine"] == "pandas":
        fn = pandas_json if cfg["fmt"] == "json" else pandas_parquet
        for i in range(cfg["repeat"]):
            t = time.perf_counter()
            top, rows, nparts = fn(files, start, end, cfg["parquet"])
            out.append({"run": i + 1, "seconds": time.perf_counter() - t, "rows": rows,
                        "input_partitions": nparts, "top": top, "startup_s": 0.0})
    else:
        sys.path.insert(0, os.path.dirname(__file__))
        from common import get_spark
        t = time.perf_counter()
        spark = get_spark("bench", f"local[{cfg['cores']}]", cfg["driver_memory"],
                          shuffle_partitions=cfg["shuffle_partitions"], log_level="ERROR")
        spark.range(1).count()  # JVM 워밍업
        startup = time.perf_counter() - t
        fn = spark_json if cfg["fmt"] == "json" else spark_parquet
        for i in range(cfg["repeat"]):
            t = time.perf_counter()
            top, rows, nparts = fn(spark, files, start, end, cfg["parquet"])
            out.append({"run": i + 1, "seconds": time.perf_counter() - t, "rows": rows,
                        "input_partitions": nparts, "top": top, "startup_s": startup})
        spark.stop()
    print("@@RESULT@@" + json.dumps(out, ensure_ascii=False))


# --------------------------------------------------------------------------- 실험 계획·실행
def size_windows(month: str, day: str | None):
    m0, m1 = month_range(month)
    d = parse_day(day) if day else m0 + timedelta(days=14)
    w_end = min(d + timedelta(days=6), m1)
    return {"day": (d, d), "week": (d, w_end), "month": (m0, m1)}


def input_bytes(fmt, raw, parquet, start, end):
    if fmt == "json":
        return sum(os.path.getsize(f) for f in raw_files(raw, start, end)), len(raw_files(raw, start, end))
    total, n = 0, 0
    for dirpath, _, fs in os.walk(parquet):
        base = os.path.basename(dirpath)
        if base.startswith("date=") and start.isoformat() <= base[5:] <= end.isoformat():
            total += sum(os.path.getsize(os.path.join(dirpath, f)) for f in fs if f.endswith(".parquet"))
            n += sum(1 for f in fs if f.endswith(".parquet"))
    return total, n


def plan(args):
    wins = size_windows(args.month, args.day)
    ncpu = os.cpu_count() or 1
    jobs = []
    if "size" in args.exp:
        for size in ("day", "week", "month"):
            for engine in ("pandas", "spark"):
                for fmt in ("json", "parquet"):
                    jobs.append(dict(exp="size", engine=engine, fmt=fmt, size=size, cores=ncpu if engine == "spark" else 1,
                                     shuffle_partitions=args.base_partitions))
    if "cores" in args.exp:
        cores = sorted({c for c in [1, 2, 4, 8, 16, 32] if c <= ncpu} | {ncpu})
        for fmt in args.formats:
            for c in cores:
                jobs.append(dict(exp="cores", engine="spark", fmt=fmt, size=args.scale_size, cores=c,
                                 shuffle_partitions=args.base_partitions))
    if "partitions" in args.exp:
        for fmt in args.formats:
            for p in args.partitions:
                jobs.append(dict(exp="partitions", engine="spark", fmt=fmt, size=args.scale_size, cores=ncpu,
                                 shuffle_partitions=p))
    for j in jobs:
        s, e = wins[j["size"]]
        j.update(start=s.isoformat(), end=e.isoformat())
    skip = set(args.skip or [])
    return [j for j in jobs if f"{j['engine']}-{j['fmt']}-{j['size']}" not in skip]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--month", help="기준 월 YYYY-MM")
    ap.add_argument("--day", help="1일/1주 실험의 시작일 (기본: 그 달 15일)")
    ap.add_argument("--exp", nargs="+", default=["size", "cores", "partitions"],
                    choices=["size", "cores", "partitions"])
    ap.add_argument("--formats", nargs="+", default=["json", "parquet"], help="cores/partitions 실험 입력 형식")
    ap.add_argument("--scale-size", default="month", choices=["day", "week", "month"],
                    help="cores/partitions 실험 데이터 크기")
    ap.add_argument("--partitions", nargs="+", type=int, default=[1, 4, 16, 64, 200])
    ap.add_argument("--base-partitions", type=int, default=None,
                    help="size/cores 실험의 spark.sql.shuffle.partitions (기본: Spark 기본값 200)")
    ap.add_argument("--metric", default="events", choices=["events", "stars"],
                    help="Top 10 기준: events=WatchEvent 건수(봇 포함, 본 실행 수치), stars=analyze.py와 같은 기준")
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--heavy-repeat", type=int, default=1, help="JSON 1주·1개월 측정의 반복 횟수")
    ap.add_argument("--skip", nargs="*", help="건너뛸 조합, 예: pandas-json-month")
    ap.add_argument("--timeout", type=int, default=4 * 3600, help="측정 하나당 제한 시간(초)")
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--parquet", default="data/parquet/events")
    ap.add_argument("--driver-memory", default="6g")
    ap.add_argument("--out", default=None,
                    help="기본: results/benchmark.csv (events), results/benchmark_stars.csv (stars) — 기준이 섞이지 않게 파일을 나눔")
    ap.add_argument("--dry-run", action="store_true", help="실행할 측정 목록만 출력")
    ap.add_argument("--worker", help=argparse.SUPPRESS)
    args = ap.parse_args()

    if args.worker:
        worker(json.loads(args.worker))
        return
    if not args.month:
        ap.error("--month 를 지정하세요")

    if args.out is None:
        args.out = "results/benchmark.csv" if args.metric == "events" else f"results/benchmark_{args.metric}.csv"
    jobs = plan(args)
    print(f"[bench] 측정 {len(jobs)}개 × 반복 {args.repeat}회, Top 10 기준: {args.metric}")
    if args.dry_run:
        for j in jobs:
            print("  ", j)
        return

    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    new = not os.path.exists(args.out)
    reference = {}  # 크기별 정답 Top 10 (엔진 간 결과 일치 확인)
    with open(args.out, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["exp", "engine", "format", "size", "start", "end", "files", "input_bytes", "cores",
                        "shuffle_partitions", "input_partitions", "run", "seconds", "startup_s", "rows",
                        "top1", "top10_match", "status", "logged_at"])
        for i, j in enumerate(jobs, 1):
            s, e = parse_day(j["start"]), parse_day(j["end"])
            nbytes, nfiles = input_bytes(j["fmt"], args.raw, args.parquet, s, e)
            label = f"{j['exp']}: {j['engine']}-{j['fmt']} {j['size']}({j['start']}~{j['end']}) " \
                    f"cores={j['cores']} shuffle={j['shuffle_partitions'] or 'default'}"
            if nfiles == 0:
                print(f"[{i}/{len(jobs)}] {label} → 입력 없음, 건너뜀")
                continue
            # JSON 1주·1개월은 한 번에 수십 분~1시간이 걸리므로 반복 횟수를 따로 둔다
            heavy = j["fmt"] == "json" and j["size"] != "day"
            repeat = args.heavy_repeat if heavy else args.repeat
            cfg = dict(j, raw=args.raw, parquet=args.parquet, repeat=repeat, driver_memory=args.driver_memory,
                       metric=args.metric)
            env = dict(os.environ, PYSPARK_PYTHON=sys.executable)
            t0 = time.time()
            try:
                p = subprocess.run([sys.executable, __file__, "--worker", json.dumps(cfg)], capture_output=True,
                                   text=True, timeout=args.timeout, env=env)
                line = next((l for l in p.stdout.splitlines() if l.startswith("@@RESULT@@")), None)
                if line is None:
                    raise RuntimeError(p.stderr.strip().splitlines()[-1] if p.stderr.strip() else "no result")
                runs, status = json.loads(line[len("@@RESULT@@"):]), "ok"
            except subprocess.TimeoutExpired:
                runs, status = [{"run": 1, "seconds": time.time() - t0, "rows": None, "input_partitions": None,
                                 "top": [], "startup_s": None}], "timeout"
            except Exception as ex:  # noqa: BLE001
                runs, status = [{"run": 1, "seconds": None, "rows": None, "input_partitions": None, "top": [],
                                 "startup_s": None}], f"error: {ex}"[:200]
            now = datetime.now().isoformat(timespec="seconds")
            for r in runs:
                key = (j["start"], j["end"])
                match = ""
                if r["top"]:
                    reference.setdefault(key, r["top"])
                    match = r["top"] == reference[key]
                w.writerow([j["exp"], j["engine"], j["fmt"], j["size"], j["start"], j["end"], nfiles, nbytes,
                            j["cores"], "" if j["engine"] == "pandas" else (j["shuffle_partitions"] or 200),
                            r["input_partitions"], r["run"],
                            None if r["seconds"] is None else round(r["seconds"], 3),
                            None if r["startup_s"] is None else round(r["startup_s"], 2), r["rows"],
                            r["top"][0][0] if r["top"] else "", match, status, now])
            f.flush()
            secs = [r["seconds"] for r in runs if r["seconds"] is not None]
            med = f"{statistics.median(secs):.2f}s" if secs else "-"
            print(f"[{i}/{len(jobs)}] {label} → {status}, 중앙값 {med} ({nfiles}개 파일)", flush=True)
    print(f"[bench] 저장: {args.out}")


if __name__ == "__main__":
    main()
