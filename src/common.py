"""공통 설정: 명시적 스키마, SparkSession 생성, 날짜/파일 유틸."""
from __future__ import annotations

import glob
import os
import re
from datetime import date, datetime, timedelta

# GH Archive 시간별 파일 이름: YYYY-MM-DD-H.json.gz (H는 0~23, 앞자리 0 없음, UTC 기준)
FILE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$")

TARGET_TYPES = ("WatchEvent", "ForkEvent")


def event_schema():
    """스키마 추론 대신 쓰는 명시적 스키마.

    GH Archive 한 줄에는 payload(이벤트마다 구조가 다른 중첩 JSON)까지 들어 있지만,
    분석에 필요한 필드만 지정하면 Spark가 나머지 필드는 파싱하지 않고 버린다.
    스키마 추론(samplingRatio=1.0)은 전체 파일을 한 번 더 읽어야 하므로 피한다.
    """
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    return StructType([
        StructField("id", StringType()),
        StructField("type", StringType()),
        StructField("actor", StructType([
            StructField("id", LongType()),
            StructField("login", StringType()),
        ])),
        StructField("repo", StructType([
            StructField("id", LongType()),
            StructField("name", StringType()),
        ])),
        StructField("created_at", StringType()),
    ])


def get_spark(app: str, master: str = "local[*]", driver_memory: str = "4g",
              shuffle_partitions: int | None = None, log_level: str = "WARN"):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")  # 파일 이름의 시간(UTC)과 날짜를 맞춘다
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # month=2026-01/date=2026-01-15 폴더 이름을 문자열 그대로 읽는다(날짜형 자동 변환 방지)
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if shuffle_partitions:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)
    return spark


def parse_day(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def month_range(month: str) -> tuple[date, date]:
    """'2026-01' -> (2026-01-01, 2026-01-31)"""
    first = datetime.strptime(month + "-01", "%Y-%m-%d").date()
    nxt = (first.replace(day=28) + timedelta(days=4)).replace(day=1)
    return first, nxt - timedelta(days=1)


def days_between(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def raw_files(raw_dir: str, start: date | None = None, end: date | None = None) -> list[str]:
    """raw_dir 안에서 [start, end] 기간의 시간별 파일을 날짜·시간 순서로 돌려준다."""
    out = []
    for path in glob.glob(os.path.join(raw_dir, "*.json.gz")):
        m = FILE_RE.search(os.path.basename(path))
        if not m:
            continue
        d = parse_day(m.group(1))
        if (start and d < start) or (end and d > end):
            continue
        out.append((d, int(m.group(2)), path))
    out.sort()
    return [p for _, _, p in out]


def human_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}PB"
