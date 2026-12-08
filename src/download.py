"""GH Archive 시간별 파일 자동 수집.

예)
  python src/download.py --month 2026-01                 # 1월 전체(약 744개 파일)
  python src/download.py --start 2026-01-15 --end 2026-01-15   # 하루치 24개
  python src/download.py --start 2026-01-15 --end 2026-01-15 --hours 0-5

- 이미 받은 파일(gzip 무결성 확인 통과)은 건너뛴다 → 중간에 끊겨도 다시 실행하면 이어서 받는다.
- 받다가 끊긴 파일은 .part로 남고, 다음 시도에서 Range 요청으로 이어 받는다.
- GH Archive에는 일부 시간 파일이 없는 경우(404)가 있어, 실패 목록을 manifest에 남긴다.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import os
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

sys.path.insert(0, os.path.dirname(__file__))
from common import days_between, human_bytes, month_range, parse_day  # noqa: E402

BASE_URL = "https://data.gharchive.org/{day}-{hour}.json.gz"
USER_AGENT = "gharchive-course-project/1.0"


def gzip_ok(path: str) -> bool:
    """파일 끝까지 압축을 풀어 보며 손상 여부 확인 (부분 다운로드 감지)."""
    try:
        with gzip.open(path, "rb") as f:
            while f.read(8 << 20):
                pass
        return True
    except (OSError, EOFError):
        return False


def fetch(url: str, dest: str, retries: int = 5, timeout: int = 120) -> tuple[str, int, str]:
    if os.path.exists(dest) and gzip_ok(dest):
        return dest, os.path.getsize(dest), "skipped"
    part = dest + ".part"
    last_err = ""
    for attempt in range(1, retries + 1):
        have = os.path.getsize(part) if os.path.exists(part) else 0
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        if have:
            req.add_header("Range", f"bytes={have}-")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                mode = "ab" if (have and resp.status == 206) else "wb"
                with open(part, mode) as f:
                    while True:
                        chunk = resp.read(1 << 20)
                        if not chunk:
                            break
                        f.write(chunk)
            if gzip_ok(part):
                os.replace(part, dest)
                return dest, os.path.getsize(dest), "ok"
            last_err = "corrupt gzip"
            os.remove(part)  # 처음부터 다시
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return dest, 0, "missing(404)"
            if e.code == 416:  # 이미 끝까지 받은 .part
                if gzip_ok(part):
                    os.replace(part, dest)
                    return dest, os.path.getsize(dest), "ok"
                os.remove(part)
            last_err = f"HTTP {e.code}"
        except Exception as e:  # 네트워크 끊김 등: .part를 남기고 이어받기
            last_err = f"{type(e).__name__}: {e}"
        time.sleep(min(2 ** attempt, 30))
    return dest, 0, f"failed({last_err})"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--month", help="YYYY-MM (이 달 전체)")
    ap.add_argument("--start", help="YYYY-MM-DD")
    ap.add_argument("--end", help="YYYY-MM-DD (포함)")
    ap.add_argument("--hours", default="0-23", help="시간 범위, 예: 0-23 또는 0-5")
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--workers", type=int, default=8, help="동시 다운로드 수")
    ap.add_argument("--manifest", default="results/download_manifest.csv")
    args = ap.parse_args()

    if args.month:
        start, end = month_range(args.month)
    elif args.start:
        start = parse_day(args.start)
        end = parse_day(args.end) if args.end else start
    else:
        ap.error("--month 또는 --start 를 지정하세요")
    h0, h1 = (int(x) for x in args.hours.split("-"))

    os.makedirs(args.out, exist_ok=True)
    os.makedirs(os.path.dirname(args.manifest) or ".", exist_ok=True)
    jobs = [(BASE_URL.format(day=d.isoformat(), hour=h), os.path.join(args.out, f"{d.isoformat()}-{h}.json.gz"))
            for d in days_between(start, end) for h in range(h0, h1 + 1)]
    print(f"[download] {start} ~ {end}, {len(jobs)}개 파일, 동시 {args.workers}개 → {args.out}")

    t0 = time.time()
    total, done, problems = 0, 0, []
    new_manifest = not os.path.exists(args.manifest)
    with open(args.manifest, "a", newline="") as mf, ThreadPoolExecutor(args.workers) as pool:
        w = csv.writer(mf)
        if new_manifest:
            w.writerow(["file", "bytes", "status", "logged_at"])
        futures = [pool.submit(fetch, url, dest) for url, dest in jobs]
        for fut in as_completed(futures):
            dest, size, status = fut.result()
            done += 1
            total += size
            w.writerow([os.path.basename(dest), size, status, datetime.now().isoformat(timespec="seconds")])
            if not status.startswith(("ok", "skipped")):
                problems.append((os.path.basename(dest), status))
            if done % 24 == 0 or done == len(jobs):
                el = time.time() - t0
                print(f"  {done}/{len(jobs)} 완료, 누적 {human_bytes(total)}, {el:.0f}s 경과", flush=True)

    print(f"[download] 끝: {human_bytes(total)}, {time.time() - t0:.0f}s, 문제 {len(problems)}개")
    for name, st in problems:
        print(f"  - {name}: {st}")


if __name__ == "__main__":
    main()
