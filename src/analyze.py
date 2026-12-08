"""월별 인기 저장소 Top N과 월간 순위 변동 (Spark DataFrame + 윈도우 함수).

예)
  python src/analyze.py                     # 기본: Top 10, 봇 계정 제외
  python src/analyze.py --top 20 --compare-methods   # 수집량 편차 보정 방식 비교까지(선택)

입력: data/parquet/events (convert.py 결과)
출력 (results/):
  monthly_top.csv      월별 Top N: 순위, 스타 수, 포크 수, 월 전체 스타 대비 비중, 전월 순위, 변동, 상태
  dropped.csv          전월 Top N에 있었다가 이번 달 빠진 저장소와 이번 달 순위
  daily_stars.csv      일별 전체 스타 수, 스타를 받은 저장소 수, 이상 날짜 표시 (수집량 진단)
  method_overlap.csv   (--compare-methods) 원본 건수 / 일별 비중 정규화 / 이상 날짜 제외 Top N 겹침
  repo_profile.csv     월별 상위 W개(기본 100): 포크/스타 비율, 하루 집중도, 활동 일수, 그룹(RISING 등)
  group_summary.csv    그룹(RISING / CLIMBING / ESTABLISHED)별 특징 중앙값 비교
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from common import get_spark  # noqa: E402


def prev_month_col(F, col="month"):
    """'2026-02' -> '2026-01' (윈도우 lag 결과가 바로 전달인지 확인하는 데 사용)"""
    return F.date_format(F.add_months(F.to_date(F.concat(F.col(col), F.lit("-01"))), -1), "yyyy-MM")


def next_month_col(F, col="month"):
    return F.date_format(F.add_months(F.to_date(F.concat(F.col(col), F.lit("-01"))), 1), "yyyy-MM")


def monthly_scores(ev, F):
    """월·저장소별 스타(고유 사용자 수)와 포크 수.

    - 저장소 키는 repo_id: 이름이 바뀐 저장소도 하나로 묶고, 표시는 그 달 마지막 이름으로 한다.
    - 같은 사람이 한 달에 여러 번 스타(취소 후 재등록)를 눌러도 1로 센다(countDistinct).
    """
    watch = ev.where(F.col("type") == "WatchEvent")
    stars = (watch.groupBy("month", "repo_id")
                  .agg(F.countDistinct("actor_id").alias("stars"),
                       F.count("*").alias("watch_events"),
                       F.max_by("repo_name", "created_at").alias("repo_name")))
    forks = (ev.where(F.col("type") == "ForkEvent")
               .groupBy("month", "repo_id").agg(F.count("*").alias("forks")))
    return stars.join(forks, ["month", "repo_id"], "left").fillna(0, ["forks"])


def rank_months(monthly, F, W, score="stars"):
    """윈도우 함수로 월별 순위와 전월·다음 달 순위를 붙인다."""
    w_month = W.partitionBy("month").orderBy(F.desc(score), F.desc("forks"), F.asc("repo_id"))
    w_total = W.partitionBy("month")
    w_repo = W.partitionBy("repo_id").orderBy("month")
    ranked = (monthly
              .withColumn("rank", F.row_number().over(w_month))
              .withColumn("share_pct", F.round(100 * F.col(score) / F.sum(score).over(w_total), 4))
              .withColumn("_pm", F.lag("month").over(w_repo))
              .withColumn("_pr", F.lag("rank").over(w_repo))
              .withColumn("_nm", F.lead("month").over(w_repo))
              .withColumn("_nr", F.lead("rank").over(w_repo)))
    # lag/lead는 '그 저장소가 등장한 이전/다음 달'이므로 바로 전달/다음 달일 때만 순위로 인정
    return (ranked
            .withColumn("prev_rank", F.when(F.col("_pm") == prev_month_col(F), F.col("_pr")))
            .withColumn("next_rank", F.when(F.col("_nm") == next_month_col(F), F.col("_nr")))
            .drop("_pm", "_pr", "_nm", "_nr"))


AI_WORDS = {"claw", "openclaw", "skill", "skills", "agent", "agents", "agentic", "claude", "code", "opencode",
            "codex", "mcp", "llm", "gpt", "ai", "gemini", "copilot", "cursor", "prompt", "rag", "bot"}


def is_ai_theme(name: str) -> bool:
    """저장소 이름(소유자/이름)을 영문·숫자 단위로 쪼개 AI 에이전트 관련 단어가 있는지 본다(대략적 분류)."""
    import re
    toks = set(re.split(r"[^a-z0-9]+", name.lower()))
    return bool(toks & AI_WORDS) or "claw" in name.lower()


def extended_analysis(ranked, watch, months, args, F):
    """월별 상위 W개(기본 100) 저장소를 대상으로 두 가지를 본다.

    (1) 스타 대 포크 비율: 포크/스타 ×100. 높을수록 '받아서 고쳐 쓰는' 저장소, 낮을수록 '보고 표시만 하는' 저장소.
    (2) 신규 급상승 저장소의 특징: 전월 순위가 없거나 1,000위 밖이던 저장소(RISING)와
        전월에도 상위 W 안이던 저장소(ESTABLISHED)를 비교한다.
        - peak_share: 가장 많이 받은 하루의 스타 / 그 달 스타 (높을수록 하루 반짝)
        - active_days: 스타를 받은 날 수, half_day: 그 달 스타의 절반을 채운 날(월의 며칠째)
        - ai_theme: 이름에 AI 에이전트 관련 단어가 있는지
    """
    import pandas as pd

    Wd = args.top_wide
    wide = (ranked.where(F.col("rank") <= Wd)
            .select("month", "rank", "repo_id", "repo_name", "stars", "forks", "share_pct", "prev_rank"))
    wide_pd = wide.toPandas()
    # 상위 W개 저장소의 일별 스타(고유 사용자) → 집중도 지표
    daily = (watch.join(F.broadcast(wide.select("month", "repo_id")), ["month", "repo_id"])
                  .groupBy("month", "repo_id", "date").agg(F.countDistinct("actor_id").alias("s"))).toPandas()
    daily = daily.sort_values(["month", "repo_id", "date"])
    rows = []
    for (m, rid), g in daily.groupby(["month", "repo_id"]):
        tot = g["s"].sum()
        cum = g["s"].cumsum()
        half = g.loc[cum >= tot / 2, "date"].iloc[0]
        rows.append({"month": m, "repo_id": rid, "peak_share": round(g["s"].max() / tot, 4),
                     "peak_date": g.loc[g["s"].idxmax(), "date"], "active_days": len(g),
                     "half_day": int(str(half)[-2:])})
    prof = wide_pd.merge(pd.DataFrame(rows), on=["month", "repo_id"], how="left")
    prof["prev_rank"] = prof["prev_rank"].astype("Int64")
    prof["forks_per_100_stars"] = (100 * prof["forks"] / prof["stars"]).round(2)
    prof["ai_theme"] = prof["repo_name"].map(is_ai_theme)

    def group(r):
        if r.month == months[0]:
            return "FIRST_MONTH"
        if pd.isna(r.prev_rank) or r.prev_rank > 1000:
            return "RISING"
        if r.prev_rank <= Wd:
            return "ESTABLISHED"
        return "CLIMBING"
    prof["group"] = [group(r) for r in prof.itertuples()]
    prof = prof.sort_values(["month", "rank"])
    prof.to_csv(os.path.join(args.out, "repo_profile.csv"), index=False)

    def summarize(df, keys):
        return (df.groupby(keys)
                  .agg(repos=("repo_id", "count"), median_stars=("stars", "median"),
                       median_forks_per_100=("forks_per_100_stars", "median"),
                       median_peak_share=("peak_share", "median"),
                       median_active_days=("active_days", "median"),
                       median_half_day=("half_day", "median"),
                       ai_theme_pct=("ai_theme", lambda s: round(100 * s.mean(), 1)))
                  .reset_index())
    later = prof[prof["group"] != "FIRST_MONTH"]
    gs = pd.concat([summarize(later, ["group"]).assign(month="ALL"),
                    summarize(prof, ["month", "group"])], ignore_index=True)
    gs = gs[["month", "group", "repos", "median_stars", "median_forks_per_100", "median_peak_share",
             "median_active_days", "median_half_day", "ai_theme_pct"]].round(3)
    gs.to_csv(os.path.join(args.out, "group_summary.csv"), index=False)
    print(f"\n[analyze] 확장 분석 (월별 상위 {Wd}개): 그룹별 특징")
    print(gs.to_string(index=False))
    t10 = prof[prof["rank"] <= args.top]
    print("\n[analyze] Top 10 포크/스타 ×100 (월별 중앙값):",
          t10.groupby("month")["forks_per_100_stars"].median().round(2).to_dict())


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parquet", default="data/parquet/events")
    ap.add_argument("--out", default="results")
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--keep-bots", action="store_true", help="로그인 이름이 [bot]으로 끝나는 계정도 포함")
    ap.add_argument("--compare-methods", action="store_true", help="수집량 편차 보정 방식별 Top N 비교(선택)")
    ap.add_argument("--anomaly-k", type=float, default=3.0, help="이상 날짜 기준: 중앙값 ± k×MAD")
    ap.add_argument("--top-wide", type=int, default=100, help="확장 분석(포크 비율, 급상승 특징) 대상: 월별 상위 W개")
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--driver-memory", default="4g")
    args = ap.parse_args()

    from pyspark.sql import Window as W
    from pyspark.sql import functions as F

    os.makedirs(args.out, exist_ok=True)
    spark = get_spark("gharchive-analyze", args.master, args.driver_memory)
    ev = spark.read.parquet(args.parquet)
    if not args.keep_bots:
        ev = ev.where(~F.col("actor_login").endswith("[bot]"))
    ev = ev.cache()
    N = args.top
    months = sorted(r["month"] for r in ev.select("month").distinct().collect())
    print(f"[analyze] 대상 월: {months}, Top {N}")

    # ---------- 1) 월별 Top N + 순위 변동 ----------
    ranked = rank_months(monthly_scores(ev, F), F, W).cache()
    first_month = months[0]
    top = (ranked.where(F.col("rank") <= N)
           .withColumn("rank_change", F.col("prev_rank") - F.col("rank"))  # 양수 = 상승
           .withColumn("status",
                       F.when(F.col("month") == first_month, F.lit("FIRST"))
                        .when(F.col("prev_rank").isNull(), F.lit("NEW(전월 스타 없음)"))
                        .when(F.col("prev_rank") > N, F.lit("NEW"))
                        .otherwise(F.lit("STAY")))
           .select("month", "rank", "repo_name", "stars", "watch_events", "forks", "share_pct",
                   "prev_rank", "rank_change", "status", "repo_id")
           .orderBy("month", "rank"))
    top_pd = top.toPandas()
    for c in ("prev_rank", "rank_change"):
        top_pd[c] = top_pd[c].astype("Int64")
    top_pd.to_csv(os.path.join(args.out, "monthly_top.csv"), index=False)

    dropped = (ranked.where((F.col("rank") <= N) & (F.col("month") != months[-1])
                            & (F.col("next_rank").isNull() | (F.col("next_rank") > N)))
               .select(next_month_col(F).alias("month"), F.col("rank").alias("prev_rank"),
                       "repo_name", F.col("next_rank").alias("rank_this_month"))
               .orderBy("month", "prev_rank"))
    dropped_pd = dropped.toPandas()
    dropped_pd["rank_this_month"] = dropped_pd["rank_this_month"].astype("Int64")
    dropped_pd.to_csv(os.path.join(args.out, "dropped.csv"), index=False)

    for m in months:
        print(f"\n== {m} Top {N} ==")
        sub = top_pd[top_pd["month"] == m]
        print(sub[["rank", "repo_name", "stars", "forks", "share_pct", "prev_rank", "status"]]
              .to_string(index=False))
        d = dropped_pd[dropped_pd["month"] == m]
        if len(d):
            print("  이탈:", ", ".join(f"{r.repo_name}(전월 #{r.prev_rank})" for r in d.itertuples()))

    # ---------- 2) 일별 수집량 진단 ----------
    watch = ev.where(F.col("type") == "WatchEvent")
    daily = (watch.groupBy("month", "date")
                  .agg(F.count("*").alias("total_stars"),
                       F.countDistinct("repo_id").alias("starred_repos"),
                       F.countDistinct("actor_id").alias("active_users"))).toPandas()
    daily = daily.sort_values("date").reset_index(drop=True)
    med = daily.groupby("month")["total_stars"].transform("median")
    mad = (daily["total_stars"] - med).abs().groupby(daily["month"]).transform("median")
    daily["ratio_to_median"] = (daily["total_stars"] / med).round(3)
    daily["anomaly"] = (daily["total_stars"] - med).abs() > args.anomaly_k * mad.clip(lower=1)
    daily.to_csv(os.path.join(args.out, "daily_stars.csv"), index=False)
    bad = daily[daily["anomaly"]]
    print(f"\n[analyze] 일별 진단: {len(daily)}일, 이상 날짜 {len(bad)}일"
          + (f" → {', '.join(bad['date'])}" if len(bad) else ""))

    # ---------- 3) (선택) 수집량 편차 보정 방식 비교 ----------
    if args.compare_methods:
        # (a) 일별 비중 정규화: 그날 저장소 스타 / 그날 전체 스타 → 월 합산 (날마다 가중치 1)
        d_repo = watch.groupBy("month", "date", "repo_id").agg(F.countDistinct("actor_id").alias("s"))
        d_repo = d_repo.withColumn("share", F.col("s") / F.sum("s").over(W.partitionBy("date")))
        share_m = (d_repo.groupBy("month", "repo_id").agg(F.sum("share").alias("share_score"))
                   .withColumn("forks", F.lit(0)))
        share_rank = rank_months(share_m, F, W, score="share_score")
        # (b) 이상 날짜 제외 후 원본 건수
        good_dates = [r for r in daily.loc[~daily["anomaly"], "date"]]
        clean_rank = rank_months(monthly_scores(ev.where(F.col("date").isin(good_dates)), F), F, W)

        def topset(df):
            pdf = df.where(F.col("rank") <= N).select("month", "repo_id").toPandas()
            return {m: set(g["repo_id"]) for m, g in pdf.groupby("month")}

        raw_s, share_s, clean_s = topset(ranked), topset(share_rank), topset(clean_rank)
        rows = []
        for m in months:
            a, b, c = raw_s.get(m, set()), share_s.get(m, set()), clean_s.get(m, set())
            rows.append({"month": m, "top": N,
                         "raw_vs_share": len(a & b), "raw_vs_clean": len(a & c),
                         "share_vs_clean": len(b & c), "all_three": len(a & b & c)})
        import pandas as pd
        ov = pd.DataFrame(rows)
        ov.to_csv(os.path.join(args.out, "method_overlap.csv"), index=False)
        print("\n[analyze] 방식별 Top N 겹침 (값이 N에 가까울수록 순위가 수집량 편차에 둔감)")
        print(ov.to_string(index=False))

    # ---------- 4) 확장 분석: 스타 대 포크 비율, 신규 급상승 저장소의 특징 ----------
    extended_analysis(ranked, watch, months, args, F)

    spark.stop()
    print(f"\n[analyze] 결과 저장: {args.out}/monthly_top.csv, dropped.csv, daily_stars.csv"
          + (", method_overlap.csv" if args.compare_methods else "")
          + ", repo_profile.csv, group_summary.csv")


if __name__ == "__main__":
    main()
