"""결과 CSV → 발표·보고서용 그래프(PNG)와 요약표(Markdown).

  python src/plots.py                 # results/*.csv 를 읽어 results/figures/ 에 저장
  python src/plots.py --max-cores 4   # 코어 수 실험을 1·2·4코어만 따로 그리고, summary.md 표도 4코어까지만

그래프 글자는 영어로 둔다(우분투 기본 글꼴에 한글이 없어 깨지는 것을 피하기 위함).
만들어지는 파일 (해당 CSV가 있을 때만):
  fig1_rank_changes.png     월별 Top 10 순위 변동 (2개월 이상일 때)
  fig2_size_scaling.png     데이터 크기별 처리 시간: pandas/Spark × JSON/Parquet
  fig3_speedup.png          코어 수에 따른 속도 향상과 효율 (이상적 선형 비교)
  figures_{N}core/fig3_speedup_1-{N}cores.png  (--max-cores N) N코어 이하만 그린 같은 그래프
  fig4_shuffle_partitions.png  셔플 파티션 수에 따른 처리 시간
  fig5_daily_stars.png      일별 전체 스타 수 (수집량 진단)
  fig6_star_fork.png        월별 상위 100개 저장소의 스타 대 포크 (로그-로그)
  fig7_rising_vs_established.png  신규 급상승 / 순위 상승 / 기존 강자 저장소의 특징 비교
  summary.md                위 결과의 숫자 요약표
"""
from __future__ import annotations

import argparse
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

COLORS = {"pandas-json": "#d1495b", "pandas-parquet": "#edae49",
          "spark-json": "#00798c", "spark-parquet": "#30638e"}
SIZE_ORDER = ["day", "week", "month"]


def median_runs(b: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    ok = b[b["status"] == "ok"]
    return (ok.groupby(keys, dropna=False)
              .agg(seconds=("seconds", "median"), input_bytes=("input_bytes", "first"),
                   files=("files", "first"), runs=("run", "count"))
              .reset_index())


def fig_rank(top: pd.DataFrame, out: str, n: int):
    months = sorted(top["month"].unique())
    if len(months) < 2:
        return None
    fig, ax = plt.subplots(figsize=(3.6 * len(months) + 3, 6))
    x = {m: i for i, m in enumerate(months)}
    for repo, g in top.groupby("repo_name"):
        g = g.sort_values("month")
        multi = len(g) > 1
        ax.plot([x[m] for m in g["month"]], g["rank"], "-o", lw=2.4 if multi else 1, alpha=1 if multi else .45,
                color="#30638e" if multi else "#999999", zorder=3 if multi else 2)
    for m in months:
        last = x[m] == len(months) - 1
        for r in top[top["month"] == m].itertuples():
            # 마지막 달은 점 오른쪽, 나머지는 점 왼쪽에 이름을 써서 선과 겹치지 않게 한다
            ax.text(x[m] + (0.05 if last else -0.05), r.rank, f"{r.repo_name}  ({r.stars:,})", va="center",
                    ha="left" if last else "right", fontsize=8)
    ax.set_xticks(range(len(months)), months)
    ax.set_xlim(-0.75, len(months) - 0.25)
    ax.set_ylim(n + 0.7, 0.3)
    ax.set_yticks(range(1, n + 1))
    ax.set_ylabel("Rank (by stars)")
    ax.set_title(f"Monthly Top {n} GitHub repositories (blue = stayed in Top {n})")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig1_rank_changes.png"), dpi=150)
    plt.close(fig)
    return "fig1_rank_changes.png"


def fig_size(b: pd.DataFrame, out: str):
    s = median_runs(b[b["exp"] == "size"], ["engine", "format", "size"])
    if s.empty:
        return None, None
    s["key"] = s["engine"] + "-" + s["format"]
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for key, g in s.groupby("key"):
        g = g.set_index("size").reindex([z for z in SIZE_ORDER if z in set(g["size"])])
        ax.plot(g.index, g["seconds"], "-o", color=COLORS.get(key), label=key, lw=2)
        ax.annotate(f"{g['seconds'].iloc[-1]:.1f}s", (g.index[-1], g["seconds"].iloc[-1]),
                    textcoords="offset points", xytext=(6, 0), fontsize=8, va="center")
    ax.set_yscale("log")
    ax.set_ylabel("Time (s, median, log scale)")
    ax.set_xlabel("Data size (Top 10 by WatchEvent)")
    ax.set_title("pandas vs Spark: processing time by data size")
    ax.legend()
    ax.grid(alpha=.3, which="both")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig2_size_scaling.png"), dpi=150)
    plt.close(fig)
    table = s.pivot_table(index="size", columns="key", values="seconds").reindex(SIZE_ORDER).dropna(how="all")
    if {"pandas-json", "spark-json"} <= set(table.columns):
        table["spark speedup vs pandas (json)"] = table["pandas-json"] / table["spark-json"]
    return "fig2_size_scaling.png", table


def fig_speedup(b: pd.DataFrame, out: str, max_cores: int | None = None, name: str = "fig3_speedup.png"):
    c = median_runs(b[b["exp"] == "cores"], ["format", "cores"])
    if max_cores:
        c = c[c["cores"] <= max_cores]
    if c.empty:
        return None, None
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4.2))
    rows = []
    for fmt, g in c.groupby("format"):
        g = g.sort_values("cores")
        t1 = g.loc[g["cores"] == g["cores"].min(), "seconds"].iloc[0]
        g["speedup"] = t1 / g["seconds"]
        g["efficiency"] = g["speedup"] / (g["cores"] / g["cores"].min())
        a1.plot(g["cores"], g["speedup"], "-o", lw=2, color=COLORS[f"spark-{fmt}"], label=f"spark-{fmt}")
        a2.plot(g["cores"], g["efficiency"], "-o", lw=2, color=COLORS[f"spark-{fmt}"], label=f"spark-{fmt}")
        if max_cores:  # 점이 적을 때는 값도 함께 표시
            for ax, col in ((a1, "speedup"), (a2, "efficiency")):
                for x, y in zip(g["cores"], g[col]):
                    ax.annotate(f"{y:.2f}", (x, y), textcoords="offset points", xytext=(8, -4 if fmt == "parquet" else 6),
                                fontsize=8, color=COLORS[f"spark-{fmt}"])
        rows.append(g.assign(format=fmt)[["format", "cores", "seconds", "speedup", "efficiency"]])
    mx = c["cores"].max()
    a1.plot([1, mx], [1, mx], "--", color="#888", label="ideal (linear)")
    a1.set(xlabel="Cores (local[N])", ylabel="Speedup  S = T1 / Tp", title="Speedup")
    a2.axhline(1, ls="--", color="#888")
    a2.set(xlabel="Cores (local[N])", ylabel="Efficiency  E = S / p", title="Parallel efficiency", ylim=(0, 1.15))
    for a in (a1, a2):
        a.set_xticks(sorted(c["cores"].unique()))
        a.grid(alpha=.3)
        a.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, name), dpi=150)
    plt.close(fig)
    return name, pd.concat(rows)


def fig_partitions(b: pd.DataFrame, out: str):
    p = median_runs(b[b["exp"] == "partitions"], ["format", "shuffle_partitions"])
    if p.empty:
        return None, None
    fig, ax = plt.subplots(figsize=(7, 4.2))
    for fmt, g in p.groupby("format"):
        g = g.sort_values("shuffle_partitions")
        ax.plot(g["shuffle_partitions"], g["seconds"], "-o", lw=2, color=COLORS[f"spark-{fmt}"], label=f"spark-{fmt}")
    ax.set_xscale("log")
    ax.set_xticks(sorted(p["shuffle_partitions"].unique()), [str(int(v)) for v in sorted(p["shuffle_partitions"].unique())])
    ax.set(xlabel="spark.sql.shuffle.partitions", ylabel="Time (s, median)",
           title="Effect of shuffle partition count")
    ax.grid(alpha=.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig4_shuffle_partitions.png"), dpi=150)
    plt.close(fig)
    return "fig4_shuffle_partitions.png", p.pivot_table(index="shuffle_partitions", columns="format", values="seconds")


def fig_daily(d: pd.DataFrame, out: str):
    d = d.copy()
    d["date"] = pd.to_datetime(d["date"])
    fig, ax = plt.subplots(figsize=(9, 3.6))
    ax.plot(d["date"], d["total_stars"], "-", color="#30638e", lw=1.8)
    bad = d[d["anomaly"]]
    ax.scatter(bad["date"], bad["total_stars"], color="#d1495b", zorder=3, label="anomaly (|x - median| > k*MAD)")
    ax.set(ylabel="WatchEvents per day", title="Daily star events (collection volume check)")
    ax.grid(alpha=.3)
    if len(bad):
        ax.legend()
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig5_daily_stars.png"), dpi=150)
    plt.close(fig)
    return "fig5_daily_stars.png"


MONTH_COLORS = ["#30638e", "#edae49", "#d1495b", "#00798c", "#66a182"]
GROUP_COLORS = {"RISING": "#d1495b", "CLIMBING": "#edae49", "ESTABLISHED": "#30638e"}


def fig_star_fork(p: pd.DataFrame, out: str, n: int):
    """월별 상위 W개 저장소의 스타 대 포크 (로그-로그), Top n은 이름 표시."""
    fig, ax = plt.subplots(figsize=(8.5, 6))
    months = sorted(p["month"].unique())
    for i, m in enumerate(months):
        g = p[p["month"] == m]
        ax.scatter(g["stars"], g["forks"].clip(lower=1), s=18, alpha=.6, color=MONTH_COLORS[i % 5], label=m)
    lo, hi = p["stars"].min(), p["stars"].max()
    for r in (1, 10, 50):
        ax.plot([lo, hi], [lo * r / 100, hi * r / 100], ls=":", color="#888", lw=1)
        ax.text(hi, hi * r / 100, f" {r} forks/100 stars", fontsize=7, color="#666", va="center")
    lab = p[p["month"] == months[-1]].nsmallest(n, "rank")
    for r in lab.itertuples():
        ax.annotate(r.repo_name.split("/")[-1], (r.stars, max(r.forks, 1)), fontsize=7,
                    textcoords="offset points", xytext=(4, 3))
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set(xlabel="Stars in month (unique users)", ylabel="Forks in month",
           title=f"Stars vs forks, top {p['rank'].max()} repos per month (labels: top {n} of {months[-1]})")
    ax.grid(alpha=.3, which="both")
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig6_star_fork.png"), dpi=150)
    plt.close(fig)
    return "fig6_star_fork.png"


def fig_groups(p: pd.DataFrame, out: str):
    """신규 급상승(RISING) / 순위 상승(CLIMBING) / 기존 강자(ESTABLISHED) 비교 상자 그림."""
    q = p[p["group"].isin(GROUP_COLORS)]
    if q.empty:
        return None
    groups = [g for g in GROUP_COLORS if g in set(q["group"])]
    metrics = [("forks_per_100_stars", "Forks per 100 stars"), ("peak_share", "Peak-day share of month's stars"),
               ("half_day", "Day of month when half of stars reached")]
    fig, axes = plt.subplots(1, 3, figsize=(12, 4.2))
    for ax, (col, title) in zip(axes, metrics):
        data = [q.loc[q["group"] == g, col].dropna() for g in groups]
        bp = ax.boxplot(data, patch_artist=True, showfliers=False)
        ax.set_xticks(range(1, len(groups) + 1), [f"{g}\n(n={len(d)})" for g, d in zip(groups, data)], fontsize=8)
        for patch, g in zip(bp["boxes"], groups):
            patch.set_facecolor(GROUP_COLORS[g])
            patch.set_alpha(.6)
        ax.set_title(title, fontsize=10)
        ax.grid(alpha=.3, axis="y")
    fig.suptitle("New risers vs established repos (top 100 per month, months after the first)")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig7_rising_vs_established.png"), dpi=150)
    plt.close(fig)
    return "fig7_rising_vs_established.png"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results", default="results")
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--max-cores", type=int, default=None,
                    help="코어 수 실험을 이 코어 수 이하만 따로 그림(results/figures_{N}core/), summary.md 표도 이 범위만")
    args = ap.parse_args()
    R = args.results
    out = os.path.join(R, "figures")
    os.makedirs(out, exist_ok=True)
    made, md = [], ["# 결과 요약", ""]

    def path(name):
        p = os.path.join(R, name)
        return p if os.path.exists(p) else None

    if path("convert_log.csv"):
        c = pd.read_csv(path("convert_log.csv")).drop_duplicates(["start", "end"], keep="last")
        md += ["## 수집·변환", "",
               f"- 원본 {int(c['files'].sum()):,}개 파일, {c['input_bytes'].sum() / 1e9:.1f}GB(gzip) → "
               f"Parquet {c['parquet_bytes_month'].sum() / 1e9:.2f}GB "
               f"(원본 대비 {c['parquet_bytes_month'].sum() / c['input_bytes'].sum():.1%})",
               f"- 추출 행: WatchEvent {int(c['watch_events'].sum()):,}, ForkEvent {int(c['fork_events'].sum()):,}",
               f"- 변환 시간 합계 {c['seconds'].sum() / 60:.1f}분", "",
               c[["start", "end", "files", "rows", "seconds"]].to_markdown(index=False), ""]

    if path("monthly_top.csv"):
        top = pd.read_csv(path("monthly_top.csv"), dtype={"prev_rank": "Int64", "rank_change": "Int64"})
        made.append(fig_rank(top, out, args.top))
        md += ["## 월별 Top 10", ""]
        for m, g in top.groupby("month"):
            md += [f"### {m}", "", g[["rank", "repo_name", "stars", "forks", "prev_rank", "status"]]
                   .to_markdown(index=False), ""]
        if len(top["month"].unique()) >= 2:
            months = sorted(top["month"].unique())
            sets = {m: set(top.loc[top["month"] == m, "repo_name"]) for m in months}
            allm = set.intersection(*sets.values())
            md += [f"- {len(months)}개월 연속 Top {args.top}: {len(allm)}개"
                   + (f" ({', '.join(sorted(allm))})" if allm else ""),
                   "- 월별 신규 진입 수: " + ", ".join(
                       f"{m} {int(top[(top['month'] == m) & top['status'].str.startswith('NEW')].shape[0])}개"
                       for m in months[1:]), ""]
    if path("dropped.csv"):
        dr = pd.read_csv(path("dropped.csv"), dtype={"rank_this_month": "Int64"})
        if len(dr):
            md += ["## Top 10 이탈 저장소", "", dr.to_markdown(index=False), ""]
    if path("repo_profile.csv"):
        prof = pd.read_csv(path("repo_profile.csv"), dtype={"prev_rank": "Int64"})
        made.append(fig_star_fork(prof, out, 5))
        made.append(fig_groups(prof, out))
        t10 = prof[prof["rank"] <= args.top]
        md += ["## 스타 대 포크 비율 (포크 / 스타 × 100)", "",
               "월별 중앙값: Top 10 대 상위 100", "",
               pd.DataFrame({"top10": t10.groupby("month")["forks_per_100_stars"].median(),
                             f"top{int(prof['rank'].max())}": prof.groupby("month")["forks_per_100_stars"].median()})
               .round(2).to_markdown(), "",
               "### 마지막 달 Top 10", "",
               t10[t10["month"] == t10["month"].max()][["rank", "repo_name", "stars", "forks", "forks_per_100_stars",
                                                        "peak_share", "group"]].to_markdown(index=False), "",
               "### 포크 비율 상위 5 (상위 100 중, 전 기간)", "",
               prof.nlargest(5, "forks_per_100_stars")[["month", "rank", "repo_name", "stars", "forks",
                                                       "forks_per_100_stars"]].to_markdown(index=False), ""]
    if path("group_summary.csv"):
        md += ["## 신규 급상승 대 기존 강자 (월별 상위 100, 중앙값)", "",
               "RISING = 전월 1,000위 밖·순위 없음, CLIMBING = 전월 101~1,000위, ESTABLISHED = 전월 100위 안", "",
               pd.read_csv(path("group_summary.csv")).to_markdown(index=False), ""]
    if path("method_overlap.csv"):
        md += ["## 보정 방식별 Top 10 겹침", "", pd.read_csv(path("method_overlap.csv")).to_markdown(index=False), ""]
    if path("daily_stars.csv"):
        made.append(fig_daily(pd.read_csv(path("daily_stars.csv")), out))

    if path("benchmark.csv"):
        b = pd.read_csv(path("benchmark.csv"))
        f2, t2 = fig_size(b, out)
        f3, t3 = fig_speedup(b, out)
        f4, t4 = fig_partitions(b, out)
        made += [f2, f3, f4]
        if args.max_cores:
            out_n = os.path.join(R, f"figures_{args.max_cores}core")
            os.makedirs(out_n, exist_ok=True)
            f3n, t3 = fig_speedup(b, out_n, args.max_cores, f"fig3_speedup_1-{args.max_cores}cores.png")
            if f3n:
                made.append(os.path.join(os.path.basename(out_n), f3n))
        if t2 is not None:
            md += ["## pandas 대 Spark (중앙값, 초)", "", t2.round(2).to_markdown(), ""]
        if t3 is not None:
            title = "## 코어 수별 속도 향상" + (f" ({args.max_cores}코어까지)" if args.max_cores else "")
            md += [title, "", t3.round(3).to_markdown(index=False), ""]
        if t4 is not None:
            md += ["## 셔플 파티션 수별 시간 (초)", "", t4.round(2).to_markdown(), ""]
        bad = b[b["top10_match"].astype(str) == "False"]
        md += [f"- 엔진·형식 간 Top 10 결과 불일치: {len(bad)}건", ""]

    with open(os.path.join(R, "summary.md"), "w") as f:
        f.write("\n".join(md))
    made = [m for m in made if m]
    print(f"[plots] {out}/ 에 {len(made)}개 그래프: {', '.join(made)}")
    print(f"[plots] 요약표: {R}/summary.md")


if __name__ == "__main__":
    main()
