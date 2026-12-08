# 결과 요약

## 수집·변환

- 원본 59개 파일, 2.4GB(gzip) → Parquet 0.01GB (원본 대비 0.5%)
- 추출 행: WatchEvent 194,005, ForkEvent 41,798
- 변환 시간 합계 0.5분

| start      | end        |   files |   rows |   seconds |
|:-----------|:-----------|--------:|-------:|----------:|
| 2026-01-01 | 2026-01-31 |      31 | 124805 |     13.97 |
| 2026-02-01 | 2026-02-28 |      28 | 110998 |     13.55 |

## 월별 Top 10

### 2026-01

|   rank | repo_name                            |   stars |   forks | prev_rank   | status   |
|-------:|:-------------------------------------|--------:|--------:|:------------|:---------|
|      1 | openclaw/openclaw                    |    1634 |     261 | <NA>        | FIRST    |
|      2 | anomalyco/opencode                   |     652 |      61 | <NA>        | FIRST    |
|      3 | affaan-m/everything-claude-code      |     526 |      67 | <NA>        | FIRST    |
|      4 | obra/superpowers                     |     394 |      39 | <NA>        | FIRST    |
|      5 | anthropics/skills                    |     364 |      34 | <NA>        | FIRST    |
|      6 | code-yeongyu/oh-my-opencode          |     339 |      23 | <NA>        | FIRST    |
|      7 | nextlevelbuilder/ui-ux-pro-max-skill |     304 |      31 | <NA>        | FIRST    |
|      8 | vercel-labs/agent-skills             |     282 |      23 | <NA>        | FIRST    |
|      9 | github/copilot-sdk                   |     192 |      24 | <NA>        | FIRST    |
|     10 | OthmanAdi/planning-with-files        |     183 |      14 | <NA>        | FIRST    |

### 2026-02

|   rank | repo_name                         |   stars |   forks | prev_rank   | status        |
|-------:|:----------------------------------|--------:|--------:|:------------|:--------------|
|      1 | openclaw/openclaw                 |    1377 |     405 | 1           | STAY          |
|      2 | HKUDS/nanobot                     |     353 |      69 | <NA>        | NEW(전월 스타 없음) |
|      3 | obra/superpowers                  |     301 |      29 | 4           | STAY          |
|      4 | sipeed/picoclaw                   |     299 |      42 | <NA>        | NEW(전월 스타 없음) |
|      5 | KeygraphHQ/shannon                |     293 |      18 | 508         | NEW           |
|      6 | VoltAgent/awesome-openclaw-skills |     259 |      19 | 60          | NEW           |
|      7 | zeroclaw-labs/zeroclaw            |     253 |      26 | <NA>        | NEW(전월 스타 없음) |
|      8 | koala73/worldmonitor              |     247 |      47 | <NA>        | NEW(전월 스타 없음) |
|      9 | qwibitai/nanoclaw                 |     239 |      37 | <NA>        | NEW(전월 스타 없음) |
|     10 | thedotmack/claude-mem             |     234 |       8 | 33          | NEW           |

## 보정 방식별 Top 10 겹침

| month   |   top |   raw_vs_share |   raw_vs_clean |   share_vs_clean |   all_three |
|:--------|------:|---------------:|---------------:|-----------------:|------------:|
| 2026-01 |    10 |              9 |             10 |                9 |           9 |
| 2026-02 |    10 |             10 |              9 |                9 |           9 |

## pandas 대 Spark (중앙값, 초)

| size   |   pandas-json |   pandas-parquet |   spark-json |   spark-parquet |   spark speedup vs pandas (json) |
|:-------|--------------:|-----------------:|-------------:|----------------:|---------------------------------:|
| day    |          5.35 |             0.18 |         4.07 |            3.41 |                             1.31 |
| week   |         36.59 |             0.18 |         6.53 |            3.61 |                             5.6  |
| month  |        167.3  |             0.31 |        12.73 |            3.9  |                            13.14 |

## 코어 수별 속도 향상

| format   |   cores |   seconds |   speedup |   efficiency |
|:---------|--------:|----------:|----------:|-------------:|
| json     |       1 |    32.176 |     1     |        1     |
| json     |       2 |    18.415 |     1.747 |        0.874 |
| json     |       4 |    12.04  |     2.672 |        0.668 |
| parquet  |       1 |     5.413 |     1     |        1     |
| parquet  |       2 |     4.011 |     1.35  |        0.675 |
| parquet  |       4 |     4.008 |     1.351 |        0.338 |

## 셔플 파티션 수별 시간 (초)

|   shuffle_partitions |   json |   parquet |
|---------------------:|-------:|----------:|
|                    1 |  10.1  |      1.81 |
|                    4 |  10.61 |      1.96 |
|                   16 |  10.03 |      2.14 |
|                   64 |  11.08 |      2.7  |
|                  200 |  12.7  |      3.73 |

- 엔진·형식 간 Top 10 결과 불일치: 0건
