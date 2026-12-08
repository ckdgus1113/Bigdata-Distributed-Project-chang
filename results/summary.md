# 결과 요약

## 수집·변환

- 원본 2,160개 파일, 82.5GB(gzip) → Parquet 0.43GB (원본 대비 0.5%)
- 추출 행: WatchEvent 7,207,706, ForkEvent 1,525,308
- 변환 시간 합계 2.3분

| start      | end        |   files |    rows |   seconds |
|:-----------|:-----------|--------:|--------:|----------:|
| 2026-01-01 | 2026-01-31 |     744 | 3562843 |     50.06 |
| 2026-02-01 | 2026-02-28 |     672 | 2730085 |     42.45 |
| 2026-03-01 | 2026-03-31 |     744 | 2440086 |     45.94 |

## 월별 Top 10

### 2026-01

|   rank | repo_name                            |   stars |   forks | prev_rank   | status   |
|-------:|:-------------------------------------|--------:|--------:|:------------|:---------|
|      1 | openclaw/openclaw                    |   42744 |    6134 | <NA>        | FIRST    |
|      2 | anomalyco/opencode                   |   17978 |    1769 | <NA>        | FIRST    |
|      3 | affaan-m/everything-claude-code      |   11810 |    1417 | <NA>        | FIRST    |
|      4 | anthropics/skills                    |   10375 |    1033 | <NA>        | FIRST    |
|      5 | obra/superpowers                     |    9860 |     713 | <NA>        | FIRST    |
|      6 | nextlevelbuilder/ui-ux-pro-max-skill |    8519 |     783 | <NA>        | FIRST    |
|      7 | code-yeongyu/oh-my-opencode          |    8200 |     586 | <NA>        | FIRST    |
|      8 | vercel-labs/agent-skills             |    6424 |     599 | <NA>        | FIRST    |
|      9 | ComposioHQ/awesome-claude-skills     |    5400 |     464 | <NA>        | FIRST    |
|     10 | lbjlaq/Antigravity-Manager           |    5260 |     578 | <NA>        | FIRST    |

### 2026-02

|   rank | repo_name                         |   stars |   forks | prev_rank   | status        |
|-------:|:----------------------------------|--------:|--------:|:------------|:--------------|
|      1 | openclaw/openclaw                 |   34100 |    8786 | 1           | STAY          |
|      2 | HKUDS/nanobot                     |    8015 |    1344 | <NA>        | NEW(전월 스타 없음) |
|      3 | obra/superpowers                  |    7323 |     547 | 5           | STAY          |
|      4 | KeygraphHQ/shannon                |    6973 |     609 | 571         | NEW           |
|      5 | sipeed/picoclaw                   |    6524 |     851 | <NA>        | NEW(전월 스타 없음) |
|      6 | zeroclaw-labs/zeroclaw            |    6504 |     744 | <NA>        | NEW(전월 스타 없음) |
|      7 | anthropics/skills                 |    6015 |     773 | 4           | STAY          |
|      8 | anomalyco/opencode                |    5868 |     943 | 2           | STAY          |
|      9 | affaan-m/everything-claude-code   |    5601 |     682 | 3           | STAY          |
|     10 | VoltAgent/awesome-openclaw-skills |    5514 |     587 | 87          | NEW           |

### 2026-03

|   rank | repo_name                       |   stars |   forks | prev_rank   | status        |
|-------:|:--------------------------------|--------:|--------:|:------------|:--------------|
|      1 | openclaw/openclaw               |   22756 |    4667 | 1           | STAY          |
|      2 | msitarzewski/agency-agents      |   12684 |    1891 | 26966       | NEW           |
|      3 | affaan-m/everything-claude-code |   12639 |    1789 | 9           | STAY          |
|      4 | karpathy/autoresearch           |   12079 |    1611 | <NA>        | NEW(전월 스타 없음) |
|      5 | obra/superpowers                |   10803 |     939 | 3           | STAY          |
|      6 | garrytan/gstack                 |   10133 |    1293 | <NA>        | NEW(전월 스타 없음) |
|      7 | paperclipai/paperclip           |    8167 |    1204 | <NA>        | NEW(전월 스타 없음) |
|      8 | ruvnet/RuView                   |    8112 |    1133 | 53          | NEW           |
|      9 | 666ghj/MiroFish                 |    7848 |    1112 | 575         | NEW           |
|     10 | koala73/worldmonitor            |    5883 |     990 | 12          | NEW           |

- 3개월 연속 Top 10: 3개 (affaan-m/everything-claude-code, obra/superpowers, openclaw/openclaw)
- 월별 신규 진입 수: 2026-02 5개, 2026-03 7개

## Top 10 이탈 저장소

| month   |   prev_rank | repo_name                            |   rank_this_month |
|:--------|------------:|:-------------------------------------|------------------:|
| 2026-02 |           6 | nextlevelbuilder/ui-ux-pro-max-skill |                22 |
| 2026-02 |           7 | code-yeongyu/oh-my-opencode          |                25 |
| 2026-02 |           8 | vercel-labs/agent-skills             |               121 |
| 2026-02 |           9 | ComposioHQ/awesome-claude-skills     |                21 |
| 2026-02 |          10 | lbjlaq/Antigravity-Manager           |                63 |
| 2026-03 |           2 | HKUDS/nanobot                        |                50 |
| 2026-03 |           4 | KeygraphHQ/shannon                   |                66 |
| 2026-03 |           5 | sipeed/picoclaw                      |               117 |
| 2026-03 |           6 | zeroclaw-labs/zeroclaw               |                67 |
| 2026-03 |           7 | anthropics/skills                    |                11 |
| 2026-03 |           8 | anomalyco/opencode                   |                20 |
| 2026-03 |          10 | VoltAgent/awesome-openclaw-skills    |                16 |

## 스타 대 포크 비율 (포크 / 스타 × 100)

월별 중앙값: Top 10 대 상위 100

| month   |   top10 |   top100 |
|:--------|--------:|---------:|
| 2026-01 |    9.58 |     9.23 |
| 2026-02 |   12.52 |     8.75 |
| 2026-03 |   14.16 |    10.45 |

### 마지막 달 Top 10

|   rank | repo_name                       |   stars |   forks |   forks_per_100_stars |   peak_share | group       |
|-------:|:--------------------------------|--------:|--------:|----------------------:|-------------:|:------------|
|      1 | openclaw/openclaw               |   22756 |    4667 |                 20.51 |       0.0799 | ESTABLISHED |
|      2 | msitarzewski/agency-agents      |   12684 |    1891 |                 14.91 |       0.0832 | RISING      |
|      3 | affaan-m/everything-claude-code |   12639 |    1789 |                 14.15 |       0.0729 | ESTABLISHED |
|      4 | karpathy/autoresearch           |   12079 |    1611 |                 13.34 |       0.1742 | RISING      |
|      5 | obra/superpowers                |   10803 |     939 |                  8.69 |       0.0559 | ESTABLISHED |
|      6 | garrytan/gstack                 |   10133 |    1293 |                 12.76 |       0.1216 | RISING      |
|      7 | paperclipai/paperclip           |    8167 |    1204 |                 14.74 |       0.1198 | RISING      |
|      8 | ruvnet/RuView                   |    8112 |    1133 |                 13.97 |       0.2703 | ESTABLISHED |
|      9 | 666ghj/MiroFish                 |    7848 |    1112 |                 14.17 |       0.1071 | CLIMBING    |
|     10 | koala73/worldmonitor            |    5883 |     990 |                 16.83 |       0.1461 | ESTABLISHED |

### 포크 비율 상위 5 (상위 100 중, 전 기간)

| month   |   rank | repo_name                      |   stars |   forks |   forks_per_100_stars |
|:--------|-------:|:-------------------------------|--------:|--------:|----------------------:|
| 2026-02 |     41 | ZhuLinsen/daily_stock_analysis |    1943 |    2125 |                109.37 |
| 2026-01 |     33 | ZhuLinsen/daily_stock_analysis |    2810 |    2988 |                106.33 |
| 2026-03 |     45 | ZhuLinsen/daily_stock_analysis |    2446 |    2566 |                104.91 |
| 2026-03 |     31 | instructkr/claw-code           |    2985 |    2240 |                 75.04 |
| 2026-03 |     71 | canopy-network/canopy          |    1814 |    1319 |                 72.71 |

## 신규 급상승 대 기존 강자 (월별 상위 100, 중앙값)

RISING = 전월 1,000위 밖·순위 없음, CLIMBING = 전월 101~1,000위, ESTABLISHED = 전월 100위 안

| month   | group       |   repos |   median_stars |   median_forks_per_100 |   median_peak_share |   median_active_days |   median_half_day |   ai_theme_pct |
|:--------|:------------|--------:|---------------:|-----------------------:|--------------------:|---------------------:|------------------:|---------------:|
| ALL     | CLIMBING    |      42 |         1715.5 |                  9.14  |               0.156 |                   31 |              14   |           50   |
| ALL     | ESTABLISHED |      94 |         2262.5 |                  9.495 |               0.085 |                   28 |              13   |           42.6 |
| ALL     | RISING      |      64 |         2055   |                  9.095 |               0.197 |                   26 |              15.5 |           28.1 |
| 2026-01 | FIRST_MONTH |     100 |         2229   |                  9.23  |               0.115 |                   31 |              15   |           38   |
| 2026-02 | CLIMBING    |      16 |         1537.5 |                  8.64  |               0.185 |                   28 |              14   |           37.5 |
| 2026-02 | ESTABLISHED |      49 |         1943   |                  9.26  |               0.082 |                   28 |              14   |           40.8 |
| 2026-02 | RISING      |      35 |         1757   |                  8.59  |               0.195 |                   25 |              18   |           31.4 |
| 2026-03 | CLIMBING    |      26 |         1818.5 |                 10.41  |               0.133 |                   31 |              14   |           57.7 |
| 2026-03 | ESTABLISHED |      45 |         2446   |                 10.8   |               0.088 |                   31 |              13   |           44.4 |
| 2026-03 | RISING      |      29 |         2594   |                 10.3   |               0.215 |                   27 |              13   |           24.1 |

## 보정 방식별 Top 10 겹침

| month   |   top |   raw_vs_share |   raw_vs_clean |   share_vs_clean |   all_three |
|:--------|------:|---------------:|---------------:|-----------------:|------------:|
| 2026-01 |    10 |             10 |             10 |               10 |          10 |
| 2026-02 |    10 |             10 |             10 |               10 |          10 |
| 2026-03 |    10 |              9 |             10 |                9 |           9 |

## pandas 대 Spark (중앙값, 초)

| size   |   pandas-json |   pandas-parquet |   spark-json |   spark-parquet |   spark speedup vs pandas (json) |
|:-------|--------------:|-----------------:|-------------:|----------------:|---------------------------------:|
| day    |         96.04 |             0.06 |         2.44 |            0.84 |                            39.28 |
| week   |        637.15 |             0.46 |        12.42 |            1.03 |                            51.29 |
| month  |       3015.86 |             1.77 |        41.19 |            1.07 |                            73.21 |

## 코어 수별 속도 향상

| format   |   cores |   seconds |   speedup |   efficiency |
|:---------|--------:|----------:|----------:|-------------:|
| json     |       1 |   282.919 |     1     |        1     |
| json     |       2 |   150.931 |     1.874 |        0.937 |
| json     |       4 |    83.718 |     3.379 |        0.845 |
| json     |       8 |    50.236 |     5.632 |        0.704 |
| json     |      12 |    39.075 |     7.24  |        0.603 |
| parquet  |       1 |     3.282 |     1     |        1     |
| parquet  |       2 |     2.071 |     1.585 |        0.792 |
| parquet  |       4 |     1.312 |     2.502 |        0.625 |
| parquet  |       8 |     1.015 |     3.233 |        0.404 |
| parquet  |      12 |     1.21  |     2.712 |        0.226 |

## 셔플 파티션 수별 시간 (초)

|   shuffle_partitions |   json |   parquet |
|---------------------:|-------:|----------:|
|                    1 |  39.77 |      1.19 |
|                    4 |  38.94 |      0.75 |
|                   16 |  38.32 |      0.77 |
|                   64 |  39.53 |      0.82 |
|                  200 |  40.03 |      1.19 |

- 엔진·형식 간 Top 10 결과 불일치: 0건
