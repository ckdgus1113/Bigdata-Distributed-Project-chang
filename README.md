# GH Archive 기반 GitHub 월별 인기 저장소 분석

DCCS 410 빅데이터 분산 처리 시스템 기말 프로젝트 · 2021270633 이창현

공개 GitHub 이벤트 로그인 [GH Archive](https://www.gharchive.org/) 2026년 1~3월분(시간별 gzip JSON 2,160개, 압축 82.5GB)을 PySpark로 처리해 월별 인기 저장소를 뽑고, 같은 집계를 pandas와 Spark로 실행해 병렬 처리 효과를 측정합니다.

| 목표 | 구현 | 수업 연결 |
| --- | --- | --- |
| 1. 자동 수집과 Parquet 변환 | `src/download.py`, `src/convert.py` | 공공데이터 수집 10·11강, Spark 03~05강 |
| 2. 월별 Top 10과 순위 변동 | `src/analyze.py` | Spark DataFrame·SQL, 윈도우 함수 03~05강 |
| 3. pandas 대 Spark, 코어·파티션 수 실험 | `src/benchmark.py`, `src/plots.py` | 병렬 처리 12~14강 (속도 향상, 효율) |

## 폴더 구조

```
run_all.sh            전체 파이프라인을 한 번에 실행
requirements.txt
src/
  common.py           명시적 스키마, SparkSession 설정, 날짜·파일 유틸
  download.py         시간별 파일 병렬 다운로드 (이어받기, gzip 무결성 확인, 404 기록)
  convert.py          gzip JSON → Parquet (WatchEvent·ForkEvent, 9개 컬럼, month/date 파티션)
  analyze.py          월별 Top N, 전월 대비 순위 변동, 이탈 목록, 일별 수집량 진단, 보정 방식 비교
  benchmark.py        pandas/Spark × JSON/Parquet × 1일/1주/1개월, 코어 수, 셔플 파티션 수
  plots.py            그래프 7종과 summary.md 생성 (--max-cores 4: 1·2·4코어 그래프 따로)
data/                 (git 제외) raw/ 원본, parquet/events/ 변환 결과
results/              본 실행(2026년 1~3월) 결과: CSV, figures/ 그래프 7종, figures_4core/ 1·2·4코어 그래프, summary.md
rehearsal_results/    리허설(날마다 0시 파일 1개) 결과 예시
logs/                 (git 제외) 실행 로그
```

## 설치 (우분투)

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv
cd gh-top-repos
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

pandas 3.x는 아직 PySpark가 완전히 지원하지 않아 2.x로 고정했습니다.

## 실행

### 1) 리허설 (약 2GB, 10~20분)

날마다 0시 파일 하나만 받아 전체 흐름을 먼저 확인합니다.

```bash
HOURS=0-0 ./run_all.sh
```

확인이 끝나면 `rm -rf data results logs`로 지우고 본 실행을 합니다.

### 2) 본 실행 (2026년 1~3월 전체)

```bash
mkdir -p logs
MONTHS="2026-01 2026-02 2026-03" nohup ./run_all.sh > logs/run_all.log 2>&1 &
tail -f logs/run_all.log     # 진행 상황 보기 (Ctrl+C로 보기만 종료, 작업은 계속됨)
```

순서는 다음과 같습니다.

1. 1월 다운로드(약 744개, 약 28GB) → Parquet 변환 → **성능 비교**(JSON 원본이 필요해서 원본을 지우기 전에 실행) → 1월 원본 삭제
2. 2월·3월 다운로드(672개·744개) → Parquet 변환 → 원본 삭제
3. 월별 Top 10 분석 → 그래프와 요약표 생성

**필요한 디스크**: 한 달 원본(약 30GB)과 Parquet(한 달 약 0.2GB)이 동시에 있을 때가 최대라 여유 40GB 이상이면 충분합니다.

**예상 시간** (4코어 기준 측정값으로 추정, 네트워크 속도에 따라 다름): 다운로드 한 달 20~40분, 변환 한 달 약 10분, 성능 비교 약 2~3시간 (pandas로 1개월 JSON을 읽는 데만 약 1시간). 전체 4~6시간이라 밤새 돌리는 것을 추천합니다.

`MONTHS`를 빼면 기본값인 1~2월만 처리합니다. 한 달만 추가하려면 `MONTHS=2026-03 ./run_all.sh`로 실행한 뒤 `python src/analyze.py --compare-methods && python src/plots.py`로 전체 달을 다시 분석합니다. 원본을 남기려면 `KEEP_RAW=1`을 붙입니다.

### 단계별로 따로 실행하기

```bash
python src/download.py --start 2026-01-15 --end 2026-01-15         # 하루치 24개
python src/convert.py  --start 2026-01-15 --end 2026-01-15         # 하루치 변환, 시간 측정
python src/download.py --month 2026-01 --workers 8
python src/convert.py  --month 2026-01
python src/benchmark.py --month 2026-01 --dry-run                  # 측정 목록만 보기
python src/benchmark.py --month 2026-01 --exp size                 # pandas 대 Spark만
python src/benchmark.py --month 2026-01 --exp cores partitions --formats parquet
python src/analyze.py --compare-methods
python src/plots.py
python src/plots.py --max-cores 4                                  # 1·2·4코어 그래프(results/figures_4core/)와 4코어까지의 요약표
python src/benchmark.py --month 2026-01 --exp size --metric stars  # Top 10 기준을 analyze.py와 같게(봇 제외, 고유 사용자 수)
```

`results/`에 있는 그래프와 `summary.md`는 `python src/plots.py --max-cores 4`로 만든 것입니다(1·2·4코어 그래프는 `results/figures_4core/`, 8·12코어 측정값은 `benchmark.csv`와 `figures/fig3_speedup.png`에만 있음). `run_all.sh`에서는 `MAX_CORES=4`, `METRIC=stars`처럼 환경 변수로 줄 수 있습니다.

중간에 끊겨도 `download.py`는 이미 받은 파일을 건너뛰고 끊긴 파일은 이어 받으므로 같은 명령을 다시 실행하면 됩니다.

## 결과 파일

| 파일 | 내용 |
| --- | --- |
| `results/monthly_top.csv` | 월별 Top 10: 순위, 스타(고유 사용자 수), 포크, 월 전체 스타 대비 비중, 전월 순위, 변동, 상태(STAY/NEW) |
| `results/dropped.csv` | 전월 Top 10에서 빠진 저장소와 이번 달 순위 |
| `results/daily_stars.csv` | 일별 전체 스타 수, 이상 날짜 표시 (수집량 진단) |
| `results/method_overlap.csv` | 원본 건수 / 일별 비중 정규화 / 이상 날짜 제외 방식의 Top 10 겹침 개수 |
| `results/benchmark.csv` | 측정 한 번마다 한 줄: 엔진, 형식, 크기, 파일 수, 바이트, 코어, 셔플 파티션, 입력 파티션, 시간, Top 10 일치 여부 (pandas 1주 JSON은 재측정값 반영) |
| `results/benchmark_original.csv`, `benchmark_remeasure.csv` | 재측정 전 원래 측정값과 재측정값 (pandas 1주 JSON 첫 측정 4,114초가 이상값이라 637초로 다시 잼) |
| `results/repo_profile.csv`, `group_summary.csv` | 월별 상위 100개 저장소의 스타·포크 비율·집중도와 신규 급상승/순위 상승/기존 강자 그룹 요약 |
| `results/convert_log.csv` | 월별 변환 파일 수, 입력·출력 용량, 행 수, 시간 |
| `results/figures/fig1~7*.png` | 순위 변동, 크기별 시간, 속도 향상·효율, 셔플 파티션, 일별 스타, 스타 대 포크, 급상승 대 기존 강자 |
| `results/figures_4core/fig3_speedup_1-4cores.png` | 1·2·4코어 속도 향상 그래프 (`plots.py --max-cores 4`) |
| `results/summary.md` | 위 숫자를 표로 정리 (보고서·발표에 그대로 옮겨 쓰기) |

## 구현 포인트 (발표·보고서용)

- **명시적 스키마**: 이벤트 한 줄에는 이벤트마다 구조가 다른 `payload`가 들어 있어 스키마 추론을 하면 전체를 한 번 더 읽고 거대한 스키마가 생깁니다. `type, actor(id, login), repo(id, name), created_at`만 지정해 나머지는 파싱하지 않습니다.
- **필요한 것만 저장**: WatchEvent·ForkEvent와 9개 컬럼만 Parquet로 저장해 원본 대비 약 0.6~0.7% 크기가 됩니다(샘플 측정). 이후 분석과 실험은 몇 초 단위로 끝납니다.
- **월 단위 처리**: 달마다 수집과 변환을 끝낸 뒤 다음 달로 넘어갑니다.
- **gzip은 분할 불가**: gzip 파일 하나는 태스크 하나가 통째로 읽어야 합니다. Spark는 작은 파일 여러 개를 한 파티션으로 묶으므로(`maxPartitionBytes` 128MB 기준) 입력 파티션 수는 파일 수보다 적습니다. `benchmark.csv`의 `input_partitions` 열로 확인할 수 있습니다.
- **스타 집계**: 저장소 키는 `repo_id`(이름이 바뀐 저장소도 하나로), 한 사람이 한 달에 여러 번 스타를 눌러도 1로 셉니다(`countDistinct(actor_id)`). 로그인이 `[bot]`으로 끝나는 계정은 제외합니다(`--keep-bots`로 포함 가능).
- **윈도우 함수**: `row_number()`로 월별 순위, `lag()/lead()`로 전월·다음 달 순위를 붙입니다. `lag`는 "그 저장소가 등장한 직전 달"을 주기 때문에 바로 전달인지 확인한 뒤에만 순위 변동으로 인정합니다.
- **같은 답 확인**: 성능 비교에서 엔진·형식이 달라도 Top 10이 같은지 `top10_match` 열로 검증합니다.
- **성능 비교의 Top 10 기준**: 기본값(`--metric events`)은 WatchEvent 건수(봇 포함)로 세는 단순 집계이고, `results/benchmark.csv`의 수치가 이 기준입니다. `--metric stars`는 `analyze.py`와 같은 기준(로그인이 `[bot]`으로 끝나는 계정 제외, 한 사람은 한 번만)으로 세며, 결과는 `results/benchmark_stars.csv`에 따로 저장됩니다. 이 기준의 1개월 Top 10 스타 수는 `monthly_top.csv`와 같습니다(동점일 때 순서만 다를 수 있음: 분석은 포크 수, 성능 비교는 이름순).
- **수집량 편차(선택 과제)**: 일별 전체 스타 수의 중앙값 ± 3×MAD를 벗어나는 날을 이상 날짜로 표시하고, 원본 건수·일별 비중 정규화·이상 날짜 제외 세 방식의 Top 10 겹침으로 순위가 편차에 얼마나 민감한지 봅니다.

## 본 실행 결과 (2026년 1~3월)

사용자 PC(WSL 우분투, Spark 로컬 모드)에서 실행했습니다. 자세한 표는 [`results/summary.md`](results/summary.md)에 있습니다.

- 수집·변환: 2,160개 파일 82.5GB(gzip) → Parquet 0.43GB(원본 대비 0.5%), WatchEvent 7,207,706건·ForkEvent 1,525,308건, 변환 시간 합계 2.3분
- 월별 1위: 1~3월 모두 `openclaw/openclaw`. 3개월 연속 Top 10은 3개, 신규 진입은 2월 5개·3월 7개
- pandas 대 Spark (1개월 JSON 744개 파일, 중앙값): pandas 3,015.9초, Spark 41.2초. Parquet로는 pandas 1.77초, Spark 1.07초
- 코어 수 (1개월 JSON): 1코어 282.9초 → 2코어 150.9초 → 4코어 83.7초 (속도 향상 3.38배, 효율 0.84)
- 엔진·형식 간 Top 10 결과 불일치 0건

![월별 Top 10 순위 변동](results/figures/fig1_rank_changes.png)
![데이터 크기별 처리 시간](results/figures/fig2_size_scaling.png)
![코어 수별 속도 향상](results/figures_4core/fig3_speedup_1-4cores.png)

리허설(`HOURS=0-0 ./run_all.sh`, 날마다 0시 파일 1개씩) 결과는 출력 형식 확인용으로 `rehearsal_results/`에 남겨 두었습니다.

## 문제 해결

- `JAVA_HOME is not set` 또는 Java 오류: `sudo apt install openjdk-17-jdk` 후 `java -version`이 17 이상인지 확인
- 메모리 부족(`OutOfMemoryError`): `--driver-memory 8g`처럼 늘리기 (convert/analyze/benchmark 공통 옵션)
- 다운로드 실패가 남으면 같은 명령을 다시 실행. 원래 없는 시간(404)은 `results/download_manifest.csv`에 `missing(404)`로 남습니다.
- 성능 비교가 너무 오래 걸리면 `--skip pandas-json-month` 또는 `--formats parquet`
