# Ecommerce Activity Session Pipeline

사용자 activity 로그를 Spark 기반으로 세션화(Sessionization)하고,
KST 기준 partition parquet dataset 및 Hive compatible external table 구조로 저장한 데이터 파이프라인 프로젝트입니다.

또한 생성된 session_id를 기반으로 WAU(Weekly Active Users)를 계산합니다.

## Architecture

CSV
→ Spark ETL
→ Sessionization
→ Partitioned Parquet Dataset
→ External Table
→ WAU Calculation

## Tech Stack

- Scala 2.12
- Apache Spark 3.5
- Spark SQL
- Docker
- Parquet
- Snappy Compression

## Project Structure

```text
Backpac/
├─ app/
│  └─ src/main/scala/ActivitySessionApp.scala
├─ data/raw/
│  └─ 2019-Oct.csv
├─ warehouse/
│  ├─ activity_sessions/
│  └─ results/
├─ docker-compose.yml
├─ build.sbt
└─ README.md

## Key Requirements Implementation

### 1. KST Daily Partition Processing

- UTC 기반 event_time 데이터를 KST 기준으로 변환
- event_date 컬럼 생성 후 parquet partition 저장

```scala
.withColumn("event_ts_kst", from_utc_timestamp(col("event_ts"), "Asia/Seoul"))
.withColumn("event_date", to_date(col("event_ts_kst")))
```

---

### 2. Sessionization

- 동일 user_id 내에서 event_time 차이가 5분 이상일 경우 새로운 session으로 처리
- Spark Window Function(lag, cumulative sum) 사용

```scala
val userWindow = Window
  .partitionBy("user_id")
  .orderBy("event_ts_kst")
```

```scala
.withColumn(
  "is_new_session",
  when(col("prev_event_ts").isNull, 1)
    .when(col("time_diff_sec") >= 300, 1)
    .otherwise(0)
)
```

---

### 3. Parquet + Snappy Storage

- parquet format 사용
- snappy compression 적용
- event_date 기준 partition 저장

```scala
finalDf.write
  .mode("overwrite")
  .partitionBy("event_date")
  .option("compression", "snappy")
  .parquet(outputPath)
```

---

### 4. External Table

- Spark SQL 기반 external parquet table 생성
- partition metadata 동기화를 위해 `MSCK REPAIR TABLE` 수행

```sql
CREATE TABLE activity_sessions (...)
USING PARQUET
PARTITIONED BY (event_date)
LOCATION '/opt/warehouse/activity_sessions'
```

## WAU Calculation

### WAU by user_id

```sql
SELECT
  date_trunc('week', event_date) AS week_start,
  COUNT(DISTINCT user_id) AS wau_by_user
FROM activity_sessions
GROUP BY date_trunc('week', event_date)
ORDER BY week_start;
```

### WAU by session_id

```sql
SELECT
  date_trunc('week', event_date) AS week_start,
  COUNT(DISTINCT session_id) AS wau_by_session
FROM activity_sessions
GROUP BY date_trunc('week', event_date)
ORDER BY week_start;
```

---

## Retry / Reprocessing Strategy

- 원본 CSV(raw)는 별도로 보존
- parquet output path 기준 overwrite 방식으로 재처리 가능
- event_date partition 단위 재처리 가능
- external table metadata 동기화를 위해 `MSCK REPAIR TABLE` 수행

---

## Why Scala?

Spark는 Scala 기반으로 개발되었으며,
Spark API와의 호환성 및 안정성이 높다고 판단하여 Scala를 선택했습니다.

또한 Spark SQL 및 Window Function 기반의 분산 처리 로직 구현 시
Scala 생태계의 예제가 풍부하고 유지보수성이 좋다고 판단했습니다.

---

## Run

### Build

```bash
docker exec -it backpacker-sbt bash
sbt package
```

### Run Spark Job

```bash
docker exec -it backpacker-spark bash

/opt/spark/bin/spark-submit \
  --class ActivitySessionApp \
  --master local[*] \
  --driver-memory 4g \
  /opt/app/target/scala-2.12/backpackerassignment_2.12-0.1.jar
```

---

## Output

### Partitioned Parquet Dataset

```text
warehouse/activity_sessions/
├─ event_date=2019-10-01/
├─ event_date=2019-10-02/
├─ event_date=2019-10-03/
```

### WAU Results

```text
warehouse/results/wau_by_user/
warehouse/results/wau_by_session/
```

## Notes

This project was implemented as a Spark batch processing assignment focused on sessionization, partitioned parquet storage, and WAU analytics.