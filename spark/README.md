# Spark - Structured Streaming & Analytics (Member 5)

Spark reads the cleaned records from Kafka topic `covid-cleaned`, calculates the statistics
and stores them in PostgreSQL (`covid_db`).

```
covid-cleaned ──► Spark Structured Streaming (processing.py) ──┬─► daily_trends   (country, date)
                                                               ├─► daily_summary  (date)
                                                               └─► country_totals (country)
```

## What the job does

1. Reads JSON messages from `covid-cleaned` and converts them to a DataFrame using the agreed
   schema (`country`, `date`, `new_cases`, `new_deaths`, `total_cases`, `total_deaths`,
   `total_recovered`, `active_cases`).
2. Skips incomplete records (no country or invalid date). A negative number becomes `NULL`.
   **A `NULL` is never replaced by 0.**
3. Query 1 groups by `(country, date)` with `max()` -> `daily_trends`, then recomputes the
   global sums of the touched dates with Spark -> `daily_summary`.
4. Query 2 groups by `country` -> latest `total_cases`, `total_deaths`, `last_date` -> `country_totals`.
5. Every micro-batch is written with an **upsert** (`ON CONFLICT DO UPDATE`), so running the job
   again never creates duplicate rows.

Why `max()` and not `sum()` for totals: `total_*` are cumulative, so adding them up would count the
same cases many times. `max()` per `(country, date)` also fixes the known NiFi limitation of two
`China` messages per day (the real row and an all-zero placeholder row).

| Required statistic | Where it comes from |
|---|---|
| Total Cases / Deaths by Country | `country_totals` |
| New Cases / Deaths by Date | `daily_summary` |
| Daily COVID-19 Trends | `daily_trends` (per country) and `daily_summary` (global) |
| Top Countries by Total Cases | `SELECT * FROM country_totals ORDER BY total_cases DESC NULLS LAST LIMIT 10;` |

## Tables Spark expects (agree with Member 6, goes into `database/schema.sql`)

```sql
CREATE TABLE IF NOT EXISTS daily_trends (
    country         TEXT   NOT NULL,
    date            DATE   NOT NULL,
    new_cases       BIGINT CHECK (new_cases   >= 0),
    new_deaths      BIGINT CHECK (new_deaths  >= 0),
    total_cases     BIGINT CHECK (total_cases >= 0),
    total_deaths    BIGINT CHECK (total_deaths >= 0),
    total_recovered BIGINT CHECK (total_recovered >= 0),
    active_cases    BIGINT CHECK (active_cases >= 0),
    PRIMARY KEY (country, date)
);

CREATE TABLE IF NOT EXISTS country_totals (
    country      TEXT PRIMARY KEY,
    total_cases  BIGINT CHECK (total_cases  >= 0),
    total_deaths BIGINT CHECK (total_deaths >= 0),
    last_date    DATE
);

CREATE TABLE IF NOT EXISTS daily_summary (
    date         DATE PRIMARY KEY,
    new_cases    BIGINT,
    new_deaths   BIGINT,
    total_cases  BIGINT,
    total_deaths BIGINT,
    countries    INTEGER
);
```

Column names and the primary keys must stay exactly like this, because the upsert statements in
`processing.py` use them.

## How to run

Spark runs in Docker on the same network as Kafka, so it reaches Kafka at `kafka:29092`
(the INTERNAL listener, like NiFi). Run from the **repository root**.

1. Start the infrastructure and check the network name:

   ```powershell
   docker compose up -d
   docker network ls          # normally: covid-19-bigdata_default
   ```

2. Make sure NiFi is running and `covid-cleaned` has data (send some with the producer):

   ```powershell
   py producer/producer.py data/covid_19_data.csv 2020-02-01 2020-02-20
   ```

3. **Test without a database first** (console mode, `WRITE_TO_DB=false`):

   ```powershell
   docker run --rm -it --user root --network covid-19-bigdata_default `
     -v "${PWD}/spark:/app" `
     -e WRITE_TO_DB=false `
     apache/spark:3.5.3-python3 `
     /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy `
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /app/processing.py
   ```

   Every 10 seconds you should see tables with countries, dates and numbers. Stop with `Ctrl+C`.

4. **Write to PostgreSQL** (after Member 6's `postgres` service is running and `schema.sql` was applied):

   ```powershell
   docker run --rm -it --user root --network covid-19-bigdata_default `
     -v "${PWD}/spark:/app" `
     -e PG_HOST=postgres -e PG_DB=covid_db -e PG_USER=postgres -e PG_PASSWORD=postgres `
     apache/spark:3.5.3-python3 `
     bash -c "pip install -q -r /app/requirements.txt && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 /app/processing.py"
   ```

   Use the real host name / user / password defined in the PostgreSQL service of `docker-compose.yml`.

Settings (environment variables): `KAFKA_SERVERS`, `KAFKA_TOPIC`, `STARTING_OFFSETS`
(`earliest` default), `TRIGGER_INTERVAL`, `WRITE_TO_DB`, `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`,
`PG_PASSWORD`, `CHECKPOINT_DIR`.

## How to check the results

```bash
docker exec -it <postgres-container> psql -U postgres -d covid_db -c "SELECT * FROM country_totals ORDER BY total_cases DESC NULLS LAST LIMIT 5;"
```

Compare with the producer output: for example `Egypt` on `2020-05-01` must have `total_cases = 5895`.

## Notes / limitations

- The checkpoint lives inside the container (`/tmp/covid-checkpoints`), so every `docker run`
  starts again from `earliest`. This is safe because of the upserts.
- Records are never replaced by 0. `daily_summary` sums skip `NULL`s, so a day where some countries
  have unknown values is a lower bound.
- If the producer is run twice, `covid-cleaned` contains every message twice. Results stay correct
  (`max` + upsert).
- Not tested yet against the full dataset (about 87,000 messages).
