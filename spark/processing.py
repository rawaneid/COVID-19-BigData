"""Member 5 - Spark Structured Streaming & Analytics.

covid-cleaned (Kafka)  ->  Spark Structured Streaming  ->  PostgreSQL (covid_db)

Two streaming queries read the same topic:

1. trends  : one row per (country, date)  -> table daily_trends
             + a per-date global rollup recomputed by Spark -> table daily_summary
2. totals  : one row per country (latest totals) -> table country_totals

Design decisions
- Values in the stream are CUMULATIVE (total_*), so "total cases by country" is
  max(total_cases), never sum(total_cases).
- max() per (country, date) also removes the duplicate China rows that NiFi can
  produce (the real row + an all-zero placeholder row) and makes replays safe.
- Missing values stay NULL. A negative number is invalid and becomes NULL.
  Nothing is ever replaced by 0.
- Results are UPSERTed (INSERT ... ON CONFLICT DO UPDATE), so running the job
  again does not create duplicate rows.

Run: see spark/README.md
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

# ----------------------------------------------------------------- settings
KAFKA_SERVERS = os.getenv("KAFKA_SERVERS", "kafka:29092")  # INTERNAL listener (Spark runs in Docker)
TOPIC = os.getenv("KAFKA_TOPIC", "covid-cleaned")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "10 seconds")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/covid-checkpoints")

# WRITE_TO_DB=false -> only print results to the console (test Kafka -> Spark without PostgreSQL)
WRITE_TO_DB = os.getenv("WRITE_TO_DB", "true").lower() == "true"
PG_HOST = os.getenv("PG_HOST", "postgres")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "covid_db")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "postgres")
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {"user": PG_USER, "password": PG_PASSWORD, "driver": "org.postgresql.Driver"}

# ------------------------------------------------------------------- schema
NUMBER_COLS = ["new_cases", "new_deaths", "total_cases", "total_deaths", "total_recovered", "active_cases"]
TREND_COLS = ["country", "date"] + NUMBER_COLS

# Same contract as nifi/README.md section 3. "date" arrives as text YYYY-MM-DD.
SCHEMA = StructType(
    [StructField("country", StringType()), StructField("date", StringType())]
    + [StructField(c, LongType()) for c in NUMBER_COLS]
)

UPSERT_TRENDS = """
INSERT INTO daily_trends (country, date, new_cases, new_deaths, total_cases, total_deaths,
                          total_recovered, active_cases)
VALUES %s
ON CONFLICT (country, date) DO UPDATE SET
    new_cases = EXCLUDED.new_cases, new_deaths = EXCLUDED.new_deaths,
    total_cases = EXCLUDED.total_cases, total_deaths = EXCLUDED.total_deaths,
    total_recovered = EXCLUDED.total_recovered, active_cases = EXCLUDED.active_cases
"""

UPSERT_TOTALS = """
INSERT INTO country_totals (country, total_cases, total_deaths, last_date)
VALUES %s
ON CONFLICT (country) DO UPDATE SET
    total_cases = EXCLUDED.total_cases, total_deaths = EXCLUDED.total_deaths,
    last_date = EXCLUDED.last_date
"""

UPSERT_SUMMARY = """
INSERT INTO daily_summary (date, new_cases, new_deaths, total_cases, total_deaths, countries)
VALUES %s
ON CONFLICT (date) DO UPDATE SET
    new_cases = EXCLUDED.new_cases, new_deaths = EXCLUDED.new_deaths,
    total_cases = EXCLUDED.total_cases, total_deaths = EXCLUDED.total_deaths,
    countries = EXCLUDED.countries
"""


# ------------------------------------------------------------- read + clean
def read_cleaned(spark):
    """Kafka topic covid-cleaned -> typed, validated streaming DataFrame."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )
    # JSON text -> columns. A message that is not valid JSON gives all-null columns.
    parsed = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r")).select("r.*")

    df = parsed.withColumn("date", F.to_date("date", "yyyy-MM-dd"))
    # incomplete records: no country or no valid date -> cannot be analysed, skip them
    df = df.filter(F.col("country").isNotNull() & (F.trim("country") != "") & F.col("date").isNotNull())
    # negative numbers are invalid -> NULL (F.when without otherwise gives NULL; NULL stays NULL)
    for c in NUMBER_COLS:
        df = df.withColumn(c, F.when(F.col(c) >= 0, F.col(c)))
    return df


# ----------------------------------------------------------------- database
def upsert(sql, rows):
    """Run one INSERT ... ON CONFLICT for a list of tuples (small result sets only)."""
    if not rows:
        return
    import psycopg2
    from psycopg2.extras import execute_values

    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD)
    try:
        with conn:  # commit on success, rollback on error
            with conn.cursor() as cur:
                execute_values(cur, sql, rows)
    finally:
        conn.close()


def summarize(df):
    """Global rollup per date. sum() ignores NULLs, so unknown values are not counted as 0."""
    return df.groupBy("date").agg(
        F.sum("new_cases").alias("new_cases"),
        F.sum("new_deaths").alias("new_deaths"),
        F.sum("total_cases").alias("total_cases"),
        F.sum("total_deaths").alias("total_deaths"),
        F.countDistinct("country").alias("countries"),
    )


# --------------------------------------------------------- foreachBatch sinks
def write_trends(batch_df, batch_id):
    """Called once per micro-batch with the (country, date) rows that changed."""
    rows = batch_df.select(*TREND_COLS).collect()
    if not rows:
        return

    if not WRITE_TO_DB:
        print(f"\n[trends] batch {batch_id}: {len(rows)} (country, date) rows")
        batch_df.orderBy("date", "country").show(10, truncate=False)
        print("[summary] (this batch only)")
        summarize(batch_df).orderBy("date").show(10, truncate=False)
        return

    upsert(UPSERT_TRENDS, [tuple(r) for r in rows])

    # Recompute the global rollup of every date touched by this batch from the full table,
    # so a date whose records arrive in several batches is still correct.
    spark = batch_df.sparkSession
    dates = ",".join(f"'{d.isoformat()}'" for d in sorted({r["date"] for r in rows}))
    touched = spark.read.jdbc(
        JDBC_URL, f"(SELECT * FROM daily_trends WHERE date IN ({dates})) AS t", properties=JDBC_PROPS
    )
    summary = summarize(touched).collect()
    upsert(UPSERT_SUMMARY, [tuple(r) for r in summary])
    print(f"[trends] batch {batch_id}: upserted {len(rows)} daily rows, {len(summary)} daily summaries")


def write_totals(batch_df, batch_id):
    rows = batch_df.select("country", "total_cases", "total_deaths", "last_date").collect()
    if not rows:
        return
    if not WRITE_TO_DB:
        print(f"\n[totals] batch {batch_id}: {len(rows)} countries changed")
        batch_df.orderBy(F.col("total_cases").desc_nulls_last()).show(10, truncate=False)
        return
    upsert(UPSERT_TOTALS, [tuple(r) for r in rows])
    print(f"[totals] batch {batch_id}: upserted {len(rows)} countries")


# --------------------------------------------------------------------- main
def main():
    spark = (
        SparkSession.builder.appName("covid-streaming")
        .config("spark.sql.shuffle.partitions", "4")  # small data: the default 200 is wasteful
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"Reading '{TOPIC}' from {KAFKA_SERVERS}; write to PostgreSQL: {WRITE_TO_DB}")

    cleaned = read_cleaned(spark)

    # 1) one row per (country, date): max() = latest known value, removes duplicates
    trends = cleaned.groupBy("country", "date").agg(*[F.max(c).alias(c) for c in NUMBER_COLS])

    # 2) latest cumulative totals per country
    totals = cleaned.groupBy("country").agg(
        F.max("total_cases").alias("total_cases"),
        F.max("total_deaths").alias("total_deaths"),
        F.max("date").alias("last_date"),
    )

    (
        trends.writeStream.outputMode("update")
        .foreachBatch(write_trends)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/trends")
        .trigger(processingTime=TRIGGER)
        .start()
    )
    (
        totals.writeStream.outputMode("update")
        .foreachBatch(write_totals)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/totals")
        .trigger(processingTime=TRIGGER)
        .start()
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
