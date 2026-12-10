"""Measurements used in the report to compare the alternatives.

- DuckDB alone on the raw CSV (alternative: no Spark, no Iceberg)
- Trino on the silver Iceberg tables (chosen solution)
- Storage: raw CSV vs silver Parquet files of the Iceberg tables

Run on Onyxia: uv run python src/bench/benchmark.py
"""
import os
import time

import duckdb
import trino

RUNS = 3
bucket = os.environ["LAB_BUCKET_NAME"]
raw = f"s3://{bucket}/football/raw"

con = duckdb.connect()
con.sql(f"""
    CREATE SECRET (
        TYPE s3, PROVIDER credential_chain,
        ENDPOINT '{os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")}',
        REGION 'us-east-1', URL_STYLE 'path')
""")
cur = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"),
    port=int(os.environ.get("TRINO_PORT", "8080")),
    user=os.environ.get("TRINO_USER", os.environ.get("KUBERNETES_NAMESPACE", "user")),
    http_scheme="http",
).cursor()

duckdb_query = f"""
    SELECT (year(date) // 10) * 10 AS decade,
           avg(CASE WHEN home_score > away_score THEN 3 WHEN home_score = away_score THEN 1 ELSE 0 END)
         - avg(CASE WHEN away_score > home_score THEN 3 WHEN home_score = away_score THEN 1 ELSE 0 END)
    FROM read_csv('{raw}/results.csv') WHERE NOT neutral GROUP BY 1
"""
trino_query = """
    SELECT decade, avg(points) FILTER (WHERE venue = 'home') - avg(points) FILTER (WHERE venue = 'away')
    FROM lakehouse.football_silver.team_matches WHERE venue IN ('home', 'away') GROUP BY 1
"""


def timed(run):
    times = []
    for _ in range(RUNS):
        t = time.time()
        run()
        times.append(time.time() - t)
    return min(times), sum(times) / RUNS


def run_trino(query):
    cur.execute(query)
    return cur.fetchall()


print(f"Query: home advantage by decade (best / mean of {RUNS} runs)")
print("  DuckDB on raw CSV (S3)       %.2f s / %.2f s" % timed(lambda: con.sql(duckdb_query).fetchall()))
print("  Trino on silver Iceberg      %.2f s / %.2f s" % timed(lambda: run_trino(trino_query)))

print("Storage")
raw_size = con.sql(f"SELECT sum(size) FROM read_blob('{raw}/*.csv')").fetchall()[0][0]
print(f"  raw CSV files                {raw_size / 1e6:.2f} MB")
for table in ["matches", "team_matches", "shootouts"]:
    size, files, rows = run_trino(
        f'SELECT sum(file_size_in_bytes), count(*), sum(record_count) '
        f'FROM lakehouse.football_silver."{table}$files"'
    )[0]
    print(f"  silver.{table:<14} Parquet {size / 1e6:.2f} MB, {files} file(s), {rows} rows")
