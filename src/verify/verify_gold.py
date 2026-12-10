"""Independent verification of the gold result.

DuckDB recomputes the home advantage directly from the RAW CSV files on S3, with a different method
(one row per match, no unpivot, no Spark, no Iceberg), then compares it with the gold table read through Trino.

Run on Onyxia: uv run python src/verify/verify_gold.py
"""
import os
import sys

import duckdb
import trino

bucket = os.environ["LAB_BUCKET_NAME"]
raw = f"s3://{bucket}/football/raw"

con = duckdb.connect()
con.sql(f"""
    CREATE SECRET (
        TYPE s3, PROVIDER credential_chain,
        ENDPOINT '{os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")}',
        REGION 'us-east-1', URL_STYLE 'path')
""")

# Same cleaning rules as the silver step, written again in SQL
duckdb_result = con.sql(f"""
    WITH results AS (
        SELECT * FROM read_csv('{raw}/results.csv')
    ),
    former AS (
        SELECT * FROM read_csv('{raw}/former_names.csv')
    ),
    matches AS (
        SELECT r.*,
               coalesce(f.current, r.country) AS country_current
        FROM results r
        LEFT JOIN former f
          ON r.country = f.former AND r.date BETWEEN f.start_date AND f.end_date
    ),
    home_matches AS (
        SELECT (year(date) // 10) * 10 AS decade, home_score, away_score
        FROM matches
        WHERE NOT neutral OR home_team = country_current
    )
    SELECT decade,
           count(*) AS matches,
           avg(CASE WHEN home_score > away_score THEN 3 WHEN home_score = away_score THEN 1 ELSE 0 END)
               AS home_points_per_match,
           avg(CASE WHEN away_score > home_score THEN 3 WHEN home_score = away_score THEN 1 ELSE 0 END)
               AS away_points_per_match
    FROM home_matches
    GROUP BY decade
    ORDER BY decade
""").fetchall()

conn = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"),
    port=int(os.environ.get("TRINO_PORT", "8080")),
    user=os.environ.get("TRINO_USER", os.environ.get("KUBERNETES_NAMESPACE", "user")),
    http_scheme="http",
)
cur = conn.cursor()
cur.execute("""
    SELECT decade, matches, home_points_per_match, away_points_per_match
    FROM lakehouse.football_gold.home_advantage_by_decade
    ORDER BY decade
""")
gold = {row[0]: row[1:] for row in cur.fetchall()}

errors = 0
print(f"{'decade':>6} {'matches':>8} {'gold':>8} {'home ppm':>9} {'gold':>9} {'away ppm':>9} {'gold':>9}  check")
for decade, n, home_ppm, away_ppm in duckdb_result:
    g_n, g_home, g_away = gold.get(decade, (None, None, None))
    ok = g_n == n and abs(g_home - home_ppm) < 1e-9 and abs(g_away - away_ppm) < 1e-9
    errors += not ok
    print(f"{decade:>6} {n:>8} {g_n:>8} {home_ppm:>9.4f} {g_home:>9.4f} {away_ppm:>9.4f} {g_away:>9.4f}  "
          f"{'OK' if ok else 'MISMATCH'}")

if len(gold) != len(duckdb_result):
    errors += 1
    print(f"Different number of decades: DuckDB {len(duckdb_result)}, gold {len(gold)}")

print("VERIFICATION PASSED" if errors == 0 else f"VERIFICATION FAILED ({errors} errors)")
sys.exit(1 if errors else 0)
