# Home advantage in international football

**Authors:** CORREIA Astrid, ENGLENDER Lorenzo

**Prerequisites:** Onyxia `vscode-pyspark` service (Spark 4.1.1, Python 3.13, 2000Mi), Polaris and Trino deployed in the namespace with the Helm charts of `k8s/` (course modules 9 and 10), `kubectl`, `aws` CLI, `uv`.

**Dataset:** International football results from 1872 to 2026 (Mart Jürisoo), https://github.com/martj42/international_results (commit `ca84241`), license CC0, downloaded on 2026-12-09, 3.81 MB (50,093 matches, 734 shootouts, 36 former country names).

**Problem statement:** Do national teams still get more points at home than away, and has this home advantage decreased since the 1950s? Each team is compared with itself at home and away (3 points for a win, 1 for a draw), by decade and by type of competition.

**S3 paths (bucket `user-a-correia-ece`):** raw `football/raw/` · silver (Iceberg, Polaris namespace `football_silver`) `warehouse/football_silver/` · gold (Iceberg, Polaris namespace `football_gold`) `warehouse/football_gold/`

**Reproduction:** the Onyxia S3 keys are temporary, so first paste the script of "My account > Storage" in the terminal. Every step can be run again.
```bash
git clone https://github.com/AstridCorreia/bigdata_project.git && cd bigdata_project && uv sync
source src/env.sh                        # bucket, Polaris and Trino variables
bash src/refresh_keys.sh                 # restart method: new keys for Polaris, Trino
bash src/ingest.sh                       # 1. ingestion Job -> raw
python3 src/spark/silver.py              # 2. silver (Spark, system Python)
uv run python src/trino/run_gold.py      # 3. gold (Trino)
uv run python src/verify/verify_gold.py  # 4. check (DuckDB): VERIFICATION PASSED
uv run python src/bench/benchmark.py     # 5. measurements
```
If Spark is killed for memory, run `pkill -f type=extensionHost` and run it again. Execution traces: `evidence/`.

**Results:** stable home advantage, +0.71 to +0.78 point per match since the 1960s (0.775 in the 2000s, 0.721 in the 2020s, 95% intervals ±0.06, so no clear decrease). Verified with DuckDB on the raw CSV.
