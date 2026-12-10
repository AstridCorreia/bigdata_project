"""Runs gold.sql on Trino and prints the results.

Run on Onyxia: uv run python src/trino/run_gold.py
"""
import os
import time
from pathlib import Path

import pandas as pd
import trino

conn = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"),
    port=int(os.environ.get("TRINO_PORT", "8080")),
    user=os.environ.get("TRINO_USER", os.environ.get("KUBERNETES_NAMESPACE", "user")),
    http_scheme="http",
    catalog="lakehouse",
)

pd.set_option("display.width", 200)
start = time.time()
script = Path(__file__).with_name("gold.sql").read_text()
statements = [s.strip() for s in script.split(";") if s.strip()]

for statement in statements:
    # remove the comment lines to print a short title
    lines = [line for line in statement.splitlines() if line.strip() and not line.strip().startswith("--")]
    statement = "\n".join(lines).strip()
    cur = conn.cursor()
    t = time.time()
    cur.execute(statement)
    rows = cur.fetchall()
    print(f"-- {lines[0].strip()[:80]} ({time.time() - t:.2f} s)")
    if statement.upper().startswith("SELECT"):
        print(pd.DataFrame(rows, columns=[c[0] for c in cur.description]).to_string(index=False))
    print()

print(f"Gold done in {time.time() - start:.1f} s")
