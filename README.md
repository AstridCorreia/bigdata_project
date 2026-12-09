# Home advantage in international football

## Authors
- CORREIA Astrid
- ENGLENDER Lorenzo

## Prerequisites
- Onyxia service `vscode-pyspark` with image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`, limits 2000m CPU / 2500Mi memory
- Polaris and Trino deployed in the namespace with Helm (course modules 9 and 10), Trino catalog `lakehouse` on Polaris
- `kubectl`, `aws` CLI with the `default` profile up to date, `uv`

## Dataset
- Name: International football results from 1872 to 2026 (Mart Jürisoo)
- URL: https://github.com/martj42/international_results (commit `ca84241`)
- License: CC0 1.0
- Download date: 2026-12-09
- Size: 3.81 MB (`results.csv` 3.78 MB, 50,093 matches; `shootouts.csv` 31 KB; `former_names.csv` 2 KB)

## Problem statement
Do national teams still win more points at home than away, and has this home advantage decreased since the 1950s?
We compare each team at home and away (points per match: 3 for a win, 1 for a draw), by decade and by type of competition.

## S3 paths
- Raw: `s3://<bucket>/football/raw/` (`<bucket>` = Onyxia namespace, `user-a-correia-ece`)
- Silver (Iceberg, Polaris namespace `football_silver`): `s3://<bucket>/warehouse/football_silver/`
- Gold (Iceberg, Polaris namespace `football_gold`): `s3://<bucket>/warehouse/football_gold/`

## Reproduction
_Work in progress._
