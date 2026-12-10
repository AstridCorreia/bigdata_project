"""Raw -> silver: clean the international football results and write them as Iceberg tables.

Run on Onyxia (vscode-pyspark): python3 src/spark/silver.py
"""
import sys
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

MAJOR_TOURNAMENTS = [
    "FIFA World Cup", "UEFA Euro", "Copa América", "African Cup of Nations", "AFC Asian Cup",
    "Gold Cup", "CONCACAF Championship", "Oceania Nations Cup", "Confederations Cup",
]


def read_raw(spark, raw_path):
    results = (
        spark.read.option("header", True).csv(f"{raw_path}/results.csv")
        .select(
            F.to_date("date").alias("match_date"),
            F.trim("home_team").alias("home_team"),
            F.trim("away_team").alias("away_team"),
            F.col("home_score").cast("int").alias("home_score"),
            F.col("away_score").cast("int").alias("away_score"),
            F.trim("tournament").alias("tournament"),
            F.trim("city").alias("city"),
            F.trim("country").alias("country"),
            (F.upper("neutral") == "TRUE").alias("neutral"),
        )
    )
    shootouts = (
        spark.read.option("header", True).csv(f"{raw_path}/shootouts.csv")
        .select(
            F.to_date("date").alias("match_date"),
            "home_team", "away_team", "winner",
            F.when(F.col("first_shooter") != "", F.col("first_shooter")).alias("first_shooter"),
        )
    )
    former_names = (
        spark.read.option("header", True).csv(f"{raw_path}/former_names.csv")
        .select("current", "former", F.to_date("start_date").alias("start_date"),
                F.to_date("end_date").alias("end_date"))
    )
    return results, shootouts, former_names


def build_silver(results, shootouts, former_names):
    """Returns the silver DataFrames and the data quality counters."""
    dq = {"raw_rows": results.count()}

    # 1. Exact duplicates and rows without a valid score
    deduped = results.dropDuplicates()
    dq["exact_duplicates_removed"] = dq["raw_rows"] - deduped.count()
    valid = deduped.where(
        F.col("match_date").isNotNull() & F.col("home_score").isNotNull() & F.col("away_score").isNotNull()
        & (F.col("home_score") >= 0) & (F.col("away_score") >= 0)
    )
    dq["invalid_rows_removed"] = deduped.count() - valid.count()

    # 2. Same date + same teams but different scores: we keep both rows and flag them
    key = ["match_date", "home_team", "away_team"]
    w_key = Window.partitionBy(*key)
    valid = valid.withColumn("is_duplicate_key", F.count("*").over(w_key) > 1)
    dq["duplicate_key_rows_flagged"] = valid.where("is_duplicate_key").count()

    # 3. The country column uses the historical name of the country (e.g. "Soviet Union"),
    #    the team columns use the current name (e.g. "Russia"). Normalize the country with former_names.
    fn = former_names.alias("fn")
    joined = valid.alias("r").join(
        fn,
        (F.col("r.country") == F.col("fn.former"))
        & F.col("r.match_date").between(F.col("fn.start_date"), F.col("fn.end_date")),
        "left",
    )
    matches = joined.select(
        "r.*",
        F.coalesce(F.col("fn.current"), F.col("r.country")).alias("country_current"),
    )
    dq["country_renamed"] = matches.where(F.col("country") != F.col("country_current")).count()

    # 4. Inconsistent venue: flagged as neutral but the "home" team plays in its own country
    inconsistent = F.col("neutral") & (F.col("home_team") == F.col("country_current"))
    dq["neutral_flag_corrected"] = matches.where(inconsistent).count()
    matches = matches.withColumn("neutral", F.when(inconsistent, F.lit(False)).otherwise(F.col("neutral")))

    # 5. Home team not in the country of the match (non-FIFA teams like Catalonia in Spain): only flagged
    matches = matches.withColumn(
        "home_outside_country", ~F.col("neutral") & (F.col("home_team") != F.col("country_current"))
    )
    dq["home_outside_country_flagged"] = matches.where("home_outside_country").count()

    # 6. Derived columns
    tournament = F.col("tournament")
    matches = (
        matches
        .withColumn("match_id", F.sha2(F.concat_ws("|", *key, "home_score", "away_score"), 256))
        .withColumn("match_year", F.year("match_date"))
        .withColumn("decade", (F.floor(F.year("match_date") / 10) * 10).cast("int"))
        .withColumn(
            "competition_type",
            F.when(tournament == "Friendly", "friendly")
            .when(F.lower(tournament).contains("qualification"), "qualification")
            .when(F.lower(tournament).contains("nations league"), "nations_league")
            .when(tournament.isin(MAJOR_TOURNAMENTS), "major_tournament")
            .otherwise("other_tournament"),
        )
        .withColumn(
            "result",
            F.when(F.col("home_score") > F.col("away_score"), "H")
            .when(F.col("home_score") < F.col("away_score"), "A")
            .otherwise("D"),
        )
        .select(
            "match_id", "match_date", "match_year", "decade", "home_team", "away_team",
            "home_score", "away_score", "result", "tournament", "competition_type", "city",
            "country", "country_current", "neutral", "home_outside_country", "is_duplicate_key",
        )
    )

    # 7. One row per team and per match, to compare each team at home and away
    def side(team, opponent, gf, ga, venue):
        return matches.select(
            "match_id", "match_date", "decade", "competition_type",
            F.col(team).alias("team"), F.col(opponent).alias("opponent"),
            F.col(gf).alias("goals_for"), F.col(ga).alias("goals_against"),
            F.when(F.col("neutral"), "neutral").otherwise(venue).alias("venue"),
        )

    team_matches = (
        side("home_team", "away_team", "home_score", "away_score", "home")
        .unionByName(side("away_team", "home_team", "away_score", "home_score", "away"))
        .withColumn(
            "points",
            F.when(F.col("goals_for") > F.col("goals_against"), 3)
            .when(F.col("goals_for") == F.col("goals_against"), 1)
            .otherwise(0),
        )
    )

    # 8. Shootouts: keep the link with the match, flag the missing information
    shootouts = shootouts.dropDuplicates()
    dq["shootouts_rows"] = shootouts.count()
    dq["shootouts_missing_first_shooter"] = shootouts.where(F.col("first_shooter").isNull()).count()
    match_keys = matches.select(*key).distinct().withColumn("has_match", F.lit(True))
    shootouts = (
        shootouts.join(match_keys, key, "left")
        .withColumn("has_match", F.coalesce("has_match", F.lit(False)))
        .withColumn("first_shooter_won", F.col("first_shooter") == F.col("winner"))
    )
    dq["shootouts_without_match"] = shootouts.where(~F.col("has_match")).count()

    dq["silver_matches"] = matches.count()
    dq["silver_team_matches"] = team_matches.count()
    return matches, team_matches, shootouts, dq


def main():
    from session import CATALOG, get_spark

    start = time.time()
    spark, bucket = get_spark("football-silver")
    raw_path = f"s3a://{bucket}/football/raw"

    results, shootouts, former_names = read_raw(spark, raw_path)
    matches, team_matches, shootouts, dq = build_silver(results, shootouts, former_names)

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.football_silver")
    matches.writeTo(f"{CATALOG}.football_silver.matches").createOrReplace()
    team_matches.writeTo(f"{CATALOG}.football_silver.team_matches").createOrReplace()
    shootouts.writeTo(f"{CATALOG}.football_silver.shootouts").createOrReplace()

    print("Data quality report")
    for name, value in dq.items():
        print(f"  {name:<36} {value}")
    for table in ["matches", "team_matches", "shootouts"]:
        n = spark.table(f"{CATALOG}.football_silver.{table}").count()
        print(f"  {CATALOG}.football_silver.{table:<14} {n} rows")
    print(f"Silver done in {time.time() - start:.1f} s")
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
