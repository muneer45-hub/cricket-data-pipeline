"""
Stage 4 (part 2) - Transform Cricsheet IPL data from Bronze to Silver with PySpark.

Bronze (input):
    data/bronze/cricsheet/ipl/ingest_date=YYYY-MM-DD/matches/*.json
    One deeply nested JSON file per match.

Silver (output, Parquet):
    data/silver/cricsheet/ipl/matches/      one row per match
    data/silver/cricsheet/ipl/deliveries/   one row per ball, partitioned by season_year

Run it from the project root:
    python processing/cricsheet_to_silver.py
"""

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
BRONZE_DIR = Path("data/bronze/cricsheet/ipl")
SILVER_DIR = Path("data/silver/cricsheet/ipl")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
# We tell Spark exactly which fields to read and what type each one is.
# Why not let Spark guess (schema inference)?
#   1. It is faster - Spark does not have to scan every file first.
#   2. It is safer - e.g. "season" is a number in some files (2017) and text
#      in others ("2007/08"). Reading it as a string handles both.
#   3. Fields we do not list here (like the player registry) are simply skipped.

# One ball
DELIVERY_SCHEMA = StructType([
    StructField("batter", StringType()),
    StructField("bowler", StringType()),
    StructField("non_striker", StringType()),
    StructField("runs", StructType([
        StructField("batter", IntegerType()),
        StructField("extras", IntegerType()),
        StructField("total", IntegerType()),
    ])),
    StructField("extras", StructType([
        StructField("wides", IntegerType()),
        StructField("noballs", IntegerType()),
        StructField("byes", IntegerType()),
        StructField("legbyes", IntegerType()),
        StructField("penalty", IntegerType()),
    ])),
    StructField("wickets", ArrayType(StructType([
        StructField("kind", StringType()),
        StructField("player_out", StringType()),
    ]))),
])

# One over = a list of balls
OVER_SCHEMA = StructType([
    StructField("over", IntegerType()),
    StructField("deliveries", ArrayType(DELIVERY_SCHEMA)),
])

# One innings = a list of overs
INNINGS_SCHEMA = StructType([
    StructField("team", StringType()),
    StructField("super_over", BooleanType()),
    StructField("overs", ArrayType(OVER_SCHEMA)),
])

# Facts about the match
INFO_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("dates", ArrayType(StringType())),
    StructField("event", StructType([
        StructField("name", StringType()),
        StructField("match_number", IntegerType()),
        StructField("stage", StringType()),
    ])),
    StructField("match_type", StringType()),
    StructField("outcome", StructType([
        StructField("winner", StringType()),
        StructField("result", StringType()),
        StructField("method", StringType()),
        StructField("by", StructType([
            StructField("runs", IntegerType()),
            StructField("wickets", IntegerType()),
        ])),
    ])),
    StructField("player_of_match", ArrayType(StringType())),
    StructField("season", StringType()),
    StructField("teams", ArrayType(StringType())),
    StructField("toss", StructType([
        StructField("decision", StringType()),
        StructField("winner", StringType()),
    ])),
    StructField("venue", StringType()),
])

# The whole file
MATCH_FILE_SCHEMA = StructType([
    StructField("info", INFO_SCHEMA),
    StructField("innings", ArrayType(INNINGS_SCHEMA)),
])


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------
def create_spark_session() -> SparkSession:
    """Start Spark on this machine, using all available CPU cores."""
    spark = (
        SparkSession.builder
        .appName("cricsheet_bronze_to_silver")
        .master("local[*]")
        # Our data is small, so a few shuffle partitions are enough
        # (the default of 200 would create lots of tiny tasks).
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")  # hide Spark's INFO noise
    return spark


def find_latest_bronze_folder() -> Path:
    """Return the matches folder of the most recent download."""
    ingest_folders = sorted(BRONZE_DIR.glob("ingest_date=*"))
    if not ingest_folders:
        raise FileNotFoundError(
            f"No Bronze data found in {BRONZE_DIR}. "
            "Run ingestion/cricsheet_download.py first."
        )
    # Folder names contain the date (YYYY-MM-DD), so the last one
    # alphabetically is also the newest.
    return ingest_folders[-1] / "matches"


def read_bronze(spark: SparkSession, matches_dir: Path) -> DataFrame:
    """Read every match file into one DataFrame (one row per match)."""
    raw = (
        spark.read
        .schema(MATCH_FILE_SCHEMA)
        # Each file is one JSON object spread over many lines.
        .option("multiLine", "true")
        .json(str(matches_dir))
    )

    # The match id is not inside the file - it is the file name,
    # e.g. ".../matches/1082591.json" -> 1082591
    return raw.withColumn(
        "match_id",
        F.regexp_extract(F.input_file_name(), r"(\d+)\.json$", 1).cast("int"),
    )


def build_matches(raw: DataFrame) -> DataFrame:
    """Flatten the 'info' section into one clean row per match."""
    match_date = F.to_date(F.col("info.dates")[0])

    return (
        raw.select(
            "match_id",
            F.col("info.season").alias("season"),
            # Every IPL season is played inside one calendar year, so the
            # year of the match date is a clean numeric season.
            F.year(match_date).alias("season_year"),
            match_date.alias("match_date"),
            F.col("info.event.name").alias("event_name"),
            F.col("info.event.match_number").alias("match_number"),
            F.col("info.event.stage").alias("stage"),
            F.col("info.venue").alias("venue"),
            F.col("info.city").alias("city"),
            F.col("info.teams")[0].alias("team1"),
            F.col("info.teams")[1].alias("team2"),
            F.col("info.toss.winner").alias("toss_winner"),
            F.col("info.toss.decision").alias("toss_decision"),
            F.col("info.outcome.winner").alias("winner"),
            # If there is a winner the result is "win". Otherwise Cricsheet
            # gives the reason: "tie" or "no result".
            F.when(F.col("info.outcome.winner").isNotNull(), F.lit("win"))
             .otherwise(F.col("info.outcome.result"))
             .alias("result"),
            F.col("info.outcome.by.runs").alias("win_by_runs"),
            F.col("info.outcome.by.wickets").alias("win_by_wickets"),
            F.col("info.outcome.method").alias("method"),  # e.g. D/L
            F.col("info.player_of_match")[0].alias("player_of_match"),
        )
        .dropDuplicates(["match_id"])
    )


def build_deliveries(raw: DataFrame) -> DataFrame:
    """
    Turn the nested innings -> overs -> deliveries into one row per ball.

    'explode' turns a list into rows: a match with 2 innings becomes 2 rows,
    each innings with 20 overs becomes 20 rows, and so on.
    'posexplode' does the same but also gives the position in the list,
    which we use to number the innings and the balls.
    """
    # Step 1: one row per innings
    innings = raw.select(
        "match_id",
        F.year(F.to_date(F.col("info.dates")[0])).alias("season_year"),
        F.col("info.teams").alias("teams"),
        F.posexplode("innings").alias("innings_index", "innings"),
    )

    # Step 2: one row per over
    overs = innings.select(
        "match_id",
        "season_year",
        "teams",
        (F.col("innings_index") + 1).alias("innings_number"),
        F.col("innings.team").alias("batting_team"),
        F.coalesce(F.col("innings.super_over"), F.lit(False)).alias("is_super_over"),
        F.explode("innings.overs").alias("over"),
    )

    # Step 3: one row per ball
    balls = overs.select(
        "match_id",
        "season_year",
        "teams",
        "innings_number",
        "batting_team",
        "is_super_over",
        # Cricsheet counts overs from 0, cricket fans count from 1.
        (F.col("over.over") + 1).alias("over_number"),
        F.posexplode("over.deliveries").alias("ball_index", "delivery"),
    )

    # Step 4: pick the columns we want from each ball
    return balls.select(
        "match_id",
        "season_year",
        "innings_number",
        "batting_team",
        # The bowling team is whichever of the two teams is not batting.
        F.when(F.col("teams")[0] == F.col("batting_team"), F.col("teams")[1])
         .otherwise(F.col("teams")[0])
         .alias("bowling_team"),
        "is_super_over",
        "over_number",
        (F.col("ball_index") + 1).alias("ball_in_over"),
        F.col("delivery.batter").alias("batter"),
        F.col("delivery.bowler").alias("bowler"),
        F.col("delivery.non_striker").alias("non_striker"),
        F.col("delivery.runs.batter").alias("runs_batter"),
        F.col("delivery.runs.extras").alias("runs_extras"),
        F.col("delivery.runs.total").alias("runs_total"),
        # Most balls have no extras, so these are missing -> use 0.
        F.coalesce(F.col("delivery.extras.wides"), F.lit(0)).alias("wides"),
        F.coalesce(F.col("delivery.extras.noballs"), F.lit(0)).alias("noballs"),
        F.coalesce(F.col("delivery.extras.byes"), F.lit(0)).alias("byes"),
        F.coalesce(F.col("delivery.extras.legbyes"), F.lit(0)).alias("legbyes"),
        F.coalesce(F.col("delivery.extras.penalty"), F.lit(0)).alias("penalty"),
        # 'wickets' is a list (almost always with one item) or missing.
        F.col("delivery.wickets").isNotNull().alias("is_wicket"),
        F.col("delivery.wickets")[0]["kind"].alias("wicket_kind"),
        F.col("delivery.wickets")[0]["player_out"].alias("player_out"),
    )


def check_quality(matches: DataFrame, deliveries: DataFrame) -> None:
    """Simple data quality checks. Stop the job if something is wrong."""
    match_count = matches.count()
    delivery_count = deliveries.count()
    logger.info("Silver rows: %s matches, %s deliveries", match_count, delivery_count)

    if match_count == 0 or delivery_count == 0:
        raise ValueError("Quality check failed: a Silver table is empty")

    missing_ids = matches.filter(F.col("match_id").isNull()).count()
    if missing_ids > 0:
        raise ValueError(f"Quality check failed: {missing_ids} matches have no match_id")

    missing_dates = matches.filter(F.col("match_date").isNull()).count()
    if missing_dates > 0:
        raise ValueError(f"Quality check failed: {missing_dates} matches have no date")

    logger.info("Quality checks passed")


def write_silver(matches: DataFrame, deliveries: DataFrame) -> None:
    """Save both tables as Parquet. 'overwrite' makes re-runs safe (idempotent)."""
    matches_path = str(SILVER_DIR / "matches")
    deliveries_path = str(SILVER_DIR / "deliveries")

    # Small table -> a single file is enough.
    matches.coalesce(1).write.mode("overwrite").parquet(matches_path)
    logger.info("Wrote %s", matches_path)

    # Bigger table -> one folder per season (season_year=2008, 2009, ...).
    # A query for one season then only reads that folder.
    (
        deliveries
        .repartition("season_year")
        .write.mode("overwrite")
        .partitionBy("season_year")
        .parquet(deliveries_path)
    )
    logger.info("Wrote %s", deliveries_path)


def main() -> None:
    spark = create_spark_session()
    try:
        matches_dir = find_latest_bronze_folder()
        logger.info("Reading Bronze files from %s", matches_dir)

        # cache() keeps the parsed files in memory, because we use them
        # twice (once for matches, once for deliveries).
        raw = read_bronze(spark, matches_dir).cache()

        matches = build_matches(raw)
        deliveries = build_deliveries(raw)

        check_quality(matches, deliveries)
        write_silver(matches, deliveries)

        logger.info("Bronze to Silver completed successfully")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
