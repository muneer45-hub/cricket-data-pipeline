"""
Stage 5 (part 1) - Load the Cricsheet Silver tables from Parquet into PostgreSQL.

Why: dbt builds the Gold layer with SQL *inside* the database, so the
Silver data has to be in PostgreSQL first.

Input (Parquet):
    data/silver/cricsheet/ipl/matches/
    data/silver/cricsheet/ipl/deliveries/

Output (PostgreSQL, schema "silver"):
    silver.ipl_matches
    silver.ipl_deliveries

Run it from the project root (the database must be running):
    python loading/silver_to_postgres.py
"""

import logging
import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
SILVER_DIR = Path("data/silver/cricsheet/ipl")
TARGET_SCHEMA = "silver"

# Parquet folder name -> PostgreSQL table name
TABLES = {
    "matches": "ipl_matches",
    "deliveries": "ipl_deliveries",
}

# Spark talks to databases through JDBC and needs a driver for each database.
# There are two ways to give Spark the PostgreSQL driver:
#   1. SPARK_JDBC_JAR is set  -> use that driver file. The Airflow image
#      downloads the driver once while it is built and sets this variable,
#      so the pipeline does not depend on the internet for it at run time.
#   2. Otherwise              -> let Spark download the driver by name
#      (used when running the script by hand outside Docker).
JDBC_DRIVER_JAR = os.getenv("SPARK_JDBC_JAR")
JDBC_DRIVER_PACKAGE = "org.postgresql:postgresql:42.7.4"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def get_db_settings() -> dict:
    """Read the database connection details from the .env file."""
    load_dotenv()
    return {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": os.getenv("DB_PORT", "5432"),
        "dbname": os.getenv("DB_NAME"),
        "user": os.getenv("DB_USER"),
        "password": os.getenv("DB_PASSWORD"),
    }


def create_schema(db: dict) -> None:
    """Create the 'silver' schema if it does not exist yet.

    A schema is like a folder inside the database. It keeps the Cricsheet
    tables separate from the CricAPI tables (which live in 'public').
    """
    connection = psycopg2.connect(**db)
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA}")
    finally:
        connection.close()
    logger.info("Schema '%s' is ready", TARGET_SCHEMA)


def create_spark_session() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("silver_parquet_to_postgres")
        .master("local[*]")
    )

    if JDBC_DRIVER_JAR:
        builder = builder.config("spark.jars", JDBC_DRIVER_JAR)
    else:
        builder = builder.config("spark.jars.packages", JDBC_DRIVER_PACKAGE)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_table(spark: SparkSession, db: dict, folder: str, table: str) -> int:
    """Copy one Parquet table into PostgreSQL and return the row count."""
    dataframe = spark.read.parquet(str(SILVER_DIR / folder))
    row_count = dataframe.count()

    # reWriteBatchedInserts makes the driver send many rows per request,
    # which is much faster than one INSERT per row.
    jdbc_url = (
        f"jdbc:postgresql://{db['host']}:{db['port']}/{db['dbname']}"
        "?reWriteBatchedInserts=true"
    )

    (
        dataframe.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", f"{TARGET_SCHEMA}.{table}")
        .option("user", db["user"])
        .option("password", db["password"])
        .option("driver", "org.postgresql.Driver")
        # overwrite + truncate = empty the table and fill it again.
        # The table itself is kept, so dbt models built on top of it
        # do not break. Re-running gives the same result (idempotent).
        .option("truncate", "true")
        .mode("overwrite")
        .save()
    )

    logger.info("Loaded %s rows into %s.%s", row_count, TARGET_SCHEMA, table)
    return row_count


def verify_row_count(db: dict, table: str, expected: int) -> None:
    """Check that PostgreSQL really has the same number of rows as Parquet."""
    connection = psycopg2.connect(**db)
    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM {TARGET_SCHEMA}.{table}")
            actual = cursor.fetchone()[0]
    finally:
        connection.close()

    if actual != expected:
        raise ValueError(
            f"Row count mismatch for {table}: Parquet has {expected}, "
            f"PostgreSQL has {actual}"
        )
    logger.info("Verified %s.%s: %s rows", TARGET_SCHEMA, table, actual)


def main() -> None:
    db = get_db_settings()
    create_schema(db)

    spark = create_spark_session()
    try:
        for folder, table in TABLES.items():
            row_count = load_table(spark, db, folder, table)
            verify_row_count(db, table, row_count)
        logger.info("Silver to PostgreSQL completed successfully")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
