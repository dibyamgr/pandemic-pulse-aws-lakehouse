from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.validation import require_nonempty
from src.quality.silver_checks import (
    validate_cases_silver,
    validate_testing_silver,
)
from src.silver.cases_transformer import transform_cases
from src.silver.testing_transformer import transform_testing


def run_silver_pipeline(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
) -> None:
    """
    Read Bronze CSV files, transform them,
    validate them, and write Silver Parquet.
    """

    # ----------------------------------------------
    # Read the state lookup file
    # ----------------------------------------------
    states_raw = (
        spark.read
        .option("header", True)
        .csv(f"{bronze_path}/static/states_abv.csv")
    )

    print(f"State lookup columns: {states_raw.columns}")

    # Your file contains:
    # State, Abbreviation
    states = (
        states_raw
        .select(
            # Convert values such as "ny" into "NY".
            F.upper(
                F.trim(F.col("Abbreviation"))
            ).alias("state_code"),

            # Convert values such as "new york" into "New York".
            F.initcap(
                F.trim(F.col("State"))
            ).alias("state_name"),
        )
        .dropDuplicates(["state_code"])
    )

    # ----------------------------------------------
    # Read raw case data
    # ----------------------------------------------
    cases_raw = (
        spark.read
        .option("header", True)
        .csv(f"{bronze_path}/nytimes/us_states.csv")
    )

    # ----------------------------------------------
    # Read raw testing data
    # ----------------------------------------------
    testing_raw = (
        spark.read
        .option("header", True)
        .csv(
            f"{bronze_path}/covid_tracking/"
            "states_daily.csv"
        )
    )

    # Confirm sources contain records.
    require_nonempty(states, "State lookup")
    require_nonempty(cases_raw, "Cases dataset")
    require_nonempty(testing_raw, "Testing dataset")

    # Transform the raw datasets.
    cases_silver = transform_cases(
        cases_raw,
        states,
    )

    testing_silver = transform_testing(
        testing_raw,
        states,
    )

    # Validate transformed data.
    validate_cases_silver(cases_silver)
    validate_testing_silver(testing_silver)

    # Write standardized cases as partitioned Parquet.
    (
        cases_silver.write
        .mode("overwrite")
        .partitionBy(
            "state_code",
            "year",
            "month",
            "day",
        )
        .parquet(
            f"{silver_path}/cases_standardized"
        )
    )

    # Write standardized testing data.
    (
        testing_silver.write
        .mode("overwrite")
        .partitionBy(
            "state_code",
            "year",
            "month",
            "day",
        )
        .parquet(
            f"{silver_path}/testing_standardized"
        )
    )

    print("Silver pipeline completed successfully.")