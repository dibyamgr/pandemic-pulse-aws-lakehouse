from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.validation import require_nonempty
from src.quality.silver_checks import validate_cases_silver, validate_testing_silver
from src.silver.cases_transformer import transform_cases
from src.silver.testing_transformer import transform_testing


def run_silver_pipeline(
        spark: SparkSession,
        bronze_path: str,
        silver_path: str
) -> None:
    """
        Run the complete Bronze-to-Silver pipeline.
    """

    # -----------------------------
    # Read the state lookup from s3
    # -----------------------------
    states = (
        spark.read
        .option("header", "true")
        .csv(f"{bronze_path}/static/states_abv.csv")
        .select(
            # Standardize abbreviations such as ny -> NY.
            F.upper(F.trim("abbr")).alias("state_code"),
            # Standardize names such as new york -> New York.
            F.initcap(F.trim("name")).alias("state_name"),
        )
        .dropDuplicates(["state_code"])
    )

    # -----------------------------
    # Read the raw cases CSV
    # -----------------------------
    cases_raw = (
        spark.read
        .option("header", "true")
        .csv(f"{bronze_path}/nytimes/us_states.csv")
    )

    # -----------------------------
    # Read the raw cases CSV
    # -----------------------------
    testing_raw = (
        spark.read
        .option("header", "true")
        .csv(f"{bronze_path}/covid_tracking/states_daily.csv")
    )

    # Stop early when a source file is empty.
    require_nonempty(
        states,
        "State lookup",
    )
    require_nonempty(
        cases_raw,
        "Cases dataset",
    )
    require_nonempty(
        testing_raw,
        "Testing dataset",
    )

    # Apply transformations
    cases_silver = transform_cases(cases_raw,states)
    testing_silver = transform_testing(testing_raw, states)

    # Validate before writing output.
    validate_cases_silver(cases_silver)
    validate_testing_silver(testing_silver)

    # Write Silver cases into parquet with partitions
    (
        cases_silver.write
        .mode("overwrite")
        .partitionBy("state_code", "year", "month", "day")
        .parquet(f"{silver_path}/cases_standarized")
    )

    # Write Silver testing into parquet with partitions
    (
        testing_silvera.write
        .mode("overwrite")
        .partitionBy("state_code", "year", "month", "day")
        .parquet(f"{silver_path}/testing_standarized")
    )

    print(
        "Silver pipeline completed successfully."
    )
