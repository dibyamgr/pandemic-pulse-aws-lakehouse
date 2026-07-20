from statistics import mode

from pyspark.sql import SparkSession

from src.gold.cases_fact import (
    build_cases_fact
)
from src.gold.dimensions import build_date_dimension, build_state_dimension
from src.gold.testing_fact import build_testing_fact
from src.quality.gold_checks import validate_dimensions, validate_cases_fact, validate_testing_fact

"""
    The Gold pipeline reads Silver Parquet, not Bronze CSV.
    That separation is important:
        Bronze = raw source
        Silver = cleaned source
        Gold = business model
    If source formatting changes, you fix Silver. The Gold business logic can remain mostly unchanged.
"""

def run_gold_pipeline(
    spark: SparkSession,
    silver_path: str,
    gold_path: str,
) -> None:
    """
    Run the complete Silver-to-Gold pipeline.
    """

    print("Reading Silver datasets...")

    cases = spark.read.parquet(
        f"{silver_path}/cases_standardized"
    )

    testing = spark.read.parquet(
        f"{silver_path}/testing_standardized"
    )

    print("Building Gold dimensions...")

    dim_date = build_date_dimension(
        cases,
        testing,
    )

    dim_state = build_state_dimension(
        cases,
        testing,
    )

    print("Building Gold facts...")

    fact_cases = build_cases_fact(cases)
    fact_testing = build_testing_fact(testing)

    print("Validating Gold datasets...")

    validate_dimensions(
        dim_date,
        dim_state,
    )

    validate_cases_fact(fact_cases)
    validate_testing_fact(fact_testing)

    print("Writing Gold dimensions...")

    dim_date.write.mode("overwrite").parquet(
        f"{gold_path}/dim_date"
    )

    dim_state.write.mode("overwrite").parquet(
        f"{gold_path}/dim_state"
    )

    print("Writing Gold fact tables...")

    (
        fact_cases.write
        .mode("overwrite")
        .partitionBy("state_code")
        .parquet(
            f"{gold_path}/fact_cases_state_daily"
        )
    )

    (
        fact_testing.write
        .mode("overwrite")
        .partitionBy("state_code")
        .parquet(
            f"{gold_path}/fact_testing_state_daily"
        )
    )

    print("Gold pipeline completed successfully.")

