"""
Daily tests are calculated from cumulative tests:
    Daily tests are calculated from cumulative tests:

The project’s positivity rate is:
    cumulative positive tests / cumulative total tests
    
    positive = 200
    total = 1000

    positivity_rate = 0.20
"""

from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.transformations import create_date_id


def build_testing_fact(
    testing: DataFrame,
) -> DataFrame:
    """
    Create daily testing metrics.

    Invalid positivity values are stored as NULL
    instead of failing the whole pipeline.
    """

    # Process every state's records in date order.
    state_window = (
        Window
        .partitionBy("state_code")
        .orderBy("full_date")
    )

    fact_testing = (
        testing

        # Create the date dimension key.
        .withColumn(
            "date_id",
            create_date_id("full_date"),
        )

        # Get the previous cumulative testing total.
        .withColumn(
            "previous_tests",
            F.lag("tests_total_cum").over(
                state_window
            ),
        )

        # Calculate tests reported since the previous row.
        .withColumn(
            "new_tests",
            F.when(
                F.col("previous_tests").isNull(),
                F.lit(0),
            ).otherwise(
                F.greatest(
                    F.col("tests_total_cum")
                    - F.col("previous_tests"),
                    F.lit(0),
                )
            ),
        )

        # A valid positivity calculation requires:
        # 1. Total tests greater than zero
        # 2. Positive tests not negative
        # 3. Positive tests no greater than total tests
        .withColumn(
            "is_valid_positivity",
            (
                (F.col("tests_total_cum") > 0)
                & (F.col("tests_pos_cum") >= 0)
                & (
                    F.col("tests_pos_cum")
                    <= F.col("tests_total_cum")
                )
            ),
        )

        # Calculate positivity only for logically valid rows.
        .withColumn(
            "positivity_rate",
            F.when(
                F.col("is_valid_positivity"),
                (
                    F.col("tests_pos_cum").cast("double")
                    / F.col("tests_total_cum").cast("double")
                ),
            ).otherwise(
                F.lit(None).cast("double")
            ),
        )

        .select(
            "date_id",
            "state_code",
            "tests_total_cum",
            "tests_pos_cum",
            "tests_neg_cum",
            F.col("new_tests").cast("long"),
            "positivity_rate",
        )
    )

    return fact_testing