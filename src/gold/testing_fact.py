from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.transformations import (
    create_date_id,
)

"""
Daily tests are calculated from cumulative tests:
    Daily tests are calculated from cumulative tests:

The project’s positivity rate is:
    cumulative positive tests / cumulative total tests
    
    positive = 200
    total = 1000

    positivity_rate = 0.20
"""

def build_testing_fact(
    testing: DataFrame,
) -> DataFrame:
    """
    Create daily testing and positivity metrics.
    """

    # Order testing rows independently for each state.
    state_window = (
        Window
        .partitionBy("state_code")
        .orderBy("full_date")
    )

    fact_testing = (
        testing

        # Create the date dimension foreign key.
        .withColumn(
            "date_id",
            create_date_id("full_date"),
        )

        # Get the previous cumulative test total.
        .withColumn(
            "previous_tests",
            F.lag(
                "tests_total_cum"
            ).over(state_window),
        )

        # Calculate newly reported tests.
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

        # Calculate cumulative positivity.
        # Avoid division when the total is zero.
        .withColumn(
            "positivity_rate",
            F.when(
                F.col("tests_total_cum") > 0,
                F.col("tests_pos_cum").cast("double")
                / F.col("tests_total_cum").cast("double"),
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