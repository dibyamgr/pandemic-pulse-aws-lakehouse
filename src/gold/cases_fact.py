from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.transformations import (
    create_date_id,
)

# Suppose cumulative cases are:
    # May 14: 100
    # May 15: 125
# Then:
    # new_cases = 125 - 100
    # new_cases = 25
# lag() reads the previous row for the same state.
    # Window.partitionBy("state_code")
    # prevents New York from being compared with California.
# F.greatest(value, F.lit(0))
    # changes negative corrections to zero.
    # The first available record has no previous day, so this implementation assigns zero.

def build_cases_fact(
    cases: DataFrame,
) -> DataFrame:
    """
    Create daily cases and deaths metrics.
    """

    # Create a separate ordered window for every state.
    state_window = (
        Window
        .partitionBy("state_code")
        .orderBy("full_date")
    )

    fact_cases = (
        cases

        # Create the date dimension foreign key.
        .withColumn(
            "date_id",
            create_date_id("full_date"),
        )

        # Read the previous day's cumulative cases.
        .withColumn(
            "previous_cases",
            F.lag("cases_cum").over(
                state_window
            ),
        )

        # Read the previous day's cumulative deaths.
        .withColumn(
            "previous_deaths",
            F.lag("deaths_cum").over(
                state_window
            ),
        )

        # Daily cases =
        # current cumulative cases - previous cumulative cases.
        .withColumn(
            "new_cases",
            F.when(
                F.col("previous_cases").isNull(),
                F.lit(0),
            ).otherwise(
                F.greatest(
                    F.col("cases_cum")
                    - F.col("previous_cases"),
                    F.lit(0),
                )
            ),
        )

        # Daily deaths =
        # current cumulative deaths - previous cumulative deaths.
        .withColumn(
            "new_deaths",
            F.when(
                F.col("previous_deaths").isNull(),
                F.lit(0),
            ).otherwise(
                F.greatest(
                    F.col("deaths_cum")
                    - F.col("previous_deaths"),
                    F.lit(0),
                )
            ),
        )

        # Keep only warehouse fact columns.
        .select(
            "date_id",
            "state_code",
            "cases_cum",
            "deaths_cum",
            F.col("new_cases").cast("long"),
            F.col("new_deaths").cast("long"),
        )
    )

    return fact_cases