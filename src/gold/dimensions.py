from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.transformations import (
    create_date_id,
)

# Dimensions contain descriptive information
# dim_date lets analysts group by:
    # year
    # month
    # weekday
    # weekend
# dim_state stores each state once.

# Fact tables then reference these dimensions using:
    # date_id
    # state_code

def build_date_dimension(
    cases: DataFrame,
    testing: DataFrame,
) -> DataFrame:
    """
    Create one dimension record for each date.
    """

    # Take dates from both Silver datasets.
    all_dates = (
        cases.select("full_date")
        .union(
            testing.select("full_date")
        )
        .dropDuplicates(["full_date"])
    )

    dim_date = (
        all_dates

        # Create an integer warehouse key.
        # Example: 2020-05-15 -> 20200515
        .withColumn(
            "date_id",
            create_date_id("full_date"),
        )

        # Add useful calendar columns.
        .withColumn(
            "year",
            F.year("full_date"),
        )
        .withColumn(
            "month",
            F.month("full_date"),
        )
        .withColumn(
            "day",
            F.dayofmonth("full_date"),
        )

        # Spark dayofweek:
        # Sunday = 1 and Saturday = 7.
        .withColumn(
            "dow",
            F.dayofweek("full_date"),
        )

        # Mark Saturday and Sunday as weekends.
        .withColumn(
            "is_weekend",
            F.dayofweek(
                "full_date"
            ).isin(1, 7),
        )

        .select(
            "date_id",
            "full_date",
            "year",
            "month",
            "day",
            "dow",
            "is_weekend",
        )
    )

    return dim_date


def build_state_dimension(
    cases: DataFrame,
    testing: DataFrame,
) -> DataFrame:
    """
    Create one dimension record for each state.
    """

    dim_state = (
        # Take states from cases.
        cases.select(
            "state_code",
            "state_name",
        )

        # Add any states that appear only in testing.
        .union(
            testing.select(
                "state_code",
                "state_name",
            )
        )

        # Remove incomplete state records.
        .dropna(
            subset=[
                "state_code",
                "state_name",
            ]
        )

        # Keep one record for each state code.
        .dropDuplicates(["state_code"])
    )

    return dim_state