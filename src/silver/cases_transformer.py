from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.validation import require_columns


def transform_cases(
    cases_raw: DataFrame,
    states: DataFrame,
) -> DataFrame:
    """
    Clean raw state-level case and death data.

    Input:
    date, state, cases, deaths

    Output:
    full_date, state_code, state_name,
    cases_cum, deaths_cum, year, month, day
    """

    # Confirm that the source has the expected columns.
    require_columns(
        cases_raw,
        ["date", "state", "cases", "deaths"],
        "Cases dataset",
    )

    cases_silver = (
        cases_raw

        # Convert a string such as 2020-05-15 into a Spark date.
        .withColumn(
            "full_date",
            F.to_date(
                F.col("date").cast("string"),
                "yyyy-MM-dd",
            ),
        )

        # Clean the full state name before matching.
        .withColumn(
            "state_name_raw",
            F.initcap(
                F.trim(F.col("state"))
            ),
        )

        # Match the full state name with its abbreviation.
        # Example: New York -> NY
        .join(
            states,
            F.col("state_name_raw")
            == states["state_name"],
            "left",
        )

        # Convert cases from CSV text into a numeric value.
        .withColumn(
            "cases_cum",
            F.col("cases").cast("long"),
        )

        # Convert deaths from CSV text into a numeric value.
        .withColumn(
            "deaths_cum",
            F.col("deaths").cast("long"),
        )

        # Add date parts for S3 partitioning.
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

        # Keep only the final Silver columns.
        .select(
            "full_date",
            "state_code",
            "state_name",
            "cases_cum",
            "deaths_cum",
            "year",
            "month",
            "day",
        )

        # Remove records without a valid date or state mapping.
        .dropna(
            subset=["full_date", "state_code"]
        )

        # Keep one record for each state and date.
        .dropDuplicates(
            ["full_date", "state_code"]
        )
    )

    return cases_silver