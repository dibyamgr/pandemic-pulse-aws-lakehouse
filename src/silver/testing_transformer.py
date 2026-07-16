from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.validation import require_columns


def transform_testing(
    testing_raw: DataFrame,
    states: DataFrame,
) -> DataFrame:
    """
    Clean raw state-level COVID testing data.

    Input:
    date, state, positive, negative, totalTestResults

    Output:
    full_date, state_code, state_name,
    tests_total_cum, tests_pos_cum,
    tests_neg_cum, year, month, day
    """

    # Confirm the expected source columns are available.
    require_columns(
        testing_raw,
        [
            "date",
            "state",
            "positive",
            "negative",
            "totalTestResults",
        ],
        "Testing dataset",
    )

    testing_silver = (
        testing_raw

        # Convert 20200515 into the date 2020-05-15.
        .withColumn(
            "full_date",
            F.to_date(
                F.col("date").cast("string"),
                "yyyyMMdd",
            ),
        )

        # Standardize state abbreviations.
        # Example: ' ny ' becomes 'NY'.
        .withColumn(
            "state_code",
            F.upper(
                F.trim(F.col("state"))
            ),
        )

        # Add the full state name using the lookup.
        .join(
            states.select(
                "state_code",
                "state_name",
            ),
            "state_code",
            "left",
        )

        # Convert cumulative testing values to numeric types.
        .withColumn(
            "tests_total_cum",
            F.col("totalTestResults").cast("long"),
        )
        .withColumn(
            "tests_pos_cum",
            F.col("positive").cast("long"),
        )
        .withColumn(
            "tests_neg_cum",
            F.col("negative").cast("long"),
        )

        # Add date partitions.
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

        # Keep the required output columns.
        .select(
            "full_date",
            "state_code",
            "state_name",
            "tests_total_cum",
            "tests_pos_cum",
            "tests_neg_cum",
            "year",
            "month",
            "day",
        )

        # Remove records with invalid primary fields.
        .dropna(
            subset=["full_date", "state_code"]
        )

        # Keep one state record per date.
        .dropDuplicates(
            ["full_date", "state_code"]
        )
    )

    return testing_silver