from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_cases_silver(
    dataframe: DataFrame,
) -> None:
    """
    Check that the transformed cases dataset is usable.
    """

    # The output must contain at least one row.
    if not dataframe.take(1):
        raise ValueError(
            "Silver cases dataset is empty"
        )

    # Dates and state codes are required.
    invalid_rows = (
        dataframe
        .filter(
            F.col("full_date").isNull()
            | F.col("state_code").isNull()
        )
        .count()
    )

    if invalid_rows > 0:
        raise ValueError(
            f"Silver cases contains "
            f"{invalid_rows} invalid rows"
        )

    # Each state and date combination should be unique.
    duplicate_keys = (
        dataframe
        .groupBy(
            "full_date",
            "state_code",
        )
        .count()
        .filter(
            F.col("count") > 1
        )
        .count()
    )

    if duplicate_keys > 0:
        raise ValueError(
            f"Silver cases contains "
            f"{duplicate_keys} duplicate keys"
        )


def validate_testing_silver(
    dataframe: DataFrame,
) -> None:
    """
    Check that transformed testing data is usable.
    """

    if not dataframe.take(1):
        raise ValueError(
            "Silver testing dataset is empty"
        )

    invalid_rows = (
        dataframe
        .filter(
            F.col("full_date").isNull()
            | F.col("state_code").isNull()
        )
        .count()
    )

    if invalid_rows > 0:
        raise ValueError(
            f"Silver testing contains "
            f"{invalid_rows} invalid rows"
        )