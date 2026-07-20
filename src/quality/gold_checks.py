from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_dimensions(
    dim_date: DataFrame,
    dim_state: DataFrame,
) -> None:
    """
    Validate dimension uniqueness.
    """

    duplicate_dates = (
        dim_date
        .groupBy("date_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_dates > 0:
        raise ValueError(
            f"dim_date contains "
            f"{duplicate_dates} duplicate keys"
        )

    duplicate_states = (
        dim_state
        .groupBy("state_code")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_states > 0:
        raise ValueError(
            f"dim_state contains "
            f"{duplicate_states} duplicate keys"
        )


def validate_cases_fact(
    dataframe: DataFrame,
) -> None:
    """
    Validate the daily cases fact table.
    """

    invalid_metrics = (
        dataframe
        .filter(
            (F.col("new_cases") < 0)
            | (F.col("new_deaths") < 0)
        )
        .count()
    )

    if invalid_metrics > 0:
        raise ValueError(
            f"Cases fact contains "
            f"{invalid_metrics} negative metrics"
        )

    missing_keys = (
        dataframe
        .filter(
            F.col("date_id").isNull()
            | F.col("state_code").isNull()
        )
        .count()
    )

    if missing_keys > 0:
        raise ValueError(
            f"Cases fact contains "
            f"{missing_keys} missing keys"
        )


def validate_testing_fact(
    dataframe: DataFrame,
) -> None:
    """
    Validate the daily testing fact table.
    """

    invalid_rates = (
        dataframe
        .filter(
            (F.col("positivity_rate") < 0)
            | (F.col("positivity_rate") > 1)
        )
        .count()
    )

    if invalid_rates > 0:
        raise ValueError(
            f"Testing fact contains "
            f"{invalid_rates} invalid rates"
        )