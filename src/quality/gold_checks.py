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
    Validate calculated testing metrics.

    NULL positivity rates are allowed because some
    source records do not support a valid calculation.
    """

    # Find non-null rates outside the expected range.
    invalid_rates = (
        dataframe
        .filter(
            F.col("positivity_rate").isNotNull()
            & (
                (F.col("positivity_rate") < 0)
                | (F.col("positivity_rate") > 1)
            )
        )
        .count()
    )

    # These indicate a transformation error and should fail.
    if invalid_rates > 0:
        raise ValueError(
            f"Testing fact contains "
            f"{invalid_rates} invalid non-null rates"
        )

    # Count source records for which positivity could not be derived.
    null_rates = (
        dataframe
        .filter(
            F.col("positivity_rate").isNull()
        )
        .count()
    )

    print(
        f"Testing fact contains {null_rates} "
        "rows with unavailable positivity rates."
    )

    # Ensure daily tests were not calculated as negative.
    negative_tests = (
        dataframe
        .filter(
            F.col("new_tests") < 0
        )
        .count()
    )

    if negative_tests > 0:
        raise ValueError(
            f"Testing fact contains "
            f"{negative_tests} negative new_tests values"
        )