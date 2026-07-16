from pyspark.sql import DataFrame


def require_columns(
    dataframe: DataFrame,
    required_columns: list[str],
    dataset_name: str,
) -> None:
    """
    Stop the pipeline when required columns are missing.
    """

    # Find columns required by the job but missing from the data.
    missing_columns = sorted(
        set(required_columns) - set(dataframe.columns)
    )

    if missing_columns:
        raise ValueError(
            f"{dataset_name} is missing columns: "
            f"{missing_columns}"
        )


def require_nonempty(
    dataframe: DataFrame,
    dataset_name: str,
) -> None:
    """
    Stop the pipeline if the source contains no rows.
    """

    # take(1) checks for one record without counting everything.
    if not dataframe.take(1):
        raise ValueError(
            f"{dataset_name} is empty"
        )