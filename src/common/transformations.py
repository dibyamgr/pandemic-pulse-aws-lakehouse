from pyspark.sql import Column
from pyspark.sql import functions as F


def upper_trim(column_name: str) -> Column:
    """
    Remove spaces and convert text to uppercase.

    Example:
    ' ny ' becomes 'NY'
    """
    return F.upper(
        F.trim(F.col(column_name))
    )


def title_trim(column_name: str) -> Column:
    """
    Remove spaces and convert text to title case.

    Example:
    ' new york ' becomes 'New York'
    """
    return F.initcap(
        F.trim(F.col(column_name))
    )


def create_date_id(column_name: str) -> Column:
    """
    Convert a date into an integer date key.

    Example:
    2020-05-15 becomes 20200515
    """
    return F.date_format(
        F.col(column_name),
        "yyyyMMdd",
    ).cast("int")