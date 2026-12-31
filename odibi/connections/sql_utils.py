"""SQL connection utilities and format detection."""

# All format strings that indicate a SQL database connection
SQL_FORMATS = frozenset(
    {
        "sql",
        "sql_server",
        "azure_sql",
        "postgres",
        "postgresql",
    }
)


def is_sql_format(fmt: str) -> bool:
    """Check if a format string represents a SQL database connection.

    Args:
        fmt: The format string from pipeline configuration

    Returns:
        True if the format is a SQL database type
    """
    return fmt in SQL_FORMATS


def sql_insert_options(options: dict) -> dict:
    """Return the ``write.options`` that control how rows are inserted into a SQL table.

    ``chunksize`` bounds rows per INSERT statement (or per parameter array with
    ``insert_strategy: fast_executemany``, SQL Server only). Unset keys are omitted so each
    connection keeps its own default.
    """
    return {
        key: options[key]
        for key in ("chunksize", "insert_strategy")
        if options.get(key) is not None
    }
