"""Real SQL Server regression for the merge first-load batching fix (issue 402 phase 1).

The test runs only when the local lab connection variables are present; otherwise the
collected item is skipped, so no CI job contacts a server. Run it with:

    ODIBI_TEST_SQLSERVER_HOST, ODIBI_TEST_SQLSERVER_PORT, ODIBI_TEST_SQLSERVER_DATABASE,
    ODIBI_TEST_SQLSERVER_USERNAME, ODIBI_TEST_SQLSERVER_PASSWORD

set to the lab values. Credentials are read from the environment and never printed.
"""

import os

import pandas as pd
import pytest

from odibi.config import SqlServerMergeOptions
from odibi.connections.azure_sql import AzureSQL
from odibi.writers.sql_server_writer import SqlServerMergeWriter

_REQUIRED_ENV = (
    "ODIBI_TEST_SQLSERVER_HOST",
    "ODIBI_TEST_SQLSERVER_PORT",
    "ODIBI_TEST_SQLSERVER_DATABASE",
    "ODIBI_TEST_SQLSERVER_USERNAME",
    "ODIBI_TEST_SQLSERVER_PASSWORD",
)

_missing = [name for name in _REQUIRED_ENV if not os.environ.get(name)]

pytestmark = [
    pytest.mark.extras,
    pytest.mark.skipif(
        bool(_missing),
        reason="SQL Server connection variables not set: " + ", ".join(_missing),
    ),
]

TARGET_TABLE = "dbo.odibi_issue402_merge_batching"
STAGING_TABLE = "dbo.odibi_issue402_merge_batching_staging"
WIDE_TABLE = "odibi_issue402_wide"
MERGE_KEYS = ["period", "series"]


def _connection() -> AzureSQL:
    """Build the lab connection from environment variables."""
    return AzureSQL(
        server=os.environ["ODIBI_TEST_SQLSERVER_HOST"],
        database=os.environ["ODIBI_TEST_SQLSERVER_DATABASE"],
        port=int(os.environ["ODIBI_TEST_SQLSERVER_PORT"]),
        username=os.environ["ODIBI_TEST_SQLSERVER_USERNAME"],
        password=os.environ["ODIBI_TEST_SQLSERVER_PASSWORD"],
        auth_mode="sql",
        driver="ODBC Driver 18 for SQL Server",
        trust_server_certificate=True,
    )


def _frame(rows: int) -> pd.DataFrame:
    """Build a 12-column frame with `rows` distinct merge keys."""
    return pd.DataFrame(
        {
            "period": [f"2024{index:04d}" for index in range(rows)],
            "duoarea": ["R10"] * rows,
            "area_name": ["Region 10"] * rows,
            "product": ["EPG0"] * rows,
            "product_name": ["Natural Gas"] * rows,
            "process": ["PP"] * rows,
            "process_name": ["Production"] * rows,
            "series": [f"S{index:05d}" for index in range(rows)],
            "series_description": ["Synthetic series"] * rows,
            "value": [float(index) for index in range(rows)],
            "units": ["MMcf"] * rows,
            "_ingested_at": ["2024-01-01T00:00:00"] * rows,
        }
    )


def _drop_scratch_tables(conn: AzureSQL) -> None:
    for table in (STAGING_TABLE, TARGET_TABLE):
        conn.execute_sql(f"IF OBJECT_ID('{table}') IS NOT NULL DROP TABLE {table}")


@pytest.mark.parametrize("insert_strategy", ["multi_values", "fast_executemany"])
def test_first_load_merge_batches_and_is_idempotent(insert_strategy):
    """A 12-column first load above the old 1000-row default succeeds and is idempotent."""
    conn = _connection()
    writer = SqlServerMergeWriter(conn, insert_options={"insert_strategy": insert_strategy})
    options = SqlServerMergeOptions(
        auto_create_table=True,
        primary_key_on_merge_keys=True,
        staging_schema="dbo",
    )
    frame = _frame(1500)
    expected = (
        frame[["period", "series", "value"]]
        .sort_values(["period", "series"])
        .reset_index(drop=True)
    )

    try:
        _drop_scratch_tables(conn)

        first = writer.merge_pandas(frame.copy(), TARGET_TABLE, MERGE_KEYS, options)
        assert first.inserted == len(frame)
        assert conn.read_sql(f"SELECT COUNT(*) AS n FROM {TARGET_TABLE}").iloc[0, 0] == len(frame)

        writer.merge_pandas(frame.copy(), TARGET_TABLE, MERGE_KEYS, options)
        assert conn.read_sql(f"SELECT COUNT(*) AS n FROM {TARGET_TABLE}").iloc[0, 0] == len(frame)
        stored = conn.read_sql(
            f"SELECT period, series, value FROM {TARGET_TABLE} ORDER BY period, series"
        )
        pd.testing.assert_frame_equal(stored.reset_index(drop=True), expected)
    finally:
        _drop_scratch_tables(conn)
        conn.close()


@pytest.mark.parametrize("insert_strategy", ["multi_values", "fast_executemany"])
def test_wide_frame_with_nulls_round_trips(insert_strategy):
    """73 columns cap multi_values at 27 rows per statement; both strategies keep every value."""
    conn = _connection()
    rows = 3000
    frame = pd.DataFrame({"row_id": range(rows)})
    for column in range(72):
        frame[f"c{column}"] = [None if row % 7 == 0 else float(row * column) for row in range(rows)]
    try:
        written = conn.write_table(
            frame, WIDE_TABLE, schema="dbo", if_exists="replace", insert_strategy=insert_strategy
        )
        stored = conn.read_sql(f"SELECT * FROM dbo.{WIDE_TABLE} ORDER BY row_id")
        assert written == rows
        pd.testing.assert_frame_equal(stored, frame, check_dtype=False)
    finally:
        conn.execute_sql(
            f"IF OBJECT_ID('dbo.{WIDE_TABLE}') IS NOT NULL DROP TABLE dbo.{WIDE_TABLE}"
        )
        conn.close()
