"""Real SQL Server regressions for issue 402: batching, insert strategies, types and refresh.

The test runs only when the local lab connection variables are present; otherwise the
collected item is skipped, so no CI job contacts a server. Run it with:

    ODIBI_TEST_SQLSERVER_HOST, ODIBI_TEST_SQLSERVER_PORT, ODIBI_TEST_SQLSERVER_DATABASE,
    ODIBI_TEST_SQLSERVER_USERNAME, ODIBI_TEST_SQLSERVER_PASSWORD

set to the lab values. Credentials are read from the environment and never printed.
"""

import os

import pandas as pd
import pytest

from odibi.config import (
    SqlServerMergeOptions,
    SqlServerOverwriteOptions,
    SqlServerOverwriteStrategy,
)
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


TYPED_TABLE = "dbo.odibi_issue402_typed"
TYPES = {
    "period": "VARCHAR(10)",
    "code": "VARCHAR(5)",
    "name": "NVARCHAR(40)",
    "value": "DECIMAL(18,4)",
    "ts": "DATETIME2(6)",
}


def _typed_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "period": ["2024-01", "2024-01", "2024-02"],
            "code": ["00123", "00045", "00123"],
            "name": ["Zürich – 東京", "Ñandú", "plain"],
            "value": [1234.5678, None, -0.0001],
            "measure": [1.5, None, 3.25],
            "ts": pd.to_datetime(
                [
                    "2026-12-30 12:00:00.123456",
                    "2026-12-30 12:00:00.000001",
                    "2026-12-31 23:59:59.999999",
                ]
            ),
        }
    )


def _drop(conn: AzureSQL, *tables: str) -> None:
    for table in tables:
        conn.execute_sql(f"IF OBJECT_ID('{table}') IS NOT NULL DROP TABLE {table}")


def test_declared_types_keys_and_values_survive_create_update_and_insert():
    conn = _connection()
    writer = SqlServerMergeWriter(conn, insert_options={"insert_strategy": "fast_executemany"})
    options = SqlServerMergeOptions(
        auto_create_table=True,
        primary_key_on_merge_keys=True,
        staging_schema="dbo",
        column_types=TYPES,
    )
    first = _typed_frame()
    try:
        _drop(conn, TYPED_TABLE, TYPED_TABLE + "_staging")
        writer.merge_pandas(first.copy(), TYPED_TABLE, ["period", "code"], options)
        columns = conn.read_sql(
            "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH AS len, NUMERIC_PRECISION AS p, "
            "NUMERIC_SCALE AS s, DATETIME_PRECISION AS dp, IS_NULLABLE FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_NAME = 'odibi_issue402_typed'"
        ).set_index("COLUMN_NAME")
        assert (columns.loc["period", "DATA_TYPE"], columns.loc["period", "len"]) == ("varchar", 10)
        assert (columns.loc["name", "DATA_TYPE"], columns.loc["name", "len"]) == ("nvarchar", 40)
        assert (columns.loc["value", "p"], columns.loc["value", "s"]) == (18, 4)
        assert (columns.loc["ts", "DATA_TYPE"], columns.loc["ts", "dp"]) == ("datetime2", 6)
        assert columns.loc["code", "IS_NULLABLE"] == "NO"
        keys = conn.read_sql(
            "SELECT COUNT(*) AS n FROM sys.key_constraints WHERE type = 'PK' "
            "AND parent_object_id = OBJECT_ID('dbo.odibi_issue402_typed')"
        )
        assert keys.n[0] == 1

        second = first.copy()
        second.loc[1, "value"] = 9.5
        second = pd.concat([second, first.iloc[[0]].assign(period="2024-03")], ignore_index=True)
        result = writer.merge_pandas(second.copy(), TYPED_TABLE, ["period", "code"], options)
        assert (result.inserted, result.updated) == (1, 3)

        stored = conn.read_sql(f"SELECT * FROM {TYPED_TABLE} ORDER BY period, code").reset_index(
            drop=True
        )
        expected = second.sort_values(["period", "code"]).reset_index(drop=True)
        assert stored["code"].tolist() == expected["code"].tolist()
        assert stored["name"].tolist() == expected["name"].tolist()
        assert stored["value"].astype(float).tolist() == expected["value"].tolist()
        assert stored["measure"].isna().tolist() == expected["measure"].isna().tolist()
        assert pd.to_datetime(stored["ts"]).tolist() == expected["ts"].tolist()
    finally:
        _drop(conn, TYPED_TABLE, TYPED_TABLE + "_staging")
        conn.close()


def test_failed_merge_leaves_the_target_unchanged():
    conn = _connection()
    writer = SqlServerMergeWriter(conn)
    options = SqlServerMergeOptions(
        auto_create_table=True,
        primary_key_on_merge_keys=True,
        staging_schema="dbo",
        column_types={"period": "VARCHAR(10)", "code": "VARCHAR(5)", "amount": "INT"},
    )
    good = pd.DataFrame({"period": ["2024-01", "2024-02"], "code": ["a", "b"], "amount": [1, 2]})
    bad = pd.DataFrame(
        {"period": ["2024-01", "2024-03"], "code": ["a", "c"], "amount": [10, "not a number"]}
    )
    try:
        _drop(conn, TYPED_TABLE, TYPED_TABLE + "_staging")
        writer.merge_pandas(good, TYPED_TABLE, ["period", "code"], options)
        with pytest.raises(Exception):
            writer.merge_pandas(bad, TYPED_TABLE, ["period", "code"], options)
        stored = conn.read_sql(f"SELECT period, code, amount FROM {TYPED_TABLE} ORDER BY period")
        pd.testing.assert_frame_equal(stored, good, check_dtype=False)
    finally:
        _drop(conn, TYPED_TABLE, TYPED_TABLE + "_staging")
        conn.close()


@pytest.mark.parametrize(
    "strategy, insert_strategy",
    [
        (SqlServerOverwriteStrategy.TRUNCATE_INSERT, "multi_values"),
        (SqlServerOverwriteStrategy.TRUNCATE_INSERT, "fast_executemany"),
        (SqlServerOverwriteStrategy.DELETE_INSERT, "multi_values"),
        (SqlServerOverwriteStrategy.DELETE_INSERT, "fast_executemany"),
    ],
)
def test_failed_refresh_rolls_back_to_the_previous_rows_and_constraints(strategy, insert_strategy):
    """The duplicate key sits in a later batch, so earlier batches insert before the failure."""
    conn = _connection()
    writer = SqlServerMergeWriter(
        conn, insert_options={"insert_strategy": insert_strategy, "chunksize": 2}
    )
    original = pd.DataFrame({"id": [1, 2, 3], "v": ["a", "b", "c"]})
    reload = pd.DataFrame({"id": [10, 11, 12, 13, 13], "v": ["n"] * 5})
    try:
        _drop(conn, TYPED_TABLE)
        conn.execute_sql(
            f"CREATE TABLE {TYPED_TABLE} (id INT NOT NULL PRIMARY KEY, v NVARCHAR(10))"
        )
        conn.write_table(original, "odibi_issue402_typed", schema="dbo", if_exists="append")
        with pytest.raises(Exception):
            writer.overwrite_pandas(
                reload, TYPED_TABLE, SqlServerOverwriteOptions(strategy=strategy, batch_size=2)
            )
        stored = conn.read_sql(f"SELECT id, v FROM {TYPED_TABLE} ORDER BY id")
        pd.testing.assert_frame_equal(stored, original, check_dtype=False)
        keys = conn.read_sql(
            "SELECT COUNT(*) AS n FROM sys.key_constraints WHERE type = 'PK' "
            "AND parent_object_id = OBJECT_ID('dbo.odibi_issue402_typed')"
        )
        assert keys.n[0] == 1

        writer.overwrite_pandas(
            reload.iloc[:4], TYPED_TABLE, SqlServerOverwriteOptions(strategy=strategy)
        )
        assert conn.read_sql(f"SELECT COUNT(*) AS n FROM {TYPED_TABLE}").n[0] == 4
    finally:
        _drop(conn, TYPED_TABLE)
        conn.close()
