"""Column type specifications for auto-created SQL Server tables (issue 402 phase 3)."""

from unittest.mock import MagicMock

import pandas as pd
import pytest

from odibi.config import SqlServerMergeOptions, SqlServerOverwriteOptions
from odibi.writers.sql_server_types import parse_column_types, parse_sql_server_type
from odibi.writers.sql_server_writer import SqlServerMergeWriter


@pytest.mark.parametrize(
    "spec, ddl, key_bytes",
    [
        ("nvarchar(50)", "NVARCHAR(50)", 100),
        ("VARCHAR( 10 )", "VARCHAR(10)", 10),
        ("NVARCHAR(MAX)", "NVARCHAR(MAX)", None),
        ("decimal(18, 4)", "DECIMAL(18,4)", 9),
        ("NUMERIC(5)", "NUMERIC(5,0)", 5),
        ("DATETIME2(6)", "DATETIME2(6)", 8),
        ("datetime2", "DATETIME2(7)", 8),
        ("bigint", "BIGINT", 8),
        ("date", "DATE", 3),
    ],
)
def test_supported_specs_render_canonical_ddl_and_key_width(spec, ddl, key_bytes):
    parsed = parse_sql_server_type(spec)
    assert (parsed.ddl, parsed.key_bytes) == (ddl, key_bytes)


@pytest.mark.parametrize(
    "spec",
    [
        "INT; DROP TABLE dbo.x",
        "NVARCHAR(50) NOT NULL",
        "VARCHAR(8001)",
        "NVARCHAR(0)",
        "DECIMAL(10,12)",
        "DATETIME2(8)",
        "CHAR(MAX)",
        "TEXT",
        "INT(4)",
    ],
)
def test_specs_outside_the_grammar_are_rejected(spec):
    with pytest.raises(ValueError):
        parse_sql_server_type(spec)


def test_column_errors_name_the_column_and_options_validate_early():
    with pytest.raises(ValueError, match="column_types\\['value'\\]"):
        parse_column_types({"value": "DECIMAL(40,2)"})
    with pytest.raises(ValueError):
        SqlServerMergeOptions(column_types={"value": "MONEY"})
    assert SqlServerOverwriteOptions(column_types={"v": "REAL"}).transactional is True


def test_sqlalchemy_types_carry_length_precision_and_scale():
    assert parse_sql_server_type("NVARCHAR(40)").sqlalchemy_type().length == 40
    decimal = parse_sql_server_type("DECIMAL(18,4)").sqlalchemy_type()
    assert (decimal.precision, decimal.scale) == (18, 4)
    assert parse_sql_server_type("DATETIME2(6)").sqlalchemy_type().precision == 6


class TestKeySizing:
    """MAX key columns share the index-key byte budget instead of taking all of it each."""

    @staticmethod
    def _alters(columns, keys, **kwargs):
        conn = MagicMock()
        conn.execute_sql.side_effect = [
            [(name, sql_type, None, None, None) for name, sql_type in columns]
        ] + [None] * len(keys)
        SqlServerMergeWriter(conn)._fix_max_columns_for_indexing("dbo.t", keys, **kwargs)
        return [call.args[0] for call in conn.execute_sql.call_args_list[1:]]

    def test_two_text_keys_split_the_clustered_budget(self):
        alters = self._alters(
            [("period", "nvarchar(MAX)"), ("series", "nvarchar(MAX)")], ["period", "series"]
        )
        assert [a.split()[-1] for a in alters] == ["NVARCHAR(225)", "NVARCHAR(225)"]

    def test_fixed_width_keys_are_subtracted_first(self):
        alters = self._alters([("id", "int"), ("code", "varchar(MAX)")], ["id", "code"])
        assert alters == ["ALTER TABLE [dbo].[t] ALTER COLUMN [code] VARCHAR(896)"]

    def test_nonclustered_index_gets_the_larger_budget(self):
        alters = self._alters([("code", "nvarchar(MAX)")], ["code"], clustered=False)
        assert alters[0].endswith("NVARCHAR(850)")

    def test_data_longer_than_the_share_fails_before_any_alter(self):
        conn = MagicMock()
        conn.execute_sql.return_value = [
            ("a", "nvarchar(MAX)", None, None, None),
            ("b", "nvarchar(MAX)", None, None, None),
        ]
        writer = SqlServerMergeWriter(conn)
        with pytest.raises(ValueError, match="up to 300 characters.*NVARCHAR\\(225\\)"):
            writer._fix_max_columns_for_indexing("dbo.t", ["a", "b"], observed_lengths={"a": 300})
        assert conn.execute_sql.call_count == 1

    def test_declared_keys_wider_than_the_limit_fail(self):
        with pytest.raises(ValueError, match="900-byte"):
            self._alters([("a", "nvarchar(400)"), ("b", "nvarchar(100)")], ["a", "b"])


class TestCreationTypes:
    def test_text_and_timestamps_default_to_unicode_and_datetime2(self):
        df = pd.DataFrame(
            {"name": ["Zürich"], "ts": pd.to_datetime(["2026-01-01 00:00:00.123456"]), "n": [1]}
        )
        dtype = SqlServerMergeWriter._creation_dtype(df, {})
        assert type(dtype["name"]).__name__ == "NVARCHAR" and dtype["name"].length is None
        assert type(dtype["ts"]).__name__ == "DATETIME2" and dtype["ts"].precision == 7
        assert "n" not in dtype

    def test_declared_types_win_and_unknown_columns_fail(self):
        declared = parse_column_types({"name": "VARCHAR(5)"})
        dtype = SqlServerMergeWriter._creation_dtype(pd.DataFrame({"name": ["a"]}), declared)
        assert dtype["name"].length == 5
        options = SqlServerMergeOptions(column_types={"missing": "INT"})
        with pytest.raises(ValueError, match="not in the DataFrame: missing"):
            SqlServerMergeWriter._declared_types(options, ["name"])

    def test_create_table_uses_declared_ddl(self):
        conn = MagicMock()
        df = pd.DataFrame({"code": ["001"], "value": [1.5]})
        SqlServerMergeWriter(conn).create_table_from_pandas(
            df, "dbo.t", column_types=parse_column_types({"code": "VARCHAR(5)"})
        )
        ddl = conn.execute_sql.call_args.args[0]
        assert "[code] VARCHAR(5) NULL" in ddl and "[value] FLOAT NULL" in ddl
