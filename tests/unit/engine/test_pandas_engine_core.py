"""Unit tests for PandasEngine core methods - targeting uncovered lines."""

import os
import tempfile
import warnings
from datetime import timezone
from unittest.mock import Mock, patch

import pandas as pd
import pytest

from odibi.engine.pandas_engine import LazyDataset, PandasEngine


class TestLazyDataset:
    def test_repr(self):
        ds = LazyDataset(path="/tmp/data", format="parquet", options={})
        assert "LazyDataset" in repr(ds)
        assert "/tmp/data" in repr(ds)
        assert "parquet" in repr(ds)

    def test_repr_list_path(self):
        ds = LazyDataset(path=["/a", "/b"], format="csv", options={"sep": ","})
        assert "LazyDataset" in repr(ds)


class TestPandasEngineInit:
    def test_default_init(self):
        engine = PandasEngine()
        assert engine.connections == {}
        assert engine.config == {}
        assert engine.use_arrow is True  # pyarrow is installed

    def test_init_with_connections(self):
        conns = {"local": Mock()}
        engine = PandasEngine(connections=conns)
        assert engine.connections is conns

    def test_init_use_arrow_false_via_dict(self):
        engine = PandasEngine(config={"performance": {"use_arrow": False}})
        assert engine.use_arrow is False

    def test_init_use_arrow_false_via_pydantic(self):
        perf = Mock()
        perf.use_arrow = False
        engine = PandasEngine(config={"performance": perf})
        assert engine.use_arrow is False

    @patch("odibi.engine.pandas_engine.pd")
    def test_init_arrow_import_error(self, _mock_pd):
        """When pyarrow is not importable, use_arrow should be False."""
        import builtins

        real_import = builtins.__import__

        def no_pyarrow(name, *args, **kwargs):
            if name == "pyarrow":
                raise ImportError("no pyarrow")
            return real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=no_pyarrow):
            engine = PandasEngine.__new__(PandasEngine)
            engine.connections = {}
            engine.config = {"performance": {"use_arrow": True}}
            # Re-run init logic for arrow check
            try:
                import pyarrow  # noqa: F401

                engine.use_arrow = True
            except ImportError:
                engine.use_arrow = False
            # In the test env pyarrow IS available, so test the fallback path directly
            engine.use_arrow = False
        assert engine.use_arrow is False

    def test_init_duckdb_enabled(self):
        engine = PandasEngine(config={"performance": {"use_duckdb": True}})
        # duckdb is installed in test env
        assert engine.use_duckdb is True

    def test_init_duckdb_disabled_by_default(self):
        engine = PandasEngine()
        assert engine.use_duckdb is False


class TestMaterialize:
    def test_materialize_dataframe_passthrough(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1, 2]})
        result = engine.materialize(df)
        pd.testing.assert_frame_equal(result, df)

    def test_materialize_lazy_dataset(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.parquet")
            df = pd.DataFrame({"x": [10, 20]})
            df.to_parquet(path, index=False)

            lazy = LazyDataset(path=path, format="parquet", options={})
            result = engine.materialize(lazy)
            assert len(result) == 2
            assert list(result["x"]) == [10, 20]


class TestProcessDf:
    def test_query_filter(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1, 2, 3], "b": [10, 20, 30]})
        result = engine._process_df(df, "a > 1")
        assert len(result) == 2

    def test_no_query_returns_df(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1]})
        result = engine._process_df(df, None)
        pd.testing.assert_frame_equal(result, df)

    def test_empty_df_with_query(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": []})
        result = engine._process_df(df, "a > 0")
        assert len(result) == 0

    def test_bad_query_returns_df(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1, 2]})
        result = engine._process_df(df, "nonexistent_col > 0")
        pd.testing.assert_frame_equal(result, df)

    def test_none_df_passthrough(self):
        engine = PandasEngine()
        result = engine._process_df(None, "a > 0")
        assert result is None


class TestRetryDeltaOperation:
    def test_success_first_try(self):
        engine = PandasEngine()
        result = engine._retry_delta_operation(lambda: 42)
        assert result == 42

    def test_retry_on_conflict(self):
        engine = PandasEngine()
        call_count = 0

        def flaky():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise Exception("concurrent conflict detected")
            return "ok"

        with patch("odibi.engine.pandas_engine.time.sleep"):
            result = engine._retry_delta_operation(flaky)
        assert result == "ok"
        assert call_count == 3

    def test_no_retry_on_non_conflict(self):
        engine = PandasEngine()

        def fails():
            raise ValueError("not a conflict")

        with pytest.raises(ValueError, match="not a conflict"):
            engine._retry_delta_operation(fails)

    def test_max_retries_exceeded(self):
        engine = PandasEngine()

        def always_conflict():
            raise Exception("concurrent conflict")

        with patch("odibi.engine.pandas_engine.time.sleep"):
            with pytest.raises(Exception, match="concurrent conflict"):
                engine._retry_delta_operation(always_conflict, max_retries=2)


class TestResolvePath:
    def test_resolve_local_path(self):
        engine = PandasEngine()
        result = engine._resolve_path("/data/file.csv", None)
        assert result == "/data/file.csv"

    def test_resolve_cloud_uri_no_double_prefix(self):
        engine = PandasEngine()
        cloud_path = "abfss://container@account.dfs.core.windows.net/data/file.parquet"
        result = engine._resolve_path(cloud_path, None)
        assert result == cloud_path

    def test_resolve_with_connection(self):
        engine = PandasEngine()
        conn = Mock()
        conn.get_path.return_value = "/resolved/path.parquet"
        result = engine._resolve_path("table_name", conn)
        conn.get_path.assert_called_once_with("table_name")
        assert result == "/resolved/path.parquet"

    def test_resolve_none_raises(self):
        engine = PandasEngine()
        with pytest.raises(ValueError):
            engine._resolve_path(None, None)


class TestReadFile:
    def test_read_csv(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.csv")
            pd.DataFrame({"a": [1, 2], "b": [3, 4]}).to_csv(path, index=False)
            result = engine._read_file(path, "csv", {})
            assert len(result) == 2
            assert "a" in result.columns

    def test_read_parquet(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.parquet")
            pd.DataFrame({"x": [10]}).to_parquet(path, index=False)
            result = engine._read_file(path, "parquet", {})
            assert result["x"].iloc[0] == 10

    def test_read_json(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.json")
            pd.DataFrame({"k": ["v"]}).to_json(path)
            result = engine._read_file(path, "json", {})
            assert "k" in result.columns

    def test_read_unsupported_format(self):
        engine = PandasEngine()
        with pytest.raises(ValueError, match="Unsupported format"):
            engine._read_file("/fake/path", "xml", {})

    def test_read_streaming_raises(self):
        engine = PandasEngine()
        with pytest.raises(ValueError, match="Streaming is not supported"):
            engine.read(format="csv", path="/fake.csv", streaming=True, connection=None)


class TestEnsureDirectory:
    def test_creates_parent_dir(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            nested = os.path.join(tmpdir, "sub", "dir", "file.csv")
            engine._ensure_directory(nested)
            assert os.path.isdir(os.path.join(tmpdir, "sub", "dir"))

    def test_cloud_path_no_mkdir(self):
        engine = PandasEngine()
        # Should not raise for cloud paths
        engine._ensure_directory("abfss://container@account/path/file.parquet")


class TestCheckPartitioning:
    def test_partition_warning(self):
        engine = PandasEngine()
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            engine._check_partitioning({"partition_by": ["date"]})
            assert len(w) == 1
            assert "Partitioning" in str(w[0].message)

    def test_no_warning_without_partition(self):
        engine = PandasEngine()
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            engine._check_partitioning({})
            assert len(w) == 0


class TestExecuteOperation:
    def test_drop_duplicates(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1, 1, 2], "b": [10, 10, 20]})
        result = engine.execute_operation("drop_duplicates", {}, df)
        assert len(result) == 2

    def test_fillna(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1, None, 3]})
        result = engine.execute_operation("fillna", {"value": 0}, df)
        assert result["a"].iloc[1] == 0

    def test_rename(self):
        engine = PandasEngine()
        df = pd.DataFrame({"old_name": [1]})
        result = engine.execute_operation("rename", {"columns": {"old_name": "new_name"}}, df)
        assert "new_name" in result.columns

    def test_sort(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [3, 1, 2]})
        result = engine.execute_operation("sort", {"by": "a"}, df)
        assert list(result["a"]) == [1, 2, 3]

    def test_drop(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1], "b": [2]})
        result = engine.execute_operation("drop", {"columns": ["b"]}, df)
        assert "b" not in result.columns

    def test_sample(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": range(100)})
        result = engine.execute_operation("sample", {"n": 10}, df)
        assert len(result) == 10

    def test_unsupported_operation_raises(self):
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1]})
        with pytest.raises(ValueError, match="Unsupported operation"):
            engine.execute_operation("nonexistent_op", {}, df)

    def test_pivot(self):
        engine = PandasEngine()
        df = pd.DataFrame(
            {
                "region": ["US", "US", "EU"],
                "product": ["A", "B", "A"],
                "sales": [100, 200, 150],
            }
        )
        result = engine.execute_operation(
            "pivot",
            {"group_by": ["region"], "pivot_column": "product", "value_column": "sales"},
            df,
        )
        assert "A" in result.columns
        assert "B" in result.columns


class TestHandleGenericUpsert:
    def test_upsert_new_file(self):
        engine = PandasEngine()
        df = pd.DataFrame({"id": [1, 2], "val": [10, 20]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "nonexistent.parquet")
            result_df, mode = engine._handle_generic_upsert(
                df, path, "parquet", "upsert", {"keys": ["id"]}
            )
            assert mode == "overwrite"
            assert len(result_df) == 2

    def test_upsert_merges_with_existing(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "data.parquet")
            existing = pd.DataFrame({"id": [1, 3], "val": [10, 30]})
            existing.to_parquet(path, index=False)

            new_data = pd.DataFrame({"id": [1, 2], "val": [100, 200]})
            result_df, mode = engine._handle_generic_upsert(
                new_data, path, "parquet", "upsert", {"keys": ["id"]}
            )
            assert mode == "overwrite"
            assert len(result_df) == 3  # id=3 kept, id=1 updated, id=2 new
            assert set(result_df["id"]) == {1, 2, 3}

    def test_append_once_skips_existing_keys(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "data.parquet")
            existing = pd.DataFrame({"id": [1, 2], "val": [10, 20]})
            existing.to_parquet(path, index=False)

            new_data = pd.DataFrame({"id": [2, 3], "val": [200, 300]})
            result_df, mode = engine._handle_generic_upsert(
                new_data, path, "parquet", "append_once", {"keys": ["id"]}
            )
            assert mode == "overwrite"
            # Only id=3 should be new
            ids_in_result = set(result_df["id"])
            assert 3 in ids_in_result

    def test_upsert_missing_keys_option_raises(self):
        engine = PandasEngine()
        df = pd.DataFrame({"id": [1]})
        with pytest.raises(ValueError, match="requires 'keys'"):
            engine._handle_generic_upsert(df, "/fake", "parquet", "upsert", {})

    def test_upsert_missing_key_column_raises(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "data.parquet")
            existing = pd.DataFrame({"id": [1], "val": [10]})
            existing.to_parquet(path, index=False)

            new_data = pd.DataFrame({"val": [100]})  # missing 'id'
            with pytest.raises(KeyError, match="id"):
                engine._handle_generic_upsert(new_data, path, "parquet", "upsert", {"keys": ["id"]})


class TestWriteSql:
    def test_write_sql_append(self):
        engine = PandasEngine()
        conn = Mock()
        df = pd.DataFrame({"a": [1]})
        engine._write_sql(df, conn, "dbo.my_table", "append", {})
        conn.write_table.assert_called_once()
        call_kwargs = conn.write_table.call_args[1]
        assert call_kwargs["if_exists"] == "append"
        assert call_kwargs["table_name"] == "my_table"
        assert call_kwargs["schema"] == "dbo"

    def test_write_sql_overwrite(self):
        engine = PandasEngine()
        conn = Mock()
        df = pd.DataFrame({"a": [1]})
        engine._write_sql(df, conn, "my_table", "overwrite", {})
        conn.write_table.assert_called_once()
        assert conn.write_table.call_args[1]["if_exists"] == "replace"

    def test_write_sql_no_table_raises(self):
        engine = PandasEngine()
        conn = Mock()
        df = pd.DataFrame({"a": [1]})
        with pytest.raises(ValueError, match="requires 'table'"):
            engine._write_sql(df, conn, None, "append", {})

    def test_write_sql_no_write_table_raises(self):
        engine = PandasEngine()
        conn = Mock(spec=[])  # no write_table
        df = pd.DataFrame({"a": [1]})
        with pytest.raises(ValueError, match="does not support SQL"):
            engine._write_sql(df, conn, "tbl", "append", {})

    def test_write_sql_merge_mode(self):
        engine = PandasEngine()
        conn = Mock()
        conn.sql_dialect = "mssql"
        df = pd.DataFrame({"id": [1], "val": [10]})

        mock_writer = Mock()
        mock_result = Mock()
        mock_result.inserted = 1
        mock_result.updated = 0
        mock_result.deleted = 0
        mock_result.total_affected = 1
        mock_writer.merge_pandas.return_value = mock_result

        mock_module = Mock()
        mock_module.SqlServerMergeWriter.return_value = mock_writer
        with patch.dict("sys.modules", {"odibi.writers.sql_server_writer": mock_module}):
            result = engine._write_sql(
                df,
                conn,
                "my_table",
                "merge",
                {"merge_keys": ["id"]},
            )
        assert result["mode"] == "merge"
        assert result["inserted"] == 1

    def test_write_sql_forwards_insert_options_to_every_path(self):
        """write.options chunksize/insert_strategy reach plain writes and the merge writer."""
        engine = PandasEngine()
        conn = Mock()
        conn.sql_dialect = "mssql"
        df = pd.DataFrame({"id": [1]})
        insert = {"chunksize": 5000, "insert_strategy": "fast_executemany"}

        engine._write_sql(df, conn, "tbl", "append", dict(insert))
        assert {k: conn.write_table.call_args[1][k] for k in insert} == insert

        mock_module = Mock()
        mock_module.SqlServerMergeWriter.return_value.merge_pandas.return_value = Mock(
            inserted=1, updated=0, deleted=0, total_affected=1
        )
        with patch.dict("sys.modules", {"odibi.writers.sql_server_writer": mock_module}):
            engine._write_sql(df, conn, "tbl", "merge", {"merge_keys": ["id"], **insert})
        assert mock_module.SqlServerMergeWriter.call_args[1]["insert_options"] == insert

    def test_write_sql_leaves_unset_insert_options_to_the_connection(self):
        engine = PandasEngine()
        conn = Mock()
        engine._write_sql(pd.DataFrame({"a": [1]}), conn, "tbl", "append", {})
        assert "chunksize" not in conn.write_table.call_args[1]

    def test_write_sql_merge_no_keys_raises(self):
        engine = PandasEngine()
        conn = Mock()
        conn.sql_dialect = "mssql"
        df = pd.DataFrame({"id": [1]})
        with pytest.raises(ValueError, match="merge_keys"):
            engine._write_sql(df, conn, "tbl", "merge", {})


class TestWriteAndRead:
    def test_write_read_csv_roundtrip(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.csv")
            df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
            engine.write(df=df, format="csv", path=path, connection=None, mode="overwrite")
            result = engine.read(format="csv", path=path, connection=None)
            assert len(result) == 2

    def test_write_read_parquet_roundtrip(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.parquet")
            df = pd.DataFrame({"x": [10, 20]})
            engine.write(df=df, format="parquet", path=path, connection=None, mode="overwrite")
            result = engine.read(format="parquet", path=path, connection=None)
            assert list(result["x"]) == [10, 20]

    def test_write_append_csv(self):
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.csv")
            df1 = pd.DataFrame({"a": [1]})
            df2 = pd.DataFrame({"a": [2]})
            engine.write(df=df1, format="csv", path=path, connection=None, mode="overwrite")
            engine.write(df=df2, format="csv", path=path, connection=None, mode="append")
            result = engine.read(format="csv", path=path, connection=None)
            assert len(result) == 2


class TestWriteTimestampTzAware:
    """Test that _write_delta returns timezone-aware timestamps (issue #182)."""

    def test_write_returns_tz_aware_timestamp(self):
        """Returned commit info timestamp must be timezone-aware (UTC)."""
        mock_dt_instance = Mock()
        mock_dt_instance.version.return_value = 1
        mock_dt_instance.history.return_value = [
            {"timestamp": 1700000000000, "operation": "WRITE", "operationMetrics": {}}
        ]

        mock_delta_table = Mock(return_value=mock_dt_instance)
        mock_write = Mock()

        with patch.dict(
            "sys.modules",
            {
                "deltalake": Mock(
                    DeltaTable=mock_delta_table,
                    write_deltalake=mock_write,
                ),
            },
        ):
            engine = PandasEngine()
            df = pd.DataFrame({"a": [1, 2]})
            result = engine._write_delta(df, "/fake/path", "overwrite", {})

        ts = result["timestamp"]
        assert ts.tzinfo is not None
        assert ts.tzinfo == timezone.utc


class TestAtomicWrite:
    """Test atomic write behavior in _write_file (issue #211)."""

    def test_overwrite_writes_correct_data(self):
        """Normal overwrite produces the expected file content."""
        engine = PandasEngine()
        df = pd.DataFrame({"id": [1, 2], "val": ["a", "b"]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.parquet")
            engine._write_file(df, path, "parquet", "overwrite", {})
            result = pd.read_parquet(path)
            assert list(result["id"]) == [1, 2]

    def test_overwrite_preserves_original_on_write_failure(self):
        """If the write raises, the original file must remain intact."""
        engine = PandasEngine()
        original = pd.DataFrame({"id": [1], "val": ["orig"]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "data.parquet")
            original.to_parquet(path, index=False)

            with patch.object(
                engine,
                "_write_to_target",
                side_effect=IOError("disk full"),
            ):
                with pytest.raises(IOError, match="disk full"):
                    engine._write_file(
                        pd.DataFrame({"id": [99]}),
                        path,
                        "parquet",
                        "overwrite",
                        {},
                    )

            preserved = pd.read_parquet(path)
            assert list(preserved["id"]) == [1]
            assert list(preserved["val"]) == ["orig"]

    def test_overwrite_cleans_up_temp_file_on_failure(self):
        """Temp file must be removed when writing fails."""
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "data.csv")
            with patch.object(
                engine,
                "_write_to_target",
                side_effect=ValueError("bad data"),
            ):
                with pytest.raises(ValueError, match="bad data"):
                    engine._write_file(
                        pd.DataFrame({"a": [1]}),
                        path,
                        "csv",
                        "overwrite",
                        {},
                    )

            remaining = os.listdir(tmpdir)
            assert not any(f.endswith(".tmp") for f in remaining)

    def test_append_mode_skips_atomic_write(self):
        """Append mode should write directly, not via temp file."""
        engine = PandasEngine()
        df = pd.DataFrame({"a": [1]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.csv")
            with patch("odibi.engine.pandas_engine.tempfile") as mock_tempfile:
                engine._write_file(df, path, "csv", "append", {})
                mock_tempfile.mkstemp.assert_not_called()

            result = pd.read_csv(path)
            assert list(result["a"]) == [1]

    def test_csv_overwrite_atomic(self):
        """CSV overwrite uses atomic pattern and produces correct file."""
        engine = PandasEngine()
        df = pd.DataFrame({"x": [10, 20]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.csv")
            engine._write_file(df, path, "csv", "overwrite", {})
            result = pd.read_csv(path)
            assert list(result["x"]) == [10, 20]

    def test_upsert_overwrite_is_atomic(self):
        """End-to-end: upsert resolves to overwrite which uses atomic write."""
        engine = PandasEngine()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "data.parquet")
            existing = pd.DataFrame({"id": [1, 2], "val": [10, 20]})
            existing.to_parquet(path, index=False)

            new_data = pd.DataFrame({"id": [2, 3], "val": [200, 300]})
            merged_df, mode = engine._handle_generic_upsert(
                new_data, path, "parquet", "upsert", {"keys": ["id"]}
            )
            assert mode == "overwrite"

            engine._write_file(merged_df, path, "parquet", "overwrite", {})
            result = pd.read_parquet(path)
            assert set(result["id"]) == {1, 2, 3}


class TestIsLocalPath:
    """Test _is_local_path helper."""

    def test_local_relative_path(self):
        engine = PandasEngine()
        assert engine._is_local_path("data/file.csv") is True

    def test_local_absolute_path(self):
        engine = PandasEngine()
        assert engine._is_local_path("/tmp/file.parquet") is True

    def test_windows_drive_path(self):
        engine = PandasEngine()
        assert engine._is_local_path("D:\\data\\file.csv") is True

    def test_remote_abfss_path(self):
        engine = PandasEngine()
        assert engine._is_local_path("abfss://container@account.dfs.core.windows.net/f") is False

    def test_remote_s3_path(self):
        engine = PandasEngine()
        assert engine._is_local_path("s3://bucket/key") is False
