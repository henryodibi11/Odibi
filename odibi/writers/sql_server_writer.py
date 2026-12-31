"""SQL Server MERGE and overwrite writer for incremental sync operations.

Phase 1: Spark → SQL Server MERGE via staging table.
Phase 2: Enhanced overwrite strategies and validations.
Phase 3: Pandas engine support.
Phase 4: Polars engine support, auto schema/table creation, schema evolution, batch processing.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from odibi.config import (
    SqlServerAuditColsConfig,
    SqlServerMergeOptions,
    SqlServerMergeValidationConfig,
    SqlServerOverwriteOptions,
    SqlServerOverwriteStrategy,
    SqlServerSchemaEvolutionMode,
)
from odibi.utils.logging_context import get_logging_context
from odibi.utils.spark_cache import safe_cache, safe_unpersist
from odibi.writers.sql_server_types import (
    CLUSTERED_KEY_BYTES,
    NONCLUSTERED_KEY_BYTES,
    SqlServerType,
    parse_column_types,
    parse_sql_server_type,
)

# Type mapping for schema inference
POLARS_TO_SQL_TYPE_MAP: Dict[str, str] = {
    "Int8": "TINYINT",
    "Int16": "SMALLINT",
    "Int32": "INT",
    "Int64": "BIGINT",
    "UInt8": "TINYINT",
    "UInt16": "SMALLINT",
    "UInt32": "INT",
    "UInt64": "BIGINT",
    "Float32": "REAL",
    "Float64": "FLOAT",
    "Boolean": "BIT",
    "Utf8": "NVARCHAR(MAX)",
    "String": "NVARCHAR(MAX)",
    "Date": "DATE",
    "Datetime": "DATETIME2",
    "Time": "TIME",
    "Duration": "BIGINT",
    "Binary": "VARBINARY(MAX)",
    "Null": "NVARCHAR(1)",
}

PANDAS_TO_SQL_TYPE_MAP: Dict[str, str] = {
    "int8": "TINYINT",
    "int16": "SMALLINT",
    "int32": "INT",
    "int64": "BIGINT",
    "uint8": "TINYINT",
    "uint16": "SMALLINT",
    "uint32": "INT",
    "uint64": "BIGINT",
    "float16": "REAL",
    "float32": "REAL",
    "float64": "FLOAT",
    "bool": "BIT",
    "boolean": "BIT",
    "object": "NVARCHAR(MAX)",
    "string": "NVARCHAR(MAX)",
    "datetime64[ns]": "DATETIME2",
    "datetime64[us]": "DATETIME2",
    "timedelta64[ns]": "BIGINT",
    "category": "NVARCHAR(MAX)",
}

SPARK_TO_SQL_TYPE_MAP: Dict[str, str] = {
    "ByteType": "TINYINT",
    "ShortType": "SMALLINT",
    "IntegerType": "INT",
    "LongType": "BIGINT",
    "FloatType": "REAL",
    "DoubleType": "FLOAT",
    "DecimalType": "DECIMAL",
    "StringType": "NVARCHAR(MAX)",
    "BinaryType": "VARBINARY(MAX)",
    "BooleanType": "BIT",
    "DateType": "DATE",
    "TimestampType": "DATETIME2",
    "TimestampNTZType": "DATETIME2",
    "ArrayType": "NVARCHAR(MAX)",
    "MapType": "NVARCHAR(MAX)",
    "StructType": "NVARCHAR(MAX)",
    "NullType": "NVARCHAR(1)",
}


@dataclass
class MergeResult:
    """Result of a SQL Server MERGE operation."""

    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def total_affected(self) -> int:
        return self.inserted + self.updated + self.deleted


@dataclass
class OverwriteResult:
    """Result of a SQL Server overwrite operation."""

    rows_written: int = 0
    strategy: str = "truncate_insert"


@dataclass
class ValidationResult:
    """Result of data validation checks."""

    is_valid: bool = True
    null_key_count: int = 0
    duplicate_key_count: int = 0
    errors: List[str] = None

    def __post_init__(self):
        if self.errors is None:
            self.errors = []


class SqlServerMergeWriter:
    """
    Executes SQL Server MERGE and overwrite operations.

    Supports:
    - MERGE via staging table pattern
    - Enhanced overwrite with multiple strategies
    - Data validations (null keys, duplicate keys)
    - Both Spark and Pandas DataFrames
    """

    def __init__(self, connection: Any, insert_options: Optional[Dict[str, Any]] = None):
        """
        Initialize the writer with a SQL Server connection.

        Args:
            connection: Connection object with execute_sql and get_spark_options methods
            insert_options: ``chunksize`` and ``insert_strategy`` from ``write.options``,
                forwarded to every Pandas/Polars ``write_table`` call this writer makes.
        """
        self.connection = connection
        self.insert_options = dict(insert_options or {})
        self.ctx = get_logging_context()

    def _write_frame(
        self,
        df: Any,
        table_name: str,
        schema: str,
        if_exists: str,
        batch_size: Optional[int] = None,
        dtype: Optional[Dict[str, Any]] = None,
        connection: Optional[Any] = None,
    ) -> None:
        """Write a Pandas frame in ``batch_size`` slices with the configured insert options.

        ``batch_size`` bounds the rows handed to one ``write_table`` call; ``chunksize``
        then bounds each INSERT statement or parameter array inside that call. The first
        slice uses ``if_exists`` and later slices append. ``dtype`` types the columns of a
        table this write creates; ``connection`` joins an open transaction.
        """
        extra = dict(self.insert_options)
        if dtype:
            extra["dtype"] = dtype
        if connection is not None:
            extra["connection"] = connection
        if not batch_size or len(df) <= batch_size:
            self.connection.write_table(
                df=df,
                table_name=table_name,
                schema=schema,
                if_exists=if_exists,
                **extra,
            )
            return
        for start in range(0, len(df), batch_size):
            chunk = df.iloc[start : start + batch_size]
            self.connection.write_table(
                df=chunk,
                table_name=table_name,
                schema=schema,
                if_exists=if_exists if start == 0 else "append",
                **extra,
            )
            self.ctx.debug(f"Wrote batch {start // batch_size + 1}", rows=len(chunk))

    @staticmethod
    def _declared_types(options: Any, columns: List[str]) -> Dict[str, SqlServerType]:
        """Parse ``options.column_types`` and require every named column to exist."""
        declared = parse_column_types(getattr(options, "column_types", None))
        unknown = sorted(set(declared) - set(columns))
        if unknown:
            raise ValueError(
                f"column_types names columns that are not in the DataFrame: {', '.join(unknown)}"
            )
        return declared

    @staticmethod
    def _creation_dtype(df: Any, declared: Dict[str, SqlServerType]) -> Dict[str, Any]:
        """SQLAlchemy types for a table that ``to_sql`` creates (staging or replace).

        Declared types win. Text defaults to NVARCHAR(MAX) instead of VARCHAR(MAX), so
        Unicode survives, and naive timestamps to DATETIME2(7) instead of DATETIME, so
        microseconds survive. Other columns keep the Pandas defaults.
        """
        import pandas as pd

        dtype = {}
        for column in df.columns:
            if column in declared:
                dtype[column] = declared[column].sqlalchemy_type()
            elif pd.api.types.is_object_dtype(df[column]) or pd.api.types.is_string_dtype(
                df[column]
            ):
                dtype[column] = parse_sql_server_type("NVARCHAR(MAX)").sqlalchemy_type()
            elif pd.api.types.is_datetime64_dtype(df[column]):
                dtype[column] = parse_sql_server_type("DATETIME2(7)").sqlalchemy_type()
        return dtype

    @staticmethod
    def _observed_lengths(df: Any, columns: List[str]) -> Dict[str, int]:
        """Longest text value per column of a Pandas frame, for sizing key columns."""
        lengths = {}
        for column in columns:
            if column in df.columns and (
                df[column].dtype == object or str(df[column].dtype).startswith("string")
            ):
                values = df[column].dropna().astype(str)
                lengths[column] = int(values.str.len().max()) if len(values) else 0
        return lengths

    def get_staging_table_name(self, target_table: str, staging_schema: str) -> str:
        """
        Generate staging table name from target table.

        Args:
            target_table: Target table name (e.g., 'sales.fact_orders')
            staging_schema: Schema for staging table

        Returns:
            Staging table name (e.g., '[staging].[fact_orders_staging]')
        """
        if "." in target_table:
            _, table_name = target_table.split(".", 1)
        else:
            table_name = target_table

        table_name = table_name.strip("[]")
        return f"[{staging_schema}].[{table_name}_staging]"

    def escape_column(self, col: str) -> str:
        """Escape column name for SQL Server.

        Double any internal ``]`` so a column name containing a bracket can't
        break out of the identifier quoting (T-SQL escapes ``]`` as ``]]``).
        """
        col = col.strip("[]").replace("]", "]]")
        return f"[{col}]"

    def parse_table_name(self, table: str) -> Tuple[str, str]:
        """
        Parse table name into schema and table parts.

        Args:
            table: Table name (e.g., 'sales.fact_orders' or 'fact_orders')

        Returns:
            Tuple of (schema, table_name)
        """
        if "." in table:
            schema, table_name = table.split(".", 1)
        else:
            schema = "dbo"
            table_name = table

        schema = schema.strip("[]")
        table_name = table_name.strip("[]")
        return schema, table_name

    def get_escaped_table_name(self, table: str) -> str:
        """Get fully escaped table name."""
        schema, table_name = self.parse_table_name(table)
        return f"[{schema}].[{table_name}]"

    def check_table_exists(self, table: str) -> bool:
        """
        Check if a table exists in SQL Server.

        Args:
            table: Table name (e.g., 'sales.fact_orders')

        Returns:
            True if table exists
        """
        schema, table_name = self.parse_table_name(table)
        sql = """
        SELECT 1 FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table_name
        """
        result = self.connection.execute_sql(
            sql, params={"schema": schema, "table_name": table_name}
        )
        # Result is now a list of rows (fetchall already called in AzureSQL.execute)
        row = result[0] if result else None
        return row is not None

    def read_target_hashes(
        self,
        target_table: str,
        merge_keys: List[str],
        hash_column: str,
    ) -> List[Dict[str, Any]]:
        """
        Read merge keys and hash column from target table for incremental comparison.

        Args:
            target_table: Target table name
            merge_keys: Key columns
            hash_column: Hash column name

        Returns:
            List of dicts with keys and hash values, or empty list if hash column missing
        """
        escaped_table = self.get_escaped_table_name(target_table)

        # Check if hash column exists in target table before querying
        existing_columns = self.get_table_columns(target_table)
        if existing_columns and hash_column not in existing_columns:
            self.ctx.info(
                "Hash column not found in target table, skipping incremental comparison",
                hash_column=hash_column,
                target_table=target_table,
            )
            return []

        key_cols = ", ".join([self.escape_column(k) for k in merge_keys])
        hash_col = self.escape_column(hash_column)

        sql = f"SELECT {key_cols}, {hash_col} FROM {escaped_table}"
        self.ctx.debug("Reading target hashes for incremental merge", table=target_table)

        result = self.connection.execute_sql(sql)
        if not result:
            return []

        # Convert SQLAlchemy Row objects to dicts for Spark compatibility
        # Row objects have _mapping attribute or can be accessed via _asdict()
        dicts = []
        for row in result:
            if hasattr(row, "_asdict"):
                dicts.append(row._asdict())
            elif hasattr(row, "_mapping"):
                dicts.append(dict(row._mapping))
            else:
                # Fallback: assume row is dict-like or tuple with known columns
                columns = merge_keys + [hash_column]
                dicts.append(dict(zip(columns, row)))
        return dicts

    def get_hash_column_name(
        self,
        df_columns: List[str],
        options_hash_column: Optional[str],
    ) -> Optional[str]:
        """
        Determine which hash column to use for incremental merge.

        Args:
            df_columns: List of DataFrame column names
            options_hash_column: Explicitly configured hash column

        Returns:
            Hash column name or None if not available
        """
        if options_hash_column:
            if options_hash_column in df_columns:
                return options_hash_column
            else:
                self.ctx.warning(
                    f"Configured hash_column '{options_hash_column}' not found in DataFrame"
                )
                return None

        # Auto-detect common hash column names
        for candidate in ["_hash_diff", "_hash", "hash_diff", "row_hash"]:
            if candidate in df_columns:
                self.ctx.debug(f"Auto-detected hash column: {candidate}")
                return candidate

        return None

    def compute_hash_spark(
        self, df: Any, columns: List[str], hash_col_name: str = "_computed_hash"
    ):
        """
        Compute hash column for Spark DataFrame.

        Args:
            df: Spark DataFrame
            columns: Columns to include in hash
            hash_col_name: Name for the computed hash column

        Returns:
            DataFrame with hash column added
        """
        from pyspark.sql import functions as F

        # Concatenate columns and compute MD5 hash
        concat_expr = F.concat_ws(
            "||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in columns]
        )
        return df.withColumn(hash_col_name, F.md5(concat_expr))

    def compute_hash_pandas(
        self, df: Any, columns: List[str], hash_col_name: str = "_computed_hash"
    ):
        """
        Compute hash column for Pandas DataFrame.

        Args:
            df: Pandas DataFrame
            columns: Columns to include in hash
            hash_col_name: Name for the computed hash column

        Returns:
            DataFrame with hash column added
        """
        import hashlib

        def row_hash(row):
            concat = "||".join(str(row[c]) if row[c] is not None else "NULL" for c in columns)
            return hashlib.md5(concat.encode()).hexdigest()

        df = df.copy()
        df[hash_col_name] = df.apply(row_hash, axis=1)
        return df

    def compute_hash_polars(
        self, df: Any, columns: List[str], hash_col_name: str = "_computed_hash"
    ):
        """
        Compute hash column for Polars DataFrame.

        Args:
            df: Polars DataFrame
            columns: Columns to include in hash
            hash_col_name: Name for the computed hash column

        Returns:
            DataFrame with hash column added
        """
        import polars as pl

        # Concatenate columns and compute hash
        concat_expr = pl.concat_str(
            [pl.col(c).cast(pl.Utf8).fill_null("NULL") for c in columns],
            separator="||",
        )
        return df.with_columns(concat_expr.hash().cast(pl.Utf8).alias(hash_col_name))

    def filter_changed_rows_spark(
        self,
        source_df: Any,
        target_hashes: List[Dict[str, Any]],
        merge_keys: List[str],
        hash_column: str,
        jdbc_options: Optional[Dict[str, str]] = None,
        target_table: Optional[str] = None,
    ):
        """
        Filter Spark DataFrame to only rows that are new or changed.

        Args:
            source_df: Source Spark DataFrame
            target_hashes: List of dicts with target keys and hashes (legacy, ignored if jdbc_options provided)
            merge_keys: Key columns
            hash_column: Hash column name
            jdbc_options: JDBC options for direct Spark read (preferred)
            target_table: Target table name for direct JDBC read

        Returns:
            Filtered DataFrame with only new/changed rows
        """
        from pyspark.sql import functions as F

        spark = source_df.sparkSession

        # Prefer direct JDBC read for large tables (avoids driver memory bottleneck)
        if jdbc_options and target_table:
            escaped_table = self.get_escaped_table_name(target_table)
            key_cols = ", ".join([self.escape_column(k) for k in merge_keys])
            hash_col = self.escape_column(hash_column)

            # Check if hash column exists
            existing_columns = self.get_table_columns(target_table)
            if existing_columns and hash_column not in existing_columns:
                self.ctx.info(
                    "Hash column not found in target, all rows treated as new",
                    hash_column=hash_column,
                )
                return source_df

            query = f"(SELECT {key_cols}, {hash_col} FROM {escaped_table}) AS target_hashes"
            target_df = (
                spark.read.format("jdbc").options(**jdbc_options).option("dbtable", query).load()
            )

            # Cache target hashes to avoid multiple JDBC reads during join
            target_df = safe_cache(target_df)

            # Check if target is empty using limit(1) instead of count() - much faster
            if target_df.limit(1).count() == 0:
                safe_unpersist(target_df)
                return source_df

            # Rename hash column in target to avoid collision
            target_hash_col = f"_target_{hash_column}"
            target_df = target_df.withColumnRenamed(hash_column, target_hash_col)

            # Left join source with target on merge keys
            join_condition = [source_df[k] == target_df[k] for k in merge_keys]
            joined = source_df.join(target_df, join_condition, "left")

            # Filter to rows where:
            # 1. No match in target (new rows) - target hash is null
            # 2. Hash differs (changed rows)
            changed = joined.filter(
                F.col(target_hash_col).isNull() | (F.col(hash_column) != F.col(target_hash_col))
            )

            # Drop the target columns
            for k in merge_keys:
                changed = changed.drop(target_df[k])
            changed = changed.drop(target_hash_col)

            # Unpersist target hashes after join is planned
            # Note: actual unpersist happens after the action triggers
            safe_unpersist(target_df)

            return changed

        # Fallback: use pre-fetched target_hashes (legacy path)
        if not target_hashes:
            return source_df

        target_df = spark.createDataFrame(target_hashes)
        target_hash_col = f"_target_{hash_column}"
        target_df = target_df.withColumnRenamed(hash_column, target_hash_col)

        join_condition = [source_df[k] == target_df[k] for k in merge_keys]
        joined = source_df.join(target_df, join_condition, "left")

        changed = joined.filter(
            F.col(target_hash_col).isNull() | (F.col(hash_column) != F.col(target_hash_col))
        )

        for k in merge_keys:
            changed = changed.drop(target_df[k])
        changed = changed.drop(target_hash_col)

        return changed

    def filter_changed_rows_pandas(
        self,
        source_df: Any,
        target_hashes: List[Dict[str, Any]],
        merge_keys: List[str],
        hash_column: str,
    ):
        """
        Filter Pandas DataFrame to only rows that are new or changed.

        Args:
            source_df: Source Pandas DataFrame
            target_hashes: List of dicts with target keys and hashes
            merge_keys: Key columns
            hash_column: Hash column name

        Returns:
            Filtered DataFrame with only new/changed rows
        """
        import pandas as pd

        if not target_hashes:
            return source_df

        target_df = pd.DataFrame(target_hashes)
        target_hash_col = f"_target_{hash_column}"
        target_df = target_df.rename(columns={hash_column: target_hash_col})

        # Merge to find matching rows
        merged = source_df.merge(target_df, on=merge_keys, how="left")

        # Filter to new or changed rows
        is_new = merged[target_hash_col].isna()
        is_changed = merged[hash_column] != merged[target_hash_col]
        changed = merged[is_new | is_changed].copy()

        # Drop the target hash column
        changed = changed.drop(columns=[target_hash_col])

        return changed

    def filter_changed_rows_polars(
        self,
        source_df: Any,
        target_hashes: List[Dict[str, Any]],
        merge_keys: List[str],
        hash_column: str,
    ):
        """
        Filter Polars DataFrame to only rows that are new or changed.

        Args:
            source_df: Source Polars DataFrame
            target_hashes: List of dicts with target keys and hashes
            merge_keys: Key columns
            hash_column: Hash column name

        Returns:
            Filtered DataFrame with only new/changed rows
        """
        import polars as pl

        if not target_hashes:
            return source_df

        target_df = pl.DataFrame(target_hashes)
        target_hash_col = f"_target_{hash_column}"
        target_df = target_df.rename({hash_column: target_hash_col})

        # Join to find matching rows
        joined = source_df.join(target_df, on=merge_keys, how="left")

        # Filter to new or changed rows
        changed = joined.filter(
            pl.col(target_hash_col).is_null() | (pl.col(hash_column) != pl.col(target_hash_col))
        )

        # Drop the target hash column
        changed = changed.drop(target_hash_col)

        return changed

    def validate_keys_spark(
        self,
        df: Any,
        merge_keys: List[str],
        config: Optional[SqlServerMergeValidationConfig] = None,
    ) -> ValidationResult:
        """
        Validate merge keys in a Spark DataFrame.

        Args:
            df: Spark DataFrame
            merge_keys: Key columns to validate
            config: Validation configuration

        Returns:
            ValidationResult with validation status
        """
        config = config or SqlServerMergeValidationConfig()
        result = ValidationResult()

        if config.check_null_keys:
            from pyspark.sql import functions as F

            null_condition = F.lit(False)
            for key in merge_keys:
                null_condition = null_condition | F.col(key).isNull()

            null_count = df.filter(null_condition).count()
            if null_count > 0:
                result.null_key_count = null_count
                result.errors.append(
                    f"Found {null_count} rows with NULL values in merge keys: {merge_keys}"
                )
                result.is_valid = False

        if config.check_duplicate_keys:
            total_count = df.count()
            distinct_count = df.select(*merge_keys).distinct().count()
            duplicate_count = total_count - distinct_count

            if duplicate_count > 0:
                result.duplicate_key_count = duplicate_count
                result.errors.append(
                    f"Found {duplicate_count} duplicate key combinations in merge keys: {merge_keys}"
                )
                result.is_valid = False

        return result

    def validate_keys_pandas(
        self,
        df: Any,
        merge_keys: List[str],
        config: Optional[SqlServerMergeValidationConfig] = None,
    ) -> ValidationResult:
        """
        Validate merge keys in a Pandas DataFrame.

        Args:
            df: Pandas DataFrame
            merge_keys: Key columns to validate
            config: Validation configuration

        Returns:
            ValidationResult with validation status
        """
        config = config or SqlServerMergeValidationConfig()
        result = ValidationResult()

        if config.check_null_keys:
            null_mask = df[merge_keys].isnull().any(axis=1)
            null_count = null_mask.sum()

            if null_count > 0:
                result.null_key_count = int(null_count)
                result.errors.append(
                    f"Found {null_count} rows with NULL values in merge keys: {merge_keys}"
                )
                result.is_valid = False

        if config.check_duplicate_keys:
            duplicates = df.duplicated(subset=merge_keys, keep=False)
            duplicate_count = (
                duplicates.sum() - df.duplicated(subset=merge_keys, keep="first").sum()
            )

            if duplicate_count > 0:
                result.duplicate_key_count = int(duplicate_count)
                result.errors.append(
                    f"Found {duplicate_count} duplicate key combinations in merge keys: {merge_keys}"
                )
                result.is_valid = False

        return result

    def validate_keys_polars(
        self,
        df: Any,
        merge_keys: List[str],
        config: Optional[SqlServerMergeValidationConfig] = None,
    ) -> ValidationResult:
        """
        Validate merge keys in a Polars DataFrame/LazyFrame.

        Args:
            df: Polars DataFrame or LazyFrame
            merge_keys: Key columns to validate
            config: Validation configuration

        Returns:
            ValidationResult with validation status
        """
        try:
            import polars as pl
        except ImportError:
            raise ImportError("Polars not installed. Run 'pip install polars'.")

        config = config or SqlServerMergeValidationConfig()
        result = ValidationResult()

        is_lazy = isinstance(df, pl.LazyFrame)
        if is_lazy:
            df_materialized = df.collect()
        else:
            df_materialized = df

        if config.check_null_keys:
            null_condition = pl.lit(False)
            for key in merge_keys:
                null_condition = null_condition | pl.col(key).is_null()

            null_count = df_materialized.filter(null_condition).height

            if null_count > 0:
                result.null_key_count = null_count
                result.errors.append(
                    f"Found {null_count} rows with NULL values in merge keys: {merge_keys}"
                )
                result.is_valid = False

        if config.check_duplicate_keys:
            total_count = df_materialized.height
            distinct_count = df_materialized.select(merge_keys).unique().height
            duplicate_count = total_count - distinct_count

            if duplicate_count > 0:
                result.duplicate_key_count = duplicate_count
                result.errors.append(
                    f"Found {duplicate_count} duplicate key combinations in merge keys: {merge_keys}"
                )
                result.is_valid = False

        return result

    def check_schema_exists(self, schema: str) -> bool:
        """Check if a schema exists in SQL Server."""
        sql = "SELECT 1 FROM sys.schemas WHERE name = :schema"
        result = self.connection.execute_sql(sql, params={"schema": schema})
        # Result is now a list of rows (fetchall already called in AzureSQL.execute)
        row = result[0] if result else None
        return row is not None

    def create_schema(self, schema: str) -> None:
        """Create a schema if it doesn't exist."""
        if not self.check_schema_exists(schema):
            sql = f"CREATE SCHEMA [{schema}]"
            self.ctx.info("Creating schema", schema=schema)
            self.connection.execute_sql(sql)

    def get_table_columns(self, table: str) -> Dict[str, str]:
        """
        Get column names and full types (with length/precision) for a table.

        Returns:
            Dictionary mapping column names to full SQL types (e.g., 'nvarchar(255)')
        """
        schema, table_name = self.parse_table_name(table)
        # Bind schema/table as parameters (matches check_table_exists/check_schema_exists)
        # instead of string-interpolating them into the SQL literal.
        sql = """
        SELECT
            COLUMN_NAME,
            DATA_TYPE,
            CHARACTER_MAXIMUM_LENGTH,
            NUMERIC_PRECISION,
            NUMERIC_SCALE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table_name
        ORDER BY ORDINAL_POSITION
        """
        result = self.connection.execute_sql(
            sql, params={"schema": schema, "table_name": table_name}
        )
        columns = {}
        for row in result:
            if isinstance(row, dict):
                col_name = row["COLUMN_NAME"]
                data_type = row["DATA_TYPE"]
                char_len = row.get("CHARACTER_MAXIMUM_LENGTH")
                num_prec = row.get("NUMERIC_PRECISION")
                num_scale = row.get("NUMERIC_SCALE")
            else:
                col_name = row[0]
                data_type = row[1]
                char_len = row[2] if len(row) > 2 else None
                num_prec = row[3] if len(row) > 3 else None
                num_scale = row[4] if len(row) > 4 else None

            # Build full type with length/precision
            if data_type.lower() in ("nvarchar", "varchar", "char", "nchar", "binary", "varbinary"):
                if char_len == -1:
                    full_type = f"{data_type}(MAX)"
                elif char_len:
                    full_type = f"{data_type}({char_len})"
                else:
                    full_type = f"{data_type}(MAX)"
            elif data_type.lower() in ("decimal", "numeric"):
                if num_prec and num_scale is not None:
                    full_type = f"{data_type}({num_prec},{num_scale})"
                else:
                    full_type = data_type
            else:
                full_type = data_type

            columns[col_name] = full_type
        return columns

    def infer_sql_type_pandas(self, dtype: Any) -> str:
        """Infer SQL Server type from Pandas dtype."""
        dtype_str = str(dtype).lower()
        for pattern, sql_type in PANDAS_TO_SQL_TYPE_MAP.items():
            if pattern in dtype_str:
                return sql_type
        return "NVARCHAR(MAX)"

    def infer_sql_type_polars(self, dtype: Any) -> str:
        """Infer SQL Server type from Polars dtype."""
        dtype_str = str(dtype)
        for pattern, sql_type in POLARS_TO_SQL_TYPE_MAP.items():
            if pattern in dtype_str:
                return sql_type
        return "NVARCHAR(MAX)"

    def infer_sql_type_spark(self, dtype: Any) -> str:
        """Infer SQL Server type from Spark DataType."""
        dtype_str = type(dtype).__name__
        if dtype_str in SPARK_TO_SQL_TYPE_MAP:
            return SPARK_TO_SQL_TYPE_MAP[dtype_str]
        # Handle DecimalType with precision
        if dtype_str == "DecimalType":
            precision = getattr(dtype, "precision", 18)
            scale = getattr(dtype, "scale", 0)
            return f"DECIMAL({precision},{scale})"
        return "NVARCHAR(MAX)"

    def create_table_from_spark(
        self,
        df: Any,
        table: str,
        audit_cols: Optional[SqlServerAuditColsConfig] = None,
    ) -> None:
        """
        Create a SQL Server table from Spark DataFrame schema.

        Args:
            df: Spark DataFrame
            table: Target table name
            audit_cols: Optional audit column config to add created_ts/updated_ts columns
        """
        schema_name, table_name = self.parse_table_name(table)
        columns = []
        existing_cols = set()
        for field in df.schema.fields:
            sql_type = self.infer_sql_type_spark(field.dataType)
            escaped_col = self.escape_column(field.name)
            columns.append(f"{escaped_col} {sql_type} NULL")
            existing_cols.add(field.name)

        if audit_cols:
            if audit_cols.created_col and audit_cols.created_col not in existing_cols:
                escaped_col = self.escape_column(audit_cols.created_col)
                columns.append(f"{escaped_col} DATETIME2 NULL")
                self.ctx.debug(f"Adding audit column: {audit_cols.created_col}")
            if audit_cols.updated_col and audit_cols.updated_col not in existing_cols:
                escaped_col = self.escape_column(audit_cols.updated_col)
                columns.append(f"{escaped_col} DATETIME2 NULL")
                self.ctx.debug(f"Adding audit column: {audit_cols.updated_col}")

        columns_sql = ",\n    ".join(columns)
        sql = f"CREATE TABLE [{schema_name}].[{table_name}] (\n    {columns_sql}\n)"
        self.ctx.info("Creating table from Spark DataFrame", table=table)
        self.connection.execute_sql(sql)

    def handle_schema_evolution_spark(
        self, df: Any, table: str, evolution_config: Any
    ) -> List[str]:
        """
        Handle schema evolution for Spark DataFrame.

        Returns list of columns to write (may be subset if mode=ignore).
        """
        if evolution_config is None:
            return [f.name for f in df.schema.fields]

        mode = evolution_config.mode
        existing_cols = self.get_table_columns(table)
        df_cols = {f.name for f in df.schema.fields}
        table_cols = set(existing_cols.keys())

        new_cols = df_cols - table_cols

        if mode == SqlServerSchemaEvolutionMode.STRICT:
            if new_cols:
                raise ValueError(
                    f"Schema evolution mode is 'strict' but DataFrame has new columns "
                    f"not in target table: {new_cols}"
                )
            return list(df_cols)

        elif mode == SqlServerSchemaEvolutionMode.EVOLVE:
            if new_cols and evolution_config.add_columns:
                new_cols_with_types = {}
                schema_dict = {f.name: f.dataType for f in df.schema.fields}
                for col in new_cols:
                    new_cols_with_types[col] = self.infer_sql_type_spark(schema_dict[col])
                self.add_columns(table, new_cols_with_types)
            return list(df_cols)

        elif mode == SqlServerSchemaEvolutionMode.IGNORE:
            return [c for c in df_cols if c in table_cols]

        return list(df_cols)

    def create_table_from_pandas(
        self,
        df: Any,
        table: str,
        audit_cols: Optional[SqlServerAuditColsConfig] = None,
        column_types: Optional[Dict[str, SqlServerType]] = None,
    ) -> None:
        """
        Create a SQL Server table from Pandas DataFrame schema.

        Args:
            df: Pandas DataFrame
            table: Target table name
            audit_cols: Optional audit column config to add created_ts/updated_ts columns
        """
        schema, table_name = self.parse_table_name(table)
        columns = []
        existing_cols = set()
        for col_name, dtype in df.dtypes.items():
            declared = (column_types or {}).get(col_name)
            sql_type = declared.ddl if declared else self.infer_sql_type_pandas(dtype)
            escaped_col = self.escape_column(col_name)
            columns.append(f"{escaped_col} {sql_type} NULL")
            existing_cols.add(col_name)

        if audit_cols:
            if audit_cols.created_col and audit_cols.created_col not in existing_cols:
                escaped_col = self.escape_column(audit_cols.created_col)
                columns.append(f"{escaped_col} DATETIME2 NULL")
                self.ctx.debug(f"Adding audit column: {audit_cols.created_col}")
            if audit_cols.updated_col and audit_cols.updated_col not in existing_cols:
                escaped_col = self.escape_column(audit_cols.updated_col)
                columns.append(f"{escaped_col} DATETIME2 NULL")
                self.ctx.debug(f"Adding audit column: {audit_cols.updated_col}")

        columns_sql = ",\n    ".join(columns)
        sql = f"CREATE TABLE [{schema}].[{table_name}] (\n    {columns_sql}\n)"
        self.ctx.info("Creating table from DataFrame", table=table)
        self.connection.execute_sql(sql)

    def create_table_from_polars(
        self,
        df: Any,
        table: str,
        audit_cols: Optional[SqlServerAuditColsConfig] = None,
        column_types: Optional[Dict[str, SqlServerType]] = None,
    ) -> None:
        """
        Create a SQL Server table from Polars DataFrame schema.

        Args:
            df: Polars DataFrame or LazyFrame
            table: Target table name
            audit_cols: Optional audit column config to add created_ts/updated_ts columns
        """
        try:
            import polars as pl
        except ImportError:
            raise ImportError("Polars not installed. Run 'pip install polars'.")

        schema_name, table_name = self.parse_table_name(table)

        if isinstance(df, pl.LazyFrame):
            df_schema = df.collect_schema()
        else:
            df_schema = df.schema

        columns = []
        existing_cols = set()
        for col_name, dtype in df_schema.items():
            declared = (column_types or {}).get(col_name)
            sql_type = declared.ddl if declared else self.infer_sql_type_polars(dtype)
            escaped_col = self.escape_column(col_name)
            columns.append(f"{escaped_col} {sql_type} NULL")
            existing_cols.add(col_name)

        if audit_cols:
            if audit_cols.created_col and audit_cols.created_col not in existing_cols:
                escaped_col = self.escape_column(audit_cols.created_col)
                columns.append(f"{escaped_col} DATETIME2 NULL")
                self.ctx.debug(f"Adding audit column: {audit_cols.created_col}")
            if audit_cols.updated_col and audit_cols.updated_col not in existing_cols:
                escaped_col = self.escape_column(audit_cols.updated_col)
                columns.append(f"{escaped_col} DATETIME2 NULL")
                self.ctx.debug(f"Adding audit column: {audit_cols.updated_col}")

        columns_sql = ",\n    ".join(columns)
        sql = f"CREATE TABLE [{schema_name}].[{table_name}] (\n    {columns_sql}\n)"
        self.ctx.info("Creating table from Polars DataFrame", table=table)
        self.connection.execute_sql(sql)

    def add_columns(self, table: str, new_columns: Dict[str, str]) -> None:
        """Add new columns to an existing table."""
        if not new_columns:
            return

        escaped_table = self.get_escaped_table_name(table)
        for col_name, sql_type in new_columns.items():
            escaped_col = self.escape_column(col_name)
            sql = f"ALTER TABLE {escaped_table} ADD {escaped_col} {sql_type} NULL"
            self.ctx.info("Adding column to table", table=table, column=col_name)
            self.connection.execute_sql(sql)

    def _fix_max_columns_for_indexing(
        self,
        table: str,
        columns: List[str],
        clustered: bool = True,
        observed_lengths: Optional[Dict[str, int]] = None,
    ) -> None:
        """
        Size MAX key columns so the whole key fits SQL Server's index-key limit.

        SQL Server cannot index nvarchar(MAX), varchar(MAX) or varbinary(MAX), and a key
        may use at most 900 bytes (clustered) or 1700 bytes (nonclustered). Fixed-width
        key columns, including declared ``column_types``, use their own width. The bytes
        left are shared equally among the MAX columns, so a two-column text key gets
        NVARCHAR(225) each under a clustered key instead of NVARCHAR(450) each.

        Args:
            table: Table name
            columns: Columns that will be used in index/primary key
            clustered: True for a clustered primary key (900 bytes), False for 1700
            observed_lengths: Longest value per text column. A value longer than its
                share fails here, before the ALTER would truncate or reject it.

        Raises:
            ValueError: If the key cannot fit the limit or the data is longer than the
                size the key allows. Declare narrower ``column_types`` to fix it.
        """
        budget = CLUSTERED_KEY_BYTES if clustered else NONCLUSTERED_KEY_BYTES
        escaped_table = self.get_escaped_table_name(table)
        existing_cols = self.get_table_columns(table)
        # Build case-insensitive lookup
        existing_cols_lower = {k.lower(): v for k, v in existing_cols.items()}

        fixed_bytes, max_columns = 0, []
        for col in columns:
            col_type = existing_cols_lower.get(col.lower(), "")
            try:
                parsed = parse_sql_server_type(col_type)
            except ValueError:
                continue  # Unknown type (e.g. XML): leave it to SQL Server to report
            if parsed.is_max:
                max_columns.append((col, col_type, parsed))
            else:
                fixed_bytes += parsed.key_bytes

        share = (budget - fixed_bytes) // len(max_columns) if max_columns else 0
        if fixed_bytes > budget or (max_columns and share < 2):
            raise ValueError(
                f"Index key on {table} ({', '.join(columns)}) cannot fit SQL Server's {budget}-byte "
                f"limit: fixed-width columns already use {fixed_bytes} bytes. Declare narrower "
                "column_types for the key columns."
            )

        for col, col_type, parsed in max_columns:
            width = share // 2 if parsed.name.startswith("N") else share
            new_type = f"{parsed.name}({width})"
            longest = (observed_lengths or {}).get(col, 0)
            if longest > width:
                raise ValueError(
                    f"Key column '{col}' has values up to {longest} characters, but the "
                    f"{budget}-byte key limit leaves room for {new_type}. Declare column_types "
                    "for the key columns so they fit, or use fewer key columns."
                )
            escaped_col = self.escape_column(col)
            alter_sql = f"ALTER TABLE {escaped_table} ALTER COLUMN {escaped_col} {new_type}"
            self.ctx.info(
                "Converting MAX column to sized type for indexing",
                table=table,
                column=col,
                old_type=col_type,
                new_type=new_type,
            )
            self.connection.execute_sql(alter_sql)

    def create_primary_key(self, table: str, columns: List[str]) -> None:
        """
        Create a clustered primary key on the specified columns.

        First makes columns NOT NULL (required for PK), then adds the constraint.

        Args:
            table: Table name (e.g., 'oee.oee_fact')
            columns: List of column names for the primary key
        """
        escaped_table = self.get_escaped_table_name(table)
        schema, table_name = self.parse_table_name(table)
        pk_name = f"PK_{table_name}"

        # Get column types so we can ALTER to NOT NULL
        existing_cols = self.get_table_columns(table)
        # Build case-insensitive lookup for column types
        existing_cols_lower = {k.lower(): v for k, v in existing_cols.items()}

        # First, make PK columns NOT NULL (required for primary key)
        for col in columns:
            escaped_col = self.escape_column(col)
            col_type = existing_cols_lower.get(col.lower())
            if col_type is None:
                raise ValueError(
                    f"Cannot create primary key: column '{col}' not found in table '{table}'. "
                    f"Available columns: {list(existing_cols.keys())}"
                )
            alter_sql = (
                f"ALTER TABLE {escaped_table} ALTER COLUMN {escaped_col} {col_type} NOT NULL"
            )
            self.ctx.debug(f"Setting column NOT NULL: {col}")
            self.connection.execute_sql(alter_sql)

        # Now create the primary key
        escaped_cols = ", ".join([self.escape_column(c) for c in columns])
        sql = f"""
        ALTER TABLE {escaped_table}
        ADD CONSTRAINT [{pk_name}] PRIMARY KEY CLUSTERED ({escaped_cols})
        """
        self.ctx.info(
            "Creating primary key",
            table=table,
            constraint=pk_name,
            columns=columns,
        )
        self.connection.execute_sql(sql)

    def create_index(self, table: str, columns: List[str], index_name: str = None) -> None:
        """
        Create a nonclustered index on the specified columns.

        Args:
            table: Table name (e.g., 'oee.oee_fact')
            columns: List of column names for the index
            index_name: Optional custom index name (auto-generated if not provided)
        """
        escaped_table = self.get_escaped_table_name(table)
        schema, table_name = self.parse_table_name(table)

        if index_name is None:
            col_suffix = "_".join(columns[:3])  # Use first 3 columns in name
            index_name = f"IX_{table_name}_{col_suffix}"

        escaped_cols = ", ".join([self.escape_column(c) for c in columns])

        sql = f"""
        CREATE NONCLUSTERED INDEX [{index_name}]
        ON {escaped_table} ({escaped_cols})
        """
        self.ctx.info(
            "Creating index",
            table=table,
            index=index_name,
            columns=columns,
        )
        self.connection.execute_sql(sql)

    def handle_schema_evolution_pandas(
        self, df: Any, table: str, evolution_config: Any
    ) -> List[str]:
        """
        Handle schema evolution for Pandas DataFrame.

        Returns list of columns to write (may be subset if mode=ignore).
        """
        if evolution_config is None:
            return list(df.columns)

        mode = evolution_config.mode
        existing_cols = self.get_table_columns(table)
        df_cols = set(df.columns)
        table_cols = set(existing_cols.keys())

        new_cols = df_cols - table_cols

        if mode == SqlServerSchemaEvolutionMode.STRICT:
            if new_cols:
                raise ValueError(
                    f"Schema evolution mode is 'strict' but DataFrame has new columns "
                    f"not in target table: {new_cols}"
                )
            return list(df.columns)

        elif mode == SqlServerSchemaEvolutionMode.EVOLVE:
            if new_cols and evolution_config.add_columns:
                new_cols_with_types = {}
                for col in new_cols:
                    new_cols_with_types[col] = self.infer_sql_type_pandas(df[col].dtype)
                self.add_columns(table, new_cols_with_types)
            return list(df.columns)

        elif mode == SqlServerSchemaEvolutionMode.IGNORE:
            return [c for c in df.columns if c in table_cols]

        return list(df.columns)

    def handle_schema_evolution_polars(
        self, df: Any, table: str, evolution_config: Any
    ) -> List[str]:
        """
        Handle schema evolution for Polars DataFrame.

        Returns list of columns to write (may be subset if mode=ignore).
        """
        try:
            import polars as pl
        except ImportError:
            raise ImportError("Polars not installed. Run 'pip install polars'.")

        if evolution_config is None:
            if isinstance(df, pl.LazyFrame):
                return list(df.collect_schema().names())
            return df.columns

        mode = evolution_config.mode
        existing_cols = self.get_table_columns(table)

        if isinstance(df, pl.LazyFrame):
            df_schema = df.collect_schema()
            df_cols = set(df_schema.names())
        else:
            df_schema = df.schema
            df_cols = set(df.columns)

        table_cols = set(existing_cols.keys())
        new_cols = df_cols - table_cols

        if mode == SqlServerSchemaEvolutionMode.STRICT:
            if new_cols:
                raise ValueError(
                    f"Schema evolution mode is 'strict' but DataFrame has new columns "
                    f"not in target table: {new_cols}"
                )
            return list(df_cols)

        elif mode == SqlServerSchemaEvolutionMode.EVOLVE:
            if new_cols and evolution_config.add_columns:
                new_cols_with_types = {}
                for col in new_cols:
                    new_cols_with_types[col] = self.infer_sql_type_polars(df_schema[col])
                self.add_columns(table, new_cols_with_types)
            return list(df_cols)

        elif mode == SqlServerSchemaEvolutionMode.IGNORE:
            return [c for c in df_cols if c in table_cols]

        return list(df_cols)

    def truncate_staging(self, staging_table: str) -> None:
        """
        Truncate staging table if it exists.

        Args:
            staging_table: Full staging table name (e.g., '[staging].[oee_fact_staging]')
        """
        sql = f"""
        IF OBJECT_ID('{staging_table}', 'U') IS NOT NULL
            TRUNCATE TABLE {staging_table}
        """
        self.ctx.debug("Truncating staging table", staging_table=staging_table)
        self.connection.execute_sql(sql)

    def truncate_table(self, table: str) -> None:
        """Truncate a table."""
        escaped = self.get_escaped_table_name(table)
        sql = f"TRUNCATE TABLE {escaped}"
        self.ctx.debug("Truncating table", table=table)
        self.connection.execute_sql(sql)

    def delete_from_table(self, table: str) -> int:
        """Delete all rows from a table and return count."""
        escaped = self.get_escaped_table_name(table)
        sql = f"SET NOCOUNT ON; DELETE FROM {escaped}; SELECT @@ROWCOUNT AS deleted_count;"
        self.ctx.debug("Deleting from table", table=table)
        result = self.connection.execute_sql(sql)
        # Result is now a list of rows (fetchall already called in AzureSQL.execute)
        row = result[0] if result else None
        if row:
            return row.get("deleted_count", 0) if isinstance(row, dict) else row[0]
        return 0

    def drop_table(self, table: str) -> None:
        """Drop a table if it exists."""
        escaped = self.get_escaped_table_name(table)
        sql = f"DROP TABLE IF EXISTS {escaped}"
        self.ctx.debug("Dropping table", table=table)
        self.connection.execute_sql(sql)

    def build_merge_sql(
        self,
        target_table: str,
        staging_table: str,
        merge_keys: List[str],
        columns: List[str],
        options: Optional[SqlServerMergeOptions] = None,
    ) -> str:
        """
        Build T-SQL MERGE statement.

        Args:
            target_table: Target table name
            staging_table: Staging table name
            merge_keys: Key columns for ON clause
            columns: All columns in the DataFrame
            options: Merge options (conditions, audit cols, etc.)

        Returns:
            T-SQL MERGE statement
        """
        options = options or SqlServerMergeOptions()

        exclude_cols = set(options.exclude_columns)
        audit_created = options.audit_cols.created_col if options.audit_cols else None
        audit_updated = options.audit_cols.updated_col if options.audit_cols else None

        merge_cols = [c for c in columns if c not in exclude_cols]

        update_cols = [c for c in merge_cols if c not in merge_keys and c != audit_created]
        insert_cols = [c for c in merge_cols]

        on_clause = " AND ".join(
            [f"target.{self.escape_column(k)} = source.{self.escape_column(k)}" for k in merge_keys]
        )

        update_set_parts = []
        for col in update_cols:
            if col == audit_updated:
                update_set_parts.append(f"{self.escape_column(col)} = GETUTCDATE()")
            else:
                update_set_parts.append(
                    f"{self.escape_column(col)} = source.{self.escape_column(col)}"
                )
        update_set = ",\n            ".join(update_set_parts)

        insert_col_list = ", ".join([self.escape_column(c) for c in insert_cols])
        insert_value_parts = []
        for col in insert_cols:
            if col == audit_created or col == audit_updated:
                insert_value_parts.append("GETUTCDATE()")
            else:
                insert_value_parts.append(f"source.{self.escape_column(col)}")
        insert_values = ", ".join(insert_value_parts)

        target_escaped = self.get_escaped_table_name(target_table)

        # NOCOUNT stops the MERGE row-count message from arriving as the first result,
        # which pyodbc would return instead of the counts row.
        sql_parts = [
            "SET NOCOUNT ON;",
            "DECLARE @MergeActions TABLE (action NVARCHAR(10));",
            "",
            f"MERGE {target_escaped} AS target",
            f"USING {staging_table} AS source",
            f"ON {on_clause}",
        ]

        if options.update_condition:
            sql_parts.append(f"WHEN MATCHED AND {options.update_condition} THEN")
        else:
            sql_parts.append("WHEN MATCHED THEN")

        sql_parts.append("    UPDATE SET")
        sql_parts.append(f"        {update_set}")

        if options.delete_condition:
            sql_parts.append(f"WHEN MATCHED AND {options.delete_condition} THEN")
            sql_parts.append("    DELETE")

        if options.insert_condition:
            sql_parts.append(f"WHEN NOT MATCHED BY TARGET AND {options.insert_condition} THEN")
        else:
            sql_parts.append("WHEN NOT MATCHED BY TARGET THEN")

        sql_parts.append(f"    INSERT ({insert_col_list})")
        sql_parts.append(f"    VALUES ({insert_values})")

        sql_parts.append("OUTPUT $action INTO @MergeActions;")
        sql_parts.append("")
        sql_parts.append("SELECT")
        sql_parts.append("    SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END) AS inserted,")
        sql_parts.append("    SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END) AS updated,")
        sql_parts.append("    SUM(CASE WHEN action = 'DELETE' THEN 1 ELSE 0 END) AS deleted")
        sql_parts.append("FROM @MergeActions;")

        return "\n".join(sql_parts)

    def execute_merge(
        self,
        target_table: str,
        staging_table: str,
        merge_keys: List[str],
        columns: List[str],
        options: Optional[SqlServerMergeOptions] = None,
    ) -> MergeResult:
        """
        Execute MERGE operation and return counts.

        If target table is empty, uses fast INSERT instead of MERGE for better performance.

        Args:
            target_table: Target table name
            staging_table: Staging table name
            merge_keys: Key columns for ON clause
            columns: All columns in the DataFrame
            options: Merge options

        Returns:
            MergeResult with insert/update/delete counts
        """
        options = options or SqlServerMergeOptions()

        # Check if target table is empty - use fast INSERT instead of MERGE
        count_result = self.connection.execute_sql(
            f"SELECT COUNT(*) FROM [{target_table.replace('.', '].[')}]"
        )
        target_row_count = count_result[0][0] if count_result else 0

        if target_row_count == 0:
            # Target is empty - use INSERT...SELECT which is much faster than MERGE
            return self._execute_insert_from_staging(
                target_table=target_table,
                staging_table=staging_table,
                columns=columns,
                options=options,
            )

        # Target has data - use full MERGE
        sql = self.build_merge_sql(
            target_table=target_table,
            staging_table=staging_table,
            merge_keys=merge_keys,
            columns=columns,
            options=options,
        )

        self.ctx.debug(
            "Executing MERGE",
            target_table=target_table,
            staging_table=staging_table,
            merge_keys=merge_keys,
        )

        try:
            result = self.connection.execute_sql(sql)

            # Result is now a list of rows (fetchall already called in AzureSQL.execute)
            row = result[0] if result else None
            if row:
                if isinstance(row, dict):
                    merge_result = MergeResult(
                        inserted=row.get("inserted", 0) or 0,
                        updated=row.get("updated", 0) or 0,
                        deleted=row.get("deleted", 0) or 0,
                    )
                else:
                    merge_result = MergeResult(
                        inserted=row[0] or 0,
                        updated=row[1] or 0,
                        deleted=row[2] or 0,
                    )
            else:
                merge_result = MergeResult()

            self.ctx.info(
                "MERGE completed",
                target_table=target_table,
                inserted=merge_result.inserted,
                updated=merge_result.updated,
                deleted=merge_result.deleted,
                total_affected=merge_result.total_affected,
            )

            return merge_result

        except Exception as e:
            self.ctx.error(
                "MERGE failed",
                target_table=target_table,
                error_type=type(e).__name__,
                error_message=str(e),
            )
            raise

    def _execute_insert_from_staging(
        self,
        target_table: str,
        staging_table: str,
        columns: List[str],
        options: SqlServerMergeOptions,
    ) -> MergeResult:
        """
        Execute fast INSERT from staging to empty target table.

        Used when target table is empty - much faster than MERGE since no row comparisons.
        Supports audit_cols by adding GETUTCDATE() for created_ts/updated_ts.

        Args:
            target_table: Target table name
            staging_table: Staging table name
            columns: DataFrame columns (without audit columns)
            options: Merge options with audit_cols config

        Returns:
            MergeResult with insert count
        """
        self.ctx.info(
            "Target table is empty - using fast INSERT instead of MERGE",
            target_table=target_table,
            staging_table=staging_table,
        )

        # Exclude audit columns from source columns (they'll be added with GETUTCDATE())
        audit_col_names = set()
        if options.audit_cols:
            if options.audit_cols.created_col:
                audit_col_names.add(options.audit_cols.created_col)
            if options.audit_cols.updated_col:
                audit_col_names.add(options.audit_cols.updated_col)

        # Build column lists, excluding audit columns from source
        filtered_columns = [c for c in columns if c not in audit_col_names]
        source_cols = [f"[{c}]" for c in filtered_columns]
        target_cols = list(source_cols)
        select_cols = [f"source.[{c}]" for c in filtered_columns]

        # Add audit columns with GETUTCDATE() if configured
        if options.audit_cols:
            if options.audit_cols.created_col:
                target_cols.append(f"[{options.audit_cols.created_col}]")
                select_cols.append("GETUTCDATE()")
            if options.audit_cols.updated_col:
                target_cols.append(f"[{options.audit_cols.updated_col}]")
                select_cols.append("GETUTCDATE()")

        schema, table = self.parse_table_name(target_table)
        staging_schema, staging_name = self.parse_table_name(staging_table)

        sql = f"""
        INSERT INTO [{schema}].[{table}] ({", ".join(target_cols)})
        SELECT {", ".join(select_cols)}
        FROM [{staging_schema}].[{staging_name}] AS source
        """

        try:
            self.connection.execute_sql(sql)

            # Get row count from staging table
            count_result = self.connection.execute_sql(
                f"SELECT COUNT(*) FROM [{staging_schema}].[{staging_name}]"
            )
            inserted_count = count_result[0][0] if count_result else 0

            self.ctx.info(
                "Fast INSERT completed (empty target optimization)",
                target_table=target_table,
                inserted=inserted_count,
            )

            return MergeResult(inserted=inserted_count, updated=0, deleted=0)

        except Exception as e:
            self.ctx.error(
                "Fast INSERT failed",
                target_table=target_table,
                error_type=type(e).__name__,
                error_message=str(e),
            )
            raise

    def merge(
        self,
        df: Any,
        spark_engine: Any,
        target_table: str,
        merge_keys: List[str],
        options: Optional[SqlServerMergeOptions] = None,
        jdbc_options: Optional[Dict[str, Any]] = None,
        staging_connection: Optional[Any] = None,
    ) -> MergeResult:
        """
        Execute full merge operation: validation + staging write + MERGE.

        Args:
            df: Spark DataFrame to merge
            spark_engine: SparkEngine instance for writing to staging
            target_table: Target table name (e.g., 'oee.oee_fact')
            merge_keys: Key columns for ON clause
            options: Merge options
            jdbc_options: JDBC connection options
            staging_connection: Optional ADLS/Blob connection for bulk copy staging

        Returns:
            MergeResult with counts
        """
        options = options or SqlServerMergeOptions()
        jdbc_options = jdbc_options or {}

        # Auto-create schema if needed
        if options.auto_create_schema:
            schema, _ = self.parse_table_name(target_table)
            if not self.check_schema_exists(schema):
                self.create_schema(schema)

        # Check if table exists, auto-create if configured
        table_exists = self.check_table_exists(target_table)
        if not table_exists:
            if options.auto_create_table:
                self.ctx.info(
                    "Auto-creating target table from Spark DataFrame",
                    target_table=target_table,
                )

                # Filter out excluded columns before creating table
                df_for_create = df
                if options.exclude_columns:
                    cols_to_keep = [c for c in df.columns if c not in options.exclude_columns]
                    df_for_create = df.select(*cols_to_keep)
                    self.ctx.debug(
                        "Excluded columns from table creation",
                        excluded=options.exclude_columns,
                    )

                # Use bulk_copy for initial load if enabled (much faster for large datasets)
                # Skip first-run optimization if audit_cols is configured - BULK INSERT
                # can't populate audit columns, so we need to use MERGE path instead
                if options.bulk_copy and staging_connection and not options.audit_cols:
                    self.ctx.info(
                        "Using BULK INSERT for initial load (first run optimization)",
                        staging_connection=options.staging_connection,
                    )
                    # Create empty table first, then bulk insert
                    self.create_table_from_spark(df_for_create, target_table)
                    # Create overwrite options from merge options for bulk_copy_spark
                    overwrite_opts = SqlServerOverwriteOptions(
                        auto_setup=options.auto_setup,
                        keep_staging_files=options.keep_staging_files,
                        force_recreate=getattr(options, "force_recreate", False),
                    )
                    result = self.bulk_copy_spark(
                        df=df_for_create,
                        target_table=target_table,
                        staging_connection=staging_connection,
                        external_data_source=options.external_data_source,
                        options=overwrite_opts,
                    )
                    row_count = result.rows_written
                else:
                    # Fallback: JDBC write with overwrite mode (initial load)
                    # useBulkCopyForBatchInsert enables MS JDBC bulk copy protocol (5-10x faster)
                    staging_jdbc_options = {
                        **jdbc_options,
                        "dbtable": target_table,
                        "batchsize": str(options.batch_size or 10000),
                        "useBulkCopyForBatchInsert": "true",
                    }
                    df_for_create.write.format("jdbc").options(**staging_jdbc_options).mode(
                        "overwrite"
                    ).save()
                    row_count = df_for_create.count()

                # Add audit columns if configured (JDBC doesn't create them automatically)
                if options.audit_cols:
                    audit_cols_to_add = {}
                    existing_cols = self.get_table_columns(target_table)
                    if (
                        options.audit_cols.created_col
                        and options.audit_cols.created_col not in existing_cols
                    ):
                        audit_cols_to_add[options.audit_cols.created_col] = "DATETIME2"
                    if (
                        options.audit_cols.updated_col
                        and options.audit_cols.updated_col not in existing_cols
                    ):
                        audit_cols_to_add[options.audit_cols.updated_col] = "DATETIME2"
                    if audit_cols_to_add:
                        self.add_columns(target_table, audit_cols_to_add)

                    # Populate audit columns for all rows on first load
                    escaped_table = self.get_escaped_table_name(target_table)
                    update_parts = []
                    if options.audit_cols.created_col:
                        escaped_col = self.escape_column(options.audit_cols.created_col)
                        update_parts.append(f"{escaped_col} = GETUTCDATE()")
                    if options.audit_cols.updated_col:
                        escaped_col = self.escape_column(options.audit_cols.updated_col)
                        update_parts.append(f"{escaped_col} = GETUTCDATE()")
                    if update_parts:
                        update_sql = f"UPDATE {escaped_table} SET {', '.join(update_parts)}"
                        self.ctx.debug("Populating audit columns on initial load")
                        self.connection.execute_sql(update_sql)

                # Create primary key or index on merge keys if configured
                if options.primary_key_on_merge_keys or options.index_on_merge_keys:
                    # Fix MAX columns in merge keys - SQL Server can't index MAX types
                    self._fix_max_columns_for_indexing(target_table, merge_keys)

                if options.primary_key_on_merge_keys:
                    self.create_primary_key(target_table, merge_keys)
                elif options.index_on_merge_keys:
                    self.create_index(target_table, merge_keys)

                self.ctx.info(
                    "Target table created and initial data loaded",
                    target_table=target_table,
                    rows=row_count,
                )
                # Return as if merge completed (all inserts)
                return MergeResult(inserted=row_count, updated=0, deleted=0)
            else:
                raise ValueError(
                    f"Target table '{target_table}' does not exist. "
                    "SQL Server MERGE mode requires the target table to exist. "
                    "Set auto_create_table=true or use mode='overwrite' for initial load."
                )

        if options.validations:
            validation_result = self.validate_keys_spark(df, merge_keys, options.validations)
            if not validation_result.is_valid:
                error_msg = "; ".join(validation_result.errors)
                if options.validations.fail_on_validation_error:
                    raise ValueError(f"Merge key validation failed: {error_msg}")
                else:
                    self.ctx.warning(f"Merge key validation warnings: {error_msg}")

        staging_table = self.get_staging_table_name(target_table, options.staging_schema)

        # Auto-create staging schema if needed
        if options.auto_create_schema:
            if not self.check_schema_exists(options.staging_schema):
                self.create_schema(options.staging_schema)

        self.ctx.info(
            "Starting SQL Server MERGE",
            target_table=target_table,
            staging_table=staging_table,
            merge_keys=merge_keys,
            incremental=options.incremental,
        )

        self.truncate_staging(staging_table)

        columns = list(df.columns)
        df_to_write = df

        if options.audit_cols:
            if options.audit_cols.created_col and options.audit_cols.created_col not in columns:
                columns.append(options.audit_cols.created_col)
            if options.audit_cols.updated_col and options.audit_cols.updated_col not in columns:
                columns.append(options.audit_cols.updated_col)

        # Incremental merge: filter to only changed rows before writing to staging
        if options.incremental:
            hash_column = self.get_hash_column_name(df.columns, options.hash_column)

            if hash_column is None and options.change_detection_columns:
                # Compute hash from specified columns
                hash_column = "_computed_hash"
                df_to_write = self.compute_hash_spark(
                    df, options.change_detection_columns, hash_column
                )
                columns.append(hash_column)
            elif hash_column is None:
                # Compute hash from all non-key columns
                non_key_cols = [c for c in df.columns if c not in merge_keys]
                if non_key_cols:
                    hash_column = "_computed_hash"
                    df_to_write = self.compute_hash_spark(df, non_key_cols, hash_column)
                    columns.append(hash_column)

            if hash_column:
                # Filter to changed rows using direct JDBC read (avoids driver memory bottleneck)
                original_count = df_to_write.count()
                df_to_write = self.filter_changed_rows_spark(
                    df_to_write,
                    [],  # Legacy param, not used when jdbc_options provided
                    merge_keys,
                    hash_column,
                    jdbc_options=jdbc_options,
                    target_table=target_table,
                )
                filtered_count = df_to_write.count()
                self.ctx.info(
                    "Incremental filter applied",
                    original_rows=original_count,
                    changed_rows=filtered_count,
                    skipped_rows=original_count - filtered_count,
                )

                if filtered_count == 0:
                    self.ctx.info("No changed rows detected, skipping merge")
                    return MergeResult(inserted=0, updated=0, deleted=0)

        # Write to staging table - use bulk_copy if enabled, otherwise JDBC
        if options.bulk_copy and staging_connection:
            # Bulk copy mode: write to ADLS, then BULK INSERT to staging table
            self.ctx.info(
                "Using bulk copy for staging table load",
                staging_connection=options.staging_connection,
            )

            self.bulk_copy_to_staging_spark(
                df=df_to_write,
                staging_table=staging_table,
                staging_connection=staging_connection,
                external_data_source=options.external_data_source,
                options=options,
            )
        else:
            # Standard JDBC write - useBulkCopyForBatchInsert enables MS JDBC bulk copy protocol
            staging_jdbc_options = {
                **jdbc_options,
                "dbtable": staging_table,
                "batchsize": str(options.batch_size or 10000),
                "useBulkCopyForBatchInsert": "true",
            }
            df_to_write.write.format("jdbc").options(**staging_jdbc_options).mode(
                "overwrite"
            ).save()

        self.ctx.debug("Staging write completed", staging_table=staging_table)

        # Handle schema evolution before MERGE - add any new columns to target table
        if options.schema_evolution and options.schema_evolution.add_columns:
            existing_cols = self.get_table_columns(target_table)
            new_cols = [c for c in columns if c not in existing_cols]
            if new_cols:
                new_cols_with_types = {}
                staging_cols = self.get_table_columns(staging_table)
                for col in new_cols:
                    # Use appropriate type for hash columns (SHA256 = 64 chars)
                    if col in ("_computed_hash", "_hash", "_hash_diff"):
                        new_cols_with_types[col] = "NVARCHAR(256)"
                    elif col in staging_cols:
                        new_cols_with_types[col] = staging_cols[col]
                    else:
                        new_cols_with_types[col] = "NVARCHAR(MAX)"
                self.ctx.info(
                    "Adding new columns to target table via schema evolution",
                    target_table=target_table,
                    new_columns=list(new_cols_with_types.keys()),
                )
                self.add_columns(target_table, new_cols_with_types)

        try:
            result = self.execute_merge(
                target_table=target_table,
                staging_table=staging_table,
                merge_keys=merge_keys,
                columns=columns,
                options=options,
            )
        except Exception:
            try:
                self.truncate_staging(staging_table)
                self.ctx.debug("Cleaned up staging table after merge failure")
            except Exception as cleanup_err:
                self.ctx.warning(f"Failed to clean up staging table: {cleanup_err}")
            raise

        return result

    def merge_pandas(
        self,
        df: Any,
        target_table: str,
        merge_keys: List[str],
        options: Optional[SqlServerMergeOptions] = None,
    ) -> MergeResult:
        """
        Execute full merge operation for Pandas DataFrame.

        Args:
            df: Pandas DataFrame to merge
            target_table: Target table name (e.g., 'oee.oee_fact')
            merge_keys: Key columns for ON clause
            options: Merge options

        Returns:
            MergeResult with counts
        """
        options = options or SqlServerMergeOptions()
        declared = self._declared_types(options, list(df.columns))

        schema, _ = self.parse_table_name(target_table)
        if options.auto_create_schema:
            self.create_schema(schema)

        table_exists = self.check_table_exists(target_table)
        if not table_exists:
            if options.auto_create_table:
                self.ctx.info(
                    "Auto-creating target table and loading initial data (Pandas)",
                    target_table=target_table,
                )
                self.create_table_from_pandas(
                    df, target_table, audit_cols=options.audit_cols, column_types=declared
                )
                if options.primary_key_on_merge_keys or options.index_on_merge_keys:
                    # Fix MAX columns in merge keys - SQL Server can't index MAX types
                    self._fix_max_columns_for_indexing(
                        target_table,
                        merge_keys,
                        clustered=options.primary_key_on_merge_keys,
                        observed_lengths=self._observed_lengths(df, merge_keys),
                    )
                if options.primary_key_on_merge_keys:
                    self.create_primary_key(target_table, merge_keys)
                elif options.index_on_merge_keys:
                    self.create_index(target_table, merge_keys)

                # First run optimization: direct INSERT instead of staging + MERGE
                schema, table_name = self.parse_table_name(target_table)
                row_count = len(df)
                self._write_frame(df, table_name, schema, "append", options.batch_size)
                self.ctx.info(
                    "Initial data loaded directly (skipped MERGE)",
                    target_table=target_table,
                    rows=row_count,
                )
                return MergeResult(inserted=row_count, updated=0, deleted=0)
            else:
                raise ValueError(
                    f"Target table '{target_table}' does not exist. "
                    "SQL Server MERGE mode requires the target table to exist. "
                    "Set auto_create_table=true or use mode='overwrite' for initial load."
                )

        if options.validations:
            validation_result = self.validate_keys_pandas(df, merge_keys, options.validations)
            if not validation_result.is_valid:
                error_msg = "; ".join(validation_result.errors)
                if options.validations.fail_on_validation_error:
                    raise ValueError(f"Merge key validation failed: {error_msg}")
                else:
                    self.ctx.warning(f"Merge key validation warnings: {error_msg}")

        staging_table = self.get_staging_table_name(target_table, options.staging_schema)

        self.ctx.info(
            "Starting SQL Server MERGE (Pandas)",
            target_table=target_table,
            staging_table=staging_table,
            merge_keys=merge_keys,
            incremental=options.incremental,
        )

        columns = list(df.columns)
        df_to_write = df

        if options.audit_cols:
            if options.audit_cols.created_col and options.audit_cols.created_col not in columns:
                columns.append(options.audit_cols.created_col)
            if options.audit_cols.updated_col and options.audit_cols.updated_col not in columns:
                columns.append(options.audit_cols.updated_col)

        # Incremental merge: filter to only changed rows before writing to staging
        if options.incremental and table_exists:
            hash_column = self.get_hash_column_name(list(df.columns), options.hash_column)

            if hash_column is None and options.change_detection_columns:
                hash_column = "_computed_hash"
                df_to_write = self.compute_hash_pandas(
                    df, options.change_detection_columns, hash_column
                )
                columns.append(hash_column)
            elif hash_column is None:
                non_key_cols = [c for c in df.columns if c not in merge_keys]
                if non_key_cols:
                    hash_column = "_computed_hash"
                    df_to_write = self.compute_hash_pandas(df, list(non_key_cols), hash_column)
                    columns.append(hash_column)

            if hash_column:
                target_hashes = self.read_target_hashes(target_table, merge_keys, hash_column)
                original_count = len(df_to_write)
                df_to_write = self.filter_changed_rows_pandas(
                    df_to_write, target_hashes, merge_keys, hash_column
                )
                filtered_count = len(df_to_write)
                self.ctx.info(
                    "Incremental filter applied (Pandas)",
                    original_rows=original_count,
                    changed_rows=filtered_count,
                    skipped_rows=original_count - filtered_count,
                )

                if filtered_count == 0:
                    self.ctx.info("No changed rows detected, skipping merge")
                    return MergeResult(inserted=0, updated=0, deleted=0)

        schema, table_name = staging_table.strip("[]").split("].[")
        schema = schema.strip("[")
        table_name = table_name.strip("]")

        self._write_frame(
            df_to_write,
            table_name,
            schema,
            "replace",
            options.batch_size,
            dtype=self._creation_dtype(df_to_write, declared),
        )

        self.ctx.debug("Staging write completed (Pandas)", staging_table=staging_table)

        # Handle schema evolution before MERGE - add any new columns to target table
        if options.schema_evolution and options.schema_evolution.add_columns:
            existing_cols = self.get_table_columns(target_table)
            new_cols = [c for c in columns if c not in existing_cols]
            if new_cols:
                new_cols_with_types = {}
                staging_cols = self.get_table_columns(staging_table)
                for col in new_cols:
                    # Use appropriate type for hash columns (SHA256 = 64 chars)
                    if col in ("_computed_hash", "_hash", "_hash_diff"):
                        new_cols_with_types[col] = "NVARCHAR(256)"
                    elif col in staging_cols:
                        new_cols_with_types[col] = staging_cols[col]
                    else:
                        new_cols_with_types[col] = "NVARCHAR(MAX)"
                self.ctx.info(
                    "Adding new columns to target table via schema evolution",
                    target_table=target_table,
                    new_columns=list(new_cols_with_types.keys()),
                )
                self.add_columns(target_table, new_cols_with_types)

        try:
            result = self.execute_merge(
                target_table=target_table,
                staging_table=staging_table,
                merge_keys=merge_keys,
                columns=columns,
                options=options,
            )
        except Exception:
            try:
                self.truncate_staging(staging_table)
                self.ctx.debug("Cleaned up staging table after merge failure")
            except Exception as cleanup_err:
                self.ctx.warning(f"Failed to clean up staging table: {cleanup_err}")
            raise

        return result

    def overwrite_spark(
        self,
        df: Any,
        target_table: str,
        options: Optional[SqlServerOverwriteOptions] = None,
        jdbc_options: Optional[Dict[str, Any]] = None,
    ) -> OverwriteResult:
        """
        Execute enhanced overwrite operation for Spark DataFrame.

        Args:
            df: Spark DataFrame to write
            target_table: Target table name
            options: Overwrite options
            jdbc_options: JDBC connection options

        Returns:
            OverwriteResult with row count
        """
        options = options or SqlServerOverwriteOptions()
        jdbc_options = jdbc_options or {}
        strategy = options.strategy

        # Auto-create schema if needed
        if options.auto_create_schema:
            schema, _ = self.parse_table_name(target_table)
            if not self.check_schema_exists(schema):
                self.create_schema(schema)

        self.ctx.info(
            "Starting SQL Server overwrite (Spark)",
            target_table=target_table,
            strategy=strategy.value,
        )

        table_exists = self.check_table_exists(target_table)

        # Auto-create table if needed
        if options.auto_create_table and not table_exists:
            self.create_table_from_spark(df, target_table, options.audit_cols)
            table_exists = True

        # Handle schema evolution
        df_to_write = df
        if options.schema_evolution and table_exists:
            columns_to_write = self.handle_schema_evolution_spark(
                df, target_table, options.schema_evolution
            )
            df_to_write = df.select(*columns_to_write)

        # Reorder DataFrame columns to match target table order
        # Required for useBulkCopyForBatchInsert which is strict about column alignment
        if table_exists:
            target_cols = list(self.get_table_columns(target_table).keys())
            df_cols = df_to_write.columns
            # Only include columns that exist in both DataFrame and target table
            ordered_cols = [c for c in target_cols if c in df_cols]
            # Add any new columns from DataFrame not in target (for schema evolution)
            new_cols = [c for c in df_cols if c not in target_cols]
            df_to_write = df_to_write.select(ordered_cols + new_cols)

        # Build JDBC options with batch size
        # useBulkCopyForBatchInsert enables MS JDBC bulk copy protocol (5-10x faster)
        batch_size = options.batch_size or 10000
        base_jdbc_options = {
            **jdbc_options,
            "dbtable": target_table,
            "batchsize": str(batch_size),
            "useBulkCopyForBatchInsert": "true",
        }

        # Cache row count before write (Spark lazy evaluation)
        row_count = df_to_write.count()

        if strategy == SqlServerOverwriteStrategy.DROP_CREATE:
            if table_exists:
                self.drop_table(target_table)
            df_to_write.write.format("jdbc").options(**base_jdbc_options).mode("overwrite").save()

        elif strategy == SqlServerOverwriteStrategy.TRUNCATE_INSERT:
            if table_exists:
                self.truncate_table(target_table)
                df_to_write.write.format("jdbc").options(**base_jdbc_options).mode("append").save()
            else:
                df_to_write.write.format("jdbc").options(**base_jdbc_options).mode(
                    "overwrite"
                ).save()

        elif strategy == SqlServerOverwriteStrategy.DELETE_INSERT:
            if table_exists:
                self.delete_from_table(target_table)
                df_to_write.write.format("jdbc").options(**base_jdbc_options).mode("append").save()
            else:
                df_to_write.write.format("jdbc").options(**base_jdbc_options).mode(
                    "overwrite"
                ).save()

        self.ctx.info(
            "Overwrite completed (Spark)",
            target_table=target_table,
            strategy=strategy.value,
            rows_written=row_count,
        )

        return OverwriteResult(rows_written=row_count, strategy=strategy.value)

    def _replace_contents(
        self,
        df: Any,
        target_table: str,
        table_exists: bool,
        options: SqlServerOverwriteOptions,
        declared: Dict[str, SqlServerType],
    ) -> None:
        """Replace a table's rows with a Pandas frame according to the overwrite strategy.

        truncate_insert and delete_insert on an existing table run the clear and every
        insert on one connection in one transaction when ``options.transactional`` is set,
        so a failed load rolls back to the previous rows with the table definition,
        indexes and constraints intact. drop_create and the first creation of a missing
        table are not atomic: SQL Server cannot keep the old table while ``to_sql``
        recreates it.
        """
        schema, table_name = self.parse_table_name(target_table)
        strategy = options.strategy
        if strategy == SqlServerOverwriteStrategy.DROP_CREATE or not table_exists:
            if table_exists:
                self.drop_table(target_table)
            self._write_frame(
                df,
                table_name,
                schema,
                "replace",
                options.batch_size,
                dtype=self._creation_dtype(df, declared),
            )
            return
        truncate = strategy == SqlServerOverwriteStrategy.TRUNCATE_INSERT
        if not options.transactional:
            if truncate:
                self.truncate_table(target_table)
            else:
                self.delete_from_table(target_table)
            self._write_frame(df, table_name, schema, "append", options.batch_size)
            return
        escaped = self.get_escaped_table_name(target_table)
        insert_strategy = self.insert_options.get("insert_strategy", "multi_values")
        with self.connection.transaction(insert_strategy) as connection:
            connection.exec_driver_sql(
                f"TRUNCATE TABLE {escaped}" if truncate else f"DELETE FROM {escaped}"
            )
            self._write_frame(
                df, table_name, schema, "append", options.batch_size, connection=connection
            )
        self.ctx.debug("Replaced table contents in one transaction", table=target_table)

    def overwrite_pandas(
        self,
        df: Any,
        target_table: str,
        options: Optional[SqlServerOverwriteOptions] = None,
    ) -> OverwriteResult:
        """
        Execute enhanced overwrite operation for Pandas DataFrame.

        Args:
            df: Pandas DataFrame to write
            target_table: Target table name
            options: Overwrite options

        Returns:
            OverwriteResult with row count
        """
        options = options or SqlServerOverwriteOptions()
        strategy = options.strategy
        schema, table_name = self.parse_table_name(target_table)

        # Auto-create schema if needed
        if options.auto_create_schema:
            if not self.check_schema_exists(schema):
                self.create_schema(schema)

        self.ctx.info(
            "Starting SQL Server overwrite (Pandas)",
            target_table=target_table,
            strategy=strategy.value,
        )

        table_exists = self.check_table_exists(target_table)
        declared = self._declared_types(options, list(df.columns))
        self._replace_contents(df, target_table, table_exists, options, declared)

        row_count = len(df)

        self.ctx.info(
            "Overwrite completed (Pandas)",
            target_table=target_table,
            strategy=strategy.value,
            rows_written=row_count,
        )

        return OverwriteResult(rows_written=row_count, strategy=strategy.value)

    def merge_polars(
        self,
        df: Any,
        target_table: str,
        merge_keys: List[str],
        options: Optional[SqlServerMergeOptions] = None,
    ) -> MergeResult:
        """
        Execute full merge operation for Polars DataFrame (Phase 4).

        Args:
            df: Polars DataFrame or LazyFrame to merge
            target_table: Target table name (e.g., 'oee.oee_fact')
            merge_keys: Key columns for ON clause
            options: Merge options

        Returns:
            MergeResult with counts
        """
        try:
            import polars as pl
        except ImportError:
            raise ImportError("Polars not installed. Run 'pip install polars'.")

        options = options or SqlServerMergeOptions()

        if isinstance(df, pl.LazyFrame):
            df = df.collect()
        declared = self._declared_types(options, list(df.columns))

        schema, _ = self.parse_table_name(target_table)
        if options.auto_create_schema:
            self.create_schema(schema)

        table_exists = self.check_table_exists(target_table)
        if not table_exists:
            if options.auto_create_table:
                self.create_table_from_polars(
                    df, target_table, audit_cols=options.audit_cols, column_types=declared
                )
                if options.primary_key_on_merge_keys or options.index_on_merge_keys:
                    # Fix MAX columns in merge keys - SQL Server can't index MAX types
                    self._fix_max_columns_for_indexing(
                        target_table,
                        merge_keys,
                        clustered=options.primary_key_on_merge_keys,
                        observed_lengths=self._observed_lengths(
                            df.select(merge_keys).to_pandas(), merge_keys
                        ),
                    )
                if options.primary_key_on_merge_keys:
                    self.create_primary_key(target_table, merge_keys)
                elif options.index_on_merge_keys:
                    self.create_index(target_table, merge_keys)
            else:
                raise ValueError(
                    f"Target table '{target_table}' does not exist. "
                    "SQL Server MERGE mode requires the target table to exist. "
                    "Set auto_create_table=true or use mode='overwrite' for initial load."
                )

        if options.schema_evolution and table_exists:
            columns = self.handle_schema_evolution_polars(
                df, target_table, options.schema_evolution
            )
        else:
            columns = list(df.columns)

        if options.audit_cols:
            if options.audit_cols.created_col and options.audit_cols.created_col not in columns:
                columns.append(options.audit_cols.created_col)
            if options.audit_cols.updated_col and options.audit_cols.updated_col not in columns:
                columns.append(options.audit_cols.updated_col)

        if options.validations:
            validation_result = self.validate_keys_polars(df, merge_keys, options.validations)
            if not validation_result.is_valid:
                error_msg = "; ".join(validation_result.errors)
                if options.validations.fail_on_validation_error:
                    raise ValueError(f"Merge key validation failed: {error_msg}")
                else:
                    self.ctx.warning(f"Merge key validation warnings: {error_msg}")

        staging_table = self.get_staging_table_name(target_table, options.staging_schema)
        staging_schema, staging_table_name = staging_table.strip("[]").split("].[")
        staging_schema = staging_schema.strip("[")
        staging_table_name = staging_table_name.strip("]")

        if options.auto_create_schema:
            self.create_schema(staging_schema)

        self.ctx.info(
            "Starting SQL Server MERGE (Polars)",
            target_table=target_table,
            staging_table=staging_table,
            merge_keys=merge_keys,
            incremental=options.incremental,
        )

        df_to_write = df

        # Incremental merge: filter to only changed rows before writing to staging
        if options.incremental and table_exists:
            hash_column = self.get_hash_column_name(df.columns, options.hash_column)

            if hash_column is None and options.change_detection_columns:
                hash_column = "_computed_hash"
                df_to_write = self.compute_hash_polars(
                    df, options.change_detection_columns, hash_column
                )
                columns.append(hash_column)
            elif hash_column is None:
                non_key_cols = [c for c in df.columns if c not in merge_keys]
                if non_key_cols:
                    hash_column = "_computed_hash"
                    df_to_write = self.compute_hash_polars(df, non_key_cols, hash_column)
                    columns.append(hash_column)

            if hash_column:
                target_hashes = self.read_target_hashes(target_table, merge_keys, hash_column)
                original_count = len(df_to_write)
                df_to_write = self.filter_changed_rows_polars(
                    df_to_write, target_hashes, merge_keys, hash_column
                )
                filtered_count = len(df_to_write)
                self.ctx.info(
                    "Incremental filter applied (Polars)",
                    original_rows=original_count,
                    changed_rows=filtered_count,
                    skipped_rows=original_count - filtered_count,
                )

                if filtered_count == 0:
                    self.ctx.info("No changed rows detected, skipping merge")
                    return MergeResult(inserted=0, updated=0, deleted=0)

        df_pandas = df_to_write.to_pandas()
        self._write_frame(
            df_pandas,
            staging_table_name,
            staging_schema,
            "replace",
            options.batch_size,
            dtype=self._creation_dtype(df_pandas, declared),
        )

        self.ctx.debug("Staging write completed (Polars)", staging_table=staging_table)

        # Handle schema evolution before MERGE - add any new columns to target table
        if options.schema_evolution and options.schema_evolution.add_columns:
            existing_cols = self.get_table_columns(target_table)
            new_cols = [c for c in columns if c not in existing_cols]
            if new_cols:
                new_cols_with_types = {}
                staging_cols = self.get_table_columns(staging_table)
                for col in new_cols:
                    # Use appropriate type for hash columns (SHA256 = 64 chars)
                    if col in ("_computed_hash", "_hash", "_hash_diff"):
                        new_cols_with_types[col] = "NVARCHAR(256)"
                    elif col in staging_cols:
                        new_cols_with_types[col] = staging_cols[col]
                    else:
                        new_cols_with_types[col] = "NVARCHAR(MAX)"
                self.ctx.info(
                    "Adding new columns to target table via schema evolution",
                    target_table=target_table,
                    new_columns=list(new_cols_with_types.keys()),
                )
                self.add_columns(target_table, new_cols_with_types)

        result = self.execute_merge(
            target_table=target_table,
            staging_table=staging_table,
            merge_keys=merge_keys,
            columns=columns,
            options=options,
        )

        return result

    def overwrite_polars(
        self,
        df: Any,
        target_table: str,
        options: Optional[SqlServerOverwriteOptions] = None,
    ) -> OverwriteResult:
        """
        Execute enhanced overwrite operation for Polars DataFrame (Phase 4).

        Args:
            df: Polars DataFrame or LazyFrame to write
            target_table: Target table name
            options: Overwrite options

        Returns:
            OverwriteResult with row count
        """
        try:
            import polars as pl
        except ImportError:
            raise ImportError("Polars not installed. Run 'pip install polars'.")

        options = options or SqlServerOverwriteOptions()
        strategy = options.strategy

        if isinstance(df, pl.LazyFrame):
            df = df.collect()

        schema, table_name = self.parse_table_name(target_table)

        # Auto-create schema if needed
        if options.auto_create_schema:
            if not self.check_schema_exists(schema):
                self.create_schema(schema)

        self.ctx.info(
            "Starting SQL Server overwrite (Polars)",
            target_table=target_table,
            strategy=strategy.value,
        )

        table_exists = self.check_table_exists(target_table)
        declared = self._declared_types(options, list(df.columns))

        if options.auto_create_table and not table_exists:
            self.create_table_from_polars(df, target_table, column_types=declared)
            table_exists = True

        if options.schema_evolution and table_exists:
            columns_to_write = self.handle_schema_evolution_polars(
                df, target_table, options.schema_evolution
            )
            df_to_write = df.select(columns_to_write)
        else:
            df_to_write = df

        df_pandas = df_to_write.to_pandas()
        self._replace_contents(df_pandas, target_table, table_exists, options, declared)

        row_count = len(df)

        self.ctx.info(
            "Overwrite completed (Polars)",
            target_table=target_table,
            strategy=strategy.value,
            rows_written=row_count,
        )

        return OverwriteResult(rows_written=row_count, strategy=strategy.value)

    # =========================================================================
    # Bulk Copy Methods (High-Performance BULK INSERT via staging files)
    # =========================================================================

    def bulk_copy_spark(
        self,
        df: Any,
        target_table: str,
        staging_connection: Any,
        external_data_source: Optional[str] = None,
        options: Optional[SqlServerOverwriteOptions] = None,
        bulk_copy_context: Optional[Dict[str, str]] = None,
    ) -> OverwriteResult:
        """
        Execute high-performance bulk copy operation for Spark DataFrame.

        Writes DataFrame to staging storage (ADLS/Blob), then uses SQL Server
        BULK INSERT for 10-50x faster loads compared to JDBC.

        Args:
            df: Spark DataFrame to write
            target_table: Target table name
            staging_connection: Connection to staging storage (ADLS/Blob)
            external_data_source: SQL Server external data source name (auto-generated if auto_setup=True)
            options: Overwrite options
            bulk_copy_context: Dict with project/pipeline/node for staging path organization

        Returns:
            OverwriteResult with row count
        """
        import uuid

        options = options or SqlServerOverwriteOptions()
        keep_files = options.keep_staging_files

        # Warn if audit_cols is configured - BULK INSERT can't populate them
        if options.audit_cols:
            self.ctx.warning(
                "audit_cols configured with bulk_copy overwrite - audit columns will be NULL. "
                "BULK INSERT cannot call GETUTCDATE(). Consider using MERGE mode for audit columns.",
                audit_cols=str(options.audit_cols),
            )

        # Determine external data source name
        if not external_data_source:
            if options.auto_setup:
                # Auto-generate name from staging connection
                conn_name = getattr(staging_connection, "name", "staging")
                external_data_source = f"odibi_{conn_name}"
            else:
                raise ValueError(
                    "external_data_source is required when bulk_copy=True. "
                    "Either provide external_data_source or set auto_setup=True."
                )

        # Auto-setup external data source if needed
        self.ctx.info(
            "Bulk copy overwrite setup check",
            auto_setup=options.auto_setup,
            external_data_source=external_data_source,
            staging_connection_type=type(staging_connection).__name__,
        )
        if options.auto_setup:
            try:
                self.setup_bulk_copy_external_source(
                    staging_connection,
                    external_data_source,
                    force_recreate=getattr(options, "force_recreate", False),
                )
            except Exception as setup_error:
                self.ctx.error(
                    "Failed to setup bulk copy external data source (overwrite)",
                    error=str(setup_error),
                    external_data_source=external_data_source,
                )
                raise

        # Build staging path with context for organization and debugging
        staging_path_prefix = options.staging_path or "odibi_staging/bulk"
        if bulk_copy_context:
            project = bulk_copy_context.get("project", "unknown")
            pipeline = bulk_copy_context.get("pipeline", "unknown")
            node = bulk_copy_context.get("node", "unknown")
            staging_file = (
                f"{staging_path_prefix}/{project}/{pipeline}/{node}/{uuid.uuid4()}.parquet"
            )
        else:
            staging_file = f"{staging_path_prefix}/{uuid.uuid4()}.parquet"

        # Auto-create schema if needed
        if options.auto_create_schema:
            schema, _ = self.parse_table_name(target_table)
            if not self.check_schema_exists(schema):
                self.create_schema(schema)

        self.ctx.info(
            "Starting bulk copy operation (Spark)",
            target_table=target_table,
            staging_file=staging_file,
            external_data_source=external_data_source,
        )

        # Configure Spark with staging connection credentials (SAS token, etc.)
        # This must be done before any ADLS operations to override cluster defaults
        if hasattr(staging_connection, "configure_spark"):
            spark = df.sparkSession
            staging_connection.configure_spark(spark)
            self.ctx.debug(
                "Configured Spark with staging connection credentials",
                auth_mode=getattr(staging_connection, "auth_mode", "unknown"),
            )

        table_exists = self.check_table_exists(target_table)

        # Auto-create table if needed
        if options.auto_create_table and not table_exists:
            self.create_table_from_spark(df, target_table, options.audit_cols)
            table_exists = True

        # Cache row count before write
        row_count = df.count()

        # Check if this is Azure SQL Database (not Synapse)
        # Azure SQL Database doesn't support PARQUET with OPENROWSET, so use CSV
        is_azure_sql_db = self._is_azure_sql_database()

        staging_full_path = None
        try:
            if is_azure_sql_db:
                # Azure SQL Database: Use CSV format with single file
                staging_file = staging_file.replace(".parquet", ".csv")
                staging_full_path = staging_connection.get_path(staging_file)
                self.ctx.debug(
                    "Writing staging file (CSV for Azure SQL DB)",
                    path=staging_full_path,
                )
                # Use robust CSV options to handle special characters
                csv_opts = getattr(options, "csv_options", None)
                self._write_csv_for_bulk_insert(df, staging_full_path, csv_opts)

                # Find the actual CSV file (Spark creates a directory with part files)
                actual_csv_file = self._find_single_csv_file(staging_connection, staging_full_path)
                if actual_csv_file:
                    staging_file = self._extract_relative_path_from_fsspec(
                        actual_csv_file, staging_connection
                    )
                # staging_file is already relative to container (no prefix needed)

                if table_exists:
                    # Validate schema match before BULK INSERT
                    self._validate_bulk_insert_schema(df, target_table)
                    self.truncate_table(target_table)

                try:
                    self._execute_bulk_insert(
                        target_table=target_table,
                        external_data_source=external_data_source,
                        staging_file=staging_file,
                        file_format="CSV",
                    )
                except Exception as bulk_error:
                    self.ctx.warning(
                        "BULK INSERT failed, this may be due to CSV parsing issues",
                        error=str(bulk_error)[:200],
                        suggestion="Check for special characters in data",
                    )
                    raise
            else:
                # Azure Synapse or SQL Server 2022+: use PARQUET with OPENROWSET
                staging_full_path = staging_connection.get_path(staging_file)
                self.ctx.debug("Writing staging file (Parquet)", path=staging_full_path)
                df.write.mode("overwrite").parquet(staging_full_path)

                if table_exists:
                    # Validate schema match before BULK INSERT
                    self._validate_bulk_insert_schema(df, target_table)
                    self.truncate_table(target_table)

                self._execute_bulk_insert(
                    target_table=target_table,
                    external_data_source=external_data_source,
                    staging_file=staging_file,
                    file_format="PARQUET",
                )

            self.ctx.info(
                "Bulk copy completed (Spark)",
                target_table=target_table,
                rows_written=row_count,
            )

        finally:
            if not keep_files and staging_full_path:
                self._cleanup_staging_files(staging_connection, staging_file, staging_full_path)

        return OverwriteResult(rows_written=row_count, strategy="bulk_copy")

    def bulk_copy_to_staging_spark(
        self,
        df: Any,
        staging_table: str,
        staging_connection: Any,
        external_data_source: Optional[str] = None,
        options: Optional[SqlServerMergeOptions] = None,
        bulk_copy_context: Optional[Dict[str, str]] = None,
    ) -> int:
        """
        Bulk copy DataFrame to staging table for MERGE operations.

        Used when merge_options.bulk_copy=True for fast staging table loads.

        Args:
            df: Spark DataFrame to write
            staging_table: Staging table name
            staging_connection: Connection to staging storage
            external_data_source: SQL Server external data source name (auto-generated if auto_setup=True)
            options: Merge options
            bulk_copy_context: Dict with project/pipeline/node for staging path organization

        Returns:
            Number of rows written
        """
        import uuid

        options = options or SqlServerMergeOptions()
        keep_files = options.keep_staging_files

        # Determine external data source name
        if not external_data_source:
            if options.auto_setup:
                conn_name = getattr(staging_connection, "name", "staging")
                external_data_source = f"odibi_{conn_name}"
            else:
                raise ValueError(
                    "external_data_source is required when bulk_copy=True. "
                    "Either provide external_data_source or set auto_setup=True."
                )

        # Auto-setup external data source if needed
        self.ctx.info(
            "Bulk copy merge staging setup check",
            auto_setup=options.auto_setup,
            external_data_source=external_data_source,
            staging_connection_type=type(staging_connection).__name__,
        )
        if options.auto_setup:
            try:
                self.setup_bulk_copy_external_source(
                    staging_connection,
                    external_data_source,
                    force_recreate=getattr(options, "force_recreate", False),
                )
            except Exception as setup_error:
                self.ctx.error(
                    "Failed to setup bulk copy external data source (merge staging)",
                    error=str(setup_error),
                    external_data_source=external_data_source,
                )
                raise

        # Build staging path with context for organization and debugging
        staging_path_prefix = options.staging_path or "odibi_staging/bulk"
        if bulk_copy_context:
            project = bulk_copy_context.get("project", "unknown")
            pipeline = bulk_copy_context.get("pipeline", "unknown")
            node = bulk_copy_context.get("node", "unknown")
            staging_file = (
                f"{staging_path_prefix}/{project}/{pipeline}/{node}/{uuid.uuid4()}.parquet"
            )
        else:
            staging_file = f"{staging_path_prefix}/{uuid.uuid4()}.parquet"

        self.ctx.info(
            "Bulk loading staging table (Spark)",
            staging_table=staging_table,
            staging_file=staging_file,
        )

        # Configure Spark with staging connection credentials (SAS token, etc.)
        # This must be done before any ADLS operations to override cluster defaults
        if hasattr(staging_connection, "configure_spark"):
            spark = df.sparkSession
            staging_connection.configure_spark(spark)
            self.ctx.debug(
                "Configured Spark with staging connection credentials",
                auth_mode=getattr(staging_connection, "auth_mode", "unknown"),
            )

        row_count = df.count()

        # Check if this is Azure SQL Database (not Synapse)
        is_azure_sql_db = self._is_azure_sql_database()

        staging_full_path = None
        try:
            if is_azure_sql_db:
                # Azure SQL Database: Use CSV format with single file
                staging_file = staging_file.replace(".parquet", ".csv")
                staging_full_path = staging_connection.get_path(staging_file)
                self.ctx.debug(
                    "Writing staging file (CSV for Azure SQL DB)",
                    path=staging_full_path,
                )
                # Use robust CSV options to handle special characters
                csv_opts = getattr(options, "csv_options", None)
                self._write_csv_for_bulk_insert(df, staging_full_path, csv_opts)

                # Find the actual CSV file (Spark creates a directory with part files)
                actual_csv_file = self._find_single_csv_file(staging_connection, staging_full_path)
                if actual_csv_file:
                    staging_file = self._extract_relative_path_from_fsspec(
                        actual_csv_file, staging_connection
                    )
                # staging_file is already relative to container (no prefix needed)

                if not self.check_table_exists(staging_table):
                    self.create_table_from_spark(df, staging_table)
                else:
                    # Validate schema match before BULK INSERT to avoid cryptic 7301 errors
                    self._validate_bulk_insert_schema(df, staging_table)

                self.truncate_staging(staging_table)
                try:
                    self._execute_bulk_insert(
                        target_table=staging_table,
                        external_data_source=external_data_source,
                        staging_file=staging_file,
                        file_format="CSV",
                    )
                except Exception as bulk_error:
                    self.ctx.warning(
                        "BULK INSERT to staging failed, this may be due to CSV parsing issues",
                        error=str(bulk_error)[:200],
                        suggestion="Check for special characters in data or disable bulk_copy",
                    )
                    raise
            else:
                # Azure Synapse or SQL Server 2022+: use PARQUET
                staging_full_path = staging_connection.get_path(staging_file)
                df.write.mode("overwrite").parquet(staging_full_path)

                if not self.check_table_exists(staging_table):
                    self.create_table_from_spark(df, staging_table)
                else:
                    # Validate schema match before BULK INSERT to avoid cryptic 7301 errors
                    self._validate_bulk_insert_schema(df, staging_table)

                self.truncate_staging(staging_table)
                self._execute_bulk_insert(
                    target_table=staging_table,
                    external_data_source=external_data_source,
                    staging_file=staging_file,
                    file_format="PARQUET",
                )

            self.ctx.debug(
                "Staging table bulk load completed",
                staging_table=staging_table,
                rows=row_count,
            )

        finally:
            if not keep_files and staging_full_path:
                self._cleanup_staging_files(staging_connection, staging_file, staging_full_path)

        return row_count

    def _execute_bulk_insert(
        self,
        target_table: str,
        external_data_source: str,
        staging_file: str,
        file_format: str = "PARQUET",
    ) -> None:
        """
        Execute SQL Server BULK INSERT from external data source.

        Args:
            target_table: Target table name
            external_data_source: Name of external data source in SQL Server
            staging_file: Path to staging file (relative to data source root)
            file_format: File format (PARQUET, CSV)
        """
        escaped_table = self.get_escaped_table_name(target_table)

        if file_format.upper() == "PARQUET":
            # Use OPENROWSET with BULK for Parquet files
            sql = f"""
            INSERT INTO {escaped_table}
            SELECT * FROM OPENROWSET(
                BULK '{staging_file}',
                DATA_SOURCE = '{external_data_source}',
                FORMAT = 'PARQUET'
            ) AS data
            """
        else:
            # Standard BULK INSERT for CSV
            # Use hex row terminator 0x0a for Linux/Databricks-generated CSV files
            sql = f"""
            BULK INSERT {escaped_table}
            FROM '{staging_file}'
            WITH (
                DATA_SOURCE = '{external_data_source}',
                FORMAT = 'CSV',
                FIRSTROW = 2,
                FIELDTERMINATOR = ',',
                ROWTERMINATOR = '0x0a'
            )
            """

        self.ctx.debug("Executing BULK INSERT", table=target_table)
        self.connection.execute_sql(sql)

    def _validate_bulk_insert_schema(
        self,
        df: Any,
        target_table: str,
        ignore_columns: Optional[List[str]] = None,
    ) -> None:
        """
        Validate that DataFrame columns match target table columns for BULK INSERT.

        BULK INSERT requires exact column match (count and order). If there's a mismatch,
        SQL Server returns a cryptic 7301 IID_IColumnsInfo error that looks like an
        authentication issue but is actually a schema problem.

        Args:
            df: Spark DataFrame being inserted
            target_table: Target table name
            ignore_columns: Optional list of columns to ignore in validation
                (e.g., audit columns that are filled by SQL, not from DataFrame)

        Raises:
            ValueError: If columns don't match, with clear instructions
        """
        # Get DataFrame columns
        df_columns = [c.lower() for c in df.columns]

        # Get table columns
        table_columns_dict = self.get_table_columns(target_table)
        table_columns = [c.lower() for c in table_columns_dict.keys()]

        # Remove ignored columns from table set (audit columns filled by SQL)
        ignore_set = set(c.lower() for c in (ignore_columns or []))

        # Check for mismatches
        df_set = set(df_columns)
        table_set = set(table_columns) - ignore_set

        missing_in_df = table_set - df_set
        extra_in_df = df_set - table_set

        if missing_in_df or extra_in_df:
            error_parts = [
                f"Schema mismatch between DataFrame and table '{target_table}'.",
                "BULK INSERT requires exact column match.",
            ]
            if missing_in_df:
                error_parts.append(
                    f"Columns in table but NOT in DataFrame: {sorted(missing_in_df)}"
                )
            if extra_in_df:
                error_parts.append(f"Columns in DataFrame but NOT in table: {sorted(extra_in_df)}")
            error_parts.append(
                f"Fix: DROP TABLE [{target_table}] to let odibi recreate it with the correct schema, "
                "or add the missing columns to your source data."
            )

            self.ctx.error(
                "BULK INSERT schema validation failed",
                target_table=target_table,
                df_columns=sorted(df_set),
                table_columns=sorted(table_set),
                missing_in_df=sorted(missing_in_df) if missing_in_df else None,
                extra_in_df=sorted(extra_in_df) if extra_in_df else None,
            )
            raise ValueError("\n".join(error_parts))

        # Also check column count (redundant but explicit)
        if len(df_columns) != len(table_columns):
            self.ctx.error(
                "BULK INSERT column count mismatch",
                df_count=len(df_columns),
                table_count=len(table_columns),
            )
            raise ValueError(
                f"Column count mismatch: DataFrame has {len(df_columns)} columns, "
                f"table has {len(table_columns)}. "
                f"DROP TABLE [{target_table}] to recreate with correct schema."
            )

        self.ctx.debug(
            "BULK INSERT schema validation passed",
            target_table=target_table,
            column_count=len(df_columns),
        )

    def _is_azure_sql_database(self) -> bool:
        """
        Check if connected to Azure SQL Database (not Synapse).

        Azure SQL Database doesn't support PARQUET with OPENROWSET.
        Azure Synapse does support PARQUET.

        Returns:
            True if Azure SQL Database, False for Synapse or on-prem SQL Server
        """
        try:
            # Query to check database edition
            # Cast to int to avoid pyodbc sql_variant type error (-150)
            sql = "SELECT CAST(SERVERPROPERTY('EngineEdition') AS INT) AS EngineEdition"
            result = self.connection.execute_sql(sql)

            if result and len(result) > 0:
                # Get the engine edition value
                row = result[0]
                if isinstance(row, dict):
                    engine_edition = row.get("EngineEdition")
                else:
                    engine_edition = row[0] if row else None

                # Convert to int for comparison (might be returned as string or Decimal)
                try:
                    engine_edition = int(engine_edition) if engine_edition else None
                except (TypeError, ValueError):
                    pass

                self.ctx.debug(
                    "Detected SQL Server engine edition",
                    engine_edition=engine_edition,
                    engine_type=type(engine_edition).__name__,
                )

                # Engine Edition values:
                # 5 = Azure SQL Database
                # 6 = Azure Synapse Analytics (dedicated SQL pool)
                # 8 = Azure SQL Managed Instance
                # 1-4 = On-prem SQL Server editions
                if engine_edition == 5:
                    self.ctx.info("Detected Azure SQL Database - will use CSV for bulk copy")
                    return True  # Azure SQL Database
                elif engine_edition == 6:
                    return False  # Azure Synapse - supports PARQUET
                elif engine_edition == 8:
                    self.ctx.info(
                        "Detected Azure SQL Managed Instance - will use CSV for bulk copy"
                    )
                    return True  # Azure SQL MI - same limitations as Azure SQL DB

            # Default: assume Azure SQL DB (safer - CSV works everywhere)
            self.ctx.debug("Could not determine database type, defaulting to Azure SQL DB (CSV)")
            return True

        except Exception as e:
            # Detection failed - default to Azure SQL DB (CSV works everywhere,
            # PARQUET only works on Synapse)
            self.ctx.warning(
                "Could not detect database type, defaulting to Azure SQL DB (CSV)",
                error=str(e)[:100],
            )
            return True

    def _extract_relative_path_from_fsspec(self, fsspec_path: str, staging_connection: Any) -> str:
        """
        Extract relative path from fsspec for BULK INSERT.

        fsspec returns paths like 'container/path/to/file.csv'
        Since external data source includes the container, we need path relative to container.

        Args:
            fsspec_path: Path returned by fsspec (e.g., 'container/folder/file.csv')
            staging_connection: ADLS connection to get container name

        Returns:
            Path relative to container for BULK INSERT
        """
        container = getattr(staging_connection, "container", "")
        # Strip container prefix since external data source includes it
        if fsspec_path.startswith(f"{container}/"):
            return fsspec_path[len(container) + 1 :]
        return fsspec_path

    def _write_csv_for_bulk_insert(
        self,
        df: Any,
        output_path: str,
        custom_options: Optional[Dict[str, str]] = None,
    ) -> None:
        """
        Write Spark DataFrame to CSV with robust options for BULK INSERT.

        Uses settings that handle:
        - Embedded quotes, commas, newlines in string fields
        - NULL values
        - Unicode characters
        - Scientific notation in decimal/float columns

        Args:
            df: Spark DataFrame to write
            output_path: ADLS/Blob path to write to
            custom_options: Optional dict of CSV options to override defaults
        """
        from pyspark.sql.functions import col, regexp_replace, when, date_format, format_string
        from pyspark.sql.types import (
            StringType,
            DecimalType,
            FloatType,
            DoubleType,
            BooleanType,
            TimestampType,
            DateType,
        )

        # Sanitize columns for SQL Server BULK INSERT compatibility
        df_clean = df
        sanitized_cols = {"string": [], "decimal": [], "float": [], "boolean": [], "timestamp": []}

        for field in df.schema.fields:
            if isinstance(field.dataType, StringType):
                # Replace newlines - BULK INSERT can't handle embedded newlines
                df_clean = df_clean.withColumn(
                    field.name,
                    regexp_replace(
                        regexp_replace(col(field.name), "[\r\n]+", " "),
                        "[\r]+",
                        " ",
                    ),
                )
                sanitized_cols["string"].append(field.name)

            elif isinstance(field.dataType, DecimalType):
                # Avoid scientific notation (e.g., 3.479E-7 -> 0.0000003479)
                # Cast to double then format with fixed precision - this prevents E notation
                scale = field.dataType.scale or 14
                format_spec = f"%.{scale}f"
                df_clean = df_clean.withColumn(
                    field.name,
                    when(col(field.name).isNull(), None).otherwise(
                        format_string(format_spec, col(field.name).cast("double"))
                    ),
                )
                sanitized_cols["decimal"].append(field.name)

            elif isinstance(field.dataType, (FloatType, DoubleType)):
                # Float/Double can also have scientific notation - format to fixed precision
                df_clean = df_clean.withColumn(
                    field.name,
                    when(col(field.name).isNull(), None).otherwise(
                        format_string("%.15f", col(field.name))
                    ),
                )
                sanitized_cols["float"].append(field.name)

            elif isinstance(field.dataType, BooleanType):
                # SQL Server expects 1/0 for bit columns, not true/false
                df_clean = df_clean.withColumn(
                    field.name,
                    when(col(field.name).isNull(), None).when(col(field.name), "1").otherwise("0"),
                )
                sanitized_cols["boolean"].append(field.name)

            elif isinstance(field.dataType, TimestampType):
                # Format timestamps consistently - SQL Server parses ISO format well
                df_clean = df_clean.withColumn(
                    field.name,
                    when(col(field.name).isNull(), None).otherwise(
                        date_format(col(field.name), "yyyy-MM-dd HH:mm:ss.SSS")
                    ),
                )
                sanitized_cols["timestamp"].append(field.name)

            elif isinstance(field.dataType, DateType):
                # Format dates consistently
                df_clean = df_clean.withColumn(
                    field.name,
                    when(col(field.name).isNull(), None).otherwise(
                        date_format(col(field.name), "yyyy-MM-dd")
                    ),
                )
                sanitized_cols["timestamp"].append(field.name)

        self.ctx.debug(
            "Sanitized columns for BULK INSERT",
            **{k: v for k, v in sanitized_cols.items() if v},
        )

        # Default options for robust CSV handling
        default_options = {
            "header": "true",
            "quote": '"',
            "escape": '"',
            "escapeQuotes": "true",
            "nullValue": "",
            "emptyValue": "",
            "encoding": "UTF-8",
            "lineSep": "\n",
        }

        # Merge with custom options (custom takes precedence)
        if custom_options:
            default_options.update(custom_options)

        writer = df_clean.coalesce(1).write.mode("overwrite")
        for key, value in default_options.items():
            writer = writer.option(key, value)
        writer.csv(output_path)

        self.ctx.debug(
            "CSV file written with options",
            path=output_path,
            options=list(default_options.keys()),
        )

    def _find_single_csv_file(
        self,
        staging_connection: Any,
        directory_path: str,
    ) -> Optional[str]:
        """
        Find the single CSV file written by Spark in a directory.

        Spark writes CSV to a directory with part files like:
        - part-00000-xxx.csv
        - _SUCCESS
        - _committed_xxx

        This method finds the actual data file.

        Args:
            staging_connection: ADLS/Blob connection
            directory_path: Path to the directory Spark wrote to

        Returns:
            Full path to the CSV file, or None if not found
        """
        try:
            import fsspec

            # AzureADLS stores properties directly, not in a .config object
            account_name = getattr(staging_connection, "account", None)
            auth_mode = getattr(staging_connection, "auth_mode", None)

            storage_options = {"account_name": account_name}

            if auth_mode == "direct_key":
                storage_options["account_key"] = getattr(staging_connection, "account_key", None)
            elif auth_mode == "sas_token":
                storage_options["sas_token"] = getattr(staging_connection, "sas_token", None)

            fs = fsspec.filesystem("abfs", **storage_options)

            # List files in directory
            files = fs.ls(directory_path)
            for f in files:
                if isinstance(f, dict):
                    f = f.get("name", "")
                # Find the part file (the actual CSV data)
                if "part-" in f and f.endswith(".csv"):
                    self.ctx.debug("Found CSV part file", file=f)
                    return f

            self.ctx.warning(
                "No CSV part file found in directory",
                directory=directory_path,
                files=files[:5] if files else [],
            )
            return None

        except ImportError:
            self.ctx.warning(
                "fsspec not available, cannot find CSV file",
                suggestion="pip install fsspec adlfs",
            )
            return None
        except Exception as e:
            self.ctx.warning(
                "Failed to find CSV file in directory",
                directory=directory_path,
                error=str(e),
            )
            return None

    def _cleanup_staging_files(
        self,
        staging_connection: Any,
        staging_path: str,
        full_path: str,
    ) -> None:
        """
        Clean up staging files/directories after bulk copy.

        Handles both single files and Spark's directory output structure.
        Uses fsspec or Spark to delete since connection may not have delete method.
        """
        try:
            self.ctx.debug("Cleaning up staging files", path=full_path)

            # Try using the connection's delete method if available
            if hasattr(staging_connection, "delete"):
                staging_connection.delete(staging_path)
                return

            # Try using fsspec for cloud storage cleanup
            try:
                import fsspec

                # Parse the full path to get the filesystem
                if "dfs.core.windows.net" in full_path or "blob.core.windows.net" in full_path:
                    # Azure ADLS/Blob - use abfs or az protocol
                    # AzureADLS stores properties directly, not in a .config object
                    account_name = getattr(staging_connection, "account", None)
                    auth_mode = getattr(staging_connection, "auth_mode", None)

                    storage_options = {"account_name": account_name}

                    if auth_mode == "direct_key":
                        storage_options["account_key"] = getattr(
                            staging_connection, "account_key", None
                        )
                    elif auth_mode == "sas_token":
                        storage_options["sas_token"] = getattr(
                            staging_connection, "sas_token", None
                        )

                    fs = fsspec.filesystem("abfs", **storage_options)
                    # Delete recursively (handles directories)
                    if fs.exists(full_path):
                        fs.rm(full_path, recursive=True)
                    return
            except ImportError:
                pass

            # Fallback: log warning but don't fail
            self.ctx.warning(
                "Could not cleanup staging files - no delete method available",
                path=full_path,
                suggestion="Files will remain in staging. Clean up manually or set keep_staging_files=true",
            )

        except Exception as e:
            self.ctx.warning(
                "Failed to cleanup staging files",
                path=full_path,
                error=str(e),
            )

    def setup_bulk_copy_external_source(
        self,
        staging_connection: Any,
        external_data_source_name: str,
        force_recreate: bool = False,
    ) -> bool:
        """
        Auto-create SQL Server external data source and credential for bulk copy.

        Creates the necessary SQL objects (master key, credential, external data source)
        based on the staging connection's authentication configuration.

        Args:
            staging_connection: ADLS/Blob connection with auth config
            external_data_source_name: Name for the external data source
            force_recreate: If True, recreate even if exists (default False for parallel safety)

        Returns:
            True if setup completed (created or already exists)

        Raises:
            ValueError: If auth method is not supported for auto-setup
        """
        self.ctx.info(
            "Checking bulk copy external data source setup",
            name=external_data_source_name,
            force_recreate=force_recreate,
        )

        # Check if external data source already exists
        exists = self._check_external_data_source_exists(external_data_source_name)
        if exists and not force_recreate:
            self.ctx.info(
                "External data source already exists, skipping setup",
                name=external_data_source_name,
            )
            return True

        if exists:
            self.ctx.info(
                "External data source exists but force_recreate=True, will recreate",
                name=external_data_source_name,
            )
            # MUST drop external data source FIRST before dropping credential
            # because the data source references the credential
            self._drop_external_data_source(external_data_source_name)

        # Extract connection details - AzureADLS stores properties directly
        account_name = getattr(staging_connection, "account", None)
        container = getattr(staging_connection, "container", None)
        auth_mode = getattr(staging_connection, "auth_mode", None)

        if not account_name or not container:
            raise ValueError("staging_connection must have account and container for auto_setup")

        # Build storage URL - include container for BULK INSERT to work correctly
        storage_url = f"https://{account_name}.blob.core.windows.net/{container}"

        # Determine credential based on auth mode
        credential_name = f"odibi_{external_data_source_name}_cred"

        self.ctx.info(
            "Setting up bulk copy external data source",
            external_data_source=external_data_source_name,
            storage_url=storage_url,
            auth_mode=str(auth_mode),
        )

        # Ensure master key exists
        self._ensure_master_key()

        # Create credential based on auth type
        if auth_mode == "direct_key":
            account_key = getattr(staging_connection, "account_key", None)
            if not account_key:
                raise ValueError("direct_key auth requires account_key value")
            self._create_credential_with_key(credential_name, account_key)

        elif auth_mode == "sas_token":
            sas_token = getattr(staging_connection, "sas_token", None)
            if not sas_token:
                raise ValueError("sas_token auth requires sas_token value")
            # Remove leading '?' if present
            if sas_token.startswith("?"):
                sas_token = sas_token[1:]
            # Never log any portion of the SAS token (it's a credential).
            self.ctx.info(
                "Creating SAS token credential",
                credential_name=credential_name,
            )
            self._create_credential_with_sas(credential_name, sas_token)
            self.ctx.info("SAS token credential created successfully")

        elif auth_mode == "managed_identity":
            # For MSI, create external data source without credential
            # Azure SQL's managed identity handles auth
            credential_name = None
            self.ctx.info(
                "Using Managed Identity - no credential needed",
                note="Ensure Azure SQL has Storage Blob Data Reader role on storage account",
            )

        elif auth_mode == "key_vault":
            # Key vault mode - try to get the resolved key
            resolved_key = getattr(
                staging_connection,
                "_cached_storage_key",
                getattr(staging_connection, "_cached_key", None),
            )
            if resolved_key:
                self._create_credential_with_key(credential_name, resolved_key)
            else:
                raise ValueError(
                    "key_vault auth requires the key to be resolved first. "
                    "Ensure the connection has been validated before use."
                )

        else:
            raise ValueError(
                f"Unsupported auth mode for auto_setup: {auth_mode}. "
                "Supported: direct_key, sas_token, managed_identity, key_vault"
            )

        # Create external data source
        self._create_external_data_source(
            name=external_data_source_name,
            location=storage_url,
            credential_name=credential_name,
        )

        self.ctx.info(
            "Bulk copy external data source created",
            external_data_source=external_data_source_name,
            credential=credential_name,
        )

        return True

    def _check_external_data_source_exists(self, name: str) -> bool:
        """Check if an external data source exists."""
        try:
            sql = f"""
            SELECT 1 FROM sys.external_data_sources
            WHERE name = '{name}'
            """
            result = self.connection.execute_sql(sql)
            exists = len(result) > 0 if result else False
            self.ctx.debug(
                "Checked external data source existence",
                name=name,
                exists=exists,
            )
            return exists
        except Exception as e:
            self.ctx.warning(
                "Failed to check external data source, will try to create",
                name=name,
                error=str(e)[:100],
            )
            return False

    def _drop_external_data_source(self, name: str) -> None:
        """Drop external data source if it exists."""
        self.ctx.info("Dropping external data source", name=name)
        drop_sql = f"""
        IF EXISTS (SELECT 1 FROM sys.external_data_sources WHERE name = '{name}')
            DROP EXTERNAL DATA SOURCE [{name}]
        """
        self.connection.execute_sql(drop_sql)
        self.ctx.info("External data source dropped", name=name)

    def _ensure_master_key(self) -> None:
        """Ensure database master key exists."""
        # Check if master key exists
        check_sql = "SELECT 1 FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##'"
        result = self.connection.execute_sql(check_sql)

        if not result or len(result) == 0:
            # Create master key with random password (not exposed)
            import secrets

            password = secrets.token_urlsafe(32)
            create_sql = f"CREATE MASTER KEY ENCRYPTION BY PASSWORD = '{password}'"
            self.connection.execute_sql(create_sql)
            self.ctx.debug("Created database master key")

    def _create_credential_with_key(self, name: str, key: str) -> None:
        """Create database scoped credential with storage account key.

        NOTE: Azure SQL Database BULK INSERT only supports SAS tokens, not account keys.
        This method generates a user-delegation SAS or advises using sas_token auth mode.
        """
        # Azure SQL BULK INSERT does NOT support storage account keys directly.
        # The IDENTITY='SHARED ACCESS SIGNATURE' only works with actual SAS tokens.
        raise ValueError(
            "Azure SQL Database BULK INSERT does not support storage account keys (direct_key). "
            "Please use auth_mode='sas_token' with a valid SAS token, or auth_mode='managed_identity'. "
            "You can generate a SAS token in Azure Portal: Storage Account → Shared Access Signature."
        )

    def _create_credential_with_sas(self, name: str, sas_token: str) -> None:
        """Create database scoped credential with SAS token."""
        # Drop if exists
        drop_sql = f"""
        IF EXISTS (SELECT 1 FROM sys.database_scoped_credentials WHERE name = '{name}')
            DROP DATABASE SCOPED CREDENTIAL [{name}]
        """
        self.connection.execute_sql(drop_sql)

        create_sql = f"""
        CREATE DATABASE SCOPED CREDENTIAL [{name}]
        WITH IDENTITY = 'SHARED ACCESS SIGNATURE',
        SECRET = '{sas_token}'
        """
        self.connection.execute_sql(create_sql)
        self.ctx.debug("Created credential with SAS token", name=name)

    def _extract_secret_from_connection_string(self, conn_str: str) -> str:
        """Extract account key or SAS token from connection string."""
        # Parse connection string
        parts = dict(part.split("=", 1) for part in conn_str.split(";") if "=" in part)

        # Try account key first
        if "AccountKey" in parts:
            return parts["AccountKey"]

        # Try SAS token
        if "SharedAccessSignature" in parts:
            return parts["SharedAccessSignature"]

        raise ValueError("Connection string must contain AccountKey or SharedAccessSignature")

    def _create_external_data_source(
        self,
        name: str,
        location: str,
        credential_name: Optional[str] = None,
    ) -> None:
        """Create external data source for BULK operations."""
        self.ctx.info(
            "Creating external data source",
            name=name,
            location=location,
            credential=credential_name,
        )

        # Drop if exists
        drop_sql = f"""
        IF EXISTS (SELECT 1 FROM sys.external_data_sources WHERE name = '{name}')
            DROP EXTERNAL DATA SOURCE [{name}]
        """
        self.connection.execute_sql(drop_sql)

        # Create external data source
        if credential_name:
            create_sql = f"""
            CREATE EXTERNAL DATA SOURCE [{name}]
            WITH (
                TYPE = BLOB_STORAGE,
                LOCATION = '{location}',
                CREDENTIAL = [{credential_name}]
            )
            """
        else:
            # MSI auth - no credential
            create_sql = f"""
            CREATE EXTERNAL DATA SOURCE [{name}]
            WITH (
                TYPE = BLOB_STORAGE,
                LOCATION = '{location}'
            )
            """

        try:
            self.connection.execute_sql(create_sql)
            self.ctx.info("External data source created successfully", name=name)
        except Exception as e:
            self.ctx.error(
                "Failed to create external data source",
                name=name,
                location=location,
                error=str(e)[:200],
            )
            raise
