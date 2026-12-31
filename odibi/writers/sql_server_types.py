"""Validated SQL Server column type specifications for auto-created tables (issue 402).

A specification such as ``NVARCHAR(50)``, ``DECIMAL(18,4)`` or ``DATETIME2(6)`` is parsed
against a fixed grammar before anything is written, so user text never reaches DDL
unchecked. Each parsed type renders canonical DDL, a SQLAlchemy type for ``to_sql``
staging, and its index-key width in bytes.
"""

import re
from dataclasses import dataclass
from typing import Any, Dict, Optional

# SQL Server limits: clustered index keys 900 bytes, nonclustered 1700 bytes.
CLUSTERED_KEY_BYTES = 900
NONCLUSTERED_KEY_BYTES = 1700

_FIXED = {
    "BIT": 1,
    "TINYINT": 1,
    "SMALLINT": 2,
    "INT": 4,
    "BIGINT": 8,
    "REAL": 4,
    "FLOAT": 8,
    "DATE": 3,
    "UNIQUEIDENTIFIER": 16,
}
_STRING = {"NVARCHAR": (2, 4000), "NCHAR": (2, 4000), "VARCHAR": (1, 8000), "CHAR": (1, 8000)}
_BINARY = {"VARBINARY": 8000, "BINARY": 8000}
_SCALED_TIME = {"DATETIME2": 8, "TIME": 5, "DATETIMEOFFSET": 10}
_PATTERN = re.compile(r"^\s*([A-Za-z0-9]+)\s*(?:\(\s*([^)]*?)\s*\))?\s*$")


@dataclass(frozen=True)
class SqlServerType:
    """One validated SQL Server column type."""

    name: str
    length: Optional[int] = None  # characters or bytes; None means MAX for variable types
    precision: Optional[int] = None
    scale: Optional[int] = None

    @property
    def ddl(self) -> str:
        """Canonical DDL text, such as ``NVARCHAR(50)`` or ``DECIMAL(18,4)``."""
        if self.name in _STRING or self.name in _BINARY:
            return f"{self.name}({'MAX' if self.length is None else self.length})"
        if self.name in ("DECIMAL", "NUMERIC"):
            return f"{self.name}({self.precision},{self.scale})"
        if self.name in _SCALED_TIME:
            return f"{self.name}({self.scale})"
        return self.name

    @property
    def is_max(self) -> bool:
        return (self.name in _STRING or self.name in _BINARY) and self.length is None

    @property
    def key_bytes(self) -> Optional[int]:
        """Bytes this column uses in an index key; None when it cannot be indexed (MAX)."""
        if self.is_max:
            return None
        if self.name in _STRING:
            return self.length * _STRING[self.name][0]
        if self.name in _BINARY:
            return self.length
        if self.name in ("DECIMAL", "NUMERIC"):
            return (
                5
                if self.precision <= 9
                else 9
                if self.precision <= 19
                else 13
                if self.precision <= 28
                else 17
            )
        if self.name in _SCALED_TIME:
            return _SCALED_TIME[self.name]
        return _FIXED.get(self.name, 8)

    def sqlalchemy_type(self) -> Any:
        """The equivalent SQLAlchemy type, for ``DataFrame.to_sql(dtype=...)``."""
        from sqlalchemy.dialects import mssql

        if self.name in ("NVARCHAR", "VARCHAR", "VARBINARY"):
            return getattr(mssql, self.name)(None if self.length is None else self.length)
        if self.name in ("NCHAR", "CHAR", "BINARY"):
            return getattr(mssql, self.name)(self.length)
        if self.name in ("DECIMAL", "NUMERIC"):
            return getattr(mssql, self.name)(precision=self.precision, scale=self.scale)
        if self.name == "DATETIME2":
            return mssql.DATETIME2(precision=self.scale)
        if self.name == "DATETIMEOFFSET":
            return mssql.DATETIMEOFFSET(precision=self.scale)
        if self.name == "TIME":
            return mssql.TIME(precision=self.scale)
        return {
            "BIT": mssql.BIT,
            "TINYINT": mssql.TINYINT,
            "SMALLINT": mssql.SMALLINT,
            "INT": mssql.INTEGER,
            "BIGINT": mssql.BIGINT,
            "REAL": mssql.REAL,
            "FLOAT": mssql.FLOAT,
            "DATE": mssql.DATE,
            "UNIQUEIDENTIFIER": mssql.UNIQUEIDENTIFIER,
        }[self.name]()


def _integer(text: str, what: str, spec: str, low: int, high: int) -> int:
    if not text.isdigit() or not low <= int(text) <= high:
        raise ValueError(f"{spec!r}: {what} must be an integer from {low} to {high}")
    return int(text)


def parse_sql_server_type(spec: str) -> SqlServerType:
    """Parse one type specification, raising ValueError for anything outside the grammar."""
    if not isinstance(spec, str):
        raise ValueError(f"SQL Server type must be a string, got {type(spec).__name__}")
    match = _PATTERN.match(spec)
    if not match:
        raise ValueError(f"{spec!r} is not a supported SQL Server type specification")
    name, args = match.group(1).upper(), match.group(2)
    if name == "NUMERIC" or name == "DECIMAL":
        parts = [p.strip() for p in (args or "18,0").split(",")]
        if len(parts) > 2:
            raise ValueError(f"{spec!r}: use DECIMAL(precision, scale)")
        precision = _integer(parts[0], "precision", spec, 1, 38)
        scale = _integer(parts[1], "scale", spec, 0, precision) if len(parts) == 2 else 0
        return SqlServerType(name, precision=precision, scale=scale)
    if name in _SCALED_TIME:
        return SqlServerType(
            name, scale=7 if args is None else _integer(args, "precision", spec, 0, 7)
        )
    if name in _STRING or name in _BINARY:
        limit = _STRING[name][1] if name in _STRING else _BINARY[name]
        if args is None:
            return SqlServerType(name, length=1)
        if args.upper() == "MAX":
            if name in ("NCHAR", "CHAR", "BINARY"):
                raise ValueError(f"{spec!r}: {name} needs a fixed length, not MAX")
            return SqlServerType(name)
        return SqlServerType(name, length=_integer(args, "length", spec, 1, limit))
    if name in _FIXED and args is None:
        return SqlServerType(name)
    raise ValueError(
        f"{spec!r} is not a supported SQL Server type. Use one of: "
        + ", ".join(sorted([*_FIXED, *_STRING, *_BINARY, *_SCALED_TIME, "DECIMAL", "NUMERIC"]))
    )


def parse_column_types(column_types: Optional[Dict[str, str]]) -> Dict[str, SqlServerType]:
    """Parse a column-to-type mapping, naming the column in any error."""
    parsed = {}
    for column, spec in (column_types or {}).items():
        try:
            parsed[column] = parse_sql_server_type(spec)
        except ValueError as exc:
            raise ValueError(f"column_types[{column!r}]: {exc}") from None
    return parsed
