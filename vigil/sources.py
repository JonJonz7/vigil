"""Where the data lives. One small interface, three backends.

    duckdb:warehouse.duckdb        a DuckDB file (tables and views)
    sqlite:app.db                  a SQLite file, through Python's sqlite3
    files:data/                    every CSV / Parquet / JSON file in a folder, as views

Vigil only ever *reads*. The DuckDB backend opens files read-only, and
the SQLite backend opens with ``mode=ro``, so pointing Vigil at
production can't change it.
"""
from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import duckdb

NUMERIC = re.compile(r"INT|REAL|DOUBLE|FLOAT|DECIMAL|NUMERIC|HUGEINT", re.I)
TEMPORAL = re.compile(r"TIMESTAMP|DATE|DATETIME", re.I)
TEMPORAL_NAME = re.compile(r"(_at|_ts|_date|_time|_seen|_on)$|^(date|ts|timestamp)$", re.I)
FILE_EXT = {".csv": "read_csv_auto", ".parquet": "read_parquet", ".json": "read_json_auto",
            ".ndjson": "read_json_auto"}


def qi(name: str) -> str:
    """Quote an identifier. Catalog names are data, never pasted raw into SQL."""
    return '"' + name.replace('"', '""') + '"'


@dataclass(frozen=True)
class Column:
    name: str
    type: str

    @property
    def kind(self) -> str:
        if TEMPORAL.search(self.type) or (TEMPORAL_NAME.search(self.name)
                                          and not NUMERIC.search(self.type)):
            return "temporal"
        if NUMERIC.search(self.type) or self.type.upper() == "BOOLEAN":
            return "numeric" if self.type.upper() != "BOOLEAN" else "text"
        return "text"


@dataclass(frozen=True)
class Table:
    name: str
    kind: str  # table | view


class Source:
    dialect = "generic"

    def tables(self) -> list[Table]: raise NotImplementedError
    def columns(self, table: str) -> list[Column]: raise NotImplementedError
    def query(self, sql: str, params: list | None = None) -> list[tuple]: raise NotImplementedError
    def view_sql(self) -> dict[str, str]: return {}
    def close(self) -> None: pass


class DuckDBSource(Source):
    dialect = "duckdb"

    def __init__(self, path: str = ":memory:", con: duckdb.DuckDBPyConnection | None = None):
        if con is not None:
            self.con = con
        else:
            self.con = duckdb.connect(path, read_only=path != ":memory:")
        self.path = path

    def tables(self) -> list[Table]:
        rows = self.con.execute(
            "SELECT table_name, CASE table_type WHEN 'VIEW' THEN 'view' ELSE 'table' END"
            " FROM information_schema.tables WHERE table_schema = 'main' ORDER BY 1").fetchall()
        return [Table(n, k) for n, k in rows]

    def columns(self, table: str) -> list[Column]:
        rows = self.con.execute(
            "SELECT column_name, data_type FROM information_schema.columns"
            " WHERE table_schema = 'main' AND table_name = ? ORDER BY ordinal_position",
            [table]).fetchall()
        return [Column(n, t) for n, t in rows]

    def query(self, sql: str, params: list | None = None) -> list[tuple]:
        return self.con.execute(sql, params or []).fetchall()

    def view_sql(self) -> dict[str, str]:
        return dict(self.con.execute(
            "SELECT view_name, sql FROM duckdb_views() WHERE NOT internal AND schema_name = 'main'"
        ).fetchall())

    def close(self) -> None:
        self.con.close()


class FilesSource(DuckDBSource):
    """Each data file in a folder becomes a view named after the file."""

    def __init__(self, folder: str):
        super().__init__(con=duckdb.connect())
        self.folder = Path(folder)
        for f in sorted(self.folder.iterdir()):
            reader = FILE_EXT.get(f.suffix.lower())
            if reader:
                name = re.sub(r"[^A-Za-z0-9_]", "_", f.stem)
                path = str(f).replace("'", "''")
                self.con.execute(f"CREATE VIEW {qi(name)} AS SELECT * FROM {reader}('{path}')")

    def view_sql(self) -> dict[str, str]:
        return {}  # file views have no upstream tables


class SQLiteSource(Source):
    dialect = "sqlite"

    def __init__(self, path: str):
        self.con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
        self.path = path

    def tables(self) -> list[Table]:
        rows = self.con.execute(
            "SELECT name, type FROM sqlite_master WHERE type IN ('table','view')"
            " AND name NOT LIKE 'sqlite_%' ORDER BY name").fetchall()
        return [Table(n, k) for n, k in rows]

    def columns(self, table: str) -> list[Column]:
        rows = self.con.execute(f"PRAGMA table_info({qi(table)})").fetchall()
        return [Column(r[1], r[2] or "TEXT") for r in rows]

    def query(self, sql: str, params: list | None = None) -> list[tuple]:
        return self.con.execute(sql, params or []).fetchall()

    def view_sql(self) -> dict[str, str]:
        return dict(self.con.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'view'").fetchall())

    def close(self) -> None:
        self.con.close()


def open_source(spec: str) -> Source:
    kind, _, target = spec.partition(":")
    if kind == "duckdb":
        return DuckDBSource(target)
    if kind == "sqlite":
        return SQLiteSource(target)
    if kind == "files":
        return FilesSource(target)
    raise ValueError("source must be duckdb:<file>, sqlite:<file> or files:<folder>")
