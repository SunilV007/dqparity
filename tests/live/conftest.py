"""Connections to real databases. Each comes from environment variables, and its tests are skipped without them."""

from __future__ import annotations

import json
import os
import struct
from collections.abc import Iterator
from typing import Any

import pytest

_TOKEN_ATTRIBUTE = 1256  # SQL_COPT_SS_ACCESS_TOKEN


class Database:
    """One session, so that temp tables last between statements."""

    def __init__(self, server: str, database: str, token: str) -> None:
        pyodbc = pytest.importorskip("pyodbc")
        encoded = token.encode("utf-16-le")
        self._connection = pyodbc.connect(
            f"Driver={{ODBC Driver 18 for SQL Server}};Server={{{server}}};Database={{{database}}};Encrypt=yes",
            attrs_before={_TOKEN_ATTRIBUTE: struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)},
            autocommit=True,
            timeout=90,
        )

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self._connection.execute(sql).fetchall()]

    def execute(self, sql: str) -> None:
        self._connection.execute(sql)

    def close(self) -> None:
        self._connection.close()


def _connect(*names: str):
    values = [os.environ.get(name) for name in (*names, "DQPARITY_TEST_TOKEN")]
    if not all(values):
        pytest.skip(f"set {', '.join(names)} and DQPARITY_TEST_TOKEN to run this")
    database = Database(*values)
    yield database
    database.close()


@pytest.fixture(scope="session")
def database():
    yield from _connect("DQPARITY_TEST_SERVER", "DQPARITY_TEST_DATABASE")


@pytest.fixture(scope="session")
def warehouse():
    yield from _connect("DQPARITY_TEST_WAREHOUSE_SERVER", "DQPARITY_TEST_WAREHOUSE")


class Server:
    """A PostgreSQL, MySQL or MariaDB database, from JSON with host, port, user, password and database."""

    def __init__(self, name: str) -> None:
        written = os.environ.get(f"DQPARITY_TEST_{name}")
        if not written:
            pytest.skip(f"set DQPARITY_TEST_{name} to run this")
        self.name = name.lower()
        self.settings: dict[str, Any] = json.loads(written)
        if name.startswith("POSTGRES"):
            psycopg = pytest.importorskip("psycopg")
            named = {**self.settings, "dbname": self.settings["database"]}
            del named["database"]
            self._connection = psycopg.connect(**named, autocommit=True)
        else:
            pymysql = pytest.importorskip("pymysql")
            self._connection = pymysql.connect(**self.settings, charset="utf8mb4", autocommit=True)

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        with self._connection.cursor() as cursor:
            cursor.execute(sql)
            return [tuple(row) for row in cursor.fetchall()]

    def execute(self, sql: str) -> None:
        with self._connection.cursor() as cursor:
            cursor.execute(sql)

    def close(self) -> None:
        self._connection.close()


def _server(request: pytest.FixtureRequest) -> Iterator[Server]:
    server = Server(request.param)
    yield server
    server.close()


@pytest.fixture(scope="session", params=["POSTGRES", "POSTGRES_OLD"])
def postgres(request):
    yield from _server(request)


@pytest.fixture(scope="session", params=["MYSQL", "MYSQL_OLD", "MYSQL_57", "MARIADB"])
def mysql(request):
    yield from _server(request)
