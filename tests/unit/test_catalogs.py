import pytest

from dqparity.connections import catalogs, copied
from dqparity.errors import ConfigError, ConnectionFailed
from dqparity.model import ConnectionSpec

KINDS = ["Oracle", "Snowflake", "AmazonRedshift", "GoogleBigQuery", "Db2", "Teradata", "SapHana"]


def connection(kind):
    return ConnectionSpec("src", type=None, fabric_type=kind, driver="copy")


@pytest.mark.parametrize("kind", KINDS)
def test_queries_can_be_copied(kind):
    for query in (catalogs.schemas_query(connection(kind)), catalogs.tables_query(connection(kind), "a'b")):
        assert query.startswith("SELECT ") and ";" not in query and "ORDER BY" not in query
        assert not query.startswith("WITH") and "{" not in query
    query = catalogs.tables_query(connection(kind), "a'b")
    assert ("'a\\'b'" if kind == "GoogleBigQuery" else "'a''b'") in query or kind == "GoogleBigQuery"
    for alias in ("table_schema", "table_name", "key_column", "key_position"):
        assert f"AS {alias}" in query


def test_bigquery_names_the_dataset():
    assert "`my data`.INFORMATION_SCHEMA.TABLES" in catalogs.tables_query(connection("GoogleBigQuery"), "my data")


def test_a_type_without_a_catalog():
    with pytest.raises(ConfigError, match=r"can't list the tables of a Salesforce.*pipeline="):
        catalogs.schemas(connection("Salesforce"), None, read=lambda *args: [])


def test_rows_become_tables_and_keys():
    rows = [("S", "B", None, None), ("S", "A", "y", 2), ("S", "A", "x", "1"), ("S", "C", "", 0)]

    assert catalogs.tables(connection("Oracle"), "S", None, read=lambda *args: rows) == {
        "B": [],
        "A": ["x", "y"],
        "C": [],
    }
    assert catalogs.schemas(connection("Oracle"), None, read=lambda *args: [("b",), ("a",), ("b",)]) == ["a", "b"]


def test_query_rows_drops_the_copy(monkeypatch):
    done = []

    class Side:
        def __init__(self, spec, relation, label, spark):
            done.append(relation.query)

        def _source(self):
            return "delta.`x`"

        def rows(self, sql):
            done.append(sql)
            raise ValueError("no")

        def close(self):
            done.append("closed")

    monkeypatch.setattr(copied, "CopiedSide", Side)

    with pytest.raises(ValueError):
        copied.query_rows(connection("Oracle"), "SELECT 1", "label", None)
    assert done == ["SELECT 1", "SELECT * FROM delta.`x`", "closed"]


def test_oracle_older_than_12c_is_named():
    def fail(*args):
        raise ConnectionFailed("no.")

    with pytest.raises(ConnectionFailed, match="Oracle 12c or later"):
        catalogs.schemas(ConnectionSpec("o", fabric_type="Oracle"), None, read=fail)
    with pytest.raises(ConnectionFailed, match=r"^no\.$"):
        catalogs.schemas(ConnectionSpec("s", fabric_type="Snowflake"), None, read=fail)
