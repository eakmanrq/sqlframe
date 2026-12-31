"""
Queries that a DuckDB session reads into a DataFrame and exports again.
"""

import pytest
import sqlglot
from packaging.version import Version

from sqlframe.duckdb import DuckDBSession

SQLGLOT_VERSION = Version(sqlglot.__version__)  # type: ignore


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT * EXCLUDE (y), 7 AS w FROM b", (3, 7)),
        ("SELECT 7 AS w, * EXCLUDE (y) FROM b", (7, 3)),
        ("SELECT b.*, 7 AS w, c.* FROM b CROSS JOIN (SELECT 1 AS n) AS c", (5, 3, 7, 1)),
    ],
)
def test_columns_next_to_a_star_in_an_unqualified_query(session, query, expected):
    query = f"WITH b AS (SELECT 5 AS y, 3 AS z) {query}"

    df = session.sql(query, dialect="duckdb", qualify=False)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]
    # Later steps still know the columns that have a name
    assert df.withColumnRenamed("w", "v").select("v").collect() == [(7,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "query, expected",
    [("SELECT *, 7 AS w FROM o", (8, 5, 7)), ("SELECT 7 AS w, o.* FROM o", (7, 8, 5))],
)
def test_columns_next_to_the_star_of_an_unknown_table(session, query, expected, qualify):
    session._conn.execute("CREATE TABLE o AS SELECT 8 AS x, 5 AS y")

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [expected]
    # Newer versions of SQLGlot can't optimize this
    for optimize in {False, SQLGLOT_VERSION < Version("30.21")}:
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]
