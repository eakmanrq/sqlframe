import duckdb
import pytest

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from tests.lambda_cases import CASES, Functions, assert_rows


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.mark.parametrize("build, expected", CASES)
def test_lookups(session, build, expected):
    assert_rows(session, build(session, Functions(session)), expected)


def test_index_of_text(session):
    # Spark can't look up a character, but DuckDB can.
    session._conn.execute("CREATE TABLE t AS SELECT 'abc' AS s, ['abc'] AS texts")
    df = session.table("t")

    result = df.select(
        F.col("s")[1],
        F.transform("texts", lambda v: v[0]),
        F.transform("texts", lambda v: F.coalesce(v, F.lit("x"))[0]),
        F.filter("texts", lambda v: v.isNotNull())[0][0],
        F.coalesce("texts", F.filter("texts", lambda v: v.isNotNull()))[0][0],
    )

    assert_rows(session, result, [("a", ["a"], ["a"], "a", "a")])
    # SQLGlot uses the same object again for the type of the column.
    assert_rows(session, df.select(F.col("texts")[0][1]), [("a",)])


def test_index_of_json(session):
    # DuckDB counts from 1 in a list, but from 0 in a JSON array.
    session._conn.execute(
        "CREATE TABLE t AS SELECT ['[7, 8]'::JSON] AS jsons, '[[5, 6]]'::JSON AS j"
    )

    result = session.table("t").select(
        F.col("jsons")[0][1],
        F.transform("jsons", lambda v: v[1]),
        F.transform("jsons", lambda j: j[1]),
        F.filter("jsons", lambda v: v.isNotNull())[0][1],
        F.col("j")[0][1],
        # DuckDB returns a list for several paths.
        F.col("j")[F.array(F.lit("$[0][0]"), F.lit("$[0][1]"))][1],
    )

    assert_rows(session, result, [("8", ["8"], ["8"], "8", "6", "6")])


def test_index_of_variant(session):
    if duckdb.__version__ < "1.5":
        pytest.skip("Tables with VARIANT need DuckDB 1.5")
    session._conn.execute("CREATE TABLE t AS SELECT [3, 4]::VARIANT AS v")
    df = session.table("t")

    assert_rows(session, df.select(F.col("v")[1].cast("int")), [(4,)])
