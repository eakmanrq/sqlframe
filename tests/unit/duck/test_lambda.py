import duckdb
import pytest

from sqlframe.base.mixins.table_mixins import MergeSupportMixin
from sqlframe.base.table import WhenMatched
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from sqlframe.duckdb.table import DuckDBTable
from tests.lambda_cases import CASES, Functions, assert_rows


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.mark.parametrize("build, expected", CASES)
def test_lambda_parameter_names(request, session, build, expected):
    assert_rows(session, build(session, Functions(session, request)), expected)


def test_initcap_on_table_with_lambda_parameter_names(session):
    # DuckDB's initcap is written with lambdas
    df = session.createDataFrame([("ab cd", "w", "x", "y")], ["a", "w", "x", "y"])

    assert_rows(session, df.select(F.initcap("a").alias("r")), [("Ab Cd",)])


def test_aggregate_next_to_array_index(session):
    df = session.createDataFrame([(10, 20, [1, 2])], ["x", "y", "a"])

    result = df.select(F.aggregate("a", F.lit(0), lambda x, y: x + y).alias("r"), F.col("a")[0])

    assert_rows(session, result, [(3, 1)])


def test_update_with_lambda(session):
    session._conn.execute("CREATE TABLE t AS SELECT 1 AS id, 10 AS x, [1, 2] AS a")
    df = session.table("t")

    df.update({"x": df.x + F.size(F.filter(df.a, lambda x: x < df.x))}).execute()

    assert session._conn.execute("SELECT * FROM t").fetchall() == [(1, 12, [1, 2])]


def test_delete_with_lambda_parameter_named_like_table(session):
    session._conn.execute("CREATE TABLE item AS SELECT 5 AS price, [{'price': 1}] AS items")
    df = session.table("item")

    delete = df.delete(F.size(F.filter(df.items, lambda item: item["price"] < df.price)) == 1)

    # Spark would read `item.price` as the field of a parameter called `item`.
    assert "item_1 -> item_1['price'] < item.price" in delete.expression.sql(dialect="spark")


@pytest.mark.parametrize(
    "column, value, expected",
    [
        ("a", lambda df, a: F.transform(a, lambda x: x + df.x), (1, 10, [17, 18])),
        # The parameters are also the aliases of the joined DataFrames.
        ("x", lambda df, a: F.aggregate(a, F.lit(0), lambda p, q: p * 10 + q), (1, 78, [1, 2])),
    ],
)
def test_merge_with_lambda(session, monkeypatch, column, value, expected):
    if duckdb.__version__ < "1.4":
        pytest.skip("MERGE needs DuckDB 1.4")

    class MergeTable(MergeSupportMixin, DuckDBTable):
        _merge_supported_clauses = [WhenMatched]
        _merge_support_star = True

    monkeypatch.setattr(DuckDBSession, "_table", MergeTable)
    session._conn.execute("CREATE TABLE t AS SELECT 1 AS id, 10 AS x, [1, 2] AS a")
    p = session.createDataFrame([(1, 100, [7, 8])], ["id", "x", "a"]).alias("p")
    q = session.createDataFrame([(1,)], ["id"]).alias("q")
    df, source = session.table("t"), p.join(q, "id")

    clause = WhenMatched().update({column: value(df, source.a)})
    df.merge(source, df.id == source.id, [clause]).execute()

    assert session._conn.execute("SELECT * FROM t").fetchall() == [expected]
