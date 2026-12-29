import duckdb
import pytest

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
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


def test_struct_of_parameter_named_like_table(session):
    # The exported SQL reads the table itself, with the column that the query doesn't select.
    session._conn.execute("CREATE TABLE item AS SELECT [1, 2] AS a, 10 AS x")
    session.catalog.add_table("item")

    result = session.sql("SELECT a FROM item").select(
        F.transform("a", lambda x: F.struct(x.alias("f"))).alias("r"),
        F.transform("a", lambda item: F.struct(item.alias("f"))).alias("s"),
    )

    assert_rows(session, result, [([(1,), (2,)], [(1,), (2,)])])


@pytest.mark.parametrize(
    "parameters",
    [
        lambda x: x == F.col("x"),
        lambda v, x: v > F.col("x"),
        # SQL reads these names as something else.
        lambda null: null > 1,
        lambda case, i: i == 0,
    ],
)
def test_statement_refuses_parameter_that_sql_would_misread(session, parameters):
    session._conn.execute("CREATE TABLE t AS SELECT 1 AS x, [1, 2] AS a")
    df = session.table("t")
    where = F.size(F.filter("a", parameters)) == 1

    for statement in (lambda: df.delete(where), lambda: df.update({"x": 5}, where=where)):
        with pytest.raises(ValueError, match="Give the parameter another name"):
            statement().execute()

    assert session._conn.execute("SELECT * FROM t").fetchall() == [(1, [1, 2])]
