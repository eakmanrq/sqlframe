import datetime
import random

import duckdb
import pytest
from sqlglot import exp, parse_one
from sqlglot.dialects import Spark

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb.session import _millisecond_format, _truncate_str_to_unix


@pytest.mark.parametrize(
    "version, expected",
    [
        ("1.2.0", "SELECT LIST_TRANSFORM([1, 2, 3], x -> x * 2)"),
        ("2.0.0", "SELECT LIST_TRANSFORM([1, 2, 3], LAMBDA x : x * 2)"),
    ],
)
def test_lambda_syntax_matches_duckdb_version(monkeypatch, version, expected):
    monkeypatch.setattr(duckdb, "__version__", version)
    session = DuckDBSession.builder.getOrCreate()
    expression = parse_one("SELECT TRANSFORM(ARRAY(1, 2, 3), x -> x * 2)", read="spark")

    assert session._to_sql(expression, quote_identifiers=False) == expected


def _first_value(session, df, optimize):
    if optimize is None:
        return df.first()[0]
    return session._conn.execute(df.sql(dialect="duckdb", optimize=optimize)).fetchone()[0]


@pytest.mark.parametrize("optimize", [None, True, False])
def test_duckdb_format_with_spark_default(optimize):
    s = DuckDBSession()
    df = s.sql(
        "SELECT strftime(TIMESTAMP '2024-01-02 09:05:06.123456', '%Y-SSS')",
        dialect="duckdb",
    )
    assert _first_value(s, df, optimize) == "2024-SSS"


@pytest.mark.parametrize("optimize", [None, True, False])
def test_spark_format_with_duckdb_default(optimize):
    s = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    df = s.sql(
        "SELECT to_timestamp('2024-01-02 09:05:06.7', 'yyyy-MM-dd HH:mm:ss.SSS')",
        dialect="spark",
    )
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 3):
        with pytest.raises(ValueError, match="DuckDB 1.3"):
            _first_value(s, df, optimize)
    else:
        assert _first_value(s, df, optimize).microsecond == 700000


@pytest.mark.parametrize("optimize", [None, True, False])
def test_native_duckdb_milliseconds(optimize):
    s = DuckDBSession()
    df = s.sql("SELECT strptime('123', '%g')", dialect="duckdb")
    assert _first_value(s, df, optimize).microsecond == 123000


@pytest.mark.parametrize("source", ["spark", "duckdb"])
def test_millisecond_format_in_temp_view(source):
    default = "duckdb" if source == "spark" else "spark"
    session = DuckDBSession.builder.config("sqlframe.input.dialect", default).getOrCreate()
    timestamp = "TIMESTAMP '2024-05-04 12:31:05.456789'"
    if source == "spark":
        value = f"date_format({timestamp}, 'HHmmssSSS')"
        expected = "123105456"
    else:
        value = f"strftime({timestamp}, '%H:SSS/%g')"
        expected = "12:SSS/456"
    session.sql(f"SELECT {value} AS x", dialect=source).createOrReplaceTempView("v")
    assert session.sql("SELECT x FROM v").first() == (expected,)


@pytest.mark.parametrize("default", ["spark", "duckdb"])
def test_spark_projection_round_trip(default):
    session = DuckDBSession.builder.config("sqlframe.input.dialect", default).getOrCreate()
    columns = [
        ("to_unix_timestamp('2024-01-02','yyyy-MM-dd')", 1704153600),
        ("to_unix_timestamp('2024-01-02 00:00:00')", 1704153600),
        ("to_unix_timestamp('2024-01-02 09:05:06.123','yyyy-MM-dd HH:mm:ss.SSS')", 1704186306),
        (
            "to_unix_timestamp('2024-01-02 09:05:06.123456','yyyy-MM-dd HH:mm:ss.SSSSSS')",
            1704186306,
        ),
    ]
    rng = random.Random(791)
    projection = ["date_format(TIMESTAMP '2024-01-02 09:05:06.123456','ss.SSS')"]
    expected: list[object] = ["06.123"]
    for sql, epoch in rng.sample(columns, len(columns)):
        index = rng.randrange(len(projection) + 1)
        projection.insert(index, sql)
        expected.insert(index, epoch)
        df = session.sql("SELECT " + ", ".join(projection), dialect="spark")
        row = df.first()
        assert row is not None
        assert row == tuple(expected)
        assert type(row[index]) is type(expected[index])


def test_spark_lateral_view_with_milliseconds():
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 4):
        pytest.skip("WITH ORDINALITY requires DuckDB 1.4")
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    df = session.sql(
        "SELECT pos, x, date_format(ts,'ss.SSS') FROM "
        "(SELECT array(11,22) arr, TIMESTAMP '2024-01-02 09:05:06.123456' ts) a "
        "LATERAL VIEW posexplode(arr) t AS pos, x ORDER BY pos",
        dialect="spark",
    )
    assert df.collect() == [(0, 11, "06.123"), (1, 22, "06.123")]


def test_spark_formats_after_translation():
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    df = session.sql(
        "SELECT to_date('2024-01-02 09:05:06.123', 'yyyy-MM-dd HH:mm:ss.SSS'), "
        "date_format(TIMESTAMP '2024-01-02 09:05:06.123456', 'HHmmssSSS'), 'SSS'",
        dialect="spark",
    )
    assert df.first() == (datetime.date(2024, 1, 2), "090506123", "SSS")


@pytest.mark.parametrize("default", ["spark", "duckdb"])
@pytest.mark.parametrize("fraction", ["999", "999999"])
def test_spark_unix_timestamp_integer_seconds(default, fraction):
    session = DuckDBSession.builder.config("sqlframe.input.dialect", default).getOrCreate()
    args = f"'2024-01-02 09:05:06.{fraction}', 'yyyy-MM-dd HH:mm:ss.{'S' * len(fraction)}'"
    row = session.sql(
        f"SELECT unix_timestamp({args}), to_unix_timestamp({args}), "
        f"CAST(unix_timestamp({args}) AS BIGINT)",
        dialect="spark",
    ).first()
    assert row == (1704186306, 1704186306, 1704186306)
    assert all(type(value) is int for value in row)


@pytest.mark.parametrize("default,source", [("spark", "databricks"), ("databricks", "spark")])
def test_unix_timestamp_view_columns(default, source):
    session = DuckDBSession.builder.config("sqlframe.input.dialect", default).getOrCreate()
    timestamp = "2024-01-02 09:05:06.999"
    fmt = "'yyyy-MM-dd HH:mm:ss.SSS'"
    args = f"'{timestamp}', {fmt}"
    columns = [f"unix_timestamp({args})", f"to_unix_timestamp({args})"]
    values: list[object] = [1704186306, 1704186306]
    rng = random.Random(791)
    extra = [
        (f"unix_timestamp(NULL, {fmt})", None),
        ("unix_timestamp('2024-01-02', 'yyyy-MM-dd')", 1704153600),
    ]
    for step in range(len(extra) + 1):
        if step:
            sql, value = extra[step - 1]
            index = rng.randrange(len(columns) + 1)
            columns.insert(index, sql)
            values.insert(index, value)
        projection = [*columns, f"CAST(unix_timestamp({args}) AS BIGINT)"]
        names = [f"_col_{i}" for i in range(len(columns))] + [timestamp]
        df = session.sql("SELECT " + ", ".join(projection), dialect=source)
        assert df.columns == names
        assert df.first() == (*values, 1704186306)
        df.createOrReplaceTempView(f"epochs_{step}")
        view = session.sql(f"SELECT * FROM epochs_{step}")
        assert view.columns == names
        assert view.first() == (*values, 1704186306)


def test_native_duckdb_epoch_keeps_fraction():
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    assert session.sql("SELECT epoch(TIMESTAMP '2024-01-02 09:05:06.5')").first() == (1704186306.5,)
    assert session.sql("SELECT epoch(TIMESTAMP '1969-12-31 23:59:58.250')").first() == (-1.75,)


@pytest.mark.parametrize("default", ["mysql", "tsql"])
def test_format_sensitive_input(default):
    session = DuckDBSession.builder.config("sqlframe.input.dialect", default).getOrCreate()
    timestamp = "2024-01-02 09:05:06.123"
    error = None
    if default == "mysql":
        if "SSS" not in Spark.TIME_MAPPING or int(duckdb.__version__.split(".")[0]) >= 2:
            error = duckdb.InvalidInputException
        source = "spark"
        cases = [
            (
                f"to_timestamp('{timestamp}', 'yyyy-MM-dd HH:mm:ss.SSS')",
                datetime.datetime.fromisoformat(timestamp),
            ),
            (
                "to_timestamp('09:05:06.123', 'HH:mm:ss.SSS')",
                datetime.datetime(1900, 1, 1, 9, 5, 6, 123000),
            ),
            ("to_timestamp('2024-01-02', 'yyyy-MM-dd')", datetime.date(2024, 1, 2)),
        ]
    else:
        source = "duckdb"
        cases = [
            (f"strftime(TIMESTAMP '{timestamp}', '{fmt}')", expected)
            for fmt, expected in [("%H SSS", "09 SSS"), ("%Y-SSS", "2024-SSS"), ("%H:%M", "09:05")]
        ]
    rng = random.Random(791)
    projection = []
    for case in rng.sample(cases, len(cases)):
        projection.insert(rng.randrange(len(projection) + 1), case)
        sql = "SELECT " + ", ".join(expr for expr, _ in projection)
        if error and "SSS" in sql:
            with pytest.raises(error):
                session.sql(sql, dialect=source).first()
        else:
            assert session.sql(sql, dialect=source).first() == tuple(
                value for _, value in projection
            )


def test_hive_epoch_preserves_fraction():
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    df = session.sql(
        "SELECT unix_timestamp('2024-01-02 09:05:06.123000','yyyy-MM-dd HH:mm:ss.SSSSSS')",
        dialect="hive",
    )
    assert df.first() == (1704186306.123,)


def test_literal_format_with_preserved_bracket_offsets(monkeypatch):
    session = DuckDBSession()
    # Simulate SQLGlot versions where Spark needs SQLFrame's SSS mapping.
    mapping = session.input_dialect.TIME_MAPPING.copy()
    mapping.pop("SSS", None)
    monkeypatch.setattr(session.input_dialect, "TIME_MAPPING", mapping)
    df = session.sql(
        "SELECT strftime(TIMESTAMP '2024-01-02 09:05:06.123', '%Y-SSS'), [1][1]",
        dialect="duckdb",
    )
    assert df.first() == ("2024-SSS", 1)


def test_translated_milliseconds_require_duckdb_13(monkeypatch):
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    monkeypatch.setattr(duckdb, "__version__", "1.2.2")
    with pytest.raises(ValueError, match="DuckDB 1.3"):
        session.sql("SELECT to_timestamp('123', 'SSS')", dialect="spark").first()


def test_spark_output_keeps_unix_timestamp():
    session = DuckDBSession()
    sql = "SELECT UNIX_TIMESTAMP('2024-01-02', 'yyyy-MM-dd')"
    assert session._to_sql(parse_one(sql, read="spark"), dialect=session.input_dialect) == sql


@pytest.mark.parametrize("default", ["spark", "duckdb"])
def test_unix_timestamp_year_precision(default):
    session = DuckDBSession.builder.config("sqlframe.input.dialect", default).getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    cases = [
        (
            "from_unixtime(unix_timestamp('69-07-20 23:59:59.250000','yy-MM-dd HH:mm:ss.SSSSSS'),"
            "'yy-MM-dd HH:mm:ss')",
            "69-07-20 23:59:59",
        ),
        ("from_unixtime(unix_timestamp('09:05:59.123','HH:mm:ss.SSS'),'HH:mm:ss')", "09:05:59"),
        ("unix_timestamp('1969-12-31 23:59:58.250','yyyy-MM-dd HH:mm:ss.SSS')", -1),
        (
            "from_unixtime(unix_timestamp('03-04 09:05:59.123456','MM-dd HH:mm:ss.SSSSSS'),"
            "'MM-dd HH:mm:ss')",
            "03-04 09:05:59",
        ),
    ]
    rng = random.Random(1)
    projection = []
    for case in rng.sample(cases, len(cases)):
        projection.insert(rng.randrange(len(projection) + 1), case)
        sql = "SELECT " + ", ".join(expr for expr, _ in projection)
        assert session.sql(sql, dialect="spark").first() == tuple(value for _, value in projection)


def test_unix_timestamp_before_midnight():
    from sqlframe.duckdb import functions as F

    session = DuckDBSession()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    df = session.sql("SELECT '23:59:59.900' AS t, '69-07-20 23:59:59.250000' AS d")
    assert df.select(F.from_unixtime(F.unix_timestamp("t", "HH:mm:ss.SSS"), "HH:mm")).first() == (
        "23:59",
    )

    assert df.select(
        F.from_unixtime(F.unix_timestamp("d", "yy-MM-dd HH:mm:ss.SSSSSS"), "yy-MM-dd HH:mm:ss")
    ).first() == ("69-07-20 23:59:59",)


@pytest.fixture
def unix_timestamp_sum():
    session = DuckDBSession()
    session.createDataFrame(
        [("u1", "2024-01-02 09:05:06", "2024-01-02 09:06:06")], ["u", "a", "b"]
    ).createOrReplaceTempView("ev")
    return session.sql(
        "SELECT u, sum(unix_timestamp(b) - unix_timestamp(a)) AS secs FROM ev GROUP BY u"
    )


def test_unix_timestamp_sum_schema(unix_timestamp_sum):
    assert unix_timestamp_sum.schema.fields[1].simpleString() == "secs:bigint"
    assert unix_timestamp_sum.collect() == [("u1", 60)]


def test_unix_timestamp_sum_group_by(unix_timestamp_sum):
    assert unix_timestamp_sum.groupBy("u").sum().collect() == [("u1", 60)]


def test_bigint_sum_schema():
    df = DuckDBSession().sql("SELECT sum(CAST(1 AS BIGINT)) AS total")
    assert df.schema.simpleString() == "struct<total:bigint>"


def test_unix_timestamp_default_format():
    # The Spark parser inserts an explicit format, so construct the omitted-format node directly.
    node = exp.StrToUnix(this=exp.column("t"))
    assert isinstance(_truncate_str_to_unix(node).this, exp.Trunc)


def test_trino_input_keeps_duckdb_v2_parse_error(monkeypatch):
    # The installed engine still needs TRY() to reach the DuckDB v2 parse error.
    has_try = tuple(map(int, duckdb.__version__.split(".")[:2])) >= (1, 3)
    monkeypatch.setattr(duckdb, "__version__", "2.0.0")
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "trino").getOrCreate()
    sql = (
        "SELECT CAST(unix_timestamp('2024-01-02 09:05:06.999','yyyy-MM-dd HH:mm:ss.SSS') AS BIGINT)"
    )
    # Older SQLGlot may leave PARSE_DATETIME untranslated.
    error = duckdb.InvalidInputException if has_try else duckdb.CatalogException
    with pytest.raises(error if "SSS" in Spark.TIME_MAPPING else (error, duckdb.CatalogException)):
        session.sql(sql, dialect="spark").first()


def test_hive_input_preserves_pre_epoch_date():
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "hive").getOrCreate()
    sql = (
        "SELECT date_format(to_timestamp('1969-12-31 23:59:59.500',"
        "'yyyy-MM-dd HH:mm:ss.SSS'),'yyyy-MM-dd')"
    )
    if "SSS" not in Spark.TIME_MAPPING or duckdb.__version__.startswith("2."):
        with pytest.raises(duckdb.InvalidInputException):
            session.sql(sql, dialect="spark").first()
    else:
        assert session.sql(sql, dialect="spark").first() == ("1969-12-31",)


def test_mysql_source_keeps_literal_sss():
    session = DuckDBSession()
    sql = "SELECT DATE_FORMAT(TIMESTAMP '2024-01-02 09:05:06.123456','%Y SSS')"
    # Newer Spark parsers already consume SSS during SQLGlot translation.
    expected = "2024 SSS"
    if "SSS" in Spark.TIME_MAPPING:
        expected = "2024 123456_three" if duckdb.__version__.startswith("2.") else "2024 123"
    assert session.sql(sql, dialect="mysql").first() == (expected,)


@pytest.fixture(params=[False, True], ids=["native-first", "spark-first"])
def time_views(request):
    session = DuckDBSession()
    session.sql(
        "SELECT TIMESTAMP '2024-01-02 09:05:06.123' AS t, '2024 123' AS s, "
        "'2024-01-02 09:05:06.123000' AS stamp, "
        "'%Y-%m-%d %H:%M:%S.%f' AS fmt"
    ).createOrReplaceTempView("ev")

    def create(native, other, source="duckdb", wrapper="{}", second_source="spark"):
        views = [("va", native, source), ("vb", other, second_source)]
        if request.param:
            views.reverse()
        for name, value, dialect in views:
            query = wrapper.format(f"SELECT {value} AS x FROM ev")
            session.sql(query, dialect=dialect).createOrReplaceTempView(name)
        left, right = (view[0] for view in views)
        return session, session.sql(f"SELECT va.x, vb.x AS y FROM {left} CROSS JOIN {right}")

    return create


@pytest.fixture
def formatted_views(time_views):
    return time_views("strftime(t, '%Y-SSS')", "date_format(t, 'yyyy-SSS')")


def test_join_time_views(formatted_views):
    _, joined = formatted_views
    assert joined.collect() == [("2024-SSS", "2024-123")]


@pytest.mark.parametrize("optimize", [True, False])
def test_export_time_views(formatted_views, optimize):
    session, joined = formatted_views
    sql = joined.sql(dialect="duckdb", optimize=optimize)
    assert session._conn.execute(sql).fetchall() == [("2024-SSS", "2024-123")]


def test_union_time_views(formatted_views):
    session, _ = formatted_views
    a = session.table("va")
    b = session.table("vb")
    assert sorted(a.unionAll(b).collect()) == [("2024-123",), ("2024-SSS",)]


def test_hive_and_spark_time_views(time_views):
    value = "unix_timestamp('2024-01-02 09:05:06.123000', 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
    _, joined = time_views(value, value, "hive")
    row = joined.first()
    assert row == (1704186306.123, 1704186306)
    assert type(row[1]) is int


def test_parse_time_views(time_views):
    session, joined = time_views("strptime(s, '%Y SSS')", "to_timestamp(s, 'yyyy SSS')")
    with pytest.raises(duckdb.InvalidInputException, match="%Y SSS"):
        session.sql("SELECT x FROM va").collect()
    spark = session.sql("SELECT x FROM vb")
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 3):
        for df in (spark, joined):
            with pytest.raises(ValueError, match="DuckDB 1.3"):
                df.collect()
    else:
        assert spark.collect() == [(datetime.datetime(2024, 1, 1, microsecond=123000),)]
        with pytest.raises(duckdb.InvalidInputException, match="%Y SSS"):
            joined.collect()


def test_identical_time_views_share_cte(time_views):
    value = "date_format(t, 'yyyy-SSS')"
    _, joined = time_views(value, value, "spark")
    sql = parse_one(joined.sql(dialect="duckdb", optimize=False), read="duckdb")
    assert isinstance(sql, exp.Select)
    assert sum(cte.this.find(exp.TimeToStr) is not None for cte in sql.ctes) == 1
    assert joined.collect() == [("2024-123", "2024-123")]


def test_legacy_millisecond_format_only_maps_three_digits():
    assert _millisecond_format("SS/SSS/SSSS/%SSSS", True) == "SS/%f_three/SSSS/%S%f_three"


def test_native_unix_timestamp_is_not_truncated():
    node = exp.StrToUnix(this=exp.column("t"))
    node.set("sqlframe_native_time", True)
    assert _truncate_str_to_unix(node) is node


def test_time_format_position_affects_cte_hash():
    df = DuckDBSession().sql("SELECT 1")
    left = parse_one("SELECT 'SSS', 'SSS'")
    assert isinstance(left, exp.Select)
    right = left.copy()
    left.expressions[0].set("sqlframe_time_format", (False, False))
    right.expressions[1].set("sqlframe_time_format", (False, False))
    assert df._create_hash_from_expression(left) != df._create_hash_from_expression(right)


@pytest.mark.parametrize("optimize", [True, False])
@pytest.mark.parametrize("group_by", ["", " GROUP BY x"])
@pytest.mark.parametrize("source", ["hive", "duckdb"])
def test_export_nested_time_views(time_views, source, group_by, optimize):
    wrapper = "SELECT x FROM ({}) q" + group_by
    if source == "hive":
        native = spark = "unix_timestamp(stamp, 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
        expected = (1704186306.123, 1704186306)
    else:
        native = "strftime(t, '%Y-SSS')"
        spark = "date_format(t, 'yyyy-SSS')"
        expected = ("2024-SSS", "2024-123")
    session, joined = time_views(native, spark, source, wrapper)
    sql = joined.sql(dialect="duckdb", optimize=optimize)
    assert session._conn.execute(sql).fetchall() == [expected]


def test_identical_duckdb_views_share_cte(time_views):
    value = "strftime(t, '%Y-SSS')"
    _, joined = time_views(value, value, second_source="duckdb")
    sql = parse_one(joined.sql(dialect="duckdb", optimize=False), read="duckdb")
    assert isinstance(sql, exp.Select)
    assert sum(cte.this.find(exp.TimeToStr) is not None for cte in sql.ctes) == 1
    assert joined.collect() == [("2024-SSS", "2024-SSS")]


@pytest.mark.parametrize("pattern", ["fmt", "concat(fmt, '')"])
def test_dynamic_time_views(time_views, pattern):
    value = f"unix_timestamp(stamp, {pattern})"
    _, joined = time_views(value, value, "hive")
    # DuckDB requires a constant STRPTIME format, so inspect the two projections.
    sql = parse_one(joined.sql(dialect="duckdb"), read="duckdb")
    assert isinstance(sql, exp.Select)
    hive, spark = sql.expressions
    assert hive.find(exp.StrToTime) is not None
    assert hive.find(exp.Floor) is None
    assert spark.find(exp.StrToTime) is not None
    assert spark.find(exp.Floor) is not None


def test_concat_time_views(time_views):
    # Split the directives so the format stays dynamic during dialect translation.
    value = "unix_timestamp(stamp, concat('%', 'Y-%', 'm-%', 'd %', 'H:%', 'M:%', 'S.%', 'f'))"
    session, joined = time_views(value, value, "hive")
    for optimize in (False, True):
        sql = joined.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(1704186306.123, 1704186306)]


@pytest.mark.parametrize(
    "value, expected",
    [
        ("date_format(t, 'yyyy-MM')", "2024-01"),
        ("unix_timestamp(s, 'yyyy-MM-dd HH:mm:ss')", 1704186306),
        ("to_timestamp(s, 'yyyy-MM-dd HH:mm:ss')", datetime.datetime(2024, 1, 2, 9, 5, 6)),
    ],
)
@pytest.mark.parametrize("reverse", [False, True])
def test_export_shared_derived_alias(value, expected, reverse):
    sources = ["spark", "hive"]
    if reverse:
        sources.reverse()
    session, joined = _derived_views("q", [(value, source) for source in sources])
    assert session._conn.execute(joined.sql(dialect="duckdb")).fetchall() == [(expected, expected)]


@pytest.mark.parametrize("alias", ["q", "`Mixed Case`"])
@pytest.mark.parametrize("quote_identifiers", [True, False])
def test_export_shared_derived_alias_spark(alias, quote_identifiers):
    session, joined = _derived_views(alias, [("year(t)", "spark"), ("month(t)", "spark")])
    sql = joined.sql(dialect="duckdb", quote_identifiers=quote_identifiers)
    assert session._conn.execute(sql).fetchall() == [(2024, 1)]


def _derived_views(alias, projections):
    session = DuckDBSession()
    session.sql(
        "SELECT TIMESTAMP '2024-01-02 09:05:06' AS t, '2024-01-02 09:05:06' AS s"
    ).createOrReplaceTempView("ev")
    for name, (value, dialect) in zip(("a", "b"), projections):
        query = f"SELECT {value} AS x FROM (SELECT * FROM ev WHERE t IS NOT NULL) {alias}"
        session.sql(query, dialect=dialect).createOrReplaceTempView(name)
    return session, session.sql("SELECT a.x AS x, b.x AS y FROM a CROSS JOIN b")
