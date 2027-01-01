"""Spark-compatible ``xxhash64`` on DuckDB (Python UDF ``SQLFRAME_SPARK_XXHASH64``).

Reference values are results of Apache Spark 4.3.0 ``SELECT xxhash64(...)`` for the equivalent
Spark types (TIMESTAMP -> TIMESTAMP_NTZ, TIMESTAMPTZ -> TIMESTAMP, BLOB -> BINARY). The XXH64
vectors come from the xxHash specification.
"""

import duckdb
import pytest

from sqlframe.base.util import spark_xxhash64, xxh64
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from sqlframe.standalone import StandaloneSession

pytest_plugins = ["tests.integration.fixtures"]
pytestmark = [pytest.mark.duckdb, pytest.mark.local]


def _duckdb_table(session: DuckDBSession, select: str):
    """Create the input with native DuckDB SQL; ``session.sql`` parses Spark SQL."""
    session._conn.execute(f"CREATE OR REPLACE TABLE xxhash64_input AS {select}")
    return session.table("xxhash64_input")


@pytest.mark.parametrize(
    ("data", "seed", "expected"),
    [
        (b"", 0, 0xEF46DB3751D8E999),
        (b"a", 0, 0xD24EC4F1A98C6E5B),
        (b"abc", 0, 0x44BC2CF5AD770999),
    ],
)
def test_xxh64_reference_vectors(data, seed, expected):
    assert xxh64(data, seed) == expected


# (DuckDB SQL expression, Spark 4.3.0 xxhash64 of the same value)
SPARK_REFERENCE = [
    ("'ABC'", 4105715581806190027),
    ("''", -7444071767201028348),
    ("'ünïcödé ✓'", -1501201646744835265),
    ("repeat('0123456789', 30)", 5171422011213638531),
    ("true", -6698625589789238999),
    ("false", 3614696996920510707),
    ("(-7)::TINYINT", 4987848727247274714),
    ("(-300)::SMALLINT", 2895908635257747121),
    ("42", -387659249110444264),
    ("(-2147483648)::INTEGER", 2073849959933241805),
    ("42::BIGINT", -6876166290308861218),
    ("9223372036854775807::BIGINT", -3246596055638297850),
    ("1.5::FLOAT", 6163473420726370430),
    ("'-0.0'::FLOAT", 3614696996920510707),
    ("'NaN'::FLOAT", 2692338816207849720),
    ("3.25::DOUBLE", -8073554725560254556),
    ("'-0.0'::DOUBLE", -5252525462095825812),
    ("'NaN'::DOUBLE", -3127944061524951246),
    ("1.5::DECIMAL(4,2)", -6873856301616164681),
    ("(-123.45)::DECIMAL(18,2)", -4814648695243699264),
    ("12345678901234567890.12::DECIMAL(38,2)", 4252983850546716758),
    ("(-1)::DECIMAL(20,0)", -4006032525457443936),
    ("128::DECIMAL(20,0)", 6715097930120473301),
    ("(-129)::DECIMAL(25,0)", -6459515886037897956),
    ("0::DECIMAL(30,5)", -8959994473701255385),
    ("DATE '2024-01-02'", 2483697508354006915),
    ("DATE '1960-05-06'", 6960700467900069263),
    ("TIMESTAMP '2024-01-02 03:04:05.123456'", 7477591773727259658),
    ("TIMESTAMP_NS '2024-01-02 03:04:05.123456'", 7477591773727259658),
    ("TIMESTAMP_NS '2024-01-01 00:00:00.0000005'", 3859582417520161651),
    ("TIMESTAMP '1960-01-01'", -9221344757539345515),
    ("TIMESTAMPTZ '2024-01-02 03:04:05.123456+00'", 7477591773727259658),
    ("'\\xDE\\xAD\\xBE\\xEF\\x01'::BLOB", 930631726830336120),
    ("'\\xFF'::BLOB", -4006032525457443936),
]


@pytest.mark.parametrize(("sql_value", "expected"), SPARK_REFERENCE)
def test_xxhash64_matches_spark(duckdb_session: DuckDBSession, sql_value, expected):
    df = _duckdb_table(duckdb_session, f"SELECT {sql_value} AS c")

    assert df.select(F.xxhash64("c")).collect()[0][0] == expected


def test_xxhash64_registers_when_soundex_already_exists():
    with duckdb.connect() as conn:
        conn.create_function("SOUNDEX", lambda value: "existing", return_type="VARCHAR")

        session = DuckDBSession(conn=conn)
        df = session.createDataFrame([("ABC",)], ["c"])

        assert conn.execute("SELECT SOUNDEX('Robert')").fetchone() == ("existing",)
        assert df.select(F.xxhash64("c")).collect()[0][0] == 4105715581806190027


def test_xxhash64_registers_when_connection_is_reused():
    with duckdb.connect() as conn:
        DuckDBSession(conn=conn)
        StandaloneSession()  # replaces the singleton, so the next session registers UDFs again

        session = DuckDBSession(conn=conn)
        df = session.createDataFrame([("ABC",)], ["c"])

        assert df.select(F.xxhash64("c")).collect()[0][0] == 4105715581806190027


def test_xxhash64_multiple_columns(duckdb_session: DuckDBSession):
    df = _duckdb_table(
        duckdb_session, "SELECT 'a' AS c1, 1 AS c2, 2.5::DOUBLE AS c3, DATE '2024-01-02' AS c4"
    )

    result = df.select(F.xxhash64("c1", "c2", df.c3, F.col("c4")).alias("h")).collect()

    assert result[0]["h"] == 2355106147311840108


def test_xxhash64_string_columns(duckdb_session: DuckDBSession):
    df = duckdb_session.createDataFrame([("ABC", "DEF")], ["c1", "c2"])

    result = df.select(F.xxhash64("c1"), F.xxhash64("c1", "c2")).collect()

    assert result[0][0] == 4105715581806190027
    assert result[0][1] == 3233247871021311208
    assert df.select(F.xxhash64("c1")).columns == ["xxhash64__c1__"]


def test_xxhash64_skips_nulls(duckdb_session: DuckDBSession):
    df = duckdb_session.createDataFrame([("a", None), (None, None)], "c1 string, c2 int")

    result = df.select(
        F.xxhash64("c1", "c2").alias("both"), F.xxhash64("c1").alias("c1_only")
    ).collect()

    assert result[0]["both"] == result[0]["c1_only"] == -8582455328737087284
    # Spark returns the seed (42) if every value is NULL
    assert result[1]["both"] == 42


def test_xxhash64_timestamp_with_time_zone_is_independent_of_session_time_zone(
    duckdb_session: DuckDBSession,
):
    duckdb_session.conf.set("spark.sql.session.timeZone", "America/St_Johns")
    df = _duckdb_table(duckdb_session, "SELECT TIMESTAMPTZ '2024-01-02 03:04:05.123456+00' AS c")

    assert df.select(F.xxhash64("c")).collect()[0][0] == 7477591773727259658


@pytest.mark.parametrize(("sql_value", "expected"), SPARK_REFERENCE)
def test_xxhash64_sql_matches_spark(duckdb_session: DuckDBSession, sql_value, expected):
    _duckdb_table(duckdb_session, f"SELECT {sql_value} AS c")

    assert duckdb_session.sql("SELECT xxhash64(c) FROM xxhash64_input").collect()[0][0] == expected


def test_xxhash64_expr_timestamp_with_time_zone_is_independent_of_session_time_zone(
    duckdb_session: DuckDBSession,
):
    duckdb_session.conf.set("spark.sql.session.timeZone", "America/St_Johns")
    df = _duckdb_table(duckdb_session, "SELECT TIMESTAMPTZ '2024-01-02 03:04:05.123456+00' AS c")

    assert df.select(F.expr("xxhash64(c)")).collect()[0][0] == 7477591773727259658


def test_xxhash64_enum(duckdb_session: DuckDBSession):
    duckdb_session._conn.execute("CREATE TYPE sqlframe_mood AS ENUM ('happy', 'sad')")
    df = _duckdb_table(duckdb_session, "SELECT 'happy'::sqlframe_mood AS c, 'happy' AS s")

    result = df.select(F.xxhash64("c"), F.xxhash64("s")).collect()

    assert result[0][0] == result[0][1] == 3044319753066043397


@pytest.mark.parametrize(
    "sql_value",
    [
        "[1, 2]",
        "{'x': 1}",
        "MAP {'a': 1}",
        "1::UINTEGER",
        "['happy']::ENUM('happy', 'sad')[]",
    ],
)
def test_xxhash64_unsupported_type(duckdb_session: DuckDBSession, sql_value):
    df = _duckdb_table(duckdb_session, f"SELECT {sql_value} AS c")

    with pytest.raises(duckdb.InvalidInputException, match="xxhash64 cannot hash values of type"):
        df.select(F.xxhash64("c")).collect()


def test_spark_xxhash64_rejects_fixed_size_enum_array(duckdb_session: DuckDBSession):
    # Not reachable via the DataFrame API: sqlglot cannot parse the catalog type of ENUM arrays.
    type_name, value = duckdb_session._conn.execute(
        "SELECT typeof(c), CAST(c AS VARCHAR) FROM (SELECT ['happy']::ENUM('happy', 'sad')[1] AS c)"
    ).fetchone()

    assert type_name.startswith("ENUM(") and type_name.endswith("[1]")
    with pytest.raises(TypeError, match="xxhash64 cannot hash values of type"):
        spark_xxhash64([{"t": type_name, "v": value}])


@pytest.mark.parametrize("time_zone", ["UTC", "Europe/Amsterdam", "Asia/Kolkata"])
@pytest.mark.parametrize(
    "sql_value",
    [
        "TIMESTAMP '1970-01-01 00:00:00'",
        "TIMESTAMP '0001-01-01 00:00:00'",
        "make_timestamp(-43, 3, 15, 12, 0, 0.5)",  # 0044-03-15 (BC)
        # Europe/Amsterdam used local mean time (+00:17:30) here; DuckDB prints "+00:17"
        "TIMESTAMPTZ '1850-01-01 00:00:00+00'",
        "TIMESTAMPTZ '2024-07-01 12:34:56.789+02'",
    ],
)
def test_xxhash64_timestamps_hash_epoch_micros(duckdb_session: DuckDBSession, time_zone, sql_value):
    """Spark hashes timestamps as microseconds since the epoch; compare with DuckDB's epoch_us."""
    duckdb_session.conf.set("spark.sql.session.timeZone", time_zone)
    # TIMESTAMP is hashed by its wall-clock value (Spark's TIMESTAMP_NTZ), TIMESTAMPTZ by the
    # instant.
    epoch = "epoch_us(c)" if "TIMESTAMPTZ" in sql_value else "epoch_us(c::TIMESTAMP)"
    df = _duckdb_table(duckdb_session, f"SELECT {sql_value} AS c, {epoch} AS us")

    row = df.select(F.xxhash64("c").alias("c"), F.xxhash64("us").alias("us")).collect()[0]

    assert row["c"] == row["us"]


@pytest.mark.parametrize(
    ("ns_value", "micros_value"),
    [
        ("1970-01-01 00:00:00.0000005", "1970-01-01 00:00:00"),
        ("2024-01-01 00:00:00.0000009", "2024-01-01 00:00:00"),
        ("1969-12-31 23:59:59.9999995", "1969-12-31 23:59:59.999999"),
    ],
)
def test_xxhash64_timestamp_ns_truncates_like_spark(
    duckdb_session: DuckDBSession, ns_value, micros_value
):
    """Spark discards digits beyond microseconds; DuckDB's cast to TIMESTAMP would round."""
    df = _duckdb_table(
        duckdb_session, f"SELECT TIMESTAMP_NS '{ns_value}' AS c, TIMESTAMP '{micros_value}' AS us"
    )

    row = df.select(F.xxhash64("c").alias("c"), F.xxhash64("us").alias("us")).collect()[0]

    assert row["c"] == row["us"]
