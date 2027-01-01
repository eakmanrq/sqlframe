from __future__ import annotations

import importlib
import random
import re
import string
import struct
import typing as t
import unicodedata

from more_itertools import partition
from sqlglot import expressions as exp
from sqlglot import parse_one, to_table
from sqlglot.dialects import DuckDB
from sqlglot.dialects.dialect import Dialect, DialectType
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify_columns import (
    quote_identifiers as quote_identifiers_func,
)
from sqlglot.schema import ensure_column_mapping as sqlglot_ensure_column_mapping

if t.TYPE_CHECKING:
    from pandas.core.frame import DataFrame as PandasDataFrame
    from pyspark.sql.dataframe import SparkSession as PySparkSession

    from sqlframe.base import types
    from sqlframe.base._typing import (
        ColumnOrLiteral,
        OptionalPrimitiveType,
        SchemaInput,
    )
    from sqlframe.base.column import Column
    from sqlframe.base.session import _BaseSession
    from sqlframe.base.types import StructType


class classproperty:
    """Descriptor that behaves like @property but for class-level access."""

    def __init__(self, func: t.Callable) -> None:
        self.func = func

    def __get__(self, obj: t.Any, cls: t.Optional[type] = None) -> t.Any:
        if cls is None:
            cls = type(obj)
        return self.func(cls)


def decoded_str(value: t.Union[str, bytes]) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


def schema_(
    db: exp.Identifier | str,
    catalog: t.Optional[exp.Identifier | str] = None,
    quoted: t.Optional[bool] = None,
) -> exp.Table:
    """Build a Schema.

    Args:
        db: Database name.
        catalog: Catalog name.
        quoted: Whether to force quotes on the schema's identifiers.

    Returns:
        The new Schema instance.
    """
    return exp.Table(
        this=None,
        db=exp.to_identifier(db, quoted=quoted) if db else None,
        catalog=exp.to_identifier(catalog, quoted=quoted) if catalog else None,
    )


def to_schema(
    sql_path: t.Union[str, exp.Table], dialect: t.Optional[DialectType] = None
) -> exp.Table:
    if isinstance(sql_path, exp.Table) and sql_path.this is None:
        return sql_path
    table = exp.to_table(
        sql_path.copy() if isinstance(sql_path, exp.Table) else sql_path, dialect=dialect
    )
    table.set("catalog", table.args.get("db"))
    table.set("db", table.args.get("this"))
    table.set("this", None)
    return table


def get_column_mapping_from_schema_input(
    schema: SchemaInput, dialect: DialectType = None
) -> t.Dict[str, t.Optional[exp.DataType]]:
    from sqlframe.base import types

    if isinstance(schema, dict):
        value = schema
    elif isinstance(schema, str):
        col_name_type_strs = [x.strip() for x in schema.split(",")]
        if len(col_name_type_strs) == 1 and len(col_name_type_strs[0].split(" ")) == 1:
            value = {"value": col_name_type_strs[0].strip()}
        elif schema.startswith("struct<") and schema.endswith(">"):
            value = {
                name_type_str.split(":")[0].strip(): name_type_str.split(":")[1].strip()
                for name_type_str in schema[7:-1].split(",")
            }
        else:
            value = {
                name_type_str.split(" ")[0].strip(): name_type_str.split(" ")[1].strip()
                for name_type_str in col_name_type_strs
            }
    elif isinstance(schema, types.StructType):
        value = {struct_field.name: struct_field.dataType.simpleString() for struct_field in schema}
    else:
        value = {x.strip(): None for x in schema}
    return {
        str(k): exp.DataType.build(t.cast(str, v), dialect=dialect) if v is not None else v
        for k, v in value.items()
    }


def get_tables_from_expression_with_join(expression: exp.Select) -> t.List[exp.Table]:
    if not expression.args.get("joins"):
        return []

    left_table = expression.args["from_"].this
    other_tables = [join.this for join in expression.args["joins"]]
    return [left_table] + other_tables


def to_csv(options: t.Dict[str, OptionalPrimitiveType], equality_char: str = "=") -> str:
    results = []
    for k, v in (options or {}).items():
        if v is None:
            continue
        v = f"'{v}'" if isinstance(v, str) else v
        results.append(f"{k}{equality_char}{v}")
    return ", ".join(results)


def ensure_column_mapping(schema: t.Union[str, StructType]) -> t.Dict:
    if isinstance(schema, str):
        col_name_type_strs = [x.strip() for x in schema.split(",")]
        schema = {  # type: ignore
            name_type_str.split(" ")[0].strip(): name_type_str.split(" ")[1].strip()
            for name_type_str in col_name_type_strs
        }
    # TODO: Make a protocol with a `simpleString` attribute as what it looks for instead of the actual
    # `StructType` object.
    elif hasattr(schema, "simpleString"):
        return {struct_field.name: struct_field.dataType.simpleString() for struct_field in schema}
    return sqlglot_ensure_column_mapping(schema)  # type: ignore


# SO: https://stackoverflow.com/questions/37513355/converting-pandas-dataframe-into-spark-dataframe-error
def get_equivalent_spark_type(pandas_type) -> types.DataType:
    """
    This method will retrieve the corresponding spark type given a pandas
    type.

    Args:
        pandas_type (str): pandas data type

    Returns:
        spark data type
    """
    from sqlframe.base import types

    type_map = {
        "datetime64[ns]": types.TimestampType(),
        "int64": types.LongType(),
        "int32": types.IntegerType(),
        "float64": types.DoubleType(),
        "float32": types.FloatType(),
    }
    return type_map.get(str(pandas_type).lower(), types.StringType())


def pandas_to_spark_schema(pandas_df: PandasDataFrame) -> types.StructType:
    """
    This method will return a spark dataframe schema given a pandas dataframe.

    Args:
        pandas_df (pandas.core.frame.DataFrame): pandas DataFrame

    Returns:
        equivalent spark DataFrame schema
    """
    from sqlframe.base import types

    columns = list(
        [
            x.replace("?column?", f"unknown_column_{i}").replace("NULL", f"unknown_column_{i}")
            for i, x in enumerate(pandas_df.columns)
        ]
    )
    d_types = list(pandas_df.dtypes)
    p_schema = types.StructType(
        [
            types.StructField(column, get_equivalent_spark_type(pandas_type))
            for column, pandas_type in zip(columns, d_types)
        ]
    )
    return p_schema


def dialect_to_string(dialect: Dialect) -> str:
    mapping = {v: k for k, v in Dialect._classes.items()}
    return mapping[type(dialect)]


def get_func_from_session(
    name: str,
    session: t.Optional[t.Union[_BaseSession, PySparkSession]] = None,
    fallback: bool = True,
) -> t.Callable:
    from sqlframe.base.session import _BaseSession

    session = session if session else _BaseSession()

    if isinstance(session, _BaseSession):
        dialect_str = dialect_to_string(session.execution_dialect)
        import_path = f"sqlframe.{dialect_str}.functions"
    else:
        import_path = "pyspark.sql.functions"
    try:
        func = getattr(importlib.import_module(import_path), name)
    except AttributeError as e:
        if not fallback:
            raise e
        func = getattr(importlib.import_module("sqlframe.base.functions"), name)
        if session.execution_dialect in func.unsupported_engines:  # type: ignore
            raise NotImplementedError(
                f"{name} is not supported by the engine: {session.execution_dialect}"  # type: ignore
            )
    return func


def soundex(s):
    if not s:
        return ""

    s = unicodedata.normalize("NFKD", s)
    s = s.upper()

    replacements = (
        ("BFPV", "1"),
        ("CGJKQSXZ", "2"),
        ("DT", "3"),
        ("L", "4"),
        ("MN", "5"),
        ("R", "6"),
    )
    result = [s[0]]
    count = 1

    # find would-be replacement for first character
    for lset, sub in replacements:
        if s[0] in lset:
            last = sub
            break
    else:
        last = None

    for letter in s[1:]:
        for lset, sub in replacements:
            if letter in lset:
                if sub != last:
                    result.append(sub)
                    count += 1
                last = sub
                break
        else:
            if letter != "H" and letter != "W":
                # leave last alone if middle letter is H or W
                last = None
        if count == 4:
            break

    result += "0" * (4 - count)
    return "".join(result)


_XXH64_MASK = (1 << 64) - 1
_XXH64_P1 = 0x9E3779B185EBCA87
_XXH64_P2 = 0xC2B2AE3D27D4EB4F
_XXH64_P3 = 0x165667B19E3779F9
_XXH64_P4 = 0x85EBCA77C2B2AE63
_XXH64_P5 = 0x27D4EB2F165667C5


def _xxh64_rotl(x: int, r: int) -> int:
    return ((x << r) | (x >> (64 - r))) & _XXH64_MASK


def _xxh64_round(acc: int, lane: int) -> int:
    return (_xxh64_rotl((acc + lane * _XXH64_P2) & _XXH64_MASK, 31) * _XXH64_P1) & _XXH64_MASK


def xxh64(data: bytes, seed: int = 0) -> int:
    """Unsigned 64-bit XXH64 hash of ``data``.

    Pure Python implementation of the reference algorithm from the xxHash specification
    (https://github.com/Cyan4973/xxHash/blob/dev/doc/xxhash_spec.md).
    """
    m = _XXH64_MASK
    seed &= m
    n, i = len(data), 0
    if n >= 32:
        v = [
            (seed + _XXH64_P1 + _XXH64_P2) & m,
            (seed + _XXH64_P2) & m,
            seed,
            (seed - _XXH64_P1) & m,
        ]
        while i + 32 <= n:
            for k in range(4):
                v[k] = _xxh64_round(v[k], int.from_bytes(data[i + 8 * k : i + 8 * k + 8], "little"))
            i += 32
        h = (
            _xxh64_rotl(v[0], 1)
            + _xxh64_rotl(v[1], 7)
            + _xxh64_rotl(v[2], 12)
            + _xxh64_rotl(v[3], 18)
        ) & m
        for lane in v:
            h = ((h ^ _xxh64_round(0, lane)) * _XXH64_P1 + _XXH64_P4) & m
    else:
        h = (seed + _XXH64_P5) & m
    h = (h + n) & m
    while i + 8 <= n:
        k1 = _xxh64_round(0, int.from_bytes(data[i : i + 8], "little"))
        h = ((_xxh64_rotl(h ^ k1, 27) * _XXH64_P1) + _XXH64_P4) & m
        i += 8
    if i + 4 <= n:
        k1 = (int.from_bytes(data[i : i + 4], "little") * _XXH64_P1) & m
        h = ((_xxh64_rotl(h ^ k1, 23) * _XXH64_P2) + _XXH64_P3) & m
        i += 4
    while i < n:
        h = (_xxh64_rotl(h ^ ((data[i] * _XXH64_P5) & m), 11) * _XXH64_P1) & m
        i += 1
    h ^= h >> 33
    h = (h * _XXH64_P2) & m
    h ^= h >> 29
    h = (h * _XXH64_P3) & m
    return h ^ (h >> 32)


_SPARK_HASH_SEED = 42
_SPARK_INT_TYPES = {"BOOLEAN", "TINYINT", "SMALLINT", "INTEGER"}
_SPARK_TIMESTAMP_TYPES = {
    "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMP_S",
    "TIMESTAMP_MS",
    "TIMESTAMP_NS",
}
_SPARK_HASH_SUPPORTED_TYPES = (
    "BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, DECIMAL, DATE, TIMESTAMP, "
    "TIMESTAMP WITH TIME ZONE, VARCHAR, ENUM and BLOB"
)
_DUCKDB_DECIMAL_TYPE = re.compile(r"DECIMAL\((\d+),\s*(\d+)\)")
_DUCKDB_DATE = re.compile(r"(\d+)-(\d\d)-(\d\d)( \(BC\))?")
_DUCKDB_TIMESTAMP = re.compile(
    r"(\d+)-(\d\d)-(\d\d)( \(BC\))? (\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?"
    r"(?:([+-])(\d\d)(?::(\d\d))?(?::(\d\d))?)?"
)
_DUCKDB_BLOB_ESCAPE = re.compile(rb"\\x([0-9A-Fa-f]{2})")


def _days_from_civil(year: int, month: int, day: int) -> int:
    """Days since 1970-01-01 in the proleptic Gregorian calendar (also for years <= 0)."""
    year -= month <= 2
    era = year // 400
    yoe = year - era * 400
    doy = (153 * (month + (-3 if month > 2 else 9)) + 2) // 5 + day - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


def _duckdb_year(year: str, bc: t.Optional[str]) -> int:
    # DuckDB writes year 0 as "0001 (BC)", year -1 as "0002 (BC)", ...
    return 1 - int(year) if bc else int(year)


def _duckdb_date_to_days(value: str) -> int:
    match = _DUCKDB_DATE.fullmatch(value)
    if not match:
        raise ValueError(f"xxhash64 cannot hash the DATE value {value!r}")
    year, month, day, bc = match.groups()
    return _days_from_civil(_duckdb_year(year, bc), int(month), int(day))


def _duckdb_timestamp_to_micros(value: str, type_name: str) -> int:
    if type_name == "TIMESTAMP_NS" and "\x00" in value:
        # DuckDB 1.2.0 can render leading fractional zeros as NUL padding.
        value = re.sub(r"(?<=\.)\x00+", lambda match: "0" * len(match.group()), value)
    match = _DUCKDB_TIMESTAMP.fullmatch(value)
    if not match:
        raise ValueError(f"xxhash64 cannot hash the {type_name} value {value!r}")
    year, month, day, bc, hour, minute, second, fraction, sign, off_h, off_m, off_s = match.groups()
    seconds = (
        _days_from_civil(_duckdb_year(year, bc), int(month), int(day)) * 86400
        + int(hour) * 3600
        + int(minute) * 60
        + int(second)
    )
    if sign:
        offset = int(off_h) * 3600 + int(off_m or 0) * 60 + int(off_s or 0)
        seconds -= offset if sign == "+" else -offset
    nanos = seconds * 1_000_000_000 + int((fraction or "").ljust(9, "0"))
    # Spark timestamps have microsecond precision and Spark discards further fractional digits,
    # so floor (also before the epoch) instead of rounding like DuckDB's cast to TIMESTAMP.
    return nanos // 1000


def _spark_decimal_bytes(value: str, precision: int, scale: int) -> bytes:
    integer, _, fraction = value.partition(".")
    unscaled = int(integer + fraction.ljust(scale, "0"))
    if precision <= 18:
        # Spark hashes decimals that fit into a long as their unscaled long value.
        return struct.pack("<q", unscaled)
    # Wider decimals are hashed as the bytes of Java's BigInteger.toByteArray(): the minimal
    # big-endian two's complement representation of the unscaled value.
    bit_length = (unscaled if unscaled >= 0 else ~unscaled).bit_length()
    return unscaled.to_bytes(bit_length // 8 + 1, "big", signed=True)


def _spark_float_bits(value: str) -> int:
    number = float(value)
    if number != number:
        return 0x7FC00000  # Java's canonical float NaN
    # Spark folds -0.0 into 0.0 before hashing.
    return struct.unpack("<i", struct.pack("<f", number or 0.0))[0]


def _spark_double_bits(value: str) -> int:
    number = float(value)
    if number != number:
        return 0x7FF8000000000000  # Java's canonical double NaN
    return struct.unpack("<q", struct.pack("<d", number or 0.0))[0]


def _spark_hash_bytes(type_name: str, value: str) -> bytes:
    """Bytes that Spark's hash expressions feed into the hash function for one value.

    ``type_name`` is the DuckDB type (``typeof``) of the value and ``value`` its DuckDB string
    representation (``CAST(value AS VARCHAR)``). The encoding follows Apache Spark's
    ``HashExpression`` (sql/catalyst/.../expressions/hash.scala): integral types up to INT, DATE
    and BOOLEAN as a 4-byte little-endian int, BIGINT and TIMESTAMP (microseconds since the epoch)
    as an 8-byte little-endian long, floating point numbers by their IEEE 754 bits, strings as
    UTF-8 and binary values as is.
    """
    if type_name in _SPARK_INT_TYPES:
        if type_name == "BOOLEAN":
            number = 1 if value == "true" else 0
        else:
            number = int(value)
        return struct.pack("<i", number)
    if type_name == "BIGINT":
        return struct.pack("<q", int(value))
    if type_name == "FLOAT":
        return struct.pack("<i", _spark_float_bits(value))
    if type_name == "DOUBLE":
        return struct.pack("<q", _spark_double_bits(value))
    # Enum lists/arrays (ENUM(...)[] / ENUM(...)[N]) also start with "ENUM(".
    if type_name == "VARCHAR" or (type_name.startswith("ENUM(") and type_name.endswith(")")):
        return value.encode("utf-8")
    if type_name == "BLOB":
        # DuckDB writes non-printable bytes and backslashes as \xNN escapes.
        return _DUCKDB_BLOB_ESCAPE.sub(
            lambda m: bytes([int(m.group(1), 16)]), value.encode("utf-8")
        )
    if type_name == "DATE":
        return struct.pack("<i", _duckdb_date_to_days(value))
    if type_name in _SPARK_TIMESTAMP_TYPES:
        return struct.pack("<q", _duckdb_timestamp_to_micros(value, type_name))
    decimal_type = _DUCKDB_DECIMAL_TYPE.fullmatch(type_name)
    if decimal_type:
        precision, scale = (int(x) for x in decimal_type.groups())
        return _spark_decimal_bytes(value, precision, scale)
    raise TypeError(
        f"xxhash64 cannot hash values of type {type_name}. "
        f"Supported types are {_SPARK_HASH_SUPPORTED_TYPES}"
    )


def spark_xxhash64(values: t.Optional[t.Iterable[t.Optional[t.Mapping[str, t.Any]]]]) -> int:
    """Spark-compatible ``xxhash64`` of a list of ``{"t": type name, "v": string value}`` items.

    Follows Apache Spark's ``XxHash64`` expression: the arguments are hashed in order with XXH64,
    the first one with seed 42 and every further one with the hash of the previous argument as its
    seed. NULL values are skipped, so a call with only NULLs returns 42. The result is a signed
    64-bit integer.
    """
    seed = _SPARK_HASH_SEED
    for item in values or ():
        if item is None or item["v"] is None:
            continue
        seed = xxh64(_spark_hash_bytes(item["t"], item["v"]), seed)
    return seed - (1 << 64) if seed >= 1 << 63 else seed


def verify_pandas_installed():
    try:
        import pandas  # noqa
    except ImportError:
        raise ImportError(
            """Pandas is required for this functionality. `pip install "sqlframe[pandas]"` (also include your engine if needed) to install pandas."""
        )


def verify_openai_installed():
    try:
        import openai  # noqa
    except ImportError:
        raise ImportError(
            """OpenAI is required for this functionality. `pip install "sqlframe[openai]"` (also include your engine if needed) to install openai."""
        )


def quote_preserving_alias_or_name(col: t.Union[exp.Column, exp.Alias]) -> str:
    from sqlframe.base.session import _BaseSession

    if isinstance(col, exp.Alias):
        col = col.args["alias"]
    if isinstance(col, exp.Column):
        col = col.copy()
        col.set("table", None)
    if isinstance(col, (exp.Identifier, exp.Column)):
        return col.sql(dialect=_BaseSession().input_dialect)
    # We may get things like `Null()` expression or maybe literals so we just return the alias or name in those cases
    return col.alias_or_name


def sqlglot_to_spark(sqlglot_dtype: exp.DataType) -> types.DataType:
    from sqlframe.base import types

    primitive_mapping = {
        exp.DataType.Type.VARCHAR: types.VarcharType,
        exp.DataType.Type.CHAR: types.CharType,
        exp.DataType.Type.TEXT: types.StringType,
        exp.DataType.Type.BINARY: types.BinaryType,
        exp.DataType.Type.BOOLEAN: types.BooleanType,
        exp.DataType.Type.INT: types.IntegerType,
        exp.DataType.Type.BIGINT: types.LongType,
        exp.DataType.Type.SMALLINT: types.ShortType,
        exp.DataType.Type.TINYINT: types.ByteType,
        exp.DataType.Type.FLOAT: types.FloatType,
        exp.DataType.Type.DOUBLE: types.DoubleType,
        exp.DataType.Type.DECIMAL: types.DecimalType,
        exp.DataType.Type.DATETIME: types.TimestampType,
        exp.DataType.Type.TIMESTAMP: types.TimestampType,
        exp.DataType.Type.TIMESTAMPTZ: types.TimestampType,
        exp.DataType.Type.TIMESTAMPLTZ: types.TimestampType,
        exp.DataType.Type.TIMESTAMPNTZ: types.TimestampNTZType,
        exp.DataType.Type.DATE: types.DateType,
        exp.DataType.Type.JSON: types.StringType,
    }
    if sqlglot_dtype.this in primitive_mapping:
        pyspark_class = primitive_mapping[sqlglot_dtype.this]
        if issubclass(pyspark_class, types.DataTypeWithLength) and sqlglot_dtype.expressions:
            return pyspark_class(length=int(sqlglot_dtype.expressions[0].this.this))
        elif issubclass(pyspark_class, types.DecimalType) and sqlglot_dtype.expressions:
            return pyspark_class(
                precision=int(sqlglot_dtype.expressions[0].this.this),
                scale=int(sqlglot_dtype.expressions[1].this.this),
            )
        return pyspark_class()  # type: ignore[call-arg]
    if sqlglot_dtype.this == exp.DataType.Type.ARRAY:
        return types.ArrayType(sqlglot_to_spark(sqlglot_dtype.expressions[0]))
    elif sqlglot_dtype.this == exp.DataType.Type.MAP:
        return types.MapType(
            sqlglot_to_spark(sqlglot_dtype.expressions[0]),
            sqlglot_to_spark(sqlglot_dtype.expressions[1]),
        )
    elif sqlglot_dtype.this in (exp.DataType.Type.STRUCT, exp.DataType.Type.OBJECT):
        return types.StructType(
            [
                types.StructField(
                    name=field.this.alias_or_name,
                    dataType=sqlglot_to_spark(field.args["kind"]),
                )
                for field in sqlglot_dtype.expressions
            ]
        )
    raise NotImplementedError(f"Unsupported data type: {sqlglot_dtype}")


def spark_to_sqlglot(spark_dtype: types.DataType) -> exp.DataType:
    """
    Convert a Spark data type to a SQLGlot data type.

    This function is the opposite of sqlglot_to_spark.

    Args:
        spark_dtype: A Spark data type

    Returns:
        The equivalent SQLGlot data type
    """
    from sqlframe.base import types

    # Handle primitive types
    if isinstance(spark_dtype, types.StringType):
        return exp.DataType(this=exp.DataType.Type.TEXT)
    elif isinstance(spark_dtype, types.VarcharType):
        return exp.DataType(
            this=exp.DataType.Type.VARCHAR,
            expressions=[exp.DataTypeParam(this=exp.Literal.number(spark_dtype.length))],
        )
    elif isinstance(spark_dtype, types.CharType):
        return exp.DataType(
            this=exp.DataType.Type.CHAR,
            expressions=[exp.DataTypeParam(this=exp.Literal.number(spark_dtype.length))],
        )
    elif isinstance(spark_dtype, types.BinaryType):
        return exp.DataType(this=exp.DataType.Type.BINARY)
    elif isinstance(spark_dtype, types.BooleanType):
        return exp.DataType(this=exp.DataType.Type.BOOLEAN)
    elif isinstance(spark_dtype, types.IntegerType):
        return exp.DataType(this=exp.DataType.Type.INT)
    elif isinstance(spark_dtype, types.LongType):
        return exp.DataType(this=exp.DataType.Type.BIGINT)
    elif isinstance(spark_dtype, types.ShortType):
        return exp.DataType(this=exp.DataType.Type.SMALLINT)
    elif isinstance(spark_dtype, types.ByteType):
        return exp.DataType(this=exp.DataType.Type.TINYINT)
    elif isinstance(spark_dtype, types.FloatType):
        return exp.DataType(this=exp.DataType.Type.FLOAT)
    elif isinstance(spark_dtype, types.DoubleType):
        return exp.DataType(this=exp.DataType.Type.DOUBLE)
    elif isinstance(spark_dtype, types.DecimalType):
        if spark_dtype.precision is not None and spark_dtype.scale is not None:
            return exp.DataType(
                this=exp.DataType.Type.DECIMAL,
                expressions=[
                    exp.DataTypeParam(this=exp.Literal.number(spark_dtype.precision)),
                    exp.DataTypeParam(this=exp.Literal.number(spark_dtype.scale)),
                ],
            )
        return exp.DataType(this=exp.DataType.Type.DECIMAL)
    elif isinstance(spark_dtype, types.TimestampType):
        return exp.DataType(this=exp.DataType.Type.TIMESTAMP)
    elif isinstance(spark_dtype, types.TimestampNTZType):
        return exp.DataType(this=exp.DataType.Type.TIMESTAMPNTZ)
    elif isinstance(spark_dtype, types.DateType):
        return exp.DataType(this=exp.DataType.Type.DATE)

    # Handle complex types
    elif isinstance(spark_dtype, types.ArrayType):
        return exp.DataType(
            this=exp.DataType.Type.ARRAY, expressions=[spark_to_sqlglot(spark_dtype.elementType)]
        )
    elif isinstance(spark_dtype, types.MapType):
        return exp.DataType(
            this=exp.DataType.Type.MAP,
            expressions=[
                spark_to_sqlglot(spark_dtype.keyType),
                spark_to_sqlglot(spark_dtype.valueType),
            ],
        )
    elif isinstance(spark_dtype, types.StructType):
        return exp.DataType(
            this=exp.DataType.Type.STRUCT,
            expressions=[
                exp.ColumnDef(
                    this=exp.to_identifier(field.name), kind=spark_to_sqlglot(field.dataType)
                )
                for field in spark_dtype
            ],
        )

    raise NotImplementedError(f"Unsupported data type: {spark_dtype}")


def safe_parse_identifier(raw_name: str, dialect: DialectType = None) -> exp.Identifier:
    """Create an Identifier from a raw identifier name (e.g., from DB cursor description
    or information_schema). Unlike parse_identifier, this does not interpret single quotes
    as SQL string delimiters, preserving the original name. Always returns an exp.Identifier."""
    parsed = exp.parse_identifier(raw_name, dialect=dialect)
    if isinstance(parsed, exp.Identifier) and parsed.this == raw_name:
        return parsed
    return exp.to_identifier(raw_name, quoted=True)


def normalize_string(
    value: t.Union[str, exp.Expr],
    from_dialect: DialectType = None,
    to_dialect: DialectType = None,
    is_pattern: bool = False,
    is_schema: bool = False,
    is_table: bool = False,
    is_datatype: bool = False,
    is_column: bool = False,
    is_query: bool = False,
    to_string_literal: bool = False,
    quote_identifiers: bool = False,
    pretty: bool = False,
) -> str:
    from sqlframe.base.session import _BaseSession

    data_type_replacement_mapping = {
        DuckDB: {
            "TIMESTAMP_NS": "TIMESTAMP",
        }
    }

    session: _BaseSession = _BaseSession()

    str_to_dialect = {
        "input": session.input_dialect,
        "output": session.output_dialect,
        "execution": session.execution_dialect,
    }
    if not to_dialect:
        to_dialect = from_dialect
    from_dialect = str_to_dialect[from_dialect] if isinstance(from_dialect, str) else from_dialect
    to_dialect = str_to_dialect[to_dialect] if isinstance(to_dialect, str) else to_dialect
    if isinstance(value, str):
        assert from_dialect is not None
        if is_pattern:
            star_positions = [i for i, c in enumerate(value) if c == "*"]
            value_without_star = value.replace("*", "")
        else:
            star_positions = []
            value_without_star = value
        value_expression: exp.Expr
        if is_schema:
            value_expression = to_schema(value_without_star, dialect=from_dialect)
        elif is_table:
            value_expression = to_table(value_without_star, dialect=from_dialect)
        elif is_datatype:
            value_without_star = data_type_replacement_mapping.get(from_dialect, {}).get(
                value_without_star, value_without_star
            )
            value_expression = exp.DataType.build(value_without_star, dialect=from_dialect)
        elif is_column:
            value_expression = exp.to_column(value_without_star, dialect=from_dialect)
        elif is_query:
            value_expression = parse_one(value, dialect=from_dialect)
        else:
            value_expression = safe_parse_identifier(value_without_star, dialect=from_dialect)
    elif isinstance(value, exp.Expression):
        star_positions = []
        value_expression = value.copy()
        value_expression = normalize_identifiers(value_expression, dialect=from_dialect)
    else:
        raise ValueError(f"Unsupported value type: {type(value)}")
    normalized_expression = normalize_identifiers(value_expression, dialect=to_dialect)
    if to_string_literal:
        return normalized_expression.this
    if quote_identifiers:
        quote_identifiers_func(normalized_expression, dialect=to_dialect)
    normalized_value = normalized_expression.sql(dialect=to_dialect, pretty=pretty)
    if isinstance(value, str) and is_pattern:
        for pos in star_positions:
            normalized_value = normalized_value[:pos] + "*" + normalized_value[pos:]
    return normalized_value


def generate_random_identifier(size=6, chars=string.ascii_uppercase + string.digits):
    return "_" + "".join(random.choice(chars) for _ in range(size))


def split_filepath(filepath: str) -> tuple[str, str]:
    if filepath.startswith("dbfs:") or filepath.startswith("/dbfs"):
        prefix = "dbfs:"
        return prefix, filepath[len(prefix) :]
    if filepath.startswith("file://"):
        prefix = "file://"
        return "", filepath[len(prefix) :]
    split_ = str(filepath).split("://", 1)
    if len(split_) == 2:  # noqa: PLR2004
        return split_[0] + "://", split_[1]
    return "", split_[0]


def is_relativedelta_like(value: t.Any) -> bool:
    return (
        hasattr(value, "years")
        and hasattr(value, "months")
        and hasattr(value, "weeks")
        and hasattr(value, "leapdays")
    )


T = t.TypeVar("T")
R1 = t.TypeVar("R1")
R2 = t.TypeVar("R2")


def partition_to(
    pred: t.Callable[[T], bool],
    iterable: t.Iterable[T],
    result1: t.Type[R1],
    result2: t.Type[R2],
) -> tuple[R1, R2]:
    return (lambda x, y: (result1(x), result2(y)))(*partition(pred, iterable))


def build_drop(table: exp.Table, kind: str, exists: bool = False) -> exp.Drop:
    # SQLGlot 30.18 replaced Drop's `this` with a `tables` list to support dropping multiple tables
    if "tables" in exp.Drop.arg_types:
        return exp.Drop(tables=[table], kind=kind, exists=exists)
    return exp.Drop(this=table, kind=kind, exists=exists)
