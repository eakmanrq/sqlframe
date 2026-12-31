from __future__ import annotations

import re
import typing as t
import uuid
from functools import cached_property

from sqlglot import Dialect, exp, parse_one
from sqlglot.dialects import DuckDB, Spark
from sqlglot.time import format_time

from sqlframe.base.session import _BaseSession
from sqlframe.base.util import soundex
from sqlframe.duckdb.catalog import DuckDBCatalog
from sqlframe.duckdb.dataframe import DuckDBDataFrame
from sqlframe.duckdb.readwriter import DuckDBDataFrameReader, DuckDBDataFrameWriter
from sqlframe.duckdb.table import DuckDBTable
from sqlframe.duckdb.udf import DuckDBUDFRegistration

if t.TYPE_CHECKING:
    from duckdb import DuckDBPyConnection

    from sqlframe.base.column import Column

else:
    DuckDBPyConnection = t.Any


class _DuckDBV2(DuckDB):
    class Generator(DuckDB.Generator):
        def lambda_sql(self, expression: exp.Lambda, *args, **kwargs) -> str:
            expression = expression.copy()
            expression.set("colon", True)
            return super().lambda_sql(expression, *args, **kwargs)


_SPARK_TIMEZONE_KEY = "spark.sql.session.timeZone"
_SPARK_MILLISECONDS = re.compile(r"(%-?S)?(S+)")


def _needs_millisecond_mapping(dialect: Dialect) -> bool:
    return isinstance(dialect, Spark) and "SSS" not in dialect.TIME_MAPPING


def _millisecond_format(fmt: str, needs_mapping: bool) -> str:
    if needs_mapping:
        fmt = _SPARK_MILLISECONDS.sub(
            lambda m: (m[1] or "") + ("%f_three" if len(m[2]) == 3 else m[2]), fmt
        )
    if "%f%f_three" in fmt:
        raise ValueError("DuckDB does not support the Spark SSSSSSSSS time format")
    return fmt


def _check_millisecond_parsing(duckdb_version: t.Tuple[int, ...]) -> None:
    if duckdb_version < (1, 3):
        raise ValueError("DuckDB 1.3 or later is required to parse Spark SSS time formats")


def _normalize_milliseconds(
    node: exp.Expr, needs_mapping: bool, duckdb_version: t.Tuple[int, ...]
) -> exp.Expr:
    if node.arg_key == "format" and isinstance(node, exp.Literal) and node.is_string:
        if node.args.get("sqlframe_native_time"):
            return node
        mapping, parsing = node.args.get(
            "sqlframe_time_format", (needs_mapping, isinstance(node.parent, exp.StrToTime))
        )
        fmt = _millisecond_format(node.this, mapping)
        if parsing and "%f_three" in fmt:
            _check_millisecond_parsing(duckdb_version)
        if duckdb_version >= (2, 0):
            fmt = fmt.replace("%f_three", DuckDB.INVERSE_TIME_MAPPING["%f_three"])
        node.set("this", fmt)
    return node


def _truncate_str_to_unix(sql: exp.Expr) -> exp.Expr:
    for node in reversed(list(sql.find_all(exp.StrToUnix))):
        if node.args.get("sqlframe_native_time"):
            continue
        # DuckDB uses 1900 for missing years and reads 69 as 1969 where Spark
        # uses 2069. Floor to preserve the clock unless the format is the
        # default or specifies a four-digit year.
        fmt = node.args.get("format")
        has_year = fmt is None or (fmt.is_string and "%Y" in fmt.this)
        rounding = exp.Trunc if has_year else exp.Floor
        truncated = exp.cast(rounding(this=node.copy()), "BIGINT")
        if node is sql:
            return truncated
        node.replace(truncated)
    return sql


class _DuckDBRuntimeConfig:
    """The Spark session timezone backed by DuckDB's connection setting."""

    def __init__(self, session: DuckDBSession):
        self._session = session

    def get(self, key: str) -> str:
        if key != _SPARK_TIMEZONE_KEY:
            raise NotImplementedError(f"Unsupported Spark session config: {key}")
        return self._session._conn.execute("SELECT current_setting('TimeZone')").fetchall()[0][0]

    def set(self, key: str, value: str) -> None:
        if key != _SPARK_TIMEZONE_KEY:
            raise NotImplementedError(f"Unsupported Spark session config: {key}")
        self._session._conn.execute("SET SESSION TimeZone = ?", [value])


class DuckDBSession(
    _BaseSession[
        DuckDBCatalog,
        DuckDBDataFrameReader,
        DuckDBDataFrameWriter,
        DuckDBDataFrame,
        DuckDBTable,
        DuckDBPyConnection,  # type: ignore[type-var]
        DuckDBUDFRegistration,
    ]
):
    _catalog = DuckDBCatalog
    _reader = DuckDBDataFrameReader
    _writer = DuckDBDataFrameWriter
    _df = DuckDBDataFrame
    _table = DuckDBTable
    _udf_registration = DuckDBUDFRegistration

    def __init__(
        self,
        conn: t.Optional[DuckDBPyConnection] = None,
        *args,
        eager_validation: t.Optional[bool] = None,
        **kwargs,
    ):
        import duckdb
        from duckdb import InvalidInputException

        if eager_validation is not None and not isinstance(eager_validation, bool):
            raise ValueError("sqlframe.eager_validation must be a boolean")
        if eager_validation is not None or not hasattr(self, "eager_validation"):
            self.eager_validation = bool(eager_validation)

        try:  # Available from duckdb 1.4.1
            from duckdb.sqltypes import VARCHAR
        except ImportError:
            from duckdb.typing import VARCHAR

        if not hasattr(self, "_conn"):
            conn = conn or duckdb.connect()
            try:
                self._udf_conn = conn.cursor()
                self._udf_conn.create_function("SOUNDEX", lambda x: soundex(x), return_type=VARCHAR)
            except (ImportError, InvalidInputException):
                pass

            super().__init__(conn, *args, **kwargs)
            self._last_result = None

    @cached_property
    def _cur(self) -> DuckDBPyConnection:
        return self._conn

    @cached_property
    def conf(self) -> _DuckDBRuntimeConfig:
        return _DuckDBRuntimeConfig(self)

    @classmethod
    def _try_get_map(cls, value: t.Any) -> t.Optional[t.Dict[t.Any, t.Any]]:
        if value and isinstance(value, dict):
            # If a key is not a string then it must not represent a column and therefore must be a map
            if any(not isinstance(k, str) for k in value):
                return value
        return None

    def _execute(self, sql: str) -> None:
        self._last_result = self._cur.execute(sql)

    def _uses_spark_time(self, source: t.Optional[Dialect] = None) -> bool:
        supported = (Spark, DuckDB)
        return isinstance(self.input_dialect, supported) and (
            source is None or isinstance(source, supported)
        )

    def _convert_query(
        self, expression: exp.Expr, dialect: Dialect, *, translate: bool
    ) -> exp.Expr:
        if not self._uses_spark_time(dialect):
            result = super()._convert_query(expression, dialect, translate=translate)
            # Translation can introduce time functions. Keep their source policy
            # on the resulting nodes, including when reused in a temp view.
            if self._uses_spark_time():
                for node in result.walk():
                    if isinstance(node, exp.StrToUnix) or (
                        node.arg_key == "format" and isinstance(node, exp.Literal)
                    ):
                        node.set("sqlframe_native_time", True)
            return result

        to_duckdb = isinstance(self.input_dialect, DuckDB)
        if isinstance(dialect, DuckDB) == to_duckdb:
            return super()._convert_query(expression, dialect, translate=translate)

        # Inspect the format before masking it and before DuckDB lowers StrToUnix
        # to EPOCH. Other dialects still need the original projection names.
        if translate and to_duckdb:
            expression = _truncate_str_to_unix(expression)

        # Spark SSS and literal DuckDB SSS become indistinguishable after translation.
        # Preserve each format independently. StrToUnix can also become EPOCH(STRPTIME(...)).
        formats = {}
        mapping = _needs_millisecond_mapping(dialect)
        for literal in expression.find_all(exp.Literal):
            if (
                literal.arg_key == "format"
                and literal.is_string
                and ("SSS" in literal.this or "%f_three" in literal.this)
            ):
                literal.set(
                    "sqlframe_time_format", (mapping, isinstance(literal.parent, exp.StrToTime))
                )
                if translate:
                    key = str(uuid.uuid4().int)
                    formats[key] = literal
                    literal.replace(exp.Literal.string(key))
        result = super()._convert_query(expression, dialect, translate=translate)
        if formats:
            for literal in result.find_all(exp.Literal):
                if literal.is_string and literal.this in formats:
                    original = formats[literal.this].copy()
                    # TRY_STRPTIME is parsed as an anonymous call with positional arguments.
                    if literal.arg_key != "format":
                        fmt = _millisecond_format(original.this, mapping)
                        original.set("this", format_time(fmt, DuckDB.INVERSE_TIME_MAPPING))
                    literal.replace(original)
        return result

    def format_strftime(self, value: t.Optional[t.Union[Column, str]] = None) -> exp.Expression:
        time_format = super().format_strftime(value)
        if (
            not self._uses_spark_time()
            or not isinstance(time_format, exp.Literal)
            or not time_format.is_string
        ):
            return time_format
        fmt = _millisecond_format(time_format.this, _needs_millisecond_mapping(self.input_dialect))
        if "%f_three" in fmt:
            import duckdb

            _check_millisecond_parsing(tuple(map(int, duckdb.__version__.split(".")[:2])))
            return exp.Literal.string(
                fmt.replace("%f_three", DuckDB.INVERSE_TIME_MAPPING["%f_three"])
            )
        return time_format

    def _to_sql(self, sql: t.Union[str, exp.Expr], **kwargs) -> str:
        import duckdb

        duckdb_version = tuple(map(int, duckdb.__version__.split(".")[:2]))
        duckdb_v2 = duckdb_version >= (2, 0)
        dialect = (_DuckDBV2 if duckdb_v2 else DuckDB)(version=duckdb.__version__)
        kwargs.setdefault("dialect", dialect)
        if (
            self._uses_spark_time()
            and isinstance(kwargs["dialect"], DuckDB)
            and isinstance(sql, exp.Expr)
        ):
            # Older SQLGlot leaves SSS in format literals, including those parsed from SQL.
            sql = sql.transform(
                _normalize_milliseconds,
                _needs_millisecond_mapping(self.input_dialect),
                duckdb_version,
            )
            sql = _truncate_str_to_unix(sql)
        generated_sql = super()._to_sql(sql, **kwargs)
        if duckdb_v2 and " -> " in generated_sql:
            # Older SQLGlot generators insert some lambdas after lambda_sql has run.
            parsed = parse_one(generated_sql, dialect="duckdb")
            if parsed.find(exp.Lambda):
                return parsed.sql(dialect=dialect)
        return generated_sql

    @property
    def _is_duckdb(self) -> bool:
        return True

    class Builder(_BaseSession.Builder):
        DEFAULT_EXECUTION_DIALECT = "duckdb"
        EAGER_VALIDATION_KEY = "sqlframe.eager_validation"

        def _set_eager_validation(self, value: t.Any) -> None:
            if not isinstance(value, bool):
                raise ValueError("sqlframe.eager_validation must be a boolean")
            self._session_kwargs["eager_validation"] = value
            if "session" in self.__dict__:
                self.session.eager_validation = value

        def __init__(self):
            super().__init__()
            self._time_zone: t.Optional[str] = None

        def _set_config(
            self,
            key: t.Optional[str] = None,
            value: t.Optional[t.Any] = None,
            *,
            map: t.Optional[t.Dict[str, t.Any]] = None,
        ) -> None:
            if key == self.EAGER_VALIDATION_KEY:
                self._set_eager_validation(value)
                key, value = None, None
            if map and self.EAGER_VALIDATION_KEY in map:
                self._set_eager_validation(map[self.EAGER_VALIDATION_KEY])
                map = {k: v for k, v in map.items() if k != self.EAGER_VALIDATION_KEY}
            if key == _SPARK_TIMEZONE_KEY:
                if value is not None:
                    self._time_zone = value
                key = value = None
            if map and _SPARK_TIMEZONE_KEY in map:
                self._time_zone = map[_SPARK_TIMEZONE_KEY]
            super()._set_config(key, value, map=map)

        @cached_property
        def session(self) -> DuckDBSession:
            return DuckDBSession(**self._session_kwargs)

        def getOrCreate(self) -> DuckDBSession:
            session = t.cast(DuckDBSession, super().getOrCreate())
            if self._time_zone is not None:
                session.conf.set(_SPARK_TIMEZONE_KEY, self._time_zone)
            return session

    builder = Builder()
