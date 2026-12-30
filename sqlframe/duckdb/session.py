from __future__ import annotations

import typing as t
from functools import cached_property

from sqlglot import Dialect, exp, parse_one
from sqlglot.dialects import DuckDB
from sqlglot.errors import ParseError
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify as qualify_func

from sqlframe.base.session import _BaseSession
from sqlframe.base.transforms import (
    pivot_aggregates_query,
    truncates_casts,
    use_spark_nulls_in_pivots,
)
from sqlframe.base.util import soundex
from sqlframe.duckdb.casts import truncate_integer_casts
from sqlframe.duckdb.catalog import DuckDBCatalog
from sqlframe.duckdb.dataframe import DuckDBDataFrame
from sqlframe.duckdb.readwriter import DuckDBDataFrameReader, DuckDBDataFrameWriter
from sqlframe.duckdb.table import DuckDBTable
from sqlframe.duckdb.udf import DuckDBUDFRegistration

if t.TYPE_CHECKING:
    from duckdb import DuckDBPyConnection

else:
    DuckDBPyConnection = t.Any


def _array_sql(generator: DuckDB.Generator, array: exp.Array) -> str:
    if array.expressions and isinstance(array.expressions[0], exp.Comprehension):
        # SQLGlot 30.2 writes ARRAY(...) instead of [...] if there is a subquery in it
        return f"[{generator.expressions(array, flat=True)}]"
    return DuckDB.Generator.TRANSFORMS[exp.Array](generator, array)


class _DuckDBV2(DuckDB):
    class Generator(DuckDB.Generator):
        TRANSFORMS = {**DuckDB.Generator.TRANSFORMS, exp.Array: _array_sql}

        def lambda_sql(self, expression: exp.Lambda, *args, **kwargs) -> str:
            expression = expression.copy()
            expression.set("colon", True)
            return super().lambda_sql(expression, *args, **kwargs)


_SPARK_TIMEZONE_KEY = "spark.sql.session.timeZone"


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

    def _duckdb_dialect(self) -> t.Tuple[Dialect, bool]:
        import duckdb

        duckdb_v2 = tuple(map(int, duckdb.__version__.split(".")[:2])) >= (2, 0)
        return (_DuckDBV2 if duckdb_v2 else DuckDB)(version=duckdb.__version__), duckdb_v2

    def _get_pivot_aggregate_types(
        self, expression: exp.Expr, pivot: exp.Pivot
    ) -> t.Optional[t.List[t.Optional[exp.DataType]]]:
        import duckdb

        probe = pivot_aggregates_query(pivot)
        if probe is None:
            return None
        dialect, duckdb_v2 = self._duckdb_dialect()
        probe_sql = super()._to_sql(probe, dialect=dialect)
        if duckdb_v2 and " -> " in probe_sql:
            parsed = parse_one(probe_sql, dialect="duckdb")
            if parsed.find(exp.Lambda):
                probe_sql = parsed.sql(dialect=dialect)

        duckdb_types: t.Optional[t.List[t.Optional[exp.DataType]]] = None
        resource_in_use = getattr(duckdb, "ResourceInUseException", None)
        raw_types: t.Optional[t.List[str]] = None
        try:
            raw_types = [str(dtype) for dtype in self._conn.sql(probe_sql).types]
        except Exception as err:
            if resource_in_use and isinstance(err, resource_in_use):
                cursor = self._conn.cursor()
                try:
                    raw_types = [str(dtype) for dtype in cursor.sql(probe_sql).types]
                except duckdb.Error:
                    raw_types = None
                finally:
                    cursor.close()
            elif not isinstance(err, duckdb.Error):
                raise
        if raw_types is not None and len(raw_types) == len(pivot.expressions):
            duckdb_types = []
            for raw in raw_types:
                if raw.strip('"').upper() in ("NULL", "SQLNULL"):
                    duckdb_types.append(exp.DataType.build("NULL"))
                else:
                    try:
                        duckdb_types.append(exp.DataType.build(raw, dialect="duckdb"))
                    except ParseError:
                        duckdb_types.append(exp.DataType.build("UNKNOWN"))

        spark_types: t.Optional[t.List[t.Optional[exp.DataType]]] = None
        if duckdb_types is None or (
            not duckdb_v2
            and any(dt is not None and dt.is_type(exp.DataType.Type.INT) for dt in duckdb_types)
        ):
            try:
                annotated = annotate_types(
                    qualify_func(
                        probe.copy(),
                        dialect="spark",
                        quote_identifiers=False,
                        identify=False,
                        schema=self.catalog._schema,
                    ),
                    dialect="spark",
                )
                if len(annotated.selects) == len(pivot.expressions):
                    spark_types = [sel.type for sel in annotated.selects]
            except Exception:
                spark_types = None

        if duckdb_types is not None:
            if spark_types is not None:
                return [
                    spark_dt
                    if dt is not None
                    and dt.is_type(exp.DataType.Type.INT)
                    and spark_dt is not None
                    and spark_dt.is_type(exp.DataType.Type.NULL)
                    else dt
                    for dt, spark_dt in zip(duckdb_types, spark_types)
                ]
            return duckdb_types
        return spark_types

    def _to_sql(self, sql: t.Union[str, exp.Expr], **kwargs) -> str:
        dialect, duckdb_v2 = self._duckdb_dialect()
        target = kwargs.setdefault("dialect", dialect)
        if isinstance(sql, exp.Expr) and isinstance(Dialect.get_or_raise(target), DuckDB):
            if sql.find(exp.Pivot):
                sql = sql.copy()
                use_spark_nulls_in_pivots(sql, self._get_pivot_aggregate_types)
            sql = truncate_integer_casts(sql, truncates_casts(self.input_dialect))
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
