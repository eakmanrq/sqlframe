# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

from __future__ import annotations

import datetime
import math
import typing as t

import sqlglot
from sqlglot import Dialect
from sqlglot import expressions as exp
from sqlglot.expressions import paren
from sqlglot.helper import flatten, is_iterable
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.schema import MappingSchema

from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.base.transforms import ContainerTypeAnnotator, truncates_casts
from sqlframe.base.types import DataType
from sqlframe.base.util import get_func_from_session, quote_preserving_alias_or_name

if t.TYPE_CHECKING:
    from sqlframe.base._typing import ColumnOrLiteral, ColumnOrName
    from sqlframe.base.window import WindowSpec


_NON_CONNECTOR_WRAP_TYPES = (
    exp.Binary,
    exp.Between,
    exp.In,
    exp.Exists,
    exp.Not,
    exp.BitwiseNot,
)


def _wrap_operand(klass: t.Callable, expression: exp.Expr) -> exp.Expr:
    # Comparisons, NOT, BETWEEN, and IN bind tighter than AND/OR, so only nested
    # connectors need parentheses inside a connector. For other operators, wrap
    # compound expressions, BETWEEN/IN/EXISTS, NOT, and bitwise NOT (which can bind
    # looser than comparisons or arithmetic in SQL dialects) while leaving Neg/Pos
    # and quantified comparisons (ANY/ALL) unwrapped.
    is_connector = isinstance(klass, type) and issubclass(klass, exp.Connector)
    nested: t.Union[t.Type[exp.Expr], t.Tuple[t.Type[exp.Expr], ...]] = (
        exp.Connector if is_connector else _NON_CONNECTOR_WRAP_TYPES
    )
    return exp.Paren(this=expression) if isinstance(expression, nested) else expression


class Column:
    def __init__(self, expression: t.Optional[t.Union[ColumnOrLiteral, exp.Expr]]):
        from sqlframe.base.session import _BaseSession

        if isinstance(expression, Column):
            expression = expression.expression
        elif expression is None or not isinstance(expression, (str, exp.Expression)):
            expression = self._lit(expression).expression  # type: ignore[arg-type]
        elif not isinstance(expression, exp.Column):
            expression = sqlglot.maybe_parse(
                expression, dialect=_BaseSession().input_dialect
            ).transform(_BaseSession().input_dialect.normalize_identifier, copy=False)
        if expression is None:
            raise ValueError(f"Could not parse {expression}")

        self.expression: exp.Expr = expression

    def __repr__(self):
        return repr(self.expression)

    def __hash__(self):
        return hash(self.expression)

    def __eq__(self, other: ColumnOrLiteral) -> Column:  # type: ignore
        return self.binary_op(exp.EQ, other)

    def __ne__(self, other: ColumnOrLiteral) -> Column:  # type: ignore
        return self.binary_op(exp.NEQ, other)

    def __gt__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.GT, other)

    def __ge__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.GTE, other)

    def __lt__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.LT, other)

    def __le__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.LTE, other)

    def __and__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.And, other, paren=True)

    def __or__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.Or, other, paren=True)

    def __mod__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.Mod, other, paren=True)

    def __add__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.Add, other, paren=True)

    def __sub__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.Sub, other, paren=True)

    def __mul__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.Mul, other, paren=True)

    def __truediv__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.Div, other, paren=True)

    def __div__(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.Div, other, paren=True)

    def __neg__(self) -> Column:
        return self.unary_op(exp.Neg)

    def __radd__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.Add, other, paren=True)

    def __rsub__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.Sub, other, paren=True)

    def __rmul__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.Mul, other, paren=True)

    def __rdiv__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.Div, other, paren=True)

    def __rtruediv__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.Div, other, paren=True)

    def __rmod__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.Mod, other, paren=True)

    def __pow__(self, power: ColumnOrLiteral, modulo=None):
        return Column(
            exp.Pow(this=self.column_expression, expression=Column(power).column_expression)
        )

    def __rpow__(self, power: ColumnOrLiteral):
        return Column(
            exp.Pow(this=Column(power).column_expression, expression=self.column_expression)
        )

    def __invert__(self):
        return self.unary_op(exp.Not)

    def __rand__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.And, other, paren=True)

    def __ror__(self, other: ColumnOrLiteral) -> Column:
        return self.inverse_binary_op(exp.Or, other, paren=True)

    def __call__(self, *args, **kwargs):
        raise UnsupportedOperationError(
            "Tried to call a column which is unexpected. Did you mean to call a method on a DataFrame? If so, make sure the method is typed correctly and is supported. If not, please open an issue requesting support: https://github.com/eakmanrq/sqlframe/issues"
        )

    def __getitem__(self, key: t.Any) -> Column:
        """
        An expression that gets an item at position ``ordinal`` out of a list,
        or gets an item by key out of a dict.

        .. versionadded:: 1.3.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        k
            a literal value, or a slice object without step.

        Returns
        -------
        :class:`Column`
            Column representing the item got by key out of a dict, or substrings sliced by
            the given slice object.

        Examples
        --------
        >>> df = spark.createDataFrame([('abcedfg', {"key": "value"})], ["l", "d"])
        >>> df.select(df.l[slice(1, 3)], df.d['key']).show()
        +---------------+------+
        |substr(l, 1, 3)|d[key]|
        +---------------+------+
        |            abc| value|
        +---------------+------+
        """
        if isinstance(key, slice):
            if key.step is not None:
                raise ValueError("Slice with step is not supported.")
            if key.start is None or key.stop is None:
                raise TypeError("Slice must have both a start and a stop.")
            return self.substr(key.start, key.stop)
        return self.getItem(key)

    def __getattr__(self, name: str) -> Column:
        """
        Enables accessing nested fields using dot notation for struct types.

        For example:
            df.select(df.r.a)  # This is equivalent to df.select(df.r.getField("a"))

        This method is called when the attribute doesn't exist in the class,
        and delegates to getField method.
        """
        # Handle special method names (like __iter__) properly by raising AttributeError
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(f"{self.__class__.__name__} object has no attribute '{name}'")
        return self.getField(name)

    @classmethod
    def ensure_col(cls, value: t.Optional[t.Union[ColumnOrName, exp.Expr]]) -> Column:
        col = get_func_from_session("col")

        return col(value)

    @classmethod
    def ensure_cols(cls, args: t.List[t.Union[ColumnOrName, exp.Expr]]) -> t.List[Column]:
        return [cls.ensure_col(x) if not isinstance(x, Column) else x for x in args]

    @classmethod
    def _lit(cls, value: ColumnOrLiteral) -> Column:
        from sqlframe.base.session import _BaseSession
        from sqlframe.base.types import Row

        if isinstance(value, Row):
            columns = [
                exp.PropertyEQ(
                    this=exp.to_identifier(k).transform(
                        _BaseSession().input_dialect.normalize_identifier, copy=False
                    ),
                    expression=cls._lit(v).expression,
                )
                for k, v in value.asDict().items()
            ]
            return cls(exp.Struct(expressions=columns))
        if isinstance(value, (list, set)):
            return cls(exp.Array(expressions=[cls._lit(x).expression for x in value]))
        if isinstance(value, tuple):
            return cls(exp.Tuple(expressions=[cls._lit(x).expression for x in value]))
        if isinstance(value, dict):
            return cls(
                exp.VarMap(
                    keys=exp.Array(expressions=[cls._lit(k).expression for k in value.keys()]),
                    values=exp.Array(expressions=[cls._lit(v).expression for v in value.values()]),
                )
            )
        elif value is not None and isinstance(value, float) and math.isnan(value):
            return cls(exp.cast(exp.Literal.string("NaN"), exp.DataType.build("float")))
        elif isinstance(value, float) and math.isinf(value):
            return cls(exp.cast(exp.Literal.string(str(value)), exp.DataType.Type.FLOAT))
        elif isinstance(value, datetime.datetime):
            if value.tzinfo is None:
                value = value.isoformat(sep=" ")
                return cls(exp.cast(exp.Literal.string(value), exp.DataType.Type.TIMESTAMP))
            else:
                value = value.astimezone(datetime.timezone.utc).isoformat(sep=" ")
                return cls(exp.cast(exp.Literal.string(value), exp.DataType.Type.TIMESTAMPTZ))
        elif isinstance(value, datetime.timedelta):
            return cls(
                exp.Interval(
                    this=exp.Literal.string(int(value.total_seconds())), unit=exp.Var(this="SECOND")
                )
            )
        return cls(exp.convert(value))

    @classmethod
    def invoke_anonymous_function(
        cls, column: t.Optional[ColumnOrName], func_name: str, *args: t.Optional[ColumnOrName]
    ) -> Column:
        columns = [] if column is None else [cls.ensure_col(column)]
        column_args = [cls.ensure_col(arg) for arg in args]
        expressions = [x.column_expression for x in columns + column_args]
        new_expression = exp.Anonymous(this=func_name.upper(), expressions=expressions)
        return Column(new_expression)

    @classmethod
    def invoke_expression_over_column(
        cls, column: t.Optional[ColumnOrName], callable_expression: t.Callable, **kwargs
    ) -> Column:
        ensured_column = None if column is None else cls.ensure_col(column)
        ensure_expression_values = {
            k: (
                [cls.ensure_col(x).column_expression for x in v]
                if is_iterable(v)
                else cls.ensure_col(v).column_expression
            )
            for k, v in kwargs.items()
            if v is not None
        }
        new_expression = (
            callable_expression(**ensure_expression_values)
            if ensured_column is None
            else callable_expression(
                this=ensured_column.column_expression, **ensure_expression_values
            )
        )
        return Column(new_expression)

    def binary_op(
        self, klass: t.Callable, other: ColumnOrLiteral, paren: bool = False, **kwargs
    ) -> Column:
        other = self._lit(other) if isinstance(other, str) else Column(other)
        op = klass(
            this=_wrap_operand(klass, self.column_expression),
            expression=_wrap_operand(klass, other.column_expression),
            **kwargs,
        )
        if paren:
            return Column(exp.Paren(this=op))
        return Column(op)

    def inverse_binary_op(
        self, klass: t.Callable, other: ColumnOrLiteral, paren: bool = False, **kwargs
    ) -> Column:
        other = self._lit(other) if isinstance(other, str) else Column(other)
        op = klass(
            this=_wrap_operand(klass, other.column_expression),
            expression=_wrap_operand(klass, self.column_expression),
            **kwargs,
        )
        if paren:
            return Column(exp.Paren(this=op))
        return Column(op)

    def unary_op(self, klass: t.Callable, **kwargs) -> Column:
        return Column(klass(this=exp.Paren(this=self.column_expression), **kwargs))

    @property
    def is_alias(self):
        return isinstance(self.expression, exp.Alias)

    @property
    def is_column(self):
        return isinstance(self.expression, exp.Column)

    @property
    def column_expression(self) -> exp.Expr:
        return self.expression.unalias()

    @property
    def alias_or_name(self) -> str:
        return quote_preserving_alias_or_name(self.expression)  # type: ignore

    @property
    def column_alias_or_name(self) -> str:
        return quote_preserving_alias_or_name(self.column_expression)  # type: ignore

    @classmethod
    def ensure_literal(cls, value) -> Column:
        from sqlframe.base.functions import lit

        if isinstance(value, cls):
            value = value.expression
        if not isinstance(value, exp.Literal):
            return lit(value)
        return Column(value)

    @property
    def dtype(self) -> t.Optional[DataType]:
        expression = self.expression.unalias()
        if isinstance(expression, exp.Cast):
            return expression.args.get("to")
        return None

    def copy(self) -> Column:
        return Column(self.expression.copy())

    def set_table_name(self, table_name: str, copy=False) -> Column:
        expression = self.expression.copy() if copy else self.expression
        expression.set("table", exp.to_identifier(table_name))
        return Column(expression)

    def sql(self, **kwargs) -> str:
        from sqlframe.base.session import _BaseSession

        sql_kwargs: t.Dict[str, t.Any] = {"dialect": _BaseSession().input_dialect, **kwargs}
        expression = self.expression
        dialect = Dialect.get_or_raise(sql_kwargs["dialect"])
        if dialect.INDEX_OFFSET and expression.find(exp.Bracket):
            expression = ContainerTypeAnnotator(
                schema=MappingSchema(), overwrite_types=False
            ).annotate(expression.copy())
        return expression.sql(**sql_kwargs)

    def alias(self, name: str, *names: str) -> Column:
        from sqlframe.base.session import _BaseSession

        dialect = _BaseSession().input_dialect

        def alias_identifier(alias_name: str) -> exp.Expr:
            parsed = exp.parse_identifier(alias_name, dialect=dialect)
            if isinstance(parsed, exp.Identifier):
                return normalize_identifiers(parsed, dialect=dialect)
            if isinstance(parsed, exp.Column):
                return normalize_identifiers(parsed, dialect=dialect).this
            # Reserved words can parse as non-Identifiers (e.g. 'end' as EndStatement).
            return exp.to_identifier(alias_name, quoted=True)

        alias_expr = alias_identifier(name)
        if names:
            new_expression = exp.Aliases(
                this=self.column_expression,
                expressions=[alias_expr, *[alias_identifier(n) for n in names]],
            )
            new_expression._meta = {"display_names": [name, *names]}
        else:
            new_expression = exp.Alias(this=self.column_expression, alias=alias_expr)
            new_expression._meta = {"display_name": name, **(new_expression._meta or {})}
        return Column(new_expression)

    def asc(self) -> Column:
        new_expression = exp.Ordered(this=self.column_expression, desc=False, nulls_first=True)
        return Column(new_expression)

    def desc(self) -> Column:
        new_expression = exp.Ordered(this=self.column_expression, desc=True, nulls_first=False)
        return Column(new_expression)

    asc_nulls_first = asc

    def asc_nulls_last(self) -> Column:
        new_expression = exp.Ordered(this=self.column_expression, desc=False, nulls_first=False)
        return Column(new_expression)

    def desc_nulls_first(self) -> Column:
        new_expression = exp.Ordered(this=self.column_expression, desc=True, nulls_first=True)
        return Column(new_expression)

    desc_nulls_last = desc

    def when(self, condition: Column, value: t.Any) -> Column:
        from sqlframe.base.functions import when

        column_with_if = when(condition, value)
        if not isinstance(self.column_expression, exp.Case):
            return column_with_if
        new_column = self.copy()
        new_column.column_expression.args["ifs"].extend(
            column_with_if.column_expression.args["ifs"]
        )
        return new_column

    def otherwise(self, value: t.Any) -> Column:
        from sqlframe.base.functions import lit

        true_value = value if isinstance(value, Column) else lit(value)
        new_column = self.copy()
        new_column.column_expression.set("default", true_value.column_expression)
        return new_column

    def isNull(self) -> Column:
        new_expression = exp.Is(
            this=_wrap_operand(exp.Is, self.column_expression), expression=exp.Null()
        )
        return Column(new_expression)

    def isNotNull(self) -> Column:
        new_expression = exp.Not(this=self.isNull().column_expression)
        return Column(new_expression)

    def eqNullSafe(self, other: ColumnOrLiteral) -> Column:
        return self.binary_op(exp.NullSafeEQ, other)

    def cast(
        self,
        dataType: t.Union[str, DataType, exp.DataType, exp.DataType.Type],
        dialect: t.Optional[t.Union[str, Dialect]] = None,
    ) -> Column:
        from sqlframe.base.session import _BaseSession

        session = _BaseSession()
        if isinstance(dataType, DataType):
            dataType = dataType.simpleString()
        dialect = dialect or session.input_dialect
        column = self.column_expression.copy()
        to = exp.DataType.build(dataType, dialect=dialect)
        expression = exp.cast(column, to, copy=False, dialect=dialect)
        # SQLGlot returns the column itself if it already has a cast to this type, which can be a
        # cast that rounds like DuckDB
        is_new = expression is not column
        if is_new and session._is_duckdb and not truncates_casts(session.input_dialect):
            expression.set("truncates", True)
        return Column(expression)

    def startswith(self, value: t.Union[str, Column]) -> Column:
        value = self._lit(value) if not isinstance(value, Column) else value
        return self.invoke_expression_over_column(self, exp.StartsWith, expression=value.expression)

    def endswith(self, value: t.Union[str, Column]) -> Column:
        ends_with_func = get_func_from_session("endswith")
        value = self._lit(value) if not isinstance(value, Column) else value
        return ends_with_func(self, value)

    def rlike(self, regexp: str) -> Column:
        return self.binary_op(exp.RegexpLike, regexp)

    def like(self, other: str):
        return self.binary_op(exp.Like, other)

    def ilike(self, other: str):
        return self.binary_op(exp.ILike, other)

    def substr(self, startPos: t.Union[int, Column], length: t.Union[int, Column]) -> Column:
        startPos = self._lit(startPos) if not isinstance(startPos, Column) else startPos
        length = self._lit(length) if not isinstance(length, Column) else length
        return Column.invoke_expression_over_column(
            self, exp.Substring, start=startPos.expression, length=length.expression
        )

    def isin(self, *cols: t.Union[ColumnOrLiteral, t.Iterable[ColumnOrLiteral]]):
        columns = flatten(cols) if isinstance(cols[0], (list, set, tuple)) else cols
        expressions = [
            x.column_expression if isinstance(x, Column) else self._lit(x).expression  # type: ignore[arg-type]
            for x in columns
        ]
        return Column(
            exp.In(
                this=_wrap_operand(exp.In, self.column_expression),
                expressions=expressions,
            )
        )

    def between(
        self,
        lowerBound: t.Union[ColumnOrLiteral],
        upperBound: t.Union[ColumnOrLiteral],
    ) -> Column:
        lower_bound_exp = (
            self._lit(lowerBound) if not isinstance(lowerBound, Column) else lowerBound
        )
        upper_bound_exp = (
            self._lit(upperBound) if not isinstance(upperBound, Column) else upperBound
        )
        return Column(
            exp.Between(
                this=_wrap_operand(exp.Between, self.column_expression),
                low=_wrap_operand(exp.Between, lower_bound_exp.column_expression),
                high=_wrap_operand(exp.Between, upper_bound_exp.column_expression),
            )
        )

    def over(self, window: WindowSpec) -> Column:
        column_expression = self.column_expression
        # Some functions store a different expression to use in window context
        # (e.g., first_value/last_value in DuckDB use different functions for
        # aggregate vs window)
        window_func = column_expression.meta.get("window_func")
        if window_func:
            window_expression = window.expression.copy()
            window_expression.set("this", window_func)
            return Column(window_expression)
        # For complex expressions containing aggregate functions (e.g., skewness
        # conversion formula), wrap each aggregate sub-expression individually
        # with the window specification. Skip expressions that are aggregate
        # modifiers (IgnoreNulls, RespectNulls) — these should be wrapped
        # together with their aggregate as a single window function.
        if not isinstance(column_expression, (exp.AggFunc, exp.IgnoreNulls, exp.RespectNulls)):
            result = column_expression.copy()
            agg_nodes = list(result.find_all(exp.AggFunc))
            if agg_nodes:
                for agg_node in agg_nodes:
                    windowed = window.expression.copy()
                    windowed.set("this", agg_node.copy())
                    agg_node.replace(windowed)
                return Column(result)
        window_expression = window.expression.copy()
        window_expression.set("this", column_expression)
        return Column(window_expression)

    def getItem(self, key: t.Any) -> Column:
        """
        An expression that gets an item at position ``ordinal`` out of a list,
        or gets an item by key out of a dict.

        .. versionadded:: 1.3.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        key
            a literal value, or a :class:`Column` expression.
            The result will only be true at a location if the item matches in the column.

             .. deprecated:: 3.0.0
                 :class:`Column` as a parameter is deprecated.

        Returns
        -------
        :class:`Column`
            Column representing the item(s) got at position out of a list or by key out of a dict.

        Examples
        --------
        >>> df = spark.createDataFrame([([1, 2], {"key": "value"})], ["l", "d"])
        >>> df.select(df.l.getItem(0), df.d.getItem("key")).show()
        +----+------+
        |l[0]|d[key]|
        +----+------+
        |   1| value|
        +----+------+
        """
        lit = get_func_from_session("lit")
        key = key if isinstance(key, Column) else lit(key)
        base = self.column_expression
        if isinstance(base, (exp.Case, exp.Cast)):
            base = exp.Paren(this=base)
        else:
            base = _wrap_operand(exp.Bracket, base)
        return Column(
            exp.Bracket(
                this=base,
                expressions=[key.column_expression],
            )
        )

    def getField(self, name: t.Any) -> Column:
        """
        An expression that gets a field by name in a StructType.

        .. versionadded:: 1.3.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        name
            a literal value, or a :class:`Column` expression.
            The result will only be true at a location if the field matches in the Column.

             .. deprecated:: 3.0.0
                 :class:`Column` as a parameter is deprecated.

        Returns
        -------
        :class:`Column`
            Column representing whether each element of Column got by name.

        Examples
        --------
        >>> from sqlframe.base.types import Row
        >>> df = spark.createDataFrame([Row(r=Row(a=1, b="b"))])
        >>> df.select(df.r.getField("b")).show()
        +---+
        |r.b|
        +---+
        |  b|
        +---+
        >>> df.select(df.r.a).show()
        +---+
        |r.a|
        +---+
        |  1|
        +---+
        """
        return self.getItem(name)

    def contains(self, value: t.Union[str, Column]) -> Column:
        value = self._lit(value) if not isinstance(value, Column) else value
        return self.invoke_expression_over_column(self, exp.Contains, expression=value.expression)
