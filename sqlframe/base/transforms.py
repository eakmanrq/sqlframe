# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

import copy
import math
import re
import struct
import typing as t
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal, InvalidOperation, localcontext
from fractions import Fraction

import sqlglot
from sqlglot import Dialect
from sqlglot import expressions as exp
from sqlglot.dialects.dialect import DialectType, pivot_column_names
from sqlglot.helper import find_new_name, seq_get
from sqlglot.optimizer.annotate_types import TypeAnnotator
from sqlglot.schema import Schema

from sqlframe.base.exceptions import UnsupportedOperationError


def parse_preserving_bracket_offsets(
    query: t.Union[str, exp.Expr], dialect: Dialect, *, copy_expr: bool = False
) -> exp.Expr:
    if isinstance(query, str):
        if dialect.INDEX_OFFSET == 0:
            return sqlglot.parse_one(query, read=dialect)
        zero_offset_dialect = copy.copy(dialect)
        zero_offset_dialect.INDEX_OFFSET = 0
        expression = sqlglot.parse_one(query, read=zero_offset_dialect)
        for bracket in expression.find_all(exp.Bracket):
            if bracket.args.get("offset") is None and not bracket.args.get("json_access"):
                bracket.set("offset", dialect.INDEX_OFFSET)
        return expression

    if dialect.INDEX_OFFSET != 0 and any(
        bracket.args.get("offset") is None and not bracket.args.get("json_access")
        for bracket in query.find_all(exp.Bracket)
    ):
        # Caller-parsed trees from 1-based dialects already had unknown brackets shifted
        # at parse time; recover source SQL once so original indices and offsets survive.
        return parse_preserving_bracket_offsets(query.sql(dialect=dialect), dialect)
    return query.copy() if copy_expr else query


def truncates_casts(dialect: Dialect) -> bool:
    """Whether a cast to a whole number cuts off the fraction in SQL of this dialect, as in Spark."""
    return isinstance(dialect, sqlglot.dialects.Hive)


def sqlglot_version() -> t.Tuple[int, ...]:
    return tuple(map(int, sqlglot.__version__.split(".")[:2]))  # type: ignore


def mark_stars_next_to_pivots(expression: exp.Expr) -> None:
    """
    Mark the pivots of a query with a star that SQLGlot can't expand correctly.

    SQLGlot before 30.24 fails if a pivoted table has another alias, and before 30.33 if the alias
    has column names. Without that error, the result of such a query would have the wrong columns.
    """
    from sqlglot.optimizer.scope import traverse_scope

    if sqlglot_version() >= (30, 33) or not expression.find(exp.Pivot):
        return
    for scope in traverse_scope(expression):
        select = scope.expression
        pivots = [pivot for table in scope.tables for pivot in table.args.get("pivots") or []]
        if pivots and select.is_star:
            # Only `SELECT *` from a single simple pivot is safe
            values = [value for key in pivots[0].fields for value in key.expressions]
            is_safe = (
                select.expressions == [exp.Star()]
                and len(scope.references) == len(pivots) == 1
                and not pivots[0].args.get("group")
                and values
                and all(isinstance(value, (exp.Literal, exp.PivotAlias)) for value in values)
            )
        elif any(isinstance(column, exp.Star) for column in select.expressions):
            # Older versions put the columns of tables before those of subqueries
            sources = [select.args.get("from_"), *(select.args.get("joins") or [])]
            is_table = [isinstance(source.this, exp.Table) for source in sources if source]
            is_safe = is_table == sorted(is_table, reverse=True)
        else:
            continue
        if not is_safe:
            for pivot in expression.find_all(exp.Pivot):
                pivot.set("next_to_star", True)
            return


def name_pivots(
    expression: exp.Expr,
    views: t.Mapping[str, t.Sequence[str]],
    find_columns: t.Callable[[exp.Table], t.Iterable[str]],
    qualify: bool,
) -> None:
    """
    Name the pivots whose columns a Spark SQL query finds by the name of the pivoted table.

    DuckDB doesn't know this name after the pivot, or takes it for an outer table with the same
    name. `views` has the columns of the temporary views that the query reads, and `find_columns`
    looks up those of a physical table.
    """
    from sqlglot.optimizer.scope import traverse_scope

    if not expression.find(exp.Pivot):
        return
    tables = list(expression.find_all(exp.Table, exp.Subquery, exp.UDTF))
    names = {identifier.name for identifier in expression.find_all(exp.Identifier)}
    for scope in traverse_scope(expression):
        # A pivot after a join can't get a name: in Spark, it also has the columns of other tables
        table = getattr(scope.expression.args.get("from_"), "this", None)
        if not isinstance(table, exp.Table) or table.db or not table.args.get("pivots"):
            continue
        pivots, name = table.args["pivots"], table.alias_or_name
        if pivots[-1].alias or [source for source, _ in scope.references].count(name) > 1:
            continue
        if qualify and pivots[-1].unpivot:
            # SQLGlot gives it the name of the table
            continue
        others = [t for t in tables if t.alias_or_name == name and t.name != table.name]
        # Only with an alias, which `qualify` adds, a column can also belong to these tables
        is_ambiguous = others and (qualify or table.alias)
        cte = t.cast(t.Any, scope.cte_sources.get(table.name))
        if cte:
            table_columns = _column_names(cte, find_columns if is_ambiguous else None)
        elif table.name in views:
            table_columns = views[table.name]
        else:
            continue
        table_columns = table.alias_column_names or table_columns
        if is_ambiguous and "*" in table_columns:
            continue
        # Only an outer table still has the columns that a PIVOT uses
        used = [c for pivot in pivots if not pivot.unpivot for c in pivot.find_all(exp.Column)]
        used_names = {part.name for column in used for part in column.parts}
        columns = [
            column
            for column in scope.columns
            if len(column.parts) > 1
            and column.parts[0].name == name
            and column.parts[1].name not in used_names
            and (column.parts[1].name in table_columns or "*" in table_columns)
            # `src.s.z` in an inner query can also be a field of a table there
            and (len(column.parts) == 2 or column.parent_select is scope.expression)
        ]
        if columns:
            alias = exp.to_identifier(find_new_name(names, name))
            names.add(alias.name)
            if cte and cte.parent.parent:
                # SQLGlot moves this CTE to the top of the query, without the pivots of its tables
                source = exp.select("*").from_(exp.Table(this=table.this.copy()))
                table_alias = table.args.get("alias") or exp.TableAlias(this=table.this.copy())
                table = table.replace(exp.Subquery(this=source, alias=table_alias, pivots=pivots))
            if scope.can_be_correlated:
                _move_pivot_to_cte(scope, table, cte, alias, columns)
                _alias_outer_table(scope, name)
            else:
                pivots[-1].set("alias", exp.TableAlias(this=alias))
            for column in columns:
                column.parts[0].replace(alias.copy())


def _column_names(
    scope: t.Any, find_columns: t.Optional[t.Callable[[exp.Table], t.Iterable[str]]]
) -> t.List[str]:
    """The names of the columns of a query, with a `*` for those that SQLFrame doesn't know."""
    query = scope.expression
    if scope.outer_columns or not isinstance(query, exp.Select):
        return scope.outer_columns or query.named_selects
    names: t.List[str] = []
    for select in query.selects:
        star = select.this if isinstance(select, exp.Column) else select
        if not isinstance(star, exp.Star):
            names.append(select.alias_or_name)
            continue
        for name, (table, source) in scope.selected_sources.items():
            if isinstance(select, exp.Column) and select.table != name:
                continue
            if any(star.args.values()) or table.args.get("pivots"):
                names.append("*")
            elif table.alias_column_names:
                names += table.alias_column_names
            elif isinstance(source.expression, exp.Query):
                names += _column_names(source, find_columns)
            elif isinstance(source, exp.Table) and find_columns:
                names += find_columns(source) or ["*"]
            else:
                names.append("*")
    return names


def _alias_outer_table(scope: t.Any, name: str) -> None:
    """
    Make sure that a subquery can still read a table of an outer query by its name.

    SQLFrame replaces the name of a temporary view, but not its alias.
    """
    while scope := scope.parent:
        table = dict(scope.references).get(name)
        if table:
            if isinstance(table, exp.Table) and not table.alias and not table.args.get("pivots"):
                table.set("alias", exp.TableAlias(this=table.this.copy()))
            return


def _move_pivot_to_cte(
    scope: t.Any,
    table: t.Union[exp.Table, exp.Subquery],
    source: t.Any,
    name: exp.Identifier,
    columns: t.Sequence[exp.Column],
) -> None:
    """
    Read the pivot of a subquery from a CTE with this name. `source` is the CTE that it pivots.

    SQLGlot takes the columns of a pivot with a name for columns of an outer query. A CTE for the
    pivot also keeps them apart from the columns that belong to an outer query.
    """
    select = scope.expression
    needs_all_columns = any(
        star.parent_select is select and not isinstance(star.parent, exp.Count)
        for star in select.find_all(exp.Star)
    ) or any(
        not column.table and not column.find_ancestor(exp.Pivot)
        for column in select.find_all(exp.Column)
    )
    # Without the name, DuckDB 1.2 would look for a missing column in the outer query
    selects = {
        column.parts[1].name: exp.column(column.parts[1].copy(), table=name.copy())
        for column in columns
    }

    alias = exp.TableAlias(this=name)
    pivoted = table.copy()
    pivoted.args["pivots"][-1].set("alias", alias.copy())
    if isinstance(pivoted, exp.Table) and not pivoted.alias_column_names:
        # SQLGlot before 30.24 can't find the columns of a pivoted table with another name
        pivoted.set("alias", None)
    cte = exp.CTE(
        this=exp.select(*([exp.Star()] if needs_all_columns else selects.values())).from_(pivoted),
        alias=alias.copy(),
    )

    if source:
        source_cte = source.expression.find_ancestor(exp.CTE)
        ctes, position = source_cte.parent, source_cte.index + 1
    else:
        while scope.parent and isinstance(scope.parent.expression, exp.Query):
            scope = scope.parent
        ctes, position = scope.expression.args.get("with_") or exp.With(), 0
        scope.expression.set("with_", ctes)
    ctes.set("expressions", [*ctes.expressions[:position], cte, *ctes.expressions[position:]])
    table.replace(exp.Table(this=name.copy(), alias=alias.copy()))
    select.set("reads_moved_pivot", True)


def unnest_subqueries_without_pivots(expression: exp.Expr) -> exp.Expr:
    """
    Turn subqueries into joins, except for correlated ones that read a pivot.

    For their conditions on an outer table, such as `src.x = 7`, SQLGlot would write `GROUP BY 7`.
    """
    from sqlglot.optimizer.scope import traverse_scope
    from sqlglot.optimizer.unnest_subqueries import unnest_subqueries

    correlated = [
        scope.expression
        for scope in traverse_scope(expression)
        if scope.external_columns
        and not scope.expression.args.get("limit")
        and (
            scope.pivots
            or any(s.args.get("reads_moved_pivot") for s in scope.expression.find_all(exp.Select))
        )
    ]
    for query in correlated:
        # SQLGlot before 30.34 returns duplicates for an IN with such a subquery in its SELECT list
        clause = query.find_ancestor(exp.Select, exp.From, exp.Join, exp.Where, exp.Having)
        for node in (query, clause):
            if isinstance(node, exp.Query):
                _keep_query(node)
    return remove_temporary_limits(unnest_subqueries(expression))


def _keep_query(query: exp.Query) -> None:
    if not query.args.get("limit"):
        # SQLGlot doesn't change a query with a limit
        limit = exp.Limit(expression=exp.Literal.number(1), temporary=True)
        query.set("limit", limit)


def remove_temporary_limits(expression: exp.Expr) -> exp.Expr:
    # SQLGlot can copy the queries with these limits
    for limit in list(expression.find_all(exp.Limit)):
        if limit.args.get("temporary"):
            limit.pop()
    return expression


# These are NULL if the aggregation in them is NULL
_NULL_WITH_AGGREGATION = (
    exp.Add,
    exp.Alias,
    exp.Cast,
    exp.Div,
    exp.Filter,
    exp.Mul,
    exp.Neg,
    exp.Paren,
    exp.Round,
    exp.Sub,
)


# Spark's PivotFirst only runs when every pivot aggregate resolves to one of these types;
# otherwise Spark falls back to conditional aggregation where missing COUNTs return 0.
_SPARK_PIVOT_FIRST_TYPES = (
    exp.DataType.Type.BOOLEAN,
    exp.DataType.Type.TINYINT,
    exp.DataType.Type.SMALLINT,
    exp.DataType.Type.INT,
    exp.DataType.Type.BIGINT,
    exp.DataType.Type.INT128,
    exp.DataType.Type.UTINYINT,
    exp.DataType.Type.USMALLINT,
    exp.DataType.Type.UINT,
    exp.DataType.Type.UBIGINT,
    exp.DataType.Type.UINT128,
    exp.DataType.Type.FLOAT,
    exp.DataType.Type.DOUBLE,
    exp.DataType.Type.DECIMAL,
)


def mark_spark_pivots(expression: exp.Expr, *, truncate_int_casts: t.Optional[bool] = None) -> None:
    """
    Mark Spark PIVOTs so DuckDB execution matches Spark's missing-group counts without
    mutating expressions emitted back to Spark SQL.
    """
    for pivot in expression.find_all(exp.Pivot):
        if pivot.unpivot:
            continue
        pivot.set("spark_pivot", True)
        if len(pivot.expressions) > 1:
            for aggregation in pivot.expressions:
                if not aggregation.alias:
                    if name := _count_name(aggregation):
                        aggregation.set("spark_count_name", name)
                    elif agg_name := _simple_agg_name(aggregation):
                        aggregation.meta["spark_agg_name"] = agg_name
                    else:
                        aggregation.meta["spark_known_agg_name"] = _duckdb_known_agg_suffix(
                            aggregation
                        )
        for column in pivot.args.get("columns") or []:
            # Spark's name for COUNT(*)
            column.set("this", column.name.replace("_count(*)", "_count(1)"))
        _sync_spark_pivot_columns(pivot, truncate_int_casts=truncate_int_casts)


def pivot_aggregates_query(pivot: exp.Pivot) -> t.Optional[exp.Select]:
    """Build a SELECT computing a PIVOT's aggregate expressions in its lexical CTE scope."""
    parent = pivot.parent
    if not isinstance(parent, (exp.Table, exp.Subquery)):
        return None
    pivots = list(parent.args.get("pivots") or [])
    if pivot not in pivots:
        return None
    source = parent.copy()
    prior_pivots = [p.copy() for p in pivots[: pivots.index(pivot)]]
    source.set("pivots", prior_pivots or None)
    probe = exp.select(*(agg.copy() for agg in pivot.expressions)).from_(source)

    layers: t.List[t.Tuple[t.List[exp.CTE], bool]] = []
    node: t.Optional[exp.Expr] = parent
    skip_with: t.Optional[exp.With] = None
    while node is not None:
        if isinstance(node, exp.CTE) and isinstance(node.parent, exp.With):
            with_node = node.parent
            ctes = list(with_node.expressions)
            pos = ctes.index(node)
            if pos > 0:
                layers.append(
                    ([c.copy() for c in ctes[:pos]], bool(with_node.args.get("recursive")))
                )
            skip_with = with_node
        elif isinstance(node, exp.Query):
            with_node = node.args.get("with_")
            if (
                isinstance(with_node, exp.With)
                and with_node is not skip_with
                and with_node.expressions
            ):
                layers.append(
                    (
                        [c.copy() for c in with_node.expressions],
                        bool(with_node.args.get("recursive")),
                    )
                )
        node = node.parent

    for ctes, recursive in layers:
        if probe.args.get("with_"):
            probe = exp.select("*").from_(probe.subquery())
        probe.set("with_", exp.With(expressions=ctes, recursive=recursive))
    return probe


_DUCKDB_PIVOT_FIRST_TYPEOF_NAMES = (
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
    "FLOAT",
    "DOUBLE",
)

_SIMPLE_DUCKDB_AGG_COLUMN_TYPES = (
    exp.Max,
    exp.Min,
    exp.Sum,
    exp.Avg,
    exp.AnyValue,
)


_PIVOT_INT_BOUNDS: t.Dict[exp.DataType.Type, t.Tuple[int, int]] = {
    exp.DataType.Type.TINYINT: (-(2**7), 2**7 - 1),
    exp.DataType.Type.SMALLINT: (-(2**15), 2**15 - 1),
    exp.DataType.Type.INT: (-(2**31), 2**31 - 1),
    exp.DataType.Type.BIGINT: (-(2**63), 2**63 - 1),
    exp.DataType.Type.UTINYINT: (0, 2**8 - 1),
    exp.DataType.Type.USMALLINT: (0, 2**16 - 1),
    exp.DataType.Type.UINT: (0, 2**32 - 1),
    exp.DataType.Type.UBIGINT: (0, 2**64 - 1),
}
_PIVOT_SIGNED_INT_ORDER: t.Tuple[exp.DataType.Type, ...] = (
    exp.DataType.Type.TINYINT,
    exp.DataType.Type.SMALLINT,
    exp.DataType.Type.INT,
    exp.DataType.Type.BIGINT,
)
_PIVOT_INT_DEC_PRECISION: t.Dict[exp.DataType.Type, int] = {
    exp.DataType.Type.TINYINT: 3,
    exp.DataType.Type.SMALLINT: 5,
    exp.DataType.Type.INT: 10,
    exp.DataType.Type.BIGINT: 20,
}
_PIVOT_THROUGH_DOUBLE = {
    exp.DataType.Type.TINYINT,
    exp.DataType.Type.SMALLINT,
    exp.DataType.Type.INT,
}
_PIVOT_STR_TYPES = {
    exp.DataType.Type.TEXT,
    exp.DataType.Type.VARCHAR,
    exp.DataType.Type.CHAR,
    exp.DataType.Type.NVARCHAR,
}
_PIVOT_INT_STR_RE = re.compile(r"^[+-]?[0-9]+$")
_PIVOT_DEC_STR_RE = re.compile(r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$")
_PIVOT_FLOAT_SUFFIX_RE = re.compile(
    r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?[dDfF]$"
)
_PIVOT_NONFINITE_STRS = frozenset(
    {"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}
)
_PIVOT_DATE_YMD_RE = re.compile(r"^(\d{4})-(\d{1,2})-(\d{1,2})(?:[T ].*)?$")
_PIVOT_DATE_YM_RE = re.compile(r"^(\d{4})-(\d{1,2})$")
_PIVOT_DATE_COMPACT_RE = re.compile(r"^\d{8}$")
_SPARK_MAX_DEC_PRECISION = 38
_DUCKDB_EXACT_INT_TYPEOF_NAMES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
)


def _format_proleptic_date(year: int, month: int, day: int) -> t.Optional[str]:
    if year < 0 or year > 9999 or month < 1 or month > 12 or day < 1:
        return None
    is_leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
    days_in_month = (31, 29 if is_leap else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)[month - 1]
    if day > days_in_month:
        return None
    return f"{year:04d}-{month:02d}-{day:02d}"


def _is_safe_try_cast(node: exp.Expr) -> bool:
    return type(node) is exp.TryCast and bool(node.args.get("safe"))


def _spark_decimal_ps(dec: Decimal) -> t.Tuple[int, int]:
    tup = dec.as_tuple()
    exponent = tup.exponent
    assert isinstance(exponent, int)
    scale = max(0, -exponent)
    sig_digits = len(tup.digits)
    if exponent > 0:
        sig_digits += exponent
    precision = max(sig_digits, scale) if dec != 0 else max(1, scale)
    return precision, scale


def _spark_decimal_adjust(precision: int, scale: int) -> t.Tuple[int, int]:
    if precision <= _SPARK_MAX_DEC_PRECISION:
        return precision, scale
    int_digits = precision - scale
    min_scale = min(scale, 6)
    adjusted_scale = max(_SPARK_MAX_DEC_PRECISION - int_digits, min_scale)
    return _SPARK_MAX_DEC_PRECISION, adjusted_scale


def _quantize_spark_decimal(dec: Decimal, precision: int, scale: int) -> t.Optional[Decimal]:
    if precision <= 0 or precision > _SPARK_MAX_DEC_PRECISION or scale < 0 or scale > precision:
        return None
    with localcontext() as ctx:
        ctx.prec = 100
        quant = Decimal(1) if scale == 0 else Decimal(10) ** (-scale)
        try:
            res = dec.quantize(quant, rounding=ROUND_HALF_UP)
            if res == 0:
                res = Decimal(0).quantize(quant)
            max_abs = Decimal(10) ** (precision - scale)
            if res.copy_abs() >= max_abs:
                return None
            return res
        except InvalidOperation:
            return None


def _to_float32(fv: float) -> t.Optional[float]:
    if not math.isfinite(fv):
        return None
    try:
        res = struct.unpack("!f", struct.pack("!f", fv))[0]
    except OverflowError:
        return None
    return res if math.isfinite(res) else None


def _to_float32_from_decimal(dec: Decimal) -> t.Optional[float]:
    """Single-rounded IEEE-754 binary32 conversion from an exact Decimal (avoids double-rounding)."""
    if not dec.is_finite():
        return None
    try:
        f64 = float(dec)
    except OverflowError:
        return None
    if not math.isfinite(f64):
        return None
    if f64 == 0.0:
        return 0.0
    bits64 = struct.unpack("!Q", struct.pack("!d", f64))[0]
    # Normal binary32 midpoint in float64 has trailing 29 bits == 0x1000_0000;
    # subnormals (abs < 2^-126) also check exact Fraction tie-breaking.
    if (bits64 & 0x1FFF_FFFF) == 0x1000_0000 or abs(f64) < 1.1754943508222875e-38:
        exact = Fraction(dec)
        f64_exact = Fraction(f64)
        if exact > f64_exact:
            f64 = math.nextafter(f64, math.inf)
        elif exact < f64_exact:
            f64 = math.nextafter(f64, -math.inf)
    res = _to_float32(f64)
    return 0.0 if res == 0.0 else res


def _canonical_decimal_str(dec: Decimal) -> str:
    text = format(dec, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("", "-0") else text


def _parse_spark_numeric_string(raw: str) -> t.Optional[Decimal]:
    s = raw.strip()
    if not _PIVOT_DEC_STR_RE.match(s):
        return None
    try:
        with localcontext() as ctx:
            ctx.prec = 100
            dec = Decimal(s)
    except InvalidOperation:
        return None
    return dec if dec.is_finite() else None


def _decimal_dtype(precision: int, scale: int) -> exp.DataType:
    return exp.DataType.build(f"DECIMAL({precision}, {scale})")


def _const_as_decimal(const: "_PivotConst") -> t.Optional[t.Tuple[Decimal, int, int]]:
    if const.kind == "decimal":
        dec = const.value
        if const.dtype is not None and const.dtype.this == exp.DataType.Type.DECIMAL:
            params = [p.name for p in const.dtype.expressions]
            if len(params) >= 2:
                try:
                    return dec, int(params[0]), int(params[1])
                except ValueError:
                    pass
        p, s = _spark_decimal_ps(dec)
        return dec, p, s
    if const.kind == "int":
        dtype_type = const.dtype.this if const.dtype is not None else exp.DataType.Type.INT
        p = _PIVOT_INT_DEC_PRECISION.get(dtype_type)
        if p is None:
            return None
        return Decimal(int(const.value)), p, 0
    return None


_JAVA17_INSIGNIFICANT_DIGITS_POW2: t.Tuple[int, ...] = (
    0,
    0,
    0,
    0,
    1,
    1,
    1,
    2,
    2,
    2,
    3,
    3,
    3,
    3,
    4,
    4,
    4,
    5,
    5,
    5,
    6,
    6,
    6,
    6,
    7,
    7,
    7,
    8,
    8,
    8,
    9,
    9,
    9,
    9,
    10,
    10,
    10,
    11,
    11,
    11,
    12,
    12,
    12,
    12,
    13,
    13,
    13,
    14,
    14,
    14,
    15,
    15,
    15,
    15,
    16,
    16,
    16,
    17,
    17,
    17,
    18,
    18,
    18,
    19,
)

_JAVA17_N_5_BITS: t.Tuple[int, ...] = (
    0,
    3,
    5,
    7,
    10,
    12,
    14,
    17,
    19,
    21,
    24,
    26,
    28,
    31,
    33,
    35,
    38,
    40,
    42,
    45,
    47,
    49,
    52,
    54,
    56,
    59,
    61,
)


def _s32(x: int) -> int:
    x &= 0xFFFFFFFF
    return x - 0x100000000 if x >= 0x80000000 else x


def _s64(x: int) -> int:
    x &= 0xFFFFFFFFFFFFFFFF
    return x - 0x10000000000000000 if x >= 0x8000000000000000 else x


def _format_java17_chars(neg: bool, digits: str, dec_exp: int) -> str:
    sign = "-" if neg else ""
    n = len(digits)
    if 0 < dec_exp < 8:
        if n < dec_exp:
            return f"{sign}{digits}{'0' * (dec_exp - n)}.0"
        if n == dec_exp:
            return f"{sign}{digits}.0"
        return f"{sign}{digits[:dec_exp]}.{digits[dec_exp:]}"
    if -3 < dec_exp <= 0:
        return f"{sign}0.{'0' * (-dec_exp)}{digits}"
    mant = f"{digits[0]}.{digits[1:]}" if n > 1 else f"{digits[0]}.0"
    return f"{sign}{mant}E{dec_exp - 1}"


def _java17_dtoa(neg: bool, bin_exp: int, fract_bits: int, n_fract_bits: int) -> str:
    """
    Pure-Python implementation of OpenJDK 17 FloatingDecimal.BinaryToASCIIBuffer.dtoa
    (used by Spark 4.x on Java 17 for Float.toString, Double.toString, and BigDecimal.valueOf).
    """
    tail_zeros = (fract_bits & -fract_bits).bit_length() - 1
    n_sig_bits = 53 - tail_zeros
    n_tiny_bits = max(0, n_sig_bits - bin_exp - 1)
    if -21 <= bin_exp <= 62 and n_tiny_bits == 0:
        insig = 0
        if bin_exp > n_fract_bits:
            idx = bin_exp - n_fract_bits - 1
            if 1 < idx < len(_JAVA17_INSIGNIFICANT_DIGITS_POW2):
                insig = _JAVA17_INSIGNIFICANT_DIGITS_POW2[idx]
        val = (fract_bits << (bin_exp - 52)) if bin_exp >= 52 else (fract_bits >> (52 - bin_exp))
        dec_exp = 0
        if insig:
            pow10 = 10**insig
            val, rem = divmod(val, pow10)
            dec_exp += insig
            if rem >= (pow10 >> 1):
                val += 1
        while val % 10 == 0:
            val //= 10
            dec_exp += 1
        digits_s = str(val)
        return _format_java17_chars(neg, digits_s, dec_exp + len(digits_s))

    d2 = struct.unpack(
        ">d", struct.pack(">Q", 0x3FF0000000000000 | (fract_bits & 0xFFFFFFFFFFFFF))
    )[0]
    d = (d2 - 1.5) * 0.289529654 + 0.176091259 + bin_exp * 0.301029995663981
    dec_exp = math.floor(d)

    b5 = max(0, -dec_exp)
    b2 = b5 + n_tiny_bits + bin_exp
    s5 = max(0, dec_exp)
    s2 = s5 + n_tiny_bits
    m5 = b5
    m2 = b2 - n_fract_bits

    fract_bits >>= tail_zeros
    b2 -= n_sig_bits - 1
    common2 = min(b2, s2)
    b2 -= common2
    s2 -= common2
    m2 -= common2
    if n_sig_bits == 1:
        m2 -= 1
    if m2 < 0:
        b2 -= m2
        s2 -= m2
        m2 = 0

    b_bits = n_sig_bits + b2 + (_JAVA17_N_5_BITS[b5] if b5 < 27 else b5 * 3)
    ten_s_bits = s2 + 1 + (_JAVA17_N_5_BITS[s5 + 1] if (s5 + 1) < 27 else (s5 + 1) * 3)
    use_big = b_bits >= 64 or ten_s_bits >= 64
    wrap: t.Optional[t.Callable[[int], int]] = (
        None if use_big else (_s32 if (b_bits < 32 and ten_s_bits < 32) else _s64)
    )

    b_val = (fract_bits * (5**b5)) << b2
    s_val = (5**s5) << s2
    m_val = (5**m5) << m2
    tens = s_val * 10

    digits: t.List[int] = []
    q, rem = divmod(b_val, s_val)
    b_val = rem * 10
    m_val = m_val * 10 if wrap is None else wrap(m_val * 10)
    low = b_val < m_val
    high = (b_val + m_val >= tens) if wrap is None else (wrap(b_val + m_val) > tens)
    if q == 0 and not high:
        dec_exp -= 1
    else:
        digits.append(q)

    if dec_exp < -3 or dec_exp >= 8:
        low = False
        high = False

    while not low and not high:
        q, rem = divmod(b_val, s_val)
        b_val = rem * 10
        m_val = m_val * 10 if wrap is None else wrap(m_val * 10)
        if wrap is not None and m_val <= 0:
            low = True
            high = True
        else:
            low = b_val < m_val
            high = (b_val + m_val >= tens) if wrap is None else (wrap(b_val + m_val) > tens)
        digits.append(q)

    if wrap is None:
        diff = ((b_val << 1) - tens) if (high and low) else 0
    else:
        diff = wrap(wrap(b_val << 1) - tens)
    if high:
        if not low or diff > 0 or (diff == 0 and (digits[-1] & 1)):
            i = len(digits) - 1
            while i > 0 and digits[i] == 9:
                digits[i] = 0
                i -= 1
            if digits[i] == 9:
                dec_exp += 1
                digits[0] = 1
            else:
                digits[i] += 1

    return _format_java17_chars(neg, "".join(str(dig) for dig in digits), dec_exp + 1)


def _format_spark_float32(fv: float) -> str:
    """Format a finite IEEE-754 binary32 value matching OpenJDK 17 / Spark Float.toString."""
    bits = struct.unpack(">I", struct.pack(">f", fv))[0]
    neg = bool(bits >> 31)
    exp_bits = (bits >> 23) & 0xFF
    frac = bits & 0x7FFFFF
    if exp_bits == 0 and frac == 0:
        return "-0.0" if neg else "0.0"
    if exp_bits == 0:
        lz = 32 - frac.bit_length()
        shift = lz - 8
        return _java17_dtoa(neg, 1 - shift - 127, (frac << shift) << 29, 32 - lz)
    return _java17_dtoa(neg, exp_bits - 127, (frac | 0x800000) << 29, 24)


def _format_spark_float64(fv: float) -> str:
    """Format a finite IEEE-754 binary64 value matching OpenJDK 17 / Spark Double.toString."""
    bits = struct.unpack(">Q", struct.pack(">d", fv))[0]
    neg = bool(bits >> 63)
    exp_bits = (bits >> 52) & 0x7FF
    frac = bits & 0xFFFFFFFFFFFFF
    if exp_bits == 0 and frac == 0:
        return "-0.0" if neg else "0.0"
    if exp_bits == 0:
        lz = 64 - frac.bit_length()
        shift = lz - 11
        return _java17_dtoa(neg, 1 - shift - 1023, frac << shift, 64 - lz)
    return _java17_dtoa(neg, exp_bits - 1023, frac | 0x10000000000000, 53)


class _PivotConst:
    __slots__ = ("kind", "value", "dtype", "explicit_dtype")

    def __init__(
        self,
        kind: str,
        value: t.Any,
        dtype: t.Optional[exp.DataType] = None,
        *,
        explicit_dtype: bool = False,
    ) -> None:
        self.kind = kind
        self.value = value
        self.dtype = dtype
        self.explicit_dtype = explicit_dtype

    @property
    def label(self) -> str:
        if self.kind == "null":
            return "null"
        if self.kind == "bool":
            return "true" if self.value else "false"
        if self.kind == "int":
            return str(self.value)
        if self.kind == "decimal":
            return format(self.value, "f")
        if self.kind == "float32":
            return _format_spark_float32(float(self.value))
        if self.kind == "float64":
            return _format_spark_float64(float(self.value))
        if self.kind == "date":
            return str(self.value)
        return str(self.value)

    @property
    def canonical_num(self) -> t.Optional[str]:
        if self.kind == "int":
            return str(self.value)
        if self.kind == "decimal":
            text = format(self.value, "f")
            if "." in text:
                text = text.rstrip("0").rstrip(".")
            return "0" if text in ("", "-0") else text
        return None

    def to_duckdb_expr(self) -> exp.Expr:
        if self.kind == "null":
            base: exp.Expr = exp.null()
        elif self.kind == "bool":
            return exp.Boolean(this=bool(self.value))
        elif self.kind == "int":
            iv = int(self.value)
            base = exp.Literal.number(iv) if iv >= 0 else exp.Neg(this=exp.Literal.number(-iv))
        elif self.kind == "decimal":
            text = format(self.value, "f")
            base = (
                exp.Neg(this=exp.Literal.number(text[1:]))
                if text.startswith("-")
                else exp.Literal.number(text)
            )
        elif self.kind == "float32":
            fv = float(self.value)
            is_neg = math.copysign(1.0, fv) < 0
            dtype = self.dtype.copy() if self.dtype is not None else exp.DataType.build("FLOAT")
            if fv == 0.0 and is_neg:
                return exp.cast(exp.Literal.string("-0.0"), dtype)
            text = _format_spark_float32(abs(fv))
            base = exp.Neg(this=exp.Literal.number(text)) if is_neg else exp.Literal.number(text)
            return exp.cast(base, dtype)
        elif self.kind == "float64":
            fv = float(self.value)
            is_neg = math.copysign(1.0, fv) < 0
            dtype = self.dtype.copy() if self.dtype is not None else exp.DataType.build("DOUBLE")
            if fv == 0.0 and is_neg:
                return exp.cast(exp.Literal.string("-0.0"), dtype)
            text = _format_spark_float64(abs(fv))
            base = exp.Neg(this=exp.Literal.number(text)) if is_neg else exp.Literal.number(text)
            if self.explicit_dtype or ("e" not in text.lower()):
                return exp.cast(base, dtype)
            return base
        elif self.kind == "date":
            return exp.cast(
                exp.Literal.string(str(self.value)),
                self.dtype.copy() if self.dtype is not None else exp.DataType.build("DATE"),
            )
        else:
            base = exp.Literal.string(str(self.value))

        if self.explicit_dtype and self.dtype is not None:
            return exp.cast(base, self.dtype.copy())
        return base


def _eval_numeric_literal(raw: str, *, negated: bool = False) -> t.Optional[_PivotConst]:
    signed_raw = f"-{raw}" if negated else raw
    if raw.isdigit():
        iv = int(signed_raw)
        int_lo, int_hi = _PIVOT_INT_BOUNDS[exp.DataType.Type.INT]
        if int_lo <= iv <= int_hi:
            return _PivotConst("int", iv, exp.DataType(this=exp.DataType.Type.INT))
        big_lo, big_hi = _PIVOT_INT_BOUNDS[exp.DataType.Type.BIGINT]
        if big_lo <= iv <= big_hi:
            return _PivotConst("int", iv, exp.DataType(this=exp.DataType.Type.BIGINT))
        digits = raw.lstrip("0") or "0"
        if len(digits) > _SPARK_MAX_DEC_PRECISION:
            return None
        dec = Decimal(signed_raw)
        return _PivotConst("decimal", dec, _decimal_dtype(len(digits), 0))
    if "e" in raw.lower():
        try:
            fv = float(signed_raw)
        except ValueError:
            return None
        if not math.isfinite(fv):
            return None
        return _PivotConst("float64", fv, exp.DataType(this=exp.DataType.Type.DOUBLE))
    try:
        dec = Decimal(signed_raw)
    except InvalidOperation:
        return None
    if not dec.is_finite():
        return None
    if dec == 0:
        dec = dec.copy_abs()
    p, s = _spark_decimal_ps(dec)
    if p > _SPARK_MAX_DEC_PRECISION:
        return None
    return _PivotConst("decimal", dec, _decimal_dtype(p, s))


def _common_signed_int_type(left: _PivotConst, right: _PivotConst) -> t.Optional[exp.DataType.Type]:
    lt = left.dtype.this if left.dtype is not None else exp.DataType.Type.INT
    rt = right.dtype.this if right.dtype is not None else exp.DataType.Type.INT
    if lt not in _PIVOT_SIGNED_INT_ORDER or rt not in _PIVOT_SIGNED_INT_ORDER:
        return None
    return _PIVOT_SIGNED_INT_ORDER[
        max(_PIVOT_SIGNED_INT_ORDER.index(lt), _PIVOT_SIGNED_INT_ORDER.index(rt))
    ]


def eval_pivot_constant(
    node: exp.Expr, *, truncate_int_casts: t.Optional[bool] = None
) -> t.Optional[_PivotConst]:
    """
    Pure-Python deterministic evaluator for literal constant Spark PIVOT IN expressions.

    Models Spark ANSI integer widths/overflows, exact 38-digit DECIMAL precision/scale,
    IEEE-754 FLOAT32 vs DOUBLE semantics, Spark DATE parsing, and bounded deterministic ABS.
    Never binds or executes user SQL and returns None whenever exact Spark semantics cannot
    be established (including overflows, division by zero, NaN/Infinity, uncertain date strings,
    columns, subqueries, lambdas, or opaque/volatile functions).
    """
    if isinstance(node, exp.Paren):
        return eval_pivot_constant(node.this, truncate_int_casts=truncate_int_casts)
    if isinstance(node, exp.Null):
        return _PivotConst("null", None, None)
    if isinstance(node, exp.Boolean):
        return _PivotConst("bool", bool(node.this), None)
    if isinstance(node, exp.Literal):
        if node.is_string:
            return _PivotConst("str", node.this, None)
        if node.is_number:
            return _eval_numeric_literal(node.this, negated=False)
        return None
    if isinstance(node, exp.Neg):
        if isinstance(node.this, exp.Literal) and node.this.is_number:
            return _eval_numeric_literal(node.this.this, negated=True)
        inner = eval_pivot_constant(node.this, truncate_int_casts=truncate_int_casts)
        if inner is None:
            return None
        if inner.kind == "null":
            return _PivotConst("null", None, inner.dtype, explicit_dtype=inner.explicit_dtype)
        if inner.kind == "int":
            dtype = inner.dtype or exp.DataType(this=exp.DataType.Type.INT)
            bounds = _PIVOT_INT_BOUNDS.get(dtype.this)
            if bounds is None:
                return None
            nv = -int(inner.value)
            if nv < bounds[0] or nv > bounds[1]:
                return None
            return _PivotConst("int", nv, dtype, explicit_dtype=inner.explicit_dtype)
        if inner.kind == "decimal":
            nv_d = inner.value.copy_negate()
            if nv_d == 0:
                nv_d = nv_d.copy_abs()
            return _PivotConst(
                "decimal",
                nv_d,
                inner.dtype,
                explicit_dtype=inner.explicit_dtype,
            )
        if inner.kind in ("float32", "float64"):
            return _PivotConst(
                inner.kind,
                -float(inner.value),
                inner.dtype,
                explicit_dtype=inner.explicit_dtype,
            )
        return None
    if isinstance(node, exp.Abs):
        inner = eval_pivot_constant(node.this, truncate_int_casts=truncate_int_casts)
        if inner is None:
            return None
        if inner.kind == "null":
            return _PivotConst("null", None, inner.dtype, explicit_dtype=inner.explicit_dtype)
        if inner.kind == "int":
            dtype = inner.dtype or exp.DataType(this=exp.DataType.Type.INT)
            bounds = _PIVOT_INT_BOUNDS.get(dtype.this)
            if bounds is None:
                return None
            av = abs(int(inner.value))
            if av < bounds[0] or av > bounds[1]:
                return None
            return _PivotConst("int", av, dtype, explicit_dtype=inner.explicit_dtype)
        if inner.kind == "decimal":
            return _PivotConst(
                "decimal",
                inner.value.copy_abs(),
                inner.dtype,
                explicit_dtype=inner.explicit_dtype,
            )
        if inner.kind in ("float32", "float64"):
            return _PivotConst(
                inner.kind,
                abs(float(inner.value)),
                inner.dtype,
                explicit_dtype=inner.explicit_dtype,
            )
        return None
    if isinstance(node, (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.IntDiv, exp.Mod)):
        left = eval_pivot_constant(node.this, truncate_int_casts=truncate_int_casts)
        right = eval_pivot_constant(node.expression, truncate_int_casts=truncate_int_casts)
        if left is None or right is None:
            return None
        if left.kind == "null" or right.kind == "null":
            return _PivotConst("null", None, None)
        num_kinds = ("int", "decimal", "float32", "float64")
        if left.kind not in num_kinds or right.kind not in num_kinds:
            return None

        if isinstance(node, exp.IntDiv):
            big_lo, big_hi = _PIVOT_INT_BOUNDS[exp.DataType.Type.BIGINT]
            if left.kind == "int" and right.kind == "int":
                li, ri = int(left.value), int(right.value)
                if ri == 0:
                    return None
                sign = -1 if (li < 0) ^ (ri < 0) else 1
                q = sign * (abs(li) // abs(ri))
                if q < big_lo or q > big_hi:
                    return None
                return _PivotConst("int", q, exp.DataType(this=exp.DataType.Type.BIGINT))
            if left.kind in ("int", "decimal") and right.kind in ("int", "decimal"):
                l_dec = _const_as_decimal(left)
                r_dec = _const_as_decimal(right)
                if l_dec is None or r_dec is None or r_dec[0] == 0:
                    return None
                with localcontext() as ctx:
                    ctx.prec = 100
                    q = int((l_dec[0] / r_dec[0]).to_integral_value(rounding=ROUND_DOWN))
                if q < big_lo or q > big_hi:
                    return None
                return _PivotConst("int", q, exp.DataType(this=exp.DataType.Type.BIGINT))
            return None

        if isinstance(node, exp.Mod):
            if left.kind == "int" and right.kind == "int":
                res_type = _common_signed_int_type(left, right)
                if res_type is None:
                    return None
                li, ri = int(left.value), int(right.value)
                if ri == 0:
                    return None
                sign = -1 if (li < 0) ^ (ri < 0) else 1
                q = sign * (abs(li) // abs(ri))
                rem = li - q * ri
                lo, hi = _PIVOT_INT_BOUNDS[res_type]
                if rem < lo or rem > hi:
                    return None
                return _PivotConst("int", rem, exp.DataType(this=res_type))
            if left.kind in ("int", "decimal") and right.kind in ("int", "decimal"):
                l_dec = _const_as_decimal(left)
                r_dec = _const_as_decimal(right)
                if l_dec is None or r_dec is None or r_dec[0] == 0:
                    return None
                ld, p1, s1 = l_dec
                rd, p2, s2 = r_dec
                rs = max(s1, s2)
                rp = min(p1 - s1, p2 - s2) + rs
                rp, rs = _spark_decimal_adjust(rp, rs)
                with localcontext() as ctx:
                    ctx.prec = 100
                    q_dec = (ld / rd).to_integral_value(rounding=ROUND_DOWN)
                    raw_rem = ld - q_dec * rd
                rem_d = _quantize_spark_decimal(raw_rem, rp, rs)
                if rem_d is None:
                    return None
                return _PivotConst("decimal", rem_d, _decimal_dtype(rp, rs))
            return None

        if isinstance(node, exp.Div):
            if "float32" in (left.kind, right.kind) or "float64" in (left.kind, right.kind):
                lv, rv = float(left.value), float(right.value)
                if rv == 0.0:
                    return None
                res_f = lv / rv
                if not math.isfinite(res_f):
                    return None
                return _PivotConst("float64", res_f, exp.DataType(this=exp.DataType.Type.DOUBLE))
            if left.kind == "int" and right.kind == "int":
                lv, rv = float(left.value), float(right.value)
                if rv == 0.0:
                    return None
                res_f = lv / rv
                if not math.isfinite(res_f):
                    return None
                return _PivotConst("float64", res_f, exp.DataType(this=exp.DataType.Type.DOUBLE))
            l_dec = _const_as_decimal(left)
            r_dec = _const_as_decimal(right)
            if l_dec is None or r_dec is None or r_dec[0] == 0:
                return None
            ld, p1, s1 = l_dec
            rd, p2, s2 = r_dec
            s = max(6, s1 + p2 + 1)
            p = p1 - s1 + s2 + s
            rp, rs = _spark_decimal_adjust(p, s)
            with localcontext() as ctx:
                ctx.prec = 100
                raw_q = ld / rd
            res_d = _quantize_spark_decimal(raw_q, rp, rs)
            if res_d is None:
                return None
            return _PivotConst("decimal", res_d, _decimal_dtype(rp, rs), explicit_dtype=True)

        # Add, Sub, Mul
        if "float64" in (left.kind, right.kind):
            lv, rv = float(left.value), float(right.value)
            res_f = (
                lv + rv
                if isinstance(node, exp.Add)
                else (lv - rv if isinstance(node, exp.Sub) else lv * rv)
            )
            if not math.isfinite(res_f):
                return None
            return _PivotConst("float64", res_f, exp.DataType(this=exp.DataType.Type.DOUBLE))
        if "float32" in (left.kind, right.kind):
            if left.kind != "float32" or right.kind != "float32":
                return None
            lv, rv = float(left.value), float(right.value)
            raw_f = (
                lv + rv
                if isinstance(node, exp.Add)
                else (lv - rv if isinstance(node, exp.Sub) else lv * rv)
            )
            f32 = _to_float32(raw_f)
            if f32 is None:
                return None
            return _PivotConst("float32", f32, exp.DataType(this=exp.DataType.Type.FLOAT))
        if "decimal" in (left.kind, right.kind):
            l_dec = _const_as_decimal(left)
            r_dec = _const_as_decimal(right)
            if l_dec is None or r_dec is None:
                return None
            ld, p1, s1 = l_dec
            rd, p2, s2 = r_dec
            if isinstance(node, exp.Mul):
                p, s = p1 + p2 + 1, s1 + s2
            else:
                s = max(s1, s2)
                p = max(p1 - s1, p2 - s2) + s + 1
            rp, rs = _spark_decimal_adjust(p, s)
            with localcontext() as ctx:
                ctx.prec = 100
                raw_d = (
                    ld + rd
                    if isinstance(node, exp.Add)
                    else (ld - rd if isinstance(node, exp.Sub) else ld * rd)
                )
            res_d = _quantize_spark_decimal(raw_d, rp, rs)
            if res_d is None:
                return None
            return _PivotConst("decimal", res_d, _decimal_dtype(rp, rs))

        res_type = _common_signed_int_type(left, right)
        if res_type is None:
            return None
        li, ri = int(left.value), int(right.value)
        res_i = (
            li + ri
            if isinstance(node, exp.Add)
            else (li - ri if isinstance(node, exp.Sub) else li * ri)
        )
        lo, hi = _PIVOT_INT_BOUNDS[res_type]
        if res_i < lo or res_i > hi:
            return None
        return _PivotConst("int", res_i, exp.DataType(this=res_type))

    if isinstance(node, exp.Cast):
        is_try = _is_safe_try_cast(node)
        to = node.to
        inner = eval_pivot_constant(node.this, truncate_int_casts=truncate_int_casts)
        if inner is None:
            return None
        if inner.kind == "null":
            return _PivotConst("null", None, to, explicit_dtype=True)
        target = to.this
        if target in _PIVOT_INT_BOUNDS:
            lo, hi = _PIVOT_INT_BOUNDS[target]
            if inner.kind == "int":
                iv = int(inner.value)
            elif inner.kind == "bool":
                iv = 1 if inner.value else 0
            elif inner.kind == "str":
                s = inner.value.strip()
                if not _PIVOT_INT_STR_RE.match(s):
                    return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                iv = int(s)
            elif inner.kind in ("decimal", "float32", "float64"):
                eff_trunc = node.args.get("truncates")
                if eff_trunc is None:
                    eff_trunc = truncate_int_casts
                else:
                    eff_trunc = bool(eff_trunc)
                if inner.kind == "decimal":
                    dec = inner.value
                    with localcontext() as ctx:
                        ctx.prec = 100
                        trunc_d = dec.to_integral_value(rounding=ROUND_DOWN)
                        is_exact_int = dec == trunc_d
                        if eff_trunc is None and not is_exact_int:
                            return None
                        if eff_trunc is False:
                            iv = int(dec.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
                        elif target in _PIVOT_THROUGH_DOUBLE:
                            fv = float(dec)
                            if not math.isfinite(fv):
                                return (
                                    _PivotConst("null", None, to, explicit_dtype=True)
                                    if is_try
                                    else None
                                )
                            iv = int(math.trunc(fv))
                        else:
                            iv = int(trunc_d)
                else:
                    fv = float(inner.value)
                    if not math.isfinite(fv):
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    is_exact_int = fv == math.trunc(fv)
                    if eff_trunc is None and not is_exact_int:
                        return None
                    if eff_trunc is False:
                        with localcontext() as ctx:
                            ctx.prec = 100
                            iv = int(
                                Decimal(str(fv)).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
                            )
                    else:
                        iv = int(math.trunc(fv))
            else:
                return None
            if iv < lo or iv > hi:
                return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
            return _PivotConst("int", iv, to, explicit_dtype=True)
        if target == exp.DataType.Type.DECIMAL:
            params = [p.name for p in to.expressions]
            try:
                precision = int(params[0]) if len(params) >= 1 else 10
                scale = int(params[1]) if len(params) >= 2 else 0
            except ValueError:
                return None
            if (
                precision <= 0
                or precision > _SPARK_MAX_DEC_PRECISION
                or scale < 0
                or scale > precision
            ):
                return None
            try:
                if inner.kind == "int":
                    dec = Decimal(inner.value)
                elif inner.kind == "decimal":
                    dec = inner.value
                elif inner.kind in ("float32", "float64"):
                    fv = float(inner.value)
                    if not math.isfinite(fv):
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    dec = Decimal(0) if fv == 0.0 else Decimal(_format_spark_float64(fv))
                elif inner.kind == "str":
                    s = inner.value.strip()
                    if not _PIVOT_DEC_STR_RE.match(s):
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    dec = Decimal(s)
                    if not dec.is_finite():
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                else:
                    return None
            except InvalidOperation:
                return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
            res_d = _quantize_spark_decimal(dec, precision, scale)
            if res_d is None:
                return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
            return _PivotConst("decimal", res_d, to, explicit_dtype=True)
        if target in (exp.DataType.Type.FLOAT, exp.DataType.Type.DOUBLE):
            try:
                if inner.kind in ("int", "decimal", "float32", "float64"):
                    fv = float(inner.value)
                elif inner.kind == "str":
                    s = inner.value.strip()
                    if s.lower() in _PIVOT_NONFINITE_STRS or _PIVOT_FLOAT_SUFFIX_RE.match(s):
                        return None
                    if not _PIVOT_DEC_STR_RE.match(s):
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    fv = float(s)
                else:
                    return None
            except ValueError:
                return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
            # Never fold NaN or +/-Infinity to NULL; preserve the engine expression instead.
            if not math.isfinite(fv):
                return None
            if target == exp.DataType.Type.FLOAT:
                f32 = _to_float32(fv)
                if f32 is None:
                    return None
                return _PivotConst("float32", f32, to, explicit_dtype=True)
            return _PivotConst("float64", fv, to, explicit_dtype=True)
        if target == exp.DataType.Type.BOOLEAN:
            if inner.kind == "bool":
                bv = bool(inner.value)
            elif inner.kind in ("int", "decimal", "float32", "float64"):
                bv = inner.value != 0
            elif inner.kind == "str":
                low = inner.value.strip().lower()
                if low in ("true", "t", "1", "y", "yes"):
                    bv = True
                elif low in ("false", "f", "0", "n", "no"):
                    bv = False
                else:
                    return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
            else:
                return None
            return _PivotConst("bool", bv, to, explicit_dtype=True)
        if target == exp.DataType.Type.DATE:
            if inner.kind == "date":
                return _PivotConst("date", inner.value, to, explicit_dtype=True)
            if inner.kind == "str":
                s = inner.value.strip()
                if m := _PIVOT_DATE_YMD_RE.match(s):
                    dv = _format_proleptic_date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
                    if dv is None:
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    return _PivotConst("date", dv, to, explicit_dtype=True)
                if m := _PIVOT_DATE_YM_RE.match(s):
                    dv = _format_proleptic_date(int(m.group(1)), int(m.group(2)), 1)
                    if dv is None:
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    return _PivotConst("date", dv, to, explicit_dtype=True)
                if _PIVOT_DATE_COMPACT_RE.match(s) or (
                    s and not s[0].isdigit() and s[0] not in "+-"
                ):
                    return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                return None
            return None
        if target in _PIVOT_STR_TYPES:
            return _PivotConst("str", inner.label, to, explicit_dtype=True)
        return None
    return None


def _sync_spark_pivot_columns(
    pivot: exp.Pivot, *, truncate_int_casts: t.Optional[bool] = None
) -> None:
    """
    Update ONLY `pivot.args["columns"]` metadata for unaliased constant PIVOT IN values without
    mutating `field.expressions`, so Spark exports retain the exact original Spark SQL while
    SQLGlot qualification resolves Spark's typed output column names.
    """
    if len(pivot.fields) != 1 or not isinstance(pivot.fields[0], exp.In):
        return
    field = pivot.fields[0]
    if not field.expressions:
        return
    prefixes: t.List[str] = []
    any_updated = False
    float_consts: t.Dict[int, t.Tuple[str, float]] = {}
    for idx, val in enumerate(field.expressions):
        inner = val.this if isinstance(val, exp.PivotAlias) else val
        const = eval_pivot_constant(inner, truncate_int_casts=truncate_int_casts)
        if const is not None and const.kind in ("float32", "float64"):
            float_consts[idx] = (const.kind, float(const.value))
        if isinstance(val, exp.PivotAlias) or _is_canonical_simple_pivot_val(val):
            prefixes.append(val.alias_or_name)
            continue
        if const is not None and const.label != val.alias_or_name:
            prefixes.append(const.label)
            any_updated = True
        else:
            prefixes.append(val.alias_or_name)
    if float_consts:
        pivot.meta["spark_pivot_float_consts"] = (len(field.expressions), float_consts)
    if not any_updated:
        return
    agg_names = (
        [
            n.replace("count(*)", "count(1)")
            for n in pivot_column_names(pivot.expressions, dialect="spark")
        ]
        if len(pivot.expressions) > 1
        else []
    )
    new_cols: t.List[exp.Expr] = []
    for prefix in prefixes:
        if agg_names:
            for agg_name in agg_names:
                new_cols.append(exp.to_identifier(f"{prefix}_{agg_name}", quoted=True))
        else:
            new_cols.append(exp.to_identifier(prefix, quoted=True))
    pivot.set("columns", new_cols)


def _sanitize_strict_pivot_casts_for_duckdb(
    val: exp.Expr, *, truncate_int_casts: t.Optional[bool]
) -> t.Tuple[exp.Expr, bool]:
    """
    Preserve strict Spark CAST(...) semantics on DuckDB output:
    1. Convert Spark's `TryCast(safe=None)` into strict DuckDB `CAST(...)`.
    2. For strict numeric CASTs whose literal string contains underscores rejected by Spark's
       numeric grammar (e.g. `CAST('1_000' AS DECIMAL(38, 0))`), replace the literal on the
       DuckDB-only copy so DuckDB raises a ConversionException rather than permissively parsing
       embedded underscores.
    """
    strict_val = val.copy()
    changed = False
    for c in reversed(list(strict_val.find_all(exp.Cast, bfs=False))):
        if _is_safe_try_cast(c):
            continue
        if type(c) is exp.TryCast:
            new_c = exp.Cast(this=c.this.copy(), to=c.to.copy())
            if c is strict_val:
                strict_val = new_c
            else:
                c.replace(new_c)
            c = new_c
            changed = True
        target = c.to.this
        if target in _PIVOT_INT_BOUNDS or target in (
            exp.DataType.Type.DECIMAL,
            exp.DataType.Type.FLOAT,
            exp.DataType.Type.DOUBLE,
        ):
            inner = eval_pivot_constant(c.this, truncate_int_casts=truncate_int_casts)
            if inner is not None and inner.kind == "str" and "_" in inner.value:
                s = inner.value.strip()
                valid = (
                    bool(_PIVOT_INT_STR_RE.match(s))
                    if target in _PIVOT_INT_BOUNDS
                    else bool(_PIVOT_DEC_STR_RE.match(s))
                )
                if not valid:
                    c.set(
                        "this", exp.Literal.string(f"invalid Spark numeric literal: {inner.value}")
                    )
                    changed = True
    return strict_val, changed


def _is_canonical_simple_pivot_val(val: exp.Expr) -> bool:
    if isinstance(val, (exp.Null, exp.Boolean)):
        return True
    if isinstance(val, exp.Literal):
        if val.is_number and "e" in val.this.lower():
            return False
        return True
    if isinstance(val, exp.Neg) and isinstance(val.this, exp.Literal) and val.this.is_number:
        if "e" in val.this.this.lower():
            return False
        if val.this.this.replace("0", "").replace(".", "") == "":
            return False
        return True
    if isinstance(val, exp.Cast) and type(val) is exp.Cast:
        if isinstance(val.this, (exp.Null, exp.Literal)):
            if val.to.this == exp.DataType.Type.DATE and val.this.is_string:
                return True
    return False


def fold_pivot_in_constants(
    expression: exp.Expr,
    *,
    truncate_int_casts: t.Optional[bool] = None,
    only_truncating_int_casts: bool = False,
) -> None:
    """
    Fold deterministic literal constant expressions in PIVOT IN lists into canonical typed values
    for DuckDB SQL generation (never called on the shared input AST, so Spark exports stay intact).
    """
    for pivot in expression.find_all(exp.Pivot):
        if pivot.unpivot:
            continue
        if not only_truncating_int_casts and not pivot.args.get("spark_pivot"):
            continue
        if len(pivot.fields) != 1 or not isinstance(pivot.fields[0], exp.In):
            continue
        field = pivot.fields[0]
        saved_floats: t.Dict[int, t.Tuple[str, float]] = {}
        if not only_truncating_int_casts:
            saved_meta = pivot.meta.get("spark_pivot_float_consts")
            if (
                isinstance(saved_meta, tuple)
                and len(saved_meta) == 2
                and saved_meta[0] == len(field.expressions)
                and isinstance(saved_meta[1], dict)
            ):
                saved_floats = saved_meta[1]
        new_exprs: t.List[exp.Expr] = []
        changed = False
        for idx, val in enumerate(field.expressions):
            if isinstance(val, exp.PivotAlias):
                inner = val.this
                explicit_alias = val.args.get("alias")
            else:
                inner = val
                explicit_alias = None

            if only_truncating_int_casts:
                has_trunc_int = any(
                    type(c) in (exp.Cast, exp.TryCast)
                    and c.args.get("truncates", bool(truncate_int_casts))
                    and c.to.this in _PIVOT_INT_BOUNDS
                    for c in inner.find_all(exp.Cast)
                )
                if not has_trunc_int:
                    new_exprs.append(val)
                    continue

            saved_float = saved_floats.get(idx)
            if saved_float is not None:
                s_kind, s_fv = saved_float
                const: t.Optional[_PivotConst] = _PivotConst(
                    s_kind,
                    s_fv,
                    exp.DataType.build("FLOAT" if s_kind == "float32" else "DOUBLE"),
                    explicit_dtype=True,
                )
            else:
                const = eval_pivot_constant(inner, truncate_int_casts=truncate_int_casts)
            if const is None:
                strict_val, strict_changed = _sanitize_strict_pivot_casts_for_duckdb(
                    val, truncate_int_casts=truncate_int_casts
                )
                if strict_changed:
                    new_exprs.append(strict_val)
                    changed = True
                else:
                    new_exprs.append(val)
                continue

            folded = const.to_duckdb_expr()
            if explicit_alias is not None:
                if folded != inner and (
                    saved_float is not None or not _is_canonical_simple_pivot_val(inner)
                ):
                    new_exprs.append(exp.PivotAlias(this=folded, alias=explicit_alias.copy()))
                    changed = True
                elif isinstance(inner, exp.Cast) and folded != inner:
                    new_exprs.append(exp.PivotAlias(this=folded, alias=explicit_alias.copy()))
                    changed = True
                else:
                    new_exprs.append(val)
            else:
                needs_alias = (
                    const.label.startswith("-")
                    or const.kind in ("float32", "float64")
                    or (const.kind == "bool" and not isinstance(inner, exp.Boolean))
                    or (
                        const.kind == "null"
                        and not isinstance(inner, exp.Null)
                        and not (isinstance(inner, exp.Cast) and isinstance(inner.this, exp.Null))
                    )
                )
                if needs_alias:
                    new_exprs.append(
                        exp.PivotAlias(
                            this=folded, alias=exp.to_identifier(const.label, quoted=True)
                        )
                    )
                    changed = True
                elif folded != inner and not _is_canonical_simple_pivot_val(inner):
                    new_exprs.append(folded)
                    changed = True
                elif isinstance(inner, exp.Cast) and folded != inner:
                    new_exprs.append(folded)
                    changed = True
                else:
                    new_exprs.append(val)
        if changed:
            field.set("expressions", new_exprs)
            agg_names = (
                [
                    n.replace("count(*)", "count(1)")
                    for n in pivot_column_names(pivot.expressions, dialect="spark")
                ]
                if len(pivot.expressions) > 1
                else []
            )
            new_cols: t.List[exp.Expr] = []
            for v in new_exprs:
                prefix = v.alias_or_name
                if agg_names:
                    for agg_name in agg_names:
                        new_cols.append(exp.to_identifier(f"{prefix}_{agg_name}", quoted=True))
                else:
                    new_cols.append(exp.to_identifier(prefix, quoted=True))
            pivot.set("columns", new_cols)


_LEGACY_DUCKDB_NULL_IGNORING_AGGS = (
    exp.Max,
    exp.Min,
    exp.Sum,
    exp.Avg,
    exp.AnyValue,
    exp.Count,
    exp.StddevPop,
    exp.StddevSamp,
    exp.Stddev,
    exp.VariancePop,
    exp.Variance,
    exp.Median,
    exp.BitwiseAndAgg,
    exp.BitwiseOrAgg,
    exp.BitwiseXorAgg,
    exp.LogicalAnd,
    exp.LogicalOr,
)


def lower_spark_pivot_first_ignore_nulls(expression: exp.Expr, *, legacy_filter: bool) -> None:
    """
    Lower Spark `FIRST(x) [FILTER (WHERE p)] IGNORE NULLS` inside PIVOT to DuckDB `ANY_VALUE(...)`
    across all DuckDB versions. DuckDB does not support `IGNORE NULLS` on non-window `FIRST`, and
    SQLGlot strips the `IGNORE NULLS` modifier when generating DuckDB SQL. When wrapped in a
    non-null-preserving expression (such as `COALESCE(..., -1)`), separate bucket presence
    (`COUNT(*) > 0`) from aggregate nullness so PivotFirst absent buckets remain `NULL` across
    all DuckDB versions and `pivot_filter_threshold` strategies.
    """
    for pivot in reversed(list(expression.find_all(exp.Pivot))):
        if pivot.unpivot or not pivot.args.get("spark_pivot"):
            continue
        lowered_any = False
        for ign in list(pivot.find_all(exp.IgnoreNulls)):
            if ign.find_ancestor(exp.Pivot, exp.Query) is not pivot:
                continue
            target = ign.this
            if (
                isinstance(target, exp.Filter)
                and isinstance(target.this, exp.First)
                and not target.this.expressions
                and target.this.this is not None
                and not isinstance(target.this.this, exp.Star)
            ):
                where = target.expression
                pred = where.this if isinstance(where, exp.Where) else where
                if pred is None:
                    continue
                if legacy_filter:
                    ign.replace(
                        exp.AnyValue(this=exp.case().when(pred.copy(), target.this.this.copy()))
                    )
                else:
                    ign.replace(
                        exp.Filter(
                            this=exp.AnyValue(this=target.this.this.copy()),
                            expression=exp.Where(this=pred.copy()),
                        )
                    )
                lowered_any = True
                continue
            if (
                isinstance(target, exp.First)
                and not target.expressions
                and target.this is not None
                and not isinstance(target.this, exp.Star)
            ):
                parent_flt = ign.parent
                if isinstance(parent_flt, exp.Filter) and parent_flt.this is ign:
                    where = parent_flt.expression
                    pred = where.this if isinstance(where, exp.Where) else where
                    if pred is not None:
                        if legacy_filter:
                            parent_flt.replace(
                                exp.AnyValue(this=exp.case().when(pred.copy(), target.this.copy()))
                            )
                        else:
                            parent_flt.replace(
                                exp.Filter(
                                    this=exp.AnyValue(this=target.this.copy()),
                                    expression=exp.Where(this=pred.copy()),
                                )
                            )
                        lowered_any = True
                        continue
                ign.replace(exp.AnyValue(this=target.this.copy()))
                lowered_any = True

        if not lowered_any or pivot.args.get("spark_pivot_mode") == "cond_agg":
            continue
        if _pivot_value_entries(pivot) is None:
            continue

        agg_meta_specs: t.List[t.Tuple[exp.Expr, bool, bool]] = []
        for agg_expr in pivot.expressions:
            is_internal = bool(
                agg_expr.meta.get("spark_internal_agg")
                or (
                    isinstance(agg_expr, exp.Alias) and agg_expr.this.meta.get("spark_internal_agg")
                )
            )
            _, is_null_pres = _aggregate_is_null_preserving(pivot, agg_expr)
            agg_meta_specs.append((agg_expr, is_internal, is_null_pres))

        if not any(
            (not is_internal) and (not is_null_pres)
            for _, is_internal, is_null_pres in agg_meta_specs
        ):
            continue

        inner_agg_exprs: t.List[exp.Expr] = []
        for agg_expr, is_internal, _ in agg_meta_specs:
            copied = agg_expr.unalias().copy()
            if is_internal:
                copied.meta["spark_internal_agg"] = True
            inner_agg_exprs.append(copied)
        pres_idx = _find_or_add_presence_agg(inner_agg_exprs)
        pivot_mode = pivot.args.get("spark_pivot_mode")

        def build_ign_post_projections(
            buckets: t.Sequence[t.Tuple[str, str]],
            agg_aliases: t.Sequence[str],
            _pivot: exp.Pivot = pivot,
            _specs: t.Sequence[t.Tuple[exp.Expr, bool, bool]] = agg_meta_specs,
            _pivot_mode: t.Optional[str] = pivot_mode,
            _pres_idx: int = pres_idx,
        ) -> t.Sequence[t.Tuple[exp.Expr, str]]:
            pivot_first_cond: t.Optional[exp.Expr] = None
            if _pivot_mode != "pivot_first" and buckets:
                first_v = buckets[0][0]
                typeof_conds = [
                    _is_duckdb_pivot_first_type(f"{first_v}_{agg_aliases[i]}")
                    for i, (_, is_internal, _) in enumerate(_specs)
                    if not is_internal
                ]
                if typeof_conds:
                    pivot_first_cond = typeof_conds[0]
                    for cond in typeof_conds[1:]:
                        pivot_first_cond = exp.and_(pivot_first_cond, cond)

            projs: t.List[t.Tuple[exp.Expr, str]] = []
            for v_alias, pub_prefix in buckets:
                pres_gt_zero = exp.GT(
                    this=exp.column(f"{v_alias}_{agg_aliases[_pres_idx]}", quoted=True),
                    expression=exp.Literal.number(0),
                )
                for (orig_agg, is_internal, is_null_pres), a_alias in zip(_specs, agg_aliases):
                    col_ref = exp.column(f"{v_alias}_{a_alias}", quoted=True)
                    pub_name = _pivot_public_name(_pivot, orig_agg, pub_prefix)
                    if not is_internal and not is_null_pres:
                        if _pivot_mode == "pivot_first" or pivot_first_cond is None:
                            expr: exp.Expr = exp.case().when(pres_gt_zero.copy(), col_ref)
                        else:
                            expr = exp.case().when(
                                exp.or_(
                                    pres_gt_zero.copy(),
                                    exp.Not(this=exp.Paren(this=pivot_first_cond.copy())),
                                ),
                                col_ref,
                            )
                    else:
                        expr = col_ref
                    projs.append((expr, pub_name))
            return projs

        wrap_pivot_preserving_native(pivot, inner_agg_exprs, build_ign_post_projections)


def _is_legacy_first_filter(node: exp.Expr, pivot: exp.Pivot) -> bool:
    if not isinstance(node, exp.Filter) or node.find_ancestor(exp.Pivot, exp.Query) is not pivot:
        return False
    where = node.expression
    pred = where.this if isinstance(where, exp.Where) else where
    agg = node.this
    return (
        pred is not None
        and isinstance(agg, exp.First)
        and not agg.expressions
        and agg.this is not None
        and not isinstance(agg.this, exp.Star)
    )


def lower_pivot_filters_for_legacy_duckdb(
    expression: exp.Expr, *, only_spark_pivots: bool = True
) -> None:
    """
    DuckDB versions prior to 2.0.1 (including 1.2.0 and 2.0.0) silently ignore `FILTER (WHERE ...)`
    clauses on aggregates inside native PIVOT. Lower `FILTER` to a conditional input
    `CASE WHEN <pred> THEN <arg> END` for supported null-ignoring aggregates, and lower
    `FIRST(x) FILTER (WHERE p)` via `ANY_VALUE(CASE WHEN p THEN {'v': x} END)` inside native PIVOT
    with `."v"` extracted outside the PIVOT via `wrap_pivot_preserving_native` so NULL values on
    matching rows are respected and scalar column schemas hold across both narrow and wide
    `pivot_filter_threshold` strategies on DuckDB 1.2.0+.
    """
    for pivot in reversed(list(expression.find_all(exp.Pivot))):
        if pivot.unpivot:
            continue
        if only_spark_pivots and not pivot.args.get("spark_pivot"):
            continue
        for flt in list(pivot.find_all(exp.Filter)):
            if flt.find_ancestor(exp.Pivot, exp.Query) is not pivot:
                continue
            where = flt.expression
            pred = where.this if isinstance(where, exp.Where) else where
            if pred is None:
                continue
            agg = flt.this
            if isinstance(agg, exp.First):
                continue
            if not isinstance(agg, _LEGACY_DUCKDB_NULL_IGNORING_AGGS) or agg.expressions:
                continue
            arg = agg.this
            if isinstance(arg, exp.Distinct):
                if len(arg.expressions) != 1:
                    continue
                inner_expr = arg.expressions[0]
                if isinstance(inner_expr, exp.Star):
                    continue
                new_arg: exp.Expr = exp.Distinct(
                    expressions=[exp.case().when(pred.copy(), inner_expr.copy())]
                )
            elif isinstance(agg, exp.Count) and isinstance(arg, exp.Star):
                new_arg = exp.case().when(pred.copy(), exp.Literal.number(1))
            elif arg is None or isinstance(arg, exp.Star):
                continue
            else:
                new_arg = exp.case().when(pred.copy(), arg.copy())
            new_agg = agg.copy()
            new_agg.set("this", new_arg)
            flt.replace(new_agg)

        # Pass 2: lift `FIRST(x) FILTER (WHERE p)` struct extraction outside native PIVOT,
        # separating bucket presence (`COUNT(*) > 0`) from aggregate nullness so non-null-preserving
        # wrappers like `COALESCE(FIRST(x) FILTER (...), -1)` keep absent buckets NULL in PivotFirst
        # mode while preserving `-1` for present NULL / filtered-out buckets and conditional-agg mode.
        if not any(_is_legacy_first_filter(flt, pivot) for flt in pivot.find_all(exp.Filter)):
            continue

        inner_agg_exprs: t.List[exp.Expr] = []
        agg_specs: t.List[
            t.Tuple[exp.Expr, t.Optional[exp.Expr], t.List[t.Tuple[str, int]], bool, bool]
        ] = []
        ph_counter = 0
        for agg_expr in pivot.expressions:
            is_internal = bool(
                agg_expr.meta.get("spark_internal_agg")
                or (
                    isinstance(agg_expr, exp.Alias) and agg_expr.this.meta.get("spark_internal_agg")
                )
            )
            _, is_null_pres = _aggregate_is_null_preserving(pivot, agg_expr)
            flts_in_agg = [
                f for f in agg_expr.find_all(exp.Filter) if _is_legacy_first_filter(f, pivot)
            ]
            if not flts_in_agg:
                idx = len(inner_agg_exprs)
                copied = agg_expr.unalias().copy()
                if is_internal:
                    copied.meta["spark_internal_agg"] = True
                inner_agg_exprs.append(copied)
                agg_specs.append((agg_expr, None, [("", idx)], is_internal, is_null_pres))
                continue
            template = agg_expr.unalias().copy()
            placeholders: t.List[t.Tuple[str, int]] = []
            for flt in list(template.find_all(exp.Filter)):
                where = flt.expression
                pred = where.this if isinstance(where, exp.Where) else where
                first_agg = flt.this
                if (
                    pred is None
                    or not isinstance(first_agg, exp.First)
                    or first_agg.expressions
                    or first_agg.this is None
                    or isinstance(first_agg.this, exp.Star)
                ):
                    continue
                wrapped_val = exp.Struct(
                    expressions=[
                        exp.PropertyEQ(
                            this=exp.to_identifier("v"), expression=first_agg.this.copy()
                        )
                    ]
                )
                idx = len(inner_agg_exprs)
                inner_agg_exprs.append(exp.AnyValue(this=exp.case().when(pred.copy(), wrapped_val)))
                ph_name = f"__sqlframe_first_ph_{ph_counter}"
                ph_counter += 1
                dot_expr = exp.Dot(
                    this=exp.column(ph_name, quoted=True),
                    expression=exp.to_identifier("v", quoted=True),
                )
                if flt is template:
                    template = dot_expr
                else:
                    flt.replace(dot_expr)
                placeholders.append((ph_name, idx))
            agg_specs.append((agg_expr, template, placeholders, is_internal, is_null_pres))

        pivot_mode = pivot.args.get("spark_pivot_mode")
        needs_presence = pivot_mode != "cond_agg" and any(
            (not is_internal) and (not is_null_pres)
            for _, _, _, is_internal, is_null_pres in agg_specs
        )
        pres_idx: t.Optional[int] = (
            _find_or_add_presence_agg(inner_agg_exprs) if needs_presence else None
        )

        def build_post_projections(
            buckets: t.Sequence[t.Tuple[str, str]],
            agg_aliases: t.Sequence[str],
            _pivot: exp.Pivot = pivot,
            _agg_specs: t.Sequence[
                t.Tuple[exp.Expr, t.Optional[exp.Expr], t.List[t.Tuple[str, int]], bool, bool]
            ] = agg_specs,
            _pivot_mode: t.Optional[str] = pivot_mode,
            _pres_idx: t.Optional[int] = pres_idx,
        ) -> t.Sequence[t.Tuple[exp.Expr, str]]:
            def _raw_expr_for(
                v_alias: str,
                template: t.Optional[exp.Expr],
                placeholders: t.Sequence[t.Tuple[str, int]],
            ) -> exp.Expr:
                if template is None:
                    return exp.column(f"{v_alias}_{agg_aliases[placeholders[0][1]]}", quoted=True)
                expr = template.copy()
                repl_map = {
                    ph_name: exp.column(f"{v_alias}_{agg_aliases[idx]}", quoted=True)
                    for ph_name, idx in placeholders
                }
                for col in list(expr.find_all(exp.Column)):
                    if not col.table and col.name in repl_map:
                        col.replace(repl_map[col.name].copy())
                return expr

            pivot_first_cond: t.Optional[exp.Expr] = None
            if _pres_idx is not None and _pivot_mode != "pivot_first" and buckets:
                first_v = buckets[0][0]
                typeof_conds = [
                    _is_duckdb_pivot_first_type_expr(_raw_expr_for(first_v, template, placeholders))
                    for _, template, placeholders, is_internal, _ in _agg_specs
                    if not is_internal
                ]
                if typeof_conds:
                    pivot_first_cond = typeof_conds[0]
                    for cond in typeof_conds[1:]:
                        pivot_first_cond = exp.and_(pivot_first_cond, cond)

            projs: t.List[t.Tuple[exp.Expr, str]] = []
            for v_alias, pub_prefix in buckets:
                for orig_agg, template, placeholders, is_internal, is_null_pres in _agg_specs:
                    pub_name = _pivot_public_name(_pivot, orig_agg, pub_prefix)
                    raw_expr = _raw_expr_for(v_alias, template, placeholders)
                    if _pres_idx is not None and not is_internal and not is_null_pres:
                        pres_gt_zero = exp.GT(
                            this=exp.column(f"{v_alias}_{agg_aliases[_pres_idx]}", quoted=True),
                            expression=exp.Literal.number(0),
                        )
                        if _pivot_mode == "pivot_first" or pivot_first_cond is None:
                            expr: exp.Expr = exp.case().when(pres_gt_zero, raw_expr)
                        else:
                            expr = exp.case().when(
                                exp.or_(
                                    pres_gt_zero,
                                    exp.Not(this=exp.Paren(this=pivot_first_cond.copy())),
                                ),
                                raw_expr,
                            )
                    else:
                        expr = raw_expr
                    projs.append((expr, pub_name))
            return projs

        wrap_pivot_preserving_native(pivot, inner_agg_exprs, build_post_projections)


def _is_count_aggregate(agg: t.Optional[exp.Expr]) -> bool:
    if isinstance(agg, (exp.Count, exp.CountIf)):
        return True
    return isinstance(agg, exp.Filter) and isinstance(agg.this, (exp.Count, exp.CountIf))


def _aggregate_is_null_preserving(
    pivot: exp.Pivot, aggregation: exp.Expr
) -> t.Tuple[t.Optional[exp.Expr], bool]:
    aggregate = aggregation.find(exp.AggFunc, exp.Anonymous)
    if (
        aggregate is not None
        and isinstance(aggregate.parent, exp.Filter)
        and aggregate.parent.this is aggregate
    ):
        aggregate = aggregate.parent
    parent = aggregate and aggregate.parent
    while isinstance(parent, _NULL_WITH_AGGREGATION):
        parent = parent.parent
    base_agg = aggregate.this if isinstance(aggregate, exp.Filter) else aggregate
    is_null = parent is pivot and not isinstance(base_agg, exp.ApproxDistinct)
    if isinstance(base_agg, exp.Anonymous) and base_agg.find(exp.AggFunc):
        is_null = False
    return aggregate, is_null


def _pivot_value_entries_with_consts(
    pivot: exp.Pivot, *, truncate_int_casts: t.Optional[bool] = False
) -> t.Optional[t.Tuple[exp.Expr, t.List[t.Tuple[exp.Expr, str, t.Optional[_PivotConst]]]]]:
    if len(pivot.fields) != 1:
        return None
    field = pivot.fields[0]
    if not isinstance(field, exp.In) or not field.expressions:
        return None
    entries: t.List[t.Tuple[exp.Expr, str, t.Optional[_PivotConst]]] = []
    for val in field.expressions:
        if isinstance(val, exp.PivotAlias):
            label = val.alias
            if not label:
                return None
            const = eval_pivot_constant(val.this, truncate_int_casts=truncate_int_casts)
            val_expr = const.to_duckdb_expr() if const is not None else val.this
        else:
            const = eval_pivot_constant(val, truncate_int_casts=truncate_int_casts)
            if const is None:
                return None
            label = const.label
            val_expr = const.to_duckdb_expr()
        entries.append((val_expr, label, const))
    return field.this, entries


def _pivot_value_entries(
    pivot: exp.Pivot, *, truncate_int_casts: t.Optional[bool] = False
) -> t.Optional[t.Tuple[exp.Expr, t.List[t.Tuple[exp.Expr, str]]]]:
    parsed = _pivot_value_entries_with_consts(pivot, truncate_int_casts=truncate_int_casts)
    if parsed is None:
        return None
    key_expr, entries = parsed
    return key_expr, [(val_expr, label) for val_expr, label, _ in entries]


def _pivot_public_name(pivot: exp.Pivot, aggregation: exp.Expr, prefix: str) -> str:
    if len(pivot.expressions) == 1 and not aggregation.alias:
        return prefix
    if aggregation.alias:
        return f"{prefix}_{aggregation.alias}"
    if saved := (
        aggregation.meta.get("spark_agg_name")
        or aggregation.args.get("spark_count_name")
        or aggregation.meta.get("spark_known_agg_name")
    ):
        return f"{prefix}_{saved}"
    if simple := _simple_agg_name(aggregation):
        return f"{prefix}_{simple}"
    if count_n := _count_name(aggregation):
        return f"{prefix}_{count_n}"
    return f"{prefix}_{_duckdb_known_agg_suffix(aggregation)}"


_PIVOT_NON_DEC_FAMILIES: t.Tuple[str, ...] = ("null", "int", "double", "float", "other")
_MAX_EXACT_INT_ABS = 1 << 128

_ScaleRanges = t.Tuple[t.Tuple[int, int], ...]
_DecTargetSpec = t.Tuple[str, t.List[t.Tuple[str, t.Optional[_ScaleRanges]]]]


def _compress_int_ranges(values: t.Iterable[int]) -> _ScaleRanges:
    ordered = sorted(set(values))
    if not ordered:
        return ()
    ranges: t.List[t.Tuple[int, int]] = []
    start = prev = ordered[0]
    for v in ordered[1:]:
        if v == prev + 1:
            prev = v
        else:
            ranges.append((start, prev))
            start = prev = v
    ranges.append((start, prev))
    return tuple(ranges)


def _const_spark_bigdecimal(const: _PivotConst) -> t.Optional[Decimal]:
    if const.kind == "int":
        return Decimal(int(const.value))
    if const.kind == "decimal":
        return Decimal(0) if const.value == 0 else const.value
    if const.kind in ("float32", "float64"):
        fv = float(const.value)
        if not math.isfinite(fv):
            return None
        return Decimal(0) if fv == 0.0 else Decimal(_format_spark_float64(fv))
    if const.kind == "str":
        dec = _parse_spark_numeric_string(const.value)
        if dec is None or not dec.is_finite():
            return None
        return Decimal(0) if dec == 0 else dec
    return None


def _round_decimal_for_scale(dec: Decimal, scale: int) -> t.Optional[str]:
    if dec != 0 and dec.adjusted() >= _SPARK_MAX_DEC_PRECISION:
        return None
    with localcontext() as ctx:
        ctx.prec = 120
        q = Decimal(1).scaleb(-scale)
        try:
            rounded = dec.quantize(q, rounding=ROUND_HALF_UP)
        except InvalidOperation:
            return None
    if rounded == 0:
        return "0"
    int_digits = max(0, rounded.adjusted() + 1)
    if int_digits + scale > _SPARK_MAX_DEC_PRECISION:
        return None
    return _canonical_decimal_str(rounded)


def _decimal_feasible_scale_bounds(canon: str) -> t.Tuple[int, int]:
    min_s = len(canon.split(".")[1]) if "." in canon else 0
    if canon == "0":
        int_digits = 0
    else:
        int_part = canon.lstrip("-").split(".")[0]
        int_digits = 0 if int_part == "0" else len(int_part)
    return min_s, _SPARK_MAX_DEC_PRECISION - int_digits


class _PivotBucketRoute:
    __slots__ = ("default_rep", "conditional")

    def __init__(
        self,
        default_rep: int,
        conditional: t.List[t.Tuple[int, t.Tuple[str, ...], _ScaleRanges]],
    ) -> None:
        self.default_rep = default_rep
        self.conditional = conditional


class _PivotKeyNormPlan:
    __slots__ = (
        "consts",
        "active_indices",
        "slot_aliases",
        "routes",
        "needs_key_typeof",
        "int_targets",
        "dec_targets",
        "dbl_targets",
        "flt_targets",
        "other_targets",
    )

    def __init__(
        self,
        consts: t.Sequence[_PivotConst],
        active_indices: t.List[int],
        slot_aliases: t.Dict[int, str],
        routes: t.List[_PivotBucketRoute],
        needs_key_typeof: bool,
        int_targets: t.List[t.Tuple[str, str]],
        dec_targets: t.List[_DecTargetSpec],
        dbl_targets: t.List[t.Tuple[float, str]],
        flt_targets: t.List[t.Tuple[float, str]],
        other_targets: t.List[t.Tuple[str, str]],
    ) -> None:
        self.consts = consts
        self.active_indices = active_indices
        self.slot_aliases = slot_aliases
        self.routes = routes
        self.needs_key_typeof = needs_key_typeof
        self.int_targets = int_targets
        self.dec_targets = dec_targets
        self.dbl_targets = dbl_targets
        self.flt_targets = flt_targets
        self.other_targets = other_targets


def _needs_spark_pivot_key_norm(
    pivot: exp.Pivot, consts: t.Sequence[t.Optional[_PivotConst]]
) -> bool:
    if (
        not pivot.args.get("spark_pivot")
        or pivot.args.get("spark_key_normalized")
        or not consts
        or any(c is None for c in consts)
    ):
        return False
    typed = [c for c in consts if c is not None]
    if any(c.kind in ("decimal", "float32", "float64") for c in typed):
        return True
    if any(c.kind == "str" and _parse_spark_numeric_string(c.value) is not None for c in typed):
        return True
    return len({(c.kind == "null", c.label) for c in typed}) < len(typed)


def _coerce_const_for_family(const: _PivotConst, family: str) -> t.Any:
    if family == "null":
        return True if const.kind == "null" else None
    if const.kind == "null":
        return None
    if family == "other":
        return const.label
    if family == "int":
        iv: t.Optional[int] = None
        if const.kind == "int":
            iv = int(const.value)
        elif const.kind == "decimal":
            with localcontext() as ctx:
                ctx.prec = 100
                iv = int(const.value.to_integral_value(rounding=ROUND_DOWN))
        elif const.kind in ("float32", "float64"):
            fv = float(const.value)
            if math.isfinite(fv) and abs(fv) < float(_MAX_EXACT_INT_ABS):
                iv = int(math.trunc(fv))
        elif const.kind == "str":
            s = const.value.strip()
            if _PIVOT_INT_STR_RE.match(s):
                iv = int(s)
        if iv is None or abs(iv) >= _MAX_EXACT_INT_ABS:
            return None
        return str(iv)
    if family == "double":
        fv_d: t.Optional[float] = None
        if const.kind in ("int", "decimal", "float32", "float64"):
            try:
                fv_d = float(const.value)
            except OverflowError:
                return None
        elif const.kind == "str":
            s = const.value.strip()
            if _PIVOT_DEC_STR_RE.match(s):
                try:
                    fv_d = float(s)
                except ValueError:
                    return None
        if fv_d is None or not math.isfinite(fv_d):
            return None
        return 0.0 if fv_d == 0.0 else fv_d
    if family == "float":
        f32: t.Optional[float] = None
        if const.kind == "int":
            f32 = _to_float32_from_decimal(Decimal(int(const.value)))
        elif const.kind == "decimal":
            f32 = _to_float32_from_decimal(const.value)
        elif const.kind == "float32":
            fv_f = float(const.value)
            f32 = (0.0 if fv_f == 0.0 else fv_f) if math.isfinite(fv_f) else None
        elif const.kind == "float64":
            f32 = _to_float32(float(const.value))
        elif const.kind == "str":
            dec = _parse_spark_numeric_string(const.value)
            f32 = _to_float32_from_decimal(dec) if dec is not None else None
        if f32 is None or not math.isfinite(f32):
            return None
        return 0.0 if f32 == 0.0 else f32
    return None


def _build_pivot_key_norm_plan(consts: t.Sequence[_PivotConst]) -> _PivotKeyNormPlan:
    n = len(consts)
    coerced: t.Dict[str, t.List[t.Any]] = {
        fam: [_coerce_const_for_family(c, fam) for c in consts] for fam in _PIVOT_NON_DEC_FAMILIES
    }
    reps: t.Dict[str, t.List[t.Optional[int]]] = {}
    for fam in _PIVOT_NON_DEC_FAMILIES:
        first_for_val: t.Dict[t.Any, int] = {}
        fam_reps: t.List[t.Optional[int]] = []
        for i, val in enumerate(coerced[fam]):
            if val is None:
                fam_reps.append(None)
            else:
                fam_reps.append(first_for_val.setdefault(val, i))
        reps[fam] = fam_reps

    spark_decs = [_const_spark_bigdecimal(c) for c in consts]
    dec_scales = range(_SPARK_MAX_DEC_PRECISION + 1)
    coerced_dec: t.List[t.List[t.Optional[str]]] = []
    reps_dec: t.List[t.List[t.Optional[int]]] = []
    for scale in dec_scales:
        vals_s = [_round_decimal_for_scale(d, scale) if d is not None else None for d in spark_decs]
        coerced_dec.append(vals_s)
        first_s: t.Dict[str, int] = {}
        reps_s: t.List[t.Optional[int]] = []
        for i, val in enumerate(vals_s):
            if val is None:
                reps_s.append(None)
            else:
                reps_s.append(first_s.setdefault(val, i))
        reps_dec.append(reps_s)

    active_indices = [
        i
        for i in range(n)
        if any(reps[fam][i] == i for fam in _PIVOT_NON_DEC_FAMILIES)
        or any(reps_dec[scale][i] == i for scale in dec_scales)
    ]
    slot_aliases = {orig_i: f"_v{k}" for k, orig_i in enumerate(active_indices)}

    routes: t.List[_PivotBucketRoute] = []
    needs_key_typeof = False
    for i in range(n):
        unique_reps: t.Set[int] = set()
        for fam in _PIVOT_NON_DEC_FAMILIES:
            r = reps[fam][i]
            if r is not None:
                unique_reps.add(r)
        for scale in dec_scales:
            r = reps_dec[scale][i]
            if r is not None:
                unique_reps.add(r)
        if len(unique_reps) <= 1:
            rep_idx = next(iter(unique_reps)) if unique_reps else i
            routes.append(_PivotBucketRoute(rep_idx, []))
            continue
        needs_key_typeof = True
        other_rep = reps["other"][i]
        default_rep: int = other_rep if other_rep is not None else i
        by_target_fams: t.Dict[int, t.List[str]] = {}
        for fam in ("int", "double", "float"):
            target = reps[fam][i]
            if target is not None and target != default_rep:
                by_target_fams.setdefault(target, []).append(fam)
        by_target_scales: t.Dict[int, t.List[int]] = {}
        dec_non_none_scales = 0
        for scale in dec_scales:
            target = reps_dec[scale][i]
            if target is not None:
                dec_non_none_scales += 1
                if target != default_rep:
                    by_target_scales.setdefault(target, []).append(scale)
        all_targets = list(dict.fromkeys([*by_target_fams.keys(), *by_target_scales.keys()]))
        conditional: t.List[t.Tuple[int, t.Tuple[str, ...], _ScaleRanges]] = []
        for target in all_targets:
            fams_t = list(by_target_fams.get(target, ()))
            scales_t = by_target_scales.get(target, [])
            if scales_t and len(scales_t) == dec_non_none_scales:
                fams_t.append("decimal")
                scale_ranges: _ScaleRanges = ()
            else:
                scale_ranges = _compress_int_ranges(scales_t)
            conditional.append((target, tuple(fams_t), scale_ranges))
        routes.append(_PivotBucketRoute(default_rep, conditional))

    def _collect_targets(fam: str) -> t.List[t.Tuple[t.Any, str]]:
        seen: t.Set[t.Any] = set()
        out: t.List[t.Tuple[t.Any, str]] = []
        for i, val in enumerate(coerced[fam]):
            rep_i = reps[fam][i]
            if val is None or rep_i is None or val in seen:
                continue
            seen.add(val)
            out.append((val, slot_aliases[rep_i]))
        return out

    # Build scale-aware decimal target map: canon -> [(slot, scale_ranges_or_None), ...]
    dec_by_canon: t.Dict[str, t.Dict[str, t.Set[int]]] = {}
    for scale in dec_scales:
        seen_s: t.Set[str] = set()
        for i, val in enumerate(coerced_dec[scale]):
            rep_i = reps_dec[scale][i]
            if val is None or rep_i is None or val in seen_s:
                continue
            seen_s.add(val)
            dec_by_canon.setdefault(val, {}).setdefault(slot_aliases[rep_i], set()).add(scale)
    dec_targets: t.List[_DecTargetSpec] = []
    for canon, slot_scales in dec_by_canon.items():
        min_s, max_s = _decimal_feasible_scale_bounds(canon)
        feasible_count = max(0, max_s - min_s + 1)
        slot_entries: t.List[t.Tuple[str, t.Optional[_ScaleRanges]]] = []
        for slot, scales_set in slot_scales.items():
            if len(slot_scales) == 1 and len(scales_set) >= feasible_count:
                slot_entries.append((slot, None))
            else:
                slot_entries.append((slot, _compress_int_ranges(scales_set)))
        dec_targets.append((canon, slot_entries))

    return _PivotKeyNormPlan(
        consts=consts,
        active_indices=active_indices,
        slot_aliases=slot_aliases,
        routes=routes,
        needs_key_typeof=needs_key_typeof,
        int_targets=_collect_targets("int"),
        dec_targets=dec_targets,
        dbl_targets=_collect_targets("double"),
        flt_targets=_collect_targets("float"),
        other_targets=_collect_targets("other"),
    )


def _decimal_scale_expr(typeof_expr: exp.Expr) -> exp.Expr:
    after_comma = exp.Anonymous(
        this="SPLIT_PART",
        expressions=[typeof_expr.copy(), exp.Literal.string(","), exp.Literal.number(2)],
    )
    scale_text = exp.Anonymous(
        this="SPLIT_PART",
        expressions=[after_comma, exp.Literal.string(")"), exp.Literal.number(1)],
    )
    return exp.TryCast(this=scale_text, to=exp.DataType.build("INTEGER"), safe=True)


def _scale_ranges_pred(scale_expr: exp.Expr, ranges: _ScaleRanges) -> exp.Expr:
    preds: t.List[exp.Expr] = []
    for lo, hi in ranges:
        if lo == hi:
            preds.append(scale_expr.copy().eq(exp.Literal.number(lo)))
        else:
            preds.append(
                exp.Between(
                    this=scale_expr.copy(),
                    low=exp.Literal.number(lo),
                    high=exp.Literal.number(hi),
                )
            )
    cond = preds[0]
    for p in preds[1:]:
        cond = exp.or_(cond, p)
    return cond


def _typeof_family_pred(
    kt_expr: exp.Expr,
    families: t.Sequence[str],
    dec_scale_ranges: _ScaleRanges = (),
) -> exp.Expr:
    preds: t.List[exp.Expr] = []
    if "int" in families:
        preds.append(
            exp.In(
                this=kt_expr.copy(),
                expressions=[exp.Literal.string(name) for name in _DUCKDB_EXACT_INT_TYPEOF_NAMES],
            )
        )
    if "decimal" in families:
        preds.append(exp.Like(this=kt_expr.copy(), expression=exp.Literal.string("DECIMAL(%")))
    elif dec_scale_ranges:
        preds.append(
            exp.and_(
                exp.Like(this=kt_expr.copy(), expression=exp.Literal.string("DECIMAL(%")),
                _scale_ranges_pred(_decimal_scale_expr(kt_expr), dec_scale_ranges),
            )
        )
    if "double" in families:
        preds.append(kt_expr.copy().eq(exp.Literal.string("DOUBLE")))
    if "float" in families:
        preds.append(kt_expr.copy().eq(exp.Literal.string("FLOAT")))
    cond = preds[0]
    for p in preds[1:]:
        cond = exp.or_(cond, p)
    return cond


def _double_lit_expr(fv: float) -> exp.Expr:
    if fv == 0.0:
        return exp.cast(exp.Literal.number("0.0"), exp.DataType.Type.DOUBLE)
    text = _format_spark_float64(abs(fv))
    lit: exp.Expr = exp.Neg(this=exp.Literal.number(text)) if fv < 0 else exp.Literal.number(text)
    return exp.cast(lit, exp.DataType.Type.DOUBLE)


def _build_pivot_key_norm_expr(key_col: exp.Expr, plan: _PivotKeyNormPlan) -> exp.Expr:
    """
    Build a runtime-type-aware DuckDB VARCHAR slot expression mapping the pivot key to internal
    slot tokens (`_v0`, `_v1`, ...; `NULL` for NULL; `''` for non-matching) using Spark's bucket-to-
    key coercion semantics:
    - Exact integers compare by truncated integer value (matching Spark `Cast(v, INT/BIGINT)`).
    - DECIMAL(p, s) keys compare at the physical decimal scale `s` using Spark ROUND_HALF_UP
      coercion across INT, DECIMAL, FLOAT, DOUBLE, and numeric string buckets while retaining full
      38-digit precision.
    - DOUBLE keys compare at IEEE-754 binary64 precision (`TRY_CAST(key AS DOUBLE)`).
    - FLOAT keys compare at IEEE-754 binary32 precision (rounding targets via single-rounded
      binary32 and widening `FLOAT` keys losslessly via `TRY_CAST(key AS DOUBLE)`).
    - VARCHAR and other keys compare by exact Spark string labels (`'0.5'` != `'0.50'`, `'09'` != `'9'`).
    """
    cast_str = exp.cast(key_col.copy(), exp.DataType.Type.VARCHAR)
    typeof_k = exp.Anonymous(this="TYPEOF", expressions=[key_col.copy()])
    no_match = exp.Literal.string("")

    int_branch: exp.Expr = (
        exp.Case(
            this=cast_str.copy(),
            ifs=[
                exp.If(this=exp.Literal.string(iv), true=exp.Literal.string(slot))
                for iv, slot in plan.int_targets
            ],
            default=no_match.copy(),
        )
        if plan.int_targets
        else no_match.copy()
    )

    trimmed = exp.Anonymous(
        this="RTRIM",
        expressions=[
            exp.Anonymous(this="RTRIM", expressions=[cast_str.copy(), exp.Literal.string("0")]),
            exp.Literal.string("."),
        ],
    )
    norm_exact: exp.Expr = (
        exp.case()
        .when(
            exp.Anonymous(this="CONTAINS", expressions=[cast_str.copy(), exp.Literal.string(".")]),
            exp.case()
            .when(
                exp.In(
                    this=trimmed.copy(),
                    expressions=[
                        exp.Literal.string(""),
                        exp.Literal.string("-"),
                        exp.Literal.string("-0"),
                    ],
                ),
                exp.Literal.string("0"),
            )
            .when(
                exp.Anonymous(
                    this="STARTS_WITH", expressions=[trimmed.copy(), exp.Literal.string(".")]
                ),
                exp.DPipe(this=exp.Literal.string("0"), expression=trimmed.copy()),
            )
            .when(
                exp.Anonymous(
                    this="STARTS_WITH", expressions=[trimmed.copy(), exp.Literal.string("-.")]
                ),
                exp.DPipe(
                    this=exp.Literal.string("-0"),
                    expression=exp.Substring(this=trimmed.copy(), start=exp.Literal.number(2)),
                ),
            )
            .else_(trimmed),
        )
        .else_(cast_str.copy())
    )
    dec_scale_expr = _decimal_scale_expr(typeof_k)
    dec_ifs: t.List[exp.If] = []
    for canon, slot_entries in plan.dec_targets:
        if len(slot_entries) == 1 and slot_entries[0][1] is None:
            then_expr: exp.Expr = exp.Literal.string(slot_entries[0][0])
        else:
            sc_case = exp.case()
            for slot, ranges in slot_entries:
                if ranges is None:
                    sc_case = sc_case.else_(exp.Literal.string(slot))
                else:
                    sc_case = sc_case.when(
                        _scale_ranges_pred(dec_scale_expr, ranges), exp.Literal.string(slot)
                    )
            if not sc_case.args.get("default"):
                sc_case = sc_case.else_(no_match.copy())
            then_expr = sc_case
        dec_ifs.append(exp.If(this=exp.Literal.string(canon), true=then_expr))
    dec_branch: exp.Expr = (
        exp.Case(this=norm_exact, ifs=dec_ifs, default=no_match.copy())
        if dec_ifs
        else no_match.copy()
    )

    dbl_val = exp.TryCast(this=key_col.copy(), to=exp.DataType.build("DOUBLE"), safe=True)
    dbl_branch: exp.Expr = no_match.copy()
    if plan.dbl_targets:
        dbl_case = exp.case()
        for fv, slot in plan.dbl_targets:
            dbl_case = dbl_case.when(
                dbl_val.copy().eq(_double_lit_expr(fv)), exp.Literal.string(slot)
            )
        dbl_branch = dbl_case.else_(no_match.copy())

    flt_branch: exp.Expr = no_match.copy()
    if plan.flt_targets:
        flt_case = exp.case()
        for f32, slot in plan.flt_targets:
            flt_case = flt_case.when(
                dbl_val.copy().eq(_double_lit_expr(f32)), exp.Literal.string(slot)
            )
        flt_branch = flt_case.else_(no_match.copy())

    other_branch: exp.Expr = (
        exp.Case(
            this=cast_str.copy(),
            ifs=[
                exp.If(this=exp.Literal.string(lbl), true=exp.Literal.string(slot))
                for lbl, slot in plan.other_targets
            ],
            default=no_match.copy(),
        )
        if plan.other_targets
        else no_match.copy()
    )

    return (
        exp.case()
        .when(key_col.copy().is_(exp.null()), exp.null())
        .when(_typeof_family_pred(typeof_k, ("int",)), int_branch)
        .when(_typeof_family_pred(typeof_k, ("decimal",)), dec_branch)
        .when(_typeof_family_pred(typeof_k, ("double",)), dbl_branch)
        .when(_typeof_family_pred(typeof_k, ("float",)), flt_branch)
        .else_(other_branch)
    )


def _top_level_aggregates(node: exp.Expr) -> t.List[exp.Expr]:
    aggs: t.List[exp.Expr] = []
    for agg in node.find_all(exp.AggFunc):
        if agg is node:
            aggs.append(agg)
            continue
        parent = agg.parent
        nested = False
        while parent is not None and parent is not node:
            if isinstance(parent, (exp.AggFunc, exp.Query)):
                nested = True
                break
            parent = parent.parent
        if not nested:
            aggs.append(agg)
    if aggs:
        return aggs
    for anon in node.find_all(exp.Anonymous):
        if anon is node:
            aggs.append(anon)
            continue
        parent = anon.parent
        nested = False
        while parent is not None and parent is not node:
            if isinstance(parent, (exp.Anonymous, exp.Query)):
                nested = True
                break
            parent = parent.parent
        if not nested:
            aggs.append(anon)
    return aggs


def _column_inside_pivot_subquery_or_lambda(column: exp.Column, root: exp.Expr) -> bool:
    if not column.parts or not isinstance(column.parts[0], exp.Identifier):
        return True
    lead = column.parts[0].name
    node: t.Optional[exp.Expr] = column.parent
    while node is not None and node is not root:
        if isinstance(node, exp.Query):
            return True
        if isinstance(node, exp.Lambda) and any(p.name == lead for p in node.expressions):
            return True
        node = node.parent
    return False


def _strip_parent_qualifier(node: exp.Expr, parent_name: str) -> exp.Expr:
    copy_node = node.copy()
    if not parent_name:
        return copy_node
    for col in copy_node.find_all(exp.Column):
        if _column_inside_pivot_subquery_or_lambda(col, copy_node):
            continue
        if col.db and not col.catalog and col.db.lower() == parent_name:
            col.set("db", None)
        elif col.table and not col.db and not col.catalog and col.table.lower() == parent_name:
            col.set("table", None)
    return copy_node


def _collect_excluded_columns(
    roots: t.Sequence[exp.Expr], scope_root: exp.Expr, parent: exp.Expr
) -> t.List[exp.Column]:
    parent_name = parent.alias_or_name.lower()
    parent_db = parent.db.lower() if isinstance(parent, exp.Table) and parent.db else ""
    seen: t.Set[str] = set()
    excluded: t.List[exp.Column] = []
    for root in roots:
        for col in root.find_all(exp.Column):
            if _column_inside_pivot_subquery_or_lambda(col, scope_root):
                continue
            if not col.table and not col.db and not col.catalog:
                ident = col.this
            elif col.table and not col.db and not col.catalog:
                ident = col.this if col.table.lower() == parent_name else col.args.get("table")
            elif col.db:
                if parent_db and col.db.lower() == parent_db and col.table.lower() == parent_name:
                    ident = col.this
                else:
                    ident = (
                        col.args.get("table")
                        if col.db.lower() == parent_name
                        else col.args.get("db")
                    )
            else:
                continue
            if not isinstance(ident, exp.Identifier):
                continue
            lname = ident.name.lower()
            if lname not in seen:
                seen.add(lname)
                excluded.append(exp.column(ident.name, quoted=True))
    return excluded


def _pivot_excluded_columns(pivot: exp.Pivot, parent: exp.Expr) -> t.List[exp.Column]:
    roots: t.List[exp.Expr] = [
        *[field.this for field in pivot.fields if field.this is not None],
        *pivot.expressions,
    ]
    return _collect_excluded_columns(roots, pivot, parent)


def wrap_pivot_preserving_native(
    pivot: exp.Pivot,
    inner_agg_exprs: t.Sequence[exp.Expr],
    build_post_projections: t.Callable[
        [t.Sequence[t.Tuple[str, str]], t.Sequence[str]],
        t.Sequence[t.Tuple[exp.Expr, str]],
    ],
) -> bool:
    """
    Wrap a DuckDB PIVOT while preserving native PIVOT execution semantics (key-type coercion,
    null-safe matching, dynamic `pivot_filter_threshold` switching, and single-pass wide pivots)
    and preventing grouping columns from colliding with referenced inputs or generated outputs.

    Grouping columns are bijectively prefixed via `COLUMNS(* EXCLUDE (<used_cols>)) AS "<P>\\0"`
    before the native PIVOT (where `<P>` is chosen so no referenced input column, internal pivot
    column, or public pivot output starts with `<P>` case-insensitively), post-pivot expressions
    project the final public names excluding internal pivot columns, and an outer
    `SELECT COLUMNS('^(?s:<P>(.*)|(.+))$') AS "\\1\\2"` unwraps every grouping column while leaving
    all public pivot outputs intact — working identically for 0, 1, or many grouping columns and
    for empty tables without any sentinel column.
    """
    parent = pivot.parent
    if not isinstance(parent, (exp.Table, exp.Subquery)):
        return False
    pivots = list(parent.args.get("pivots") or [])
    if pivot not in pivots:
        return False
    parsed = _pivot_value_entries_with_consts(pivot)
    if parsed is None:
        return False
    key_expr, entries = parsed

    consts_all = [c for _, _, c in entries]
    needs_key_norm = _needs_spark_pivot_key_norm(pivot, consts_all)
    used_cols = _pivot_excluded_columns(pivot, parent)
    used_names_lower = {c.name.lower() for c in used_cols}

    user_agg_aliases = [f"_p{i}" for i in range(len(inner_agg_exprs))]
    inner_aggs_full: t.List[exp.Expr] = list(inner_agg_exprs)
    norm_plan: t.Optional[_PivotKeyNormPlan] = None
    key_col_name: t.Optional[str] = None
    raw_key_name: t.Optional[str] = None
    key_typeof_col_name: t.Optional[str] = None
    kt_alias: t.Optional[str] = None

    if needs_key_norm:
        typed_consts = [c for c in consts_all if c is not None]
        norm_plan = _build_pivot_key_norm_plan(typed_consts)
        bucket_aliases = [norm_plan.slot_aliases[i] for i in norm_plan.active_indices]
        active_buckets = [
            (norm_plan.slot_aliases[i], entries[i][1]) for i in norm_plan.active_indices
        ]
        active_specs = list(build_post_projections(active_buckets, user_agg_aliases))
        if not active_specs or len(active_specs) % len(active_buckets) != 0:
            return False
        per_bucket = len(active_specs) // len(active_buckets)
        slot_exprs: t.Dict[int, t.List[exp.Expr]] = {
            orig_i: [expr for expr, _ in active_specs[k * per_bucket : (k + 1) * per_bucket]]
            for k, orig_i in enumerate(norm_plan.active_indices)
        }
        all_buckets_for_names = [(f"_v{i}", entries[i][1]) for i in range(len(entries))]
        all_name_specs = list(build_post_projections(all_buckets_for_names, user_agg_aliases))
        if len(all_name_specs) != len(entries) * per_bucket:
            return False
        all_pub_names = [
            [name for _, name in all_name_specs[i * per_bucket : (i + 1) * per_bucket]]
            for i in range(len(entries))
        ]
        all_agg_aliases = list(user_agg_aliases)
        if norm_plan.needs_key_typeof:
            kt_alias = f"_p{len(inner_aggs_full)}"
            all_agg_aliases.append(kt_alias)

        base_reserved = {
            *(f"{v}_{a}".lower() for v in bucket_aliases for a in all_agg_aliases),
            *(name.lower() for names in all_pub_names for name in names),
            *used_names_lower,
        }
        key_col_name = "__sqlframe_pk"
        k_idx = 0
        while (
            key_col_name.lower() in base_reserved
            or f"{key_col_name}_raw".lower() in base_reserved
            or f"{key_col_name}_kt".lower() in base_reserved
        ):
            key_col_name = f"__sqlframe_pk{k_idx}"
            k_idx += 1
        raw_key_name = f"{key_col_name}_raw"
        if norm_plan.needs_key_typeof:
            key_typeof_col_name = f"{key_col_name}_kt"
            kt_agg = exp.AnyValue(this=exp.column(key_typeof_col_name, quoted=True))
            kt_agg.meta["spark_internal_agg"] = True
            inner_aggs_full.append(kt_agg)

        shared_kt_expr: t.Optional[exp.Expr] = None
        if norm_plan.needs_key_typeof:
            assert kt_alias is not None
            kt_cols = [exp.column(f"{v}_{kt_alias}", quoted=True) for v in bucket_aliases]
            shared_kt_expr = (
                kt_cols[0]
                if len(kt_cols) == 1
                else exp.Coalesce(this=kt_cols[0], expressions=kt_cols[1:])
            )

        post_specs: t.List[t.Tuple[exp.Expr, str]] = []
        for orig_i, route in enumerate(norm_plan.routes):
            pub_names_i = all_pub_names[orig_i]
            if not route.conditional:
                rep_exprs = slot_exprs[route.default_rep]
                for m in range(per_bucket):
                    post_specs.append((rep_exprs[m].copy(), pub_names_i[m]))
            else:
                assert shared_kt_expr is not None
                def_exprs = slot_exprs[route.default_rep]
                for m in range(per_bucket):
                    case_expr = exp.case()
                    for rep_idx, fam_set, dec_scale_ranges in route.conditional:
                        case_expr = case_expr.when(
                            _typeof_family_pred(shared_kt_expr, fam_set, dec_scale_ranges),
                            slot_exprs[rep_idx][m].copy(),
                        )
                    case_expr = case_expr.else_(def_exprs[m].copy())
                    post_specs.append((case_expr, pub_names_i[m]))
        agg_aliases = all_agg_aliases
    else:
        bucket_aliases = [f"_v{i}" for i in range(len(entries))]
        agg_aliases = user_agg_aliases
        buckets = [
            (v_alias, pub_prefix) for v_alias, (_, pub_prefix, _) in zip(bucket_aliases, entries)
        ]
        post_specs = list(build_post_projections(buckets, agg_aliases))
        if not post_specs:
            return False

    reserved_names_lower = [
        *(f"{v}_{a}".lower() for v in bucket_aliases for a in agg_aliases),
        *(pub_name.lower() for _, pub_name in post_specs),
        *used_names_lower,
        *([n.lower() for n in (key_col_name, raw_key_name, key_typeof_col_name) if n is not None]),
    ]
    group_prefix = "__g_"
    suffix_idx = 0
    while any(name.startswith(group_prefix) for name in reserved_names_lower):
        group_prefix = f"__g{suffix_idx}_"
        suffix_idx += 1

    idx = pivots.index(pivot)
    before_pivots = pivots[:idx]
    after_pivots = pivots[idx + 1 :]
    if pivot.args.get("alias"):
        outer_alias = pivot.args["alias"].copy()
        pivot.set("alias", None)
    elif parent.args.get("alias"):
        outer_alias = exp.TableAlias(this=parent.args["alias"].this.copy())
    elif isinstance(parent, exp.Table) and parent.this:
        outer_alias = exp.TableAlias(this=parent.this.copy())
    else:
        outer_alias = exp.TableAlias(this=exp.to_identifier("_pivot_wrapper", quoted=True))

    parent_name = parent.alias_or_name.lower()
    inner_parent = parent.copy()
    inner_parent.set("pivots", before_pivots or None)

    group = pivot.args.get("group")
    inner_group: t.Optional[exp.Group] = None
    if isinstance(group, exp.Group) and group.expressions:
        prefixed_group_projs: t.List[exp.Expr] = []
        inner_group_refs: t.List[exp.Expr] = []
        for g_expr in group.expressions:
            g_name = f"{group_prefix}{g_expr.alias_or_name}"
            g_id = exp.to_identifier(g_name, quoted=True)
            prefixed_group_projs.append(exp.alias_(g_expr.copy(), g_id))
            inner_group_refs.append(exp.column(g_name, quoted=True))
        group_select_items: t.List[exp.Expr] = prefixed_group_projs
        inner_group = exp.Group(expressions=inner_group_refs)
    else:
        star_expr = exp.Star(except_=used_cols) if used_cols else exp.Star()
        prefixed_groups = exp.alias_(
            exp.Anonymous(this="COLUMNS", expressions=[star_expr]),
            exp.to_identifier(f"{group_prefix}\\0", quoted=True),
        )
        group_select_items = [prefixed_groups]

    if needs_key_norm:
        assert norm_plan is not None and key_col_name is not None and raw_key_name is not None
        agg_used_cols = _collect_excluded_columns(inner_agg_exprs, pivot, parent)
        stripped_key = _strip_parent_qualifier(key_expr, parent_name)
        if isinstance(stripped_key, exp.Column):
            norm_key_expr = _build_pivot_key_norm_expr(stripped_key, norm_plan)
            extra_kt_projs: t.List[exp.Expr] = (
                [
                    exp.alias_(
                        exp.Anonymous(this="TYPEOF", expressions=[stripped_key.copy()]),
                        exp.to_identifier(key_typeof_col_name, quoted=True),
                    )
                ]
                if key_typeof_col_name is not None
                else []
            )
            inner_select = exp.select(
                *group_select_items,
                *[c.copy() for c in agg_used_cols],
                exp.alias_(norm_key_expr, exp.to_identifier(key_col_name, quoted=True)),
                *extra_kt_projs,
            ).from_(inner_parent)
        else:
            # Evaluate non-column (potentially volatile) pivot key expression exactly once per row.
            raw_select = exp.select(
                *group_select_items,
                *[c.copy() for c in agg_used_cols],
                exp.alias_(stripped_key, exp.to_identifier(raw_key_name, quoted=True)),
            ).from_(inner_parent)
            raw_col = exp.column(raw_key_name, quoted=True)
            norm_key_expr = _build_pivot_key_norm_expr(raw_col, norm_plan)
            extra_kt_projs = (
                [
                    exp.alias_(
                        exp.Anonymous(this="TYPEOF", expressions=[raw_col.copy()]),
                        exp.to_identifier(key_typeof_col_name, quoted=True),
                    )
                ]
                if key_typeof_col_name is not None
                else []
            )
            inner_select = exp.select(
                exp.Star(except_=[raw_col.copy()]),
                exp.alias_(norm_key_expr, exp.to_identifier(key_col_name, quoted=True)),
                *extra_kt_projs,
            ).from_(exp.Subquery(this=raw_select))
        inner_key_for_pivot: exp.Expr = exp.column(key_col_name, quoted=True)
        pivot_in_vals = [
            exp.PivotAlias(
                this=(
                    exp.null()
                    if norm_plan.consts[orig_i].kind == "null"
                    else exp.Literal.string(norm_plan.slot_aliases[orig_i])
                ),
                alias=exp.to_identifier(norm_plan.slot_aliases[orig_i], quoted=True),
            )
            for orig_i in norm_plan.active_indices
        ]
    else:
        inner_select = exp.select(*group_select_items, *[c.copy() for c in used_cols]).from_(
            inner_parent
        )
        inner_key_for_pivot = _strip_parent_qualifier(key_expr, parent_name)
        pivot_in_vals = [
            exp.PivotAlias(
                this=val_expr.copy(),
                alias=exp.to_identifier(v_alias, quoted=True),
            )
            for v_alias, (val_expr, _, _) in zip(bucket_aliases, entries)
        ]

    pivot_aggs: t.List[exp.Expr] = []
    for agg_expr, a_alias in zip(inner_aggs_full, agg_aliases):
        aliased = exp.alias_(
            _strip_parent_qualifier(agg_expr, parent_name),
            exp.to_identifier(a_alias, quoted=True),
        )
        if agg_expr.meta.get("spark_internal_agg"):
            aliased.meta["spark_internal_agg"] = True
        pivot_aggs.append(aliased)
    inner_pivot = exp.Pivot(
        expressions=pivot_aggs,
        fields=[exp.In(this=inner_key_for_pivot, expressions=pivot_in_vals)],
        group=inner_group,
    )
    if pivot.args.get("spark_pivot"):
        inner_pivot.set("spark_pivot", True)
    if pivot.args.get("spark_pivot_mode"):
        inner_pivot.set("spark_pivot_mode", pivot.args["spark_pivot_mode"])
    if needs_key_norm:
        inner_pivot.set("spark_key_normalized", True)
    pivoted_subquery = exp.Subquery(this=inner_select, pivots=[inner_pivot])

    internal_cols = [
        exp.column(f"{v_alias}_{a_alias}", quoted=True)
        for v_alias in bucket_aliases
        for a_alias in agg_aliases
    ]
    middle_select = exp.select(
        exp.Star(except_=internal_cols),
        *[
            exp.alias_(expr, exp.to_identifier(pub_name, quoted=True))
            for expr, pub_name in post_specs
        ],
    ).from_(pivoted_subquery)

    unwrap_regex = f"^(?s:{re.escape(group_prefix)}(.*)|(.+))$"
    outer_select = exp.select(
        exp.alias_(
            exp.Anonymous(this="COLUMNS", expressions=[exp.Literal.string(unwrap_regex)]),
            exp.to_identifier("\\1\\2", quoted=True),
        )
    ).from_(exp.Subquery(this=middle_select))

    wrapper = exp.Subquery(this=outer_select, alias=outer_alias, pivots=after_pivots or None)
    parent.replace(wrapper)
    return True


def normalize_decimal_pivot_keys(expression: exp.Expr) -> None:
    """
    Wrap any remaining Spark PIVOT needing Spark key-type bucket coercion (DECIMAL, FLOAT/DOUBLE,
    numeric-string, or equivalent duplicate buckets) so DuckDB matches numeric keys by Spark
    comparison rules while keeping VARCHAR keys exact, NULL exact, and volatile expressions
    single-evaluated.
    """
    for pivot in reversed(list(expression.find_all(exp.Pivot))):
        if pivot.unpivot or not pivot.args.get("spark_pivot"):
            continue
        parsed = _pivot_value_entries_with_consts(pivot)
        if parsed is None:
            continue
        _, entries = parsed
        if not _needs_spark_pivot_key_norm(pivot, [c for _, _, c in entries]):
            continue
        orig_aggs = list(pivot.expressions)
        inner_agg_exprs = [agg.unalias().copy() for agg in orig_aggs]

        def build_post_projections(
            buckets: t.Sequence[t.Tuple[str, str]],
            agg_aliases: t.Sequence[str],
            _pivot: exp.Pivot = pivot,
            _orig_aggs: t.Sequence[exp.Expr] = orig_aggs,
        ) -> t.Sequence[t.Tuple[exp.Expr, str]]:
            projs: t.List[t.Tuple[exp.Expr, str]] = []
            for v_alias, pub_prefix in buckets:
                for orig_agg, a_alias in zip(_orig_aggs, agg_aliases):
                    pub_name = _pivot_public_name(_pivot, orig_agg, pub_prefix)
                    projs.append((exp.column(f"{v_alias}_{a_alias}", quoted=True), pub_name))
            return projs

        wrap_pivot_preserving_native(pivot, inner_agg_exprs, build_post_projections)


def _simple_agg_name(aggregation: exp.Expr) -> t.Optional[str]:
    if (
        isinstance(aggregation, _SIMPLE_DUCKDB_AGG_COLUMN_TYPES)
        and isinstance(aggregation.this, exp.Column)
        and not aggregation.this.db
        and not aggregation.this.catalog
        and not aggregation.expressions
        and isinstance(aggregation.this.this, exp.Identifier)
    ):
        col_name = aggregation.this.name
        if not aggregation.this.this.quoted or (col_name.islower() and col_name.isidentifier()):
            return f"{aggregation.key}({col_name})"
    return None


def _duckdb_known_agg_suffix(aggregation: exp.Expr) -> str:
    clean = aggregation.unalias().copy()
    for column in clean.find_all(exp.Column):
        column.set("table", None)
        column.set("db", None)
        column.set("catalog", None)
        if isinstance(column.this, exp.Identifier):
            name = column.this.name
            if name.islower() and name.isidentifier():
                column.this.set("quoted", False)
    sql = clean.sql(dialect="spark")
    if isinstance(clean, exp.AggFunc):
        prefix = f"{clean.key.upper()}("
        if sql.startswith(prefix):
            return f"{clean.key.lower()}({sql[len(prefix) :]}"
    return sql


def _unknown_sibling_suffix(aggregation: exp.Expr) -> t.Optional[str]:
    if aggregation.alias:
        return aggregation.alias
    if saved := aggregation.meta.get("spark_agg_name"):
        return saved
    return _simple_agg_name(aggregation)


def _known_sibling_suffix(aggregation: exp.Expr) -> str:
    if aggregation.alias:
        return aggregation.alias
    if saved := aggregation.meta.get("spark_agg_name") or aggregation.meta.get(
        "spark_known_agg_name"
    ):
        return saved
    return _simple_agg_name(aggregation) or _duckdb_known_agg_suffix(aggregation)


def _count_if_name(count_if: exp.CountIf) -> str:
    clean = count_if.this.copy()
    for column in clean.find_all(exp.Column):
        column.set("table", None)
        column.set("db", None)
        column.set("catalog", None)
        if isinstance(column.this, exp.Identifier):
            column.this.set("quoted", False)
    inner = clean.sql(dialect="spark")
    if isinstance(clean, exp.Binary):
        inner = f"({inner})"
    return f"count_if({inner})"


def _zero_fallback_for_count(aggregation: exp.Expr, aggregate: exp.Expr) -> t.Optional[exp.Expr]:
    body = aggregation.unalias()
    if body is aggregate:
        return exp.cast(exp.Literal.number(0), exp.DataType.Type.BIGINT)
    copy_body = body.copy()
    replaced = False
    for node in list(copy_body.find_all(type(aggregate))):
        if node == aggregate:
            node.replace(exp.cast(exp.Literal.number(0), exp.DataType.Type.BIGINT))
            replaced = True
            break
    if not replaced or copy_body.find(exp.Column, exp.AggFunc):
        return None
    return copy_body


def _is_duckdb_pivot_first_type_expr(expr: exp.Expr) -> exp.Expr:
    typeof = exp.Anonymous(this="TYPEOF", expressions=[expr.copy()])
    return exp.or_(
        exp.In(
            this=typeof,
            expressions=[exp.Literal.string(name) for name in _DUCKDB_PIVOT_FIRST_TYPEOF_NAMES],
        ),
        exp.Anonymous(
            this="STARTS_WITH",
            expressions=[typeof.copy(), exp.Literal.string("DECIMAL(")],
        ),
    )


def _is_duckdb_pivot_first_type(col_name: str) -> exp.Expr:
    return _is_duckdb_pivot_first_type_expr(exp.column(col_name, quoted=True))


def _find_or_add_presence_agg(inner_agg_exprs: t.List[exp.Expr]) -> int:
    for idx, agg in enumerate(inner_agg_exprs):
        if (
            isinstance(agg, exp.Count)
            and isinstance(agg.this, (exp.Star, exp.Literal))
            and not agg.expressions
        ):
            return idx
    pres = exp.Count(this=exp.Star())
    pres.meta["spark_internal_agg"] = True
    inner_agg_exprs.append(pres)
    return len(inner_agg_exprs) - 1


def _is_distinct_count_or_filtered_count(agg: t.Optional[exp.Expr]) -> bool:
    if isinstance(agg, exp.Filter) and isinstance(agg.this, (exp.Count, exp.CountIf)):
        return True
    return isinstance(agg, exp.Count) and isinstance(agg.this, exp.Distinct)


def _native_count_expr(count: exp.Expr) -> t.Optional[exp.Expr]:
    """
    Preserve native DuckDB COUNT / COUNT(DISTINCT ...) / FILTER semantics (avoiding ARRAY_AGG /
    LIST_DISTINCT materialization, DuckDB 1.2 NaN overcounting, and DuckDB 2.0.1 short-circuiting),
    lowering only COUNT_IF(p) to COUNT(CASE WHEN p THEN 1 END) so present all-false groups yield 0.
    """
    if isinstance(count, exp.Filter):
        where = count.expression
        pred = where.this if isinstance(where, exp.Where) else where
        inner = count.this
        if pred is None or inner.expressions:
            return None
        if isinstance(inner, exp.CountIf):
            return exp.Filter(
                this=exp.Count(this=exp.case().when(inner.this.copy(), exp.Literal.number(1))),
                expression=count.expression.copy(),
            )
        if isinstance(inner, exp.Count):
            val = inner.this
            if val.is_star and not isinstance(val, exp.Star):
                return None
            if isinstance(val, exp.Distinct):
                if len(val.expressions) != 1 or isinstance(val.expressions[0], exp.Star):
                    return None
            return count.copy()
        return None
    if count.expressions:
        return None
    if isinstance(count, exp.CountIf):
        return exp.Count(this=exp.case().when(count.this.copy(), exp.Literal.number(1)))
    if isinstance(count, exp.Count):
        val = count.this
        if val.is_star and not isinstance(val, exp.Star):
            return None
        if isinstance(val, exp.Distinct):
            if len(val.expressions) != 1 or isinstance(val.expressions[0], exp.Star):
                return None
        return count.copy()
    return None


def _replace_aggregate_in_body(
    aggregation: exp.Expr, aggregate: exp.Expr, replacement: exp.Expr
) -> exp.Expr:
    body = aggregation.unalias()
    if body is aggregate:
        return replacement.copy()
    present_expr = body.copy()
    for node in list(present_expr.find_all(type(aggregate))):
        if node == aggregate:
            node.replace(replacement.copy())
            break
    return present_expr


def _rewrite_conditional_agg_pivot(pivot: exp.Pivot) -> None:
    multi = len(pivot.expressions) > 1
    for aggregation in list(pivot.expressions):
        if (
            multi
            and not aggregation.alias
            and isinstance(aggregation, exp.Count)
            and isinstance(aggregation.this, exp.Star)
        ):
            aggregation.replace(exp.alias_(aggregation.copy(), "count(1)", quoted=True))
            continue
        for count_if in list(aggregation.find_all(exp.CountIf)):
            if count_if.expressions:
                continue
            replacement: exp.Expr = exp.Count(
                this=exp.case().when(count_if.this.copy(), exp.Literal.number(1))
            )
            if multi and count_if is aggregation and not aggregation.alias:
                replacement = exp.alias_(replacement, _count_if_name(count_if), quoted=True)
            count_if.replace(replacement)


def _wrap_unresolved_pivot_with_typeof(
    expression: exp.Expr,
    pivot: exp.Pivot,
    types: t.Optional[t.List[t.Optional[exp.DataType]]],
    rewritable_counts: t.List[t.Tuple[exp.Expr, exp.Expr, exp.Expr, t.Optional[str]]],
    *,
    rewrite: bool,
) -> bool:
    parent = pivot.parent
    if not isinstance(parent, (exp.Table, exp.Subquery)):
        return False
    pivots = list(parent.args.get("pivots") or [])
    if pivot not in pivots or len(pivot.expressions) <= 1 or _pivot_value_entries(pivot) is None:
        return False

    counts_by_id = {
        id(agg): (agg, node, count_expr, name) for agg, node, count_expr, name in rewritable_counts
    }
    has_types = bool(types and len(types) == len(pivot.expressions))
    specs: t.List[t.Tuple[exp.Expr, str, t.Optional[exp.Expr], bool]] = []
    unknown_indices: t.List[int] = []
    for i, aggregation in enumerate(pivot.expressions):
        is_unknown = (
            not has_types or types[i] is None or types[i].is_type(exp.DataType.Type.UNKNOWN)  # type: ignore[index]
        )
        if id(aggregation) in counts_by_id:
            _, aggregate, _, name = counts_by_id[id(aggregation)]
            suffix = aggregation.alias or name
            if not suffix:
                return False
            fallback = _zero_fallback_for_count(aggregation, aggregate)
            if fallback is None:
                return False
            specs.append((aggregation, suffix, fallback, is_unknown))
            if is_unknown:
                unknown_indices.append(i)
        elif is_unknown:
            suffix = _unknown_sibling_suffix(aggregation)
            if not suffix:
                return False
            specs.append((aggregation, suffix, None, True))
            unknown_indices.append(i)
        else:
            specs.append((aggregation, _known_sibling_suffix(aggregation), None, False))

    if not unknown_indices:
        return False

    if not rewrite:
        return True

    inner_agg_exprs: t.List[exp.Expr] = []
    for aggregation, _, fallback, _ in specs:
        if fallback is not None:
            _, _, count_expr, _ = counts_by_id[id(aggregation)]
            inner_agg_exprs.append(count_expr.copy())
        else:
            inner_agg_exprs.append(aggregation.unalias().copy())
    pres_idx = _find_or_add_presence_agg(inner_agg_exprs)

    def build_post_projections(
        buckets: t.Sequence[t.Tuple[str, str]],
        agg_aliases: t.Sequence[str],
    ) -> t.Sequence[t.Tuple[exp.Expr, str]]:
        first_v = buckets[0][0]
        typeof_conds = [
            _is_duckdb_pivot_first_type(f"{first_v}_{agg_aliases[i]}") for i in unknown_indices
        ]
        pivot_first_cond = typeof_conds[0]
        for cond in typeof_conds[1:]:
            pivot_first_cond = exp.and_(pivot_first_cond, cond)

        projections: t.List[t.Tuple[exp.Expr, str]] = []
        for v_alias, pub_prefix in buckets:
            pres_gt_zero = exp.GT(
                this=exp.column(f"{v_alias}_{agg_aliases[pres_idx]}", quoted=True),
                expression=exp.Literal.number(0),
            )
            for (aggregation, public_suffix, fallback, _), a_alias in zip(specs, agg_aliases):
                col_ref = exp.column(f"{v_alias}_{a_alias}", quoted=True)
                public_name = f"{pub_prefix}_{public_suffix}"
                if fallback is not None:
                    _, aggregate, _, _ = counts_by_id[id(aggregation)]
                    present_expr = _replace_aggregate_in_body(aggregation, aggregate, col_ref)
                    expr: exp.Expr = (
                        exp.case()
                        .when(pres_gt_zero.copy(), present_expr)
                        .when(pivot_first_cond.copy(), exp.null())
                        .else_(fallback.copy())
                    )
                else:
                    expr = col_ref
                projections.append((expr, public_name))
        return projections

    return wrap_pivot_preserving_native(pivot, inner_agg_exprs, build_post_projections)


def use_spark_nulls_in_pivots(
    expression: exp.Expr,
    get_types: t.Callable[[exp.Expr, exp.Pivot], t.Optional[t.List[t.Optional[exp.DataType]]]],
    *,
    rewrite: bool = True,
) -> None:
    """
    Make the counts of a Spark PIVOT return NULL for missing groups only when Spark itself
    selects PivotFirst (all aggregate result types are boolean, integer, float, or decimal).

    Otherwise Spark uses conditional aggregation, where missing COUNTs and COUNT_IFs return 0.
    """
    for pivot in reversed(list(expression.find_all(exp.Pivot))):
        if pivot.unpivot or not pivot.args.get("spark_pivot"):
            continue
        agg_info = [_aggregate_is_null_preserving(pivot, agg) for agg in pivot.expressions]
        has_count = any(_is_count_aggregate(agg) for agg, _ in agg_info)
        has_non_null = any(not is_null for _, is_null in agg_info)
        has_first_filter = any(
            isinstance(flt.this, exp.First) and flt.find_ancestor(exp.Pivot, exp.Query) is pivot
            for flt in pivot.find_all(exp.Filter)
        )
        if not has_count and not has_non_null and not has_first_filter:
            continue

        types = get_types(expression, pivot)
        has_known_non_pivot_first = bool(
            types
            and len(types) == len(pivot.expressions)
            and any(
                dt is not None
                and not dt.is_type(exp.DataType.Type.UNKNOWN)
                and not dt.is_type(*_SPARK_PIVOT_FIRST_TYPES)
                for dt in types
            )
        )
        if has_known_non_pivot_first:
            pivot.set("spark_pivot_mode", "cond_agg")
            if rewrite:
                _rewrite_conditional_agg_pivot(pivot)
            continue

        all_known_pivot_first = bool(
            types
            and len(types) == len(pivot.expressions)
            and all(dt is not None and dt.is_type(*_SPARK_PIVOT_FIRST_TYPES) for dt in types)
        )
        if not all_known_pivot_first:
            if not has_count:
                if has_non_null:
                    pivot.set("has_other_values", True)
                continue
            rewritable_counts: t.List[t.Tuple[exp.Expr, exp.Expr, exp.Expr, t.Optional[str]]] = []
            all_counts_rewritable = True
            for aggregation, (aggregate, is_null) in zip(list(pivot.expressions), agg_info):
                if _is_count_aggregate(aggregate):
                    assert aggregate is not None
                    count = _native_count_expr(aggregate) if is_null else None
                    name = None
                    if len(pivot.expressions) > 1 and not aggregation.alias:
                        name = aggregation.args.get("spark_count_name") or _count_name(aggregation)
                        count = count if name else None
                    if count is not None:
                        rewritable_counts.append((aggregation, aggregate, count, name))
                    else:
                        all_counts_rewritable = False
                        pivot.set("has_other_values", True)
                elif not is_null:
                    pivot.set("has_other_values", True)
            if rewritable_counts and not _wrap_unresolved_pivot_with_typeof(
                expression, pivot, types, rewritable_counts, rewrite=rewrite
            ):
                pivot.set("has_other_values", True)
                if rewrite:
                    if _pivot_value_entries(pivot) is None:
                        raise UnsupportedOperationError(
                            "Cannot determine Spark PIVOT output column names for non-constant or "
                            "unsupported PIVOT IN values. Alias each PIVOT IN value or use "
                            "deterministic literal constants."
                        )
                    raise UnsupportedOperationError(
                        "Cannot determine Spark PIVOT missing-group COUNT semantics for unresolved "
                        "sibling aggregate types. Alias the sibling aggregate expression, or "
                        "register the source table schema in the catalog when SQLGlot can infer "
                        "the aggregate type (schema registration alone cannot resolve opaque "
                        "functions or macros)."
                    )
            elif not all_counts_rewritable:
                pivot.set("has_other_values", True)
            continue

        pivot.set("spark_pivot_mode", "pivot_first")
        if not has_count:
            if has_non_null:
                pivot.set("has_other_values", True)
            continue

        needs_presence_wrap = any(_is_count_aggregate(agg) and is_null for agg, is_null in agg_info)
        if needs_presence_wrap and _pivot_value_entries(pivot) is not None:
            inner_agg_exprs: t.List[exp.Expr] = []
            # Each entry: (orig_agg, aggregate_or_None_if_not_gated)
            gated_specs: t.List[t.Tuple[exp.Expr, t.Optional[exp.Expr]]] = []
            for aggregation, (aggregate, is_null) in zip(list(pivot.expressions), agg_info):
                if _is_count_aggregate(aggregate):
                    assert aggregate is not None
                    native_cnt = _native_count_expr(aggregate) if is_null else None
                    if native_cnt is not None:
                        inner_agg_exprs.append(native_cnt)
                        gated_specs.append((aggregation, aggregate))
                        continue
                    is_null = False
                if not is_null:
                    pivot.set("has_other_values", True)
                inner_agg_exprs.append(aggregation.unalias().copy())
                gated_specs.append((aggregation, None))

            if rewrite and any(agg is not None for _, agg in gated_specs):
                pres_idx = _find_or_add_presence_agg(inner_agg_exprs)

                def build_presence_post_projections(
                    buckets: t.Sequence[t.Tuple[str, str]],
                    agg_aliases: t.Sequence[str],
                    _pivot: exp.Pivot = pivot,
                    _gated_specs: t.Sequence[t.Tuple[exp.Expr, t.Optional[exp.Expr]]] = gated_specs,
                    _pres_idx: int = pres_idx,
                ) -> t.Sequence[t.Tuple[exp.Expr, str]]:
                    projs: t.List[t.Tuple[exp.Expr, str]] = []
                    for v_alias, pub_prefix in buckets:
                        pres_gt_zero = exp.GT(
                            this=exp.column(f"{v_alias}_{agg_aliases[_pres_idx]}", quoted=True),
                            expression=exp.Literal.number(0),
                        )
                        for (orig_agg, gated_agg), a_alias in zip(_gated_specs, agg_aliases):
                            col_ref = exp.column(f"{v_alias}_{a_alias}", quoted=True)
                            pub_name = _pivot_public_name(_pivot, orig_agg, pub_prefix)
                            if gated_agg is not None:
                                present_expr = _replace_aggregate_in_body(
                                    orig_agg, gated_agg, col_ref
                                )
                                expr: exp.Expr = exp.case().when(pres_gt_zero.copy(), present_expr)
                            else:
                                expr = col_ref
                            projs.append((expr, pub_name))
                    return projs

                wrap_pivot_preserving_native(
                    pivot, inner_agg_exprs, build_presence_post_projections
                )
            continue

        for aggregation, (aggregate, is_null) in zip(list(pivot.expressions), agg_info):
            if _is_count_aggregate(aggregate):
                assert aggregate is not None
                count = _count_or_null(aggregate) if is_null else None
                name = None
                if len(pivot.expressions) > 1 and not aggregation.alias:
                    name = aggregation.args.get("spark_count_name") or _count_name(aggregation)
                    count = count if name else None
                if count and rewrite:
                    aggregate.replace(exp.alias_(count, name, quoted=True) if name else count)
                is_null = is_null and count is not None
            if not is_null:
                pivot.set("has_other_values", True)


def _count_or_null(count: exp.Expr) -> t.Optional[exp.Expr]:
    """The same as a simple COUNT or COUNT_IF, except that it is NULL if there are no rows."""
    if isinstance(count, exp.Filter):
        return None
    value = count.this
    if count.expressions or (value.is_star and not isinstance(value, exp.Star)):
        return None
    if isinstance(value, exp.Distinct):
        return None
    if isinstance(count, exp.CountIf):
        number: exp.Expr = exp.case().when(value.copy(), "1").else_("0")
    elif isinstance(value, (exp.Literal, exp.Star)):
        number = exp.Literal.number(1)
    else:
        number = exp.case().when(value.copy().is_(exp.null()), "0").else_("1")
    return exp.cast(exp.Sum(this=number), exp.DataType.Type.BIGINT)


def _count_name(aggregation: exp.Expr) -> t.Optional[str]:
    """The name that Spark gives a COUNT next to another aggregation, if it is a simple one."""
    value = aggregation.this
    if isinstance(value, exp.Distinct):
        value = value.expressions[0]
    if not isinstance(aggregation, exp.Count) or not isinstance(
        value, (exp.Column, exp.Literal, exp.Star)
    ):
        return None
    clean = aggregation.copy()
    for column in clean.find_all(exp.Column):
        column.set("table", None)
        column.set("db", None)
        column.set("catalog", None)
        if isinstance(column.this, exp.Identifier):
            column.this.set("quoted", False)
    return pivot_column_names([clean], dialect="spark")[0].replace("(*)", "(1)")


def rename_lambda_parameters(expression: exp.Expr, view_columns: t.Iterable[str]) -> None:
    """
    Rename the parameters of lambdas that DuckDB can take for a table or column.

    In other databases, `a.b` reads a field of the parameter `a`. DuckDB first looks for a table or
    column with this name. `view_columns` has those of the temporary views that the query reads.
    """
    if not expression.find(exp.Lambda):
        return
    names = {
        identifier.name
        for identifier in expression.find_all(exp.Identifier)
        if isinstance(identifier.parent, exp.Column) or not identifier.find_ancestor(exp.Lambda)
    }.union(view_columns)
    taken = names.union(identifier.name for identifier in expression.find_all(exp.Identifier))
    new_names = set()
    # The columns next to a pivot aren't always known
    has_pivot = expression.find(exp.Pivot) is not None
    for function in expression.find_all(exp.Lambda):
        for name in [parameter.name for parameter in function.expressions]:
            # This includes the parameters of inner lambdas that hide this one
            uses = [
                identifier
                for identifier in function.find_all(exp.Identifier)
                if identifier.name == name and not _is_field_name(identifier)
            ]
            if name in new_names or not (has_pivot or name in names):
                continue
            if any(isinstance(use.parent, exp.Dot) for use in uses):
                new_name = find_new_name(taken, name)
                taken.add(new_name)
                new_names.add(new_name)
                for use in uses:
                    use.set("this", new_name)


def _is_field_name(identifier: exp.Identifier) -> bool:
    """Whether an identifier in a lambda is the name of a column or field, and not a parameter."""
    parent, key = identifier.parent, identifier.arg_key
    return (
        isinstance(parent, (exp.Column, exp.ColumnDef))
        or (isinstance(parent, exp.Dot) and key == "expression")
        or (isinstance(parent, exp.PropertyEQ) and key == "this")
        or key == "alias"
    )


def find_lambda_names(expression: exp.Expr) -> t.Set[str]:
    """
    Find names in front of a field that SQLGlot takes for the parameter of a lambda.

    In SQL for DuckDB, `a.b` can also be a column of a table `a`. DuckDB looks for that first.
    """
    return {
        field.this.name
        for function in expression.find_all(exp.Lambda)
        for field in function.find_all(exp.Dot)
        if isinstance(field.this, exp.Identifier)
    }


def alias_pivoted_ctes(expression: exp.Expr) -> None:
    """
    Use the name of the CTE as the alias of a pivoted table.

    SQLGlot before 30.24 looks up the CTE by this alias. Before 30.33, it can lose the column names
    of an alias. All versions mix up the table with one of an outer query that has the same name.
    """
    from sqlglot.optimizer.scope import traverse_scope

    if not expression.find(exp.Pivot):
        return
    is_old = sqlglot_version() < (30, 33)
    tables = expression.find_all(exp.Table, exp.Subquery, exp.UDTF, exp.Pivot)
    names = [table.alias_or_name for table in tables]
    for scope in traverse_scope(expression):
        source_names = [name for name, _ in scope.references]
        outer_names: t.Set[str] = set()
        inner = scope
        while inner.parent:
            if inner.can_be_correlated:
                outer_names.update(name for name, _ in inner.parent.references)
            inner = inner.parent
        for table in scope.tables:
            pivots, alias = table.args.get("pivots"), table.args.get("alias")
            if not pivots or pivots[0].unpivot or table.db or table.name not in scope.cte_sources:
                continue
            is_outer_name = table.alias_or_name in outer_names
            if not is_outer_name and not (alias and is_old):
                continue
            if pivots[0].args.get("has_other_values"):
                # SQLGlot's error is better than a wrong result
                continue
            if not alias:
                alias = exp.TableAlias(this=table.this.copy())
                table.set("alias", alias)
            is_next_to_star = is_old and pivots[0].args.get("next_to_star")
            cte = scope.cte_sources[table.name].expression.find_ancestor(exp.CTE)
            own_name = cte and cte.args.get("own_name")
            if is_next_to_star and not (alias.name == own_name != pivots[-1].alias):
                continue
            # SQLGlot can mix up tables that have the same name, also if one is in an inner query
            is_taken = table.name in (outer_names if alias.name == table.name else names)
            needs_subquery = (alias.columns or is_taken) and not is_next_to_star
            name = table.this
            if needs_subquery:
                name = exp.to_identifier(find_new_name(names, name.name), quoted=name.quoted)
            columns = [column for pivot in pivots for column in pivot.find_all(exp.Column)]
            if source_names.count(alias.name) == 1:
                columns += [star for star in scope.stars if isinstance(star, exp.Column)]
            if names.count(alias.name) == 1:
                # Another table can't have this name, also not in an outer query
                columns += scope.columns
            for column in columns:
                if len(column.parts) > 1 and column.parts[0].name == alias.name:
                    column.parts[0].replace(name.copy())
            alias.set("this", name.copy())
            names.append(name.name)
            if needs_subquery:
                query = exp.select("*").from_(exp.Table(this=table.this.copy()))
                table.replace(exp.Subquery(**{**table.args, "this": query}))


def pushdown_unambiguous_predicates(expression: exp.Expr, dialect: DialectType = None) -> exp.Expr:
    """
    Move conditions into the queries they filter, unless a subquery in them reuses a table name.

    SQLGlot only compares names. It would take the columns of a table in the subquery for those of
    the outer table with the same name, or move a subquery above a CTE it reads.
    """
    from sqlglot.optimizer.pushdown_predicates import pushdown_predicates
    from sqlglot.optimizer.scope import traverse_scope

    scopes = traverse_scope(expression)
    references = scopes[-1].ref_count() if scopes else {}
    with_ = expression.args.get("with_")
    cte_order = {cte.alias: i for i, cte in enumerate(with_.expressions if with_ else ())}
    for scope in scopes:
        source_positions = [
            cte_order[node.name]
            for node, source in scope.selected_sources.values()
            if isinstance(node, exp.Table)
            and not node.db
            and not node.catalog
            and node.name in cte_order
            and isinstance(getattr(source, "expression", None), exp.Select)
            and references[id(source)] == 1
        ]
        for subquery in scope.subquery_scopes:
            tables = list(
                subquery.expression.find_all(exp.Table, exp.Subquery, exp.UDTF, exp.Pivot)
            )
            names = {table.alias_or_name for table in tables}
            cte_positions = [
                cte_order[table.name]
                for table in tables
                if isinstance(table, exp.Table)
                and not table.db
                and not table.catalog
                and table.name in cte_order
            ]
            if any(_renames_columns(scope, name, references) for name in names) or (
                cte_positions and source_positions and max(cte_positions) >= min(source_positions)
            ):
                _keep_condition(subquery.expression)
        if sqlglot_version() < (30, 22):
            # These versions can move some parts of an OR and forget the others
            for condition in scope.find_all(exp.Or):
                if len(exp.column_table_names(condition)) > 1:
                    _keep_condition(condition)
    expression = pushdown_predicates(expression, dialect=dialect)
    if sqlglot_version() < (30, 23):
        # To merge a joined query, these versions look for all columns of the join condition in it,
        # also for those of a table in a subquery
        for scope in traverse_scope(expression):
            for join in scope.expression.args.get("joins") or []:
                queries = join.args["on"].find_all(exp.Query) if join.args.get("on") else []
                query = _get_source_query(scope, join.alias_or_name)
                if query and any(subquery.args.get("other_table") for subquery in queries):
                    _keep_query(query)
    for node in list(expression.find_all(exp.Column, exp.Query)):
        node.set("other_table", None)
    return expression


def _renames_columns(scope: t.Any, name: str, references: t.Mapping[int, int]) -> bool:
    """
    Whether SQLGlot can move a condition on this table into a query that renames its columns.

    It only moves a condition into a SELECT that is read once, and from there into the next one.
    """
    while isinstance(select := _get_source_query(scope, name), exp.Select):
        scope = scope.selected_sources[name][1]
        if references[id(scope)] > 1:
            return False
        for projection in select.selects:
            column = projection.unalias()
            names = (name, projection.alias_or_name)
            if not isinstance(column, exp.Column) or (column.table, column.name) != names:
                return True
    return False


def _get_source_query(scope: t.Any, name: str) -> t.Optional[exp.Query]:
    _, source = scope.selected_sources.get(name, (None, None))
    query = getattr(source, "expression", None)
    return query if isinstance(query, exp.Query) else None


def _keep_condition(condition: exp.Expr) -> None:
    query = condition.parent_select
    for node in list(condition.find_all(exp.Column, exp.Query)):
        if node.parent_select is query:
            # SQLGlot doesn't move a condition with columns of another table
            node.set("other_table", exp.column("_", table="_"))


def has_unknown_columns(expression: exp.Expr) -> bool:
    """
    Find columns that their query can't see.

    SQLGlot can lose a column that a CTE or a derived table in a subquery reads from an outer query.
    """
    from sqlglot.optimizer.scope import Scope, traverse_scope

    pivots = {pivot.alias for pivot in expression.find_all(exp.Pivot)}
    for scope in traverse_scope(expression):
        tables = {name for name, _ in scope.references}
        for column in scope.columns:
            # A field of a struct can have more names in front of it than just the table
            names = [part.name for part in column.parts[:-1]]
            if not names or not pivots.isdisjoint(names) or column.find_ancestor(exp.Pivot):
                continue
            if tables.isdisjoint(names):
                if not scope.can_be_correlated:
                    return True
                continue
            source = scope.sources.get(column.table) if len(names) == 1 else None
            if isinstance(source, Scope) and isinstance(source.expression, exp.Query):
                columns = source.outer_columns or source.expression.named_selects
                if column.name not in columns and "*" not in columns:
                    return True
    return False


def has_unclear_names(expression: exp.Expr, schema: Schema) -> bool:
    """Whether only DuckDB can tell what a name means. SQLGlot would guess it or raise an error."""
    lambda_names = find_lambda_names(expression)
    tables = expression.find_all(exp.Table, exp.Subquery)
    return (
        any(table.alias_or_name in lambda_names for table in tables)
        or has_repeated_aliases(expression)
        or any(is_unclear for _, _, is_unclear in find_columns_of_outer_ctes(expression, schema))
        or any(True for _ in find_local_struct_shadowing_outer(expression, schema))
        or any(True for _ in find_columns_of_unclear_tables(expression, schema))
        or any(True for _ in find_whole_row_columns(expression, schema))
        or any(True for _ in find_ambiguous_select_aliases(expression, schema))
    )


def has_outer_cte_shadowing(expression: exp.Expr, schema: Schema) -> bool:
    """Whether any outer table reference in a subquery is shadowed by an inner column."""
    from sqlglot.optimizer.scope import traverse_scope

    for scope in traverse_scope(expression):
        own_tables = [name for name, _ in scope.references if name in scope.sources]
        if len(own_tables) != len(set(own_tables)):
            continue
        for column in scope.external_columns:
            _, parts = _column_root_and_parts(column)
            if not parts:
                continue
            names = [part.name for part in parts]
            table_scope, count, _ = next(_find_tables(scope, names), (scope, 0, []))
            if table_scope is scope or count != 1:
                continue
            if any(names[0] in _source_columns(scope, table, schema) for table in own_tables):
                return True
    return False


def has_repeated_aliases(expression: exp.Expr) -> bool:
    """Whether a query gives two of its tables the same alias. SQLGlot can't optimize that."""
    from sqlglot.optimizer.scope import traverse_scope

    for scope in traverse_scope(expression):
        aliases = [
            name
            for name, table in scope.references
            if name and (table.alias or not isinstance(table, exp.Table))
        ]
        if len(aliases) > len(set(aliases)):
            return True
    return False


def _column_root_and_parts(column: exp.Column) -> t.Tuple[exp.Expr, t.List[exp.Identifier]]:
    """Get a column with any enclosing struct-field dots, and all of its identifier parts."""
    parts = [part for part in column.parts if isinstance(part, exp.Identifier)]
    if len(parts) != len(column.parts):
        return column, []
    node: exp.Expr = column
    while isinstance(node.parent, exp.Dot) and node.arg_key == "this":
        if not isinstance(node.parent.expression, exp.Identifier):
            break
        node = node.parent
        parts.append(node.expression)
    return node, parts


def _source_columns(
    scope: t.Any, table_name: str, schema: Schema, seen: t.Optional[t.Set[int]] = None
) -> t.Sequence[str]:
    """Get columns of a source, following SELECT * through derived tables and CTEs."""
    from sqlglot.optimizer.resolver import Resolver
    from sqlglot.optimizer.scope import Scope

    ref_names = [name for name, _ in scope.references]
    if table_name not in scope.sources or len(ref_names) > len(set(ref_names)):
        return []
    columns = list(Resolver(scope, schema).get_source_columns(table_name))
    if "*" not in columns:
        return columns
    source = scope.sources.get(table_name)
    if not isinstance(source, Scope):
        return columns
    seen = seen if seen is not None else set()
    if id(source) in seen:
        return columns
    seen.add(id(source))
    sub_names = [name for name, _ in source.references]
    if len(sub_names) > len(set(sub_names)):
        return columns
    resolved: t.List[str] = [col for col in columns if col != "*"]
    for sub_name in source.selected_sources:
        for col in _source_columns(source, sub_name, schema, seen):
            if col != "*" and col not in resolved:
                resolved.append(col)
    return resolved or columns


def _is_lambda_parameter(column: exp.Column) -> bool:
    """Whether a column's leading identifier is bound by an enclosing lambda parameter."""
    if not column.parts or not isinstance(column.parts[0], exp.Identifier):
        return False
    lead = column.parts[0].name
    node: t.Optional[exp.Expr] = column.parent
    while node is not None:
        if isinstance(node, exp.Lambda) and any(p.name == lead for p in node.expressions):
            return True
        node = node.parent
    return False


def find_whole_row_columns(
    expression: exp.Expr, schema: Schema
) -> t.Iterator[t.Tuple[exp.Column, t.List[exp.Table]]]:
    """
    Find bare or schema-qualified columns matching a local table as a whole-row reference.

    In DuckDB, `MAX(s)` over `FROM d.s` and `MAX(b.a)` over unaliased `FROM b.a` read the whole
    row as a struct, whereas SQLGlot would rebind them to an outer scalar column or raise an
    unresolved-column error.
    """
    from sqlglot.optimizer.scope import traverse_scope

    seen: t.Set[int] = set()
    for scope in traverse_scope(expression):
        columns = [column for column in scope.columns if id(column) not in seen]
        seen.update(map(id, columns))
        own_tables = [name for name, _ in scope.references if name in scope.sources]
        if not own_tables:
            continue
        own_table_set = set(own_tables)
        own_cols = {
            col
            for tname in own_tables
            for col in _source_columns(scope, tname, schema)
            if col != "*"
        }
        own_schema_tables: t.Dict[t.Tuple[str, ...], t.List[exp.Table]] = {}
        for table in scope.tables:
            if not table.alias and table.db:
                key = (
                    (table.catalog, table.db, table.name)
                    if table.catalog
                    else (table.db, table.name)
                )
                own_schema_tables.setdefault(key, []).append(table)
        select_aliases = (
            set(scope.expression.named_selects)
            if isinstance(scope.expression, exp.Select)
            else set()
        )
        for column in columns:
            if (
                not isinstance(column.this, exp.Identifier)
                or column.find_ancestor(exp.Pivot)
                or _is_lambda_parameter(column)
                or (isinstance(column.parent, exp.Dot) and column.arg_key == "this")
            ):
                continue
            if not column.table and not column.db and not column.catalog:
                name = column.name
                if name not in own_table_set or name in own_cols:
                    continue
                if name in select_aliases and column.find_ancestor(
                    exp.Order, exp.Group, exp.Having, exp.Qualify
                ):
                    continue
                yield column, []
            elif own_schema_tables:
                parts = [part.name for part in column.parts if isinstance(part, exp.Identifier)]
                if len(parts) != len(column.parts) or len(parts) < 2:
                    continue
                matched = own_schema_tables.get(tuple(parts))
                if matched and not any(
                    ref_name == parts[0] and ref_table not in matched
                    for ref_name, ref_table in scope.references
                ):
                    yield column, matched


def find_ambiguous_select_aliases(expression: exp.Expr, schema: Schema) -> t.Iterator[exp.Column]:
    """
    Find unqualified columns matching a non-trivial SELECT alias in the same SELECT when a local
    source has unknown columns (or on older SQLGlot, a known column with that name).

    In DuckDB, input columns take precedence over SELECT aliases in SELECT/WHERE/GROUP BY/HAVING,
    whereas SQLGlot < 30.33 expands the alias unconditionally and SQLGlot >= 30.33 raises
    OptimizeError when source schemas are missing.
    """
    from sqlglot.optimizer.scope import traverse_scope

    seen: t.Set[int] = set()
    older_sqlglot = sqlglot_version() < (30, 33)
    for scope in traverse_scope(expression):
        select = scope.expression
        if not isinstance(select, exp.Select) or not scope.sources:
            continue
        columns = [
            column
            for column in select.find_all(exp.Column)
            if column.parent_select is select and id(column) not in seen
        ]
        seen.update(map(id, columns))
        alias_projections: t.Dict[str, t.List[exp.Expr]] = {}
        for proj in select.selects:
            if isinstance(proj, exp.Alias) and proj.alias:
                if (
                    isinstance(proj.this, exp.Column)
                    and not proj.this.table
                    and not proj.this.db
                    and not proj.this.catalog
                    and proj.this.name.lower() == proj.alias.lower()
                ):
                    continue
                alias_projections.setdefault(proj.alias.lower(), []).append(proj)
        if not alias_projections:
            continue
        own_tables = [name for name, _ in scope.references if name in scope.sources]
        has_unknown_source = len(own_tables) != len(set(own_tables)) or not own_tables
        own_cols: t.Set[str] = set()
        if not has_unknown_source:
            for tname in own_tables:
                cols = _source_columns(scope, tname, schema)
                if not cols or "*" in cols:
                    has_unknown_source = True
                own_cols.update(c.lower() for c in cols if c != "*")
        candidates: t.List[exp.Column] = []
        ambiguous_names: t.Set[str] = set()
        for column in columns:
            if (
                column.parent_select is not select
                or column.table
                or column.db
                or column.catalog
                or not isinstance(column.this, exp.Identifier)
                or column.find_ancestor(exp.Pivot, exp.Order)
                or _is_lambda_parameter(column)
                or (isinstance(column.parent, exp.Dot) and column.arg_key == "this")
            ):
                continue
            lname = column.name.lower()
            projs = alias_projections.get(lname)
            if not projs:
                continue
            if not (has_unknown_source or (older_sqlglot and lname in own_cols)):
                continue
            candidates.append(column)
            in_own_def = False
            if len(projs) == 1:
                parent = column.parent
                while parent is not None and parent is not select:
                    if parent is projs[0]:
                        in_own_def = True
                        break
                    parent = parent.parent
            if not in_own_def:
                ambiguous_names.add(lname)
        for column in candidates:
            if column.name.lower() in ambiguous_names:
                yield column


def find_shadowed_outer_columns(
    expression: exp.Expr, schema: Schema
) -> t.Iterator[t.Tuple[exp.Expr, t.List[exp.Identifier]]]:
    """
    Find unqualified outer references that `qualify` would prefix with an outer table name
    colliding with a column of the inner query (for example `z.x` turned into `s.z.x` next to
    an inner column `s`).
    """
    from sqlglot.optimizer.scope import traverse_scope

    seen: t.Set[int] = set()
    for scope in traverse_scope(expression):
        columns = [column for column in scope.columns if id(column) not in seen]
        seen.update(map(id, columns))
        if not scope.is_subquery:
            continue
        own_tables = [name for name, _ in scope.references if name in scope.sources]
        own_cols = {
            col
            for tname in own_tables
            for col in _source_columns(scope, tname, schema)
            if col != "*"
        }
        if not own_cols:
            continue
        for column in columns:
            if column.find_ancestor(exp.Pivot) or _is_lambda_parameter(column):
                continue
            node, parts = _column_root_and_parts(column)
            if not parts:
                continue
            names = [part.name for part in parts]
            if len(parts) > 1 and next(_find_tables(scope, names), None) is not None:
                continue
            col_name = names[0]
            if col_name in own_cols or (len(parts) == 1 and col_name in scope.sources):
                continue
            outer = scope.parent
            can_read = scope.is_subquery
            while outer is not None and can_read:
                outer_refs = [name for name, _ in outer.references]
                outer_matches = (
                    [
                        tname
                        for tname in outer.selected_sources
                        if col_name in _source_columns(outer, tname, schema)
                    ]
                    if len(outer_refs) == len(set(outer_refs))
                    else []
                )
                if outer_matches:
                    if any(tname in own_cols for tname in outer_matches):
                        yield node, parts
                    break
                can_read = outer.is_subquery
                outer = outer.parent


def _dtype_could_be_struct(dtype: t.Optional[exp.DataType]) -> bool:
    return dtype is None or dtype.is_type(
        exp.DataType.Type.STRUCT,
        exp.DataType.Type.UNION,
        exp.DataType.Type.UNKNOWN,
        exp.DataType.Type.NULL,
    )


def _expr_could_be_struct(
    expr: exp.Expr,
    scope: t.Any,
    schema: Schema,
    seen: t.Set[t.Tuple[int, str, str]],
) -> bool:
    inner = expr.unalias()
    if isinstance(inner, exp.Struct):
        return True
    if isinstance(inner, (exp.Literal, exp.Boolean)):
        return False
    if isinstance(inner, exp.Cast):
        to = inner.to
        return not isinstance(to, exp.DataType) or _dtype_could_be_struct(to)
    if isinstance(inner, exp.Column) and not inner.db and not inner.catalog:
        if inner.table:
            if inner.table in scope.sources:
                return _column_could_be_struct(scope, inner.table, inner.name, schema, seen)
            return True
        matches = [
            src_name
            for src_name in scope.selected_sources
            if inner.name in _source_columns(scope, src_name, schema)
        ]
        return not matches or any(
            _column_could_be_struct(scope, src_name, inner.name, schema, seen)
            for src_name in matches
        )
    annotated = TypeAnnotator(schema=schema).annotate(inner.copy())
    return _dtype_could_be_struct(annotated.type)


def _column_could_be_struct(
    scope: t.Any,
    table_name: str,
    col_name: str,
    schema: Schema,
    seen: t.Optional[t.Set[t.Tuple[int, str, str]]] = None,
) -> bool:
    from sqlglot.optimizer.scope import Scope

    seen = seen if seen is not None else set()
    key = (id(scope), table_name, col_name)
    if key in seen:
        return True
    seen.add(key)

    source = scope.sources.get(table_name)
    if isinstance(source, exp.Table):
        dtype = schema.get_column_type(source, col_name)
        if isinstance(dtype, str):
            dtype = exp.DataType.build(dtype, dialect=schema.dialect)
        return _dtype_could_be_struct(dtype if isinstance(dtype, exp.DataType) else None)
    if not isinstance(source, Scope):
        return True

    query = source.expression
    if isinstance(query, exp.Union):
        union_scopes = source.union_scopes
        if not union_scopes:
            return True
        return any(
            _column_could_be_struct(branch, branch_src, col_name, schema, seen)
            for branch in union_scopes
            for branch_src in branch.selected_sources
            if col_name in _source_columns(branch, branch_src, schema)
        )
    if not isinstance(query, exp.Select):
        return True

    for projection in query.selects:
        if isinstance(projection, exp.Star) or (
            isinstance(projection, exp.Column) and projection.is_star
        ):
            continue
        if projection.alias_or_name == col_name:
            return _expr_could_be_struct(projection, source, schema, seen)

    if any(
        isinstance(p, exp.Star) or (isinstance(p, exp.Column) and p.is_star) for p in query.selects
    ):
        matches = [
            sub_name
            for sub_name in source.selected_sources
            if col_name in _source_columns(source, sub_name, schema)
        ]
        if matches:
            return any(
                _column_could_be_struct(source, sub_name, col_name, schema, seen)
                for sub_name in matches
            )
    return True


def find_local_struct_shadowing_outer(
    expression: exp.Expr, schema: Schema
) -> t.Iterator[t.Tuple[exp.Expr, t.List[exp.Identifier]]]:
    """
    Find 2-part references `t.f` where `t` matches an outer table AND a local source has a
    struct (or unknown-type) column named `t`.

    DuckDB resolves `t.f` to the local struct field, whereas SQLGlot binds it to outer `t.f`.
    """
    from sqlglot.optimizer.scope import traverse_scope

    for scope in traverse_scope(expression):
        own_tables = [name for name, _ in scope.references if name in scope.sources]
        if len(own_tables) != len(set(own_tables)):
            continue
        for column in scope.external_columns:
            node, parts = _column_root_and_parts(column)
            if len(parts) != 2:
                continue
            names = [part.name for part in parts]
            table_scope, count, _ = next(_find_tables(scope, names), (scope, 0, []))
            if table_scope is scope or count != 1:
                continue
            for table in own_tables:
                if names[0] in _source_columns(scope, table, schema) and _column_could_be_struct(
                    scope, table, names[0], schema
                ):
                    yield node, parts
                    break


def find_columns_of_outer_ctes(
    expression: exp.Expr, schema: Schema
) -> t.Iterator[t.Tuple[exp.Expr, t.List[exp.Identifier], bool]]:
    """
    Find columns of outer tables that SQLGlot can take for a field of a column in their own query.

    This covers outer CTEs with an alias that is their own name, and dotted field accesses on any
    outer table. The third value is whether the query has a column with that name, too. Only DuckDB
    can tell then which one is meant.
    """
    from sqlglot.optimizer.scope import traverse_scope

    ctes = {cte.alias: cte for cte in expression.find_all(exp.CTE)}
    for scope in traverse_scope(expression):
        own_tables = [name for name, _ in scope.references if name in scope.sources]
        has_unique_names = len(own_tables) == len(set(own_tables))
        next_sources = scope.parent.sources if scope.parent else {}
        for column in scope.external_columns:
            node, parts = _column_root_and_parts(column)
            if not parts:
                continue
            names = [part.name for part in parts]
            table_scope, count, tables = next(_find_tables(scope, names), (scope, 0, []))
            if table_scope is scope or count != 1:
                continue
            cte = ctes.get(tables[-1].name)
            has_fields = len(names) > 2
            if not has_fields and (
                not cte
                or cte.args.get("own_name") != names[0]
                # SQLGlot always looks for `t.x` in the next outer query
                or names[0] in next_sources
            ):
                continue
            yield (
                node,
                parts,
                has_unique_names
                and any(names[0] in _source_columns(scope, table, schema) for table in own_tables),
            )


def find_columns_of_unclear_tables(
    expression: exp.Expr, schema: Schema
) -> t.Iterator[t.Tuple[exp.Expr, t.List[exp.Identifier], int, t.List[exp.Expr]]]:
    """
    Find columns for which SQLGlot can choose the wrong table.

    It takes `t.x` for a column of the query's own table `t`, even if only an outer one has it. For
    `d.t.x`, it uses the next table `t`, even if that isn't in `d` or if `t` is a column of `d`. The
    third value is how many of the names belong to the first possible table, and the fourth lists
    any unaliased tables matched by full name.
    """
    from sqlglot.optimizer.scope import traverse_scope

    seen = set()
    for scope in traverse_scope(expression):
        # An outer query also has the columns of its subqueries, but not their tables
        columns = [column for column in scope.columns if id(column) not in seen]
        seen.update(map(id, columns))
        for column in columns:
            node, parts = _column_root_and_parts(column)
            if not parts:
                continue
            names = [part.name for part in parts]
            guess = _guess_table(scope, [part.name for part in column.parts])
            matches = list(_find_tables(scope, names))
            if [match[:2] for match in matches] == [guess]:
                continue
            possible = []
            for table_scope, count, tables in matches:
                known = _get_known_columns(table_scope, names[count - 1], schema)
                is_own = table_scope is scope
                if not is_own or not known or names[count] in known:
                    possible.append((table_scope, count, tables))
                # DuckDB falls through when a field extraction hits a non-struct column; SQLGlot
                # already compares the full names of the query's own tables.
                if (names[count] in known and len(names) == count + 1) or (is_own and count > 1):
                    break
            if possible:
                (table_scope, count, tables), *others = possible
                # The same table would have the same columns
                if guess != (table_scope, count) or any(other[2] != tables for other in others):
                    full_tables = [table for _, c, ts in possible if c > 1 for table in ts]
                    yield node, parts, count, full_tables


def hide_columns_of_outer_tables(
    expression: exp.Expr, schema: Schema, *, hide_shadowed_outer: bool = True
) -> exp.Expr:
    """
    Rule that has to run before `qualify`, and `show_columns_of_outer_tables` after it.

    SQLGlot would raise an error for a column that only an outer table with the same name has. Before
    30.22, it only finds a CTE from all nested queries by its own name. With an alias, it can take
    `t.x` for a field of a column `t` if a table there has unknown columns.
    """
    columns = [
        (node, parts, 1, []) for node, parts, _ in find_columns_of_outer_ctes(expression, schema)
    ]
    columns.extend(find_columns_of_unclear_tables(expression, schema))
    verbatim: t.Dict[int, t.Tuple[exp.Expr, t.List[exp.Identifier]]] = (
        {id(node): (node, parts) for node, parts in find_shadowed_outer_columns(expression, schema)}
        if hide_shadowed_outer
        else {}
    )
    for column, full_tables in find_whole_row_columns(expression, schema):
        parts = [part for part in column.parts if isinstance(part, exp.Identifier)]
        if parts:
            for table in full_tables:
                table.meta["keep_full_name"] = True
            verbatim.setdefault(id(column), (column, parts))
    for column in find_ambiguous_select_aliases(expression, schema):
        verbatim.setdefault(id(column), (column, [t.cast(exp.Identifier, column.this)]))

    hidden_ids: t.Set[int] = set()
    for node, parts, count, full_tables in {
        id(node): (node, parts, count, full_tables) for node, parts, count, full_tables in columns
    }.values():
        hidden_ids.add(id(node))
        for table in full_tables:
            table.meta["keep_full_name"] = True
        hidden = exp.Dot.build(parts)
        hidden.meta["table_names"] = count
        node.replace(hidden)

    for node_id, (node, parts) in verbatim.items():
        if node_id in hidden_ids:
            continue
        if len(parts) > 1:
            hidden_node: exp.Expr = exp.Dot.build([p.copy() for p in parts])
            hidden_node.meta["hidden_column"] = node.copy()
            node.replace(hidden_node)
        else:
            var = exp.Var(this=parts[0].name)
            var.meta["hidden_column"] = node.copy()
            node.replace(var)
    return expression


def show_columns_of_outer_tables(expression: exp.Expr) -> exp.Expr:
    for table in expression.find_all(exp.Table):
        # The alias is from `qualify`
        if table.meta.pop("keep_full_name", False) and table.alias == table.name:
            table.set("alias", None)
    for hidden in list(expression.find_all(exp.Var, exp.Dot)):
        original = hidden.meta.get("hidden_column")
        if original is not None:
            hidden.replace(original)
            continue
        if isinstance(hidden, exp.Dot):
            count = hidden.meta.get("table_names")
            if not count:
                continue
            parts = t.cast(t.List[exp.Identifier], list(hidden.flatten()))
            hidden.replace(
                exp.column(parts[count], *reversed(parts[:count]), fields=parts[count + 1 :])
            )
    return expression


def _has_full_name(table: exp.Expr, names: t.List[str]) -> bool:
    parts = table.parts if isinstance(table, exp.Table) else []
    return [part.name for part in parts][-len(names) :] == names


def _guess_table(scope: t.Any, names: t.List[str]) -> t.Optional[t.Tuple[t.Any, int]]:
    """
    Get the query with the table that SQLGlot uses for a column, and how many names belong to it.

    SQLGlot only compares the name in front of the last one, and then the first one.
    """
    for start in (len(names) - 2, 0):
        for table_scope, _, _ in _find_tables(scope, names[start : start + 2]):
            return table_scope, start + 1
    return None


def _find_tables(
    scope: t.Any, names: t.List[str]
) -> t.Iterator[t.Tuple[t.Any, int, t.List[exp.Expr]]]:
    """
    Find the tables that the names of a column can start with, in the order in which DuckDB looks.

    For `d.t.x`, that is a table `d.t` or else a table `d` with a column `t`, first in the query
    itself and then in its outer queries. The second value is how many names belong to the table.
    """
    can_read = True
    while scope:
        for count in range(len(names) - 1, 0, -1) if can_read else []:
            tables = [
                table
                for name, table in scope.references
                if name == names[count - 1]
                # DuckDB only knows the full name of a table without an alias
                and (count == 1 or (not table.alias and _has_full_name(table, names[:count])))
            ]
            if tables:
                yield scope, count, tables
        # A CTE or a derived table can't read the other tables of its query
        can_read = scope.is_subquery
        scope = scope.parent


def _get_known_columns(scope: t.Any, name: str, schema: Schema) -> t.Sequence[str]:
    """Get the columns of a table, or nothing if SQLGlot doesn't know all of them."""
    from sqlglot.optimizer.resolver import Resolver

    names = [name for name, _ in scope.references]
    if name not in scope.sources or len(names) > len(set(names)):
        return []
    columns = Resolver(scope, schema).get_source_columns(name)
    return [] if "*" in columns else columns


def wrap_table_aliases(expression: exp.Expr) -> exp.Expr:
    """
    Optimizer rule that has to run before `merge_subqueries`.

    SQLGlot sets a plain identifier as the alias where it moves a nested CTE to the top. Since 30.33,
    it can't rename such an alias.
    """
    for table in expression.find_all(exp.Table):
        alias = table.args.get("alias")
        if isinstance(alias, exp.Identifier):
            table.set("alias", exp.TableAlias(this=alias))
    return expression


def _extract_struct_field_type(
    field: t.Optional[exp.Expression],
) -> t.Optional[exp.DataType]:
    if isinstance(field, exp.ColumnDef):
        field = field.kind
    return field if isinstance(field, exp.DataType) else None


def _extract_struct_fields_from_dtype(
    dtype: exp.DataType,
) -> t.Optional[t.List[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]]]:
    fields: t.List[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]] = []
    for field in dtype.expressions:
        if isinstance(field, exp.ColumnDef):
            kind = field.kind if isinstance(field.kind, exp.DataType) else None
            fields.append((field.this, kind))
        elif isinstance(field, exp.DataType):
            fields.append((None, field))
        else:
            return None
    return fields


def _extract_struct_fields_from_expr(
    expression: exp.Expression,
) -> t.Optional[t.List[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]]]:
    expr_type = expression.type
    if expr_type and expr_type.is_type(exp.DataType.Type.STRUCT):
        return _extract_struct_fields_from_dtype(expr_type)

    if isinstance(expression, exp.Struct):
        struct_fields: t.List[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]] = []
        for child in expression.expressions:
            name: t.Optional[exp.Expression] = None
            kind = child.type if isinstance(child.type, exp.DataType) else None
            if alias := child.args.get("alias"):
                name = alias
            elif isinstance(child, exp.Dot) and isinstance(child.expression, exp.Identifier):
                name = child.expression
            elif isinstance(child, (exp.PropertyEQ, exp.EQ, exp.Kwarg)) and child.expression:
                name = child.this
                kind = (
                    child.expression.type
                    if isinstance(child.expression.type, exp.DataType)
                    else None
                )
            elif isinstance(child, exp.Column):
                name = child.this
            struct_fields.append((name, kind))
        return struct_fields

    return None


def _is_placeholder_type(dtype: t.Optional[exp.DataType]) -> bool:
    return dtype is None or dtype.is_type(exp.DataType.Type.NULL, exp.DataType.Type.UNKNOWN)


def _align_struct_fields(
    struct_field_lists: t.Sequence[
        t.Sequence[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]]
    ],
) -> t.List[t.Tuple[t.Optional[exp.Expression], t.List[t.Optional[exp.DataType]]]]:
    arity = len(struct_field_lists[0])
    all_named = all(all(name is not None for name, _ in fields) for fields in struct_field_lists)
    if all_named:
        for normalize_name in (lambda n: n, lambda n: n.lower()):
            first_names = [
                normalize_name(name.name) for name, _ in struct_field_lists[0] if name is not None
            ]
            first_name_set = set(first_names)
            if len(first_name_set) != arity:
                continue
            sibling_maps: t.List[t.Dict[str, t.Optional[exp.DataType]]] = []
            matched = True
            for fields in struct_field_lists:
                by_name = {
                    normalize_name(name.name): kind for name, kind in fields if name is not None
                }
                if len(by_name) != arity or by_name.keys() != first_name_set:
                    matched = False
                    break
                sibling_maps.append(by_name)
            if matched:
                return [
                    (
                        struct_field_lists[0][idx][0],
                        [by_name[name] for by_name in sibling_maps],
                    )
                    for idx, name in enumerate(first_names)
                ]

    return [
        (
            next(
                (fields[idx][0] for fields in struct_field_lists if fields[idx][0] is not None),
                None,
            ),
            [fields[idx][1] for fields in struct_field_lists],
        )
        for idx in range(arity)
    ]


class ContainerTypeAnnotator(TypeAnnotator):
    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        super().__init__(*args, **kwargs)
        self._base_anonymous_spec = self.expression_metadata.get(exp.Anonymous)
        self._base_array_spec = self.expression_metadata.get(exp.Array)
        self.expression_metadata = {
            **self.expression_metadata,
            exp.Anonymous: {
                "annotator": lambda annotator, expression: annotator._annotate_anonymous(expression)
            },
            exp.Array: {
                "annotator": lambda annotator, expression: annotator._annotate_array(expression)
            },
            exp.DPipe: {
                "annotator": lambda annotator, expression: annotator._annotate_dpipe(expression)
            },
            exp.MapFromEntries: {
                "annotator": lambda annotator, expression: annotator._annotate_map_from_entries(
                    expression
                )
            },
        }

    def _delegate_spec(
        self,
        spec: t.Optional[t.Dict[str, t.Any]],
        expression: exp.Expression,
    ) -> None:
        if spec and (annotator := spec.get("annotator")):
            annotator(self, expression)
        elif spec and (returns := spec.get("returns")):
            self._set_type(expression, returns)
        else:
            self._set_type(expression, exp.DataType.Type.UNKNOWN)

    def _infer_array_dpipe_type(self, expression: exp.DPipe) -> t.Optional[exp.DataType]:
        left_type = expression.left.type if expression.left else None
        right_type = expression.right.type if expression.right else None
        if (
            left_type
            and right_type
            and left_type.is_type(exp.DataType.Type.ARRAY)
            and right_type.is_type(exp.DataType.Type.ARRAY)
        ):
            return self._merge_data_types([left_type, right_type])
        return None

    def _annotate_dpipe(self, expression: exp.DPipe) -> exp.DPipe:
        # SQLGlot defaults DPipe (`||`) to VARCHAR, which loses ARRAY container types
        # on array concatenations like `a || b`.
        array_type = self._infer_array_dpipe_type(expression)
        if array_type is not None:
            self._set_type(expression, array_type)
            return expression
        self._set_type(expression, exp.DataType.Type.VARCHAR)
        return expression

    def _annotate_bracket(self, expression: exp.Bracket) -> exp.Bracket:
        # SQLGlot infers array elements but not values read from typed map columns.
        # Propagate a copy of the value/element type so chained lookups retain
        # container types without reparenting schema AST nodes.
        container_type = expression.this.type
        if container_type and container_type.is_type(exp.DataType.Type.MAP):
            value_type = seq_get(container_type.expressions, 1)
            self._set_type(expression, value_type.copy() if value_type else None)
            return expression
        # SQLGlot 30.41 stopped shifting integer subscripts on unknown containers.
        # Preserve the array fallback for functions whose return type isn't known.
        if expression.this.is_type(exp.DataType.Type.UNKNOWN) and expression.expressions[0].is_type(
            *exp.DataType.INTEGER_TYPES
        ):
            self._set_type(expression.this, exp.DataType.Type.ARRAY)
        super()._annotate_bracket(expression)
        if expression.type and expression.type.parent is not None:
            self._set_type(expression, expression.type.copy())
        return expression

    def _annotate_anonymous(self, expression: exp.Anonymous) -> exp.Anonymous:
        if expression.name.upper() == "MAP_ENTRIES" and len(expression.expressions) == 1:
            arg_type = expression.expressions[0].type
            if arg_type and arg_type.is_type(exp.DataType.Type.MAP):
                key_type = seq_get(arg_type.expressions, 0)
                value_type = seq_get(arg_type.expressions, 1)
                if isinstance(key_type, exp.DataType) and isinstance(value_type, exp.DataType):
                    entry_type = exp.DataType(
                        this=exp.DataType.Type.STRUCT,
                        expressions=[
                            exp.ColumnDef(this=exp.to_identifier("key"), kind=key_type.copy()),
                            exp.ColumnDef(this=exp.to_identifier("value"), kind=value_type.copy()),
                        ],
                        nested=True,
                    )
                    self._set_type(
                        expression,
                        exp.DataType(
                            this=exp.DataType.Type.ARRAY,
                            expressions=[entry_type],
                            nested=True,
                        ),
                    )
                    return expression

        self._delegate_spec(self._base_anonymous_spec, expression)
        return expression

    def _annotate_array(self, expression: exp.Array) -> exp.Array:
        self._delegate_spec(self._base_array_spec, expression)

        elements = expression.expressions
        if len(elements) < 2:
            return expression

        first_type = elements[0].type
        if (
            first_type
            and first_type.is_type(exp.DataType.Type.STRUCT)
            and all(el.type == first_type for el in elements[1:])
        ):
            return expression

        if not any(
            isinstance(el, exp.Struct) or (el.type and el.type.is_type(exp.DataType.Type.STRUCT))
            for el in elements
        ):
            return expression

        merged_struct = self._merge_struct_array_elements(elements)
        if merged_struct is not None:
            self._set_type(
                expression,
                exp.DataType(
                    this=exp.DataType.Type.ARRAY,
                    expressions=[merged_struct],
                    nested=True,
                ),
            )
        return expression

    def _merge_struct_field_lists(
        self,
        struct_field_lists: t.Sequence[
            t.Sequence[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]]
        ],
    ) -> t.Optional[exp.DataType]:
        if not struct_field_lists:
            return None

        arity = len(struct_field_lists[0])
        if arity == 0 or any(len(fields) != arity for fields in struct_field_lists):
            return None

        merged_fields: t.List[exp.Expression] = []
        for field_name, field_types in _align_struct_fields(struct_field_lists):
            merged_type = self._merge_data_types(field_types)
            if field_name is not None:
                merged_fields.append(exp.ColumnDef(this=field_name.copy(), kind=merged_type))
            else:
                merged_fields.append(merged_type)

        return exp.DataType(
            this=exp.DataType.Type.STRUCT,
            expressions=merged_fields,
            nested=True,
        )

    def _merge_struct_array_elements(
        self, elements: t.Sequence[exp.Expression]
    ) -> t.Optional[exp.DataType]:
        struct_field_lists: t.List[
            t.List[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]]
        ] = []
        for element in elements:
            fields = _extract_struct_fields_from_expr(element)
            if fields is not None:
                struct_field_lists.append(fields)
            elif element.type and element.type.is_type(exp.DataType.Type.NULL):
                continue
            else:
                return None

        return self._merge_struct_field_lists(struct_field_lists)

    def _merge_data_types(self, types: t.Sequence[t.Optional[exp.DataType]]) -> exp.DataType:
        concrete = [dt for dt in types if dt is not None and not _is_placeholder_type(dt)]
        if not concrete:
            first_present = next((dt for dt in types if dt is not None), None)
            return (
                first_present.copy()
                if first_present is not None
                else exp.DataType(this=exp.DataType.Type.UNKNOWN)
            )

        if len(concrete) == 1:
            return concrete[0].copy()

        if all(dt.is_type(exp.DataType.Type.MAP) for dt in concrete):
            key_types = [
                k if isinstance(k := seq_get(dt.expressions, 0), exp.DataType) else None
                for dt in concrete
            ]
            value_types = [
                v if isinstance(v := seq_get(dt.expressions, 1), exp.DataType) else None
                for dt in concrete
            ]
            merged_key = self._merge_data_types(key_types)
            merged_value = self._merge_data_types(value_types)
            if _is_placeholder_type(merged_key) and _is_placeholder_type(merged_value):
                return exp.DataType(this=exp.DataType.Type.MAP)
            return exp.DataType(
                this=exp.DataType.Type.MAP,
                expressions=[merged_key, merged_value],
                nested=True,
            )

        if all(dt.is_type(exp.DataType.Type.ARRAY) for dt in concrete):
            elem_types = [
                e if isinstance(e := seq_get(dt.expressions, 0), exp.DataType) else None
                for dt in concrete
            ]
            merged_elem = self._merge_data_types(elem_types)
            if _is_placeholder_type(merged_elem):
                return exp.DataType(this=exp.DataType.Type.ARRAY)
            return exp.DataType(
                this=exp.DataType.Type.ARRAY,
                expressions=[merged_elem],
                nested=True,
            )

        if all(dt.is_type(exp.DataType.Type.STRUCT) for dt in concrete):
            struct_field_lists = [_extract_struct_fields_from_dtype(dt) for dt in concrete]
            if any(fields is None for fields in struct_field_lists):
                return exp.DataType(this=exp.DataType.Type.UNKNOWN)
            merged_struct = self._merge_struct_field_lists(
                [fields for fields in struct_field_lists if fields is not None]
            )
            return merged_struct or exp.DataType(this=exp.DataType.Type.UNKNOWN)

        if any(
            dt.is_type(
                exp.DataType.Type.MAP,
                exp.DataType.Type.ARRAY,
                exp.DataType.Type.STRUCT,
            )
            for dt in concrete
        ):
            return exp.DataType(this=exp.DataType.Type.UNKNOWN)

        coerced: t.Union[exp.DataType, exp.DataType.Type] = concrete[0]
        for dt in concrete[1:]:
            coerced = self._maybe_coerce(coerced, dt)
        return coerced.copy() if isinstance(coerced, exp.DataType) else exp.DataType(this=coerced)

    def _annotate_map_from_entries(self, expression: exp.MapFromEntries) -> exp.MapFromEntries:
        map_type = exp.DataType(this=exp.DataType.Type.MAP)
        arg = expression.this
        arg_type = arg.type if arg else None
        if arg_type and arg_type.is_type(exp.DataType.Type.ARRAY):
            element_type = seq_get(arg_type.expressions, 0)
            if (
                isinstance(element_type, exp.DataType)
                and element_type.is_type(exp.DataType.Type.STRUCT)
                and len(element_type.expressions) == 2
            ):
                key_type = _extract_struct_field_type(element_type.expressions[0])
                value_type = _extract_struct_field_type(element_type.expressions[1])
                if key_type and value_type:
                    map_type.set("expressions", [key_type.copy(), value_type.copy()])
                    map_type.set("nested", True)

        self._set_type(expression, map_type)
        return expression


def parenthesize_bitwise_not(expression: exp.Expr) -> exp.Expr:
    """Restore parentheses around BitwiseNot nodes that SQLGlot's optimizer strips.

    In DuckDB and PostgreSQL, unary ``~`` binds looser than arithmetic operators
    (so ``~a + 1`` evaluates as ``~(a + 1)``), and adjacent unary ``~~a``, ``~-1``,
    or ``-~a`` can fail to parse.
    """
    for node in list(expression.find_all(exp.BitwiseNot)):
        if isinstance(node.this, (exp.Binary, exp.BitwiseNot, exp.Neg)):
            node.set("this", exp.Paren(this=node.this))

        parent = node.parent
        if (
            isinstance(parent, exp.Binary)
            and not isinstance(parent, exp.Connector)
            and node.arg_key in ("this", "expression")
        ) or (isinstance(parent, exp.Neg) and node.arg_key == "this"):
            arg_key = node.arg_key
            parent.set(arg_key, exp.Paren(this=node))
    return expression


def replace_id_value(
    node: exp.Expression, replacement_mapping: t.Dict[exp.Identifier, exp.Identifier]
) -> exp.Expression:
    if isinstance(node, exp.Identifier) and node in replacement_mapping:
        node = node.replace(replacement_mapping[node].copy())
    return node
