# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

import copy
import math
import re
import struct
import typing as t
from collections import Counter
from datetime import datetime, timedelta, timezone, tzinfo
from decimal import (
    ROUND_DOWN,
    ROUND_HALF_EVEN,
    ROUND_HALF_UP,
    Context,
    Decimal,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    localcontext,
)
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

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
            return _parse_preserving_spark_sci_float_suffix(query, dialect)
        zero_offset_dialect = copy.copy(dialect)
        zero_offset_dialect.INDEX_OFFSET = 0
        expression = _parse_preserving_spark_sci_float_suffix(query, zero_offset_dialect)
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


def has_volatile_calls(expression: exp.Expr) -> bool:
    """Unknown functions may also return distinct values on every call."""
    return expression.find(exp.Anonymous, exp.Rand, exp.Randn, exp.Randstr, exp.Uuid) is not None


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
    # Give each adjacent pivot a separate input scope before qualification or
    # wrapping copies its parent. A later pivot can read the earlier output.
    for source in list(expression.find_all(exp.Table, exp.Subquery)):
        pivots = source.args.get("pivots") or []
        if len(pivots) < 2 or any(p.unpivot for p in pivots):
            continue
        base = source.copy()
        base.set("pivots", [pivots[0]])
        for i, following in enumerate(pivots[1:]):
            alias = pivots[i].alias or source.alias_or_name or "_pivot_input"
            base = exp.Subquery(
                this=exp.select("*").from_(base),
                alias=exp.TableAlias(this=exp.to_identifier(alias)),
                pivots=[following],
            )
        source.replace(base)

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


def _clean_decimal_context(prec: int) -> t.Any:
    """Return an isolated decimal context free of caller precision, rounding, limits, and traps."""
    # Context() fills omitted settings from the mutable decimal.DefaultContext.
    return localcontext(
        Context(
            prec=prec,
            rounding=ROUND_HALF_EVEN,
            Emin=-999999,
            Emax=999999,
            capitals=1,
            clamp=0,
            flags=[],
            traps=[InvalidOperation, DivisionByZero, Overflow],
        )
    )


def _quantize_spark_decimal(dec: Decimal, precision: int, scale: int) -> t.Optional[Decimal]:
    if precision <= 0 or precision > _SPARK_MAX_DEC_PRECISION or scale < 0 or scale > precision:
        return None
    with _clean_decimal_context(100):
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


def _to_float32_from_decimal(dec: Decimal, *, preserve_neg_zero: bool = False) -> t.Optional[float]:
    """Single-rounded IEEE-754 binary32 conversion from an exact Decimal (avoids double-rounding)."""
    if not dec.is_finite():
        return None
    neg = dec.is_signed()
    if dec.is_zero():
        return -0.0 if (preserve_neg_zero and neg) else 0.0
    adj = dec.adjusted()
    # Binary32 max finite is ~3.4028235e38 (overflow midpoint ~3.402823568e38, adjusted == 38).
    if adj > 38:
        return None
    # Binary32 min positive subnormal is 2^-149 (~1.401e-45); half-midpoint is 2^-150 (adjusted == -46).
    if adj < -46:
        return -0.0 if (preserve_neg_zero and neg) else 0.0
    try:
        f64 = float(dec)
    except OverflowError:
        return None
    if not math.isfinite(f64):
        return None
    if f64 == 0.0:
        return -0.0 if (preserve_neg_zero and neg) else 0.0
    bits64 = struct.unpack("!Q", struct.pack("!d", f64))[0]
    # Normal binary32 midpoint in float64 has trailing 29 bits == 0x1000_0000;
    # subnormals (abs < 2^-126) also check exact Decimal.from_float tie-breaking.
    if (bits64 & 0x1FFF_FFFF) == 0x1000_0000 or abs(f64) < 1.1754943508222875e-38:
        with _clean_decimal_context(1200):
            f64_dec = Decimal.from_float(f64)
            if dec > f64_dec:
                f64 = math.nextafter(f64, math.inf)
            elif dec < f64_dec:
                f64 = math.nextafter(f64, -math.inf)
    res = _to_float32(f64)
    if res is None:
        return None
    if res == 0.0:
        return -0.0 if (preserve_neg_zero and neg) else 0.0
    return res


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
        with _clean_decimal_context(100):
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


def _format_java_float_parts(neg: bool, digits: str, dec_exp: int) -> str:
    sign = "-" if neg else ""
    if not digits or digits == "0":
        return f"{sign}0.0"
    stripped = digits.rstrip("0")
    dec_exp += len(digits) - len(stripped)
    digits = stripped
    p = dec_exp + len(digits) - 1
    if -3 <= p <= 6:
        if p < 0:
            return f"{sign}0.{'0' * (-p - 1)}{digits}"
        if p + 1 >= len(digits):
            return f"{sign}{digits}{'0' * (p + 1 - len(digits))}.0"
        return f"{sign}{digits[: p + 1]}.{digits[p + 1 :]}"
    mant = f"{digits[0]}.{digits[1:]}" if len(digits) > 1 else f"{digits[0]}.0"
    return f"{sign}{mant}E{p}"


def _spark_float_text(fv: float, *, single: bool) -> str:
    """Choose the decimal specified by Java SE 21 Float/Double.toString for a finite value.

    At each precision, only the two grid points bracketing the exact magnitude can be
    closest. Try the nearest first, breaking ties to even. A power of two can have
    unequal rounding margins, so also test the other point. The specification pools
    one- and two-digit candidates. Nine and seventeen digits suffice for round trips.
    """
    negative = math.copysign(1.0, fv) < 0
    if fv == 0:
        return "-0.0" if negative else "0.0"
    magnitude = abs(fv)
    with _clean_decimal_context(1200):
        exact = Decimal.from_float(magnitude)
        for length in range(2, 10 if single else 18):
            power = exact.adjusted() + 1 - length
            scaled = exact.scaleb(-power)
            nearest = round(scaled)
            other = nearest + (1 if scaled > nearest else -1)
            for coefficient in (nearest, other):
                candidate = Decimal(coefficient).scaleb(power)
                back = _to_float32_from_decimal(candidate) if single else float(candidate)
                if back == magnitude:
                    return _format_java_float_parts(negative, str(coefficient), power)
    raise ValueError("Expected a finite floating-point pivot value")


def _format_spark_float32(fv: float) -> str:
    return _spark_float_text(fv, single=True)


def _format_spark_float64(fv: float) -> str:
    return _spark_float_text(fv, single=False)


def _parse_preserving_spark_sci_float_suffix(query: str, dialect: Dialect) -> exp.Expr:
    """
    Preserve Spark scientific-notation float literals (`1.0e0F`, `1.5e-2f`, `.5e0F`, `-0e0F`)
    before SQLGlot lowers them to `CAST(1.0e0 AS FLOAT)`, which double-rounds through DOUBLE.
    SQLGlot's Spark tokenizer already distinguishes an `F`/`f` suffix from explicit `::FLOAT`
    and `CAST(... AS FLOAT)` because the suffix emits three tokens sharing the exact `(start, end)`
    source span: `NUMBER`, `DCOLON('::')`, `FLOAT('F'|'f')`. Turning the `NUMBER` token into a
    `STRING` token preserves single-rounded binary32 semantics in both DuckDB and Spark exports.
    """
    from sqlglot.dialects.spark2 import Spark2
    from sqlglot.tokens import TokenType

    if not isinstance(dialect, Spark2):
        return sqlglot.parse_one(query, read=dialect)

    dot_block_prev = (
        TokenType.VAR,
        TokenType.IDENTIFIER,
        TokenType.NUMBER,
        TokenType.R_PAREN,
        TokenType.R_BRACKET,
    )
    tokens = dialect.tokenize(query)
    rewritten: t.List[t.Any] = []
    i = 0
    n = len(tokens)
    changed = False
    while i < n:
        tok = tokens[i]
        if (
            i + 2 < n
            and tok.token_type == TokenType.NUMBER
            and ("e" in tok.text or "E" in tok.text)
            and tokens[i + 1].token_type == TokenType.DCOLON
            and tokens[i + 2].token_type == TokenType.FLOAT
            and tok.start == tokens[i + 1].start == tokens[i + 2].start
            and tok.end == tokens[i + 1].end == tokens[i + 2].end
            and tokens[i + 2].text in ("F", "f")
        ):
            text = tok.text
            if (
                rewritten
                and rewritten[-1].token_type == TokenType.DOT
                and rewritten[-1].end + 1 == tok.start
                and (len(rewritten) == 1 or rewritten[-2].token_type not in dot_block_prev)
            ):
                dot_tok = rewritten.pop()
                text = f".{text}"
                new_start = dot_tok.start
            else:
                new_start = tok.start
            str_tok = copy.copy(tok)
            str_tok.token_type = TokenType.STRING
            str_tok.text = text
            str_tok.start = new_start
            rewritten.append(str_tok)
            rewritten.append(tokens[i + 1])
            rewritten.append(tokens[i + 2])
            changed = True
            i += 3
            continue
        rewritten.append(tok)
        i += 1
    if not changed:
        return sqlglot.parse_one(query, read=dialect)
    expressions = dialect.parser().parse(rewritten, query)
    if not expressions or expressions[0] is None:
        return sqlglot.parse_one(query, read=dialect)
    return expressions[0]


def _canon_int_digits(canon: str) -> int:
    if canon == "0":
        return 0
    int_part = canon.lstrip("-").split(".")[0]
    return 0 if int_part == "0" else len(int_part)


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
            if fv == 0.0 and is_neg:
                return exp.cast(
                    exp.Literal.string("-0.0"),
                    self.dtype.copy() if self.dtype is not None else exp.DataType.build("FLOAT"),
                )
            text = _format_spark_float32(abs(fv))
            base = exp.Neg(this=exp.Literal.number(text)) if is_neg else exp.Literal.number(text)
        elif self.kind == "float64":
            fv = float(self.value)
            is_neg = math.copysign(1.0, fv) < 0
            if fv == 0.0 and is_neg:
                return exp.cast(
                    exp.Literal.string("-0.0"),
                    self.dtype.copy() if self.dtype is not None else exp.DataType.build("DOUBLE"),
                )
            text = _format_spark_float64(abs(fv))
            base = exp.Neg(this=exp.Literal.number(text)) if is_neg else exp.Literal.number(text)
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


class _UnresolvedPivotTimestamp(ValueError):
    """Not a proven cast failure: a TRY_CAST must not turn this into NULL."""


# Keep the public IANA spelling accepted by the Spark 4.3 / Java 21 reference.
# An OS can both omit valid zones and resolve names the reference rejects.
# These are names only. ZoneInfo supplies the transition rules at evaluation.
_PIVOT_REGIONS = frozenset(
    """
Africa/Abidjan Africa/Accra Africa/Addis_Ababa Africa/Algiers Africa/Asmara Africa/Asmera
Africa/Bamako Africa/Bangui Africa/Banjul Africa/Bissau Africa/Blantyre Africa/Brazzaville
Africa/Bujumbura Africa/Cairo Africa/Casablanca Africa/Ceuta Africa/Conakry Africa/Dakar
Africa/Dar_es_Salaam Africa/Djibouti Africa/Douala Africa/El_Aaiun Africa/Freetown
Africa/Gaborone Africa/Harare Africa/Johannesburg Africa/Juba Africa/Kampala Africa/Khartoum
Africa/Kigali Africa/Kinshasa Africa/Lagos Africa/Libreville Africa/Lome Africa/Luanda
Africa/Lubumbashi Africa/Lusaka Africa/Malabo Africa/Maputo Africa/Maseru Africa/Mbabane
Africa/Mogadishu Africa/Monrovia Africa/Nairobi Africa/Ndjamena Africa/Niamey
Africa/Nouakchott Africa/Ouagadougou Africa/Porto-Novo Africa/Sao_Tome Africa/Timbuktu
Africa/Tripoli Africa/Tunis Africa/Windhoek America/Adak America/Anchorage America/Anguilla
America/Antigua America/Araguaina America/Argentina/Buenos_Aires America/Argentina/Catamarca
America/Argentina/ComodRivadavia America/Argentina/Cordoba America/Argentina/Jujuy
America/Argentina/La_Rioja America/Argentina/Mendoza America/Argentina/Rio_Gallegos
America/Argentina/Salta America/Argentina/San_Juan America/Argentina/San_Luis
America/Argentina/Tucuman America/Argentina/Ushuaia America/Aruba America/Asuncion
America/Atikokan America/Atka America/Bahia America/Bahia_Banderas America/Barbados
America/Belem America/Belize America/Blanc-Sablon America/Boa_Vista America/Bogota
America/Boise America/Buenos_Aires America/Cambridge_Bay America/Campo_Grande America/Cancun
America/Caracas America/Catamarca America/Cayenne America/Cayman America/Chicago
America/Chihuahua America/Ciudad_Juarez America/Coral_Harbour America/Cordoba
America/Costa_Rica America/Coyhaique America/Creston America/Cuiaba America/Curacao
America/Danmarkshavn America/Dawson America/Dawson_Creek America/Denver America/Detroit
America/Dominica America/Edmonton America/Eirunepe America/El_Salvador America/Ensenada
America/Fort_Nelson America/Fort_Wayne America/Fortaleza America/Glace_Bay America/Godthab
America/Goose_Bay America/Grand_Turk America/Grenada America/Guadeloupe America/Guatemala
America/Guayaquil America/Guyana America/Halifax America/Havana America/Hermosillo
America/Indiana/Indianapolis America/Indiana/Knox America/Indiana/Marengo
America/Indiana/Petersburg America/Indiana/Tell_City America/Indiana/Vevay
America/Indiana/Vincennes America/Indiana/Winamac America/Indianapolis America/Inuvik
America/Iqaluit America/Jamaica America/Jujuy America/Juneau America/Kentucky/Louisville
America/Kentucky/Monticello America/Knox_IN America/Kralendijk America/La_Paz America/Lima
America/Los_Angeles America/Louisville America/Lower_Princes America/Maceio America/Managua
America/Manaus America/Marigot America/Martinique America/Matamoros America/Mazatlan
America/Mendoza America/Menominee America/Merida America/Metlakatla America/Mexico_City
America/Miquelon America/Moncton America/Monterrey America/Montevideo America/Montreal
America/Montserrat America/Nassau America/New_York America/Nipigon America/Nome
America/Noronha America/North_Dakota/Beulah America/North_Dakota/Center
America/North_Dakota/New_Salem America/Nuuk America/Ojinaga America/Panama America/Pangnirtung
America/Paramaribo America/Phoenix America/Port-au-Prince America/Port_of_Spain
America/Porto_Acre America/Porto_Velho America/Puerto_Rico America/Punta_Arenas
America/Rainy_River America/Rankin_Inlet America/Recife America/Regina America/Resolute
America/Rio_Branco America/Rosario America/Santa_Isabel America/Santarem America/Santiago
America/Santo_Domingo America/Sao_Paulo America/Scoresbysund America/Shiprock America/Sitka
America/St_Barthelemy America/St_Johns America/St_Kitts America/St_Lucia America/St_Thomas
America/St_Vincent America/Swift_Current America/Tegucigalpa America/Thule America/Thunder_Bay
America/Tijuana America/Toronto America/Tortola America/Vancouver America/Virgin
America/Whitehorse America/Winnipeg America/Yakutat America/Yellowknife Antarctica/Casey
Antarctica/Davis Antarctica/DumontDUrville Antarctica/Macquarie Antarctica/Mawson
Antarctica/McMurdo Antarctica/Palmer Antarctica/Rothera Antarctica/South_Pole Antarctica/Syowa
Antarctica/Troll Antarctica/Vostok Arctic/Longyearbyen Asia/Aden Asia/Almaty Asia/Amman
Asia/Anadyr Asia/Aqtau Asia/Aqtobe Asia/Ashgabat Asia/Ashkhabad Asia/Atyrau Asia/Baghdad
Asia/Bahrain Asia/Baku Asia/Bangkok Asia/Barnaul Asia/Beirut Asia/Bishkek Asia/Brunei
Asia/Calcutta Asia/Chita Asia/Choibalsan Asia/Chongqing Asia/Chungking Asia/Colombo Asia/Dacca
Asia/Damascus Asia/Dhaka Asia/Dili Asia/Dubai Asia/Dushanbe Asia/Famagusta Asia/Gaza
Asia/Harbin Asia/Hebron Asia/Ho_Chi_Minh Asia/Hong_Kong Asia/Hovd Asia/Irkutsk Asia/Istanbul
Asia/Jakarta Asia/Jayapura Asia/Jerusalem Asia/Kabul Asia/Kamchatka Asia/Karachi Asia/Kashgar
Asia/Kathmandu Asia/Katmandu Asia/Khandyga Asia/Kolkata Asia/Krasnoyarsk Asia/Kuala_Lumpur
Asia/Kuching Asia/Kuwait Asia/Macao Asia/Macau Asia/Magadan Asia/Makassar Asia/Manila
Asia/Muscat Asia/Nicosia Asia/Novokuznetsk Asia/Novosibirsk Asia/Omsk Asia/Oral
Asia/Phnom_Penh Asia/Pontianak Asia/Pyongyang Asia/Qatar Asia/Qostanay Asia/Qyzylorda
Asia/Rangoon Asia/Riyadh Asia/Saigon Asia/Sakhalin Asia/Samarkand Asia/Seoul Asia/Shanghai
Asia/Singapore Asia/Srednekolymsk Asia/Taipei Asia/Tashkent Asia/Tbilisi Asia/Tehran
Asia/Tel_Aviv Asia/Thimbu Asia/Thimphu Asia/Tokyo Asia/Tomsk Asia/Ujung_Pandang
Asia/Ulaanbaatar Asia/Ulan_Bator Asia/Urumqi Asia/Ust-Nera Asia/Vientiane Asia/Vladivostok
Asia/Yakutsk Asia/Yangon Asia/Yekaterinburg Asia/Yerevan Atlantic/Azores Atlantic/Bermuda
Atlantic/Canary Atlantic/Cape_Verde Atlantic/Faeroe Atlantic/Faroe Atlantic/Jan_Mayen
Atlantic/Madeira Atlantic/Reykjavik Atlantic/South_Georgia Atlantic/St_Helena Atlantic/Stanley
Australia/ACT Australia/Adelaide Australia/Brisbane Australia/Broken_Hill Australia/Canberra
Australia/Currie Australia/Darwin Australia/Eucla Australia/Hobart Australia/LHI
Australia/Lindeman Australia/Lord_Howe Australia/Melbourne Australia/NSW Australia/North
Australia/Perth Australia/Queensland Australia/South Australia/Sydney Australia/Tasmania
Australia/Victoria Australia/West Australia/Yancowinna Brazil/Acre Brazil/DeNoronha
Brazil/East Brazil/West Canada/Atlantic Canada/Central Canada/Eastern Canada/Mountain
Canada/Newfoundland Canada/Pacific Canada/Saskatchewan Canada/Yukon Chile/Continental
Chile/EasterIsland Etc/GMT Etc/GMT+0 Etc/GMT+1 Etc/GMT+10 Etc/GMT+11 Etc/GMT+12 Etc/GMT+2
Etc/GMT+3 Etc/GMT+4 Etc/GMT+5 Etc/GMT+6 Etc/GMT+7 Etc/GMT+8 Etc/GMT+9 Etc/GMT-0 Etc/GMT-1
Etc/GMT-10 Etc/GMT-11 Etc/GMT-12 Etc/GMT-13 Etc/GMT-14 Etc/GMT-2 Etc/GMT-3 Etc/GMT-4 Etc/GMT-5
Etc/GMT-6 Etc/GMT-7 Etc/GMT-8 Etc/GMT-9 Etc/GMT0 Etc/Greenwich Etc/UCT Etc/UTC Etc/Universal
Etc/Zulu Europe/Amsterdam Europe/Andorra Europe/Astrakhan Europe/Athens Europe/Belfast
Europe/Belgrade Europe/Berlin Europe/Bratislava Europe/Brussels Europe/Bucharest
Europe/Budapest Europe/Busingen Europe/Chisinau Europe/Copenhagen Europe/Dublin
Europe/Gibraltar Europe/Guernsey Europe/Helsinki Europe/Isle_of_Man Europe/Istanbul
Europe/Jersey Europe/Kaliningrad Europe/Kiev Europe/Kirov Europe/Kyiv Europe/Lisbon
Europe/Ljubljana Europe/London Europe/Luxembourg Europe/Madrid Europe/Malta Europe/Mariehamn
Europe/Minsk Europe/Monaco Europe/Moscow Europe/Nicosia Europe/Oslo Europe/Paris
Europe/Podgorica Europe/Prague Europe/Riga Europe/Rome Europe/Samara Europe/San_Marino
Europe/Sarajevo Europe/Saratov Europe/Simferopol Europe/Skopje Europe/Sofia Europe/Stockholm
Europe/Tallinn Europe/Tirane Europe/Tiraspol Europe/Ulyanovsk Europe/Uzhgorod Europe/Vaduz
Europe/Vatican Europe/Vienna Europe/Vilnius Europe/Volgograd Europe/Warsaw Europe/Zagreb
Europe/Zaporozhye Europe/Zurich Indian/Antananarivo Indian/Chagos Indian/Christmas
Indian/Cocos Indian/Comoro Indian/Kerguelen Indian/Mahe Indian/Maldives Indian/Mauritius
Indian/Mayotte Indian/Reunion Mexico/BajaNorte Mexico/BajaSur Mexico/General Pacific/Apia
Pacific/Auckland Pacific/Bougainville Pacific/Chatham Pacific/Chuuk Pacific/Easter
Pacific/Efate Pacific/Enderbury Pacific/Fakaofo Pacific/Fiji Pacific/Funafuti
Pacific/Galapagos Pacific/Gambier Pacific/Guadalcanal Pacific/Guam Pacific/Honolulu
Pacific/Johnston Pacific/Kanton Pacific/Kiritimati Pacific/Kosrae Pacific/Kwajalein
Pacific/Majuro Pacific/Marquesas Pacific/Midway Pacific/Nauru Pacific/Niue Pacific/Norfolk
Pacific/Noumea Pacific/Pago_Pago Pacific/Palau Pacific/Pitcairn Pacific/Pohnpei Pacific/Ponape
Pacific/Port_Moresby Pacific/Rarotonga Pacific/Saipan Pacific/Samoa Pacific/Tahiti
Pacific/Tarawa Pacific/Tongatapu Pacific/Truk Pacific/Wake Pacific/Wallis Pacific/Yap
US/Alaska US/Aleutian US/Arizona US/Central US/East-Indiana US/Eastern US/Hawaii
US/Indiana-Starke US/Michigan US/Mountain US/Pacific US/Samoa
CET CST6CDT Cuba EET EST5EDT Egypt Eire GB GB-Eire GMT GMT0 Greenwich Hongkong Iceland Iran
Israel Jamaica Japan Kwajalein Libya MET MST7MDT NZ NZ-CHAT Navajo PRC PST8PDT Poland Portugal
ROK Singapore Turkey UCT UTC Universal W-SU WET Zulu
""".split()
)

# Short IDs are resolved before applying regional rules. EST, MST and HST
# denote standard time throughout the year, including during local summer.
_PIVOT_SHORT_ZONES = {
    "ACT": "Australia/Darwin",
    "AET": "Australia/Sydney",
    "AGT": "America/Argentina/Buenos_Aires",
    "ART": "Africa/Cairo",
    "AST": "America/Anchorage",
    "BET": "America/Sao_Paulo",
    "BST": "Asia/Dhaka",
    "CAT": "Africa/Harare",
    "CNT": "America/St_Johns",
    "CST": "America/Chicago",
    "CTT": "Asia/Shanghai",
    "EAT": "Africa/Addis_Ababa",
    "ECT": "Europe/Paris",
    "IET": "America/Indiana/Indianapolis",
    "IST": "Asia/Kolkata",
    "JST": "Asia/Tokyo",
    "MIT": "Pacific/Apia",
    "NET": "Asia/Yerevan",
    "NST": "Pacific/Auckland",
    "PLT": "Asia/Karachi",
    "PNT": "America/Phoenix",
    "PRT": "America/Puerto_Rico",
    "PST": "America/Los_Angeles",
    "SST": "Pacific/Guadalcanal",
    "VST": "Asia/Ho_Chi_Minh",
}


def _zone_regions() -> t.FrozenSet[str]:
    return _PIVOT_REGIONS


def _pivot_named_zone(zone: str) -> t.Optional[tzinfo]:
    fixed = {"EST": 5, "MST": 7, "HST": 10}
    if zone in fixed:
        return timezone(-timedelta(hours=fixed[zone]))
    if re.fullmatch(r"SystemV/(?:AST4|CST6|EST5|HST10|MST7|PST8|YST9)", zone):
        return timezone(-timedelta(hours=int(zone[11:])))
    if re.fullmatch(r"SystemV/(?:AST4ADT|CST6CDT|EST5EDT|MST7MDT|PST8PDT|YST9YDT)", zone):
        # System V daylight transitions differ from modern US rules.
        raise _UnresolvedPivotTimestamp
    region = _PIVOT_SHORT_ZONES.get(zone, zone)
    regions = _zone_regions()
    if not regions:
        raise _UnresolvedPivotTimestamp
    if region not in regions:
        return None
    try:
        return ZoneInfo(region)
    except ZoneInfoNotFoundError as error:
        # A valid ID with unavailable local rules is not a failed TRY_CAST.
        raise _UnresolvedPivotTimestamp from error


def _pivot_utc_offset(zone: str) -> t.Optional[timedelta]:
    """Parse a complete signed offset. Compact fields have a fixed width."""
    token = zone[1:]
    if re.fullmatch(r"[0-9]{1,2}(?::[0-9]{1,2}|:[0-9]{2}:[0-9]{2})?", token):
        fields = token.split(":")
    elif re.fullmatch(r"[0-9]{4}(?:[0-9]{2})?", token):
        fields = [token[i : i + 2] for i in range(0, len(token), 2)]
    else:
        return None
    hours, minutes, seconds = (int(part) for part in (fields + ["0", "0"])[:3])
    delta = timedelta(hours=hours, minutes=minutes, seconds=seconds)
    if minutes >= 60 or seconds >= 60 or delta > timedelta(hours=18):
        return None
    return -delta if zone[0] == "-" else delta


def _pivot_timestamp(text: str) -> t.Optional[t.Tuple[str, int]]:
    """Return the UTC spelling and epoch microseconds, or None for an invalid calendar."""
    token = text.strip()
    parts = re.fullmatch(
        r"([+-]?[0-9]{4,6})(?:-([0-9]{1,2})(?:-([0-9]{1,2})"
        r"(?:[ T]([0-9]{1,2})(?::([0-9]{1,2})(?::([0-9]{1,2})(?:\.([0-9]*))?)?)?"
        r"(?: *(.*))?)?)?)?",
        token,
    )
    if not parts:
        if re.match(r"^T?[0-9]{1,2}:", token):
            # Time-only casts depend on the date of evaluation.
            raise _UnresolvedPivotTimestamp
        return None
    year, month, day, hour, minute, second, fraction, zone = parts.groups()
    if zone and second is None:
        return None
    # The proleptic Gregorian calendar repeats after 400 years. In particular,
    # Spark can represent year zero, which datetime cannot construct directly.
    y = int(year)
    cycles = (y - 2000) // 400 if y <= 1 or y >= 9999 else 0
    try:
        dt = datetime(
            y - cycles * 400,
            int(month or 1),
            int(day or 1),
            int(hour or 0),
            int(minute or 0),
            int(second or 0),
            int(((fraction or "") + "000000")[:6]),
        )
    except ValueError:
        return None
    if zone and zone not in ("Z", "GMT", "UTC", "UT"):
        signed = re.fullmatch(r"(?:UTC|GMT|UT)?([+-].*)", zone)
        if signed:
            offset = _pivot_utc_offset(signed[1])
            if offset is None:
                return None
            dt -= offset
        else:
            rule = _pivot_named_zone(zone)
            if rule is None:
                return None
            if cycles and not isinstance(rule, timezone):
                raise _UnresolvedPivotTimestamp
            # fold=0 picks the earlier offset in an overlap and the
            # pre-transition offset in a gap, as in Spark.
            dt = dt.replace(tzinfo=rule).astimezone(timezone.utc).replace(tzinfo=None)
    actual_year = dt.year + 400 * cycles
    yyyy = (
        "-" if actual_year < 0 else "+" if actual_year > 9999 else ""
    ) + f"{abs(actual_year):04d}"
    label = yyyy + dt.isoformat(sep=" ")[4:]
    elapsed = dt - datetime(1970, 1, 1) + timedelta(days=146097 * cycles)
    micros = elapsed // timedelta(microseconds=1)
    if not -(1 << 63) <= micros < 1 << 63:
        raise _UnresolvedPivotTimestamp
    return label.rstrip("0") if dt.microsecond else label, micros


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
    if isinstance(node, exp.Coalesce):
        # Equal operand types need no common-type conversion and preserve -0.0.
        operands = [
            eval_pivot_constant(arg, truncate_int_casts=truncate_int_casts)
            for arg in (node.this, *node.expressions)
        ]
        first = operands[0]
        if (
            first is not None
            and first.kind in ("float32", "float64")
            and all(c is not None and c.kind == first.kind for c in operands)
        ):
            return first
        return None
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
                with _clean_decimal_context(100):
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
                with _clean_decimal_context(100):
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
            with _clean_decimal_context(100):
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
            if any(
                c.kind != "float32" and not (c.kind == "int" and abs(c.value) <= 2**24)
                for c in (left, right)
            ):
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
            with _clean_decimal_context(100):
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
        if target == exp.DataType.Type.TIMESTAMPTZ and inner.kind == "str":
            try:
                instant = _pivot_timestamp(inner.value)
            except _UnresolvedPivotTimestamp:
                return None
            if instant is None:
                return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
            return _PivotConst("timestamp", instant[0], to, explicit_dtype=True)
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
                    with _clean_decimal_context(100):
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
                        with _clean_decimal_context(100):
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
            if target == exp.DataType.Type.FLOAT:
                f32: t.Optional[float]
                if inner.kind == "float32":
                    fv_in = float(inner.value)
                    f32 = fv_in if math.isfinite(fv_in) else None
                elif inner.kind == "float64":
                    f32 = _to_float32(float(inner.value))
                elif inner.kind == "int":
                    f32 = _to_float32_from_decimal(
                        Decimal(int(inner.value)), preserve_neg_zero=False
                    )
                elif inner.kind == "decimal":
                    dec_in: Decimal = inner.value
                    f32 = _to_float32_from_decimal(dec_in, preserve_neg_zero=not dec_in.is_zero())
                elif inner.kind == "str":
                    s = inner.value.strip()
                    if s.lower() in _PIVOT_NONFINITE_STRS:
                        return None
                    if _PIVOT_FLOAT_SUFFIX_RE.match(s):
                        s_num = s[:-1]
                    elif _PIVOT_DEC_STR_RE.match(s):
                        s_num = s
                    else:
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    try:
                        dec_s = Decimal(s_num)
                    except InvalidOperation:
                        return None
                    f32 = _to_float32_from_decimal(dec_s, preserve_neg_zero=True)
                else:
                    return None
                if f32 is None:
                    return None
                return _PivotConst("float32", f32, to, explicit_dtype=True)
            try:
                if inner.kind in ("int", "decimal", "float32", "float64"):
                    fv = float(inner.value)
                elif inner.kind == "str":
                    s = inner.value.strip()
                    if s.lower() in _PIVOT_NONFINITE_STRS:
                        return None
                    if _PIVOT_FLOAT_SUFFIX_RE.match(s):
                        s_num = s[:-1]
                    elif _PIVOT_DEC_STR_RE.match(s):
                        s_num = s
                    else:
                        return (
                            _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
                        )
                    fv = float(s_num)
                else:
                    return None
            except ValueError:
                return _PivotConst("null", None, to, explicit_dtype=True) if is_try else None
            # Never fold NaN or +/-Infinity to NULL; preserve the engine expression instead.
            if not math.isfinite(fv):
                return None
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


def _saved_pivot_float_const(pivot: exp.Pivot, idx: int) -> t.Optional[_PivotConst]:
    saved = (pivot.meta.get("spark_pivot_float_consts") or {}).get(idx)
    if saved is None:
        return None
    kind, fv, explicit_dtype = saved
    dtype = exp.DataType(
        this=exp.DataType.Type.FLOAT if kind == "float32" else exp.DataType.Type.DOUBLE
    )
    return _PivotConst(kind, fv, dtype, explicit_dtype=explicit_dtype)


def _sync_spark_pivot_columns(
    pivot: exp.Pivot, *, truncate_int_casts: t.Optional[bool] = None
) -> None:
    """
    Update ONLY `pivot.args["columns"]` metadata for unaliased constant PIVOT IN values without
    mutating `field.expressions`, so Spark exports retain the exact original Spark SQL while
    SQLGlot qualification resolves Spark's typed output column names. Also records evaluated
    floating-point constants by position in `pivot.meta["spark_pivot_float_consts"]` so
    signed zero and single-rounded binary32 values survive SQLGlot `optimize=True` passes.
    """
    if len(pivot.fields) != 1 or not isinstance(pivot.fields[0], exp.In):
        return
    field = pivot.fields[0]
    if not field.expressions:
        return
    prefixes: t.List[str] = []
    saved_floats: t.Dict[int, t.Tuple[str, float, bool]] = {}
    any_updated = False
    constants = []
    for idx, val in enumerate(field.expressions):
        inner = val.this if isinstance(val, exp.PivotAlias) else val
        const = eval_pivot_constant(inner, truncate_int_casts=truncate_int_casts)
        constants.append(const)
        if const is not None and const.kind in ("float32", "float64"):
            saved_floats[idx] = (const.kind, float(const.value), bool(const.explicit_dtype))
        if isinstance(val, exp.PivotAlias) or _is_canonical_simple_pivot_val(val):
            prefixes.append(val.alias_or_name)
            continue
        if const is not None and const.label != val.alias_or_name:
            prefixes.append(const.label)
            any_updated = True
        else:
            prefixes.append(val.alias_or_name)
    if _needs_spark_pivot_key_norm(pivot, constants) or any(
        isinstance(value, exp.Null)
        or (isinstance(value, exp.Cast) and value.to.this == exp.DataType.Type.TIMESTAMPTZ)
        for value in (v.this if isinstance(v, exp.PivotAlias) else v for v in field.expressions)
    ):
        # Keep unresolved timestamp casts and NULL labels for the target binder.
        # SQLGlot can simplify a DOUBLE literal to DECIMAL, losing its spelling,
        # signed zero or rounding before the expression reaches Spark.
        pivot.meta["spark_numeric_values"] = [v.copy() for v in field.expressions]
        if any(
            i in saved_floats
            and "E" in prefix
            and not isinstance(field.expressions[i], exp.PivotAlias)
            for i, prefix in enumerate(prefixes)
        ):
            pivot.meta["spark_scientific_name"] = True
    if saved_floats:
        pivot.meta["spark_pivot_float_consts"] = saved_floats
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
    if pivot.meta.get("spark_scientific_name"):
        for identifier in new_cols:
            identifier.meta["case_sensitive"] = True
    pivot.set("columns", new_cols)


def _expand_repeated_pivot_readers(query: exp.Select) -> None:
    """Expand qualified stars of closed repeated readers before leaf conversion."""
    if not query.ctes or not query.is_star:
        return
    for cte in query.ctes:
        if not isinstance(cte.this, exp.Select) or cte.this.is_star:
            continue
        readers = _pivot_readers(cte.this)
        if (
            not readers
            or readers[0] is not query
            or not any(
                p.meta.get("spark_numeric_values") and p.find(exp.Cast)
                for p in cte.this.find_all(exp.Pivot)
            )
        ):
            continue
        names = cte.alias_column_names or [item.alias_or_name for item in cte.this.selects]
        if not all(names) or len(names) != len({name.lower() for name in names}):
            continue
        aliases = {readers[1].alias_or_name, readers[2].this.alias_or_name}
        fields: t.List[exp.Expr] = []
        for item in query.selects:
            if (
                isinstance(item, exp.Column)
                and item.is_star
                and item.table in aliases
                and not any(item.this.args.values())
            ):
                fields.extend(exp.column(name, table=item.table, quoted=True) for name in names)
            else:
                fields.append(item)
        query.set("expressions", fields)


def _pivot_reader_lists(pivot: exp.Pivot) -> t.Iterator[t.Tuple[t.List[str], bool]]:
    """Yield positional names and proven width errors before qualification expands stars."""
    source = pivot.parent
    if (
        not isinstance(source, (exp.Table, exp.Subquery))
        or len(source.args.get("pivots") or []) != 1
    ):
        return
    # Each bucket contributes one column per aggregate. Without a registered
    # schema this is only a lower bound, since grouping columns precede them.
    width = len(pivot.expressions) * len(pivot.fields[0].expressions)
    schema = pivot.meta.get("spark_group_types", {})
    exact = bool(schema) and not source.alias_column_names
    if exact:
        width += len(set(schema) - {c.name.lower() for c in _pivot_excluded_columns(pivot, source)})
    select = source.find_ancestor(exp.Select)
    seen = set()
    while select and id(select) not in seen and not select.args.get("joins"):
        seen.add(id(select))
        reader = _single_pivot_consumer(select, positional=True)
        if not reader:
            break
        if select.is_star:
            star = select.selects[0].find(exp.Star)
            if len(select.selects) != 1 or not star or any(star.args.values()):
                break
        elif all(isinstance(item.unalias(), exp.Column) for item in select.selects):
            width, exact = len(select.selects), True
        else:
            break
        # Both lists rename the same slots. Even for an unknown grouping
        # width, unequal list lengths cannot both be valid.
        if isinstance(select.parent, exp.CTE) and select.parent.alias_column_names:
            width_from_cte = len(select.parent.alias_column_names)
            if width_from_cte != len(reader[2]):
                yield reader[2], True
                break
        select, _, fields = reader
        if fields:
            yield fields, len(fields) < width or (exact and len(fields) != width)


def _renamed_cte_projections(
    query: exp.Expr, columns: t.Callable[[exp.Table], t.Iterable[str]]
) -> t.Iterator[exp.Select]:
    """Bind a reference list to its own CTE before qualification expands stars."""
    from sqlglot.optimizer.scope import Scope, traverse_scope

    if not any(table.alias_column_names for table in query.find_all(exp.Table)):
        return
    for scope in traverse_scope(query):
        for ref in scope.tables:
            source = scope.sources.get(ref.alias_or_name)
            fields = ref.alias_column_names
            if not fields or not isinstance(source, Scope) or not source.outer_columns:
                continue
            select = source.expression
            if (
                not isinstance(select, exp.Select)
                or not isinstance(select.parent, exp.CTE)
                or select.find(exp.Pivot)
            ):
                continue
            # Both lists must span the projection, even when they agree
            # with each other. A late star must be checked at binding.
            width = None
            if not select.is_star:
                width = len(select.selects)
            elif len(select.selects) == 1 and not select.args.get("joins"):
                star = select.selects[0].find(exp.Star)
                origin = select.args.get("from_")
                if star and not any(star.args.values()) and origin:
                    if isinstance(origin.this, exp.Table) and not isinstance(
                        source.sources.get(origin.this.alias_or_name), Scope
                    ):
                        width = len(list(columns(origin.this))) or None
                    if width is None:
                        select.meta["spark_star_width"] = len(fields)
            if len(fields) != len(source.outer_columns) or (
                width is not None and len(fields) != width
            ):
                select.meta["spark_arity_mismatch"] = True
            yield select


def preserve_positional_outputs(
    query: exp.Expr, original: exp.Expr, columns: t.Callable[[exp.Table], t.Iterable[str]]
) -> bool:
    """Retain duplicate field positions instead of expanding a star by name."""
    positional: t.List[t.Tuple[exp.Expr, t.Set[str]]] = []
    display = {}
    if isinstance(query, exp.Select) and query.find(exp.Pivot):
        _expand_repeated_pivot_readers(query)
    # A join can project the same public name from two readers even
    # when the pivot itself has unique labels. Preserve ordinal identity
    # before the leaf is materialized and before SQLGlot merges readers.
    slots = (
        [field.alias_or_name.lower() for field in query.selects]
        if isinstance(query, exp.Select)
        else []
    )
    repeated = bool(slots and all(slots) and "*" not in slots and len(set(slots)) != len(slots))
    has_lists = any(alias.columns for alias in query.find_all(exp.TableAlias))
    if has_lists:
        for select in _renamed_cte_projections(query, columns):
            positional.append((select, set()))
            query.meta["spark_positional_list"] = True
    for pivot, raw in zip(query.find_all(exp.Pivot), original.find_all(exp.Pivot)):
        if not pivot.meta.get("spark_numeric_values") or len(raw.fields) != 1:
            continue
        names = [col.name.lower() for col in pivot.args.get("columns") or []]
        duplicates = {name for name, count in Counter(names).items() if count > 1}
        if isinstance(raw.parent, exp.Subquery) and isinstance(raw.parent.this, exp.Select):
            for projection in raw.parent.this.selects:
                alias = projection.args.get("alias")
                if isinstance(alias, exp.Identifier) and alias.quoted:
                    display[alias.name.lower()] = alias.name
        # A positional list can introduce duplicate names even if
        # every original bucket was unique.
        owner = pivot.find_ancestor(exp.CTE)
        renamed = [name.lower() for name in owner.alias_column_names] if owner else []
        duplicate_list = len(set(renamed)) != len(renamed)
        if has_lists:
            for fields, mismatch in _pivot_reader_lists(pivot):
                duplicate_list |= len({name.lower() for name in fields}) != len(fields)
                if mismatch:
                    # Qualification can silently fill missing names. Leave the
                    # list intact for Spark and reject it at DuckDB binding.
                    query.meta["spark_positional_list"] = True
                    pivot.meta["spark_arity_mismatch"] = True
        if not duplicates and (duplicate_list or (repeated and pivot.find(exp.Cast))):
            positional.append((pivot, duplicates))
        if not duplicates and not pivot.meta.get("spark_scientific_name"):
            continue
        # Keep the spelling from the input, before case-insensitive normalization.
        labels = pivot.fields[0].expressions
        width = len(pivot.expressions)
        for val, source in zip(
            [*labels, *pivot.expressions], [*raw.fields[0].expressions, *raw.expressions]
        ):
            if (
                isinstance(val, (exp.PivotAlias, exp.Alias))
                and val.alias.lower() == source.alias.lower()
            ):
                alias = val.args["alias"]
                alias.set("this", source.alias)
                alias.meta["case_sensitive"] = True
        for index, col in enumerate(pivot.args.get("columns") or []):
            name = col.name
            if width and index < len(labels) * width:
                bucket, agg = divmod(index, width)
                label = labels[bucket].alias
                suffix = pivot.expressions[agg].alias
                if width == 1 and label:
                    name = label
                elif width > 1 and suffix:
                    prefix = label or name[: -(len(suffix) + 1)]
                    name = f"{prefix}_{suffix}"
                if name.lower() == col.name.lower():
                    col.set("this", name)
                    col.meta["case_sensitive"] = True
            if col.name.lower() not in duplicates:
                display[col.name.lower()] = col.name
        if duplicates:
            positional.append((pivot, duplicates))
    if not positional and not display:
        return False
    for node in original.find_all(exp.Identifier):
        if node.quoted and node.name.lower() in display and node.name != node.name.lower():
            display[node.name.lower()] = node.name
    if display:
        for pivot in query.find_all(exp.Pivot):
            if pivot.meta.get("spark_numeric_values"):
                pivot.meta["spark_display_names"] = display
    if not positional:
        return False
    taken = {i.name.lower() for i in query.find_all(exp.Identifier)}
    for table in query.find_all(exp.Table):
        taken.update(name.lower() for name in columns(table))
    prefix = "__sqlframe_bucket_"
    while any(name.startswith(prefix) for name in taken):
        prefix += "_"
    for owner, duplicates in positional:
        owner.meta["spark_positional"] = (prefix, duplicates)
    # Preserve the spelling of each position independently, even when two
    # aliases differ only in case. The resolver below is case insensitive.
    for current, given in zip(query.find_all(exp.TableAlias), original.find_all(exp.TableAlias)):
        if current.name.lower() == given.name.lower():
            for ident, name in zip(current.columns, given.columns):
                if ident.name.lower() == name.name.lower():
                    ident.set("this", name.name)
                    ident.meta["case_sensitive"] = True
    for projected, initial in zip(query.find_all(exp.Select), original.find_all(exp.Select)):
        counts = Counter(item.alias.lower() for item in projected.selects if item.alias)
        if len(projected.selects) != len(initial.selects):
            continue
        for item, given_item in zip(projected.selects, initial.selects):
            if (
                isinstance(item, exp.Alias)
                and counts[item.alias.lower()] > 1
                and item.alias.lower() == given_item.alias.lower()
            ):
                alias = item.args["alias"]
                alias.set("this", given_item.alias)
                alias.meta["case_sensitive"] = True
    _mark_ambiguous_positional_columns(query, columns)
    return True


def _mark_ambiguous_positional_columns(
    query: exp.Expr, columns: t.Callable[[exp.Table], t.Iterable[str]]
) -> None:
    """Resolve duplicate names while all public sources are still visible.

    A star passes through duplicate buckets from its own input(s). A named
    reference to any such bucket is ambiguous even if another input has a
    unique match. SQLGlot would qualify it against that input alone.
    """
    from sqlglot.optimizer.scope import Scope, traverse_scope

    scopes = traverse_scope(query)
    exposed: t.Dict[Scope, t.Set[str]] = {}
    inputs: t.Dict[Scope, t.Dict[str, t.Set[str]]] = {}
    # None denotes an open schema, never an empty schema. Only skip a
    # local source to look for a correlated name when absence is proven.
    visible: t.Dict[Scope, t.Dict[str, t.Optional[t.Set[str]]]] = {}
    outputs: t.Dict[Scope, t.Optional[t.Set[str]]] = {}
    for scope in scopes:
        names = {
            alias.lower(): exposed.get(source, set())
            if isinstance(source, Scope) and not source.outer_columns
            else set()
            for alias, (_, source) in scope.selected_sources.items()
        }
        fields: t.Dict[str, t.Optional[t.Set[str]]] = {}
        for alias, (ref, source) in scope.selected_sources.items():
            key = alias.lower()
            if isinstance(source, Scope):
                # A list on the reference renames the slots after the CTE does.
                outer = ref.alias_column_names or source.outer_columns
                if outer:
                    counts = Counter(c.lower() for c in outer)
                    fields[key] = set(counts)
                    names[key] = {c for c, n in counts.items() if n > 1}
                    relation = ref if ref.alias_column_names else source.expression.parent
                    if names[key] and isinstance(relation, (exp.Table, exp.CTE, exp.Subquery)):
                        for i, field in enumerate(relation.args["alias"].columns):
                            if field.name.lower() in names[key]:
                                field.meta["spark_duplicate_position"] = i
                    if (
                        exposed.get(source)
                        or names[key]
                        or (ref.alias_column_names and source.outer_columns)
                    ):
                        # Expanding a star by duplicate name loses positions.
                        # Qualification can also insert a derived table between
                        # two lists, hiding the final names from demand analysis.
                        query.meta["spark_positional_list"] = True
                else:
                    fields[key] = outputs.get(source)
            elif isinstance(source, exp.Table):
                fields[key] = {name.lower() for name in columns(source)} or None
            else:
                fields[key] = None
        visible[scope] = fields
        for pivot in scope.pivots:
            if (info := pivot.meta.get("spark_positional")) and pivot.parent is not None:
                key = (pivot.alias or pivot.parent.alias_or_name).lower()
                names[key] = info[1]
                fields[key] = None
        inputs[scope] = names
        if not isinstance(scope.expression, exp.Select):
            continue
        public: t.Set[str] = set()
        for col in scope.expression.selects:
            if col.is_star:
                if isinstance(col, exp.Column) and col.table:
                    public.update(names.get(col.table.lower(), set()))
                else:
                    public.update(*names.values())
        exposed[scope] = public
        known = set()
        for item in scope.expression.selects:
            if not item.is_star:
                known.add(item.alias_or_name.lower())
                continue
            sources_for_star = (
                [item.table.lower()]
                if isinstance(item, exp.Column) and item.table
                else list(fields)
            )
            if any(fields.get(alias) is None for alias in sources_for_star):
                break
            for alias in sources_for_star:
                known.update(fields[alias] or set())
        else:
            outputs[scope] = known
        order = scope.expression.args.get("order")
        if order and any(item.this.is_int for item in order.expressions):
            # Keep output ordinals intact. Expanding them by name
            # can pick an ambiguous field or an unrelated input.
            query.meta["spark_positional_list"] = True
        # A positional list may have removed the original ambiguity.
        # Joined stars still need independent output names at the boundary.
        if public or any(
            isinstance(src, Scope) and src.outer_columns and exposed.get(src)
            for _, src in scope.selected_sources.values()
        ):
            for item in scope.expression.selects:
                if (
                    item.is_star
                    and isinstance(item, exp.Column)
                    and item.table
                    and not names.get(item.table.lower())
                ):
                    # Only positional sources already protect their fields.
                    item.meta["spark_sibling_star"] = True
    for scope in scopes:
        for col in scope.find_all(exp.Column):
            if col.is_star or col.find_ancestor(exp.Pivot):
                continue
            table = col.table.lower()
            if scope.is_subquery and scope.parent and table and table not in visible[scope]:
                if table in visible[scope.parent]:
                    col.meta["spark_parent_reference"] = True
                elif (
                    scope.parent.is_subquery
                    and scope.parent.parent
                    and table in visible[scope.parent.parent]
                ):
                    # A scalar may capture an immediate input. DuckDB also
                    # looks farther out, where Spark stops resolving names.
                    col.meta["spark_binding_error"] = "UNRESOLVED_COLUMN"
                    query.meta["spark_ambiguous"] = True
                    continue
            if (
                scope.is_subquery
                and scope.parent
                and isinstance(scope.expression, exp.Select)
                and table
                and table not in visible[scope]
                and col.name.lower() in (visible[scope.parent].get(table) or set())
                and any(
                    item.find(exp.AggFunc)
                    and not item.find(exp.Window, exp.Query)
                    and any(ref is col for ref in item.find_all(exp.Column))
                    for item in scope.expression.selects
                )
            ):
                # A scalar may filter a local aggregate by an outer
                # reference, but its aggregate projection may not mix them.
                col.meta["spark_binding_error"] = (
                    "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_REFERENCE"
                )
                query.meta["spark_ambiguous"] = True
                continue
            if (
                not table
                and (order_by := col.find_ancestor(exp.Order)) is not None
                and order_by.parent is scope.expression
                and isinstance(scope.expression, exp.Select)
            ):
                matches = [
                    x
                    for x in scope.expression.selects
                    if x.alias_or_name.lower() == col.name.lower()
                ]
                if len(matches) == 1 and col.name.lower() not in exposed.get(scope, set()):
                    projected = matches[0]
                    if isinstance(projected, exp.Alias):
                        col.meta["spark_sort_alias"] = True
                        continue
                    if isinstance(projected, exp.Column) and projected.table:
                        col.meta["spark_local_source"] = projected.table
                        continue
            owner = scope
            open_source = None
            open_scope = None
            while owner is not None:
                sources = inputs[owner]
                if any(
                    col.name.lower() in names
                    for alias, names in sources.items()
                    if not table or table == alias
                ):
                    if open_scope is not None:
                        # Several local relations may supply the name. Resolve
                        # it in their joint scope, without exposing a decoy
                        # outer field once duplicate names have been hidden.
                        open_scope.meta["spark_bind_locally"] = True
                        col.meta["spark_local_reference"] = True
                        break
                    if open_source:
                        # The late input can legitimately supply this name. Force
                        # the engine to bind it there, never to an unrelated outer
                        # column left visible after encoding duplicate buckets.
                        col.meta["spark_local_source"] = open_source
                        break
                    # An unresolved outer name or output sort key is reported
                    # by Spark as unresolved rather than as a local ambiguity.
                    col.meta["spark_binding_error"] = (
                        "UNRESOLVED_COLUMN"
                        if owner is not scope
                        or (
                            (ordering := col.find_ancestor(exp.Order)) is not None
                            and ordering.parent is scope.expression
                        )
                        else "AMBIGUOUS_REFERENCE"
                    )
                    query.meta["spark_ambiguous"] = True
                    break
                if not owner.is_subquery:
                    break
                possible = [
                    cols for alias, cols in visible[owner].items() if not table or alias == table
                ]
                if any(cols is not None and col.name.lower() in cols for cols in possible):
                    if not table and owner is scope:
                        # With star expansion disabled, qualification cannot
                        # see every local field. Bind only a proven unique
                        # owner; leave an unresolved tie to the engine.
                        matches = [
                            alias
                            for alias, fields_in_scope in visible[owner].items()
                            if fields_in_scope is not None and col.name.lower() in fields_in_scope
                        ]
                        if len(matches) == 1 and None not in possible:
                            col.set("table", exp.to_identifier(matches[0]))
                        else:
                            query.meta["spark_ambiguous"] = True
                    break
                if None in possible:
                    unknown = [
                        alias
                        for alias, fields_in_scope in visible[owner].items()
                        if fields_in_scope is None
                    ]
                    if table or open_source or open_scope is not None:
                        break
                    if len(unknown) == 1:
                        open_source = unknown[0]
                    elif isinstance(owner.expression, exp.Select):
                        open_scope = owner.expression
                if table and possible:
                    # A qualified name absent from a closed local input
                    # must remain intact for correlated name resolution.
                    query.meta["spark_ambiguous"] = True
                owner = owner.parent


def _pivot_binding_error(reason: str, value: t.Optional[exp.Expr] = None) -> exp.Expr:
    return exp.Anonymous(
        this="STRUCT_EXTRACT",
        expressions=[
            exp.Struct(
                expressions=[
                    exp.PropertyEQ(
                        this=exp.to_identifier("valid"),
                        expression=value if value is not None else exp.true(),
                    )
                ]
            ),
            exp.Literal.string(reason),
        ],
    )


def _positional_pivot_outputs(
    pivot: exp.Pivot, specs: t.Sequence[t.Tuple[exp.Expr, str]]
) -> t.Sequence[t.Tuple[exp.Expr, str]]:
    """Encode only ambiguous names while DuckDB materializes intermediate results."""
    prefix, duplicates = pivot.meta["spark_positional"]
    owner = pivot.find_ancestor(exp.Select)
    while owner is not None:
        for projection in list(owner.expressions):
            # Do not let DuckDB bind a missing reference to its own generated alias.
            if (
                isinstance(projection, exp.Alias)
                and isinstance(projection.this, exp.Column)
                and not projection.this.table
                and projection.this.name == projection.alias
            ):
                projection.replace(projection.this)
        if not owner.is_star:
            break
        next_scope = _single_pivot_consumer(owner)
        if not next_scope:
            break
        owner = next_scope[0]
    # A second star over the same CTE repeats even its unique labels.
    # Encode those too when no consumer names them explicitly.
    root = pivot.find_ancestor(exp.CTE)
    if root and root.parent and isinstance(root.parent.parent, exp.Select):
        statement = root.parent.parent
        users = [
            table
            for table in statement.find_all(exp.Table)
            if not table.db and table.name == root.alias
        ]
        if len(users) > 1 and not any(
            not col.is_star and col.find_ancestor(exp.CTE) is not root
            for col in statement.find_all(exp.Column)
        ):
            duplicates = {name.lower() for _, name in specs}
    return [
        (expression, f"{prefix}{i}_{name}{prefix}" if name.lower() in duplicates else name)
        for i, (expression, name) in enumerate(specs)
    ]


def _restore_positional_names(query: exp.Expr) -> None:
    """Only the result boundary may safely expose duplicate column names."""
    if not isinstance(query, exp.Select):
        return
    for select in query.find_all(exp.Select):
        if select.meta.get("spark_arity_mismatch"):
            select.where(_pivot_binding_error("ASSIGNMENT_ARITY_MISMATCH"), copy=False)
        elif width := select.meta.get("spark_star_width"):
            _check_star_width(select, width)
    for owner in query.find_all(exp.Pivot, exp.Select):
        if info := owner.meta.get("spark_positional"):
            for ident in query.find_all(exp.Identifier):
                if (position := ident.meta.get("spark_duplicate_position")) is not None:
                    ident.set("this", f"{info[0]}{position}_{ident.name}{info[0]}")
                    ident.meta["case_sensitive"] = True
            for column in list(query.find_all(exp.Column)):
                if reason := column.meta.get("spark_binding_error"):
                    column.replace(_pivot_binding_error(reason))
                elif local := column.meta.get("spark_local_source"):
                    column.set("table", exp.to_identifier(local, quoted=True))
            # A scalar reference with several open local sources must
            # bind against those inputs together. A statement-level CTE
            # must be materialized for DuckDB 1.2 to bind it independently.
            # This prevents the binder from falling through to an unrelated
            # outer column, while retaining local ambiguity and NULLs.
            for local_query in list(query.find_all(exp.Select)):
                if not local_query.meta.get("spark_bind_locally"):
                    continue
                enclosing = local_query.find_ancestor(exp.CTE)
                if enclosing not in query.ctes:
                    continue
                used = {ident.name.lower() for ident in query.find_all(exp.Identifier)}
                name = find_new_name(used, "_pivot_local")
                # Bind only the local columns in the detached relation.
                # Correlated expressions, predicates, aggregates and limits
                # must stay in the original scalar query.
                origin = local_query.args.get("from_")
                if not origin:
                    continue
                joins = local_query.args.get("joins") or []
                tables = {source.this.alias_or_name.lower() for source in [origin, *joins]}
                # A correlated inner JOIN condition needs the scalar's
                # outer input. Leave it at the original depth when binding
                # the local fields separately. An outer join is a barrier.
                if all(not j.side and j.kind in ("", "INNER", "CROSS") for j in joins):
                    for join in joins:
                        predicate = join.args.get("on")
                        if (
                            predicate is not None
                            and not predicate.find(
                                exp.Query, exp.Anonymous, exp.Rand, exp.Randn, exp.Randstr, exp.Uuid
                            )
                            and any(
                                col.meta.get("spark_parent_reference")
                                for col in predicate.find_all(exp.Column)
                            )
                        ):
                            join.set("on", None)
                            join.set("kind", "CROSS")
                            local_query.where(predicate, copy=False)
                columns = []
                for col in list(local_query.find_all(exp.Column)):
                    inner = col.find_ancestor(exp.Select)
                    if inner is local_query:
                        if col.find_ancestor(exp.From, exp.Join, exp.Select) is not local_query:
                            continue
                    elif not (
                        col.meta.get("spark_parent_reference")
                        and inner is not None
                        and inner.find_ancestor(exp.Select) is local_query
                    ):
                        continue
                    if (
                        not col.meta.get("spark_local_reference")
                        and col.table.lower() not in tables
                    ):
                        continue
                    field = f"field_{len(columns)}"
                    columns.append(exp.alias_(col.copy(), field, quoted=True))
                    col.replace(exp.column(field, table=name, quoted=True))
                if not columns:
                    continue
                local = exp.Select(expressions=columns, from_=origin, joins=joins)
                local_query.set("joins", None)
                local_query.set("from_", exp.From(this=exp.to_table(name)))
                ctes = list(query.ctes)
                ctes.insert(
                    ctes.index(enclosing),
                    exp.CTE(
                        this=local,
                        alias=exp.TableAlias(this=exp.to_identifier(name)),
                        materialized=True,
                    ),
                )
                query.args["with_"].set("expressions", ctes)
            # Only delimited ordinals are bucket names. A second reader of
            # the same CTE may have received a DuckDB uniqueness suffix.
            prefix = re.escape(info[0])
            pattern = rf"^(?is:{prefix}[0-9]+_(.*){prefix}(?:_[0-9]+)*|{prefix}({prefix}.*)|{prefix}s[0-9]+_(.*){prefix}(?:_[0-9]+)*|(.+))$"
            # A joined star may be bound only after SQL is rendered.
            # Give each such star a distinct envelope, so its real names
            # (even escape lookalikes) never enter the bucket decoder.
            for ordinal, star in enumerate(list(query.find_all(exp.Column))):
                if not star.meta.get("spark_sibling_star"):
                    continue
                parent = star.parent
                while isinstance(parent, exp.Select) and parent is not query:
                    outer = _single_pivot_consumer(parent)
                    # Follow the star independently of literal siblings.
                    # Named references still require the original input names.
                    if (
                        not outer
                        or not any(
                            item.is_star
                            and (not isinstance(item, exp.Column) or item.table == outer[1])
                            for item in outer[0].expressions
                        )
                        or any(
                            not ref.is_star
                            and (not ref.table or ref.table == outer[1])
                            and ref.find_ancestor(exp.Select) is outer[0]
                            for ref in outer[0].find_all(exp.Column)
                        )
                    ):
                        break
                    parent = outer[0]
                if parent is query:
                    # A known subquery with repeated fields otherwise gets
                    # suffixes before its star reaches this projection.
                    select = star.parent
                    if isinstance(select, exp.Select):
                        sibling = next(
                            (
                                src
                                for src in select.find_all(exp.Subquery)
                                if src.alias == star.table
                                and src.find_ancestor(exp.Select) is select
                            ),
                            None,
                        )
                        if sibling and sibling.meta.get("spark_encoded_sibling"):
                            continue
                        if (
                            sibling
                            and isinstance(sibling.this, exp.Select)
                            and not sibling.this.is_star
                            and not sibling.alias_column_names
                            and not any(
                                not c.is_star
                                and (not c.table or c.table == star.table)
                                and c.find_ancestor(exp.Select) is select
                                for c in select.find_all(exp.Column)
                            )
                        ):
                            fields = [item.alias_or_name for item in sibling.this.selects]
                            if all(fields) and len({f.lower() for f in fields}) != len(fields):
                                sibling.meta["spark_encoded_sibling"] = True
                                sibling.args["alias"].set(
                                    "columns",
                                    [
                                        exp.to_identifier(
                                            f"{info[0]}00{ordinal}0{i}_{name}{info[0]}", quoted=True
                                        )
                                        for i, name in enumerate(fields)
                                    ],
                                )
                                for encoded in sibling.args["alias"].columns:
                                    encoded.meta["case_sensitive"] = True
                                continue
                    alias = exp.to_identifier(
                        f"{info[0]}s{ordinal}_" + r"\0" + info[0], quoted=True
                    )
                    star.replace(
                        exp.alias_(exp.Anonymous(this="COLUMNS", expressions=[star.copy()]), alias)
                    )
            for col in list(query.expressions):
                if isinstance(col, exp.Star):
                    # The last leaf CTE can also select a named column next to
                    # a star. Protect that projection from consuming the name
                    # of a field inside the star when the CTE is bound.
                    if query.ctes and isinstance(query.ctes[-1].this, exp.Select):
                        leaf = query.ctes[-1].this
                        counts = Counter(item.alias_or_name.lower() for item in leaf.expressions)
                        if leaf.is_star or any(count > 1 for count in counts.values()):
                            for pos, item in enumerate(list(leaf.expressions)):
                                if not item.is_star and (
                                    isinstance(item.unalias(), exp.Column)
                                    or (
                                        item.alias_or_name
                                        and counts[item.alias_or_name.lower()] > 1
                                    )
                                ):
                                    alias = exp.to_identifier(
                                        f"{info[0]}0{pos}_{item.alias_or_name}{info[0]}",
                                        quoted=True,
                                    )
                                    alias.meta["case_sensitive"] = True
                                    if order := leaf.args.get("order"):
                                        for key in order.find_all(exp.Column):
                                            if (
                                                key.meta.get("spark_sort_alias")
                                                and key.name.lower() == item.alias_or_name.lower()
                                            ):
                                                key.set("this", alias.copy())
                                    item.replace(exp.alias_(item.unalias().copy(), alias))
                    col.replace(
                        exp.alias_(
                            exp.Columns(this=exp.Literal.string(pattern)),
                            exp.to_identifier("\\1\\2\\3\\4", quoted=True),
                        )
                    )
            return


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
    if isinstance(val, (exp.Null, exp.Boolean, exp.Literal)):
        return True
    if isinstance(val, exp.Neg) and isinstance(val.this, exp.Literal) and val.this.is_number:
        return True
    if isinstance(val, exp.Cast) and type(val) is exp.Cast:
        if isinstance(val.this, (exp.Null, exp.Literal)):
            if val.to.this == exp.DataType.Type.DATE and val.this.is_string:
                return True
    return False


def _pivot_integer_result(cast: exp.Cast, value: exp.Expr) -> exp.Expr:
    """Truncate a grouped or pivoted column when there is no session cast pass.

    A type switch inside PIVOT would repeat the aggregate. Apply it only to
    the resulting column. Spark casts narrow decimals through DOUBLE but
    preserves the integral digits of a decimal for a BIGINT target.
    """
    convert = exp.TryCast if _is_safe_try_cast(cast) else exp.Cast
    dtype = exp.Typeof(this=value.copy())
    text = exp.TryCast(this=value.copy(), to=exp.DataType.build("VARCHAR"))
    widened = exp.TryCast(this=value.copy(), to=exp.DataType.build("DOUBLE"))
    if cast.to.this == exp.DataType.Type.BIGINT:
        integral = exp.func("split_part", text, exp.Literal.string("."), exp.Literal.number(1))
        # DuckDB can print a fraction at full scale as .666 or -.666.
        integral = exp.If(
            this=integral.copy().isin("", "-"), true=exp.Literal.string("0"), false=integral
        )
    else:
        integral = exp.Trunc(this=exp.TryCast(this=text, to=exp.DataType.build("DOUBLE")))
    return (
        exp.case()
        .when(
            dtype.copy().isin("FLOAT", "DOUBLE"),
            convert(this=exp.Trunc(this=widened), to=cast.to.copy()),
        )
        .when(
            exp.Like(this=dtype, expression=exp.Literal.string("DECIMAL(%")),
            convert(this=integral, to=cast.to.copy()),
        )
        .else_(convert(this=value.copy(), to=cast.to.copy()))
    )


def _filtered_pivot_barriers(query: exp.Expr) -> t.List[t.Tuple[exp.Select, exp.Where]]:
    """Find original SELECTs between a Spark PIVOT and a consumer's filter.

    SQLGlot can merge the filter into a LIMIT or window scope. Once merged
    there is no way to recover the correct input to a strict aggregate.
    """
    from sqlglot.optimizer.scope import Scope, traverse_scope

    if not query.find(exp.Where) or not query.find(exp.Limit, exp.Offset, exp.Window):
        return []
    paths: t.Dict[Scope, t.List[exp.Select]] = {}
    barriers = []
    for scope in traverse_scope(query):
        select = scope.expression
        inputs = [scope.sources.get(name) for name, _ in scope.references]
        ancestors = [
            paths[source] for source in inputs if isinstance(source, Scope) and source in paths
        ]
        if not ancestors and not any(p.args.get("spark_pivot") for p in scope.pivots):
            continue
        path = [item for branch in ancestors for item in branch]
        if isinstance(select, exp.Select):
            if isinstance(where := select.args.get("where"), exp.Where):
                barriers.extend((item, where) for item in path)
            if select.args.get("limit") or select.args.get("offset") or scope.find(exp.Window):
                path.append(select)
        paths[scope] = path
    return barriers


def _single_pivot_consumer(
    query: exp.Select, *, positional: bool = False
) -> t.Optional[t.Tuple[exp.Select, str, t.List[str]]]:
    """Find the sole reader and any positional names it sees."""
    ref = query.parent
    columns: t.List[str] = []
    if isinstance(ref, exp.CTE) and ref.parent is not None and not ref.parent.args.get("recursive"):
        root = ref.parent.parent
        if not root:
            return None
        columns = ref.alias_column_names
        uses = [t for t in root.find_all(exp.Table) if not t.db and t.name == ref.alias]
        if len(uses) != 1 or uses[0].find_ancestor(exp.CTE) is ref:
            return None
        ref = uses[0]
    if (
        isinstance(ref, (exp.Table, exp.Subquery))
        and isinstance(ref.parent, exp.From)
        and isinstance(ref.parent.parent, exp.Select)
        and not ref.args.get("pivots")
    ):
        # The reference list replaces the definition's labels by position.
        # Only the last names are visible to this reader.
        columns = ref.alias_column_names or columns
        if columns and not positional:
            return None
        return ref.parent.parent, ref.alias_or_name, columns
    return None


def _pivot_literal(query: exp.Expr) -> t.Optional[exp.Literal]:
    """A table-free SELECT of one literal has exactly one row."""
    if isinstance(query, exp.Subquery):
        query = query.this
    if (
        isinstance(query, exp.Select)
        and len(query.expressions) == 1
        and not any(
            v
            for k, v in query.args.items()
            if k != "expressions" and not (k == "where" and v.this == exp.true())
        )
    ):
        literal = query.expressions[0].unalias()
        if isinstance(literal, exp.Literal):
            return literal.copy()
    return None


def _pivot_readers(query: exp.Select) -> t.Optional[t.Tuple[exp.Select, exp.Table, exp.Join]]:
    """Find a pair of direct readers in the same SELECT."""
    cte = query.parent
    if not isinstance(cte, exp.CTE) or not cte.parent or cte.parent.args.get("recursive"):
        return None
    root = cte.parent.parent
    if root is None:
        return None
    uses = [t for t in root.find_all(exp.Table) if not t.db and t.name == cte.alias]
    if len(uses) != 2 or any(t.alias_column_names or t.args.get("pivots") for t in uses):
        return None
    source = next((u for u in uses if isinstance(u.parent, exp.From)), None)
    join = next((u.parent for u in uses if isinstance(u.parent, exp.Join)), None)
    if not source or not source.parent or not join or join.parent is not source.parent.parent:
        return None
    select = join.parent
    if not isinstance(select, exp.Select) or len(select.args.get("joins") or []) != 1:
        return None
    return select, source, join


def _pivot_cast_demand(
    query: exp.Select, excluded: t.Set[str], strict: t.Set[str], target: exp.DataType
) -> t.Optional[exp.Expr]:
    """Independent readers can demand different subsets of a shared result.

    A grouping-only reader still needs its rows. Restrict the conversion,
    never the shared relation. Only infer guards from conjunctive equality
    on directly projected grouping columns. Unknown demand means all rows.
    """
    readers = _pivot_readers(query)
    if (
        not readers
        or not strict
        or query.is_star
        or any(
            query.args.get(k) for k in ("limit", "offset", "group", "having", "qualify", "distinct")
        )
    ):
        return None
    select, source, join = readers
    # An optimizer can move a single reader's restriction from WHERE
    # into an inner JOIN condition without changing the demand for it.
    if (
        join.side
        or join.kind not in ("", "INNER", "CROSS")
        or join.args.get("using")
        or select.find(exp.Subquery)
    ):
        return None
    names = query.parent.alias_column_names if isinstance(query.parent, exp.CTE) else []
    if names and len(names) != len(query.expressions):
        return None
    fields = {}
    for i, item in enumerate(query.expressions):
        col = item.unalias()
        name = (names[i] if names else item.alias_or_name).lower()
        if not isinstance(col, exp.Column) or name in fields:
            return None
        fields[name] = col.name.lower()
    tables = {source.alias_or_name, join.this.alias_or_name}
    used = set()
    for col in list(select.find_all(exp.Column, exp.Star)):
        if col.find_ancestor(exp.Select) is not select:
            continue
        if isinstance(col, exp.Star):
            if not isinstance(col.parent, (exp.Column, exp.Count)):
                used.update(tables)
        elif col.is_star or fields.get(col.name.lower()) in strict:
            if col.table not in tables:
                return None
            used.add(col.table)
            # DuckDB may fit a literal in the column's narrow domain.
            # Spark instead promotes both operands before arithmetic.
            operand: exp.Expr = col
            while isinstance(operand.parent, exp.Paren):
                operand = operand.parent
            operation = operand.parent
            if (
                not col.is_star
                and isinstance(operation, (exp.Add, exp.Sub, exp.Mul))
                and target.this in (exp.DataType.Type.TINYINT, exp.DataType.Type.SMALLINT)
            ):
                other = operation.expression if operation.this is operand else operation.this
                other = other.unnest()
                if other.is_int and -(1 << 31) <= int(other.sql()) < 1 << 31:
                    col.replace(exp.cast(col.copy(), "INT"))
    if not used:
        return exp.false()
    where = select.args.get("where")
    conditions = [where.this] if where else []
    if on := join.args.get("on"):
        conditions.append(on)
    guards: t.Dict[str, t.List[exp.Expr]] = {alias: [] for alias in used}
    for part in (
        term
        for cond in conditions
        for term in (cond.flatten() if isinstance(cond, exp.And) else [cond])
    ):
        part = part.unnest()
        if isinstance(part, exp.In) and len(part.expressions) == 1 and not part.args.get("query"):
            part = part.this.copy().eq(part.expressions[0].copy())
        if not isinstance(part, exp.EQ):
            continue
        for key, literal in ((part.this, part.expression), (part.expression, part.this)):
            if isinstance(key, exp.Column) and key.table in used and literal.is_int:
                group = fields.get(key.name.lower())
                if group and group not in excluded:
                    guards[key.table].append(exp.column(group, quoted=True).eq(literal.copy()))
    if not all(guards.values()):
        return None
    return exp.or_(*(exp.and_(*guards[name]) for name in sorted(guards)))


def _shared_pivot_key(query: exp.Select) -> t.Optional[t.Tuple[exp.Select, str, str, str]]:
    """Two readers may share a constraint only on their equated grouping key."""
    readers = _pivot_readers(query)
    if not readers:
        # A positive, correlated EXISTS acts as a semi join. Both sides
        # must meet the inner grouping constraints on the equated key.
        cte = query.parent
        if not isinstance(cte, exp.CTE) or not cte.parent or cte.parent.args.get("recursive"):
            return None
        root = cte.parent.parent
        if root is None:
            return None
        uses = [tab for tab in root.find_all(exp.Table) if not tab.db and tab.name == cte.alias]
        if len(uses) != 2 or any(
            not isinstance(tab.parent, exp.From) or tab.alias_column_names or tab.args.get("pivots")
            for tab in uses
        ):
            return None
        for outer, inner in (uses, uses[::-1]):
            parent = outer.find_ancestor(exp.Select)
            child = inner.find_ancestor(exp.Select)
            if (
                not parent
                or not child
                or parent.args.get("joins")
                or any(
                    child.args.get(k)
                    for k in ("limit", "offset", "joins", "group", "qualify", "having")
                )
                or child.find(exp.Window, exp.AggFunc)
            ):
                continue
            where = parent.args.get("where")
            condition = child.args.get("where")
            if not (
                where
                and isinstance(where.this, exp.Exists)
                and where.this.this is child
                and condition
                and isinstance(condition.this, exp.And)
            ):
                continue
            for term in condition.this.flatten():
                if (
                    isinstance(term, exp.EQ)
                    and isinstance(term.this, exp.Column)
                    and isinstance(term.expression, exp.Column)
                    and term.this.name == term.expression.name
                    and outer.alias_or_name != inner.alias_or_name
                    and {term.this.table, term.expression.table}
                    == {outer.alias_or_name, inner.alias_or_name}
                ):
                    return child, outer.alias_or_name, inner.alias_or_name, term.this.name.lower()
        return None
    select, source, join = readers
    on = join.args.get("on")
    if isinstance(on, exp.And) and not join.side:
        on = next(
            (
                term
                for term in on.flatten()
                if isinstance(term, exp.EQ)
                and isinstance(term.this, exp.Column)
                and isinstance(term.expression, exp.Column)
            ),
            None,
        )
    if (
        join.side not in ("", "LEFT", "RIGHT")
        or join.kind not in ("", "INNER", "OUTER")
        or not isinstance(on, exp.EQ)
        or not isinstance(on.this, exp.Column)
        or not isinstance(on.expression, exp.Column)
        or on.this.name != on.expression.name
    ):
        return None
    left, right = source.alias_or_name, join.this.alias_or_name
    if left == right or {on.this.table, on.expression.table} != {left, right}:
        return None
    key = on.this.name.lower()
    if join.side == "RIGHT":
        left, right = right, left
    # A condition on the nullable side applies to both readers only
    # when it rejects unmatched rows in the original outer join.
    if join.side:
        where = select.args.get("where")
        terms = (
            where.this.flatten()
            if where and isinstance(where.this, exp.And)
            else [where.this]
            if where
            else []
        )
        if not any(
            isinstance(term, exp.EQ)
            and any(
                isinstance(field, exp.Column)
                and field.table == right
                and field.name.lower() == key
                and value.is_int
                for field, value in ((term.this, term.expression), (term.expression, term.this))
            )
            for term in terms
        ):
            right = ""
    return select, left, right, key


def _pivot_widens_integer(target: exp.DataType, bounds: t.Tuple[int, int]) -> bool:
    """A cast cannot change a comparison when it represents every source value."""
    if target.this in _PIVOT_SIGNED_INT_ORDER:
        lo, hi = _PIVOT_INT_BOUNDS[target.this]
        return lo <= bounds[0] and hi >= bounds[1]
    if target.this in (exp.DataType.Type.FLOAT, exp.DataType.Type.DOUBLE):
        return bounds[1] < 1 << (24 if target.this == exp.DataType.Type.FLOAT else 53)
    if target.this == exp.DataType.Type.DECIMAL:
        parts = [item.this for item in target.expressions]
        if parts and all(part.is_int for part in parts):
            return int(parts[0].this) - (int(parts[1].this) if len(parts) > 1 else 0) >= len(
                str(-bounds[0])
            )
    return False


def _pivot_group_predicate(
    owner: exp.Select,
    excluded: t.Set[str],
    relation: str,
    strict: t.Dict[str, t.Tuple[int, int]],
    input_types: t.Dict[str, exp.DataType.Type],
    restricted_input: bool,
    empty_range: bool,
) -> t.Optional[exp.Expr]:
    """Infer necessary group constraints, retaining the original result filter.

    At this point a discarded group's strict cast has not run. Follow only
    direct references through transparent projections, never a computed
    alias. At a cardinality barrier only an impossible result predicate
    may discard the entire query, independent of any input rows.
    """
    validation = owner
    predicates: t.List[exp.Expr] = []
    aliases: t.Dict[str, str] = {}
    star = True
    barrier = False
    shared_key = other_reader = ""

    def resolve(col: exp.Column) -> str:
        if shared_key and (
            (col.name.lower() != shared_key and aliases.get(col.name.lower()) not in strict)
            or col.table.lower() not in (relation.lower(), other_reader.lower())
        ):
            return ""
        if (
            col.db
            or col.catalog
            or (col.table and col.table.lower() not in (relation.lower(), other_reader.lower()))
        ):
            return ""
        if not col.table and owner.args.get("joins"):
            return ""
        name = col.name.lower()
        return aliases.get(name, name if star else "")

    def check_integral_text(item: exp.Expr) -> bool:
        """Spark coerces comparison text to signed BIGINT, without rounding."""
        if not item.is_string:
            return False
        text = item.name.strip()
        if _PIVOT_INT_STR_RE.fullmatch(text):
            digits = text.lstrip("+-0") or "0"
            if (
                len(digits) <= 19
                and -(1 << 63) <= int("-" + digits if text.startswith("-") else digits) < 1 << 63
            ):
                return False
        error = exp.Anonymous(
            this="ERROR",
            expressions=[exp.Literal.string("CAST_INVALID_INPUT: expected BIGINT")],
        )
        # Spark folds a malformed literal before executing an aggregate.
        # With an explicitly filtered relation it can prune the input
        # first. Keep the error on the surviving rows in that case.
        if restricted_input:
            # Validate a surviving group before its strict narrowing,
            # including when the comparison is above ORDER BY / LIMIT.
            validation.meta["spark_group_validation"] = error.copy()
            item.replace(error)
        else:
            # Keep the original column for binding. A required constant
            # failure must precede even a contradictory result filter.
            target = owner
            if empty_range:
                # A visible empty range is validated before even a final
                # LIMIT 0. An outer limit would prune a nested error.
                while consumer := _single_pivot_consumer(target):
                    target = consumer[0]
            target.meta["spark_invalid_comparison"] = error, empty_range
            item.replace(exp.null())
        return True

    def impossible(node: exp.Expr) -> bool:
        """Can this comparison ever be TRUE for the signed bucket type?"""
        if isinstance(node, exp.Cast) and node.to.this == exp.DataType.Type.BOOLEAN:
            node = node.this.unnest()
        if isinstance(node, (exp.Null, exp.Boolean)):
            return not node.this
        if isinstance(node, exp.Not) and isinstance(node.this, exp.Is):
            return isinstance(node.this.this, exp.Null) and isinstance(
                node.this.expression, exp.Null
            )
        if isinstance(node, exp.In) and node.expressions and not node.args.get("query"):
            left = node.this.unnest()
            if isinstance(left, exp.If) and left.meta.get("spark_barrier_reference"):
                left = left.args["false"]
            if (
                isinstance(left, exp.Column)
                and resolve(left) in strict
                and all(isinstance(item, exp.Null) or item.is_string for item in node.expressions)
                and any(check_integral_text(item) for item in node.expressions)
            ):
                return False
            # In positive WHERE logic NULL cannot supply a match. Only
            # decompose lists in a common exact numeric domain.
            return all(
                isinstance(item, exp.Null)
                or (
                    (member := eval_pivot_constant(item)) is not None
                    and member.kind in ("int", "decimal")
                    and impossible(node.this.copy().eq(item.copy()))
                )
                for item in node.expressions
            )
        if isinstance(node, exp.Between):
            low, high = node.args["low"], node.args["high"]
            if low.is_int and high.is_int:
                return impossible(node.this.copy() >= low.copy()) or impossible(
                    node.this.copy() <= high.copy()
                )
        if not isinstance(
            node, (exp.EQ, exp.NullSafeEQ, exp.NEQ, exp.LT, exp.LTE, exp.GT, exp.GTE)
        ):
            return False
        col, other = node.this.unnest(), node.expression.unnest()
        if col.is_number and other.is_number:
            a, b = Decimal(col.sql()), Decimal(other.sql())
            return {
                exp.EQ: a != b,
                exp.NullSafeEQ: a != b,
                exp.NEQ: a == b,
                exp.LT: a >= b,
                exp.LTE: a > b,
                exp.GT: a <= b,
                exp.GTE: a < b,
            }[type(node)]
        reverse = other.find(exp.Column) is not None
        if reverse:
            col, other = other, col
        promotion = col.to if isinstance(col, exp.Cast) else None
        if promotion is not None:
            col = col.this.unnest()
        if isinstance(col, exp.If) and col.meta.get("spark_barrier_reference"):
            col = col.args["false"]
        if not isinstance(col, exp.Column) or (bounds := strict.get(resolve(col))) is None:
            return False
        if promotion is not None and not _pivot_widens_integer(promotion, bounds):
            return False
        promoted = promotion.this if promotion is not None else None
        if not isinstance(other, (exp.Literal, exp.Neg, exp.Cast)):
            return False
        if (
            isinstance(node, (exp.EQ, exp.NullSafeEQ))
            and isinstance(other, exp.Cast)
            and other.to.this in (exp.DataType.Type.DOUBLE, exp.DataType.Type.FLOAT)
            and other.this.is_string
            and other.this.name.lower() in _PIVOT_NONFINITE_STRS
        ):
            return True
        constant = eval_pivot_constant(other)
        if not constant:
            return False
        value = constant.value
        lo, hi = bounds
        # Spark compares a fractional decimal with a floating expression
        # in DOUBLE precision. A near-integer decimal can become attainable.
        if promoted in (exp.DataType.Type.FLOAT, exp.DataType.Type.DOUBLE) and constant.kind in (
            "decimal",
            "str",
        ):
            # A floating expression paired with a string is compared
            # in DOUBLE precision, including when the expression is REAL.
            if constant.kind == "str":
                parsed = eval_pivot_constant(exp.cast(other.copy(), "DOUBLE"))
                if parsed is None:
                    return False
                constant = parsed
            value = float(constant.value)
        if (
            constant.kind == "str"
            and (promoted is None or promoted in _PIVOT_SIGNED_INT_ORDER)
            and check_integral_text(other)
        ):
            return False
        if isinstance(node, exp.NEQ):
            return False
        if constant.kind == "str" and re.fullmatch(r"[+-]?[0-9]{1,19}", str(value).strip()):
            value = int(value)
        elif constant.kind in ("float32", "float64"):
            # Converting a signed maximum to an inexact comparison type
            # can round it up to the next power of two.
            if hi >= 1 << (24 if constant.kind == "float32" else 53):
                hi += 1
        elif constant.kind not in ("int", "decimal"):
            return False
        if isinstance(node, (exp.EQ, exp.NullSafeEQ)):
            return not lo <= value <= hi or int(value) != value
        lower = isinstance(node, (exp.GT, exp.GTE)) != reverse
        if isinstance(node, (exp.GT, exp.LT)):
            return hi <= value if lower else lo >= value
        return hi < value if lower else lo > value

    def result_test(node: exp.Expr) -> t.Optional[t.Tuple[t.Any, ...]]:
        """Compare only pure tests on one bucket and a folded literal.

        Direction, spelling of integral literals, conjunction order and
        lossless widening of the bucket do not affect its test. A
        volatile operand or a conversion that can fail stays in place.
        """
        negated = isinstance(node, exp.Not)
        if negated:
            node = node.this.unnest()
        if not isinstance(
            node, (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Is, exp.NullSafeEQ)
        ):
            return None
        op = type(node)
        value, literal = node.this.unnest(), node.expression.unnest()
        if literal.find(exp.Column):
            value, literal = literal, value
            op = {exp.GT: exp.LT, exp.GTE: exp.LTE, exp.LT: exp.GT, exp.LTE: exp.GTE}.get(op, op)
        promotion = value.to if isinstance(value, exp.Cast) else None
        if promotion is not None:
            value = value.this.unnest()
        if not isinstance(value, exp.Column) or (key := resolve(value)) not in strict:
            return None
        bounds = strict[key]
        if promotion is not None and not _pivot_widens_integer(promotion, bounds):
            return None
        widened = promotion.this if promotion is not None else None
        if isinstance(literal, exp.Null):
            return key, op, negated, None
        if not isinstance(literal, (exp.Literal, exp.Neg, exp.Cast, exp.Boolean)):
            return None
        const = eval_pivot_constant(literal)
        if not const or const.kind not in ("int", "decimal", "bool"):
            return None
        if (
            const.kind in ("int", "decimal")
            and int(const.value) == const.value
            and bounds[0] <= const.value <= bounds[1]
        ):
            return key, op, negated, int(const.value)
        return key, op, negated, widened, const.kind, const.value

    def common_result(node: exp.Or) -> t.Optional[exp.Expr]:
        """Factor identical pure bucket tests, without inferring a weaker OR."""
        common = None
        alternatives = []
        for arm in node.flatten():
            arm = arm.unnest()
            terms = arm.flatten() if isinstance(arm, exp.And) else [arm]
            tests = set()
            groups = []
            for term in terms:
                term = term.unnest()
                if impossible(term):
                    break
                test = result_test(term)
                if test is not None:
                    tests.add(test)
                elif not term.find(exp.Or, exp.And) and (part := group_term(term)) is not None:
                    groups.append(part)
                else:
                    return None
            else:
                if not groups or not tests or (common is not None and common != tests):
                    return None
                common = tests
                alternatives.append(exp.and_(*groups))
        return exp.or_(*alternatives) if alternatives else None

    def necessary(node: exp.Expr) -> t.Optional[exp.Expr]:
        node = node.unnest()
        if impossible(node):
            return exp.false()
        if isinstance(node, (exp.Or, exp.And)):
            left, right = necessary(node.this), necessary(node.expression)
            # Under positive WHERE logic a branch known never to be true
            # (including NULL) cannot contribute rows to OR.
            if left == exp.false() or right == exp.false():
                if isinstance(node, exp.And):
                    return exp.false()
                return right if left == exp.false() else left
            if isinstance(node, exp.And):
                return exp.and_(left, right) if left and right else left or right
            # Factor an identical guard only. A weaker inferred OR could
            # hide a consumed bucket's overflow.
            if left is not None and left == right:
                return left
            if (factored := common_result(node)) is not None:
                return factored
        return group_term(node)

    def group_term(node: exp.Expr) -> t.Optional[exp.Expr]:
        if barrier:
            return None
        term = node.copy()
        if isinstance(term, exp.In) and term.args.get("query") is not None:
            literal = _pivot_literal(term.args["query"])
            if literal is None:
                return None
            term.set("query", None)
            term.set("expressions", [literal])
        if not term.find(exp.Column):
            return None
        for part in term.walk():
            if isinstance(part, exp.Column):
                name = resolve(part)
                if not name or name in excluded:
                    return None
                part.set("table", None)
                part.set("this", exp.to_identifier(name, quoted=True))
            elif isinstance(part, exp.Cast):
                operand = part.this.unnest()
                source_type = (
                    input_types.get(resolve(operand)) if isinstance(operand, exp.Column) else None
                )
                if source_type not in _PIVOT_SIGNED_INT_ORDER or (
                    part.to.this
                    not in (
                        *_PIVOT_SIGNED_INT_ORDER,
                        exp.DataType.Type.FLOAT,
                        exp.DataType.Type.DOUBLE,
                    )
                    and not _pivot_widens_integer(part.to, _PIVOT_INT_BOUNDS[source_type])
                ):
                    return None
            elif isinstance(part, exp.DataTypeParam) and isinstance(part.parent, exp.DataType):
                continue
            elif isinstance(part, exp.DataType) and isinstance(part.parent, exp.Cast):
                continue
            elif not isinstance(
                part,
                (
                    exp.And,
                    exp.Or,
                    exp.Not,
                    exp.Paren,
                    exp.EQ,
                    exp.NEQ,
                    exp.LT,
                    exp.LTE,
                    exp.GT,
                    exp.GTE,
                    exp.Is,
                    exp.In,
                    exp.Between,
                    exp.Identifier,
                    exp.Neg,
                    exp.Literal,
                    exp.Boolean,
                    exp.Null,
                    exp.Abs,
                    exp.Add,
                    exp.Sub,
                    exp.Mul,
                    exp.Mod,
                    exp.NullSafeEQ,
                    exp.NullSafeNEQ,
                    exp.Coalesce,
                    exp.Case,
                    exp.If,
                ),
            ):
                return None
        # On a signed grouping field, narrowing can fail before the
        # aggregate. SQLGlot parses Spark CAST as TryCast with safe unset.
        # Keep explicit TRY_CAST nullable and enforce strict CAST in both
        # copies after checking all dependencies and volatility.
        for tree in (term, node):
            for target in list(tree.find_all(exp.TryCast)):
                if target.to.this in _PIVOT_SIGNED_INT_ORDER and not _is_safe_try_cast(target):
                    # Keep the conversion on the value side of the
                    # comparison. DuckDB 1.2 can undo a narrowing cast
                    # when moving a comparison into a scan.
                    value = target.this.copy()
                    checked = exp.Cast(this=value, to=target.to.copy())
                    target.replace(
                        exp.If(this=value.copy().is_(exp.Null()), true=exp.null(), false=checked)
                    )
        # Guard zero before DuckDB turns a remainder into NULL. Both
        # operands have passed the deterministic grouping-only check.
        for tree in (term, node):
            for mod in reversed(list(tree.find_all(exp.Mod))):
                divisor = mod.expression.unnest()
                if divisor.is_int and int(divisor.sql()) != 0:
                    continue
                zero = exp.and_(mod.this.copy().is_(exp.Null()).not_(), divisor.copy().eq(0))
                error = exp.Anonymous(
                    this="ERROR", expressions=[exp.Literal.string("REMAINDER_BY_ZERO")]
                )
                mod.replace(exp.case().when(zero, error).else_(mod.copy()))
        return term

    while True:
        where = owner.args.get("where")
        if where and (predicate := necessary(where.this)) is not None:
            if barrier:
                if predicate == exp.false():
                    # Keep the original expression for binding. Do not push
                    # its data-dependent portions through a row boundary.
                    where.set("this", exp.and_(where.this, exp.false()))
            else:
                predicates.append(predicate)
        joins = owner.args.get("joins") or []
        for join in joins:
            on = join.args.get("on")
            if shared_key and not join.side and isinstance(on, exp.And):
                if (guard := necessary(on)) is not None:
                    predicates.append(guard)
            if (
                barrier
                or shared_key
                or join.side
                or join.kind not in ("", "INNER")
                or not isinstance(on, exp.EQ)
            ):
                continue
            right = join.this
            source = right
            if isinstance(right, exp.Table) and not right.db:
                source = next((c.this for c in owner.ctes if c.alias == right.name), None)
            if source is None or (literal := _pivot_literal(source)) is None:
                continue
            for col, ref in ((on.this, on.expression), (on.expression, on.this)):
                if (
                    isinstance(ref, exp.Column)
                    and ref.table == right.alias_or_name
                    and ref.name == source.unnest().expressions[0].alias_or_name
                    and (predicate := necessary(col.copy().eq(literal))) is not None
                ):
                    predicates.append(predicate)
        if joins or any(owner.args.get(k) for k in ("group", "having", "qualify", "distinct")):
            break
        # A positive result limit supplies its own cardinality bound to
        # a later comparison. A final LIMIT 0 can then discard the whole
        # consumer. ORDER BY alone leaves the range bound intact.
        bound = owner.args.get("limit")
        if empty_range and bound and bound.expression.is_int and int(bound.expression.sql()) > 0:
            empty_range = False
        barrier = barrier or bool(
            owner.args.get("limit") or owner.args.get("offset") or owner.find(exp.Window)
        )
        consumer = _single_pivot_consumer(owner, positional=True)
        shared = None if consumer or barrier else _shared_pivot_key(owner)
        if not consumer and not shared:
            break
        positional = (
            consumer[2]
            if consumer
            else (owner.parent.alias_column_names if isinstance(owner.parent, exp.CTE) else [])
        )
        if positional and (owner.is_star or len(positional) != len(owner.expressions)):
            break
        passthrough = {}
        for index, projection in enumerate(owner.expressions):
            if projection.is_star:
                continue
            target = projection.unalias()
            if not isinstance(target, exp.Column) and not (barrier and target.find(exp.Window)):
                return exp.and_(*predicates) if predicates else None
            name = (positional[index] if positional else projection.alias_or_name).lower()
            passthrough[name] = (
                "" if name in passthrough or not isinstance(target, exp.Column) else resolve(target)
            )
        includes_star = any(p.is_star for p in owner.expressions)
        star = star and includes_star
        aliases = {**(aliases if includes_star else {}), **passthrough}
        if shared:
            owner, relation, other_reader, shared_key = shared
            if aliases.get(shared_key, shared_key) in excluded:
                break
        elif consumer:
            owner, relation, _ = consumer
    return exp.and_(*predicates) if predicates else None


def _pivot_sum_literals(pivot: exp.Pivot) -> None:
    """Preserve Spark's signed literal widths when DuckDB would infer HUGEINT."""

    def literal(node: exp.Expr) -> exp.Expr:
        if (
            isinstance(node, (exp.Literal, exp.Neg))
            and node.is_int
            and not isinstance(node.parent, exp.Neg)
        ):
            number = eval_pivot_constant(node)
            if number and number.kind == "decimal" and number.dtype is not None:
                return exp.Cast(this=node.copy(), to=number.dtype)
        return node

    def shape(node: exp.Expr) -> t.Optional[t.Tuple[int, int, bool]]:
        node = node.unnest()
        if isinstance(node, exp.Column):
            kind = pivot.meta.get("spark_group_types", {}).get(node.name.lower())
        elif isinstance(node, exp.Cast):
            kind = node.to.this
            if kind == exp.DataType.Type.DECIMAL and len(node.to.expressions) == 2:
                p, s = node.to.expressions
                if p.name.isdigit() and s.name.isdigit():
                    return int(p.name), int(s.name), True
        elif isinstance(node, (exp.Add, exp.Sub, exp.Mul)):
            left, right = shape(node.this), shape(node.expression)
            if not left or not right or not (left[2] or right[2]):
                return None
            p, s, _ = left
            q, t2, _ = right
            if isinstance(node, exp.Mul):
                width, scale = p + q + 1, s + t2
            else:
                scale = max(s, t2)
                width = max(p - s, q - t2) + scale + 1
            return (*_spark_decimal_adjust(width, scale), True)
        else:
            number = eval_pivot_constant(node) if node.is_int else None
            kind = number.dtype.this if number and number.dtype else None
        digits = _PIVOT_INT_DEC_PRECISION.get(kind) if kind else None
        return (digits, 0, False) if digits else None

    for value in list(pivot.expressions):
        if not value.find(exp.Sum):
            continue
        expression = value.transform(literal)
        # A bare DECIMAL sum widens by ten digits. A capped sum already
        # has the native precision of 38. Wrapping it in a result cast
        # would hide it from the ordered accumulator below.
        arg = expression.this if isinstance(expression, exp.Filter) else expression
        if isinstance(arg, exp.Sum) and (spec := shape(arg.this)) and spec[2] and spec[0] <= 28:
            expression = exp.Cast(this=expression, to=_decimal_dtype(spec[0] + 10, spec[1]))
        value.replace(expression)


def _pivot_integral_operand(node: exp.Expr, pivot: exp.Pivot) -> t.Optional[bool]:
    """True for signed integers, None if DuckDB must resolve the SUM type."""
    node = node.unnest()
    if isinstance(node, exp.Column):
        kind = pivot.meta.get("spark_group_types", {}).get(node.name.lower())
        return (
            None if kind in (None, exp.DataType.Type.DECIMAL) else kind in _PIVOT_SIGNED_INT_ORDER
        )
    if isinstance(node, exp.Cast):
        # Resolve DECIMAL precision and scale from the cast result, just
        # as for a bound column. Its input may have a different domain.
        return (
            None
            if node.to.this == exp.DataType.Type.DECIMAL
            else node.to.this in _PIVOT_SIGNED_INT_ORDER
        )
    if node.is_int:
        number = eval_pivot_constant(node)
        return number is not None and number.kind == "int"
    if isinstance(node, (exp.Abs, exp.Neg, exp.Nullif)):
        return _pivot_integral_operand(node.this, pivot)
    if isinstance(node, exp.IntDiv):
        # Spark DIV always returns BIGINT, including for exact decimal operands.
        return True
    if isinstance(node, (exp.Add, exp.Sub, exp.Mul)):
        children = [node.this, node.expression]
    elif isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
        children = [node.this, *node.expressions]
    elif isinstance(node, exp.If):
        children = [node.args.get("true"), node.args.get("false")]
    elif isinstance(node, exp.Case):
        children = [branch.args.get("true") for branch in node.args["ifs"]]
        children.append(node.args.get("default"))
    else:
        return False
    operands = [
        _pivot_integral_operand(child, pivot)
        for child in children
        if child is not None and not isinstance(child, exp.Null)
    ]
    if None in operands:
        return None
    return bool(operands) and all(operands)


def _pivot_sum_domain(node: exp.Expr, pivot: exp.Pivot) -> t.Optional[bool]:
    if isinstance(node, exp.Filter):
        node = node.this
    if not isinstance(node, exp.Sum):
        return False
    if node.find(exp.Anonymous, exp.Rand, exp.Randn, exp.Randstr, exp.Uuid):
        return False
    return _pivot_integral_operand(node.this, pivot)


def _pivot_sum_null(dtype: exp.Expr) -> exp.Expr:
    """Bind a constant NULL to Spark's SUM type. No numeric value passes through JSON."""
    precision = exp.Least(
        this=exp.Literal.number(38),
        expressions=[
            exp.Add(this=_decimal_precision_expr(dtype), expression=exp.Literal.number(10))
        ],
    )
    decimal = exp.Anonymous(
        this="CONCAT",
        expressions=[
            exp.Literal.string('"DECIMAL('),
            precision,
            exp.Literal.string(","),
            _decimal_scale_expr(dtype),
            exp.Literal.string(')"'),
        ],
    )
    target = exp.If(
        this=exp.Like(this=dtype, expression=exp.Literal.string("DECIMAL(%")),
        true=decimal,
        false=exp.Literal.string('"DOUBLE"'),
    )
    return exp.Anonymous(this="FROM_JSON", expressions=[exp.Literal.string("null"), target])


def _pivot_sum_result(term: exp.Expr, total: exp.Expr) -> exp.Expr:
    # When the precision cap leaves fewer than ten extra digits, a prefix
    # can exceed DECIMAL(38,s) and then cancel. Native SUM only checks its
    # final value on some versions. Scalar decimal addition checks each
    # step. Only the capped decimals enter the ordered reduction.
    dtype = exp.Typeof(this=term.copy())
    capped = exp.and_(
        exp.Like(this=dtype.copy(), expression=exp.Literal.string("DECIMAL(%")),
        exp.GT(this=_decimal_precision_expr(dtype), expression=exp.Literal.number(28)),
    )
    widened = exp.Coalesce(this=term.copy(), expressions=[_pivot_sum_null(dtype)])
    entries = exp.Filter(this=exp.ArrayAgg(this=widened), expression=exp.Where(this=capped))
    acc, item = exp.to_identifier("_acc"), exp.to_identifier("_term")
    step = exp.Coalesce(
        this=exp.Add(this=acc.copy(), expression=item.copy()), expressions=[acc.copy(), item.copy()]
    )
    checked = exp.Anonymous(
        this="LIST_REDUCE", expressions=[entries, exp.Lambda(this=step, expressions=[acc, item])]
    )
    # LIST_RESIZE casts the scalar fill value to the target element type
    # on DuckDB 1.2, which lacks cast_to_type.
    total = exp.Coalesce(this=checked, expressions=[total])
    typed_null = _pivot_sum_null(exp.Typeof(this=exp.First(this=term.copy())))
    pair = exp.Anonymous(
        this="LIST_RESIZE",
        expressions=[exp.Array(expressions=[typed_null]), exp.Literal.number(2), total],
    )
    return exp.Anonymous(this="LIST_EXTRACT", expressions=[pair, exp.Literal.number(2)])


def _pivot_div_fraction(left: exp.Expr, right: exp.Expr) -> exp.Expr:
    """Exact signed quotient when the divisor may have fractional digits.

    Scale the dividend to the divisor's scale, truncating lower digits.
    Even with a 38-digit result the scaled dividend may have 76 digits.
    Divide it in two steps of 19 digits so each operation fits UINT128.
    """

    def call(name: str, *args: exp.Expr) -> exp.Expr:
        return exp.Anonymous(this=name, expressions=[arg.copy() for arg in args])

    def unsigned(value: exp.Expr) -> exp.Expr:
        return exp.Cast(
            this=value, to=exp.DataType.build("UHUGEINT", dialect="duckdb"), truncates=0
        )

    def magnitude(value: exp.Expr) -> exp.Expr:
        return call("LTRIM", exp.cast(value, "VARCHAR"), exp.Literal.string("-"))

    dot, zero = exp.Literal.string("."), exp.Literal.string("0")
    x, y = magnitude(left), magnitude(right)
    whole = call("SPLIT_PART", x, dot, exp.Literal.number(1))
    scale = exp.Length(this=call("SPLIT_PART", y, dot, exp.Literal.number(2)))
    width = exp.cast(exp.Length(this=whole) + scale, "INT")
    digits = call("RPAD", call("REPLACE", x, dot, exp.Literal.string("")), width, zero)
    divisor = unsigned(call("REPLACE", y, dot, exp.Literal.string("")))
    digits = call("LPAD", digits, exp.Literal.number(76), zero)

    def block(start: int, size: int) -> exp.Expr:
        return unsigned(call("SUBSTR", digits, exp.Literal.number(start), exp.Literal.number(size)))

    def divide(n: exp.Expr, d: exp.Expr) -> exp.Expr:
        return exp.Paren(
            this=exp.IntDiv(this=exp.Paren(this=n.copy()), expression=exp.Paren(this=d.copy()))
        )

    def mod(n: exp.Expr, d: exp.Expr) -> exp.Expr:
        return exp.Paren(
            this=exp.Mod(this=exp.Paren(this=n.copy()), expression=exp.Paren(this=d.copy()))
        )

    def state(q: exp.Expr, r: exp.Expr, d: exp.Expr) -> exp.Expr:
        return exp.Struct(
            expressions=[
                exp.PropertyEQ(this=exp.to_identifier(k), expression=v.copy())
                for k, v in (("q", q), ("r", r), ("d", d))
            ]
        )

    # Three fixed-size blocks per decimal value, independent of group size.
    # Carry the quotient, remainder and divisor between steps so that
    # calculating the next digit does not duplicate the previous step.
    base = unsigned(exp.Literal.number(10**19))
    empty = unsigned(exp.Literal.number(0))
    high = block(1, 38)
    blocks = exp.Array(
        expressions=[
            state(empty, high, divisor),
            state(empty, block(39, 19), empty),
            state(empty, block(58, 19), empty),
        ]
    )
    acc, part = exp.to_identifier("_div_state"), exp.to_identifier("_div_part")
    q, r, d = (call("STRUCT_EXTRACT", acc, exp.Literal.string(k)) for k in ("q", "r", "d"))
    low = call("STRUCT_EXTRACT", part, exp.Literal.string("r"))
    # Divide r * base + low using d rounded up to the next multiple
    # of base. The residual is nonnegative and below 2 * base**2.
    upper = divide(d, base) + unsigned(exp.Literal.number(1))
    estimate = divide(r, upper)
    rest = mod(r, upper) * base + low + estimate * (base - mod(d, base))
    step = state(q * base + estimate + divide(rest, d), mod(rest, d), d)
    total = call("LIST_REDUCE", blocks, exp.Lambda(this=step, expressions=[acc, part]))
    amount = exp.Cast(
        this=call("STRUCT_EXTRACT", total, exp.Literal.string("q")),
        to=exp.DataType.build("HUGEINT", dialect="duckdb"),
        truncates=0,
    )
    sign = exp.If(
        this=exp.NEQ(this=exp.Paren(this=left < 0), expression=exp.Paren(this=right < 0)),
        true=exp.Literal.number(-1),
        false=exp.Literal.number(1),
    )
    return exp.If(
        this=high >= divisor,
        true=call("ERROR", exp.Literal.string("NUMERIC_VALUE_OUT_OF_RANGE")),
        false=amount * sign,
    )


def _pivot_sum_division(node: exp.Expr) -> exp.Expr:
    """Keep a Spark DIV in its integral domain before checking each SUM step."""
    if not isinstance(node, exp.IntDiv):
        return node
    left, right = (arg.transform(_pivot_sum_division) for arg in (node.this, node.expression))

    def integer(arg: exp.Expr, name: str = "BIGINT") -> exp.Expr:
        return exp.Cast(this=arg.copy(), to=exp.DataType.build(name, dialect="duckdb"), truncates=0)

    types = [exp.Typeof(this=operand.copy()) for operand in (left, right)]
    decimal = exp.or_(*(kind.like("DECIMAL(%") for kind in types))
    invalid = exp.or_(*(kind.isin("DOUBLE", "FLOAT") for kind in types))
    # DuckDB // with a decimal operand divides in DOUBLE. For an
    # integral divisor it is exact to truncate the dividend first.
    if right.is_int or (
        isinstance(right, exp.Cast)
        and (
            right.to.this in _PIVOT_SIGNED_INT_ORDER
            or right.to.this == exp.DataType.Type.DECIMAL
            and len(right.to.expressions) == 2
            and right.to.expressions[1].name == "0"
        )
    ):
        quotient = exp.IntDiv(
            this=integer(exp.Trunc(this=left.copy()), "HUGEINT"),
            expression=integer(right, "HUGEINT"),
        )
    else:
        quotient = _pivot_div_fraction(left, right)
    # Decimal DIV returns the signed low 64 bits of the integral
    # decimal quotient. Pure BIGINT division checks MIN / -1 instead.
    offset = 1 << 63
    low = exp.BitwiseAnd(
        this=exp.Paren(this=quotient + offset), expression=exp.Literal.number((1 << 64) - 1)
    )
    result = (
        exp.case()
        .when(exp.or_(left.is_(exp.null()), right.is_(exp.null())), exp.null())
        .when(
            right.eq(0),
            exp.Anonymous(this="ERROR", expressions=[exp.Literal.string("DIVIDE_BY_ZERO")]),
        )
        .when(decimal, integer(exp.Paren(this=low) - offset))
        .else_(exp.IntDiv(this=integer(left), expression=integer(right)))
    )
    # Reject floating operands at bind time, including late columns.
    return exp.Anonymous(
        this="STRUCT_EXTRACT",
        expressions=[
            exp.Struct(
                expressions=[exp.PropertyEQ(this=exp.to_identifier("quotient"), expression=result)]
            ),
            exp.If(
                this=invalid,
                true=exp.Literal.string("DATATYPE_MISMATCH"),
                false=exp.Literal.string("quotient"),
            ),
        ],
    )


def _bound_pivot_sum(node: exp.Expr, late: bool, required: t.Optional[exp.Expr]) -> exp.Expr:
    """Use DuckDB's checked HUGEINT addition for each signed BIGINT step.

    Scaling by 2**64 maps the complete BIGINT range to the high half
    of HUGEINT. A prefix fits iff its scaled value fits. Two half steps
    avoid multiplication's rejection of the exact minimum HUGEINT.
    The native aggregate keeps one state per group in input order.
    """
    arg = node.this if isinstance(node, exp.Filter) else node
    term = arg.this.transform(_pivot_sum_division)
    if isinstance(node, exp.Filter):
        term = exp.If(this=node.expression.this.copy(), true=term)
    if required is not None:
        term = exp.If(this=required.copy(), true=term)
    signed = term.copy()
    if late:
        # Restrict the accumulator input, not just the final cast. Even
        # unselected aggregates can execute before a scalar CASE.
        integral = exp.Typeof(this=term.copy()).isin("TINYINT", "SMALLINT", "INTEGER", "BIGINT")
        signed = exp.If(this=integral, true=signed)
    half = exp.Mul(
        this=exp.Cast(this=signed, to=exp.DataType.build("HUGEINT", dialect="duckdb"), truncates=0),
        expression=exp.Literal.number(1 << 63),
    )
    total = exp.Sum(this=exp.Add(this=half.copy(), expression=half))
    checked = exp.Cast(
        this=exp.Paren(this=exp.BitwiseRightShift(this=total, expression=exp.Literal.number(64))),
        to=exp.DataType.build("BIGINT"),
        truncates=0,
    )
    if not late:
        return checked
    native = exp.Sum(this=term)
    # CASE would coerce the branches to a common numeric type. Choose
    # the field at bind time instead, before any values are read.
    return exp.Anonymous(
        this="STRUCT_EXTRACT",
        expressions=[
            exp.Struct(
                expressions=[
                    exp.PropertyEQ(this=exp.to_identifier("signed_sum"), expression=checked),
                    exp.PropertyEQ(
                        this=exp.to_identifier("native_sum"),
                        expression=_pivot_sum_result(term, native),
                    ),
                ]
            ),
            exp.If(
                this=exp.Typeof(this=native.copy()).eq("HUGEINT"),
                true=exp.Literal.string("signed_sum"),
                false=exp.Literal.string("native_sum"),
            ),
        ],
    )


def _checked_pivot_sums(
    operand: exp.Expr, pivot: exp.Pivot, required: t.Optional[exp.Expr]
) -> exp.Expr:
    """Check partial sums before subsequent arithmetic or TRY_CAST."""

    def check(node: exp.Expr) -> exp.Expr:
        if isinstance(node.parent, exp.Filter):
            return node
        if isinstance(node, exp.Filter) and node.find(
            exp.Anonymous, exp.Rand, exp.Randn, exp.Randstr, exp.Uuid
        ):
            return node
        domain = _pivot_sum_domain(node, pivot)
        if domain is False:
            return node
        return _bound_pivot_sum(node, domain is None, required)

    return operand.transform(check)


def _pivot_used_outputs(
    query: exp.Select,
    columns: t.Sequence[str],
    *,
    keys: t.Optional[t.Set[str]],
    all_keys: bool = True,
) -> t.Set[str]:
    """Follow only plain projections with one reader, including column aliases."""
    names = set(columns)
    if query.args.get("joins"):
        return names
    projections = query.expressions
    aliases = {item.alias_or_name.lower(): item for item in projections}
    star = (
        projections[0].find(exp.Star) if len(projections) == 1 and projections[0].is_star else None
    )
    plain_star = star is not None and not any(star.args.values())
    order = query.args.get("order")
    # A global pivot has at most one row. In a grouped pivot, DISTINCT
    # on the complete row still preserves every implicit grouping key.
    # Dropping keys can make DISTINCT compare otherwise unused buckets.
    if keys == set():
        order = None
    elif order and any(item.this.is_int for item in order.expressions):
        return names
    if not plain_star:
        remap = {item.unalias().name.lower(): alias for alias, item in aliases.items()}
        all_keys = all_keys and keys is not None and keys <= remap.keys()
        keys = {remap[k] for k in keys} if all_keys and keys is not None else None
    used: t.Set[str] = set()
    width = None
    if (
        len(aliases) == len(projections)
        and not any(query.args.get(k) for k in ("group", "having", "qualify", "windows"))
        and (not query.args.get("distinct") or all_keys)
        and (
            plain_star
            or all(
                isinstance(item.unalias(), exp.Column) and not item.is_star for item in projections
            )
        )
        and (reader := _single_pivot_consumer(query, positional=True)) is not None
    ):
        projected = columns if plain_star else list(aliases)
        renamed = [name.lower() for name in reader[2]]
        if renamed:
            if len(set(renamed)) != len(renamed) or len(set(projected)) != len(projected):
                return names
            # Spark requires a complete list. A late star can hide grouping
            # fields before the buckets. Check the width at bind time since
            # DuckDB alone accepts partial lists, shifting the positions.
            prefix = len(renamed) - len(projected)
            if plain_star and all_keys and keys is None and prefix >= 0:
                width = len(renamed)
                keys = set(renamed[:prefix])
            elif prefix:
                return names
            elif keys is not None:
                keys = {new for old, new in zip(projected, renamed) if old in keys}
        wanted = _pivot_used_outputs(
            reader[0],
            renamed or projected,
            keys=keys,
            all_keys=all_keys,
        )
        if renamed:
            wanted = {
                old for old, new in zip(projected, renamed[-len(projected) :]) if new in wanted
            }
        if plain_star:
            used.update(wanted)
            projections = []
        else:
            projections = [item for key, item in aliases.items() if key in wanted]

    # Filters and real ordering constraints remain consumers even when
    # their inputs are absent from the final projection.
    for root in [
        *projections,
        order,
        *(query.args.get(k) for k in ("where", "having", "group", "qualify")),
    ]:
        if root is None:
            continue
        for node in root.walk():
            # The result decoder restores every position through COLUMNS(regex).
            # It has no Column or Star child, but still reads the whole row.
            if isinstance(node, exp.Columns) or (
                isinstance(node, exp.Star) and not isinstance(node.parent, exp.Count)
            ):
                return names
            if isinstance(node, exp.Column):
                name = node.name.lower()
                used.add(name)
                if root is order and name in aliases:
                    used.add(aliases[name].unalias().name.lower())
    if width is not None:
        _check_star_width(query, width)
    return used & names


def _check_star_width(query: exp.Select, width: int) -> None:
    # ROW comparison checks arity during binding. The constant arm
    # makes the comparison unnecessary at execution, even for NULLs.
    actual = exp.Anonymous(this="ROW", expressions=[exp.Columns(this=exp.Star(), unpack=True)])
    expected = exp.Anonymous(this="ROW", expressions=[exp.null() for _ in range(width)])
    query.where(exp.or_(exp.true(), actual.eq(expected)), copy=False)


def _pivot_aggregate_cast(body: exp.Expr, checked_sum: bool) -> t.Optional[exp.Cast]:
    """Plan a conversion of an entire aggregate operand, never an input cast."""
    cast = body.find(exp.Cast)
    if not isinstance(cast, exp.Cast) or not cast.this.find(exp.AggFunc):
        return None
    aggregates = _top_level_aggregates(body)
    if (
        (checked_sum or not _is_safe_try_cast(cast) or len(aggregates) > 1)
        and (
            cast.to.this in _PIVOT_SIGNED_INT_ORDER
            or (checked_sum and cast.to.is_type(exp.DataType.Type.DECIMAL))
        )
        and isinstance(body, (exp.Cast, exp.Add, exp.Sub, exp.Mul, exp.Coalesce, exp.Paren))
        and (checked_sum or cast.this.find(exp.Max, exp.Min, exp.Sum, exp.Avg))
        and len(_top_level_aggregates(cast.this)) == len(aggregates)
        and all(
            isinstance(agg, (exp.Max, exp.Min, exp.Sum, exp.Avg, exp.Count)) for agg in aggregates
        )
        and not body.find(exp.Query, exp.Window)
    ):
        return cast
    return None


def _group_strict_pivot_cast(pivot: exp.Pivot) -> None:
    """Evaluate a strict integer aggregate on the original groups before bucketing.

    Numeric results (including COUNT siblings) use Spark's two aggregations.
    A text sibling uses conditional aggregation, so an unrequested bucket must
    not force a cast. Keep a single binding of the original source and reuse
    the input name to preserve implicit grouping columns without collisions.
    """
    parent = pivot.parent
    if (
        pivot.args.get("group")
        or not isinstance(parent, (exp.Table, exp.Subquery))
        or len(parent.args.get("pivots") or []) != 1
    ):
        return
    key = pivot.fields[0].this.unnest()
    if not isinstance(key, exp.Column):
        return

    # Plan SUM independently of every sibling's target or cast shape.
    # A CAST(COUNT(...)) or multiple conversions cannot turn off checked
    # accumulation, nor should a SUM require a synthetic BIGINT cast.
    expressions = pivot.expressions
    sums = {
        i
        for i, item in enumerate(expressions)
        if any(
            _pivot_sum_domain(agg, pivot) is not False
            for agg in _top_level_aggregates(item.unalias())
        )
    }
    casts = {
        i: cast
        for i, item in enumerate(expressions)
        if (cast := _pivot_aggregate_cast(item.unalias(), bool(sums))) is not None
    }
    if not (casts or sums):
        return
    unresolved = []
    for i, item in enumerate(expressions):
        if i in casts:
            continue
        sibling = item.unalias().unnest()
        if isinstance(sibling, exp.Filter):
            sibling = sibling.this
        if isinstance(sibling, (exp.Sum, exp.Count, exp.CountIf, exp.Avg)):
            continue
        if not sibling.find(exp.AggFunc) or sibling.find(exp.Query, exp.Window):
            return
        # A text result needs only selected keys. Preserve this check
        # even when a sibling SUM needs exact arithmetic.
        arg = sibling.this.unnest() if isinstance(sibling, (exp.Min, exp.Max)) else sibling
        kind = None
        if isinstance(arg, exp.Cast):
            kind = arg.to.this
        elif isinstance(arg, exp.Column):
            kind = pivot.meta.get("spark_group_types", {}).get(arg.name.lower())
        if kind not in _SPARK_PIVOT_FIRST_TYPES:
            if not sums and kind is not None and kind != exp.DataType.Type.UNKNOWN:
                return
            unresolved.append(i)
    inputs = _pivot_excluded_columns(pivot, parent)
    columns = [col for col in inputs if col.name.lower() != key.name.lower()]
    if columns:
        column = columns[0]
    elif not columns and isinstance(parent, exp.Subquery) and isinstance(parent.this, exp.Select):
        # No column to replace for a computed input such as MAX(f()).
        # Use the closed projection to allocate a non-shadowing name.
        fields = parent.this.expressions
        if not fields or any(field.is_star or not field.alias_or_name for field in fields):
            return
        taken = {field.alias_or_name.lower() for field in fields}
        column = exp.column(find_new_name(taken, "__sqlframe_value"), quoted=True)
    else:
        return
    owner = parent.find_ancestor(exp.Select)
    entries = _pivot_value_entries_with_consts(pivot)
    if entries is None:
        return
    # A star emits the implicit grouping fields, then each bucket's
    # aggregates in declaration order. Retain that order through renames.
    buckets = [
        _pivot_public_name(pivot, item, label).lower()
        for _, label, _ in entries[1]
        for item in expressions
    ]
    outputs = [set(buckets[i :: len(expressions)]) for i in range(len(expressions))]
    names = set(buckets)
    known = pivot.meta.get("spark_group_types")
    inputs_used = {c.name.lower() for c in inputs}
    groups = [name for name in known or () if name not in inputs_used]
    used = (
        _pivot_used_outputs(owner, groups + buckets, keys=set(groups) if known else None)
        if owner is not None
        else names
    )
    checked = {i for i in sums.union(casts) if outputs[i] & used}
    if not checked:
        return

    source = parent.copy()
    source.set("pivots", None)
    group_alias = exp.TableAlias(this=exp.to_identifier(parent.alias_or_name or "_pivot_grouped"))
    # Pack siblings in one column. An invented temporary name could shadow
    # an unknown grouping field in a late-bound table.
    multiple = len(pivot.expressions) > 1

    def pack(items: t.List[exp.Expr]) -> exp.Expr:
        if not multiple:
            return items[0]
        return exp.Struct(
            expressions=[
                exp.PropertyEQ(this=exp.to_identifier(f"v{i}"), expression=item)
                for i, item in enumerate(items)
            ]
        )

    def field(index: int) -> exp.Expr:
        if not multiple:
            return column.copy()
        return exp.Anonymous(
            this="STRUCT_EXTRACT", expressions=[column.copy(), exp.Literal.string(f"v{index}")]
        )

    required = None
    input_guard = None
    if unresolved:
        # Numeric siblings require every original key. A late text
        # sibling requires only keys Spark actually selects, using the
        # same coercions as the subsequent pivot, including a NULL key.
        consts = [c for _, _, c in entries[1] if c is not None]
        if len(consts) == len(entries[1]):
            key_col = exp.column(key.name, quoted=True)
            slot = _build_pivot_key_norm_expr(key_col, _build_pivot_key_norm_plan(consts))
            selected: exp.Expr = exp.NEQ(this=slot, expression=exp.Literal.string(""))
            if any(c.kind == "null" for c in consts):
                selected = exp.or_(selected, key_col.is_(exp.null()))

            # Infer a type-preserving sibling from its input, even under
            # FILTER. Checking the output after SUM is too late to avoid
            # overflow when Spark only evaluates the selected keys.
            def witness(node: exp.Expr) -> exp.Expr:
                if isinstance(node, exp.Filter):
                    node = node.this
                if isinstance(node, (exp.Min, exp.Max, exp.First, exp.Last)):
                    return node.this.copy()
                return node

            types = [expressions[i].unalias().transform(witness) for i in unresolved]
            if not any(tpe.find(exp.AggFunc) for tpe in types):
                numeric = exp.and_(*(_is_duckdb_pivot_first_type_expr(tpe) for tpe in types))
                input_guard = exp.or_(numeric, selected)
                required = exp.First(this=input_guard.copy())
            else:
                numeric = exp.and_(
                    *(
                        _is_duckdb_pivot_first_type_expr(expressions[i].unalias())
                        for i in unresolved
                    )
                )
                required = exp.or_(numeric, exp.First(this=selected))
    # Packing the results in one struct would otherwise evaluate even
    # unreferenced siblings. Keep their slots without reading their values.
    grouped = []
    for i, item in enumerate(expressions):
        if not outputs[i] & used:
            grouped.append(exp.null())
            continue
        operand = casts[i].this if i in casts else item.unalias()
        value = _checked_pivot_sums(operand, pivot, input_guard)
        if required is not None and i in checked:
            value = exp.If(this=required.copy(), true=value)
        grouped.append(value)
    aggregated = exp.select(
        exp.Star(except_=[c.copy() for c in columns] or None),
        exp.alias_(pack(grouped), column.name, quoted=True),
    ).from_(source)
    aggregated.set("group", exp.Group(all=True))

    excluded = names | inputs_used
    bounds = {}
    projected = []
    for index, item in enumerate(list(pivot.expressions)):
        result = field(index)
        # Keep NULL placeholders unconverted. Rebuilding a pruned cast
        # can fail even if nobody ever reads that output.
        if index in casts and index in checked:
            cast = casts[index]
            body = item.unalias()
            signed = cast.to.this in _PIVOT_SIGNED_INT_ORDER
            if signed and body is cast:
                bounds.update(dict.fromkeys(outputs[index], _PIVOT_INT_BOUNDS[cast.to.this]))
            strict = (
                _pivot_integer_result(cast, result)
                if signed and pivot.meta.get("spark_inline_integer_casts")
                else (exp.TryCast if _is_safe_try_cast(cast) else exp.Cast)(
                    this=result, to=cast.to.copy()
                )
            )
            if signed and owner is not None:
                demand = _pivot_cast_demand(owner, excluded, outputs[index], cast.to)
                if demand is not None:
                    strict = exp.If(this=demand, true=strict, false=exp.null())
            result = _replace_aggregate_in_body(body, cast, strict)
        projected.append(result)
        replacement = exp.Max(this=field(index))
        if not item.alias and multiple:
            replacement.meta["spark_agg_name"] = _pivot_public_name(pivot, item, "")[1:]
        item.unalias().replace(replacement)
    projection = exp.select(
        exp.Star(replace=[exp.alias_(pack(projected), column.name, quoted=True)])
    ).from_(exp.Subquery(this=aggregated))
    if owner is not None:
        predicate = _pivot_group_predicate(
            owner,
            excluded,
            pivot.alias or parent.alias_or_name,
            bounds,
            pivot.meta.get("spark_group_types", {}),
            bool(pivot.meta.get("spark_restricted_input")),
            bool(pivot.meta.get("spark_empty_range")),
        )
        if validation := owner.meta.pop("spark_group_validation", None):
            projection.where(validation, copy=False)
        # Inferred filters and artificial row boundaries can both change
        # which calls a volatile projection or source filter receives. Keep
        # those decisions in DuckDB's own plan. Unknown functions may have
        # side effects too. No inspection or execution of the source is needed.
        volatile = (
            isinstance(source, exp.Subquery)
            and source.find(exp.Anonymous, exp.Rand, exp.Randn, exp.Randstr, exp.Uuid) is not None
        )
        if predicate is not None and not volatile:
            projection.where(predicate, copy=False)
        # Different result tests have no common predicate. DuckDB can
        # otherwise push a weaker OR below the strict projection.
        where = owner.args.get("where")
        if (
            where
            and where.find(exp.Or)
            and where.find(exp.And)
            and not (volatile and predicate is not None)
        ):
            projection.offset(0, copy=False)
    parent.replace(exp.Subquery(this=projection, alias=group_alias, pivots=[pivot]))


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
    if not only_truncating_int_casts:
        _restore_positional_names(expression)
        protected = set()
        for barrier, where in _filtered_pivot_barriers(expression):
            # Even with LIMIT intact, DuckDB can discard its whole input by
            # comparing the outer predicate with the inner column statistics.
            # Preserve nullable field values across that boundary. Only copy
            # references to the completed projection, never their expressions.
            if id(where) not in protected and not where.find(exp.Query, exp.Lambda):
                protected.add(id(where))
                for col in list(where.find_all(exp.Column)):
                    guarded = exp.If(
                        this=col.copy().is_(exp.Null()), true=exp.null(), false=col.copy()
                    )
                    guarded.meta["spark_barrier_reference"] = True
                    col.replace(guarded)
            for item in barrier.expressions:
                # A projected Spark ROW_NUMBER is INT. DuckDB widens it to BIGINT.
                window = item.this
                if (
                    isinstance(item, exp.Alias)
                    and isinstance(window, exp.Window)
                    and isinstance(window.this, exp.RowNumber)
                ):
                    item.set("this", exp.cast(window.copy(), "INT"))
    for pivot in reversed(list(expression.find_all(exp.Pivot))):
        if pivot.unpivot:
            continue
        if not only_truncating_int_casts and not pivot.args.get("spark_pivot"):
            continue
        if len(pivot.fields) != 1 or not isinstance(pivot.fields[0], exp.In):
            continue
        field = pivot.fields[0]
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

            const = None if only_truncating_int_casts else _saved_pivot_float_const(pivot, idx)
            if const is None:
                const = eval_pivot_constant(inner, truncate_int_casts=truncate_int_casts)
            if const is None:
                if (
                    not only_truncating_int_casts
                    and isinstance(inner, exp.Cast)
                    and inner.to.this == exp.DataType.Type.TIMESTAMPTZ
                    and isinstance(inner.this, exp.Literal)
                    and inner.this.is_string
                ):
                    try:
                        _pivot_timestamp(inner.this.name)
                    except _UnresolvedPivotTimestamp as error:
                        raise UnsupportedOperationError(
                            "Unsupported Spark PIVOT timestamp label"
                        ) from error
                    # A failed strict literal cast is an analysis error on all key types.
                    field.set("this", _pivot_binding_error("CAST_INVALID_INPUT", field.this))
                    # DuckDB folds literal casts while it constructs its PIVOT list,
                    # before binding the key. Only that key should report this error.
                    new_exprs.append(
                        exp.PivotAlias(this=exp.Null(), alias=explicit_alias.copy())
                        if explicit_alias is not None
                        else exp.Null()
                    )
                    changed = True
                    continue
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
                if folded != inner and not _is_canonical_simple_pivot_val(inner):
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
                    or const.kind in ("float32", "float64", "timestamp")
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
        if not only_truncating_int_casts and pivot.meta.get("spark_numeric_values"):
            # Spark names a single aggregate by its bucket alone. Drop the
            # redundant aggregate alias on the DuckDB copy before lifting casts.
            if len(pivot.expressions) == 1 and isinstance(pivot.expressions[0], exp.Alias):
                pivot.set("expressions", [pivot.expressions[0].this])
            if truncate_int_casts is None:
                # No subsequent session-level truncation pass. Defer any cast
                # of a pivot aggregate to the column that owns its value.
                pivot.meta["spark_inline_integer_casts"] = True
            if pivot.meta.get("spark_arity_mismatch"):
                field.set("this", _pivot_binding_error("ASSIGNMENT_ARITY_MISMATCH", field.this))
                continue
            _pivot_sum_literals(pivot)
            _group_strict_pivot_cast(pivot)

    # Bind the full projection, including its original result types, but
    # evaluate an already invalid comparison independently of its rows.
    # DuckDB can remove even an uncorrelated scalar error above LIMIT 0
    # or AND FALSE. Use one validation row and no matches to the data.
    for failed in list(expression.find_all(exp.Select)):
        if not (failure := failed.meta.pop("spark_invalid_comparison", None)):
            continue
        failure, empty_range = failure
        limit = failed.args.get("limit")
        if not empty_range and limit and limit.expression == exp.Literal.number(0):
            continue
        # No input row can affect the validation. Keep the original
        # references until binding, without executing their expressions.
        schema = failed.copy().where(exp.false())
        check = (
            exp.select(exp.Column(this=exp.Star(), table=exp.to_identifier("_input")))
            .from_(exp.select("1").subquery("_validation"))
            .join(schema.subquery("_input"), join_type="LEFT", on=exp.false())
            .where(failure)
        )
        # The optimized select can be the root, with no parent to replace it.
        for arg in set(failed.args) | set(check.args):
            failed.set(arg, check.args.get(arg))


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
    for idx, val in enumerate(field.expressions):
        saved_const = (
            _saved_pivot_float_const(pivot, idx) if pivot.args.get("spark_pivot") else None
        )
        if isinstance(val, exp.PivotAlias):
            label = val.alias
            if not label:
                return None
            const = (
                saved_const
                if saved_const is not None
                else eval_pivot_constant(val.this, truncate_int_casts=truncate_int_casts)
            )
            val_expr = const.to_duckdb_expr() if const is not None else val.this
        else:
            const = (
                saved_const
                if saved_const is not None
                else eval_pivot_constant(val, truncate_int_casts=truncate_int_casts)
            )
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


_PIVOT_NON_DEC_FAMILIES: t.Tuple[str, ...] = (
    "null",
    "int",
    "narrow",
    "double",
    "float",
    "boolean",
    "timestamp",
    "other",
)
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
    with _clean_decimal_context(120):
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
        "narrow_targets",
        "dec_targets",
        "dbl_targets",
        "flt_targets",
        "other_targets",
        "bool_targets",
        "timestamp_targets",
        "dec_overflow_scales",
        "dec_min_int_digits_by_scale",
    )

    def __init__(
        self,
        consts: t.Sequence[_PivotConst],
        active_indices: t.List[int],
        slot_aliases: t.Dict[int, str],
        routes: t.List[_PivotBucketRoute],
        needs_key_typeof: bool,
        int_targets: t.List[t.Tuple[str, str]],
        narrow_targets: t.List[t.Tuple[str, str]],
        dec_targets: t.List[_DecTargetSpec],
        dbl_targets: t.List[t.Tuple[float, str]],
        flt_targets: t.List[t.Tuple[float, str]],
        other_targets: t.List[t.Tuple[str, str]],
        bool_targets: t.List[t.Tuple[str, str]],
        timestamp_targets: t.List[t.Tuple[int, str]],
        *,
        dec_overflow_scales: _ScaleRanges = (),
        dec_min_int_digits_by_scale: t.Sequence[t.Tuple[int, _ScaleRanges]] = (),
    ) -> None:
        self.consts = consts
        self.active_indices = active_indices
        self.slot_aliases = slot_aliases
        self.routes = routes
        self.needs_key_typeof = needs_key_typeof
        self.int_targets = int_targets
        self.narrow_targets = narrow_targets
        self.dec_targets = dec_targets
        self.dbl_targets = dbl_targets
        self.flt_targets = flt_targets
        self.other_targets = other_targets
        self.bool_targets = bool_targets
        self.timestamp_targets = timestamp_targets
        self.dec_overflow_scales = dec_overflow_scales
        self.dec_min_int_digits_by_scale = list(dec_min_int_digits_by_scale)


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
    if any(
        c.kind in ("decimal", "float32", "float64", "timestamp")
        or (
            c.kind == "null"
            and c.dtype is not None
            and c.dtype.this == exp.DataType.Type.TIMESTAMPTZ
        )
        for c in typed
    ):
        return True
    if {"int", "str"}.issubset(c.kind for c in typed):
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
    if family == "boolean":
        if const.kind in ("float32", "float64", "decimal", "int", "bool"):
            return "true" if const.value else "false"
        if const.kind == "str":
            token = const.value.strip().lower()
            if token in ("true", "t", "y", "yes", "1"):
                return "true"
            if token in ("false", "f", "n", "no", "0"):
                return "false"
        return None
    if family == "timestamp":
        # Widen a FLOAT before scaling seconds, then truncate toward zero.
        # Text instants use integer arithmetic even on the far side of 1970.
        if const.kind in ("str", "timestamp", "date"):
            try:
                instant = _pivot_timestamp(const.label)
            except _UnresolvedPivotTimestamp:
                return None
            return instant[1] if instant is not None else None
        if const.kind == "bool":
            return int(const.value)
        if const.kind in ("float32", "float64"):
            scaled = float(const.value) * 1_000_000
            if not math.isfinite(scaled):
                return None
            micros = int(scaled)
        elif const.kind == "int":
            micros = int(const.value) * 1_000_000
        elif const.kind == "decimal":
            with _clean_decimal_context(100):
                micros = int(const.value.scaleb(6))
        else:
            return None
        return micros if -(1 << 63) <= micros < (1 << 63) else None
    if family in ("int", "narrow"):
        iv: t.Optional[int] = None
        if const.kind in ("int", "bool"):
            iv = int(const.value)
        elif const.kind == "decimal":
            # Spark narrows DECIMAL through DOUBLE except for BIGINT.
            iv = int(float(const.value)) if family == "narrow" else int(const.value)
        elif const.kind in ("float32", "float64"):
            fv = float(const.value)
            if math.isfinite(fv):
                # Spark checks the truncated floating value against a widened
                # long bound. The rounded upper endpoint converts to LONG_MAX.
                # The narrower integer limits are exactly representable in DOUBLE.
                hi = _PIVOT_INT_BOUNDS[exp.DataType.Type.BIGINT][1]
                iv = min(int(fv), hi) if fv <= float(hi) else int(fv)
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


def _build_pivot_key_norm_plan(
    consts: t.Sequence[_PivotConst],
) -> _PivotKeyNormPlan:
    n = len(consts)
    coerced = {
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

    # Decimal conversion widens FLOAT to DOUBLE before taking its decimal spelling.
    decimals = [_const_spark_bigdecimal(c) for c in consts]
    dec_scales = range(_SPARK_MAX_DEC_PRECISION + 1)
    coerced_dec: t.List[t.List[t.Optional[str]]] = []
    reps_dec: t.List[t.List[t.Optional[int]]] = []
    overflow_scales: t.List[int] = []
    min_int_digits_scales: t.Dict[int, t.List[int]] = {}
    for scale in dec_scales:
        vals_s = [_round_decimal_for_scale(d, scale) if d is not None else None for d in decimals]
        scale_overflow = any(d is not None and v is None for d, v in zip(decimals, vals_s))
        req_int_digits = max((_canon_int_digits(v) for v in vals_s if v is not None), default=0)
        if scale_overflow:
            overflow_scales.append(scale)
            coerced_dec.append([None] * n)
            reps_dec.append([None] * n)
            continue
        if req_int_digits > 0:
            min_int_digits_scales.setdefault(req_int_digits, []).append(scale)
        coerced_dec.append(vals_s)
        first_s: t.Dict[str, int] = {}
        reps_s: t.List[t.Optional[int]] = []
        for i, val in enumerate(vals_s):
            if val is None:
                reps_s.append(None)
            else:
                reps_s.append(first_s.setdefault(val, i))
        reps_dec.append(reps_s)

    active_set: t.Set[int] = {
        i
        for i in range(n)
        if any(reps[fam][i] == i for fam in _PIVOT_NON_DEC_FAMILIES)
        or any(reps_dec[scale][i] == i for scale in dec_scales)
    }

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
            active_set.add(rep_idx)
            routes.append(_PivotBucketRoute(rep_idx, []))
            continue
        needs_key_typeof = True
        other_rep = reps["other"][i]
        default_rep: int = other_rep if other_rep is not None else i
        active_set.add(default_rep)
        by_target_fams: t.Dict[int, t.List[str]] = {}
        for fam in ("int", "narrow", "double", "float", "boolean", "timestamp"):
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

    active_indices = sorted(active_set)
    slot_aliases = {orig_i: f"_v{k}" for k, orig_i in enumerate(active_indices)}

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

    dec_min_int_digits_by_scale = [
        (req_d, _compress_int_ranges(sc_list))
        for req_d, sc_list in sorted(min_int_digits_scales.items())
    ]
    return _PivotKeyNormPlan(
        consts=consts,
        active_indices=active_indices,
        slot_aliases=slot_aliases,
        routes=routes,
        needs_key_typeof=needs_key_typeof,
        int_targets=_collect_targets("int"),
        narrow_targets=_collect_targets("narrow"),
        dec_targets=dec_targets,
        dbl_targets=_collect_targets("double"),
        flt_targets=_collect_targets("float"),
        other_targets=_collect_targets("other"),
        bool_targets=_collect_targets("boolean"),
        timestamp_targets=_collect_targets("timestamp"),
        dec_overflow_scales=_compress_int_ranges(overflow_scales),
        dec_min_int_digits_by_scale=dec_min_int_digits_by_scale,
    )


def _decimal_precision_expr(typeof_expr: exp.Expr) -> exp.Expr:
    after_paren = exp.Anonymous(
        this="SPLIT_PART",
        expressions=[typeof_expr.copy(), exp.Literal.string("("), exp.Literal.number(2)],
    )
    prec_text = exp.Anonymous(
        this="SPLIT_PART",
        expressions=[after_paren, exp.Literal.string(","), exp.Literal.number(1)],
    )
    return exp.TryCast(this=prec_text, to=exp.DataType.build("INTEGER"), safe=True, truncates=0)


def _decimal_scale_expr(typeof_expr: exp.Expr) -> exp.Expr:
    after_comma = exp.Anonymous(
        this="SPLIT_PART",
        expressions=[typeof_expr.copy(), exp.Literal.string(","), exp.Literal.number(2)],
    )
    scale_text = exp.Anonymous(
        this="SPLIT_PART",
        expressions=[after_comma, exp.Literal.string(")"), exp.Literal.number(1)],
    )
    return exp.TryCast(this=scale_text, to=exp.DataType.build("INTEGER"), safe=True, truncates=0)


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
    if "int" in families or "narrow" in families:
        narrow = ("TINYINT", "SMALLINT", "INTEGER")
        names = [
            name
            for name in _DUCKDB_EXACT_INT_TYPEOF_NAMES
            if ("narrow" if name in narrow else "int") in families
        ]
        preds.append(kt_expr.copy().isin(*names))
    if "decimal" in families:
        preds.append(exp.Like(this=kt_expr.copy(), expression=exp.Literal.string("DECIMAL(%")))
    elif dec_scale_ranges:
        preds.append(
            exp.and_(
                exp.Like(this=kt_expr.copy(), expression=exp.Literal.string("DECIMAL(%")),
                _scale_ranges_pred(_decimal_scale_expr(kt_expr), dec_scale_ranges),
            )
        )
    if "boolean" in families:
        preds.append(kt_expr.copy().eq(exp.Literal.string("BOOLEAN")))
    if "timestamp" in families:
        preds.append(exp.Like(this=kt_expr.copy(), expression=exp.Literal.string("TIMESTAMP%")))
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
    text = repr(abs(fv))
    lit: exp.Expr = exp.Neg(this=exp.Literal.number(text)) if fv < 0 else exp.Literal.number(text)
    return exp.cast(lit, exp.DataType.Type.DOUBLE)


def _validate_pivot_types(
    key_type: exp.Expr, plan: _PivotKeyNormPlan, result: exp.Expr
) -> exp.Expr:
    """Reject impossible labels at DuckDB bind time, including under LIMIT 0.

    STRUCT_EXTRACT requires a constant field name at bind time. TYPEOF of a column
    folds there without reading the column. Use a one-field struct as an identity
    for valid types, and report the Spark condition as the missing field otherwise.
    This shares the original binding, even for volatile table functions.
    """
    check = exp.case()
    if plan.dec_overflow_scales or plan.dec_min_int_digits_by_scale:
        scale = _decimal_scale_expr(key_type)
        capacity = exp.Sub(this=_decimal_precision_expr(key_type), expression=scale.copy())
        conditions = []
        if plan.dec_overflow_scales:
            conditions.append(_scale_ranges_pred(scale, plan.dec_overflow_scales))
        for digits, ranges in plan.dec_min_int_digits_by_scale:
            conditions.append(
                exp.and_(
                    _scale_ranges_pred(scale, ranges),
                    exp.LT(this=capacity.copy(), expression=exp.Literal.number(digits)),
                )
            )
        check = check.when(
            exp.and_(_typeof_family_pred(key_type, ("decimal",)), exp.or_(*conditions)),
            exp.Literal.string("NUMERIC_VALUE_OUT_OF_RANGE"),
        )
    numeric = [c for c in plan.consts if c.kind in ("int", "decimal", "float32", "float64")]
    if numeric:
        # Numeric labels can be coerced only to these families. A textual
        # rendering of e.g. a DATE or BLOB is not a valid fallback.
        supported = exp.or_(
            key_type.copy().eq(exp.Literal.string("VARCHAR")),
            _typeof_family_pred(
                key_type, ("decimal", "boolean", "timestamp", "int", "narrow", "float", "double")
            ),
        )
        check = check.when(
            exp.not_(supported),
            exp.Literal.string("PIVOT_VALUE_DATA_TYPE_MISMATCH"),
        )
    # The same text may identify a real timestamp bucket, yet be an
    # invalid numeric label. Validate against the bound key family only.
    non_decimal = [
        c.value.strip()
        for c in plan.consts
        if c.kind == "str" and not _PIVOT_DEC_STR_RE.fullmatch(c.value.strip())
    ]
    if non_decimal:
        families = ["decimal"]
        if any(
            token.lower() not in _PIVOT_NONFINITE_STRS
            and not _PIVOT_FLOAT_SUFFIX_RE.fullmatch(token)
            and not token.lower().lstrip("+-").startswith("0x")
            for token in non_decimal
        ):
            families.extend(("float", "double"))
        check = check.when(
            _typeof_family_pred(key_type, families), exp.Literal.string("CAST_INVALID_INPUT")
        )
    invalid = []
    unsafe = []
    for tpe, name in zip(_PIVOT_SIGNED_INT_ORDER, ("TINYINT", "SMALLINT", "INTEGER", "BIGINT")):
        lo, hi = _PIVOT_INT_BOUNDS[tpe]
        family = "narrow" if tpe in _PIVOT_THROUGH_DOUBLE else "int"
        for const in plan.consts:
            if const.kind in ("null", "bool", "date", "timestamp"):
                continue
            target = _coerce_const_for_family(const, family)
            if target is None or not lo <= int(target) <= hi:
                (invalid if const.kind == "str" else unsafe).append(name)
                break
    if invalid:
        check = check.when(key_type.copy().isin(*invalid), exp.Literal.string("CAST_INVALID_INPUT"))
    if unsafe:
        check = check.when(key_type.copy().isin(*unsafe), exp.Literal.string("CAST_OVERFLOW"))
    if any(c.kind == "str" and _coerce_const_for_family(c, "boolean") is None for c in plan.consts):
        check = check.when(
            _typeof_family_pred(key_type, ("boolean",)), exp.Literal.string("CAST_INVALID_INPUT")
        )
    for const in plan.consts:
        if const.kind != "null" and _coerce_const_for_family(const, "timestamp") is None:
            reason = "CAST_OVERFLOW"
            if const.kind == "str":
                try:
                    _pivot_timestamp(const.label)
                    reason = "CAST_INVALID_INPUT"
                except _UnresolvedPivotTimestamp:
                    reason = "Unsupported Spark PIVOT timestamp label"
            check = check.when(
                _typeof_family_pred(key_type, ("timestamp",)),
                exp.Literal.string(reason),
            )
            break
    if not check.args.get("ifs"):
        return result
    return exp.Anonymous(
        this="STRUCT_EXTRACT",
        expressions=[
            exp.Struct(
                expressions=[exp.PropertyEQ(this=exp.to_identifier("valid"), expression=result)]
            ),
            check.else_(exp.Literal.string("valid")),
        ],
    )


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

    def integer_slots(targets: t.Sequence[t.Tuple[str, str]]) -> exp.Expr:
        if not targets:
            return no_match.copy()
        return exp.Case(
            this=cast_str.copy(),
            ifs=[
                exp.If(this=exp.Literal.string(iv), true=exp.Literal.string(slot))
                for iv, slot in targets
            ],
            default=no_match.copy(),
        )

    int_branch = integer_slots(plan.int_targets)
    if plan.narrow_targets != plan.int_targets:
        int_branch = exp.If(
            this=_typeof_family_pred(typeof_k, ("narrow",)),
            true=integer_slots(plan.narrow_targets),
            false=int_branch,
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
    dec_match_expr: exp.Expr = (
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
    boolean_branch: exp.Expr = no_match.copy()
    if plan.bool_targets:
        boolean_branch = exp.Case(
            this=cast_str.copy(),
            ifs=[
                exp.If(this=exp.Literal.string(val), true=exp.Literal.string(slot))
                for val, slot in plan.bool_targets
            ],
            default=no_match.copy(),
        )
    timestamp_branch: exp.Expr = no_match.copy()
    if plan.timestamp_targets:
        as_timestamp = exp.TryCast(
            this=key_col.copy(), to=exp.DataType.build("TIMESTAMP"), safe=True
        )
        timestamp_branch = exp.Case(
            this=exp.Anonymous(this="EPOCH_US", expressions=[as_timestamp]),
            ifs=[
                exp.If(this=exp.Literal.number(val), true=exp.Literal.string(slot))
                for val, slot in plan.timestamp_targets
            ],
            default=no_match.copy(),
        )
    result = (
        exp.case()
        .when(key_col.copy().is_(exp.null()), exp.null())
        .when(_typeof_family_pred(typeof_k, ("boolean",)), boolean_branch)
        .when(_typeof_family_pred(typeof_k, ("timestamp",)), timestamp_branch)
        .when(_typeof_family_pred(typeof_k, ("int", "narrow")), int_branch)
        .when(_typeof_family_pred(typeof_k, ("decimal",)), dec_match_expr)
        .when(_typeof_family_pred(typeof_k, ("double",)), dbl_branch)
        .when(_typeof_family_pred(typeof_k, ("float",)), flt_branch)
        .else_(other_branch)
    )
    return _validate_pivot_types(typeof_k, plan, result)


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

    if needs_key_norm and pivot.meta.get("spark_inline_integer_casts"):
        # TRY_CASTs and sibling aggregates can still be inside the native PIVOT.
        # Only replace references to their own slots in the output projection.
        slot_casts: t.Dict[str, exp.Expr] = {}
        for index, agg in enumerate(list(inner_aggs_full)):
            if (
                isinstance(agg, exp.Cast)
                and agg.to.this in _PIVOT_SIGNED_INT_ORDER
                and agg.this.find(exp.Max, exp.Min, exp.Sum, exp.Avg) is not None
            ):
                # A nonnumeric sibling uses conditional aggregation. DuckDB
                # needs one aggregate per slot, and the cast must apply only
                # to the arithmetic of the selected slots.
                operand = agg.this
                parts = _top_level_aggregates(operand)
                separate = (
                    len(parts) > 1
                    and isinstance(operand, (exp.Add, exp.Sub, exp.Mul))
                    and all(isinstance(part, (exp.Max, exp.Min, exp.Sum)) for part in parts)
                    and not operand.find(exp.Filter, exp.Query, exp.Window)
                )
                inner_aggs_full[index] = parts[0].copy() if separate else operand.copy()
                aliases = [agg_aliases[index]]
                if separate:
                    for part in parts[1:]:
                        aliases.append(f"_p{len(inner_aggs_full)}")
                        agg_aliases.append(aliases[-1])
                        inner_aggs_full.append(part.copy())
                for bucket in bucket_aliases:
                    key = f"{bucket}_{aliases[0]}"
                    value: exp.Expr = exp.column(key, quoted=True)
                    if separate:
                        value = operand.copy()
                        for part, alias in zip(_top_level_aggregates(value), aliases):
                            part.replace(exp.column(f"{bucket}_{alias}", quoted=True))
                    slot_casts[key] = _pivot_integer_result(agg, value)
        if slot_casts:

            def convert_slot(node: exp.Expr) -> exp.Expr:
                if isinstance(node, exp.Column) and node.name in slot_casts:
                    return slot_casts[node.name].copy()
                return node

            post_specs = [(expr.transform(convert_slot), name) for expr, name in post_specs]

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

    def output_identifier(name: str) -> exp.Identifier:
        identifier = exp.to_identifier(name, quoted=True)
        if needs_key_norm:
            identifier.meta["case_sensitive"] = True
        return identifier

    if pivot.meta.get("spark_positional"):
        post_specs = list(_positional_pivot_outputs(pivot, post_specs))
    middle_select = exp.select(
        exp.Star(except_=internal_cols),
        *[exp.alias_(expr, output_identifier(pub_name)) for expr, pub_name in post_specs],
    ).from_(pivoted_subquery)

    unwrap_regex = f"^(?s:{re.escape(group_prefix)}(.*)|(.+))$"
    replacement = "\\1\\2"
    if info := pivot.meta.get("spark_positional"):
        # A late-bound grouping name can start with the private prefix.
        # Escape it while the group marker still distinguishes it from a
        # bucket. The result projection removes exactly one copy.
        prefix = re.escape(info[0])
        unwrap_regex = rf"^(?is:{re.escape(group_prefix)}({prefix})?(.*)|(.+))$"
        replacement = "\\1\\1\\2\\3"
    outer_select = exp.select(
        exp.alias_(
            exp.Anonymous(this="COLUMNS", expressions=[exp.Literal.string(unwrap_regex)]),
            exp.to_identifier(replacement, quoted=True),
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
