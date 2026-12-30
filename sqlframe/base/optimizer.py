"""
SQLGlot's optimizer for queries with a new kind of sort, which must return the same rows as `collect()`.

`orderBy` takes functions, lists and columns of earlier DataFrames. It rejected them before, or it read the
wrong column. So nobody has an optimized query with such a sort yet, and it can't get one that is wrong.
Every other query still gets the same SQL as without this module.
"""

from __future__ import annotations

import inspect
import typing as t
from collections import Counter, defaultdict

import sqlglot
from sqlglot import expressions as exp
from sqlglot.dialects import Spark
from sqlglot.optimizer import optimize as optimize_func
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.canonicalize import canonicalize
from sqlglot.optimizer.eliminate_ctes import eliminate_ctes
from sqlglot.optimizer.merge_subqueries import merge_subqueries as merge_subqueries_func
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.qualify_columns import quote_identifiers
from sqlglot.optimizer.scope import Scope, find_all_in_scope, traverse_scope

if t.TYPE_CHECKING:
    from sqlglot.dialects.dialect import Dialect
    from sqlglot.schema import Schema

# Each call of these functions can return another value, but SQLGlot calls them again for a filter. It knows
# others like `rand()`, and it never repeats a function that it doesn't know.
RANDOM_FUNCTIONS = tuple(
    getattr(exp, name)
    for name in (
        "Encrypt",
        "EncryptRaw",
        "NextValueFor",
        "Normal",
        "Randstr",
        "Seq1",
        "Seq2",
        "Seq4",
        "Seq8",
        "Shuffle",
        "Uniform",
        "Zipf",
    )
    if hasattr(exp, name)
)

# Functions that return multiple rows per input row; older SQLGlot versions can merge a CTE with them
SET_RETURNING_FUNCTIONS = tuple(
    getattr(exp, name)
    for name in ("UDTF", "ExplodeOuter", "ExplodingGenerateSeries", "Inline", "Stack")
    if hasattr(exp, name)
)

# These only find the columns and merge CTEs. The other rules move filters, drop columns and joins, and
# rewrite conditions. Until version 30.35, each of them had bugs that return other rows or values. For
# example, a filter moved below a `limit()` or into an outer join, or it called `rand()` a second time.
SAFE_RULES = (
    qualify,
    merge_subqueries_func,
    eliminate_ctes,
    quote_identifiers,
    annotate_types,
    canonicalize,
)


def _sqlglot_version() -> t.Tuple[int, ...]:
    """Numeric prefix of the installed SQLGlot version, e.g. `(30, 22, 0)`."""
    parts: t.List[int] = []
    for part in str(getattr(sqlglot, "__version__", "")).split("."):
        if not part.isdigit():
            break
        parts.append(int(part))
    return tuple(parts)


def optimize(
    expression: exp.Expr,
    dialect: Dialect,
    engine: Dialect,
    schema: Schema,
    rules: t.Sequence[t.Callable[..., exp.Expr]],
    **kwargs: t.Any,
) -> exp.Expr:
    """Like SQLGlot's function, but the rows of a new kind of sort stay the same"""
    has_new_sort = any(
        node.meta.get("is_changed") for node in expression.find_all(exp.Order, exp.Query)
    )
    if not has_new_sort:
        return optimize_func(expression, dialect=dialect, schema=schema, rules=rules, **kwargs)

    version = _sqlglot_version()
    needs_safe_rules = version < (30, 36) or bool(expression.find(*RANDOM_FUNCTIONS))
    if needs_safe_rules:
        rules = [rule for rule in rules if rule in SAFE_RULES]
        if version < (30, 22):
            expression = _qualify_inputs(expression, dialect, schema)
        if version < (30, 25):
            _add_parentheses(expression)

    def merge(expression: exp.Expr, *args: t.Any, **kwargs: t.Any) -> exp.Expr:
        return merge_subqueries(expression, is_careful=needs_safe_rules)

    rules = [merge if rule is merge_subqueries_func else rule for rule in rules]
    expression = optimize_func(expression, dialect=dialect, schema=schema, rules=rules, **kwargs)
    if needs_safe_rules:
        _remove_parentheses(expression)
    if isinstance(engine, Spark):
        _sort_unions_by_name(expression)
    return expression


def _qualify_inputs(expression: exp.Expr, dialect: Dialect, schema: Schema) -> exp.Expr:
    """
    Add the table to every column that comes from one.

    In `SELECT b AS a, a AS b`, the second `a` is a column of the table. An earlier output of the query only
    has priority if there's no such column, but SQLGlot before version 30.22 always takes the output.
    """
    kwargs: t.Dict[str, t.Any] = {}
    if "infer_schema" in inspect.signature(qualify).parameters:
        kwargs["infer_schema"] = True
    return qualify(
        expression,
        dialect=dialect,
        schema=schema,
        expand_alias_refs=False,
        validate_qualify_columns=False,
        quote_identifiers=False,
        identify=False,
        **kwargs,
    )


def _add_parentheses(expression: exp.Expr) -> None:
    """Before version 30.25, SQLGlot can turn `CAST(a + 1 AS INT) * 2` into `a + 1 * 2`"""
    for cast in list(expression.find_all(exp.Cast)):
        value = cast.this
        if isinstance(value, (exp.Binary, exp.Unary, exp.Predicate)) and value is value.unnest():
            cast.set("this", exp.paren(value, copy=False))


def _remove_parentheses(expression: exp.Expr) -> None:
    """Without the rule that simplifies expressions, a whole output or key can be in parentheses"""
    for paren in list(expression.find_all(exp.Paren)):
        if isinstance(paren.parent, (exp.Alias, exp.Ordered)):
            paren.replace(paren.this)


def _sort_unions_by_name(expression: exp.Expr) -> None:
    """
    Sort the rows of a union by the name of an output, if that is the same column.

    Spark 4.3 can't run `SELECT u.id AS id FROM u ORDER BY u.id` if both sides of the UNION ALL in `u` read
    the same CTE.
    """
    unions = {
        cte.alias
        for cte in expression.find_all(exp.CTE)
        if isinstance(cte.this.unnest(), exp.SetOperation)
    }
    for select in expression.find_all(exp.Select):
        source = select.args["from_"].this if select.args.get("from_") else None
        order = select.args.get("order")
        if not source or not order or select.args.get("joins"):
            continue
        if source.name not in unions and not isinstance(source.unnest(), exp.SetOperation):
            continue
        source_alias = source.alias_or_name
        counts = Counter(name.lower() for name in select.named_selects)
        names = {
            output.alias
            for output in select.selects
            if isinstance(output, exp.Alias)
            and isinstance(output.this, exp.Column)
            and output.this.table == source_alias
            and output.this.name == output.alias
        }
        for column in list(find_all_in_scope(order, exp.Column)):
            if (
                column.table == source_alias
                and column.name in names
                and counts[column.name.lower()] == 1
            ):
                column.set("table", None)


def _is_plain(select: exp.Expr) -> bool:
    """Whether a query returns a column as it is. `createDataFrame` has a cast for every column."""
    while isinstance(select, (exp.Alias, exp.Cast, exp.Paren)):
        select = select.this
    return isinstance(select, exp.Column)


def _find_unmergeable_queries(scopes: t.Collection[Scope]) -> t.Iterator[exp.Query]:
    """
    The queries that have to stay in a CTE, so that the names in every ORDER BY keep their meaning.

    SQLGlot moves an `ORDER BY a` as it is into the query that reads this one, but that one may not return
    `a`, or another column as `a`. In an expression, some engines look for `a` in the source first, so the
    source has to return it.
    """
    if not any(scope.expression.meta.get("repeats_columns") for scope in scopes):
        return
    # The names of the outputs that a query sorts by, by its ID
    order_names: t.Dict[int, t.Set[str]] = {}
    # In this order, every query comes after the ones that it reads
    for scope in scopes:
        query = scope.expression
        if not isinstance(query, exp.Select):
            continue
        sources = [
            source.expression
            for _, source in scope.selected_sources.values()
            if isinstance(source, Scope)
        ]
        order = query.args.get("order")
        if order:
            columns = [column for column in order.find_all(exp.Column) if not column.table]
            order_names[id(query)] = {column.name for column in columns}
            if any(not isinstance(column.parent, exp.Ordered) for column in columns):
                yield from sources
        # SQLGlot only moves an ORDER BY if nothing in the query can change the rows
        if (
            len(scope.selected_sources) != 1
            or any(query.args.get(key) for key in ("order", "group", "distinct", "having"))
            or any(select.find(exp.AggFunc) for select in query.selects)
        ):
            continue
        kept_names = {
            name
            for name, select in zip(query.named_selects, query.selects)
            if isinstance(select.unalias(), exp.Column) and select.unalias().name == name
        }
        for source in sources:
            names = order_names.get(id(source), set())
            if names <= kept_names:
                order_names[id(query)] = names
            else:
                yield source


def merge_subqueries(expression: exp.Expr, is_careful: bool) -> exp.Expr:
    """
    SQLGlot's rule with this name, but a column that `orderBy` reads in addition keeps its value.

    To merge a CTE, SQLGlot copies the code of a column to every place that reads it. A function can
    return another value in each of them, and then the order or the DISTINCT doesn't fit the rows. A
    constant in an ORDER BY can be the position of another column. SQLGlot only knows some of these
    cases, so this keeps every CTE that has a function or a constant for the column.

    Older versions also lose parentheses around the code, or the NULL that an outer join returns for it. If
    this is careful, it only merges computed columns that a query returns or sorts by once and as they are.
    """
    # The names of the columns that are read more than once, by the ID of their query
    repeated_names: t.DefaultDict[int, t.Set[str]] = defaultdict(set)
    # Columns used directly as an ORDER BY key (inlining a constant there turns it into a position)
    ordered_names: t.DefaultDict[int, t.Set[str]] = defaultdict(set)
    offsets: t.List[exp.Offset] = []

    def keep(query: exp.Query) -> None:
        if not (query.args.get("limit") or query.args.get("offset")):
            # SQLGlot doesn't merge a query with an offset, and this one has no effect
            offsets.append(exp.Offset(expression=exp.Literal.number(0)))
            query.set("offset", offsets[-1])

    scopes = traverse_scope(expression)
    # In this order, every query comes before the ones that it reads
    for scope in reversed(scopes):
        query = scope.expression
        if not isinstance(query, exp.Select):
            continue
        columns: t.List[exp.Column] = []
        if is_careful or query.meta.get("repeats_columns"):
            counts = Counter((column.table, column.name) for column in scope.columns)
            columns = [x for x in scope.columns if counts[(x.table, x.name)] > 1]
        if is_careful:
            has_join_or_udtf = bool(query.args.get("joins") or query.args.get("laterals")) or any(
                select.find(*SET_RETURNING_FUNCTIONS) for select in query.selects
            )
            columns += [
                column
                for column in scope.columns
                if has_join_or_udtf or not isinstance(column.parent, (exp.Alias, exp.Ordered))
            ]
            for column in scope.columns:
                if isinstance(column.parent, exp.Ordered):
                    source = scope.sources.get(column.table)
                    if isinstance(source, Scope):
                        ordered_names[id(source.expression)].add(column.name)
        names = repeated_names[id(query)]
        selects = [select for select in query.selects if select.alias_or_name in names]
        functions = [x for select in selects for x in select.find_all(exp.Func)]
        constant_names = names | ordered_names[id(query)]
        has_constant = any(
            not select.find(exp.Column)
            for select in query.selects
            if select.alias_or_name in constant_names
        )
        has_unmergeable = is_careful and (
            query.is_star
            or any(select.find(exp.Window, *SET_RETURNING_FUNCTIONS) for select in query.selects)
        )
        if (
            has_unmergeable
            or has_constant
            or not all(isinstance(function, exp.Cast) for function in functions)
            or (is_careful and not all(map(_is_plain, selects)))
        ):
            keep(query)
        else:
            columns += [x for select in selects for x in select.find_all(exp.Column)]
            for select in query.selects:
                if select.alias_or_name in ordered_names[id(query)]:
                    for column in select.find_all(exp.Column):
                        source = scope.sources.get(column.table)
                        if isinstance(source, Scope):
                            ordered_names[id(source.expression)].add(column.name)
        for column in columns:
            source = scope.sources.get(column.table)
            if isinstance(source, Scope):
                repeated_names[id(source.expression)].add(column.name)
    for query in list(_find_unmergeable_queries(scopes)):
        keep(query)
    expression = merge_subqueries_func(expression)
    for offset in offsets:
        offset.pop()
    return expression
