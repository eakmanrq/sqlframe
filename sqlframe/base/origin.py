"""Changes the queries of a DataFrame so that `orderBy` can read other columns than the ones they return."""

from __future__ import annotations

import typing as t
from collections import Counter, defaultdict

from sqlglot import expressions as exp
from sqlglot.optimizer.merge_subqueries import merge_subqueries as merge_subqueries_func
from sqlglot.optimizer.scope import Scope, traverse_scope


def is_aggregate(expression: exp.Expr) -> bool:
    """Whether an expression is an aggregate function of a GROUP BY. SQLGlot doesn't know all of them."""
    # IGNORE NULLS and FILTER, for example, are around the function
    modifiers = (exp.Filter, exp.IgnoreNulls, exp.RespectNulls, exp.WithinGroup)
    function = expression
    while isinstance(function, modifiers):
        function = function.this
    while isinstance(expression.parent, modifiers):
        expression = expression.parent
    is_window_function = isinstance(expression.parent, exp.Window) and expression.arg_key == "this"
    return isinstance(function, (exp.AggFunc, exp.Anonymous)) and not is_window_function


def get_output_name(select: exp.Expr) -> exp.Identifier:
    """The name of a column that a query returns, as the query writes it"""
    name = select.args.get("alias") if isinstance(select, exp.Alias) else select.this
    return name if isinstance(name, exp.Identifier) else exp.to_identifier(select.alias_or_name)


def add_hidden_columns(
    with_expression: exp.With, hidden_columns: t.Mapping[str, t.Mapping[str, exp.Expr]]
) -> None:
    """Add columns to the CTEs with these names, without changing their rows"""
    ctes: t.List[exp.CTE] = []
    for cte in with_expression.expressions:
        columns = hidden_columns.get(cte.alias_or_name)
        if columns:
            # Other DataFrames can share this CTE
            cte = cte.copy()
            query = cte.this.unnest()
            for name, column in columns.items():
                query.append("expressions", exp.alias_(column, name))
            query.meta["repeats_columns"] = True
        ctes.append(cte)
    with_expression.set("expressions", ctes)


def _is_limited(query: exp.Query) -> bool:
    return bool(query.args.get("limit") or query.args.get("offset"))


def merge_subqueries(expression: exp.Expr, *args: t.Any, **kwargs: t.Any) -> exp.Expr:
    """
    SQLGlot's rule with this name, but a column that `orderBy` reads in addition keeps its value.

    To merge a CTE, SQLGlot copies the code of a column to every place that reads it. A function can
    return another value in each of them, and then the order doesn't fit the rows. A constant in an
    ORDER BY can be the position of another column. SQLGlot only knows some of these cases, so this
    keeps every CTE that has a function or a constant for the column.
    """
    # The names of the columns that are read more than once, by the ID of their query
    repeated_names: t.DefaultDict[int, t.Set[str]] = defaultdict(set)
    offsets: t.List[exp.Offset] = []
    # In this order, every query comes before the ones that it reads
    for scope in reversed(traverse_scope(expression)):
        query = scope.expression
        if not isinstance(query, exp.Select):
            continue
        columns: t.List[exp.Column] = []
        if query.meta.get("repeats_columns"):
            counts = Counter((column.table, column.name) for column in scope.columns)
            columns = [x for x in scope.columns if counts[(x.table, x.name)] > 1]
        names = repeated_names[id(query)]
        selects = [select for select in query.selects if select.alias_or_name in names]
        functions = [x for select in selects for x in select.find_all(exp.Func)]
        has_constant = any(not select.find(exp.Column) for select in selects)
        # `createDataFrame` has a cast for every column
        if not has_constant and all(isinstance(function, exp.Cast) for function in functions):
            columns += [x for select in selects for x in select.find_all(exp.Column)]
        elif not _is_limited(query):
            # SQLGlot doesn't merge a query with an offset, and this one has no effect
            offsets.append(exp.Offset(expression=exp.Literal.number(0)))
            query.set("offset", offsets[-1])
        for column in columns:
            source = scope.sources.get(column.table)
            if isinstance(source, Scope):
                repeated_names[id(source.expression)].add(column.name)
    expression = merge_subqueries_func(expression, *args, **kwargs)
    for offset in offsets:
        offset.pop()
    return expression
