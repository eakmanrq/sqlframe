"""
Finds a column of an earlier DataFrame in a later one, which can use its name for another column.

Like in Spark, a column gets an ID from the query that computes it. The queries that read the column keep
its ID, whatever they name it.
"""

from __future__ import annotations

import typing as t
from collections import Counter, defaultdict
from uuid import uuid4

from sqlglot import expressions as exp
from sqlglot.helper import find_new_name
from sqlglot.optimizer.merge_subqueries import merge_subqueries as merge_subqueries_func
from sqlglot.optimizer.scope import Scope, traverse_scope

from sqlframe.base.normalize import get_cte_names_from_from_clause
from sqlframe.base.util import get_names

if t.TYPE_CHECKING:
    from sqlglot.dialects.dialect import Dialect

# The ID of the query and the position of the column in it, or its name after `SELECT *`.
# If both sides of a join have the same column, the right one has the ID of the join and `(former ID,)`.
# The key of a full join, `COALESCE(l.id, r.id)`, has no query but the IDs of both columns.
ColumnId = t.Tuple[str, t.Union[int, str, t.Tuple[t.Any, ...]]]


def set_new_id(node: exp.Expr) -> None:
    """
    Identify the columns that a query computes or that a join adds, or a single column of a query.

    Every copy of the node keeps this ID.
    """
    node.meta["id"] = str(uuid4())


def get_query_ids(column_id: ColumnId) -> t.Iterator[str]:
    """The IDs of the queries that compute a column"""
    query_id, column = column_id
    if not isinstance(column, tuple):
        yield query_id
        return
    for input_id in column:
        yield from get_query_ids(input_id)


class Origin:
    """The DataFrame that a column like `df.a` comes from"""

    def __init__(self, query: exp.Query, parts: t.Sequence[exp.Expr]):
        self.query = query
        # The name of the column in it, and the fields of a struct
        self.parts = parts

    def __deepcopy__(self, memo: t.Any) -> Origin:
        # SQLGlot copies this with every copy of the column, but the query can be large
        return self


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
            if query.args.get("distinct"):
                ctes.extend(_replace_distinct(cte, len(columns), with_expression))
        ctes.append(cte)
    with_expression.set("expressions", ctes)


def _replace_distinct(
    cte: exp.CTE, hidden_count: int, with_expression: exp.With
) -> t.List[exp.CTE]:
    """
    Replace the DISTINCT of a CTE, so that it ignores the last columns, which are hidden.

    Rows that only differ in these columns become one row. Like in Spark, it has all of its hidden values
    from the same one of them. For this, the CTE reads two new ones, which this returns: the rows, and the
    rows with a number.
    """
    query = t.cast(exp.Select, cte.this.unnest())
    names = [get_output_name(select) for select in query.selects]
    number = find_new_name({name.name.lower() for name in names}, "__row_number__")
    cte_names = {cte.alias_or_name for cte in with_expression.expressions}
    rows_name, numbers_name = (
        find_new_name(cte_names, f"{cte.alias_or_name}_{suffix}") for suffix in ("rows", "numbers")
    )
    rows, numbers = (
        [exp.column(name, table=table) for name in names] for table in (rows_name, numbers_name)
    )
    visible_rows = rows[:-hidden_count]
    window = exp.Window(
        this=exp.RowNumber(),
        partition_by=visible_rows,
        # This doesn't choose a row, but Spark and Snowflake need an order
        order=exp.Order(expressions=[column.copy() for column in visible_rows]),
    )
    numbers_query = exp.select(*rows, exp.alias_(window, number)).from_(exp.table_(rows_name))
    numbers_query.meta["repeats_columns"] = True
    result = exp.select(*numbers).from_(exp.table_(numbers_name))
    result = result.where(exp.column(number, table=numbers_name).eq(1))

    query.set("distinct", None)
    is_limited = _is_limited(query)
    tables = get_cte_names_from_from_clause(query)
    for key in ("order", "limit", "offset"):
        modifier = query.args.get(key)
        query.set(key, None)
        # The limit is for the rows of the result. Without one, their order doesn't matter here.
        if modifier and is_limited:
            for column in modifier.find_all(exp.Column):
                table, *fields = column.parts
                if fields and table.name in tables:
                    table.replace(exp.to_identifier(numbers_name))
            result.set(key, modifier)

    # `query` still computes the columns, so it keeps its ID
    set_new_id(numbers_query)
    set_new_id(result)
    cte.set("this", result)
    ids = {key: cte.args[key] for key in ("branch_id", "sequence_id") if key in cte.args}
    return [
        exp.CTE(this=select, alias=exp.TableAlias(this=exp.to_identifier(name)), **ids)
        for name, select in ((rows_name, query), (numbers_name, numbers_query))
    ]


def _is_limited(query: exp.Query) -> bool:
    return bool(query.args.get("limit") or query.args.get("offset"))


def _find_unmergeable_queries(scopes: t.Collection[Scope]) -> t.Iterator[exp.Query]:
    """
    The queries that have to stay in a CTE, so that the names in every ORDER BY keep their meaning.

    SQLGlot moves an `ORDER BY a` as it is into the query that reads this one, but that one may not return
    `a`, or another column as `a`. In an expression, some engines look for `a` in the source first, so the
    source has to return it. SQL without a changed sort stays the same.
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


def merge_subqueries(expression: exp.Expr, *args: t.Any, **kwargs: t.Any) -> exp.Expr:
    """
    SQLGlot's rule with this name, but a column that `orderBy` reads in addition keeps its value.

    To merge a CTE, SQLGlot copies the code of a column to every place that reads it. A function can
    return another value in each of them, and then the order or the DISTINCT doesn't fit the rows. A
    constant in an ORDER BY can be the position of another column. SQLGlot only knows some of these
    cases, so this keeps every CTE that has a function or a constant for the column.
    """
    # The names of the columns that are read more than once, by the ID of their query
    repeated_names: t.DefaultDict[int, t.Set[str]] = defaultdict(set)
    offsets: t.List[exp.Offset] = []

    def keep(query: exp.Query) -> None:
        if not _is_limited(query):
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
        else:
            keep(query)
        for column in columns:
            source = scope.sources.get(column.table)
            if isinstance(source, Scope):
                repeated_names[id(source.expression)].add(column.name)
    for query in list(_find_unmergeable_queries(scopes)):
        keep(query)
    expression = merge_subqueries_func(expression, *args, **kwargs)
    for offset in offsets:
        offset.pop()
    return expression


class Output(t.NamedTuple):
    """A column that a query returns"""

    name: exp.Identifier
    id: ColumnId


class Source(t.NamedTuple):
    """A CTE that a query reads"""

    alias: str
    query: Query
    join_id: str


class Query:
    """The columns that a query returns, and the CTEs that it gets them from"""

    def __init__(
        self,
        expression: exp.Query,
        queries: t.Dict[str, Query],
        dialect: Dialect,
        name: str = "",
        alias: t.Optional[str] = None,
    ):
        self.name = name
        # The user's name for the DataFrame, if this is the query of `df.alias("name")`
        self.alias = alias
        self.expression = t.cast(exp.Query, expression.unnest())
        # A query in the user's SQL doesn't have an ID
        self.id: str = self.expression.meta.get("id", str(id(self.expression)))
        self.select = self.expression
        while isinstance(self.select, exp.SetOperation):
            # The first query names the columns
            self.select = self.select.this.unnest()
        self.sources: t.List[Source] = []
        # Whether its columns can come from a CTE that it reads in another way, like in a subquery or a pivot
        self.is_unclear = False
        self._add_sources(queries)
        self._outputs: t.Dict[str, t.Optional[Output]] = {}
        self._outputs_by_id: t.Dict[ColumnId, Output] = {}
        # The ID of a query with `SELECT *` from a table, which can return any other column, too
        self._star_id: t.Optional[str] = None
        self._add_outputs(dialect)

    def _add_sources(self, queries: t.Dict[str, Query]) -> None:
        clauses = [self.select.args.get("from_"), *(self.select.args.get("joins") or [])]
        for index, clause in enumerate(clause for clause in clauses if clause):
            table = clause.this
            if not isinstance(table, exp.Table) or table.db or table.args.get("pivots"):
                self.sources.clear()
                break
            if table.name not in queries:
                self.sources.clear()
                break
            if clause.args.get("kind") not in ("SEMI", "ANTI"):
                join_id = clause.meta.get("id", f"{self.id}.{index}")
                self.sources.append(Source(table.alias_or_name, queries[table.name], join_id))
        if not self.sources:
            # A DataFrame that was created from rows can have a lot of them
            nodes = self.select.walk(prune=lambda node: isinstance(node, exp.Values))
            self.is_unclear = any(
                # The query of a pivot has its own CTEs
                isinstance(node, exp.With) or (isinstance(node, exp.Table) and node.name in queries)
                for node in nodes
            )

    def _add_outputs(self, dialect: Dialect) -> None:
        outputs: t.List[Output] = []
        for index, select in enumerate(self.select.selects):
            if select.is_star:
                star_ids = [self.id] if not self.sources else []
                for source in self.sources:
                    if select.text("table") in ("", source.alias):
                        outputs.extend(x for x in source.query._outputs.values() if x)
                        star_ids.extend(filter(None, [source.query._star_id]))
                if len(star_ids) == 1 and not self._star_id:
                    self._star_id = star_ids[0]
                elif star_ids:
                    # Any of these queries can have another column
                    self.is_unclear = True
                continue
            # `withColumnRenamed` leaves the names as the user wrote them
            name = dialect.normalize_identifier(get_output_name(select).copy())
            column_id: t.Optional[ColumnId] = self.get_input_id(select.unalias())
            if "id" in select.meta:
                column_id = (select.meta["id"], index)
            outputs.append(Output(name, column_id or (self.id, index)))
        counts = Counter(output.name.name for output in outputs)
        for output in outputs:
            # Another query can't read a column if there's a second one with this name
            is_ambiguous = counts[output.name.name] > 1
            self._outputs[output.name.name] = None if is_ambiguous else output
            if not is_ambiguous:
                self._outputs_by_id.setdefault(output.id, output)

    def get_output(self, name: str) -> t.Optional[Output]:
        """The column with this name"""
        if self._star_id and name not in self._outputs:
            output = Output(exp.to_identifier(name), (self._star_id, name))
            self._outputs[name] = self._outputs_by_id[output.id] = output
        return self._outputs.get(name)

    def find_output(self, column_id: ColumnId, name: str = "") -> t.Optional[Output]:
        """The column with this ID. If the query returns it more than once, it's the one with this name."""
        query_id, column = column_id
        if query_id == self._star_id and isinstance(column, str):
            self.get_output(column)
        output = self._outputs.get(name)
        return output if output and output.id == column_id else self._outputs_by_id.get(column_id)

    def get_input_id(self, column: exp.Expr) -> t.Optional[ColumnId]:
        """The ID of a column that this query reads"""
        if isinstance(column, exp.Coalesce):
            input_ids = [self.get_input_id(x) for x in (column.this, *column.expressions)]
            return ("", tuple(input_ids)) if all(input_ids) else None
        if not isinstance(column, exp.Column) or len(column.parts) > 2:
            return None
        ids: t.List[ColumnId] = []
        for index, source in enumerate(self.sources):
            if column.table in ("", source.alias):
                output = source.query.get_output(column.name)
                if output and any(x.query.find_output(output.id) for x in self.sources[:index]):
                    # Like in Spark, a column that both sides of a join have is the one on the left
                    ids.append((source.join_id, (output.id,)))
                elif output:
                    ids.append(output.id)
        return ids[0] if len(ids) == 1 else None

    def find_input(self, column_id: ColumnId) -> t.Optional[exp.Expr]:
        """The column with this ID in the CTEs that this query reads"""
        query_id, column = column_id
        input_ids = column if isinstance(column, tuple) else ()
        for source in self.sources:
            is_right_side = bool(input_ids) and query_id == source.join_id
            output = source.query.find_output(input_ids[0] if is_right_side else column_id)
            if output:
                return exp.column(output.name.copy(), table=source.alias)
        if not query_id:
            inputs = [self.find_input(input_id) for input_id in input_ids]
            if all(inputs):
                return exp.Coalesce(this=inputs[0], expressions=inputs[1:])
        return None

    def can_add_column(self) -> bool:
        """Whether this query can return any other column of the CTEs that it reads"""
        return not (
            isinstance(self.expression, exp.SetOperation)
            or self.is_grouped()
            or self.select.is_star
            or (self.select.args.get("distinct") and not self._can_replace_distinct())
        )

    def _can_replace_distinct(self) -> bool:
        """Whether another query can read every column of this one, and the ones of its ORDER BY, by the name"""
        order = self.select.args.get("order") if _is_limited(self.select) else None
        return (
            not self.select.args["distinct"].args.get("on")
            # Every column needs a name, and only one can have it
            and "" not in self._outputs
            and all(self._outputs.values())
            and (
                not order
                or order.meta.get("is_resolved", False)
                or all(self._is_output(column) for column in order.find_all(exp.Column))
            )
        )

    def _is_output(self, column: exp.Column) -> bool:
        """Whether a name in the user's ORDER BY means the column that this query returns with it"""
        output = self._outputs.get(column.name)
        is_key = not column.table and isinstance(column.parent, exp.Ordered)
        # In an expression, some engines look for the name in the source first
        return output is not None and (is_key or output.id == self.get_input_id(column))

    def is_grouped(self) -> bool:
        """Whether a row stands for a group of rows"""
        return bool(self.select.args.get("group")) or any(
            isinstance(node, exp.AggFunc) and is_aggregate(node)
            for select in self.select.selects
            for node in select.walk(prune=lambda node: isinstance(node, exp.Query))
        )


class Step(t.NamedTuple):
    """A query on the way from a DataFrame to an earlier one"""

    query: Query
    # The name that the next query has for this one
    alias: str = ""
    next: t.Optional[Step] = None

    def can_add_column(self) -> bool:
        """Whether every query on the way can return another column"""
        step = self
        while step.next:
            if not step.query.can_add_column():
                return False
            step = step.next
        return True


class Lineage:
    """The queries of a DataFrame, and the columns that they have to keep for a later one"""

    def __init__(self, expression: exp.Query, dialect: Dialect, other: t.Optional[Lineage] = None):
        self.dialect = dialect
        # DataFrames that come from each other share most CTEs, so this uses the queries of another lineage
        self.ctes: t.Dict[int, Query] = other.ctes if other else {}
        self.queries: t.Dict[str, Query] = {}
        for cte in expression.ctes:
            name = cte.alias_or_name
            if id(cte) not in self.ctes:
                self.ctes[id(cte)] = Query(
                    cte.this, self.queries, dialect, name, cte.args.get("alias_name")
                )
            self.queries[name] = self.ctes[id(cte)]
        self.query = Query(expression, self.queries, dialect)
        # The columns to add to each CTE
        self.hidden_columns: t.Dict[str, t.Dict[str, exp.Expr]] = {}

    def _get_steps(self, can_add_column: bool = False) -> t.Iterator[Step]:
        """The steps to every query, the shortest ways first"""
        steps = [Step(self.query)]
        names: t.Set[str] = set()
        for step in steps:
            yield step
            for source in step.query.sources:
                query = source.query
                if query.name not in names and (not can_add_column or query.can_add_column()):
                    names.add(query.name)
                    steps.append(Step(query, source.alias, step))

    def get_unclear_ids(
        self, column: exp.Expr, column_id: t.Optional[ColumnId]
    ) -> t.FrozenSet[str]:
        """The unclear queries that a column of the DataFrame's own query comes from, or can come from"""
        if column_id:
            queries = [self.get_query(query_id) for query_id in get_query_ids(column_id)]
        else:
            table = column.text("table")
            sources = [x.query for x in self.query.sources if table in ("", x.alias)]
            queries = [self.query, *sources]
        return frozenset(query.id for query in queries if query and query.is_unclear)

    def find_alias(self, alias: str, name: str) -> t.Tuple[t.Optional[ColumnId], t.Optional[Step]]:
        """The ID of a column like `alias.a` of the last DataFrame with this alias, and the last query that reads it"""
        for step in self._get_steps():
            for source in step.query.sources:
                if alias not in (source.query.alias, source.query.name):
                    continue
                column_id = step.query.get_input_id(exp.column(name, table=source.alias))
                while column_id and step.next:
                    output = step.query.find_output(column_id)
                    if not output:
                        break
                    column = exp.column(output.name.copy(), table=step.alias)
                    step = step.next
                    # This can be another ID, because both sides of a join can have the column
                    column_id = step.query.get_input_id(column)
                return column_id, step
        return None, None

    def get_query(self, query_id: str) -> t.Optional[Query]:
        queries = (self.query, *self.queries.values())
        return next((query for query in queries if query.id == query_id), None)

    def get_definition(self, column_id: ColumnId) -> t.Optional[t.Tuple[t.Any, ...]]:
        """The query that computes a column, and its position. It's equal if the same code runs twice."""
        query = self.get_query(column_id[0])
        if not query:
            return None
        args = {key: arg for key, arg in query.expression.args.items() if key != "with_"}
        return args, column_id[1]

    def get_column(
        self, column_id: ColumnId, reader: t.Optional[Step] = None
    ) -> t.Optional[exp.Expr]:
        """
        The column with this ID for the DataFrame's own query, after adding it to the CTEs without it.

        If a query is known to read the column, this doesn't look for another one.
        """
        for step in [reader] if reader else self._get_steps(can_add_column=True):
            column = step.query.find_input(column_id)
            if column and step.can_add_column():
                while step.next:
                    columns = self.hidden_columns.setdefault(step.query.name, {})
                    # The query can also sort by a column that it doesn't return
                    taken_names = get_names([step.query.select]) | set(columns)
                    name = next(
                        (name for name in columns if columns[name] == column),
                        find_new_name(taken_names, "__hidden__"),
                    )
                    columns[name] = column
                    column = exp.column(name, table=step.alias)
                    step = step.next
                return column
        return None
