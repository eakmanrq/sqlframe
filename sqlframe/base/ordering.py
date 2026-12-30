from __future__ import annotations

import typing as t

from sqlglot import expressions as exp
from sqlglot.dialects import DuckDB, Postgres, Spark
from sqlglot.helper import ensure_list, flatten, is_iterable
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from sqlframe.base.column import Column
from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.base.normalize import get_cte_names_from_from_clause, normalize
from sqlframe.base.origin import (
    Lineage,
    Step,
    add_hidden_columns,
    get_query_ids,
    is_aggregate,
)

if t.TYPE_CHECKING:
    from sqlframe.base.dataframe import BaseDataFrame

DF = t.TypeVar("DF", bound="BaseDataFrame")


def build_column(
    table: t.Union[str, exp.Expr], name: t.Union[str, exp.Expr], *fields: exp.Expr
) -> exp.Expr:
    """
    Build a column of a table, or a field of a struct in it.

    The parentheses around the struct keep the name of the table apart if the SQL is parsed again.
    """
    column = exp.column(name, table=t.cast(exp.Identifier, table))
    return exp.Dot.build([exp.paren(column), *fields]) if fields else column


def is_constant(expression: exp.Expr) -> bool:
    """Whether an expression is a literal, or something that SQLGlot can simplify to a literal"""
    functions = (exp.Cast, exp.Connector, exp.Case, exp.If, exp.Concat, exp.StartsWith)
    return not any(
        isinstance(node, (exp.Column, exp.Query))
        or (isinstance(node, exp.Func) and not isinstance(node, functions))
        for node in expression.walk()
    )


def has_no_effect(key: exp.Expr, is_changed: bool) -> bool:
    """
    Whether a key of an ordering is a constant, and not the position of a column.

    For SQL, every integer is a position, but for Spark, it isn't one if it has an alias. SQLGlot can also
    turn another constant into an integer. A sort that didn't change keeps this one, like the rest of its SQL.
    """
    has_alias = isinstance(key, exp.Alias) or key.meta.get("has_alias", False)
    value = key.this if isinstance(key, (exp.Alias, exp.Ordered)) else key
    return is_constant(value) and (has_alias or (is_changed and not value.is_int))


def get_variables(scope: t.Union[exp.Lambda, exp.Select]) -> t.FrozenSet[str]:
    """The names that a lambda or a query over an array gives to the elements"""
    if isinstance(scope, exp.Lambda):
        return frozenset(variable.name for variable in scope.expressions)
    from_clause = scope.args.get("from_") or exp.From()
    return frozenset(
        identifier.name
        for identifier in from_clause.find_all(exp.Identifier)
        if not isinstance(identifier.parent, (exp.Column, exp.Dot))
    )


def find_columns(
    node: exp.Expr, variables: t.FrozenSet[str] = frozenset()
) -> t.Iterator[exp.Column]:
    """The columns of an expression, without the variables of a lambda or a query that's in it"""
    if isinstance(node, exp.Query) and node.find(exp.Table):
        # Its columns may be the ones of that table
        return
    if isinstance(node, exp.Column):
        if node.parts[0].name not in variables:
            yield node
        return
    inner_variables = variables
    # Some functions, like `array_max` on PostgreSQL, are a query over the elements of an array
    if isinstance(node, (exp.Lambda, exp.Select)):
        inner_variables = variables | get_variables(node)
    for child in node.iter_expressions():
        # The array in the FROM clause comes from outside of the query
        yield from find_columns(
            child, variables if isinstance(child, exp.From) else inner_variables
        )


class Operand(t.NamedTuple):
    """A column or an aggregate function in an ordering"""

    node: exp.Expr
    # The same column or function in the source of the projection
    source: exp.Expr
    # The name, and the fields of a struct, if this is a column of the projection
    output: t.Sequence[exp.Expr] = ()
    # Whether the source has another column with that name, or none
    is_replaced: bool = False
    # Whether an engine reads the source's column instead, unless the projection moves to a CTE
    is_misread: bool = False


class OrderResolver(t.Generic[DF]):
    """
    Resolves the columns of an ordering like Spark does: first in the projection, then in its source.

    In an expression, some engines look for a column in the source first. If the projection has another
    column with that name, it moves to a CTE, so that the ordering can only find the right one.
    """

    def __init__(self, df: DF, replaces_order: bool = False):
        self.df = df
        self.replaces_order = replaces_order
        # Whether the sort can keep the SQL that it has without this class
        self.is_plain = True
        expression = df.expression
        self.tables = get_cte_names_from_from_clause(expression)
        # The tables that have a column of this name
        self.column_tables: t.Dict[str, t.Set[str]] = {}
        for cte in expression.ctes:
            if cte.alias_or_name in self.tables:
                for name in self._get_projection(cte.this).named_selects:
                    self.column_tables.setdefault(name, set()).add(cte.alias_or_name)
        projection = self._get_projection(expression)
        self.is_star = expression.is_star
        self.names = [] if self.is_star else projection.named_selects
        self.values = {select.alias_or_name: select.unalias() for select in projection.selects}
        self.is_distinct = bool(expression.args.get("distinct"))
        group = expression.args.get("group")
        self.has_grouping_sets = bool(group and group.args.get("grouping_sets"))
        session = df.session
        # Redshift is a Postgres dialect, too
        self.finds_source_first = any(
            isinstance(dialect, (DuckDB, Postgres))
            for dialect in (session.execution_dialect, session.output_dialect)
        )
        # The user runs the SQL of a standalone session
        self.engine = (
            session.output_dialect if session._is_standalone else session.execution_dialect
        )

    def _get_projection(self, query: exp.Query) -> exp.Select:
        """
        The names and the plain columns of a projection, without other expressions, which may be large.

        This normalizes the names, because `withColumnRenamed` leaves them as the user wrote them.
        """
        projection = exp.Select(
            expressions=[
                exp.alias_(exp.null(), select.args["alias"])
                if isinstance(select, exp.Alias) and not isinstance(select.this, exp.Column)
                else select.copy()
                for select in query.selects
            ]
        )
        normalize_identifiers(projection, dialect=self.df.session.input_dialect)
        return projection

    def resolve(self, cols: t.Collection[t.Any]) -> t.Tuple[DF, t.List[Column]]:
        """The DataFrame to sort, or a copy if the sort has to change, and the columns to sort it by"""
        columns = self.df._ensure_list_of_columns(list(flatten(cols)))
        # Resolving a column changes it, so this uses copies. In a tuple, each of them can be replaced.
        keys = exp.Tuple(expressions=[column.expression.copy() for column in columns])
        # A plain sort keeps its SQL if the engine finds the right columns with it. There's no valid SQL to
        # keep for a list, for an alias, which every function has, or for a constant that had one.
        self.is_plain = not (
            any(map(is_iterable, cols))
            or any(
                isinstance(key, exp.Alias) or has_no_effect(key, is_changed=False)
                for key in keys.expressions
            )
            or self._has_changed_order()
        )
        self._replace_earlier_columns(keys)
        columns = [Column(key.copy()) for key in keys.expressions]
        needs_change = not self.is_plain
        operands = []
        for key in keys.expressions:
            key = key.unalias()
            key = key.this if isinstance(key, exp.Ordered) else key
            if isinstance(key, exp.Column):
                operands.append(self._resolve_column(key, is_key=True))
                continue
            # PostgreSQL can only sort by the columns themselves after DISTINCT
            needs_change |= self.is_distinct and isinstance(self.engine, Postgres)
            operands.extend(self._find_operands(key))
        if self.is_distinct and not all(operand.output for operand in operands):
            raise UnsupportedOperationError(
                "Cannot sort distinct rows by a column that they don't have. Sort by one of their columns."
            )
        needs_change |= any(operand.is_misread for operand in operands)
        if not needs_change:
            return self.df, self.df._ensure_and_normalize_cols(columns)

        df = self.df.copy()
        # DISTINCT only leaves the columns of the projection, and grouping sets change the ones they group by
        needs_cte = (
            self.is_distinct
            or self.has_grouping_sets
            or any(operand.is_replaced for operand in operands)
        )
        if needs_cte:
            df, hidden_names = self._add_tables_to_inputs()._move_projection_to_cte(
                [operand.source for operand in operands if not operand.output]
            )
        for operand in operands:
            source = operand.source
            if needs_cte:
                name, *fields = operand.output or [exp.to_identifier(hidden_names.pop(0))]
                source = build_column(df.latest_cte_name, name, *fields)
            operand.node.replace(source)
        return df, [Column(key.copy()) for key in keys.expressions]

    def has_distinct_query(self) -> bool:
        """Whether a query of the DataFrame uses DISTINCT, which can't return another column"""
        expression = self.df.expression
        queries = [expression, *(cte.this.unnest() for cte in expression.ctes)]
        return any(isinstance(x, exp.Select) and x.args.get("distinct") for x in queries)

    def has_unsupported_limit(self) -> bool:
        """Whether a `limit()` chose its rows by another column than the one that the user sorted by"""
        is_unsupported = False
        for cte in self.df.expression.ctes:
            # The rows stay in the last order until a later step has another one
            order = cte.this.args.get("order")
            is_unsupported = order.meta.get("is_unsupported", False) if order else is_unsupported
            if is_unsupported and cte.this.args.get("limit"):
                return True
        return False

    def _has_changed_order(self) -> bool:
        """Whether the ordering replaces another one, or a step before it has one that isn't plain"""
        orders = [cte.this.args.get("order") for cte in self.df.expression.ctes]
        return self.replaces_order or any(
            order and not order.meta.get("is_plain", True) for order in orders
        )

    def _replace_earlier_columns(self, keys: exp.Expr) -> None:
        """
        Find each column of an earlier DataFrame, like `earlier.a` or `"alias.a"`, if its name isn't enough.

        A step in between can leave out the column, and use its name for another one.
        """
        columns = [
            column
            for column in find_columns(keys)
            if column.meta.get("join_on_uuid") != self.df.join_on_uuid
            and (column.table or "origin" in column.meta)
        ]
        if not columns:
            return
        lineage = Lineage(self.df.expression, self.df.session.input_dialect)
        for column in columns:
            earlier_column = self._find_earlier_column(column, lineage)
            if earlier_column:
                column.replace(earlier_column)
        if lineage.hidden_columns:
            join_on_uuid = self.df.join_on_uuid
            self.df = self.df.copy()
            # It's still the same DataFrame for the columns that come from it
            self.df.join_on_uuid = join_on_uuid
            add_hidden_columns(self.df.expression.args["with_"], lineage.hidden_columns)

    def _find_earlier_column(self, column: exp.Column, lineage: Lineage) -> t.Optional[exp.Expr]:
        """The column of an earlier DataFrame here, or nothing if its name is enough to find it"""
        earlier_lineage = lineage
        reader: t.Optional[Step] = None
        origin = column.meta.get("origin")
        if origin:
            name, *fields = origin.parts
            earlier_lineage = Lineage(origin.query, lineage.dialect, lineage)
            output = earlier_lineage.query.get_output(name.name)
            earlier_id = output.id if output else None
        else:
            table, name, *fields = column.parts
            earlier_id, reader = lineage.find_alias(table.name, name.name)
        is_inner_reader = bool(reader and reader.next)

        # The column that its name means here
        named = self.df._ensure_and_normalize_cols([Column(column.copy())])[0].expression
        named = self._add_table(named)
        named = named.find(exp.Column) or named
        named_id = lineage.query.get_input_id(named)
        if isinstance(named, exp.Column) and named.parts[0].name not in {name.name, *self.tables}:
            # There's no SQL to keep, because the query doesn't read that table
            self.is_plain = False
        is_same = earlier_id == named_id and not is_inner_reader
        # After DISTINCT, only the projection has the column
        if not earlier_id or (is_same and not self.is_distinct):
            return None
        if lineage.get_unclear_ids(named, named_id) - set(get_query_ids(earlier_id)):
            # It can be the same column
            return None

        is_grouped = lineage.query.is_grouped()
        output = None if is_inner_reader else lineage.query.find_output(earlier_id, name.name)
        earlier_column: t.Optional[exp.Expr] = None
        if output and (self.is_distinct or is_grouped or earlier_id[0] == lineage.query.id):
            earlier_column = exp.column(output.name.copy(), table=self.df.branch_id)
            earlier_column.meta["join_on_uuid"] = self.df.join_on_uuid
        elif not is_grouped or column.find_ancestor(exp.AggFunc):
            earlier_column = lineage.get_column(earlier_id, reader if is_inner_reader else None)
        if earlier_column:
            fields = [field.copy() for field in fields]
            return exp.Dot.build([exp.paren(earlier_column), *fields]) if fields else earlier_column
        definition = earlier_lineage.get_definition(earlier_id)
        if named_id and definition and definition == lineage.get_definition(named_id):
            return None
        raise UnsupportedOperationError(
            f"Cannot sort by `{name.name}` of another DataFrame: this one doesn't come from it, or a later"
            " step like a grouping or a union left the column out. Keep it under another name to sort by it."
        )

    def _add_tables_to_inputs(self) -> DF:
        """
        Add the table to each input of the projection that gets the name of an output in a CTE.

        Names have no capital letters there, and SQLGlot before version 30.22 takes an earlier output for
        the input. For example, it reads `b AS A, a AS z` as `b AS a, b AS z`. It also mixes up names that
        are equal without the CTE. This leaves them as they are, because a sort must not change any value.
        """
        df = self.df.copy()
        expression = df.expression
        for key in ("expressions", "where", "group", "having", "qualify"):
            for index, node in enumerate(ensure_list(expression.args.get(key))):
                earlier_names = self.names[:index] if key == "expressions" else []
                for column in list(find_columns(node)):
                    name = column.name
                    is_output = name in self.names and self._is_written_differently(name)
                    if len(column.parts) > 1 or not is_output:
                        continue
                    input_column = self._add_table(column)
                    if name in earlier_names and name not in self.column_tables:
                        # This is a reference to the output, unless a source with unknown columns has this one
                        column.meta["may_be_output"] = (
                            self._has_table(input_column)
                            and len(self.tables) == 1
                            and column.parent_select is expression
                        )
                    else:
                        column.replace(input_column)
        return df

    def _find_operands(
        self, node: exp.Expr, variables: t.Optional[t.FrozenSet[str]] = None
    ) -> t.List[Operand]:
        """The operands of an expression, without the variables of the lambda or query that it's in"""
        if isinstance(node, exp.Query) and node.find(exp.Table):
            # Its columns may be the ones of that table
            return []
        if isinstance(node, exp.Column):
            if node.parts[0].name in (variables or ()):
                return []
            return [self._resolve_column(node)]
        inner_variables = variables
        # Some functions, like `array_max` on PostgreSQL, are a query over the elements of an array
        if isinstance(node, (exp.Lambda, exp.Select)):
            inner_variables = (variables or frozenset()) | get_variables(node)
        operands = [
            operand
            for child in node.iter_expressions()
            # The array in the FROM clause comes from outside of the query
            for operand in self._find_operands(
                child, variables if isinstance(child, exp.From) else inner_variables
            )
        ]
        if (
            variables is None
            and is_aggregate(node)
            # SQLGlot doesn't know every aggregate function, so an unknown function may be one
            and not (
                isinstance(node, exp.Anonymous)
                and (self.is_distinct or any(operand.is_replaced for operand in operands))
            )
        ):
            # An aggregate function has to stay with the GROUP BY, so it only uses the source
            for operand in operands:
                operand.node.replace(operand.source)
            return [Operand(node, node.copy())]
        return operands

    def _resolve_column(self, column: exp.Column, is_key: bool = False) -> Operand:
        resolved = column.copy()
        normalize(self.df.session, self.df.expression, [resolved])
        uuid = column.meta.get("join_on_uuid")
        output = (resolved.parts[1:] if uuid else []) or resolved.parts
        current = self.df._ensure_and_normalize_cols([Column(resolved)])[0].column_expression
        source = self._add_table(current)
        # A name that the projection has twice is ambiguous. `SELECT *` returns every column of the source.
        is_output = self.is_star or self.names.count(output[0].name) == 1
        if uuid not in (None, self.df.join_on_uuid) or not is_output:
            return Operand(column, source)
        source_column = source.find(exp.Column) or source
        value = self._add_table(self.values.get(output[0].name, exp.null()))
        if self.is_star or source_column.sql(identify=True) == value.sql(identify=True):
            # Spark doesn't know the table of a column anymore after DISTINCT
            is_misread = (
                self.is_distinct and self._has_table(current) and isinstance(self.engine, Spark)
            )
            return Operand(column, source, output, is_misread=is_misread)
        if len(output) == 1 and self._has_equal_values(source, value):
            # A plain sort can use either of them
            return Operand(column, value, output)
        is_written_differently = self._is_written_differently(output[0].name)
        finds_source_first = self.finds_source_first or is_written_differently
        # A name by itself always means the column of the projection
        is_name = len(self.tables) > 1 or not self._has_table(current)
        reads_source = is_written_differently and self._has_table(source)
        if is_key and len(output) == 1 and is_name and not reads_source:
            # After a join, `_resolve_ambiguous_columns` gives it the first table with such a column
            is_misread = self._has_table(current)
            source = value if is_misread and self._has_table(value) else exp.column(output[0])
            return Operand(column, source, output, is_misread=is_misread)
        is_misread = (
            self._has_table(current)
            or (finds_source_first and self._has_table(source))
            # SQLGlot only looks for the struct of a field in the source
            or len(output) > 1
        )
        return Operand(column, source, output, is_replaced=True, is_misread=is_misread)

    def _has_equal_values(self, column: exp.Expr, other: exp.Expr) -> bool:
        """Whether an inner join or a filter only keeps the rows in which two columns are equal"""
        expression = self.df.expression
        if self.is_distinct or expression.args.get("group"):
            # Only the column of the projection is left
            return False
        joins = expression.args.get("joins") or []
        conditions = [join.args["on"] for join in joins if join.kind == "INNER"]
        conditions.extend(where.this for where in ensure_list(expression.args.get("where")))
        equal_columns = {column.sql(identify=True)}
        for condition in conditions:
            for node in condition.walk(
                prune=lambda node: not isinstance(node, (exp.And, exp.Paren))
            ):
                if isinstance(node, (exp.EQ, exp.NullSafeEQ)):
                    sides = {side.sql(identify=True) for side in node.iter_expressions()}
                    if sides & equal_columns:
                        equal_columns |= sides
        return other.sql(identify=True) in equal_columns

    def _is_written_differently(self, name: str) -> bool:
        """Whether the final SQL has another spelling of an output, so that `a` doesn't mean `"A"` there"""
        return self.df.display_name_mapping.get(name, name) != name

    def _has_table(self, column: exp.Expr) -> bool:
        column = column.find(exp.Column) or column
        return isinstance(column, exp.Column) and column.parts[0].name in self.tables

    def _add_table(self, column: exp.Expr) -> exp.Expr:
        if not isinstance(column, exp.Column):
            return column
        parts = column.parts
        name = parts[0].name
        tables = self.column_tables.get(name, set())
        if not tables and self._is_written_differently(name):
            # `SELECT *` doesn't tell which columns it has, so it may have this one
            tables = self.column_tables.get("*", set())
        if len(tables) == 1:
            parts = [exp.to_identifier(next(iter(tables))), *parts]
        return build_column(*parts) if parts[0].name in self.tables else column
