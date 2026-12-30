# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

import copy
import typing as t

import sqlglot
from sqlglot import Dialect
from sqlglot import expressions as exp
from sqlglot.helper import find_new_name, seq_get
from sqlglot.optimizer.annotate_types import TypeAnnotator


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
    expression: exp.Expr, views: t.Mapping[str, t.Sequence[str]], qualify: bool
) -> None:
    """
    Name the pivots whose columns a Spark SQL query finds by the name of the pivoted table.

    DuckDB doesn't know this name after the pivot, or takes it for an outer table with the same
    name. `views` has the columns of the temporary views that the query pivots.
    """
    from sqlglot.optimizer.scope import traverse_scope

    if not expression.find(exp.Pivot):
        return
    tables = list(expression.find_all(exp.Table, exp.Subquery, exp.UDTF))
    names = {node.alias_or_name for node in (*tables, *expression.find_all(exp.CTE))}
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
        if table.name in scope.cte_sources:
            cte = scope.cte_sources[table.name]
            table_columns = cte.outer_columns or cte.expression.named_selects  # type: ignore
        elif table.name in views:
            table_columns = views[table.name]
        else:
            continue
        table_columns = table.alias_column_names or table_columns
        others = [t for t in tables if t.alias_or_name == name and t.name != table.name]
        if "*" in table_columns and others and (qualify or table.alias):
            # Only with an alias, which `qualify` adds, the columns can also belong to these tables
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
            pivots[-1].set("alias", exp.TableAlias(this=alias))
            for column in columns:
                column.parts[0].replace(alias.copy())


def alias_pivoted_ctes(expression: exp.Expr) -> None:
    """
    Use the name of the CTE as the alias of a pivoted table.

    SQLGlot before 30.24 looks up the CTE by this alias. Before 30.33, it can lose the column names
    of an alias.
    """
    from sqlglot.optimizer.scope import traverse_scope

    if sqlglot_version() >= (30, 33) or not expression.find(exp.Pivot):
        return
    tables = expression.find_all(exp.Table, exp.Subquery, exp.UDTF, exp.Pivot)
    names = [table.alias_or_name for table in tables]
    for scope in traverse_scope(expression):
        source_names = [name for name, _ in scope.references]
        for table in scope.tables:
            pivots, alias = table.args.get("pivots"), table.args.get("alias")
            if not pivots or pivots[0].unpivot or not alias:
                continue
            if table.db or table.name not in scope.cte_sources:
                continue
            is_next_to_star = pivots[0].args.get("next_to_star")
            cte = scope.cte_sources[table.name].expression.find_ancestor(exp.CTE)
            own_name = cte and cte.args.get("own_name")
            if is_next_to_star and not (alias.name == own_name != pivots[-1].alias):
                continue
            # SQLGlot can mix up tables that have the same name, also if one is in an inner query
            is_taken = alias.name != table.name and table.name in names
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
