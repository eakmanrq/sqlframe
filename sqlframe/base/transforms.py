# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

import copy
import typing as t

import sqlglot
from sqlglot import Dialect
from sqlglot import expressions as exp
from sqlglot.helper import ensure_list, seq_get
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


def mark_one_based_lookups(expression: exp.Expr, dialect: Dialect) -> exp.Expr:
    """
    Remember that the positions in some SQL start at 1, if they do in its dialect.

    SQLGlot subtracts 1 when it parses the SQL and adds it again for a dialect that counts from 1.
    That is only right for all types if nothing changes in between, and only SQLGlot 30.41 tells
    the lookups in SQL from others, such as `df.a[1]`.
    """
    if dialect.INDEX_OFFSET:
        for bracket in expression.find_all(exp.Bracket):
            bracket.meta["one_based"] = True
    return expression


def is_one_based_lookup(bracket: exp.Bracket) -> bool:
    return "one_based" in bracket.meta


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


# Functions that return their first argument, one of its rows or an array with its elements.
# SQLGlot has no type for them, or only in newer versions.
FUNCTIONS_TYPED_BY_FIRST_ARGUMENT = (
    exp.ArgMax,
    exp.ArgMin,
    exp.ArrayCompact,
    exp.ArrayFilter,
    exp.ArraySort,
    exp.First,
    exp.FirstValue,
    exp.IgnoreNulls,
    exp.Lag,
    exp.Last,
    exp.Lead,
    exp.Mode,
    exp.NthValue,
    exp.Reverse,
)


def _infer_type(dtype: t.Optional[exp.Expr]) -> exp.DataType:
    """
    Copy a type for an expression that SQLGlot has no rule for, such as a lambda's parameter.

    The copy is marked, because `_annotate_bracket` counts positions in it as in an unknown type.
    """
    if not isinstance(dtype, exp.DataType):
        return exp.DataType(this=exp.DataType.Type.UNKNOWN)
    dtype = dtype.copy()
    for part in dtype.find_all(exp.DataType):
        part.meta["inferred"] = True
    return dtype


def _infer_container_type(
    container: exp.DataType.Type, *contents: t.Optional[exp.Expr]
) -> exp.DataType:
    return exp.DataType(
        this=container, expressions=[_infer_type(dtype) for dtype in contents], nested=True
    )


def _is_inferred(dtype: t.Optional[exp.Expr]) -> bool:
    return isinstance(dtype, exp.DataType) and "inferred" in dtype.meta


# The numbers in lookups are the same in all dialects for these types.
TYPES_WITHOUT_OFFSET = (exp.DataType.Type.JSON, exp.DataType.Type.JSONB, exp.DataType.Type.MAP)
CONTAINER_TYPES = (*TYPES_WITHOUT_OFFSET, exp.DataType.Type.ARRAY, exp.DataType.Type.VARIANT)


class ContainerTypeAnnotator(TypeAnnotator):
    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        super().__init__(*args, **kwargs)
        self._base_anonymous_spec = self.expression_metadata.get(exp.Anonymous)
        self._base_array_spec = self.expression_metadata.get(exp.Array)
        self._base_metadata = self.expression_metadata
        self.expression_metadata = {
            # SQLGlot's own rules for these take precedence.
            **{
                function: {
                    "annotator": lambda annotator, expression: annotator._infer_by_args(
                        expression, "this"
                    )
                }
                for function in FUNCTIONS_TYPED_BY_FIRST_ARGUMENT
            },
            **{
                function: {
                    "annotator": lambda annotator, expression: (
                        annotator._annotate_array_with_element(expression)
                    )
                }
                for function in (exp.ArrayAppend, exp.ArrayPrepend)
            },
            exp.Flatten: {
                "annotator": lambda annotator, expression: annotator._set_type(
                    expression, _infer_type(annotator._get_content_types(expression)[0])
                )
            },
            exp.Nvl2: {
                "annotator": lambda annotator, expression: annotator._infer_by_args(
                    expression, "true", "false"
                )
            },
            **self.expression_metadata,
            exp.Anonymous: {
                "annotator": lambda annotator, expression: annotator._annotate_anonymous(expression)
            },
            exp.Array: {
                "annotator": lambda annotator, expression: annotator._annotate_array(expression)
            },
            exp.Concat: {
                "annotator": lambda annotator, expression: annotator._annotate_concat(expression)
            },
            exp.DPipe: {
                "annotator": lambda annotator, expression: annotator._annotate_concat(expression)
            },
            exp.Identifier: {
                "annotator": lambda annotator, expression: annotator._annotate_parameter(expression)
            },
            exp.Lambda: {
                "annotator": lambda annotator, expression: annotator._set_type(
                    expression, expression.this.type
                )
            },
            exp.MapFromEntries: {
                "annotator": lambda annotator, expression: annotator._annotate_map_from_entries(
                    expression
                )
            },
            **{
                percentile: {
                    "annotator": lambda annotator, expression: annotator._annotate_percentile(
                        expression
                    )
                }
                for percentile in (exp.ApproxQuantile, exp.PercentileCont, exp.Quantile)
            },
            exp.Pseudocolumn: {
                "annotator": lambda annotator, expression: annotator._annotate_parameter(expression)
            },
            exp.Reduce: {
                "annotator": lambda annotator, expression: annotator._annotate_reduce(expression)
            },
            exp.Transform: {
                "annotator": lambda annotator, expression: annotator._set_type(
                    expression,
                    _infer_container_type(exp.DataType.Type.ARRAY, expression.expression.type),
                )
            },
        }
        self._scope: t.Any = None

    def annotate_scope(self, scope: t.Any) -> None:
        self._scope = scope
        super().annotate_scope(scope)

    def _bind_lambda_parameters(self, expression: exp.Lambda) -> None:
        """
        Skip SQLGlot's own typing of lambda parameters. It exists since 30.41 and doesn't cover the
        functions that SQLFrame writes by name, such as map_filter. `_annotate_parameter` does.
        """

    def _annotate_parameter(self, parameter: t.Union[exp.Identifier, exp.Pseudocolumn]) -> None:
        """Give a lambda's parameter the type of the elements, keys or values it stands for."""
        self._set_type(parameter, exp.DataType.Type.UNKNOWN)
        lambda_ = parameter.find_ancestor(exp.Lambda)
        while lambda_:
            names = [variable.name for variable in lambda_.expressions]
            if parameter.name in names and lambda_.parent:
                types = self._get_content_types(lambda_.parent)
                self._set_type(parameter, _infer_type(seq_get(types, names.index(parameter.name))))
                return
            lambda_ = lambda_.find_ancestor(exp.Lambda)

    def _get_content_types(self, function: exp.Expr) -> t.List[t.Optional[exp.Expr]]:
        """Get the types of the elements, keys and values that a function passes to its lambda."""
        # SQLGlot types a lambda before the other arguments. The method was private before 30.25.
        annotate = getattr(self, "annotate_expression", None) or getattr(
            self, "_annotate_expression"
        )
        types: t.List[exp.DataType] = []
        for argument in function.iter_expressions():
            if not isinstance(argument, exp.Lambda):
                annotate(argument, self._scope)
                types.append(argument.type or exp.DataType(this=exp.DataType.Type.UNKNOWN))

        elements = [seq_get(dtype.expressions, 0) for dtype in types]
        if isinstance(function, exp.Reduce):
            # The state and an element. DuckDB has no initial value and starts with an element.
            initial = function.args.get("initial")
            if not initial or isinstance(initial, exp.Placeholder):
                return elements[:1] * 2
            return [initial.type, elements[0]]
        if isinstance(function, exp.ArraySort):
            return elements[:1] * 2
        maps = [
            dtype.expressions if dtype.is_type(exp.DataType.Type.MAP) else [] for dtype in types
        ]
        if any(maps):
            # The key, which all maps share, and the value in each of the maps
            key = next(contents[0] for contents in maps if contents)
            return [key, *(seq_get(contents, 1) for contents in maps)]
        return elements

    def _annotate_concat(self, expression: t.Union[exp.Concat, exp.DPipe]) -> None:
        """Type a concatenation of arrays as an array. SQLGlot types all of them as text."""
        operands = expression.expressions or [expression.this, expression.expression]
        array_types = [arg.type for arg in operands if arg.is_type(exp.DataType.Type.ARRAY)]
        if array_types:
            self._set_type(expression, self._merge_data_types(array_types))
        elif all(_is_placeholder_type(arg.type) for arg in operands):
            self._set_type(expression, exp.DataType.Type.UNKNOWN)
        else:
            self._delegate_spec(self._base_metadata.get(type(expression)), expression)

    def _annotate_map(self, expression: t.Any) -> t.Any:
        # SQLGlot only knows the keys and values if both come from literal arrays of known types.
        super()._annotate_map(expression)
        if not expression.type.expressions:
            contents = self._get_content_types(expression)
            self._set_type(expression, _infer_container_type(exp.DataType.Type.MAP, *contents))
        return expression

    def _annotate_percentile(self, expression: exp.Expression) -> None:
        """Type the percentiles for an array as an array. SQLGlot types all of them as a number."""
        percentages = expression.args.get("quantile") or expression.args.get("expression")
        percentages = percentages or expression.this
        if percentages.is_type(*exp.DataType.NUMERIC_TYPES):
            self._delegate_spec(self._base_metadata.get(type(expression)), expression)
        else:
            self._set_type(expression, percentages.type)

    def _annotate_reduce(self, expression: exp.Reduce) -> None:
        """The result is what the finish function returns, or else the state."""
        finish, merge, initial = map(expression.args.get, ("finish", "merge", "initial"))
        results = [finish] if finish else [merge, initial]
        dtype = self._merge_data_types([result.type for result in results if result])
        self._set_type(expression, _infer_type(dtype))

    def _infer_anonymous_type(self, function: exp.Anonymous) -> t.Optional[exp.DataType]:
        """Infer the type of a function that SQLFrame writes by name."""
        # The element of an array, or the key and the value of a map
        first, second, *_ = [*self._get_content_types(function), None, None]
        result = function.expressions[-1].type if function.expressions else None
        contents = {
            "LIST_SLICE": (exp.DataType.Type.ARRAY, first),
            "MAP_CONCAT": (exp.DataType.Type.MAP, first, second),
            "MAP_FILTER": (exp.DataType.Type.MAP, first, second),
            "MAP_VALUES": (exp.DataType.Type.ARRAY, second),
            "MAP_ZIP_WITH": (exp.DataType.Type.MAP, first, result),
            "SHUFFLE": (exp.DataType.Type.ARRAY, first),
            "TRANSFORM_KEYS": (exp.DataType.Type.MAP, result, second),
            "TRANSFORM_VALUES": (exp.DataType.Type.MAP, first, result),
            "ZIP_WITH": (exp.DataType.Type.ARRAY, result),
        }.get(function.name.upper())
        return _infer_container_type(*contents) if contents else None

    def _infer_by_args(self, expression: exp.Expression, *args: str) -> None:
        """Type a function that SQLGlot has no rule for like these arguments."""
        self._annotate_by_args(expression, *args)
        dtype = _infer_type(expression.type)
        if expression.args.get("count"):
            # max_by and min_by return an array then.
            dtype = _infer_container_type(exp.DataType.Type.ARRAY, dtype)
        self._set_type(expression, dtype)

    def _annotate_by_args(self, expression: t.Any, *args: t.Any, **kwargs: t.Any) -> t.Any:
        """Mark the type of a function such as coalesce if the type of an argument is inferred."""
        super()._annotate_by_args(expression, *args, **kwargs)
        for arg in args:
            arguments = ensure_list(expression.args.get(arg) if isinstance(arg, str) else arg)
            if any(_is_inferred(argument.type) for argument in arguments):
                self._set_type(expression, _infer_type(expression.type))
        return expression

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

    def _annotate_bracket(self, expression: exp.Bracket) -> exp.Bracket:
        # SQLGlot infers array elements but not values read from typed map columns.
        # Propagate a copy of the value/element type so chained lookups retain
        # container types without reparenting schema AST nodes.
        container_type = expression.this.type
        if container_type and container_type.is_type(exp.DataType.Type.MAP):
            value_type = seq_get(container_type.expressions, 1)
            self._set_type(expression, value_type.copy() if value_type else None)
            return expression
        index = expression.expressions[0]
        if (
            container_type
            and container_type.is_type(exp.DataType.Type.JSON, exp.DataType.Type.JSONB)
            # DuckDB returns an array for several paths.
            and not index.is_type(exp.DataType.Type.ARRAY)
        ):
            # A part of a JSON value is JSON too, and only JSON arrays count from 0.
            self._set_type(expression, container_type.copy())
            return expression
        super()._annotate_bracket(expression)
        if expression.type and expression.type.parent is not None:
            self._set_type(expression, expression.type.copy())
        if index.is_string and expression.is_type(exp.DataType.Type.UNKNOWN):
            # SQLGlot before 30.41 doesn't type a struct's fields.
            fields = _extract_struct_fields_from_expr(expression.this) or []
            name = index.name.lower()
            types = [dtype for field, dtype in fields if field and field.name.lower() == name]
            self._set_type(expression, _infer_type(seq_get(types, 0)))
        if self._takes_for_array(expression.this) and index.is_type(*exp.DataType.INTEGER_TYPES):
            self._set_type(expression.this, exp.DataType.Type.ARRAY)
        return expression

    def _takes_for_array(self, container: exp.Expr) -> bool:
        # SQLGlot 30.41 stopped shifting integer subscripts on unknown containers.
        # Preserve the array fallback for functions whose return type isn't known. Inferred types
        # need it too: DuckDB can look up a character that way and Trino a field, both from 1.
        # So does VARIANT before 30.41.
        return _is_inferred(container.type) or container.is_type(
            exp.DataType.Type.UNKNOWN, exp.DataType.Type.VARIANT
        )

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

        if dtype := self._infer_anonymous_type(expression):
            self._set_type(expression, dtype)
        else:
            self._delegate_spec(self._base_anonymous_spec, expression)
        return expression

    def _annotate_array_with_element(self, expression: exp.Expression) -> None:
        """Type array_append/array_prepend by merging the array's element type with the new item."""
        array_type = expression.this.type if expression.this else None
        array_elem = (
            seq_get(array_type.expressions, 0)
            if array_type and array_type.is_type(exp.DataType.Type.ARRAY)
            else None
        )
        item_type = expression.expression.type if expression.expression else None
        merged = self._merge_data_types(
            [
                array_elem if isinstance(array_elem, exp.DataType) else None,
                item_type if isinstance(item_type, exp.DataType) else None,
            ]
        )
        self._set_type(expression, _infer_container_type(exp.DataType.Type.ARRAY, merged))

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
            elem_type = (
                seq_get(expression.type.expressions, 0)
                if expression.type and expression.type.is_type(exp.DataType.Type.ARRAY)
                else None
            )
            if elem_type is not None and any(
                _is_placeholder_type(dt) for dt in elem_type.find_all(exp.DataType)
            ):
                merged = self._merge_data_types(
                    [el.type if isinstance(el.type, exp.DataType) else None for el in elements]
                )
                if not _is_placeholder_type(merged):
                    self._set_type(
                        expression,
                        exp.DataType(
                            this=exp.DataType.Type.ARRAY,
                            expressions=[merged],
                            nested=True,
                        ),
                    )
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


# A lookup in one of these needs parentheses.
NEEDS_PARENTHESES = (
    exp.Binary,
    exp.Between,
    exp.In,
    exp.Exists,
    exp.Not,
    exp.BitwiseNot,
    exp.Case,
    exp.Cast,
    # DuckDB and Postgres write `a || b`. SQLGlot parenthesizes it only since 30.41.
    exp.Concat,
)


def add_parentheses(bracket: exp.Bracket) -> None:
    if isinstance(bracket.this, NEEDS_PARENTHESES):
        bracket.set("this", exp.Paren(this=bracket.this))


def set_container_type(bracket: exp.Bracket, dtype: t.Optional[exp.DataType]) -> None:
    """Tell SQLGlot's generator if a lookup reads a map key or an array position."""
    bracket.this.type = dtype
    add_parentheses(bracket)
    bracket.this.type = dtype


def write_positions(expression: exp.Expr, dialect: Dialect) -> None:
    """
    Write the numbers in lookups for a dialect that counts from 1, if the type is known.

    SQLGlot's generator would do the same later. But before 30.41, it replaces the types in some
    functions while it writes them, and also the ones in `(ARRAY[...])[1]` on Postgres.
    """
    if not dialect.INDEX_OFFSET:
        return
    generator = dialect.generator()
    # A new number is a copy of the old one, so the lookups in it come first.
    for bracket in reversed(list(expression.find_all(exp.Bracket))):
        # SQLGlot knows the type of `ARRAY[...]`. Replacing the types in it can even help, because
        # Postgres also calls `INT[][]` an `INT[]`.
        if bracket.this.is_type(*CONTAINER_TYPES) and not isinstance(bracket.this, exp.Array):
            bracket.set("expressions", generator.bracket_offset_expressions(bracket))
            bracket.set("offset", dialect.INDEX_OFFSET)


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
