# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

import typing as t

from sqlglot import expressions as exp
from sqlglot.helper import seq_get
from sqlglot.optimizer.annotate_types import TypeAnnotator


def _extract_struct_field_type(
    field: t.Optional[exp.Expression],
) -> t.Optional[exp.DataType]:
    if isinstance(field, exp.ColumnDef):
        field = field.kind
    return field if isinstance(field, exp.DataType) else None


def _extract_struct_fields_from_expr(
    expression: exp.Expression,
) -> t.Optional[t.List[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]]]:
    expr_type = expression.type
    if expr_type and expr_type.is_type(exp.DataType.Type.STRUCT):
        fields: t.List[t.Tuple[t.Optional[exp.Expression], t.Optional[exp.DataType]]] = []
        for field in expr_type.expressions:
            if isinstance(field, exp.ColumnDef):
                kind = field.kind if isinstance(field.kind, exp.DataType) else None
                fields.append((field.this, kind))
            elif isinstance(field, exp.DataType):
                fields.append((None, field))
            else:
                return None
        return fields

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


class ContainerTypeAnnotator(TypeAnnotator):
    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        super().__init__(*args, **kwargs)
        base_anonymous_spec = self.expression_metadata.get(exp.Anonymous)
        self._base_anonymous_annotator = (
            base_anonymous_spec.get("annotator") if base_anonymous_spec else None
        )
        base_array_spec = self.expression_metadata.get(exp.Array)
        self._base_array_annotator = base_array_spec.get("annotator") if base_array_spec else None
        self.expression_metadata = {
            **self.expression_metadata,
            exp.Anonymous: {
                "annotator": lambda annotator, expression: annotator._annotate_anonymous(expression)
            },
            exp.Array: {
                "annotator": lambda annotator, expression: annotator._annotate_array(expression)
            },
            exp.MapFromEntries: {
                "annotator": lambda annotator, expression: annotator._annotate_map_from_entries(
                    expression
                )
            },
        }

    def _annotate_bracket(self, expression: exp.Bracket) -> exp.Bracket:
        # SQLGlot infers array elements but not values read from typed map columns.
        # Propagate a copy of the value type so chained lookups retain container types
        # without reparenting schema AST nodes.
        container_type = expression.this.type
        if container_type and container_type.is_type(exp.DataType.Type.MAP):
            value_type = seq_get(container_type.expressions, 1)
            self._set_type(expression, value_type.copy() if value_type else None)
            return expression
        return super()._annotate_bracket(expression)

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

        if self._base_anonymous_annotator:
            self._base_anonymous_annotator(self, expression)
        else:
            self._set_type(expression, exp.DataType.Type.UNKNOWN)
        return expression

    def _annotate_array(self, expression: exp.Array) -> exp.Array:
        if self._base_array_annotator:
            self._base_array_annotator(self, expression)
        else:
            self._annotate_by_args(expression, "expressions", array=True)

        if len(expression.expressions) < 2:
            return expression

        merged_struct = self._merge_struct_array_elements(expression.expressions)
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

        if not struct_field_lists:
            return None

        arity = len(struct_field_lists[0])
        if arity == 0 or any(len(fields) != arity for fields in struct_field_lists):
            return None

        merged_fields: t.List[exp.Expression] = []
        for idx in range(arity):
            field_name = next(
                (fields[idx][0] for fields in struct_field_lists if fields[idx][0] is not None),
                None,
            )
            field_types = [fields[idx][1] for fields in struct_field_lists]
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
            arity = len(concrete[0].expressions)
            if arity == 0 or any(len(dt.expressions) != arity for dt in concrete):
                return exp.DataType(this=exp.DataType.Type.UNKNOWN)
            merged_struct_fields: t.List[exp.Expression] = []
            for idx in range(arity):
                field_nodes = [dt.expressions[idx] for dt in concrete]
                field_name = next(
                    (f.this for f in field_nodes if isinstance(f, exp.ColumnDef) and f.this),
                    None,
                )
                merged_field_type = self._merge_data_types(
                    [_extract_struct_field_type(f) for f in field_nodes]
                )
                if field_name is not None:
                    merged_struct_fields.append(
                        exp.ColumnDef(this=field_name.copy(), kind=merged_field_type)
                    )
                else:
                    merged_struct_fields.append(merged_field_type)
            return exp.DataType(
                this=exp.DataType.Type.STRUCT,
                expressions=merged_struct_fields,
                nested=True,
            )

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


def replace_id_value(
    node: exp.Expression, replacement_mapping: t.Dict[exp.Identifier, exp.Identifier]
) -> exp.Expression:
    if isinstance(node, exp.Identifier) and node in replacement_mapping:
        node = node.replace(replacement_mapping[node].copy())
    return node
