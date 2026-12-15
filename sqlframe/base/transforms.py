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


class ContainerTypeAnnotator(TypeAnnotator):
    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        super().__init__(*args, **kwargs)
        self.expression_metadata = {
            **self.expression_metadata,
            exp.MapFromEntries: {
                "annotator": lambda annotator, expression: annotator._annotate_map_from_entries(
                    expression
                )
            },
        }

    def _annotate_bracket(self, expression: exp.Bracket) -> exp.Bracket:
        # SQLGlot infers array elements but not values read from typed map columns.
        # Propagate the value type so chained lookups retain their container types.
        container_type = expression.this.type
        if container_type and container_type.is_type(exp.DataType.Type.MAP):
            self._set_type(expression, seq_get(container_type.expressions, 1))
            return expression
        return super()._annotate_bracket(expression)

    def _annotate_map_from_entries(self, expression: exp.MapFromEntries) -> exp.MapFromEntries:
        map_type = exp.DataType(this=exp.DataType.Type.MAP)
        arg = expression.this
        arg_type = arg.type if arg else None
        if arg_type and arg_type.is_type(exp.DataType.Type.ARRAY):
            element_type = seq_get(arg_type.expressions, 0)
            if (
                isinstance(element_type, exp.DataType)
                and element_type.is_type(exp.DataType.Type.STRUCT)
                and len(element_type.expressions) >= 2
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
