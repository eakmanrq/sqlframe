import datetime

import pytest
from sqlglot import expressions as exp

from sqlframe.base.column import Column
from sqlframe.standalone import functions as F
from sqlframe.standalone.window import Window


def test_simple():
    assert (F.col("cola") == 1).sql() == "cola = 1"


@pytest.mark.parametrize("value", [float("inf"), float("-inf")])
def test_compare_infinity(value):
    assert (F.col("cola") == value).sql() == f"cola = CAST('{value}' AS FLOAT)"


def test_neq():
    assert (F.col("cola") != 1).sql() == "cola <> 1"


def test_gt():
    assert (F.col("cola") > 1).sql() == "cola > 1"


def test_lt():
    assert (F.col("cola") < 1).sql() == "cola < 1"


def test_le():
    assert (F.col("cola") <= 1).sql() == "cola <= 1"


def test_ge():
    assert (F.col("cola") >= 1).sql() == "cola >= 1"


def test_and():
    assert (
        (F.col("cola") == F.col("colb")) & (F.col("colc") == F.col("cold"))
    ).sql() == "(cola = colb AND colc = cold)"


def test_or():
    assert (
        (F.col("cola") == F.col("colb")) | (F.col("colc") == F.col("cold"))
    ).sql() == "(cola = colb OR colc = cold)"


def test_rand():
    assert (F.col("cola") | (True & F.col("colb"))).sql() == "(cola OR (TRUE AND colb))"


def test_ror():
    assert (F.col("cola") & (True | F.col("colb"))).sql() == "(cola AND (TRUE OR colb))"


def test_compare_comparisons():
    assert (F.col("cola") == (F.col("colb") > 1)).sql() == "cola = (colb > 1)"
    assert ((F.col("cola") > 1) != F.col("colb")).sql() == "(cola > 1) <> colb"
    assert (F.col("cola") > 1).eqNullSafe(F.col("colb")).sql() == (
        "(cola > 1) IS NOT DISTINCT FROM colb"
    )


def test_binary_expr_operands():
    assert (F.expr("cola + 1") * 2).sql() == "((cola + 1) * 2)"
    assert (2 * F.expr("cola + 1")).sql() == "(2 * (cola + 1))"
    assert (F.col("cola") & F.expr("colb OR colc")).sql() == "(cola AND (colb OR colc))"
    assert (1 - F.expr("cola - colb")).sql() == "(1 - (cola - colb))"
    assert (1 / F.expr("cola / colb")).sql() == "(1 / (cola / colb))"
    assert (True & F.expr("cola OR colb")).sql() == "(TRUE AND (cola OR colb))"
    assert (False | F.expr("cola AND colb")).sql() == "(FALSE OR (cola AND colb))"


def test_inverse_binary_op_wraps_both_operands():
    assert (
        F.col("cola").inverse_binary_op(exp.Mul, F.expr("colb + 1"), paren=True).sql()
        == "((colb + 1) * cola)"
    )
    assert (
        F.expr("cola + 1").inverse_binary_op(exp.Mul, F.expr("colb + 2"), paren=True).sql()
        == "((colb + 2) * (cola + 1))"
    )
    assert (
        F.expr("cola OR colb").inverse_binary_op(exp.And, F.expr("colc OR cold"), paren=True).sql()
        == "((colc OR cold) AND (cola OR colb))"
    )


def test_not_operands():
    assert ((~F.col("cola")) == F.col("colb")).sql() == "(NOT (cola)) = colb"
    assert (F.col("colb") == (~F.col("cola"))).sql() == "colb = (NOT (cola))"
    assert ((~F.col("cola")) <= True).sql() == "(NOT (cola)) <= TRUE"
    assert (~F.col("cola")).eqNullSafe(False).sql() == "(NOT (cola)) IS NOT DISTINCT FROM FALSE"

    assert (F.col("cola").isNotNull() == F.col("colb")).sql() == "(NOT cola IS NULL) = colb"
    assert (F.col("colb") == F.col("cola").isNotNull()).sql() == "colb = (NOT cola IS NULL)"
    assert (F.col("cola").isNotNull() <= True).sql() == "(NOT cola IS NULL) <= TRUE"
    assert (
        F.col("cola").isNotNull().eqNullSafe(False).sql()
        == "(NOT cola IS NULL) IS NOT DISTINCT FROM FALSE"
    )

    assert (F.expr("NOT cola") == F.col("colb")).sql() == "(NOT cola) = colb"
    assert (F.expr("NOT cola") <= True).sql() == "(NOT cola) <= TRUE"
    assert F.expr("NOT cola").eqNullSafe(False).sql() == "(NOT cola) IS NOT DISTINCT FROM FALSE"

    # NOT binds tighter than AND/OR, so connectors should not add extra parens
    assert ((~F.col("cola")) & F.col("colb")).sql() == "(NOT (cola) AND colb)"
    assert (
        F.col("cola").isNotNull() & F.col("colb").isNotNull()
    ).sql() == "(NOT cola IS NULL AND NOT colb IS NULL)"
    assert (F.expr("NOT cola") | F.col("colb")).sql() == "(NOT cola OR colb)"


def test_predicate_operands():
    assert (F.col("cola").between(1, 2) == F.col("flag")).sql() == "(cola BETWEEN 1 AND 2) = flag"
    assert (F.col("flag") == F.col("cola").between(1, 2)).sql() == "flag = (cola BETWEEN 1 AND 2)"
    assert (
        F.col("cola").between(1, 2).eqNullSafe(True).sql()
        == "(cola BETWEEN 1 AND 2) IS NOT DISTINCT FROM TRUE"
    )

    assert (F.col("cola").isin(1, 2) == F.col("flag")).sql() == "(cola IN (1, 2)) = flag"
    assert (F.col("flag") == F.col("cola").isin(1, 2)).sql() == "flag = (cola IN (1, 2))"
    assert (
        F.col("cola").isin(1, 2).eqNullSafe(True).sql()
        == "(cola IN (1, 2)) IS NOT DISTINCT FROM TRUE"
    )

    assert (F.expr("EXISTS (SELECT 1)") == F.col("flag")).sql() == "(EXISTS(SELECT 1)) = flag"

    # Quantified comparisons ANY/ALL must stay unwrapped on the RHS of comparisons
    assert (F.col("cola") == F.expr("ANY (SELECT 1)")).sql() == "cola = ANY (SELECT 1)"
    assert (F.col("cola") == F.expr("ALL (SELECT 1)")).sql() == "cola = ALL (SELECT 1)"

    # Predicates bind tighter than AND/OR, so connectors should not add extra parens
    assert (F.col("cola").between(1, 2) & F.col("flag")).sql() == "(cola BETWEEN 1 AND 2 AND flag)"
    assert (F.col("cola").isin(1, 2) | F.col("flag")).sql() == "(cola IN (1, 2) OR flag)"
    assert (F.expr("EXISTS (SELECT 1)") & F.col("flag")).sql() == "(EXISTS(SELECT 1) AND flag)"


def test_bitwise_not_operands():
    assert (F.bitwise_not("cola") + 1).sql() == "((~cola) + 1)"
    assert (1 + F.bitwise_not("cola")).sql() == "(1 + (~cola))"
    assert (F.bitwise_not("cola") * 2).sql() == "((~cola) * 2)"
    assert (F.bitwise_not("cola") == 0).sql() == "(~cola) = 0"

    assert F.bitwise_not(F.expr("cola + 1")).sql() == "~(cola + 1)"
    assert (F.bitwise_not(F.expr("cola + 1")) * 2).sql() == "((~(cola + 1)) * 2)"
    assert F.bitwise_not(F.col("cola") + 1).sql() == "~(cola + 1)"
    assert F.bitwise_not(F.bitwise_not("cola")).sql() == "~(~cola)"
    assert F.bitwise_not(F.lit(-1)).sql() == "~(-1)"

    assert (F.expr("~cola") + 1).sql() == "((~cola) + 1)"
    assert (F.expr("~cola") * 2).sql() == "((~cola) * 2)"
    assert (F.expr("~cola") == 0).sql() == "(~cola) = 0"


def test_signed_literals_stay_unwrapped():
    assert (F.col("cola") == -1).sql() == "cola = -1"
    assert (F.col("cola") + (-1)).sql() == "(cola + -1)"
    assert ((-1) + F.col("cola")).sql() == "(-1 + cola)"
    pos_cls = getattr(exp, "Pos", None)
    if pos_cls is not None:
        assert (F.col("cola") == Column(pos_cls(this=exp.Literal.number(1)))).sql() == "cola = +1"


def test_compound_operands_in_column_methods():
    assert F.expr("flag OR a > 2").isNull().sql() == "(flag OR a > 2) IS NULL"
    assert F.expr("flag OR a > 2").isNotNull().sql() == "NOT (flag OR a > 2) IS NULL"
    assert (
        F.expr("flag OR a > 2").isNotNull().sql(dialect="clickhouse")
        == "NOT ((flag OR a > 2) IS NULL)"
    )
    assert F.expr("NOT flag").isNull().sql() == "(NOT flag) IS NULL"
    assert (F.col("a") + 1).isNull().sql() == "(a + 1) IS NULL"
    assert (F.col("a") + 1).isNotNull().sql() == "NOT (a + 1) IS NULL"

    assert F.expr("flag OR a > 2").isin(True).sql() == "(flag OR a > 2) IN (TRUE)"
    assert F.expr("NOT flag").isin(True, False).sql() == "(NOT flag) IN (TRUE, FALSE)"
    assert (F.col("a") + 1).isin(1, 2).sql() == "(a + 1) IN (1, 2)"

    assert (
        F.expr("flag OR a > 2").between(False, True).sql()
        == "(flag OR a > 2) BETWEEN FALSE AND TRUE"
    )
    assert (
        F.col("a").between(F.expr("b AND c"), F.expr("d AND e")).sql()
        == "a BETWEEN (b AND c) AND (d AND e)"
    )
    assert (
        F.col("a").between(F.expr("b + 1"), F.expr("c + 2")).sql()
        == "a BETWEEN (b + 1) AND (c + 2)"
    )
    assert F.col("a").between(-5, -1).sql() == "a BETWEEN -5 AND -1"
    assert (F.col("a") + 1).between(
        F.col("b") - 1, F.col("c") + 1
    ).sql() == "(a + 1) BETWEEN (b - 1) AND (c + 1)"

    assert F.expr("a || b")[0].sql() == "(a || b)[0]"
    assert F.expr("a || b").getItem(0).sql() == "(a || b)[0]"
    assert F.col("cola")[0][1].sql() == "cola[0][1]"
    assert (
        F.when(F.lit(True), F.col("a")).otherwise(F.col("b"))[0].sql()
        == "(CASE WHEN TRUE THEN a ELSE b END)[0]"
    )
    assert F.col("a").cast("ARRAY<INT>")[0].sql() == "(CAST(a AS ARRAY<INT>))[0]"

    assert F.expr("a || b").like("foo%").sql() == "(a || b) LIKE 'foo%'"
    assert F.expr("a || b").ilike("foo%").sql() == "(a || b) ILIKE 'foo%'"
    assert F.expr("a || b").rlike("foo").sql() == "(a || b) RLIKE 'foo'"


def test_mod():
    assert (F.col("cola") % 2).sql() == "(cola % 2)"


def test_add():
    assert (F.col("cola") + 1).sql() == "(cola + 1)"


def test_sub():
    assert (F.col("cola") - 1).sql() == "(cola - 1)"


def test_mul():
    assert (F.col("cola") * 2).sql() == "(cola * 2)"


def test_div():
    assert (F.col("cola") / 2).sql() == "(cola / 2)"


def test_radd():
    assert (1 + F.col("cola")).sql() == "(1 + cola)"


def test_rsub():
    assert (1 - F.col("cola")).sql() == "(1 - cola)"


def test_rmul():
    assert (1 * F.col("cola")).sql() == "(1 * cola)"


def test_rdiv():
    assert (1 / F.col("cola")).sql() == "(1 / cola)"


def test_pow():
    assert (F.col("cola") ** 2).sql() == "POWER(cola, 2)"
    assert ((F.col("cola") + 1).alias("x") ** 2).sql() == "POWER((cola + 1), 2)"
    assert (F.col("cola") ** F.col("colb").alias("y")).sql() == "POWER(cola, colb)"


def test_rpow():
    assert (2 ** F.col("cola")).sql() == "POWER(2, cola)"
    assert (2 ** (F.col("cola") + 1).alias("x")).sql() == "POWER(2, (cola + 1))"


def test_invert():
    assert (~F.col("cola")).sql() == "NOT (cola)"


def test_invert_conjuction():
    assert (~(F.col("cola") | F.col("colb"))).sql() == "NOT ((cola OR colb))"


def test_paren():
    assert ((F.col("cola") - F.col("colb")) / F.col("colc")).sql() == "((cola - colb) / colc)"


def test_implicit_paren():
    assert (F.col("cola") - F.col("colb") / F.col("colc")).sql() == "(cola - (colb / colc))"


def test_startswith():
    assert (F.col("cola").startswith("test")).sql() == "STARTSWITH(cola, 'test')"


def test_endswith():
    assert (F.col("cola").endswith("test")).sql() == "ENDSWITH(cola, 'test') AS endswith__cola__"


def test_rlike():
    assert (F.col("cola").rlike("foo")).sql() == "cola RLIKE 'foo'"


def test_like():
    assert (F.col("cola").like("foo%")).sql() == "cola LIKE 'foo%'"


def test_ilike():
    assert (F.col("cola").ilike("foo%")).sql() == "cola ILIKE 'foo%'"


def test_substring():
    assert (F.col("cola").substr(2, 3)).sql() == "SUBSTRING(cola, 2, 3)"


def test_getitem_slice():
    assert F.col("cola")[1:3].sql() == "SUBSTRING(cola, 1, 3)"
    with pytest.raises(ValueError):
        F.col("cola")[1:3:2]
    for open_ended in (slice(None, 3), slice(1, None), slice(None, None)):
        with pytest.raises(TypeError):
            F.col("cola")[open_ended]


def test_isin():
    assert (F.col("cola").isin([1, 2, 3])).sql() == "cola IN (1, 2, 3)"
    assert (F.col("cola").isin(1, 2, 3)).sql() == "cola IN (1, 2, 3)"


def test_isin_columns():
    assert (F.col("cola").isin(F.col("colb"), 1)).sql() == "cola IN (colb, 1)"
    assert (F.col("cola").isin([F.col("colb"), F.col("colc")])).sql() == "cola IN (colb, colc)"


@pytest.mark.parametrize("value", [float("inf"), float("-inf")])
def test_isin_infinity(value):
    assert F.col("cola").isin([value, 2.0]).sql() == f"cola IN (CAST('{value}' AS FLOAT), 2.0)"


def test_asc():
    assert (F.col("cola").asc()).sql() == "cola ASC"


def test_desc():
    assert (F.col("cola").desc()).sql() == "cola DESC"


def test_asc_nulls_first():
    assert (F.col("cola").asc_nulls_first()).sql() == "cola ASC"


def test_asc_nulls_last():
    assert (F.col("cola").asc_nulls_last()).sql() == "cola ASC NULLS LAST"


def test_desc_nulls_first():
    assert (F.col("cola").desc_nulls_first()).sql() == "cola DESC NULLS FIRST"


def test_desc_nulls_last():
    assert (F.col("cola").desc_nulls_last()).sql() == "cola DESC"


def test_when_otherwise():
    assert (F.when(F.col("cola") == 1, 2)).sql() == "CASE WHEN cola = 1 THEN 2 END AS when__cola__"
    assert (
        F.col("cola").when(F.col("cola") == 1, 2)
    ).sql() == "CASE WHEN cola = 1 THEN 2 END AS when__cola__"
    assert (
        F.when(F.col("cola") == 1, 2).when(F.col("colb") == 2, 3)
    ).sql() == "CASE WHEN cola = 1 THEN 2 WHEN colb = 2 THEN 3 END AS when__cola__"
    assert (
        F.col("cola").when(F.col("cola") == 1, 2).when(F.col("colb") == 2, 3).sql()
        == "CASE WHEN cola = 1 THEN 2 WHEN colb = 2 THEN 3 END AS when__cola__"
    )
    assert (
        F.when(F.col("cola") == 1, 2).when(F.col("colb") == 2, 3).otherwise(4).sql()
        == "CASE WHEN cola = 1 THEN 2 WHEN colb = 2 THEN 3 ELSE 4 END AS when__cola__"
    )


def test_is_null():
    assert (F.col("cola").isNull()).sql() == "cola IS NULL"


def test_is_not_null():
    assert (F.col("cola").isNotNull()).sql() == "NOT cola IS NULL"


def test_cast():
    assert (F.col("cola").cast("INT")).sql() == "CAST(cola AS INT)"


def test_alias():
    assert (F.col("cola").alias("new_name")).sql() == "cola AS new_name"


def test_between():
    assert (F.col("cola").between(1, 3)).sql() == "cola BETWEEN 1 AND 3"
    assert (F.col("cola").between(10.1, 12.1)).sql() == "cola BETWEEN 10.1 AND 12.1"
    assert (
        F.col("cola").between(datetime.date(2022, 1, 1), datetime.date(2022, 3, 1))
    ).sql() == "cola BETWEEN CAST('2022-01-01' AS DATE) AND CAST('2022-03-01' AS DATE)"
    assert (
        (
            F.col("cola").between(
                datetime.datetime(2022, 1, 1, 1, 1, 1), datetime.datetime(2022, 3, 1, 1, 1, 1)
            )
        ).sql()
        == "cola BETWEEN CAST('2022-01-01 01:01:01' AS TIMESTAMP) AND CAST('2022-03-01 01:01:01' AS TIMESTAMP)"
    )


def test_over():
    assert (
        (
            F.sum("cola").over(
                Window.partitionBy("colb")
                .orderBy("colc")
                .rowsBetween(-1, Window.unboundedFollowing)
            )
        ).sql()
        == "SUM(cola) OVER (PARTITION BY colb ORDER BY colc ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING)"
    )
    assert (
        (
            F.sum("cola").over(
                Window.partitionBy("colb")
                .orderBy("colc")
                .rangeBetween(-1, Window.unboundedFollowing)
            )
        ).sql()
        == "SUM(cola) OVER (PARTITION BY colb ORDER BY colc RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING)"
    )


def test_get_item():
    assert F.col("cola").getItem(1).sql() == "cola[1]"


def test_get_item_with_array_syntax():
    assert F.col("cola")[1].sql() == "cola[1]"


def test_get_item_with_one_based_dialect():
    assert F.col("a")[0].sql(dialect="postgres") == "a[1]"
    assert F.lit({10: 1})[10].sql(dialect="duckdb").endswith("[10]")


def test_get_item_by_key_with_array_syntax():
    assert F.lit({"key": "value"})["key"].sql() == "MAP('key', 'value')['key']"


def test_contains():
    assert F.col("cola").contains("foo").sql() == "CONTAINS(cola, 'foo')"
