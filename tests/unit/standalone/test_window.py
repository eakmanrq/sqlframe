import pytest

from sqlframe.standalone import functions as F
from sqlframe.standalone.window import Window, WindowSpec


@pytest.mark.parametrize(
    "func, expected",
    [
        (WindowSpec().partitionBy(F.col("cola"), F.col("colb")), "OVER (PARTITION BY cola, colb)"),
        (Window.partitionBy(F.col("cola"), F.col("colb")), "OVER (PARTITION BY cola, colb)"),
        (WindowSpec().orderBy("cola", "colb"), "OVER (ORDER BY cola, colb)"),
        (Window.orderBy("cola", "colb"), "OVER (ORDER BY cola, colb)"),
        (Window.partitionBy(F.size("cola")), "OVER (PARTITION BY SIZE(cola))"),
        (Window.partitionBy(F.size("cola").alias("n")), "OVER (PARTITION BY SIZE(cola))"),
        (
            Window.orderBy(F.size("cola"), F.abs("colb").desc()),
            "OVER (ORDER BY SIZE(cola), ABS(colb) DESC)",
        ),
        (Window.orderBy([F.size("cola").alias("n"), "colb"]), "OVER (ORDER BY SIZE(cola), colb)"),
        (WindowSpec().rowsBetween(3, 5), "OVER (ROWS BETWEEN 3 FOLLOWING AND 5 FOLLOWING)"),
        (Window.rowsBetween(3, 5), "OVER (ROWS BETWEEN 3 FOLLOWING AND 5 FOLLOWING)"),
        (WindowSpec().rangeBetween(3, 5), "OVER (RANGE BETWEEN 3 FOLLOWING AND 5 FOLLOWING)"),
        (Window.rangeBetween(3, 5), "OVER (RANGE BETWEEN 3 FOLLOWING AND 5 FOLLOWING)"),
        (
            Window.rowsBetween(Window.unboundedPreceding, 2),
            "OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING)",
        ),
        (
            Window.rowsBetween(1, Window.unboundedFollowing),
            "OVER (ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)",
        ),
        (
            Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing),
            "OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
        ),
        (
            Window.rowsBetween(-1, Window.currentRow),
            "OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
        ),
        (
            Window.rowsBetween(-1, 2),
            "OVER (ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)",
        ),
        (
            Window.rowsBetween(-2, -1),
            "OVER (ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)",
        ),
        (
            Window.rangeBetween(Window.unboundedPreceding, 2),
            "OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING)",
        ),
        (
            Window.rangeBetween(1, Window.unboundedFollowing),
            "OVER (RANGE BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)",
        ),
        (
            Window.rangeBetween(Window.unboundedPreceding, Window.unboundedFollowing),
            "OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
        ),
    ],
)
def test_window_spec_partition_by(func, expected):
    assert func.sql() == expected


@pytest.mark.parametrize("window", [Window, WindowSpec])
@pytest.mark.parametrize("method", ["partitionBy", "orderBy"])
@pytest.mark.parametrize("cols", [(), ([],), ((),)])
def test_window_empty_columns(window, method, cols):
    assert getattr(window(), method)(*cols).sql() == "OVER ()"


@pytest.mark.parametrize("method", ["partitionBy", "orderBy"])
@pytest.mark.parametrize("cols", [(), ([],), ((),)])
def test_window_empty_columns_preserve_existing_spec(method, cols):
    original = Window.partitionBy("cola").orderBy("colb").rowsBetween(-1, 1)
    expected = original.sql()

    result = getattr(original, method)(*cols)

    assert result is not original
    assert result.sql() == expected
    assert original.sql() == expected
