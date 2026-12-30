from unittest import mock

from sqlframe.base.table import WhenMatched
from sqlframe.databricks import DatabricksSession
from sqlframe.databricks import functions as F


def test_lookup_in_statement_is_unchanged():
    # Databricks counts from 0 like Spark.
    session = DatabricksSession(conn=mock.MagicMock())
    for table in ("t", "source"):
        session.catalog.add_table(table, {"id": "BIGINT", "a": "ARRAY<BIGINT>"})
    df, source = session.table("t"), session.table("source")
    value = F.concat(source.a, source.a)[1]

    delete = df.delete(F.concat(df.a, df.a)[1] == 3)
    merge = df.merge(source, df.a[0] == source.a[0], [WhenMatched().update({"id": value})])

    assert session._to_sql(delete.expression).endswith("WHERE CONCAT(`t`.`a`, `t`.`a`)[1] = 3")
    sql = session._to_sql(merge.expression)
    assert "ON `t`.`a`[0] = " in sql and "`id` = CONCAT(" in sql
