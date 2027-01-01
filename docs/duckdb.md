# Get started with DuckDB {#duckdb}

Run PySpark-style transformations locally with an in-memory database or your existing DuckDB connection. No credentials needed.

## 1. Install SQLFrame {#installation}

```bash
pip install "sqlframe[duckdb]"
```

## 2. Create a session {#creating-a-session}

Start in memory, connect to a database file, or keep your existing PySpark imports.

=== "In memory"

    ```python
    from sqlframe.duckdb import DuckDBSession

    session = DuckDBSession()
    ```

=== "Database file"

    ```python
    import duckdb
    from sqlframe.duckdb import DuckDBSession

    connection = duckdb.connect("analytics.duckdb")
    session = DuckDBSession(conn=connection)
    ```

=== "Existing connection"

    ```python
    import duckdb
    from sqlframe.duckdb import DuckDBSession

    connection = duckdb.connect(database=":memory:")
    session = DuckDBSession(conn=connection)
    ```

=== "PySpark imports"

    ```python
    from sqlframe import activate

    activate("duckdb")

    from pyspark.sql import SparkSession

    session = SparkSession.builder.getOrCreate()
    ```

!!! tip "Start with an in-memory database"
    The default session uses an in-memory DuckDB database. Pass a connection to keep data in a DuckDB file. See [activation configuration](configuration.md#activating-sqlframe) to supply a connection when keeping PySpark imports.

## 3. Run your first transformation {#first-transformation}

Create a small DataFrame, group by country, and calculate total revenue.

```python
df = session.createDataFrame(
    [("US", 120), ("UK", 80), ("US", 30)],
    ["country", "revenue"],
)
df.groupBy("country").sum("revenue").orderBy("country").show()
```

```text title="Output"
+---------+--------------+
| country | sum(revenue) |
+---------+--------------+
|    UK   |      80      |
|    US   |     150      |
+---------+--------------+
```

## Enabling SQLFrame

SQLFrame supports direct imports and activation of existing `pyspark.sql` imports.

### Direct imports {#import}

When converting a PySpark pipeline, replace `pyspark.sql` imports with `sqlframe.duckdb`. Some classes use a `DuckDB` prefix:

```python
from sqlframe.duckdb import DuckDBSession, DuckDBDataFrame
from sqlframe.duckdb import functions as F
```

### Keep your PySpark imports {#activate}

Use the **PySpark imports** tab above to activate SQLFrame before importing PySpark. `SparkSession` then refers to SQLFrame's `DuckDBSession`, and supported transformations run directly on DuckDB.

See the [activation guide](configuration.md#activating-sqlframe) for connection options, configuration, and scoped activation.

### Session time zone

`DuckDBSession.conf` supports `spark.sql.session.timeZone` for reading and setting the
DuckDB connection's time zone. The initial value comes from DuckDB, including any
setting on a supplied connection.

```python
session = (
    DuckDBSession.builder
    .config("spark.sql.session.timeZone", "Europe/Amsterdam")
    .getOrCreate()
)

time_zone = session.conf.get("spark.sql.session.timeZone")
session.conf.set("spark.sql.session.timeZone", "UTC")
```

Other Spark session configuration keys are not mapped to DuckDB by `conf`.

### Delta tables and SQL DDL

`session.sql("CREATE OR REPLACE TABLE ... USING delta LOCATION ...")` is not supported
by the DuckDB engine. DuckDB's Delta integration can read an existing table with
`session.read.format("delta").load(path)` when the required DuckDB extension is
available, but SQLFrame cannot register or write a Delta table through DuckDB.
Run Delta DDL in an engine with Delta table support.

`session.sql()` returns a lazy DataFrame for `SELECT` and query-backed
`CREATE TABLE ... AS SELECT` or `INSERT ... SELECT`. DDL/DML that must execute
immediately, including `CREATE TABLE` without `AS SELECT`, is not yet supported
through this method. Use the native engine connection for supported DuckDB DDL.

## Registering Python UDFs

Register a Python function with `session.udf.register`, then call it in SQL or with
`F.call_function`. The return type can be a SQLFrame type, a DuckDB type string, or
a native DuckDB type object.

```python
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from sqlframe.duckdb import types as T

session = DuckDBSession()

def shout(s: str) -> str:
    return s.upper() + "!"

session.udf.register("shout", shout, T.StringType())

df = session.createDataFrame([(1, "alice"), (2, "bob")], ["id", "name"])
df.select("id", F.call_function("shout", F.col("name")).alias("shouted")).show()
```

Omitting `returnType` or passing `None` defaults to `StringType()`, matching
PySpark's behavior for Python functions. Python return annotations do not override
this default. For a non-string result, pass the return type explicitly:

```python
session.udf.register("multiply", lambda x, y: x * y, T.IntegerType())
session.sql("SELECT multiply(2, 3)").show()
```

This changes earlier SQLFrame behavior, which inferred omitted return types from
Python annotations. Update existing registrations that relied on inference to
pass an explicit return type. SQLFrame scalar types and nested array, map, and
struct types are converted to DuckDB types during registration.

## Using DuckDB Unique Functions

DuckDB may have a function that isn't represented within the PySpark API. 
If that is the case, you can call it directly using PySpark [call_function](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.call_function.html) function.

```python
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F

session = DuckDBSession()
(
    session.table("example.table")
    .select(F.call_function("CURRENT_SETTING", F.lit("access_mode")).alias("access_mode_value"))
    .show()
)
```

## Example Usage

```python
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F

session = DuckDBSession()

df_employee = session.createDataFrame(
    [
        {"id": 1, "fname": "Jack", "lname": "Shephard", "age": 37, "store_id": 1},
        {"id": 2, "fname": "John", "lname": "Locke", "age": 65, "store_id": 2},
        {"id": 3, "fname": "Kate", "lname": "Austen", "age": 37, "store_id": 3},
        {"id": 4, "fname": "Claire", "lname": "Littleton", "age": 27, "store_id": 1},
        {"id": 5, "fname": "Hugo", "lname": "Reyes", "age": 29, "store_id": 3},
    ]
)
df_store = session.createDataFrame(
    [
        {"store_id": 1, "store_name": "The Hatch"},
        {"store_id": 2, "store_name": "The Pearl"},
        {"store_id": 3, "store_name": "The Swan"},
    ]
)

(
    df_employee
    .join(df_store, on="store_id")
    .groupBy("store_name")
    .agg(F.count("*").alias("total_employees"))
    .show()
)
```

## Supported PySpark API Methods

Find the full method lists, support notes, and SQLFrame-specific extensions in the
[DuckDB API reference](reference/duckdb.md).

- <span id="catalog-class"></span>[Catalog Class](reference/duckdb.md#catalog-class)
- <span id="column-class"></span>[Column Class](reference/duckdb.md#column-class)
- <span id="dataframe-class"></span>[DataFrame Class](reference/duckdb.md#dataframe-class)
- <span id="functions"></span>[Functions](reference/duckdb.md#functions)
- <span id="groupeddata-class"></span>[GroupedData Class](reference/duckdb.md#groupeddata-class)
- <span id="dataframereader-class"></span>[DataFrameReader Class](reference/duckdb.md#dataframereader-class)
- <span id="dataframewriter-class"></span>[DataFrameWriter Class](reference/duckdb.md#dataframewriter-class)
- <span id="sparksession-class"></span>[SparkSession Class](reference/duckdb.md#sparksession-class)
- <span id="datatypes"></span>[DataTypes](reference/duckdb.md#datatypes)
- <span id="window-class"></span>[Window Class](reference/duckdb.md#window-class)
- <span id="windowspec-class"></span>[WindowSpec Class](reference/duckdb.md#windowspec-class)

## Extra Functionality not Present in PySpark

SQLFrame supports the following extra functionality not in PySpark

### Table Class

SQLFrame provides a `Table` class that supports extra DML operations like `update` and `delete`. This class is returned when using the `table` function from the `DataFrameReader` class.

```python
import duckdb
from sqlframe.duckdb import DuckDBSession
    
conn = duckdb.connect(database=":memory:")
session = DuckDBSession(conn=conn)

df_employee = session.createDataFrame(
    [
        {"id": 1, "fname": "Jack", "lname": "Shephard", "age": 37, "store_id": 1},
        {"id": 2, "fname": "John", "lname": "Locke", "age": 65, "store_id": 2},
        {"id": 3, "fname": "Kate", "lname": "Austen", "age": 37, "store_id": 3},
        {"id": 4, "fname": "Claire", "lname": "Littleton", "age": 27, "store_id": 1},
        {"id": 5, "fname": "Hugo", "lname": "Reyes", "age": 29, "store_id": 3},
    ]
)

df_employee.write.mode("overwrite").saveAsTable("employee")

table_employee = session.table("employee")  # This object is of Type DuckDBTable
```

#### Lookup checks before a write

When SQLFrame corrects an array or map lookup in a write, it checks the affected conditions and stored
values against PySpark 4.3.0 behavior. For example, a correction in `where` can change which rows
receive every assignment in an `update`. A correction in one assignment also triggers checks on
the other assignments. If SQLFrame knows a function can give a different result
or has not verified that form of the function for DuckDB, it raises `ValueError` before sending the
write. The error identifies the expression and explains why the whole statement stopped. These
checks do not apply to reads or to writes with no lookup or lambda correction.

These checks include comparisons of stored and constructed arrays. For example, DuckDB can
round the SQL literal `0.1` to REAL inside `array_contains`. DuckDB versions before 2 can also
narrow a DOUBLE when comparing arrays. SQLFrame widens REAL elements to DOUBLE before those
comparisons, including inside nested arrays and lambdas. It stops unsafe decimal comparisons
before issuing the write.

On exact integers, unscaled `floor`, `ceil` and `round` preserve all the bits of a BIGINT. When
storing a whole floating result of those functions in DECIMAL, SQLFrame converts in-range values
through BIGINT so scaling does not lose digits. For example, `floor(9007199254740991.0)`
can be stored as `9007199254740991.00`. Unlike `floor` and `ceil`, `round` returns a DOUBLE for
a DOUBLE input. Its DECIMAL conversion follows the significant digits observed with PySpark 4.3.0
on Java 17, including near the BIGINT limits. For a DOUBLE value of `576460752303423616`,
storing `round(v)` gives `576460752303423620` on that JVM and `576460752303423600` on Java 21.
Storing `round(floor(v) + 0)` keeps the exact integer on both JVMs. Beyond BIGINT, SQLFrame
uses the binary spacing and integer arithmetic to avoid precision loss in DOUBLE text.
For example, `1.9342813113834084e25` rounds into DECIMAL as `19342813113834083000000000`
on the Java 17 reference, one billion below the Java 21 value.
A rounded DOUBLE NaN or infinity stores as NULL in DECIMAL.

SQLFrame preserves the integer result in comparisons and arithmetic, including after indexing
a constructed array or the result of `transform`. CASE and COALESCE combine integer
arrays before comparison or indexing without promoting their elements to DOUBLE. For example,
`floor(v) + 1` with `v = 9007199254740992.0` gives `9007199254740993`.

For unscaled `floor` and `ceil`, NaN becomes zero and NULL stays NULL. If a comparison,
an array or a calculation consumes the result, SQLFrame uses Spark's non-ANSI LONG
semantics. Infinities and out-of-range values clamp to the nearest signed 64-bit limit.
Integer arithmetic wraps at each operation. For example, subtracting one from the
minimum LONG gives the maximum LONG, so `floor(v) - 1 < 0` is false at that minimum.
Spark with ANSI enabled raises on overflow.

When an assignment stores just `floor(v)` or `ceil(v)`, DuckDB keeps its native result for
infinities and values outside the LONG range. Storing that direct result in an integer
column can raise a DuckDB conversion error during execution.

#### Update Statement
The `update` method of the `Table` class is equivalent to the `UPDATE table_name` statement used in standard `sql`.

```python
# Generates a `LazyExpression` object which can be executed using the `execute` method
update_expr = table_employee.update(
    set_={"age": table_employee["age"] + 1},
    where=table_employee["id"] == 1,
)

# Executes the update statement
update_expr.execute()

# Show the result
table_employee.show()
```

Output:
```
+----+--------+-----------+-----+----------+
| id | fname  |   lname   | age | store_id | 
+----+--------+-----------+-----+----------+
| 1  |  Jack  |  Shephard |  38 |    1     |
| 2  |  John  |   Locke   |  65 |    2     |
| 3  |  Kate  |   Austen  |  37 |    3     |
| 4  | Claire | Littleton |  27 |    1     |
| 5  |  Hugo  |   Reyes   |  29 |    3     |
+----+--------+-----------+-----+----------+
```
#### Delete Statement
The `delete` method of the `Table` class is equivalent to the `DELETE FROM table_name` statement used in standard `sql`.

```python
# Generates a `LazyExpression` object which can be executed using the `execute` method
delete_expr = table_employee.delete(
    where=table_employee["id"] == 1,
)

# Executes the delete statement
delete_expr.execute()

# Show the result
table_employee.show()
```

Output:
```
+----+--------+-----------+-----+----------+
| id | fname  |   lname   | age | store_id | 
+----+--------+-----------+-----+----------+
| 2  |  John  |   Locke   |  65 |    2     |
| 3  |  Kate  |   Austen  |  37 |    3     |
| 4  | Claire | Littleton |  27 |    1     |
| 5  |  Hugo  |   Reyes   |  29 |    3     |
+----+--------+-----------+-----+----------+
```
