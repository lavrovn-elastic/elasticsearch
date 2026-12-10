# ES|QL ClickHouse data source

Reads ClickHouse tables and views from ES|QL as datasets, over the ClickHouse HTTP interface.

## Usage

```
PUT /_query/data_source/clickhouse_prod
{
  "type": "clickhouse",
  "settings": {
    "url": "https://clickhouse.example.com:8443",
    "username": "esql_reader",
    "password": "...",
    "database": "logs"
  }
}

PUT /_query/dataset/service_logs
{
  "data_source": "clickhouse_prod",
  "resource": "clickhouse://service_logs",
  "settings": { "timestamp_column": "event_time" }
}

FROM service_logs | WHERE level == "ERROR" | STATS count = COUNT(*) BY service
```

| Setting    | Required | Notes                                                                       |
|------------|----------|-----------------------------------------------------------------------------|
| `url`      | yes      | `http` or `https` URL of the HTTP interface; no credentials, query or fragment |
| `username` | no       | Defaults to `default`                                                       |
| `password` | no       | Stored encrypted; never returned or logged                                  |
| `database` | no       | Used when the resource names only a table                                   |

A dataset's `resource` is `clickhouse://table` or `clickhouse://database/table`. Its one setting,
`timestamp_column`, names a `Date`, `DateTime` or `DateTime64` column that is read as `@timestamp`, the time
column Kibana and other time-based ES|QL consumers expect. The table must not have its own `@timestamp` column then.
To rename other columns or pre-filter rows, create a ClickHouse view and point the dataset at it.

Use a dedicated user with `readonly = 1` and `SELECT` on only the tables the datasets expose. The connector sends no
query settings, so read-only users work.

## How it reads

- Planning runs `DESCRIBE TABLE ... FORMAT JSONEachRow` and keeps each column's ClickHouse type in the plan.
- Execution sends one `SELECT <columns> FROM <table> [LIMIT n] FORMAT ArrowStream` with only the columns the query
  uses and its row limit, and converts the Arrow batches to pages as they stream in.
- The SQL is built from backtick-quoted identifiers and fixed per-type templates. No user text is sent as SQL.
- Filters, aggregations and sorts are not pushed down yet; ES|QL applies them to the rows read.

## Types

| ClickHouse                                             | ES\|QL                    |
|--------------------------------------------------------|---------------------------|
| `Int8`–`Int32`, `UInt8`, `UInt16`                       | `integer`                 |
| `Int64`, `UInt32`                                      | `long`                    |
| `UInt64`, `Float32`, `Float64`, `Decimal*`              | `double`                  |
| `Bool`                                                 | `boolean`                 |
| `String`                                               | `keyword`                 |
| `Date`, `Date32`, `DateTime`, `DateTime64(0..3)`        | `date` (UTC)              |
| `DateTime64(4..9)`                                     | `date_nanos` (UTC)        |
| anything else (`UUID`, `IPv4`, `Enum`, `Array`, `Map`, ...) | `keyword`, as ClickHouse prints it |

`Nullable(...)` and `LowCardinality(...)` are unwrapped. Every column is nullable.

## Limitations

- No filter, aggregation or `SORT` pushdown, so a query without a `LIMIT` reads every row of the table.
- One split per query; ClickHouse parallelizes the read on its side.
- TLS uses the JVM truststore; there is no setting for a custom CA or client certificate.
- Arrays and maps are read as one keyword value, not as multi-valued fields.
