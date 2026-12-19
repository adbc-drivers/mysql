---
# Copyright (c) 2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
{}
---

{{ cross_reference|safe }}
# MySQL Driver {{ version }}

{{ heading|safe }}

This driver provides access to [MySQL][mysql], a free and
open-source relational database management system.

:::{note}
This driver has limited MariaDB compatibility through the shared MySQL protocol,
but compatibility and MariaDB-specific fixes are not guaranteed. Use the
{doc}`dedicated MariaDB driver </drivers/mariadb/index>`.
Testing and support will be removed in a future release.
:::

## Installation

The MySQL driver can be installed with [dbc](https://docs.columnar.tech/dbc):

```bash
dbc install mysql
```

## Connecting

To connect, edit the `uri` option below to match your environment and run the following:

```python
from adbc_driver_manager import dbapi

conn = dbapi.connect(
    driver="mysql", db_kwargs={"uri": "mysql://root@localhost:3306/demo"}
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers. See [adbc-quickstarts](https://github.com/columnar-tech/adbc-quickstarts).

### Connection String Format

Connection strings are passed with the `uri` option. The driver supports two formats:

#### MySQL URI Format (Recommended)

The standard MySQL URI format, following MySQL's official specification:

```text
mysql://[user[:[password]]@]host[:port][/schema][?attribute1=value1&attribute2=value2...]
```

Examples:

- `mysql://localhost/mydb`
- `mysql://user:pass@localhost:3306/mydb`
- `mysql://user:pass@host/db?charset=utf8mb4&timeout=30s`
- `mysql://user@(/path/to/socket.sock)/db` (Unix domain socket)
- `mysql://user@localhost/mydb` (no password)

URI Components:
- `scheme`: `mysql://` (required)
- `user`: Optional (for authentication)
- `password`: Optional (for authentication, requires user)
- `host`: Required (must be explicitly specified)
- `port`: Optional (defaults to 3306)
- `schema`: Optional (can be empty, MySQL database name)
- Query params: MySQL connection attributes

:::{note}
Reserved characters in URI elements must be URI-encoded. For example, `@` becomes `%40`. If you include a zone ID in an IPv6 address, the `%` character used as the separator must be replaced with `%25`.
:::

Unix Domain Sockets:
When connecting via Unix domain sockets, use the parentheses syntax to wrap the socket path: `mysql://user@(/path/to/socket.sock)/db`

For complete details, see MySQL's [URI-like connection string format](https://dev.mysql.com/doc/refman/8.4/en/connecting-using-uri-or-key-value-pairs.html#connecting-using-uri) and [Connection Parameters](https://dev.mysql.com/doc/refman/8.4/en/connecting-using-uri-or-key-value-pairs.html#connection-parameters-base) documentation.

#### Go MySQL Driver DSN Format (Alternative)

The driver also accepts the [Go MySQL Driver DSN format](https://github.com/go-sql-driver/mysql?tab=readme-ov-file#dsn-data-source-name):

```text
[username[:password]@][protocol[(address)]]/dbname[?param1=value1&...&paramN=valueN]
```

Examples:

- `user:pass@tcp(localhost:3306)/mydb`
- `user@tcp(127.0.0.1:3306)/mydb`
- `user:pass@unix(/tmp/mysql.sock)/mydb`

### OpenID Connect Authentication

To authenticate with an OpenID Connect token, set the `mysql.auth.oidc.token` option to the token. The server must support it, such as through the `authentication_openid_connect` plugin in MySQL or `authentication_jwt` users in StarRocks.

```python
from adbc_driver_manager import dbapi

con = dbapi.connect(
    driver="mysql",
    db_kwargs={
        "uri": "mysql://user@host:3306/mydb?tls=true",
        "mysql.auth.oidc.token": token,
    },
)
```

- TLS with server verification is required. `tls=skip-verify` and `tls=preferred` are rejected.
- The server's certificate must be trusted by the system. On Linux, a private CA can be trusted by setting the `SSL_CERT_FILE` environment variable to its certificate file before starting the process.
- Unix sockets are not supported.
- If a password is also set, it is ignored.
- The token is fixed when the database is opened. Once it expires, new connections fail and the database must be reopened with a new token.

## Feature & Type Support

{{ features|safe }}

### Catalog and Schema Support

MySQL only has databases. The driver treats MySQL databases as catalogs and leaves schemas empty. To explicitly specify the database name when querying the catalog, bulk ingesting, or in other operations, pass it as the ADBC catalog.

### Table Types

`GetTableTypes` returns `BASE TABLE`, `LOCAL TEMPORARY`, `SYSTEM TABLE`, `SYSTEM VIEW`, and `VIEW` in that order.
`GetObjects` accepts the JDBC filter `TABLE` as an alias for `BASE TABLE`. Both filters return `BASE TABLE` in the `table_type` field.
It reports base tables in `mysql`, `performance_schema`, and `sys` as `SYSTEM TABLE`.
Temporary tables are absent from `GetObjects` because [MySQL omits them from `INFORMATION_SCHEMA.TABLES`](https://dev.mysql.com/doc/refman/9.7/en/information-schema-tables-table.html).

### Native Type Names

Each Arrow field returned by `ExecuteQuery`, `ExecuteSchema`, and `GetTableSchema`
includes the lowercase MySQL type name in `MYSQL:type`. For example, `VARCHAR(100)`,
`INT UNSIGNED`, and `DECIMAL(10, 2)` report `varchar`, `int unsigned`, and `decimal`.
Decimal precision and scale are available separately in `sql.precision` and `sql.scale`.

Query results reflect the type reported by the MySQL protocol. For example, a
`POINT` column reports `geometry` in query results and `point` in `GetTableSchema`.

### Booleans

MySQL stores `BOOLEAN` columns as `TINYINT(1)`, which are returned as `int8` by default. To return them as `bool`, set `mysql.query.tinyint1_type` to `bool` when creating the database. This applies to query results and `GetTableSchema`. The option always decides, so the Go MySQL driver's `tinyInt1IsBool` parameter is ignored in the URI.

- Only signed `TINYINT(1)` columns are affected. `TINYINT(1) UNSIGNED` and other `TINYINT` columns are unchanged.
- Any non-zero value is returned as `true`, so values other than 0 and 1 can't be read back.
- Boolean expressions, such as `a > b`, still return integers, because the server reports them as integer types.
- `GetObjects` still reports the column's type name as `tinyint`.

### Bulk Ingestion

Bulk ingestion uses `LOAD DATA LOCAL INFILE` when the server enables
`local_infile` and the session does not use `NO_BACKSLASH_ESCAPES`. Otherwise,
it uses batched `INSERT` statements. Select a method explicitly with the
`mysql.ingest.method` statement option.

Server warnings are reported as errors. An unsuccessful load may have inserted
some rows.

### Substrait

The driver accepts Substrait plans via `AdbcStatementSetSubstraitPlan` by translating them to SQL. The supported relations, expressions, functions and types are listed in the driver's [Substrait dialect](https://github.com/adbc-drivers/mysql/blob/main/go/substrait_dialect.yaml). Plans that use anything else return `ADBC_STATUS_NOT_IMPLEMENTED`, and malformed plans return `ADBC_STATUS_INVALID_ARGUMENT`.

In addition, the following restrictions apply, which a dialect can't express:

- A plan is a `RelRoot` over any combination of `FilterRel`s, `FetchRel`s, `SortRel`s and `ProjectRel`s over a `ReadRel` over a `NamedTable`, whose name is either `[table]` (resolved against the current database) or `[database, table]`. The `ReadRel`'s projection must select at least one column, and only top-level columns. Its `best_effort_filter` is applied in full if all of it is supported, and ignored otherwise.
- A `FetchRel`'s offset and count must be integer literals (or null).
- Output column names must be unique, ignoring case.
- Types can't have type variations.
- Only `boolean`, `i8`, `i16`, `i32`, `i64`, `fp32` and `fp64` (except infinity and NaN), `decimal` and `date` (from 1000-01-01 to 9999-12-31) values can be literals. Null literals can have any supported type.
- Comparisons, IN lists (`SingularOrList` and `MultiOrList`) and switch expressions are supported for booleans, integers, floating point numbers, decimals, dates and timestamps, and the values compared must have the same type, including decimal precision and scale and timestamp precision.
- The results of an if or switch expression must all have the same type. Without an else, the expression is NULL when no branch is taken.
- Sort keys must have one of the types supported in comparisons. Sorts can't use the `CLUSTERED` direction or a comparison function.

Results are those of the generated SQL query, with the types MySQL reports for it, which may differ from the types in the plan. For example, a boolean expression comes back as an integer.

The column types and nullability in the `ReadRel`'s `base_schema` are not checked against the table, and filters and sorts rely on the declared types. They use the values stored in MySQL, which may differ from the declared types:

- A `boolean` column is usually a `TINYINT(1)` in MySQL, which can hold values other than 0 and 1. In expressions, any non-zero numeric value is true. This is done with a comparison, so filters and sorts on a `boolean` column can't use an index on it.
- Zero dates (e.g. `0000-00-00`) are compared and sorted as dates before any other date, and are never NULL in filters and sorts, including with `mysql.query.zero_datetime_behavior=convert_to_null`, which only converts them to NULL in results.

### Types

{{ types|safe }}

## Options

`mysql.ingest.method`
: **Values:** `auto`, `load_data`, `insert`. **Default:** `auto`. **Scope:** Statement.

  Setting `auto` uses `LOAD DATA LOCAL INFILE` when available and
  falls back to batched `INSERT` statements otherwise. Setting `insert`
  explicitly always uses batched `INSERT` statements. Setting `load_data`
  explicitly requires `local_infile` to be enabled and `NO_BACKSLASH_ESCAPES`
  to be disabled; it returns an error instead of falling back when these
  requirements are not met.

`mysql.query.tinyint1_type`
: **Values:** `int8`, `bool`. **Default:** `int8`.

  The Arrow type of signed `TINYINT(1)` columns, which is how MySQL stores `BOOLEAN`, in query results and `GetTableSchema`. It can only be set when the database is created. See [Booleans](#booleans).

`mysql.query.zero_datetime_behavior`
: **Values:** `error`, `convert_to_null`. **Default:** `error`.

  Control what to do with DATE and TIMESTAMP values that contain zero components in the date (e.g. `0000-00-00`), which MySQL allows for backwards compatibility. By default, this will error; `convert_to_null` will instead treat these values as equivalent to null.

`mysql.vendor`
: **Values:** `mysql`, `databend`, or another backend identifier. **Default:** `mysql`.

  Controls whether the driver injects MySQL's UTC session timezone parameter into the DSN. Leave this unset for MySQL to use MySQL's `time_zone`. Other non-MySQL backends, including Databend, still get UTC client-side timestamp parsing, but no session timezone parameter is injected.

## Compatibility

{{ compatibility_info|safe }}

## Previous Versions

To see documentation for previous versions of this driver, see the following:

- [v0.3.1](./v0.3.1.md)
- [v0.3.0](./v0.3.0.md)
- [v0.2.0](./v0.2.0.md)
- [v0.1.0](./v0.1.0.md)

{{ footnotes|safe }}

[mysql]: https://www.mysql.com/
