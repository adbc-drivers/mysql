# Copyright (c) 2025-2026 ADBC Drivers Contributors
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

import functools
import re
from pathlib import Path

from adbc_drivers_validation import model, quirks


class MySQLQuirks(model.DriverQuirks):
    name = "mysql"
    driver = "adbc_driver_mysql"
    driver_name = "ADBC Driver Foundry Driver for MySQL"
    vendor_name = "MySQL"
    vendor_version = re.compile(r"9\.7\.[0-9] \(MySQL Community Server - GPL\)")
    short_version = "9.7"
    features = model.DriverFeatures(
        connection_get_table_schema=True,
        connection_transactions=True,
        get_objects=True,
        get_objects_constraints_foreign=False,
        get_objects_constraints_primary=False,
        get_objects_constraints_unique=False,
        get_objects_tabletypes_filter=True,
        metadata_type_name=True,
        statement_bind=True,
        statement_bulk_ingest=True,
        statement_bulk_ingest_catalog=True,
        statement_bulk_ingest_schema=False,
        statement_bulk_ingest_temporary=True,
        statement_execute_schema=True,
        statement_get_parameter_schema=False,
        statement_prepare=True,
        statement_rows_affected=True,
        statement_rows_affected_ddl=True,
        quirk_bulk_ingest_temporary_shares_namespace=True,
        current_catalog="db",  # MySQL treats databases as catalogs (also JDBC behavior)
        current_schema="",  # getSchemas() returns empty - no schema concept (also JDBC behavior)
        secondary_catalog="secondary",
        secondary_catalog_schema="",
        supported_info_fields={
            "sql_schema_term": "",
            "sql_catalog_term": "database",
        },
        supported_xdbc_fields=[
            "xdbc_data_type",
            "xdbc_type_name",
            "xdbc_column_size",
            "xdbc_decimal_digits",
            "xdbc_num_prec_radix",
            "xdbc_nullable",
            "xdbc_column_def",
            "xdbc_sql_data_type",
            "xdbc_datetime_sub",
            "xdbc_char_octet_length",
            "xdbc_is_nullable",
            "xdbc_is_autoincrement",
            "xdbc_is_generatedcolumn",
        ],
    )
    setup = model.DriverSetup(
        database={
            "uri": model.FromEnv("MYSQL_DSN"),
        },
        connection={},
        statement={},
    )

    @property
    def field_metadata_prefix(self) -> str:
        return "MYSQL"

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries/mysql",)

    @functools.cached_property
    def query_set(self) -> model.QuerySet:
        query_set = super().query_set
        queries = query_set.queries.copy()
        for name, query in query_set.queries.items():
            # Default MYSQL:type to the lowercase SQL label while preserving
            # the original spelling for documentation.
            tags = query.metadata().tags
            if tags.field_type_name is None and tags.sql_type_name:
                override = {"tags": {"field-type-name": tags.sql_type_name.lower()}}
                query = model.Query(
                    name=name,
                    query=query.query,
                    metadata_paths=[override, *(query.metadata_paths or [])],
                )
                queries[name] = query

            if self.name != "mysql" or not isinstance(query.query, model.IngestQuery):
                continue
            for method, label in [("load_data", "LOAD DATA"), ("insert", "INSERT")]:
                variant_name = name if method == "load_data" else f"{name}:insert"
                metadata = {
                    "setup": {
                        "statement": {
                            "options": {
                                "mysql.ingest.method": {
                                    "apply": method,
                                    "revert": "auto",
                                },
                            },
                        },
                    },
                    "tags": {"variant": label},
                }
                queries[variant_name] = model.Query(
                    name=variant_name,
                    query=query.query,
                    metadata_paths=[metadata, *(query.metadata_paths or [])],
                )
        return model.QuerySet(queries=queries)

    def bind_parameter(self, index: int) -> str:
        return "?"

    def is_table_not_found(self, table_name: str, error: Exception) -> bool:
        # Check if the error indicates a table not found condition
        error_str = str(error).lower()
        return (
            "table" in error_str
            and (
                "does not exist" in error_str
                or "doesn't exist" in error_str
                or "not found" in error_str
            )
            and table_name.lower() in error_str
        )

    def query_override(self, context: str, default: str) -> str:
        if context == "TestStatement.sample_table":
            return "CREATE TABLE `sample_table` (id INT, value TEXT)"
        if context == "TestConnection.test_get_table_schema_catalog":
            return default.replace("VARCHAR", "VARCHAR(255)")
        return super().query_override(context, default)

    def quote_one_identifier(self, identifier: str) -> str:
        identifier = identifier.replace("`", "``")
        return f"`{identifier}`"

    def split_statement(self, statement: str) -> list[str]:
        return quirks.split_statement(statement)

    def qualify_temp_table(self, _cursor, name: str) -> list[str]:
        return [name]


class MariaDBQuirks(MySQLQuirks):
    name = "mariadb"
    vendor_version = "12.2.2-MariaDB-ubu2404 (mariadb.org binary distribution)"
    short_version = "12.2"

    setup = model.DriverSetup(
        database={
            "uri": model.FromEnv("MARIADB_DSN"),
            "mysql.vendor": "mariadb",
        },
        connection={},
        statement={},
    )

    @property
    def queries_paths(self) -> tuple[Path]:
        return super().queries_paths + (
            Path(__file__).parent.parent / "queries/mariadb",
        )


class DatabendQuirks(MySQLQuirks):
    name = "databend"
    vendor_name = "Databend"
    short_version = "1.2.881"
    vendor_version = re.compile(rf"v{re.escape(short_version)}(?:[-+].*)?\Z")
    # Databend's MySQL wire protocol does not support prepared statements,
    # so bind-based validation cases must be skipped. The current driver also
    # uses prepared/parameterized statements for table schema lookup and bulk
    # ingest, and the shared GetObjects fixtures depend on ingest for setup, so
    # those capabilities have to be disabled in validation too.
    features = MySQLQuirks.features.with_values(
        connection_get_table_schema=False,
        get_objects=False,
        get_objects_tabletypes_filter=False,
        supported_xdbc_fields=[],
        statement_bind=False,
        statement_bulk_ingest=False,
        statement_bulk_ingest_catalog=False,
        statement_bulk_ingest_temporary=False,
        statement_execute_schema=False,
        statement_prepare=False,
        quirk_statement_rows_affected_dml_returns_zero=True,
        current_catalog="default",
    )

    setup = model.DriverSetup(
        database={
            "uri": model.FromEnv("DATABEND_DSN"),
            "mysql.vendor": "databend",
        },
        connection={},
        statement={},
    )

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries/databend",)


@functools.cache
def get_quirks(test_config: str) -> model.DriverQuirks:
    if test_config == "mysql":
        return MySQLQuirks()
    elif test_config == "mariadb":
        return MariaDBQuirks()
    elif test_config == "databend":
        return DatabendQuirks()
    else:
        raise ValueError(f"unsupported test config: {test_config}")
