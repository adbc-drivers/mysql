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

import uuid

import adbc_drivers_validation.tests.connection
import pytest
from adbc_drivers_validation.tests.connection import (
    TestConnection,  # noqa: F401
)

from . import mysql


def pytest_generate_tests(metafunc) -> None:
    quirks = [mysql.get_quirks(metafunc.config.getoption("vendor_version"))]
    return adbc_drivers_validation.tests.connection.generate_tests(quirks, metafunc)


@pytest.mark.parametrize("depth", ["tables", "all"])
def test_get_table_types(conn, driver, depth):
    if driver.name != "mysql":
        pytest.skip("MySQL-specific table types")

    assert conn.adbc_get_table_types() == [
        "BASE TABLE",
        "LOCAL TEMPORARY",
        "SYSTEM TABLE",
        "SYSTEM VIEW",
        "VIEW",
    ]

    def table_types(catalog, pattern, kinds):
        objects = (
            conn.adbc_get_objects(
                depth=depth,
                catalog_filter=catalog,
                table_name_filter=pattern,
                table_types_filter=kinds,
            )
            .read_all()
            .to_pylist()
        )
        return [
            (t["table_name"], t["table_type"])
            for obj in objects
            for schema in obj["catalog_db_schemas"]
            for t in schema["db_schema_tables"]
        ]

    catalog = conn.adbc_current_catalog
    prefix = "kind" + uuid.uuid4().hex
    table, view, temp = prefix + "_table", prefix + "_view", prefix + "_temp"
    base = (table, "BASE TABLE")
    expected_view = (view, "VIEW")
    with conn.cursor() as cursor:
        try:
            cursor.execute(f"CREATE TABLE {table} (id INT)")
            cursor.execute(f"CREATE VIEW {view} AS SELECT id FROM {table}")
            cursor.execute(f"CREATE TEMPORARY TABLE {temp} (id INT)")
            for kinds, expected in [
                (None, [base, expected_view]),
                (["TABLE"], [base]),
                (["BASE TABLE"], [base]),
                (["TABLE", "BASE TABLE"], [base]),
                (["VIEW"], [expected_view]),
                (["TABLE", "VIEW"], [base, expected_view]),
                (["LOCAL TEMPORARY"], []),
                (["SYSTEM TABLE"], []),
                (["unknown"], []),
            ]:
                assert table_types(catalog, prefix + "%", kinds) == expected
        finally:
            cursor.execute(f"DROP TEMPORARY TABLE IF EXISTS {temp}")
            cursor.execute(f"DROP VIEW IF EXISTS {view}")
            cursor.execute(f"DROP TABLE IF EXISTS {table}")

    assert table_types("information_schema", "TABLES", ["SYSTEM VIEW"]) == [
        ("TABLES", "SYSTEM VIEW")
    ]
    assert table_types("performance_schema", "session_status", ["SYSTEM TABLE"]) == [
        ("session_status", "SYSTEM TABLE")
    ]
