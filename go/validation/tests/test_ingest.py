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

import adbc_drivers_validation.tests.ingest
import pytest

from . import mysql


def pytest_generate_tests(metafunc) -> None:
    quirks = [mysql.get_quirks(metafunc.config.getoption("vendor_version"))]
    adbc_drivers_validation.tests.ingest.generate_tests(
        quirks,
        metafunc,
        ingest_mode_queries={"ingest/string", "ingest/string:insert"},
        ingest_dictionary_queries={
            "ingest/string",
            "ingest/string:insert",
            "ingest/large_string",
            "ingest/large_string:insert",
        },
        long_value_queries={
            "ingest/string",
            "ingest/string:insert",
            "ingest/binary",
            "ingest/binary:insert",
        },
    )
    if quirks[0].name == "mysql" and "query" not in metafunc.fixturenames:
        metafunc.parametrize("ingest_method", ["load_data", "insert"], indirect=True)


@pytest.fixture
def ingest_method(request):
    if hasattr(request, "param"):
        return request.param
    query = request.node.callspec.params.get("query")
    if (
        query is not None
        and (statement := query.metadata().setup.statement)
        and (option := statement.options.get("mysql.ingest.method"))
    ):
        return option.apply
    return "auto"


@pytest.fixture
def conn_factory(conn_factory, ingest_method):
    def factory():
        connection = conn_factory()
        make_cursor = connection.cursor

        def cursor(*args, **kwargs):
            cursor = make_cursor(*args, **kwargs)
            cursor.adbc_statement.set_options(**{"mysql.ingest.method": ingest_method})
            return cursor

        connection.cursor = cursor
        return connection

    return factory


@pytest.fixture
def conn(conn_factory):
    with conn_factory() as connection:
        yield connection


class TestIngest(adbc_drivers_validation.tests.ingest.TestIngest):
    def test_temporary_get_objects(self, driver, conn_factory, query) -> None:
        if driver.vendor_name == "MySQL":
            pytest.xfail(
                reason="MySQL INFORMATION_SCHEMA.TABLES does not list temporary tables: "
                "https://dev.mysql.com/doc/refman/9.7/en/information-schema-tables-table.html"
            )
        super().test_temporary_get_objects(driver, conn_factory, query)
