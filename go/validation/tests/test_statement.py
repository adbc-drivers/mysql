# Copyright (c) 2025 ADBC Drivers Contributors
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

import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import adbc_driver_manager
import adbc_drivers_validation.tests.statement
import pytest
from adbc_drivers_validation.tests.statement import (
    TestStatement,  # noqa: F401
)

from . import mysql


def pytest_generate_tests(metafunc) -> None:
    quirks = [mysql.get_quirks(metafunc.config.getoption("vendor_version"))]
    return adbc_drivers_validation.tests.statement.generate_tests(quirks, metafunc)


@pytest.mark.parametrize("streaming", [False, True], ids=["execute", "stream"])
def test_cancel_active_query(conn_factory, request, streaming):
    if request.config.getoption("vendor_version") != "mysql":
        pytest.skip("requires MySQL process list and KILL QUERY")

    first_batch = Event()
    with (
        conn_factory() as target,
        conn_factory() as observer,
        target.cursor() as cursor,
        observer.cursor() as monitor,
        ThreadPoolExecutor(max_workers=1) as executor,
    ):
        cursor.execute("SELECT CONNECTION_ID()")
        (session_id,) = cursor.fetchone()
        cursor.fetchall()
        with pytest.raises(adbc_driver_manager.Error):
            cursor.adbc_cancel()

        # Large rows force the server to send data before the final sleep.
        query = "SELECT /* cancel_test */ 1 FROM DUAL WHERE SLEEP(30) = 0"
        if streaming:
            query = (
                "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL "
                "SELECT n+1 FROM seq WHERE n < 512) "
                "SELECT /* cancel_test */ REPEAT('x', 4096), "
                "IF(n = 512, SLEEP(30), 0) FROM seq"
            )
            cursor.adbc_statement.set_options(**{"adbc.statement.batch_size": "1"})

        def execute():
            cursor.execute(query)
            for _ in cursor.fetch_record_batch():
                first_batch.set()

        running = executor.submit(execute)
        if streaming:
            assert first_batch.wait(10)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            monitor.execute(
                f"SELECT INFO FROM information_schema.PROCESSLIST WHERE ID = {session_id}"
            )
            row = monitor.fetchone()
            if row and "cancel_test" in (row[0] or ""):
                break
            time.sleep(0.05)
        else:
            pytest.fail("target query never appeared in the process list")
        cursor.adbc_cancel()
        with pytest.raises(
            (adbc_driver_manager.Error, OSError), match="(?i)interrupted"
        ) as interrupted:
            running.result(timeout=5)
        if isinstance(interrupted.value, adbc_driver_manager.Error):
            assert (
                interrupted.value.status_code
                == adbc_driver_manager.AdbcStatusCode.CANCELLED
            )
        monitor.execute(
            f"SELECT INFO FROM information_schema.PROCESSLIST WHERE ID = {session_id}"
        )
        assert monitor.fetchone() == (None,)
        cursor.execute("SELECT CONNECTION_ID(), 1")
        assert cursor.fetchone() == (session_id, 1)
        with target.cursor() as replacement:
            replacement.execute("SELECT 2")
            with pytest.raises(adbc_driver_manager.Error) as stale:
                cursor.adbc_cancel()
            assert (
                stale.value.status_code
                == adbc_driver_manager.AdbcStatusCode.INVALID_STATE
            )
            assert replacement.fetchone() == (2,)
