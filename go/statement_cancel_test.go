// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/adbc-drivers/driverbase-go/sqlwrapper"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/stretchr/testify/require"
)

func TestCancelControlConnection(t *testing.T) {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires MYSQL_DSN")
	}
	ctx := t.Context()
	db, err := NewMySQLDBFactory().CreateDB(ctx, "mysql", map[string]string{adbc.OptionKeyURI: dsn}, slog.Default())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	db.SetMaxOpenConns(1)
	session, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, session.Close()) }()
	tx, err := session.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	base := &sqlwrapper.ConnectionImplBase{Db: db}
	target := &mysqlConnectionImpl{ConnectionImplBase: base, vendor: OptionValueVendorMySQL}
	base.Derived = target
	require.NoError(t, tx.QueryRowContext(ctx, "SELECT CONNECTION_ID(), @@server_uuid").Scan(&target.sessionID, &target.serverUUID))
	stmt := &mysqlStatement{StatementImplBase: &sqlwrapper.StatementImplBase{Conn: base}}
	cancelCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	fallback := false
	cancel := func() { fallback = true }
	require.NoError(t, stmt.InterruptQuery(cancelCtx, cancel))
	require.False(t, fallback)
	var same bool
	require.NoError(t, tx.QueryRowContext(ctx, "SELECT CONNECTION_ID() = ?", target.sessionID).Scan(&same))
	require.True(t, same)
	target.serverUUID = "different-server"
	err = stmt.InterruptQuery(cancelCtx, cancel)
	var status adbc.Error
	require.ErrorAs(t, err, &status)
	require.Equal(t, adbc.StatusInvalidState, status.Code)
	require.True(t, fallback)
}
