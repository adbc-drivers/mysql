// Copyright (c) 2025 ADBC Drivers Contributors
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

package mysql_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type MySQLIngestTestSuite struct {
	suite.Suite

	Quirks *MySQLQuirks
	mem    *memory.CheckedAllocator
	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
}

func (s *MySQLIngestTestSuite) SetupSuite() {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		s.T().Skip("MYSQL_DSN not set")
	}
	s.Quirks = &MySQLQuirks{dsn: dsn}
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	s.ctx = context.Background()
	s.driver = s.Quirks.SetupDriver(s.T())

	var err error
	s.db, err = s.driver.NewDatabaseWithContext(s.ctx, s.Quirks.DatabaseOptions())
	s.Require().NoError(err)
	s.cnxn, err = s.db.Open(s.ctx)
	s.Require().NoError(err)
}

func (s *MySQLIngestTestSuite) TearDownSuite() {
	if s.cnxn != nil {
		s.Require().NoError(s.cnxn.Close(s.ctx))
	}
	if s.db != nil {
		s.Require().NoError(s.db.Close(s.ctx))
	}
	if s.Quirks != nil {
		s.Quirks.TearDownDriver(s.T(), s.driver)
	}
	if s.mem != nil {
		s.mem.AssertSize(s.T(), 0)
	}
}

func (s *MySQLIngestTestSuite) getTableNames(testName string) []string {
	switch testName {
	case "TestConcurrentIngest":
		var names []string
		for i := range 5 {
			names = append(names, fmt.Sprintf("concurrent_ingest_%d", i))
		}
		return names
	case "TestLargeIngest":
		return []string{"large_ingest_test"}
	case "TestSchemaMismatch":
		return []string{"schema_mismatch_test"}
	case "TestIngestFallback":
		return []string{"fallback_ingest_test"}
	case "TestComplexTypes":
		return []string{"complex_types_ingest"}
	default:
		return nil
	}
}

func (s *MySQLIngestTestSuite) cleanupTables(testName string) {
	tables := s.getTableNames(testName)
	if len(tables) == 0 {
		return
	}

	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	for _, table := range tables {
		s.Require().NoError(stmt.SetSqlQuery(s.ctx, "DROP TABLE IF EXISTS "+table))
		_, _ = stmt.ExecuteUpdate(s.ctx)
	}
}

func (s *MySQLIngestTestSuite) BeforeTest(suiteName, testName string) {
	s.cleanupTables(testName)
}

func (s *MySQLIngestTestSuite) AfterTest(suiteName, testName string) {
	s.cleanupTables(testName)
}

// TestLargeIngest verifies that chunked ingestion works for datasets larger than BatchSize
func (s *MySQLIngestTestSuite) TestLargeIngest() {
	const numRows = 15000
	tableName := "large_ingest_test"

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32},
		{Name: "val", Type: arrow.BinaryTypes.String},
	}, nil)

	bldr := array.NewRecordBuilder(s.mem, schema)
	defer bldr.Release()

	for i := range numRows {
		bldr.Field(0).(*array.Int32Builder).Append(int32(i))
		bldr.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("value-%d", i))
	}

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, tableName))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeCreate))
	s.Require().NoError(stmt.Bind(s.ctx, rec))

	before := loadCount(s.T(), s.ctx, s.cnxn)
	n, err := stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	s.EqualValues(numRows, n)
	s.Equal(before+1, loadCount(s.T(), s.ctx, s.cnxn))

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT COUNT(*) FROM "+tableName))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()

	s.Require().True(rdr.Next())
	countRec := rdr.RecordBatch()
	s.Equal(int64(numRows), countRec.Column(0).(*array.Int64).Value(0))
}

// TestConcurrentIngest ensures that unique reader names prevent collisions during parallel ingestion
func (s *MySQLIngestTestSuite) TestConcurrentIngest() {
	const numThreads = 5
	const rowsPerThread = 100

	var wg sync.WaitGroup
	errs := make(chan error, numThreads)
	for i := range numThreads {
		cnxn, err := s.db.Open(s.ctx)
		s.Require().NoError(err)
		defer func() { s.NoError(cnxn.Close(s.ctx)) }()
		stmt, err := cnxn.NewStatement(s.ctx)
		s.Require().NoError(err)
		defer func() { s.NoError(stmt.Close(s.ctx)) }()
		schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
		bldr := array.NewRecordBuilder(s.mem, schema)
		defer bldr.Release()
		for r := range rowsPerThread {
			bldr.Field(0).(*array.Int32Builder).Append(int32(r))
		}
		rec := bldr.NewRecordBatch()
		defer rec.Release()
		s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, fmt.Sprintf("concurrent_ingest_%d", i)))
		s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeCreate))
		s.Require().NoError(stmt.Bind(s.ctx, rec))
		wg.Go(func() {
			n, err := stmt.ExecuteUpdate(s.ctx)
			if err == nil && n != rowsPerThread {
				err = fmt.Errorf("ingested %d rows, expected %d", n, rowsPerThread)
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		s.NoError(err)
	}
}

// TestSchemaMismatch verifies that appending data with extra columns returns an error
func (s *MySQLIngestTestSuite) TestSchemaMismatch() {
	tableName := "schema_mismatch_test"

	// Create table with 1 column
	schema1 := arrow.NewSchema([]arrow.Field{{Name: "col1", Type: arrow.PrimitiveTypes.Int32}}, nil)
	bldr1 := array.NewRecordBuilder(s.mem, schema1)
	defer bldr1.Release()
	bldr1.Field(0).(*array.Int32Builder).Append(1)
	rec1 := bldr1.NewRecordBatch()
	defer rec1.Release()

	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, tableName))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeCreate))
	s.Require().NoError(stmt.Bind(s.ctx, rec1))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)

	// Try to append with 2 columns
	schema2 := arrow.NewSchema([]arrow.Field{
		{Name: "col1", Type: arrow.PrimitiveTypes.Int32},
		{Name: "col2", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	bldr2 := array.NewRecordBuilder(s.mem, schema2)
	defer bldr2.Release()
	bldr2.Field(0).(*array.Int32Builder).Append(2)
	bldr2.Field(1).(*array.Int32Builder).Append(3)
	rec2 := bldr2.NewRecordBatch()
	defer rec2.Release()

	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeAppend))
	s.Require().NoError(stmt.Bind(s.ctx, rec2))
	_, err = stmt.ExecuteUpdate(s.ctx)

	s.Require().Error(err)
	var status adbc.Error
	s.Require().ErrorAs(err, &status)
	s.Equal(adbc.StatusAlreadyExists, status.Code)
	s.Contains(err.Error(), "Unknown column 'col2' in 'field list'")
}

// TestIngestFallback exercises INSERTs when the session cannot use LOAD DATA escaping.
func (s *MySQLIngestTestSuite) TestIngestFallback() {
	db, err := s.driver.NewDatabaseWithContext(s.ctx, s.Quirks.DatabaseOptions())
	s.Require().NoError(err)
	defer func() { s.NoError(db.Close(s.ctx)) }()

	cnxn, err := db.Open(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(cnxn.Close(s.ctx)) }()

	adminStmt, err := cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(adminStmt.Close(s.ctx)) }()

	s.Require().NoError(adminStmt.SetSqlQuery(s.ctx, "SET @adbc_old_sql_mode = @@SESSION.sql_mode"))
	_, err = adminStmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	s.Require().NoError(adminStmt.SetSqlQuery(s.ctx, "SET SESSION sql_mode = CONCAT(@@SESSION.sql_mode, ',NO_BACKSLASH_ESCAPES')"))
	_, err = adminStmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	defer func() {
		s.NoError(adminStmt.SetSqlQuery(s.ctx, "SET SESSION sql_mode = @adbc_old_sql_mode"))
		_, err := adminStmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	tableName := "fallback_ingest_test"
	schema := arrow.NewSchema([]arrow.Field{{Name: "col1", Type: arrow.PrimitiveTypes.Int32}}, nil)
	bldr := array.NewRecordBuilder(s.mem, schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int32Builder).Append(123)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	stmt, err := cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, tableName))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeCreate))
	s.Require().NoError(stmt.Bind(s.ctx, rec))

	// This should now use INSERT statements because LOAD DATA is disabled
	before := loadCount(s.T(), s.ctx, cnxn)
	affected, err := stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	s.EqualValues(1, affected)
	s.Equal(before, loadCount(s.T(), s.ctx, cnxn))

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT * FROM "+tableName))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next())
	s.Equal(int32(123), rdr.RecordBatch().Column(0).(*array.Int32).Value(0))
}

func (s *MySQLIngestTestSuite) TestComplexTypes() {
	tableName := "complex_types_ingest"

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32},
		{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us},
		{Name: "b", Type: arrow.FixedWidthTypes.Boolean},
	}, nil)

	bldr := array.NewRecordBuilder(s.mem, schema)
	defer bldr.Release()

	// 2026-03-13 12:00:00 UTC
	tsValue := int64(1773403200000000)

	bldr.Field(0).(*array.Int32Builder).Append(1)
	bldr.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(tsValue))
	bldr.Field(2).(*array.BooleanBuilder).Append(true)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, tableName))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeCreate))
	s.Require().NoError(stmt.Bind(s.ctx, rec))

	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT * FROM "+tableName))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next())

	recOut := rdr.RecordBatch()
	s.Equal(int32(1), recOut.Column(0).(*array.Int32).Value(0))
	s.Equal(arrow.Timestamp(tsValue), recOut.Column(1).(*array.Timestamp).Value(0))
	// MySQL TINYINT(1) used for boolean is returned as Int8 by the ADBC driver
	s.Equal(int8(1), recOut.Column(2).(*array.Int8).Value(0))
}

func TestMySQLIngestSuite(t *testing.T) {
	suite.Run(t, new(MySQLIngestTestSuite))
}

// loadCount checks that these tests exercise LOAD DATA rather than its fallback.
func loadCount(t *testing.T, ctx context.Context, conn adbc.ConnectionWithContext) int64 {
	t.Helper()
	stmt, err := conn.NewStatement(ctx)
	require.NoError(t, err)
	defer func() { assert.NoError(t, stmt.Close(ctx)) }()
	require.NoError(t, stmt.SetSqlQuery(ctx, "SHOW SESSION STATUS LIKE 'Com_load'"))
	rdr, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer rdr.Release()
	require.True(t, rdr.Next())
	n, err := strconv.ParseInt(rdr.RecordBatch().Column(1).(*array.String).Value(0), 10, 64)
	require.NoError(t, err)
	return n
}

func (s *MySQLIngestTestSuite) TestRoundTripValues() {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		{Name: "i16", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
		{Name: "i64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "u32", Type: arrow.PrimitiveTypes.Uint32, Nullable: true},
		{Name: "u64", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
		{Name: "day", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
		{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "clock", Type: arrow.FixedWidthTypes.Time64us, Nullable: true},
		{Name: "dec", Type: &arrow.Decimal128Type{Precision: 20, Scale: 4}, Nullable: true},
		{Name: "text'`", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "raw", Type: arrow.BinaryTypes.Binary, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(s.mem, schema)
	defer b.Release()
	b.Field(0).(*array.Int8Builder).Append(-128)
	b.Field(1).(*array.Int16Builder).Append(-32768)
	b.Field(2).(*array.Int64Builder).Append(-9223372036854775808)
	b.Field(3).(*array.Uint32Builder).Append(4294967295)
	b.Field(4).(*array.Uint64Builder).Append(18446744073709551615)
	b.Field(5).(*array.Date32Builder).Append(arrow.Date32FromTime(time.Date(2026, 3, 13, 0, 0, 0, 0, time.UTC)))
	ts := time.Date(2026, 3, 13, 12, 34, 56, 123456000, time.UTC)
	b.Field(6).(*array.TimestampBuilder).Append(arrow.Timestamp(ts.UnixMicro()))
	b.Field(7).(*array.Time64Builder).Append(arrow.Time64((12*3600+34*60+56)*1000000 + 123456))
	b.Field(8).(*array.Decimal128Builder).Append(decimal128.FromI64(1234567890123456789))
	text := "Mongolian Монгол 😀\tline\nback\\slash\r\b\x00\x1a\\N"
	raw := []byte{0, 0xff, 0x80, '\t', '\n', '\\', 'N'}
	b.Field(9).(*array.StringBuilder).Append(text)
	b.Field(10).(*array.BinaryBuilder).Append(raw)
	for _, field := range b.Fields() {
		field.AppendNull()
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()
	// Exercise both catalog qualification and quotes in identifiers.
	const table = "secondary.`round'trip``values`"
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "DROP TABLE IF EXISTS "+table))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	defer func() {
		s.NoError(stmt.SetSqlQuery(s.ctx, "DROP TABLE IF EXISTS "+table))
		_, err := stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, "round'trip`values"))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionValueIngestTargetCatalog, "secondary"))
	s.Require().NoError(stmt.Bind(s.ctx, rec))
	before := loadCount(s.T(), s.ctx, s.cnxn)
	n, err := stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	s.EqualValues(2, n)
	s.Equal(before+1, loadCount(s.T(), s.ctx, s.cnxn))
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT i8, i16, i64, u32, u64, CAST(day AS CHAR), CAST(ts AS CHAR), CAST(clock AS CHAR), CAST(`dec` AS CHAR), `text'```, HEX(raw) FROM "+table+" ORDER BY i8 IS NULL"))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next())
	out := rdr.RecordBatch()
	s.Require().EqualValues(2, out.NumRows())
	want := []string{"-128", "-32768", "-9223372036854775808", "4294967295", "18446744073709551615", "2026-03-13", "2026-03-13 12:34:56.123456", "12:34:56.123456", "123456789012345.6789", text, strings.ToUpper(hex.EncodeToString(raw))}
	for i, val := range want {
		s.Equal(val, out.Column(i).ValueStr(0), schema.Field(i).Name)
		s.True(out.Column(i).IsNull(1), schema.Field(i).Name)
	}
	s.False(rdr.Next())
	s.NoError(rdr.Err())
}

func (s *MySQLIngestTestSuite) TestWarningsAreErrors() {
	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "CREATE TEMPORARY TABLE ingest_warnings (id INT PRIMARY KEY)"))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	defer func() {
		s.NoError(stmt.SetSqlQuery(s.ctx, "DROP TEMPORARY TABLE ingest_warnings"))
		_, err := stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	rec, _, err := array.RecordFromJSON(s.mem, schema, strings.NewReader(`[{"id":1},{"id":1}]`))
	s.Require().NoError(err)
	defer rec.Release()
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, "ingest_warnings"))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeAppend))
	s.Require().NoError(stmt.Bind(s.ctx, rec))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().Error(err)
	var status adbc.Error
	s.Require().ErrorAs(err, &status)
	s.Equal(adbc.StatusIntegrity, status.Code)
	s.Contains(err.Error(), "Duplicate entry")
}

func (s *MySQLIngestTestSuite) TestStreamFailure() {
	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "CREATE TEMPORARY TABLE ingest_stream_failure (id INT)"))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	defer func() {
		s.NoError(stmt.SetSqlQuery(s.ctx, "DROP TEMPORARY TABLE ingest_stream_failure"))
		_, err := stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	sentinel := errors.New("ingest source failed")
	rr := array.ReaderFromIter(schema, func(yield func(arrow.RecordBatch, error) bool) { yield(nil, sentinel) })
	defer rr.Release()
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, "ingest_stream_failure"))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeAppend))
	s.Require().NoError(stmt.BindStream(s.ctx, rr))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().Error(err)
	s.Contains(err.Error(), sentinel.Error())
	// Rebinding immediately is safe because the producer has already exited.
	rec, _, err := array.RecordFromJSON(s.mem, schema, bytes.NewBufferString(`[{"id":7}]`))
	s.Require().NoError(err)
	defer rec.Release()
	s.Require().NoError(stmt.Bind(s.ctx, rec))
	n, err := stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	s.EqualValues(1, n)
}
