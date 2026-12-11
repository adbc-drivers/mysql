// Copyright (c) 2025-2026 ADBC Drivers Contributors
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
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/validation"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	mysql "github.com/adbc-drivers/mysql"
)

// MySQLQuirks implements validation.DriverQuirks for MySQL ADBC driver
type MySQLQuirks struct {
	dsn string
	mem *memory.CheckedAllocator
}

func (q *MySQLQuirks) SetupDriver(t *testing.T) driverbase.DriverWithContext {
	q.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	return mysql.NewDriver(q.mem)
}

func (q *MySQLQuirks) TearDownDriver(t *testing.T, _ driverbase.DriverWithContext) {
	q.mem.AssertSize(t, 0)
}

func (q *MySQLQuirks) DatabaseOptions() map[string]string {
	return map[string]string{
		adbc.OptionKeyURI: q.dsn,
	}
}

func (q *MySQLQuirks) CreateSampleTable(tableName string, r arrow.RecordBatch) error {
	// Use standard database/sql to create table directly
	db, err := sql.Open("mysql", q.dsn)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, db.Close())
	}()

	// Drop table if it exists first to ensure clean state
	_, err = db.Exec("DROP TABLE IF EXISTS " + tableName)
	if err != nil {
		return fmt.Errorf("failed to drop existing table: %w", err)
	}

	// Build CREATE TABLE statement based on Arrow schema
	var createQuery strings.Builder
	createQuery.WriteString("CREATE TABLE ")
	createQuery.WriteString(tableName)
	createQuery.WriteString(" (")

	schema := r.Schema()
	for i, field := range schema.Fields() {
		if i > 0 {
			createQuery.WriteString(", ")
		}
		createQuery.WriteString(field.Name)
		createQuery.WriteString(" ")

		// Map Arrow types to MySQL types
		switch field.Type.ID() {
		case arrow.INT32:
			createQuery.WriteString("INT")
		case arrow.INT64:
			createQuery.WriteString("BIGINT")
		case arrow.STRING:
			createQuery.WriteString("VARCHAR(255)")
		case arrow.FLOAT32:
			createQuery.WriteString("FLOAT")
		case arrow.FLOAT64:
			createQuery.WriteString("DOUBLE")
		case arrow.BOOL:
			createQuery.WriteString("BOOLEAN")
		default:
			createQuery.WriteString("TEXT") // Default fallback
		}

		if !field.Nullable {
			createQuery.WriteString(" NOT NULL")
		}
	}
	createQuery.WriteString(")")

	_, err = db.Exec(createQuery.String())
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	// Insert data from Arrow record
	if r.NumRows() > 0 {
		// Insert each row separately to handle NULL values correctly
		for row := range r.NumRows() {
			var insertQuery strings.Builder
			insertQuery.WriteString("INSERT INTO ")
			insertQuery.WriteString(tableName)
			insertQuery.WriteString(" VALUES (")

			values := make([]any, r.NumCols())
			for col := range r.NumCols() {
				column := r.Column(int(col))
				if column.IsNull(int(row)) {
					values[col] = nil
				} else {
					// Extract value based on column type
					switch arr := column.(type) {
					case *array.Int32:
						values[col] = arr.Value(int(row))
					case *array.Int64:
						values[col] = arr.Value(int(row))
					case *array.String:
						values[col] = arr.Value(int(row))
					case *array.Float32:
						values[col] = arr.Value(int(row))
					case *array.Float64:
						values[col] = arr.Value(int(row))
					case *array.Boolean:
						values[col] = arr.Value(int(row))
					default:
						values[col] = fmt.Sprintf("%v", column)
					}
				}
			}

			// Build placeholders and collect non-null values for prepared statement
			var queryParams []any
			for i, val := range values {
				if i > 0 {
					insertQuery.WriteString(", ")
				}
				if val == nil {
					insertQuery.WriteString("NULL")
				} else {
					insertQuery.WriteString("?")
					queryParams = append(queryParams, val)
				}
			}
			insertQuery.WriteString(")")

			_, err = db.Exec(insertQuery.String(), queryParams...)
			if err != nil {
				return fmt.Errorf("failed to insert row %d: %w", row, err)
			}
		}
	}

	return nil
}

func (q *MySQLQuirks) DropTable(cnxn adbc.ConnectionWithContext, tblName string) error {
	ctx := context.Background()
	stmt, err := cnxn.NewStatement(ctx)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, stmt.Close(ctx))
	}()

	if err = stmt.SetSqlQuery(ctx, "DROP TABLE IF EXISTS "+tblName); err != nil {
		return err
	}

	_, err = stmt.ExecuteUpdate(ctx)
	return err
}

func (q *MySQLQuirks) SampleTableSchemaMetadata(tblName string, dt arrow.DataType) arrow.Metadata {
	// Return metadata that matches what our MySQL type converter actually returns
	metadata := map[string]string{}

	switch dt.ID() {
	case arrow.INT32:
		metadata["sql.column_name"] = "ints"
		metadata["sql.database_type_name"] = "int"
		metadata["sql.precision"] = "10"
		metadata["sql.scale"] = "0"
	case arrow.INT64:
		metadata["sql.column_name"] = "ints"
		metadata["sql.database_type_name"] = "bigint"
		metadata["sql.precision"] = "19"
		metadata["sql.scale"] = "0"
	case arrow.STRING:
		metadata["sql.column_name"] = "strings"
		metadata["sql.database_type_name"] = "varchar"
		metadata["sql.length"] = "255"
	case arrow.FLOAT32:
		metadata["sql.column_name"] = "floats"
		metadata["sql.database_type_name"] = "float"
	case arrow.FLOAT64:
		metadata["sql.column_name"] = "doubles"
		metadata["sql.database_type_name"] = "double"
	case arrow.BOOL:
		metadata["sql.column_name"] = "bools"
		metadata["sql.database_type_name"] = "tinyint"
	}

	return arrow.MetadataFrom(metadata)
}

func (q *MySQLQuirks) Alloc() memory.Allocator      { return q.mem }
func (q *MySQLQuirks) BindParameter(idx int) string { return "?" }
func (q *MySQLQuirks) QuoteTableName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func (q *MySQLQuirks) SupportsBulkIngest(string) bool              { return true }
func (q *MySQLQuirks) SupportsConcurrentStatements() bool          { return false }
func (q *MySQLQuirks) SupportsCurrentCatalogSchema() bool          { return true }
func (q *MySQLQuirks) SupportsExecuteSchema() bool                 { return true }
func (q *MySQLQuirks) SupportsGetSetOptions() bool                 { return true }
func (q *MySQLQuirks) SupportsGetTableSchema() bool                { return true }
func (q *MySQLQuirks) SupportsPartitionedData() bool               { return false }
func (q *MySQLQuirks) SupportsStatistics() bool                    { return false }
func (q *MySQLQuirks) SupportsTransactions() bool                  { return true }
func (q *MySQLQuirks) SupportsGetParameterSchema() bool            { return false }
func (q *MySQLQuirks) SupportsDynamicParameterBinding() bool       { return true }
func (q *MySQLQuirks) SupportsErrorIngestIncompatibleSchema() bool { return true }
func (q *MySQLQuirks) Catalog() string                             { return "db" }
func (q *MySQLQuirks) DBSchema() string                            { return "" }

func (q *MySQLQuirks) GetMetadata(code adbc.InfoCode) any {
	switch code {
	case adbc.InfoDriverName:
		return "ADBC Driver Foundry Driver for MySQL"
	case adbc.InfoDriverVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverArrowVersion:
		return "v18.9.0"
	case adbc.InfoVendorVersion:
		return regexp.MustCompile(`9\.7\.[0-9] \(MySQL Community Server - GPL\)`)
	case adbc.InfoVendorArrowVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverADBCVersion:
		return adbc.AdbcVersion1_1_0
	case adbc.InfoCode(flightsql.SqlInfoCatalogTerm):
		return "database"
	case adbc.InfoCode(flightsql.SqlInfoSchemaTerm):
		return ""
	case adbc.InfoVendorName:
		return "MySQL"
	case adbc.InfoVendorSql:
		return true
	case adbc.InfoVendorSubstrait:
		return true
	case adbc.InfoCode(504): // SQL_IDENTIFIER_QUOTE_CHAR
		return "`"
	}
	return nil
}

func withQuirks(t *testing.T, fn func(*MySQLQuirks)) {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		t.Skip("Set MYSQL_DSN environment variable for validation tests")
	}

	q := &MySQLQuirks{dsn: dsn}
	fn(q)
}

type MySQLStatementTests struct {
	validation.StatementTests
}

func (s *MySQLStatementTests) TestSqlIngestErrors() {
	s.T().Skip()
}

// TestValidation runs the comprehensive ADBC validation test suite
// This is the primary test that validates ADBC specification compliance
func TestValidation(t *testing.T) {
	withQuirks(t, func(q *MySQLQuirks) {
		t.Run("Database", func(t *testing.T) {
			suite.Run(t, &validation.DatabaseTests{Quirks: q})
		})
		t.Run("Connection", func(t *testing.T) {
			suite.Run(t, &validation.ConnectionTests{Quirks: q})
		})
		t.Run("Statement", func(t *testing.T) {
			suite.Run(t, &validation.StatementTests{Quirks: q})
		})
	})
}

// -------------------- Additional Tests --------------------

type MySQLTests struct {
	suite.Suite

	Quirks *MySQLQuirks

	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (s *MySQLTests) SetupTest() {
	var err error
	s.ctx = context.Background()
	s.driver = s.Quirks.SetupDriver(s.T())
	s.db, err = s.driver.NewDatabaseWithContext(s.ctx, s.Quirks.DatabaseOptions())
	s.NoError(err)
	s.cnxn, err = s.db.Open(s.ctx)
	s.NoError(err)
	s.stmt, err = s.cnxn.NewStatement(s.ctx)
	s.NoError(err)
}

func (s *MySQLTests) TearDownTest() {
	s.NoError(s.stmt.Close(s.ctx))
	s.NoError(s.cnxn.Close(s.ctx))
	s.Quirks.TearDownDriver(s.T(), s.driver)
	s.cnxn = nil
	s.NoError(s.db.Close(s.ctx))
	s.db = nil
	s.driver = nil
}

type selectCase struct {
	name     string
	query    string
	schema   *arrow.Schema
	expected string
}

func (s *MySQLTests) TestSelect() {
	// Create test table with various MySQL types including spatial
	s.NoError(s.stmt.SetSqlQuery(s.ctx, `
		CREATE TEMPORARY TABLE test_types (
			bool_col TINYINT(1),
			tinyint_col TINYINT,
			int_col INT,
			bigint_col BIGINT,
			float_col FLOAT,
			double_col DOUBLE,
			varchar_col VARCHAR(100),
			json_col JSON,
			enum_col ENUM('active', 'inactive'),
			point_col POINT,
			polygon_col POLYGON,
			geometry_col GEOMETRY,
			bit_col BIT(8),
			utinyint_col TINYINT UNSIGNED,
			usmallint_col SMALLINT UNSIGNED,
			uint_col INT UNSIGNED,
			ubigint_col BIGINT UNSIGNED
		)
	`))
	_, err := s.stmt.ExecuteUpdate(s.ctx)
	s.NoError(err)

	// Insert test data including spatial data
	s.NoError(s.stmt.SetSqlQuery(s.ctx, `
		INSERT INTO test_types VALUES (
			1, 42, 12345, 9876543210, 3.25, 6.75, 'hello world',
			'{"key": "value", "number": 42}', 'active',
			ST_GeomFromText('POINT(1 2)'),
			ST_GeomFromText('POLYGON((0 0, 0 3, 3 3, 3 0, 0 0))'),
			ST_GeomFromText('LINESTRING(0 0, 1 1, 2 2)'),
			b'10101010',
			200, 60000, 3000000000, 10000000000000000000
		)
	`))
	_, err = s.stmt.ExecuteUpdate(s.ctx)
	s.NoError(err)

	for _, testCase := range []selectCase{
		{
			name:  "boolean",
			query: "SELECT bool_col AS istrue FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "istrue",
					Type:     arrow.PrimitiveTypes.Int8,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "istrue",
						"sql.database_type_name": "TINYINT",
					}),
				},
			}, nil),
			expected: `[{"istrue": 1}]`,
		},
		{
			name:  "tinyint",
			query: "SELECT tinyint_col AS value FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Int8,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "TINYINT",
					}),
				},
			}, nil),
			expected: `[{"value": 42}]`,
		},
		{
			name:  "int32",
			query: "SELECT int_col AS theanswer FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "theanswer",
					Type:     arrow.PrimitiveTypes.Int32,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "theanswer",
						"sql.database_type_name": "INT",
					}),
				},
			}, nil),
			expected: `[{"theanswer": 12345}]`,
		},
		{
			name:  "int64",
			query: "SELECT bigint_col AS theanswer FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "theanswer",
					Type:     arrow.PrimitiveTypes.Int64,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "theanswer",
						"sql.database_type_name": "BIGINT",
					}),
				},
			}, nil),
			expected: `[{"theanswer": 9876543210}]`,
		},
		{
			name:  "float32",
			query: "SELECT float_col AS value FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Float32,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "FLOAT",
						"sql.precision":          "9223372036854775807",
						"sql.scale":              "9223372036854775807",
					}),
				},
			}, nil),
			expected: `[{"value": 3.25}]`,
		},
		{
			name:  "float64",
			query: "SELECT double_col AS value FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Float64,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "DOUBLE",
						"sql.precision":          "9223372036854775807",
						"sql.scale":              "9223372036854775807",
					}),
				},
			}, nil),
			expected: `[{"value": 6.75}]`,
		},
		{
			name:  "string",
			query: "SELECT varchar_col AS greeting FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "greeting",
					Type:     arrow.BinaryTypes.String,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "greeting",
						"sql.database_type_name": "VARCHAR",
					}),
				},
			}, nil),
			expected: `[{"greeting": "hello world"}]`,
		},
		{
			name:  "json",
			query: "SELECT json_col AS data FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "data",
					Type:     func() arrow.DataType { t, _ := extensions.NewJSONType(arrow.BinaryTypes.String); return t }(),
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "data",
						"sql.database_type_name": "JSON",
					}),
				},
			}, nil),
			expected: `[{"data": "{\"key\": \"value\", \"number\": 42}"}]`,
		},
		{
			name:  "enum",
			query: "SELECT enum_col AS status FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "status",
					Type:     arrow.BinaryTypes.String,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "status",
						"sql.database_type_name": "ENUM",
						"mysql.is_enum_set":      "true",
					}),
				},
			}, nil),
			expected: `[{"status": "active"}]`,
		},
		{
			name:  "point",
			query: "SELECT point_col AS location FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "location",
					Type:     arrow.BinaryTypes.Binary,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "location",
						"sql.database_type_name": "GEOMETRY",
						"mysql.is_spatial":       "true",
					}),
				},
			}, nil),
			expected: `[{"location": "AAAAAAEBAAAAAAAAAAAA8D8AAAAAAAAAQA=="}]`,
		},
		{
			name:  "polygon",
			query: "SELECT polygon_col AS area FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "area",
					Type:     arrow.BinaryTypes.Binary,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "area",
						"sql.database_type_name": "GEOMETRY",
						"mysql.is_spatial":       "true",
					}),
				},
			}, nil),
			expected: `[{"area": "AAAAAAEDAAAAAQAAAAUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAIQAAAAAAAAAhAAAAAAAAACEAAAAAAAAAIQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="}]`,
		},
		{
			name:  "geometry",
			query: "SELECT geometry_col AS shape FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "shape",
					Type:     arrow.BinaryTypes.Binary,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "shape",
						"sql.database_type_name": "GEOMETRY",
						"mysql.is_spatial":       "true",
					}),
				},
			}, nil),
			expected: `[{"shape": "AAAAAAECAAAAAwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAADwPwAAAAAAAPA/AAAAAAAAAEAAAAAAAAAAQA=="}]`,
		},
		{
			name:  "bit8",
			query: "SELECT bit_col AS bitvalue FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "bitvalue",
					Type:     arrow.BinaryTypes.Binary,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "bitvalue",
						"sql.database_type_name": "BIT",
					}),
				},
			}, nil),
			expected: `[{"bitvalue": "qg=="}]`,
		},
		{
			name:  "unsigned_tinyint",
			query: "SELECT utinyint_col AS value FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Uint8,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "TINYINT UNSIGNED",
					}),
				},
			}, nil),
			expected: `[{"value": 200}]`,
		},
		{
			name:  "unsigned_smallint",
			query: "SELECT usmallint_col AS value FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Uint16,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "SMALLINT UNSIGNED",
					}),
				},
			}, nil),
			expected: `[{"value": 60000}]`,
		},
		{
			name:  "unsigned_int",
			query: "SELECT uint_col AS value FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Uint32,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "INT UNSIGNED",
					}),
				},
			}, nil),
			expected: `[{"value": 3000000000}]`,
		},
		{
			name:  "unsigned_bigint",
			query: "SELECT ubigint_col AS value FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Uint64,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "BIGINT UNSIGNED",
					}),
				},
			}, nil),
			expected: `[{"value": 10000000000000000000}]`,
		},
	} {
		s.Run(testCase.name, func() {
			s.NoError(s.stmt.SetSqlQuery(s.ctx, testCase.query))

			rdr, rows, err := s.stmt.ExecuteQuery(s.ctx)
			s.NoError(err)
			defer rdr.Release()

			s.Truef(testCase.schema.Equal(rdr.Schema()), "expected: %s\ngot: %s", testCase.schema, rdr.Schema())
			s.Equal(int64(-1), rows)
			s.Truef(rdr.Next(), "no record, error? %s", rdr.Err())

			expectedRecord, _, err := array.RecordFromJSON(s.Quirks.Alloc(), testCase.schema, bytes.NewReader([]byte(testCase.expected)))
			s.NoError(err)
			defer expectedRecord.Release()

			rec := rdr.RecordBatch()
			s.NotNil(rec)

			s.Truef(array.RecordEqual(expectedRecord, rec), "expected: %s\ngot: %s", expectedRecord, rec)

			s.False(rdr.Next())
			s.NoError(rdr.Err())
		})
	}
}

type MySQLTestSuite struct {
	suite.Suite

	dsn    string
	mem    *memory.CheckedAllocator
	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (s *MySQLTestSuite) SetupSuite() {
	var err error
	s.dsn = os.Getenv("MYSQL_DSN")
	if s.dsn == "" {
		s.T().Skip("Set MYSQL_DSN environment variable")
	}

	s.ctx = context.Background()
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)

	s.driver = mysql.NewDriver(s.mem)
	s.db, err = s.driver.NewDatabaseWithContext(s.ctx, map[string]string{
		adbc.OptionKeyURI: s.dsn,
	})
	s.NoError(err)

	s.cnxn, err = s.db.Open(s.ctx)
	s.NoError(err)

	s.stmt, err = s.cnxn.NewStatement(s.ctx)
	s.NoError(err)
}

func (s *MySQLTestSuite) TearDownSuite() {
	if s.stmt != nil {
		s.NoError(s.stmt.Close(s.ctx))
	}
	if s.cnxn != nil {
		s.NoError(s.cnxn.Close(s.ctx))
	}
	if s.db != nil {
		s.NoError(s.db.Close(s.ctx))
	}
	s.mem.AssertSize(s.T(), 0)
}

func (s *MySQLTestSuite) TestCancelStreamingQuery() {
	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()
	s.Require().NoError(stmt.SetOption(s.ctx, "adbc.statement.batch_size", "1"))
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, `WITH RECURSIVE seq(n) AS (
 SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 512)
 SELECT REPEAT('x',4096), IF(n=512,SLEEP(30),0) FROM seq`))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next())
	s.Require().NoError(stmt.(driverbase.StatementCanceler).Cancel(s.ctx))
	for rdr.Next() {
	}
	var status adbc.Error
	s.Require().ErrorAs(rdr.Err(), &status)
	s.Equal(adbc.StatusCancelled, status.Code)
}

func (s *MySQLTestSuite) TestBulkIngestLoadData() {
	s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, "SELECT @@local_infile"))
	rdr, _, err := s.stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	s.Require().True(rdr.Next())
	enabled := rdr.RecordBatch().Column(0).ValueStr(0)
	rdr.Release()
	s.Require().Equal("1", enabled, "enable local_infile on the MySQL test server")

	loadCount := func() uint64 {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, "SHOW SESSION STATUS LIKE 'Com_load'"))
		rdr, _, err := s.stmt.ExecuteQuery(s.ctx)
		s.Require().NoError(err)
		defer rdr.Release()
		s.Require().True(rdr.Next())
		n, err := strconv.ParseUint(rdr.RecordBatch().Column(1).ValueStr(0), 10, 64)
		s.Require().NoError(err)
		return n
	}

	jsonType, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	s.Require().NoError(err)
	text := []string{"Монгол 😀\tline\nback\\slash\r\b\x00\x1a", "", array.NullValueStr, `\N`}
	binary := []string{"AP8JXA==", "", array.NullValueStr, "XE4="}
	columns := []struct {
		name   string
		dtype  arrow.DataType
		values []string
	}{
		{"row_id", arrow.PrimitiveTypes.Int32, []string{"0", "1", "2", "3"}},
		{"bool", arrow.FixedWidthTypes.Boolean, []string{"true", "false", array.NullValueStr, "true"}},
		{"i8", arrow.PrimitiveTypes.Int8, []string{"-128", "127", array.NullValueStr, "0"}},
		{"i16", arrow.PrimitiveTypes.Int16, []string{"-32768", "32767", array.NullValueStr, "0"}},
		{"i32", arrow.PrimitiveTypes.Int32, []string{"-2147483648", "2147483647", array.NullValueStr, "0"}},
		{"i64", arrow.PrimitiveTypes.Int64, []string{"-9223372036854775808", "9223372036854775807", array.NullValueStr, "0"}},
		{"u8", arrow.PrimitiveTypes.Uint8, []string{"255", "0", array.NullValueStr, "1"}},
		{"u16", arrow.PrimitiveTypes.Uint16, []string{"65535", "0", array.NullValueStr, "1"}},
		{"u32", arrow.PrimitiveTypes.Uint32, []string{"4294967295", "0", array.NullValueStr, "1"}},
		{"u64", arrow.PrimitiveTypes.Uint64, []string{"18446744073709551615", "0", array.NullValueStr, "1"}},
		{"f32", arrow.PrimitiveTypes.Float32, []string{"1.25", "-2.5", array.NullValueStr, "0"}},
		{"f64", arrow.PrimitiveTypes.Float64, []string{"1.23", "-4.56", array.NullValueStr, "0"}},
		{"text'`", arrow.BinaryTypes.String, text},
		{"large_text", arrow.BinaryTypes.LargeString, text},
		{"text_view", arrow.BinaryTypes.StringView, text},
		{"raw", arrow.BinaryTypes.Binary, binary},
		{"large_raw", arrow.BinaryTypes.LargeBinary, binary},
		{"raw_view", arrow.BinaryTypes.BinaryView, binary},
		{"fixed_raw", &arrow.FixedSizeBinaryType{ByteWidth: 4}, []string{"AP8JXA==", "QUJDRA==", array.NullValueStr, "AP8JXA=="}},
		{"day", arrow.FixedWidthTypes.Date32, []string{"2026-03-13", "1970-01-01", array.NullValueStr, "1960-01-01"}},
		{"ts_s", &arrow.TimestampType{Unit: arrow.Second}, []string{"2026-03-13T12:34:56", "1970-01-01T00:00:00", array.NullValueStr, "1960-01-01T00:00:00"}},
		{"ts_ms", &arrow.TimestampType{Unit: arrow.Millisecond}, []string{"2026-03-13T12:34:56.123", "1970-01-01T00:00:00", array.NullValueStr, "1960-01-01T00:00:00"}},
		{"ts_us", &arrow.TimestampType{Unit: arrow.Microsecond}, []string{"2026-03-13T12:34:56.123456", "1970-01-01T00:00:00", array.NullValueStr, "1960-01-01T00:00:00"}},
		{"ts_ns", &arrow.TimestampType{Unit: arrow.Nanosecond}, []string{"2026-03-13T12:34:56.123456789", "1970-01-01T00:00:00", array.NullValueStr, "1960-01-01T00:00:00"}},
		{"ts_tz", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "America/New_York"}, []string{"2026-03-13T12:34:56.123456Z", "2020-01-01T00:00:00Z", array.NullValueStr, "2026-03-13T12:34:56.123456Z"}},
		{"time_s", arrow.FixedWidthTypes.Time32s, []string{"12:34:56", "00:00:00", array.NullValueStr, "23:59:59"}},
		{"time_ms", arrow.FixedWidthTypes.Time32ms, []string{"12:34:56.123", "00:00:00", array.NullValueStr, "23:59:59.999"}},
		{"time_us", arrow.FixedWidthTypes.Time64us, []string{"12:34:56.123456", "00:00:00", array.NullValueStr, "23:59:59.999999"}},
		{"time_ns", arrow.FixedWidthTypes.Time64ns, []string{"12:34:56.123456789", "00:00:00", array.NullValueStr, "23:59:59.123456789"}},
		{"decimal128", &arrow.Decimal128Type{Precision: 20, Scale: 4}, []string{"1234567890123456.7890", "-1.2345", array.NullValueStr, "0"}},
		{"decimal256", &arrow.Decimal256Type{Precision: 40, Scale: 8}, []string{"12345678901234567890123456789012.34567890", "-1.23456789", array.NullValueStr, "0"}},
		{"json", jsonType, []string{`{"key":"tab\tvalue"}`, `{}`, array.NullValueStr, `null`}},
	}
	fields := make([]arrow.Field, len(columns))
	for i, col := range columns {
		fields[i] = arrow.Field{Name: col.name, Type: col.dtype, Nullable: true}
	}
	builder := array.NewRecordBuilder(s.mem, arrow.NewSchema(fields, nil))
	defer builder.Release()
	for i, col := range columns {
		for _, value := range col.values {
			s.Require().NoError(builder.Field(i).AppendValueFromString(value), col.name)
		}
	}
	batch := builder.NewRecordBatch()
	defer batch.Release()

	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()
	const tableName = "bulk'`load_data"
	const quotedTable = "`bulk'``load_data`"
	defer func() {
		s.NoError(stmt.SetSqlQuery(s.ctx, "DROP TEMPORARY TABLE IF EXISTS "+quotedTable))
		_, err := stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, tableName))
	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionValueIngestTemporary, adbc.OptionValueEnabled))
	s.Require().NoError(stmt.Bind(s.ctx, batch))
	before := loadCount()
	affected, err := stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	s.Equal(batch.NumRows(), affected)
	s.Equal(before+1, loadCount(), "ingestion must execute LOAD DATA rather than fall back to INSERT")

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT * FROM "+quotedTable+" ORDER BY row_id"))
	rdr, _, err = stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next())
	result := rdr.RecordBatch()
	s.Require().Equal(batch.NumRows(), result.NumRows())
	s.Require().Equal(batch.NumCols(), result.NumCols())
	for col, field := range fields {
		// Normalize the representations MySQL returns: booleans as TINYINT,
		// string/binary variants as ordinary arrays, and timestamps in UTC with
		// at most microsecond precision.
		dtype := field.Type
		switch dt := dtype.(type) {
		case *arrow.BooleanType:
			dtype = arrow.PrimitiveTypes.Int8
		case *arrow.LargeStringType, *arrow.StringViewType, *extensions.JSONType:
			dtype = arrow.BinaryTypes.String
		case *arrow.LargeBinaryType, *arrow.BinaryViewType, *arrow.FixedSizeBinaryType:
			dtype = arrow.BinaryTypes.Binary
		case *arrow.TimestampType:
			ts := &arrow.TimestampType{Unit: dt.Unit, TimeZone: dt.TimeZone}
			if ts.Unit == arrow.Nanosecond {
				ts.Unit = arrow.Microsecond
			}
			if ts.TimeZone != "" {
				ts.TimeZone = "UTC"
			}
			dtype = ts
		case *arrow.Time64Type:
			dtype = arrow.FixedWidthTypes.Time64us
		}
		expectedBuilder := array.NewBuilder(s.mem, dtype)
		defer expectedBuilder.Release()
		input := batch.Column(col)
		for row := range int(batch.NumRows()) {
			if input.IsNull(row) {
				expectedBuilder.AppendNull()
				continue
			}
			switch input := input.(type) {
			case *array.Boolean:
				value := int8(0)
				if input.Value(row) {
					value = 1
				}
				expectedBuilder.(*array.Int8Builder).Append(value)
			case *array.Timestamp:
				value, err := arrow.TimestampFromTime(input.Value(row).ToTime(field.Type.(*arrow.TimestampType).Unit), dtype.(*arrow.TimestampType).Unit)
				s.Require().NoError(err)
				expectedBuilder.(*array.TimestampBuilder).Append(value)
			case *array.Time64:
				value := input.Value(row)
				if field.Type.(*arrow.Time64Type).Unit == arrow.Nanosecond {
					value /= 1000
				}
				expectedBuilder.(*array.Time64Builder).Append(value)
			default:
				s.Require().NoError(expectedBuilder.AppendValueFromString(input.ValueStr(row)), field.Name)
			}
		}
		expected := expectedBuilder.NewArray()
		defer expected.Release()
		s.Truef(array.Equal(expected, result.Column(col)), "%s: expected %s, got %s", field.Name, expected, result.Column(col))
	}
	s.False(rdr.Next())
	s.NoError(rdr.Err())
}

func (s *MySQLTestSuite) TestBulkIngestManyColumns() {
	const numCols = 100
	const numRows = 5
	tableName := "bulk_ingest_wide"

	// Drop the table if it exists
	s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE IF EXISTS `"+tableName+"`"))
	_, err := s.stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)

	// Build a schema with 100 int64 columns
	fields := make([]arrow.Field, numCols)
	for i := range numCols {
		fields[i] = arrow.Field{
			Name: fmt.Sprintf("col_%d", i), Type: arrow.PrimitiveTypes.Int64, Nullable: true,
		}
	}
	schema := arrow.NewSchema(fields, nil)

	// Build a record batch with a few rows
	batchbldr := array.NewRecordBuilder(s.mem, schema)
	defer batchbldr.Release()
	for col := range numCols {
		bldr := batchbldr.Field(col).(*array.Int64Builder)
		for row := range numRows {
			bldr.Append(int64(col*numRows + row))
		}
	}
	batch := batchbldr.NewRecordBatch()
	defer batch.Release()

	// Ingest — this would fail before the fix because
	// 1000 (default batch size) * 100 columns = 100,000 placeholders > 65,535 limit
	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	s.Require().NoError(stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, tableName))
	s.Require().NoError(stmt.Bind(s.ctx, batch))

	affected, err := stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	if affected != -1 {
		s.EqualValues(numRows, affected)
	}

	// Verify the data was ingested correctly
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT COUNT(*) FROM `"+tableName+"`"))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()

	s.Require().True(rdr.Next())
	count := rdr.RecordBatch().Column(0).(*array.Int64).Value(0)
	s.EqualValues(numRows, count)
}

func (s *MySQLTestSuite) TestUnsignedBigintPrepared() {
	// With a prepared statement, go-sql-driver/mysql uses the binary protocol
	// and returns BIGINT UNSIGNED values above math.MaxInt64 as []byte
	for _, testCase := range []struct {
		name     string
		query    string
		expected []uint64
	}{
		{
			name:     "max_int64",
			query:    "SELECT CAST(9223372036854775807 AS UNSIGNED) AS value",
			expected: []uint64{math.MaxInt64},
		},
		{
			name:     "above_max_int64",
			query:    "SELECT CAST(9223372036854775808 AS UNSIGNED) AS value",
			expected: []uint64{math.MaxInt64 + 1},
		},
		{
			name:     "max_uint64",
			query:    "SELECT CAST(18446744073709551615 AS UNSIGNED) AS value",
			expected: []uint64{math.MaxUint64},
		},
		{
			name:     "bitwise_not",
			query:    "SELECT ~2 AS value",
			expected: []uint64{math.MaxUint64 - 2},
		},
	} {
		s.Run(testCase.name, func() {
			stmt, err := s.cnxn.NewStatement(s.ctx)
			s.Require().NoError(err)
			defer func() { s.NoError(stmt.Close(s.ctx)) }()

			s.Require().NoError(stmt.SetSqlQuery(s.ctx, testCase.query))
			s.Require().NoError(stmt.Prepare(s.ctx))

			rdr, _, err := stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			defer rdr.Release()

			s.Require().Truef(rdr.Next(), "no record, error? %s", rdr.Err())
			col, ok := rdr.RecordBatch().Column(0).(*array.Uint64)
			s.Require().Truef(ok, "expected uint64 column, got %s", rdr.RecordBatch().Column(0).DataType())
			s.Equal(testCase.expected, col.Uint64Values())

			s.False(rdr.Next())
			s.NoError(rdr.Err())
		})
	}
}

func (s *MySQLTestSuite) TestZeroDatetimeBehaviorOptions() {
	db, err := s.driver.NewDatabaseWithContext(s.ctx, map[string]string{
		adbc.OptionKeyURI:                   s.dsn,
		mysql.OptionKeyZeroDatetimeBehavior: mysql.OptionValueZeroDatetimeBehaviorConvertToNull,
	})
	s.Require().NoError(err)
	defer func() { s.NoError(db.Close(s.ctx)) }()

	dbOptions := db.(adbc.GetSetOptionsWithContext)
	value, err := dbOptions.GetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior)
	s.Require().NoError(err)
	s.Equal(mysql.OptionValueZeroDatetimeBehaviorError, value)

	cnxn, err := db.Open(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(cnxn.Close(s.ctx)) }()

	cnxnOptions := cnxn.(adbc.GetSetOptionsWithContext)
	value, err = cnxnOptions.GetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior)
	s.Require().NoError(err)
	s.Equal(mysql.OptionValueZeroDatetimeBehaviorError, value)

	stmt, err := cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	stmtOptions := stmt.(adbc.GetSetOptionsWithContext)
	value, err = stmtOptions.GetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior)
	s.Require().NoError(err)
	s.Equal(mysql.OptionValueZeroDatetimeBehaviorError, value)

	s.Require().NoError(cnxnOptions.SetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior, mysql.OptionValueZeroDatetimeBehaviorConvertToNull))
	stmtAfterConnectionChange, err := cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmtAfterConnectionChange.Close(s.ctx)) }()

	value, err = stmtAfterConnectionChange.(adbc.GetSetOptionsWithContext).GetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior)
	s.Require().NoError(err)
	s.Equal(mysql.OptionValueZeroDatetimeBehaviorConvertToNull, value)

	s.Require().NoError(stmtOptions.SetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior, mysql.OptionValueZeroDatetimeBehaviorConvertToNull))
	value, err = stmtOptions.GetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior)
	s.Require().NoError(err)
	s.Equal(mysql.OptionValueZeroDatetimeBehaviorConvertToNull, value)

	value, err = cnxnOptions.GetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior)
	s.Require().NoError(err)
	s.Equal(mysql.OptionValueZeroDatetimeBehaviorConvertToNull, value)
}

func (s *MySQLTestSuite) TestZeroDatetimeBehaviorInvalidOptionValues() {
	dbOptions := s.db.(adbc.GetSetOptionsWithContext)
	cnxnOptions := s.cnxn.(adbc.GetSetOptionsWithContext)
	stmtOptions := s.stmt.(adbc.GetSetOptionsWithContext)

	err := dbOptions.SetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior, "invalid")
	s.Require().Error(err)
	var adbcErr adbc.Error
	s.Require().Truef(errors.As(err, &adbcErr), "expected ADBC error, got %T: %v", err, err)
	s.Equal(adbc.StatusInvalidArgument, adbcErr.Code)

	err = cnxnOptions.SetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior, "invalid")
	s.Require().Error(err)
	adbcErr = adbc.Error{}
	s.Require().Truef(errors.As(err, &adbcErr), "expected ADBC error, got %T: %v", err, err)
	s.Equal(adbc.StatusInvalidArgument, adbcErr.Code)

	err = stmtOptions.SetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior, "invalid")
	s.Require().Error(err)
	adbcErr = adbc.Error{}
	s.Require().Truef(errors.As(err, &adbcErr), "expected ADBC error, got %T: %v", err, err)
	s.Equal(adbc.StatusInvalidArgument, adbcErr.Code)
}

func (s *MySQLTestSuite) TestZeroDatetimeBehaviorQuery() {
	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SET @adbc_old_sql_mode = @@SESSION.sql_mode"))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SET SESSION sql_mode = ''"))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	defer func() {
		s.NoError(stmt.SetSqlQuery(s.ctx, "SET SESSION sql_mode = @adbc_old_sql_mode"))
		_, err := stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "DROP TEMPORARY TABLE IF EXISTS zero_datetime_values"))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
	defer func() {
		s.NoError(stmt.SetSqlQuery(s.ctx, "DROP TEMPORARY TABLE IF EXISTS zero_datetime_values"))
		_, err := stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, `
		CREATE TEMPORARY TABLE zero_datetime_values (
			id INT NOT NULL,
			date_col DATE NULL,
			datetime_col DATETIME NULL
		)
	`))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, `
		INSERT INTO zero_datetime_values (id, date_col, datetime_col) VALUES
			(0, '0000-00-00', '0000-00-00 03:04:05'),
			(1, '0000-01-02', '0000-01-02 03:04:05'),
			(2, '2026-00-02', '2026-00-02 03:04:05'),
			(3, '2026-07-00', '2026-07-00 03:04:05'),
			(4, '2026-07-08', '2026-07-08 12:34:56')
	`))
	_, err = stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)

	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT date_col FROM zero_datetime_values ORDER BY id"))
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()

	s.False(rdr.Next())
	err = rdr.Err()
	s.Require().Error(err)
	var adbcErr adbc.Error
	s.Require().Truef(errors.As(err, &adbcErr), "expected ADBC error, got %T: %v", err, err)
	s.Equal(adbc.StatusInvalidData, adbcErr.Code)

	s.Require().NoError(stmt.SetOption(s.ctx, mysql.OptionKeyZeroDatetimeBehavior, mysql.OptionValueZeroDatetimeBehaviorConvertToNull))
	s.Require().NoError(stmt.SetSqlQuery(s.ctx, "SELECT date_col, datetime_col FROM zero_datetime_values ORDER BY id"))
	rdr, _, err = stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()

	s.Require().True(rdr.Next())
	rec := rdr.RecordBatch()
	s.Require().EqualValues(5, rec.NumRows())

	dateCol := rec.Column(0).(*array.Date32)
	datetimeCol := rec.Column(1).(*array.Timestamp)
	for i := range 4 {
		s.True(dateCol.IsNull(i))
		s.True(datetimeCol.IsNull(i))
	}

	s.False(dateCol.IsNull(4))
	s.Equal(arrow.Date32FromTime(time.Date(2026, 7, 8, 0, 0, 0, 0, time.UTC)), dateCol.Value(4))

	s.False(datetimeCol.IsNull(4))
	timestampType := datetimeCol.DataType().(*arrow.TimestampType)
	s.Equal(time.Date(2026, 7, 8, 12, 34, 56, 0, time.UTC), datetimeCol.Value(4).ToTime(timestampType.Unit))

	s.False(rdr.Next())
	s.NoError(rdr.Err())
}

func TestMySQLTypeTests(t *testing.T) {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		t.Skip("Set MYSQL_DSN environment variable for type tests")
	}

	quirks := &MySQLQuirks{dsn: dsn}
	suite.Run(t, &MySQLTests{Quirks: quirks})
}

func TestMySQLIntegrationSuite(t *testing.T) {
	suite.Run(t, new(MySQLTestSuite))
}

func TestInvalidURIDoesNotExposeSecrets(t *testing.T) {
	const password = "uri-password-sentinel"
	const token = "uri-token-sentinel"
	for _, tc := range []struct{ name, uri, diagnostic string }{
		{"escape", "mysql://user:" + password + "@localhost/db%zz?token=" + token, "invalid URL escape"},
		{"port", "mysql://user:" + password + "@localhost:invalid/db?token=" + token, "invalid port"},
		{"missing userinfo separator and host", "mysql://user:" + password + "/db?token=" + token, "invalid port"},
		{"hostname", "mysql://user:" + password + "@/db?token=" + token, "missing hostname in URI"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			drv := mysql.NewDriver(memory.DefaultAllocator)
			db, err := drv.NewDatabaseWithContext(context.Background(), map[string]string{adbc.OptionKeyURI: tc.uri})
			if db != nil {
				defer func() { require.NoError(t, db.Close(context.Background())) }()
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.diagnostic)
			assert.NotContains(t, err.Error(), password)
			assert.NotContains(t, err.Error(), token)
			assert.NotContains(t, err.Error(), tc.uri)
		})
	}
}

// TestURIParsing tests the parseToMySQLDSN function with various URI formats
func TestURIParsing(t *testing.T) {
	factory := mysql.NewMySQLDBFactory()

	tests := []struct {
		name          string
		mysqlURI      string
		username      string
		password      string
		expectedDSN   string
		shouldError   bool
		errorContains string
	}{
		// TCP connection variations
		{
			name:        "basic tcp with port",
			mysqlURI:    "mysql://user:pass@localhost:3306/testdb",
			expectedDSN: "user:pass@tcp(localhost:3306)/testdb",
		},
		{
			name:        "tcp without port - should default to 3306",
			mysqlURI:    "mysql://user:pass@localhost/testdb",
			expectedDSN: "user:pass@tcp(localhost:3306)/testdb",
		},
		{
			name:          "tcp without host - should be invalid",
			mysqlURI:      "mysql://user:pass@/testdb",
			shouldError:   true,
			errorContains: "missing hostname in URI",
		},
		{
			name:        "tcp without database",
			mysqlURI:    "mysql://user:pass@localhost:3306",
			expectedDSN: "user:pass@tcp(localhost:3306)/",
		},
		{
			name:        "tcp without database but with slash",
			mysqlURI:    "mysql://user:pass@localhost:3306/",
			expectedDSN: "user:pass@tcp(localhost:3306)/",
		},
		{
			name:        "tcp with custom port",
			mysqlURI:    "mysql://user:pass@example.com:3307/myapp",
			expectedDSN: "user:pass@tcp(example.com:3307)/myapp",
		},
		{
			name:        "tcp with ip address",
			mysqlURI:    "mysql://user:pass@127.0.0.1:3306/testdb",
			expectedDSN: "user:pass@tcp(127.0.0.1:3306)/testdb",
		},
		{
			name:        "tcp with ipv6 host",
			mysqlURI:    "mysql://user:pass@[::1]:3306/testdb",
			expectedDSN: "user:pass@tcp([::1]:3306)/testdb",
		},
		{
			name:        "tcp with ipv6 host, default port",
			mysqlURI:    "mysql://user:pass@[::1]/testdb",
			expectedDSN: "user:pass@tcp([::1]:3306)/testdb",
		},

		// Credential handling variations
		{
			name:        "no credentials in uri",
			mysqlURI:    "mysql://localhost:3306/testdb",
			expectedDSN: "tcp(localhost:3306)/testdb",
		},
		{
			name:        "only username in uri",
			mysqlURI:    "mysql://user@localhost:3306/testdb",
			expectedDSN: "user@tcp(localhost:3306)/testdb",
		},
		{
			name:        "override credentials with options",
			mysqlURI:    "mysql://olduser:oldpass@localhost:3306/testdb",
			username:    "newuser",
			password:    "newpass",
			expectedDSN: "newuser:newpass@tcp(localhost:3306)/testdb",
		},
		{
			name:        "add credentials via options",
			mysqlURI:    "mysql://localhost:3306/testdb",
			username:    "admin",
			password:    "secret",
			expectedDSN: "admin:secret@tcp(localhost:3306)/testdb",
		},
		{
			name:        "override only username",
			mysqlURI:    "mysql://user:pass@localhost:3306/testdb",
			username:    "newuser",
			expectedDSN: "newuser:pass@tcp(localhost:3306)/testdb",
		},
		{
			name:        "override only password",
			mysqlURI:    "mysql://user:pass@localhost:3306/testdb",
			password:    "newpass",
			expectedDSN: "user:newpass@tcp(localhost:3306)/testdb",
		},

		// Query parameter variations
		{
			name:        "single query parameter",
			mysqlURI:    "mysql://user:pass@localhost:3306/testdb?charset=utf8mb4",
			expectedDSN: "user:pass@tcp(localhost:3306)/testdb?charset=utf8mb4",
		},
		{
			name:        "multiple query parameters",
			mysqlURI:    "mysql://user:pass@localhost:3306/testdb?charset=utf8mb4&timeout=30s&tls=false",
			expectedDSN: "user:pass@tcp(localhost:3306)/testdb?charset=utf8mb4&timeout=30s&tls=false",
		},
		{
			name:        "ssl parameters",
			mysqlURI:    "mysql://user:pass@localhost:3306/testdb?tls=skip-verify&timeout=10s",
			expectedDSN: "user:pass@tcp(localhost:3306)/testdb?tls=skip-verify&timeout=10s",
		},
		{
			name:        "url encoded database name",
			mysqlURI:    "mysql://user:pass@localhost:3306/test%20db?charset=utf8",
			expectedDSN: "user:pass@tcp(localhost:3306)/test%20db?charset=utf8",
		},
		{
			name:        "query parameters with encoding",
			mysqlURI:    "mysql://user:pass@localhost/testdb?time_zone=%27%2B00%3A00%27",
			expectedDSN: "user:pass@tcp(localhost:3306)/testdb?time_zone=%27%2B00%3A00%27",
		},

		// Unix socket variations
		{
			name:        "unix socket with parentheses",
			mysqlURI:    "mysql://user:pass@(/tmp/mysql.sock)/testdb",
			expectedDSN: "user:pass@unix(/tmp/mysql.sock)/testdb",
		},
		{
			name:          "unix socket with percent encoding - should be invalid. Must use parenthesis",
			mysqlURI:      "mysql://user:pass@/tmp%2Fmysql.sock/testdb",
			shouldError:   true,
			errorContains: "missing hostname in URI",
		},
		{
			name:        "unix socket with complex path",
			mysqlURI:    "mysql://user:pass@(/var/run/mysqld/mysqld.sock)/myapp",
			expectedDSN: "user:pass@unix(/var/run/mysqld/mysqld.sock)/myapp",
		},
		{
			name:        "unix socket without database",
			mysqlURI:    "mysql://user:pass@(/tmp/mysql.sock)",
			expectedDSN: "user:pass@unix(/tmp/mysql.sock)/",
		},
		{
			name:        "unix socket with query params",
			mysqlURI:    "mysql://user:pass@(/tmp/mysql.sock)/testdb?charset=utf8mb4",
			expectedDSN: "user:pass@unix(/tmp/mysql.sock)/testdb?charset=utf8mb4",
		},
		{
			name:          "unix socket with empty host (ambiguous) - should be invalid",
			mysqlURI:      "mysql://user:pass@/tmp/mysql.sock/testdb",
			shouldError:   true,
			errorContains: "missing hostname in URI",
		},
		{
			name:          "invalid unix socket (missing parenthesis)",
			mysqlURI:      "mysql://user@(/tmp/mysql.sock/testdb",
			shouldError:   true,
			errorContains: "missing closing ')'",
		},
		{
			name:        "unix socket (paren) with encoded db name",
			mysqlURI:    "mysql://user:pass@(/tmp/mysql.sock)/my%20db?foo=bar",
			expectedDSN: "user:pass@unix(/tmp/mysql.sock)/my%20db?foo=bar",
		},
		// Special characters and edge cases
		{
			name:        "credentials with special characters",
			mysqlURI:    "mysql://my%40user:p%40ss%24word@localhost:3306/testdb",
			expectedDSN: "my@user:p@ss$word@tcp(localhost:3306)/testdb",
		},

		// Error cases
		{
			name:          "invalid mysql uri format",
			mysqlURI:      "mysql://[invalid-uri",
			shouldError:   true,
			errorContains: "invalid MySQL URI format",
		},
		{
			name:          "invalid socket path encoding",
			mysqlURI:      "mysql://user:pass@%ZZ%invalid/testdb",
			shouldError:   true,
			errorContains: "invalid MySQL URI format",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := map[string]string{
				adbc.OptionKeyURI: tt.mysqlURI,
			}
			if tt.username != "" {
				opts[adbc.OptionKeyUsername] = tt.username
			}
			if tt.password != "" {
				opts[adbc.OptionKeyPassword] = tt.password
			}

			result, err := factory.BuildMySQLDSN(opts)

			if tt.shouldError {
				require.ErrorContains(t, err, tt.errorContains)
				return
			}

			require.NoError(t, err, "unexpected error")
			assert.Equal(t, tt.expectedDSN, result, "DSN should match expected value")
		})
	}
}
