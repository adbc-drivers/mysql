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
		metadata["MYSQL:type"] = "int"
		metadata["XDBC:precision"] = "10"
	case arrow.INT64:
		metadata["sql.column_name"] = "ints"
		metadata["sql.database_type_name"] = "bigint"
		metadata["sql.precision"] = "19"
		metadata["sql.scale"] = "0"
		metadata["MYSQL:type"] = "bigint"
		metadata["XDBC:precision"] = "19"
	case arrow.STRING:
		metadata["sql.column_name"] = "strings"
		metadata["sql.database_type_name"] = "varchar"
		metadata["sql.length"] = "255"
		metadata["MYSQL:type"] = "varchar"
		metadata["XDBC:precision"] = "255"
	case arrow.FLOAT32:
		metadata["sql.column_name"] = "floats"
		metadata["sql.database_type_name"] = "float"
		metadata["MYSQL:type"] = "float"
	case arrow.FLOAT64:
		metadata["sql.column_name"] = "doubles"
		metadata["sql.database_type_name"] = "double"
		metadata["MYSQL:type"] = "double"
	case arrow.BOOL:
		metadata["sql.column_name"] = "bools"
		metadata["sql.database_type_name"] = "tinyint"
		metadata["MYSQL:type"] = "tinyint"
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
			datetime_col DATETIME(3),
			varchar_col VARCHAR(100),
			json_col JSON,
			enum_col ENUM('active', 'inactive'),
			set_col SET('read', 'write'),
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
			1, 42, 12345, 9876543210, 3.25, 6.75, '2023-05-15 13:45:30.123', 'hello world',
			'{"key": "value", "number": 42}', 'active', 'read,write',
			ST_GeomFromText('POINT(1 2)'),
			ST_GeomFromText('POLYGON((0 0, 0 3, 3 3, 3 0, 0 0))'),
			ST_GeomFromText('LINESTRING(0 0, 1 1, 2 2)'),
			b'10101010',
			200, 60000, 3000000000, 10000000000000000000
		)
	`))
	_, err = s.stmt.ExecuteUpdate(s.ctx)
	s.NoError(err)

	timeField := func(name string, dt arrow.DataType, precision, scale string) arrow.Field {
		return arrow.Field{
			Name:     name,
			Type:     dt,
			Nullable: true,
			Metadata: arrow.MetadataFrom(map[string]string{
				"sql.column_name":                  name,
				"sql.database_type_name":           "TIME",
				"sql.fractional_seconds_precision": scale,
				"MYSQL:type":                       "time",
				"XDBC:precision":                   precision,
				"XDBC:scale":                       scale,
			}),
		}
	}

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
						"MYSQL:type":             "tinyint",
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
						"MYSQL:type":             "tinyint",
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
						"MYSQL:type":             "int",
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
						"MYSQL:type":             "bigint",
					}),
				},
			}, nil),
			expected: `[{"theanswer": 9876543210}]`,
		},
		{
			name:  "decimal",
			query: "SELECT CAST(int_col AS DECIMAL(10, 2)) AS amount FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "amount",
					Type:     &arrow.Decimal64Type{Precision: 10, Scale: 2},
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "amount",
						"sql.database_type_name": "DECIMAL",
						"sql.precision":          "10",
						"sql.scale":              "2",
						"MYSQL:type":             "decimal",
						"XDBC:precision":         "10",
						"XDBC:scale":             "2",
					}),
				},
			}, nil),
			expected: `[{"amount": "12345.00"}]`,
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
						"MYSQL:type":             "float",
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
						"MYSQL:type":             "double",
					}),
				},
			}, nil),
			expected: `[{"value": 6.75}]`,
		},
		{
			name: "time",
			query: `SELECT
				CAST(datetime_col AS TIME(0)) AS t0,
				CAST(datetime_col AS TIME(3)) AS t3,
				CAST(datetime_col AS TIME(6)) AS t6
			FROM test_types`,
			schema: arrow.NewSchema([]arrow.Field{
				timeField("t0", arrow.FixedWidthTypes.Time32s, "10", "0"),
				timeField("t3", arrow.FixedWidthTypes.Time32ms, "14", "3"),
				timeField("t6", arrow.FixedWidthTypes.Time64us, "17", "6"),
			}, nil),
			expected: `[{"t0": "13:45:30", "t3": "13:45:30.123", "t6": "13:45:30.123000"}]`,
		},
		{
			name:  "datetime",
			query: "SELECT datetime_col AS event_time FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "event_time",
					Type:     &arrow.TimestampType{Unit: arrow.Millisecond},
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":                  "event_time",
						"sql.database_type_name":           "DATETIME",
						"sql.fractional_seconds_precision": "3",
						"MYSQL:type":                       "datetime",
						"XDBC:precision":                   "23",
						"XDBC:scale":                       "3",
					}),
				},
			}, nil),
			expected: `[{"event_time": 1684158330123}]`,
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
						"MYSQL:type":             "varchar",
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
						"MYSQL:type":             "json",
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
						"MYSQL:type":             "enum",
					}),
				},
			}, nil),
			expected: `[{"status": "active"}]`,
		},
		{
			name:  "set",
			query: "SELECT set_col AS permissions FROM test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "permissions",
					Type:     arrow.BinaryTypes.String,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "permissions",
						"sql.database_type_name": "SET",
						"MYSQL:type":             "set",
					}),
				},
			}, nil),
			expected: `[{"permissions": "read,write"}]`,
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
						"MYSQL:type":             "geometry",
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
						"MYSQL:type":             "geometry",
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
						"MYSQL:type":             "geometry",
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
						"MYSQL:type":             "bit",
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
						"MYSQL:type":             "tinyint unsigned",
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
						"MYSQL:type":             "smallint unsigned",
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
						"MYSQL:type":             "int unsigned",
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
						"MYSQL:type":             "bigint unsigned",
					}),
				},
			}, nil),
			expected: `[{"value": 10000000000000000000}]`,
		},
	} {
		s.Run(testCase.name, func() {
			s.NoError(s.stmt.SetSqlQuery(s.ctx, testCase.query))

			schema, err := s.stmt.(adbc.StatementExecuteSchema).ExecuteSchema(s.ctx)
			s.Require().NoError(err)
			s.Truef(testCase.schema.Equal(schema), "ExecuteSchema expected: %s\ngot: %s", testCase.schema, schema)

			rdr, rows, err := s.stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			defer rdr.Release()

			s.Truef(testCase.schema.Equal(rdr.Schema()), "ExecuteQuery expected: %s\ngot: %s", testCase.schema, rdr.Schema())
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

func (s *MySQLTestSuite) TestGetObjectsColumnMetadata() {
	r := s.Require()
	ctx := s.ctx
	catalog, err := s.cnxn.(adbc.GetSetOptionsWithContext).GetOption(ctx, adbc.OptionKeyCurrentCatalog)
	r.NoError(err)
	table := fmt.Sprintf("adbcxdbc%d", time.Now().UnixNano())
	type columnCase struct {
		decl, typeName string
		mysqlType      int16
		size           int32
		sqlType        int16
		digits, sub    int16 // -1 denotes a null decimal digit count or datetime subcode.
	}
	// MySQL 9.7.1 result field IDs, MySQL JDBC driver sizes and scales,
	// and Flight SQL type codes and datetime subcodes.
	cases := []columnCase{
		{"INT AUTO_INCREMENT PRIMARY KEY", "int", 3, 10, 4, -1, -1},
		{"INT DEFAULT 42", "int", 3, 10, 4, -1, -1},
		{"INT AS (c1 + 1) STORED", "int", 3, 10, 4, -1, -1},
		{"INT AS (c1 + 2) VIRTUAL", "int", 3, 10, 4, -1, -1},
		{"VARCHAR(37)", "varchar", 253, 37, 12, -1, -1},
		{"BIT(13)", "bit", 16, 13, -7, -1, -1},
		{"TINYINT(1)", "tinyint", 1, 3, -6, -1, -1},
		{"TINYINT", "tinyint", 1, 3, -6, -1, -1},
		{"SMALLINT", "smallint", 2, 5, 5, -1, -1},
		{"MEDIUMINT", "mediumint", 9, 7, 4, -1, -1},
		{"INT", "int", 3, 10, 4, -1, -1},
		{"BIGINT", "bigint", 8, 19, -5, -1, -1},
		{"TINYINT UNSIGNED", "tinyint unsigned", 1, 3, -6, -1, -1},
		{"SMALLINT UNSIGNED", "smallint unsigned", 2, 5, 5, -1, -1},
		{"MEDIUMINT UNSIGNED", "mediumint unsigned", 9, 8, 4, -1, -1},
		{"INT UNSIGNED", "int unsigned", 3, 10, 4, -1, -1},
		{"BIGINT UNSIGNED", "bigint unsigned", 8, 20, -5, -1, -1},
		{"DECIMAL(18,4)", "decimal", 246, 18, 3, 4, -1},
		{"DECIMAL(12,0)", "decimal", 246, 12, 3, 0, -1},
		{"DECIMAL(65,30)", "decimal", 246, 65, 3, 30, -1},
		{"FLOAT", "float", 4, 12, 7, 0, -1},
		{"DOUBLE", "double", 5, 22, 8, 0, -1},
		{"DOUBLE(15,2)", "double", 5, 15, 8, 2, -1},
		{"YEAR", "year", 13, 4, 9, -1, 1},
		{"DATE", "date", 10, 10, 9, -1, 1},
		{"TIME", "time", 11, 8, 9, -1, 2},
		{"TIME(6)", "time", 11, 15, 9, -1, 2},
		{"DATETIME", "datetime", 12, 19, 9, -1, 3},
		{"DATETIME(6)", "datetime", 12, 26, 9, -1, 3},
		{"TIMESTAMP DEFAULT CURRENT_TIMESTAMP", "timestamp", 7, 19, 9, -1, 3},
		{"TIMESTAMP(3)", "timestamp", 7, 23, 9, -1, 3},
		{"CHAR(0)", "char", 254, 0, 1, -1, -1},
		{"CHAR(7)", "char", 254, 7, 1, -1, -1},
		{"TINYTEXT", "tinytext", 252, 255, 12, -1, -1},
		{"TEXT", "text", 252, 65535, -1, -1, -1},
		{"MEDIUMTEXT", "mediumtext", 252, 16777215, -1, -1, -1},
		{"LONGTEXT", "longtext", 252, math.MaxInt32, -1, -1, -1},
		{"BINARY(4)", "binary", 254, 4, -2, -1, -1},
		{"VARBINARY(64)", "varbinary", 253, 64, -3, -1, -1},
		{"TINYBLOB", "tinyblob", 252, 255, -3, -1, -1},
		{"BLOB", "blob", 252, 65535, -4, -1, -1},
		{"MEDIUMBLOB", "mediumblob", 252, 16777215, -4, -1, -1},
		{"LONGBLOB", "longblob", 252, math.MaxInt32, -4, -1, -1},
		{"ENUM('unsigned','x')", "enum", 254, 8, 1, -1, -1},
		{"SET('unsigned','y')", "set", 254, 10, 1, -1, -1},
		{"JSON", "json", 245, 1 << 30, 2016, -1, -1},
		{"GEOMETRY", "geometry", 255, 65535, -3, -1, -1},
		{"POINT", "point", 255, 65535, -3, -1, -1},
		{"LINESTRING", "linestring", 255, 65535, -3, -1, -1},
		{"POLYGON", "polygon", 255, 65535, -3, -1, -1},
		{"MULTIPOINT", "multipoint", 255, 65535, -3, -1, -1},
		{"MULTILINESTRING", "multilinestring", 255, 65535, -3, -1, -1},
		{"MULTIPOLYGON", "multipolygon", 255, 65535, -3, -1, -1},
		{"GEOMETRYCOLLECTION", "geomcollection", 255, 65535, -3, -1, -1},
	}
	r.NoError(s.stmt.SetSqlQuery(ctx, "SELECT CAST(SUBSTRING_INDEX(VERSION(), '.', 1) AS SIGNED)"))
	version, _, err := s.stmt.ExecuteQuery(ctx)
	r.NoError(err)
	r.True(version.Next())
	major := version.RecordBatch().Column(0).(*array.Int64).Value(0)
	version.Release()
	if major >= 9 {
		cases = append(cases, columnCase{"VECTOR(12)", "vector", 242, 48, 50, -1, -1})
	}

	definitions := make([]string, len(cases))
	for i, tc := range cases {
		definitions[i] = fmt.Sprintf("c%d %s", i, tc.decl)
	}
	exec := func(query string) {
		s.T().Helper()
		r.NoError(s.stmt.SetSqlQuery(ctx, query))
		_, err := s.stmt.ExecuteUpdate(ctx)
		r.NoError(err)
	}
	exec("CREATE TABLE " + table + " (" + strings.Join(definitions, ", ") + ") CHARACTER SET utf8mb4")
	defer exec("DROP TABLE " + table)

	reader, err := s.cnxn.GetObjects(ctx, adbc.ObjectDepthAll, &catalog, nil, &table, nil, nil)
	r.NoError(err)
	defer reader.Release()
	r.True(reader.Next())
	rec := reader.RecordBatch()
	r.EqualValues(1, rec.NumRows())
	schemas := rec.Column(1).(*array.List).ListValues().(*array.Struct)
	r.Equal(1, schemas.Len())
	tables := schemas.Field(1).(*array.List).ListValues().(*array.Struct)
	r.Equal(1, tables.Len())
	r.Equal(table, tables.Field(0).(*array.String).Value(0))
	cols := tables.Field(2).(*array.List).ListValues().(*array.Struct)
	r.Equal(len(cases), cols.Len())
	field := func(name string) arrow.Array {
		idx, ok := cols.DataType().(*arrow.StructType).FieldIdx(name)
		r.True(ok, name)
		return cols.Field(idx)
	}
	names := field("column_name").(*array.String)
	positions := field("ordinal_position").(*array.Int32)
	mysqlTypes := field("xdbc_data_type").(*array.Int16)
	sqlTypes := field("xdbc_sql_data_type").(*array.Int16)
	typeNames := field("xdbc_type_name").(*array.String)
	sizes := field("xdbc_column_size").(*array.Int32)
	digits := field("xdbc_decimal_digits").(*array.Int16)
	subcodes := field("xdbc_datetime_sub").(*array.Int16)
	auto := field("xdbc_is_autoincrement").(*array.Boolean)
	generated := field("xdbc_is_generatedcolumn").(*array.Boolean)
	checkNullable := func(values *array.Int16, i int, want int16) {
		s.T().Helper()
		r.Equal(want == -1, values.IsNull(i), cases[i].decl)
		if want != -1 {
			r.Equal(want, values.Value(i), cases[i].decl)
		}
	}
	for i, tc := range cases {
		r.Equal(fmt.Sprintf("c%d", i), names.Value(i), tc.decl)
		r.Equal(int32(i+1), positions.Value(i), tc.decl)
		r.False(mysqlTypes.IsNull(i), tc.decl)
		r.Equal(tc.mysqlType, mysqlTypes.Value(i), tc.decl)
		r.False(sqlTypes.IsNull(i), tc.decl)
		r.Equal(tc.sqlType, sqlTypes.Value(i), tc.decl)
		r.False(typeNames.IsNull(i), tc.decl)
		r.Equal(tc.typeName, typeNames.Value(i), tc.decl)
		r.False(sizes.IsNull(i), tc.decl)
		r.Equal(tc.size, sizes.Value(i), tc.decl)
		checkNullable(digits, i, tc.digits)
		checkNullable(subcodes, i, tc.sub)
		r.False(auto.IsNull(i), tc.decl)
		r.Equal(i == 0, auto.Value(i), tc.decl)
		r.False(generated.IsNull(i), tc.decl)
		r.Equal(i == 2 || i == 3, generated.Value(i), tc.decl)
	}
	r.Equal("NO", field("xdbc_is_nullable").(*array.String).Value(0))
	r.Equal("42", field("xdbc_column_def").(*array.String).Value(1))
	octets := field("xdbc_char_octet_length").(*array.Int32)
	r.True(octets.IsNull(0))
	r.Equal(int32(37*4), octets.Value(4)) // utf8mb4
	r.False(reader.Next())
	r.NoError(reader.Err())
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

// TestTinyInt1Type checks that mysql.query.tinyint1_type decides how
// TINYINT(1) columns are read, overriding the client's tinyInt1IsBool
// parameter in the URI, and that GetTableSchema reports the same types as
// query results.
func TestTinyInt1Type(t *testing.T) {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		t.Skip("Set MYSQL_DSN environment variable")
	}
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	drv := mysql.NewDriver(mem)

	open := func(t *testing.T, param, option string) (adbc.DatabaseWithContext, adbc.ConnectionWithContext) {
		uri := dsn
		if param != "" {
			if strings.Contains(uri, "?") {
				uri += "&" + param
			} else {
				uri += "?" + param
			}
		}
		opts := map[string]string{
			adbc.OptionKeyURI: uri,
		}
		if option != "" {
			opts[mysql.OptionKeyTinyInt1Type] = option
		}
		db, err := drv.NewDatabaseWithContext(ctx, opts)
		require.NoError(t, err)
		cnxn, err := db.Open(ctx)
		require.NoError(t, err)
		t.Cleanup(func() {
			assert.NoError(t, cnxn.Close(ctx))
			assert.NoError(t, db.Close(ctx))
		})
		return db, cnxn
	}
	query := func(t *testing.T, cnxn adbc.ConnectionWithContext, q string) arrow.RecordBatch {
		stmt, err := cnxn.NewStatement(ctx)
		require.NoError(t, err)
		defer func() { assert.NoError(t, stmt.Close(ctx)) }()
		require.NoError(t, stmt.SetSqlQuery(ctx, q))
		rdr, _, err := stmt.ExecuteQuery(ctx)
		require.NoError(t, err)
		defer rdr.Release()
		require.True(t, rdr.Next())
		rec := rdr.RecordBatch()
		rec.Retain()
		require.False(t, rdr.Next())
		require.NoError(t, rdr.Err())
		return rec
	}
	exec := func(t *testing.T, cnxn adbc.ConnectionWithContext, q string) {
		stmt, err := cnxn.NewStatement(ctx)
		require.NoError(t, err)
		defer func() { assert.NoError(t, stmt.Close(ctx)) }()
		require.NoError(t, stmt.SetSqlQuery(ctx, q))
		_, err = stmt.ExecuteUpdate(ctx)
		require.NoError(t, err)
	}

	const table = "adbc_tinyint1_is_bool"
	_, setup := open(t, "", "")
	exec(t, setup, "DROP TABLE IF EXISTS "+table)
	exec(t, setup, "CREATE TABLE "+table+" (id INT, b BOOL, t1 TINYINT(1), t TINYINT, u TINYINT(1) UNSIGNED)")
	t.Cleanup(func() { exec(t, setup, "DROP TABLE IF EXISTS "+table) })
	exec(t, setup, "INSERT INTO "+table+" VALUES (1, 1, 5, 5, 5), (2, 0, 0, 0, 0), (3, NULL, NULL, NULL, NULL)")

	boolType, i8, u8 := arrow.FixedWidthTypes.Boolean, arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint8
	ints := []arrow.DataType{i8, i8, i8, u8}
	bools := []arrow.DataType{boolType, boolType, i8, u8}
	for _, tc := range []struct {
		name     string
		param    string
		option   string
		expected []arrow.DataType
	}{
		{"default", "", "", ints},
		{"int8", "", mysql.OptionValueTinyInt1TypeInt8, ints},
		{"bool", "", mysql.OptionValueTinyInt1TypeBool, bools},
		// The option overrides the URI, including its default
		{"uri_true", "tinyInt1IsBool=true", "", ints},
		{"uri_true_option_int8", "tinyInt1IsBool=true", mysql.OptionValueTinyInt1TypeInt8, ints},
		{"uri_false_option_bool", "tinyInt1IsBool=false", mysql.OptionValueTinyInt1TypeBool, bools},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cnxn := open(t, tc.param, tc.option)
			value, err := db.(adbc.GetSetOptionsWithContext).GetOption(ctx, mysql.OptionKeyTinyInt1Type)
			require.NoError(t, err)
			if tc.expected[0] == boolType {
				assert.Equal(t, mysql.OptionValueTinyInt1TypeBool, value)
			} else {
				assert.Equal(t, mysql.OptionValueTinyInt1TypeInt8, value)
			}
			schema, err := cnxn.GetTableSchema(ctx, nil, nil, table)
			require.NoError(t, err)
			rec := query(t, cnxn, "SELECT b, t1, t, u FROM "+table+" ORDER BY id")
			defer rec.Release()

			for i, expected := range tc.expected {
				name := rec.Schema().Field(i).Name
				assert.Truef(t, arrow.TypeEqual(expected, rec.Schema().Field(i).Type), "query %s: expected %s, got %s", name, expected, rec.Schema().Field(i).Type)
				assert.Truef(t, arrow.TypeEqual(expected, schema.Field(i+1).Type), "GetTableSchema %s: expected %s, got %s", name, expected, schema.Field(i+1).Type)
			}
			if tc.expected[1] == boolType {
				// Any non-zero value is true
				for _, col := range []arrow.Array{rec.Column(0), rec.Column(1)} {
					values := col.(*array.Boolean)
					assert.True(t, values.Value(0))
					assert.False(t, values.Value(1))
					assert.True(t, values.IsNull(2))
				}
			}
		})
	}

	t.Run("invalid", func(t *testing.T) {
		_, err := drv.NewDatabaseWithContext(ctx, map[string]string{
			adbc.OptionKeyURI:           dsn,
			mysql.OptionKeyTinyInt1Type: "boolean",
		})
		require.ErrorContains(t, err, mysql.OptionKeyTinyInt1Type)
	})

	// The connection pool is configured when the database is created
	t.Run("set_after_creation", func(t *testing.T) {
		db, _ := open(t, "", mysql.OptionValueTinyInt1TypeBool)
		assert.NoError(t, db.(adbc.GetSetOptionsWithContext).SetOption(ctx, mysql.OptionKeyTinyInt1Type, mysql.OptionValueTinyInt1TypeBool))
		var adbcErr adbc.Error
		require.ErrorAs(t, db.(adbc.GetSetOptionsWithContext).SetOption(ctx, mysql.OptionKeyTinyInt1Type, mysql.OptionValueTinyInt1TypeInt8), &adbcErr)
		assert.Equal(t, adbc.StatusInvalidState, adbcErr.Code)
		value, err := db.(adbc.GetSetOptionsWithContext).GetOption(ctx, mysql.OptionKeyTinyInt1Type)
		require.NoError(t, err)
		assert.Equal(t, mysql.OptionValueTinyInt1TypeBool, value)
	})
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
