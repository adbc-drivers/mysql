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

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
)

// GetObjects implements adbc.Connection with one query on the session
// connection. MySQL omits temporary tables from INFORMATION_SCHEMA.
//
// The query joins SCHEMATA, a synthetic schema subquery, TABLES, and COLUMNS.
// Levels beyond the requested depth are disabled with AND 1=0 in the join
// condition. All filters (catalog, schema, table, column, table type) are
// applied in SQL.
func (c *mysqlConnectionImpl) GetObjects(ctx context.Context, depth adbc.ObjectDepth, catalog *string, dbSchema *string, tableName *string, columnName *string, tableType []string) (array.RecordReader, error) {
	if err := c.ClearPending(); err != nil {
		return nil, err
	}

	includeSchemas := depth != adbc.ObjectDepthCatalogs
	includeTables := depth == adbc.ObjectDepthTables || depth == adbc.ObjectDepthColumns
	includeColumns := depth == adbc.ObjectDepthColumns

	var queryBuilder strings.Builder
	args := []any{}

	queryBuilder.WriteString(`
		SELECT
			s.SCHEMA_NAME AS CATALOG_NAME,
			sch.DB_SCHEMA_NAME,
			t.TABLE_NAME,
			t.TABLE_TYPE,
			c.ORDINAL_POSITION,
			c.COLUMN_NAME,
			c.COLUMN_COMMENT,
			c.DATA_TYPE,
			c.COLUMN_TYPE,
			c.IS_NULLABLE,
			c.COLUMN_DEFAULT,
			c.CHARACTER_MAXIMUM_LENGTH,
			c.CHARACTER_OCTET_LENGTH,
			c.NUMERIC_PRECISION,
			c.NUMERIC_SCALE,
			c.DATETIME_PRECISION,
			c.EXTRA
		FROM INFORMATION_SCHEMA.SCHEMATA s`)

	// MySQL has no real schema concept. We model it as a single empty-string
	// schema via a LEFT JOIN with a synthetic row. The schema filter is
	// applied via LIKE on this column. AND 1=0 disables the join when
	// depth is catalogs-only, producing NULL for DB_SCHEMA_NAME.
	queryBuilder.WriteString(`
		LEFT JOIN (SELECT '' AS DB_SCHEMA_NAME) sch
			ON 1=1`)

	if !includeSchemas {
		queryBuilder.WriteString(` AND 1=0`)
	} else if dbSchema != nil {
		queryBuilder.WriteString(` AND sch.DB_SCHEMA_NAME LIKE ?`)
		args = append(args, *dbSchema)
	}

	tableSource := "INFORMATION_SCHEMA.TABLES"
	if c.vendor == OptionValueVendorMySQL {
		// Apply the MySQL JDBC driver's system table classification before filtering.
		tableSource = `(
			SELECT TABLE_SCHEMA, TABLE_NAME,
				CASE WHEN TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA IN ('mysql', 'performance_schema', 'sys')
					THEN 'SYSTEM TABLE' ELSE TABLE_TYPE END AS TABLE_TYPE
			FROM INFORMATION_SCHEMA.TABLES
		)`
	}
	queryBuilder.WriteString(`
		LEFT JOIN ` + tableSource + ` t
			ON s.SCHEMA_NAME = t.TABLE_SCHEMA
			AND sch.DB_SCHEMA_NAME IS NOT NULL`)

	if !includeTables {
		queryBuilder.WriteString(` AND 1=0`)
	} else {
		if tableName != nil {
			queryBuilder.WriteString(` AND t.TABLE_NAME LIKE ?`)
			args = append(args, *tableName)
		}
		if len(tableType) > 0 {
			queryBuilder.WriteString(` AND t.TABLE_TYPE IN (` + placeholders(len(tableType)) + `)`)
			for _, tt := range tableType {
				// Accept JDBC's TABLE filter while returning MySQL's native table type.
				if c.vendor == OptionValueVendorMySQL && tt == "TABLE" {
					tt = "BASE TABLE"
				}
				args = append(args, tt)
			}
		}
	}

	queryBuilder.WriteString(`
		LEFT JOIN INFORMATION_SCHEMA.COLUMNS c
			ON t.TABLE_SCHEMA = c.TABLE_SCHEMA
			AND t.TABLE_NAME = c.TABLE_NAME`)

	if !includeColumns {
		queryBuilder.WriteString(` AND 1=0`)
	} else if columnName != nil {
		queryBuilder.WriteString(` AND c.COLUMN_NAME LIKE ?`)
		args = append(args, *columnName)
	}

	if catalog != nil {
		queryBuilder.WriteString(` WHERE s.SCHEMA_NAME LIKE ?`)
		args = append(args, *catalog)
	}

	queryBuilder.WriteString(` ORDER BY s.SCHEMA_NAME, t.TABLE_NAME, c.ORDINAL_POSITION`)

	rows, err := c.Conn.QueryContext(ctx, queryBuilder.String(), args...)
	if err != nil {
		return nil, c.ErrorHelper.WrapIO(err, "failed to query objects")
	}
	defer func() {
		err = errors.Join(err, rows.Close())
	}()

	// Group rows into the GetObjectsInfo hierarchy.
	var infos []driverbase.GetObjectsInfo
	var currentInfo *driverbase.GetObjectsInfo
	var currentTable *driverbase.TableInfo

	for rows.Next() {
		var (
			catalogName string
			schemaName  sql.NullString
			tblName     sql.NullString
			tblType     sql.NullString
			col         objectColumn
		)

		if err := rows.Scan(
			&catalogName, &schemaName, &tblName, &tblType,
			&col.ordinalPosition, &col.name, &col.comment,
			&col.dataType, &col.columnType, &col.isNullable, &col.defaultValue,
			&col.characterMaximumLength, &col.characterOctetLength,
			&col.numericPrecision, &col.numericScale, &col.datetimePrecision, &col.extra,
		); err != nil {
			return nil, c.ErrorHelper.WrapIO(err, "failed to scan objects row")
		}

		// New catalog?
		if currentInfo == nil || *currentInfo.CatalogName != catalogName {
			info := driverbase.GetObjectsInfo{CatalogName: driverbase.Nullable(catalogName)}
			if schemaName.Valid {
				schemaInfo := driverbase.DBSchemaInfo{DbSchemaName: driverbase.Nullable(schemaName.String)}
				if includeTables {
					schemaInfo.DbSchemaTables = []driverbase.TableInfo{}
				}
				info.CatalogDbSchemas = []driverbase.DBSchemaInfo{schemaInfo}
			} else if includeSchemas {
				info.CatalogDbSchemas = []driverbase.DBSchemaInfo{}
			}
			infos = append(infos, info)
			currentInfo = &infos[len(infos)-1]
			currentTable = nil
		}

		if !tblName.Valid {
			continue
		}

		// New table?
		tables := &currentInfo.CatalogDbSchemas[0].DbSchemaTables
		if currentTable == nil || currentTable.TableName != tblName.String {
			tableInfo := driverbase.TableInfo{
				TableName: tblName.String,
				TableType: tblType.String,
			}
			if includeColumns {
				tableInfo.TableColumns = []driverbase.ColumnInfo{}
			}
			*tables = append(*tables, tableInfo)
			currentTable = &(*tables)[len(*tables)-1]
		}

		if !col.name.Valid {
			continue
		}

		currentTable.TableColumns = append(currentTable.TableColumns, col.buildColumnInfo())
	}

	if err := rows.Err(); err != nil {
		return nil, c.ErrorHelper.WrapIO(err, "error during objects iteration")
	}

	return buildResult(c, infos)
}

// All fields can be NULL on the right side of the COLUMNS left join.
type objectColumn struct {
	ordinalPosition        *int32
	name                   sql.NullString
	comment                *string
	dataType               sql.NullString
	columnType             sql.NullString
	isNullable             sql.NullString
	defaultValue           *string
	characterMaximumLength *int64
	characterOctetLength   *int64
	numericPrecision       *int32
	numericScale           *int16
	datetimePrecision      *int16
	extra                  sql.NullString
}

// MySQL result-set field IDs (enum_field_types in mysql-server/include/field_types.h).
// INFORMATION_SCHEMA exposes the names but not the protocol IDs.
// https://dev.mysql.com/doc/c-api/9.7/en/c-api-data-structures.html
const (
	mysqlTypeTiny       int16 = 1
	mysqlTypeShort      int16 = 2
	mysqlTypeLong       int16 = 3
	mysqlTypeFloat      int16 = 4
	mysqlTypeDouble     int16 = 5
	mysqlTypeTimestamp  int16 = 7
	mysqlTypeLongLong   int16 = 8
	mysqlTypeInt24      int16 = 9
	mysqlTypeDate       int16 = 10
	mysqlTypeTime       int16 = 11
	mysqlTypeDatetime   int16 = 12
	mysqlTypeYear       int16 = 13
	mysqlTypeBit        int16 = 16
	mysqlTypeVector     int16 = 242
	mysqlTypeJSON       int16 = 245
	mysqlTypeNewDecimal int16 = 246
	mysqlTypeBlob       int16 = 252
	mysqlTypeVarString  int16 = 253
	mysqlTypeString     int16 = 254
	mysqlTypeGeometry   int16 = 255
)

// Provisional codes from https://github.com/apache/arrow/pull/56274.
// Replace with the generated Flight SQL constants when available in Arrow Go.
const (
	xdbcArray flight.XdbcDataType = 50
	xdbcJSON  flight.XdbcDataType = 2016
)

// columnTypeCodes returns the native MySQL field ID, Flight SQL type and
// datetime subcode. Several distinct SQL types share a MySQL field ID.
func columnTypeCodes(name string) (int16, flight.XdbcDataType, *int16) {
	datetime := func(id int16, sub flight.XdbcDatetimeSubcode) (int16, flight.XdbcDataType, *int16) {
		return id, flight.XdbcDataType_XDBC_DATETIME, new(int16(sub))
	}
	switch name {
	case "bit":
		return mysqlTypeBit, flight.XdbcDataType_XDBC_BIT, nil
	case "tinyint":
		return mysqlTypeTiny, flight.XdbcDataType_XDBC_TINYINT, nil
	case "smallint":
		return mysqlTypeShort, flight.XdbcDataType_XDBC_SMALLINT, nil
	case "mediumint":
		return mysqlTypeInt24, flight.XdbcDataType_XDBC_INTEGER, nil
	case "int", "integer":
		return mysqlTypeLong, flight.XdbcDataType_XDBC_INTEGER, nil
	case "bigint":
		return mysqlTypeLongLong, flight.XdbcDataType_XDBC_BIGINT, nil
	case "decimal", "dec", "numeric", "fixed":
		return mysqlTypeNewDecimal, flight.XdbcDataType_XDBC_DECIMAL, nil
	case "float":
		return mysqlTypeFloat, flight.XdbcDataType_XDBC_REAL, nil
	case "double", "double precision", "real":
		return mysqlTypeDouble, flight.XdbcDataType_XDBC_DOUBLE, nil
	case "year":
		return datetime(mysqlTypeYear, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_DATE)
	case "date":
		return datetime(mysqlTypeDate, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_DATE)
	case "time":
		return datetime(mysqlTypeTime, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIME)
	case "datetime":
		return datetime(mysqlTypeDatetime, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIMESTAMP)
	case "timestamp":
		return datetime(mysqlTypeTimestamp, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIMESTAMP)
	case "char", "enum", "set":
		return mysqlTypeString, flight.XdbcDataType_XDBC_CHAR, nil
	case "varchar":
		return mysqlTypeVarString, flight.XdbcDataType_XDBC_VARCHAR, nil
	case "tinytext":
		return mysqlTypeBlob, flight.XdbcDataType_XDBC_VARCHAR, nil
	case "text", "mediumtext", "longtext":
		return mysqlTypeBlob, flight.XdbcDataType_XDBC_LONGVARCHAR, nil
	case "binary":
		return mysqlTypeString, flight.XdbcDataType_XDBC_BINARY, nil
	case "varbinary":
		return mysqlTypeVarString, flight.XdbcDataType_XDBC_VARBINARY, nil
	case "tinyblob":
		return mysqlTypeBlob, flight.XdbcDataType_XDBC_VARBINARY, nil
	case "blob", "mediumblob", "longblob":
		return mysqlTypeBlob, flight.XdbcDataType_XDBC_LONGVARBINARY, nil
	case "vector":
		return mysqlTypeVector, xdbcArray, nil
	case "json":
		return mysqlTypeJSON, xdbcJSON, nil
	case "geometry", "point", "linestring", "polygon", "multipoint",
		"multilinestring", "multipolygon", "geomcollection", "geometrycollection":
		return mysqlTypeGeometry, flight.XdbcDataType_XDBC_VARBINARY, nil
	default:
		return 0, flight.XdbcDataType_XDBC_UNKNOWN_TYPE, nil
	}
}

// LONGTEXT and LONGBLOB lengths can exceed the signed XDBC size limit.
func xdbcLength(length *int64) *int32 {
	if length == nil {
		return nil
	}
	return new(int32(min(*length, math.MaxInt32)))
}

// Column sizes and decimal digits follow the MySQL JDBC driver's getColumns
// with tinyInt1isBit=false.
// https://github.com/mysql/mysql-connector-j/blob/9.7.0/src/main/user-impl/java/com/mysql/cj/jdbc/DatabaseMetaDataInformationSchema.java
func (col *objectColumn) buildColumnInfo() driverbase.ColumnInfo {
	name := strings.ToLower(col.dataType.String)
	id, sqlType, sub := columnTypeCodes(name)
	// Zero is a valid MySQL field ID (legacy DECIMAL). Leave unknown IDs null.
	var nativeType *int16
	if sqlType != flight.XdbcDataType_XDBC_UNKNOWN_TYPE {
		nativeType = &id
	}

	size := xdbcLength(col.characterMaximumLength)
	if size == nil {
		size = col.numericPrecision
	}
	var digits, radix *int16
	switch id {
	case mysqlTypeBit:
		radix = new(int16(2))
	case mysqlTypeTiny, mysqlTypeShort, mysqlTypeInt24, mysqlTypeLong, mysqlTypeLongLong,
		mysqlTypeNewDecimal, mysqlTypeFloat, mysqlTypeDouble:
		radix = new(int16(10))
		switch id {
		case mysqlTypeNewDecimal:
			digits = col.numericScale
		case mysqlTypeFloat, mysqlTypeDouble:
			digits = col.numericScale
			if digits == nil {
				digits = new(int16)
			}
		}
		// Only inspect numeric declarations. ENUM and SET can contain 'unsigned'.
		if strings.Contains(strings.ToLower(col.columnType.String), "unsigned") {
			if id == mysqlTypeInt24 {
				// MySQL bug #69042 reports 7 digits for the range 0..16777215.
				size = new(int32(8))
			}
			name += " unsigned"
		}
	case mysqlTypeYear:
		size = new(int32(4))
		radix = new(int16(10))
	case mysqlTypeDate:
		size = new(int32(10))
	case mysqlTypeTime, mysqlTypeDatetime, mysqlTypeTimestamp:
		width := int32(19)
		if id == mysqlTypeTime {
			width = 8
		}
		// Fractional seconds and the decimal point contribute to COLUMN_SIZE.
		if p := col.datetimePrecision; p != nil && *p > 0 {
			width += 1 + int32(*p)
		}
		size = &width
	case mysqlTypeJSON:
		size = new(int32(1 << 30)) // Maximum max_allowed_packet.
	case mysqlTypeGeometry:
		size = new(int32(65535))
	}

	nullable := driverbase.XdbcColumnNullableUnknown
	switch col.isNullable.String {
	case "YES":
		nullable = driverbase.XdbcColumnNullable
	case "NO":
		nullable = driverbase.XdbcColumnNoNulls
	}

	extra := strings.ToLower(col.extra.String)
	// DEFAULT_GENERATED describes an expression default, not a generated column.
	generated := strings.Contains(extra, "virtual generated") || strings.Contains(extra, "stored generated")
	return driverbase.ColumnInfo{
		ColumnName:            col.name.String,
		OrdinalPosition:       col.ordinalPosition,
		Remarks:               col.comment,
		XdbcDataType:          nativeType,
		XdbcSqlDataType:       new(int16(sqlType)),
		XdbcDatetimeSub:       sub,
		XdbcTypeName:          &name,
		XdbcColumnSize:        size,
		XdbcDecimalDigits:     digits,
		XdbcNumPrecRadix:      radix,
		XdbcNullable:          &nullable,
		XdbcIsNullable:        driverbase.NullStringToPtr(col.isNullable),
		XdbcColumnDef:         col.defaultValue,
		XdbcCharOctetLength:   xdbcLength(col.characterOctetLength),
		XdbcIsAutoincrement:   new(strings.Contains(extra, "auto_increment")),
		XdbcIsGeneratedcolumn: &generated,
	}
}

// placeholders returns a comma-separated string of n question marks.
func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

// buildResult feeds GetObjectsInfo entries into BuildGetObjectsRecordReader.
func buildResult(c *mysqlConnectionImpl, infos []driverbase.GetObjectsInfo) (array.RecordReader, error) {
	ch := make(chan driverbase.GetObjectsInfo, len(infos))
	for _, info := range infos {
		ch <- info
	}
	close(ch)

	errCh := make(chan error, 1)
	close(errCh)

	return driverbase.BuildGetObjectsRecordReader(c.Alloc, ch, errCh)
}
