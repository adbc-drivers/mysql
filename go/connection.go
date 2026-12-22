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

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	sqlwrapper "github.com/adbc-drivers/driverbase-go/sqlwrapper"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	gomysql "github.com/go-sql-driver/mysql"
)

var loadReaderCounter atomic.Uint64

const (
	// Default num of rows per batch for batched INSERT
	MySQLDefaultIngestBatchSize = 1000
	// MySQL's maximum number of placeholders in a prepared statement
	MySQLMaxPlaceholders = 65535
)

// GetCurrentCatalog implements driverbase.CurrentNamespacer.
func (c *mysqlConnectionImpl) GetCurrentCatalog(ctx context.Context) (string, error) {
	if err := c.ClearPending(); err != nil {
		return "", err
	}
	var database string
	err := c.Conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database)
	if err != nil {
		return "", c.ErrorHelper.WrapIO(err, "failed to get current database")
	}
	if database == "" {
		return "", c.ErrorHelper.InvalidState("no current database set")
	}
	return database, nil
}

// GetCurrentDbSchema implements driverbase.CurrentNamespacer.
func (c *mysqlConnectionImpl) GetCurrentDbSchema(_ context.Context) (string, error) {
	return "", nil
}

// SetCurrentCatalog implements driverbase.CurrentNamespacer.
func (c *mysqlConnectionImpl) SetCurrentCatalog(ctx context.Context, catalog string) error {
	if err := c.ClearPending(); err != nil {
		return err
	}
	_, err := c.Conn.ExecContext(ctx, "USE "+quoteIdentifier(catalog))
	return err
}

// SetCurrentDbSchema implements driverbase.CurrentNamespacer.
func (c *mysqlConnectionImpl) SetCurrentDbSchema(_ context.Context, schema string) error {
	if schema != "" {
		return c.ErrorHelper.InvalidArgument("cannot set schema in MySQL: schemas are not supported")
	}
	return nil
}

func (c *mysqlConnectionImpl) PrepareDriverInfo(ctx context.Context, infoCodes []adbc.InfoCode) error {
	if err := c.ClearPending(); err != nil {
		return err
	}
	vendorName := "MySQL"
	if c.vendor == OptionValueVendorDatabend {
		vendorName = "Databend"
		if c.version == "" {
			var version string
			if err := c.Conn.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
				return c.ErrorHelper.WrapIO(err, "failed to get version")
			}
			// Databend prefixes its native version with a MySQL compatibility version.
			if _, nativeVersion, ok := strings.Cut(version, "-v"); ok {
				version = "v" + nativeVersion
			}
			c.version = version
		}
	} else if c.version == "" {
		var version, comment string
		if err := c.Conn.QueryRowContext(ctx, "SELECT @@version, @@version_comment").Scan(&version, &comment); err != nil {
			return c.ErrorHelper.WrapIO(err, "failed to get version")
		}
		c.version = fmt.Sprintf("%s (%s)", version, comment)
	}
	if err := c.DriverInfo.RegisterInfoCode(adbc.InfoVendorName, vendorName); err != nil {
		return err
	}
	return c.DriverInfo.RegisterInfoCode(adbc.InfoVendorVersion, c.version)
}

// GetTableSchema returns the Arrow schema for a MySQL table
func (c *mysqlConnectionImpl) GetTableSchema(ctx context.Context, catalog *string, dbSchema *string, tableName string) (schema *arrow.Schema, err error) {
	if err := c.ClearPending(); err != nil {
		return nil, err
	}
	// Struct to capture MySQL column information
	type tableColumn struct {
		OrdinalPosition        int32
		ColumnName             string
		DataType               string
		ColumnType             string
		IsNullable             string
		CharacterMaximumLength sql.NullInt64
		NumericPrecision       sql.NullInt64
		NumericScale           sql.NullInt64
		DatetimePrecision      sql.NullInt64
	}

	query := `SELECT
		ORDINAL_POSITION,
		COLUMN_NAME,
		DATA_TYPE,
		COLUMN_TYPE,
		IS_NULLABLE,
		CHARACTER_MAXIMUM_LENGTH,
		NUMERIC_PRECISION,
		NUMERIC_SCALE,
		DATETIME_PRECISION
	FROM INFORMATION_SCHEMA.COLUMNS
	WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
	ORDER BY ORDINAL_POSITION`

	var args []any
	if catalog != nil && *catalog != "" {
		// Use specified catalog (database)
		args = []any{*catalog, tableName}
	} else {
		// Use current database
		currentDB, err := c.GetCurrentCatalog(ctx)
		if err != nil {
			return nil, err
		}
		args = []any{currentDB, tableName}
	}

	// Execute query to get column information
	rows, err := c.Conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, c.ErrorHelper.WrapIO(err, "failed to query table schema")
	}
	defer func() {
		err = errors.Join(err, rows.Close())
	}()

	var columns []tableColumn
	for rows.Next() {
		var col tableColumn
		err := rows.Scan(
			&col.OrdinalPosition,
			&col.ColumnName,
			&col.DataType,
			&col.ColumnType,
			&col.IsNullable,
			&col.CharacterMaximumLength,
			&col.NumericPrecision,
			&col.NumericScale,
			&col.DatetimePrecision,
		)
		if err != nil {
			return nil, c.ErrorHelper.WrapIO(err, "failed to scan column information")
		}
		columns = append(columns, col)
	}

	if err := rows.Err(); err != nil {
		return nil, c.ErrorHelper.WrapIO(err, "rows error")
	}

	if len(columns) == 0 {
		return nil, c.ErrorHelper.NotFound("table not found: %s", tableName)
	}

	// Build Arrow schema from column information using type converter
	typeConverter := makeTypeConverter(c.vendor, c.zeroDatetimeBehavior)
	fields := make([]arrow.Field, len(columns))
	for i, col := range columns {
		// Create ColumnType struct for the type converter
		var length, precision, scale *int64
		if col.CharacterMaximumLength.Valid {
			length = &col.CharacterMaximumLength.Int64
		}
		if col.DatetimePrecision.Valid {
			precision = &col.DatetimePrecision.Int64
		} else if col.NumericPrecision.Valid {
			precision = &col.NumericPrecision.Int64
		}
		if col.NumericScale.Valid {
			scale = &col.NumericScale.Int64
		}

		// Use DATA_TYPE but append UNSIGNED if COLUMN_TYPE indicates it
		// Only check integer types to avoid false positives with enum/set value lists
		dbTypeName := col.DataType
		switch strings.ToUpper(col.DataType) {
		case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT":
			if c.tinyInt1IsBool && strings.EqualFold(col.ColumnType, "tinyint(1)") {
				// Match query results, where the client reports these as BOOLEAN
				dbTypeName = "BOOLEAN"
			} else if strings.Contains(strings.ToUpper(col.ColumnType), "UNSIGNED") {
				dbTypeName = col.DataType + " UNSIGNED"
			}
		}

		colType := sqlwrapper.ColumnType{
			Name:             col.ColumnName,
			DatabaseTypeName: dbTypeName,
			Nullable:         col.IsNullable == "YES",
			Length:           length,
			Precision:        precision,
			Scale:            scale,
		}

		arrowType, nullable, metadata, err := typeConverter.ConvertRawColumnType(colType)
		if err != nil {
			return nil, c.ErrorHelper.WrapIO(err, "failed to convert column type for %s", col.ColumnName)
		}

		fields[i] = arrow.Field{
			Name:     col.ColumnName,
			Type:     arrowType,
			Nullable: nullable,
			Metadata: metadata,
		}
	}

	return arrow.NewSchema(fields, nil), nil
}

// ListTableTypes implements driverbase.TableTypeLister.
func (c *mysqlConnectionImpl) ListTableTypes(ctx context.Context) ([]string, error) {
	if c.vendor == OptionValueVendorMySQL {
		// Advertise the native BASE TABLE name. GetObjects also accepts TABLE as a filter.
		return []string{"BASE TABLE", "LOCAL TEMPORARY", "SYSTEM TABLE", "SYSTEM VIEW", "VIEW"}, nil
	}
	return []string{"BASE TABLE", "VIEW", "SYSTEM VIEW"}, nil
}

// QuoteIdentifier implements BulkIngester
func (c *mysqlConnectionImpl) QuoteIdentifiers(parts []string) string {
	quoted := make([]string, len(parts))
	for i, p := range parts {
		quoted[i] = quoteIdentifier(p)
	}
	return strings.Join(quoted, ".")
}

// GetPlaceholder implements BulkIngester
func (c *mysqlConnectionImpl) GetPlaceholder(field *arrow.Field, index int) string {
	return "?"
}

// Ensure mysqlConnectionImpl implements BulkIngester
var _ sqlwrapper.BulkIngester = (*mysqlConnectionImpl)(nil)

// ExecuteBulkIngest performs MySQL bulk ingest using LOAD DATA LOCAL INFILE with a fallback to batched INSERTs.
func (c *mysqlConnectionImpl) ExecuteBulkIngest(ctx context.Context, stmt sqlwrapper.StatementImpl, conn *sqlwrapper.LoggingConn, options *driverbase.BulkIngestOptions, stream array.RecordReader) (rowCount int64, err error) {
	schema := stream.Schema()

	// Validate MySQL-specific options before touching the database.
	if options.MaxQuerySizeBytes > 0 {
		return -1, c.ErrorHelper.InvalidArgument(
			"MySQL driver does not support '%s'. "+
				"Use '%s' instead to control the number of rows per INSERT statement.",
			driverbase.OptionKeyIngestMaxQuerySizeBytes,
			driverbase.OptionKeyIngestBatchSize)
	}

	// Guard against division by zero and schemas that exceed MySQL's 65,535
	// placeholder limit before any database interaction.
	numCols := len(schema.Fields())
	if numCols == 0 {
		return -1, c.ErrorHelper.InvalidArgument("bulk ingest schema must have at least one column")
	}
	if numCols > MySQLMaxPlaceholders {
		return -1, c.ErrorHelper.InvalidArgument(
			"bulk ingest schema has %d columns, exceeding the MySQL placeholder limit of %d",
			numCols, MySQLMaxPlaceholders)
	}

	method := stmt.(*mysqlStatement).ingestMethod
	useLoadData := method != OptionValueIngestMethodInsert && c.vendor == OptionValueVendorMySQL && c.isLoadDataEnabled(ctx, conn)
	if method == OptionValueIngestMethodLoadData && !useLoadData {
		return -1, c.ErrorHelper.InvalidState("%s=%s requires MySQL with local_infile enabled and NO_BACKSLASH_ESCAPES disabled",
			OptionKeyIngestMethod, method)
	}

	nameParts := make([]string, 0, 2)
	if options.CatalogName != "" {
		nameParts = append(nameParts, options.CatalogName)
	}
	nameParts = append(nameParts, options.TableName)
	quotedTableName := c.QuoteIdentifiers(nameParts)
	if err := c.createTableIfNeeded(ctx, conn, quotedTableName, schema, options); err != nil {
		return -1, c.ErrorHelper.WrapIO(err, "failed to create table")
	}

	if useLoadData {
		return c.executeLoadDataIngest(ctx, conn, quotedTableName, options, stream, stmt.MakeTypeConverter("MySQL"))
	}

	// Set MySQL-specific default batch size if user hasn't overridden,
	// capping to stay within MySQL's 65,535 placeholder limit.
	maxBatchSize := MySQLMaxPlaceholders / numCols
	if options.IngestBatchSize == 0 {
		options.IngestBatchSize = min(MySQLDefaultIngestBatchSize, maxBatchSize)
	} else if options.IngestBatchSize > maxBatchSize {
		options.IngestBatchSize = maxBatchSize
	}

	return sqlwrapper.ExecuteBatchedBulkIngest(
		ctx, stmt, conn, options, stream,
		stmt.MakeTypeConverter("MySQL"), c, &c.Base().ErrorHelper,
	)
}

// isLoadDataEnabled checks server support and the SQL literal escaping mode.
func (c *mysqlConnectionImpl) isLoadDataEnabled(ctx context.Context, conn *sqlwrapper.LoggingConn) bool {
	var localInfile int
	var sqlMode string
	err := conn.QueryRowContext(ctx, "SELECT @@local_infile, @@SESSION.sql_mode").Scan(&localInfile, &sqlMode)
	return err == nil && localInfile == 1 && !strings.Contains(sqlMode, "NO_BACKSLASH_ESCAPES")
}

// executeLoadDataIngest streams rows to the server without creating a local file.
func (c *mysqlConnectionImpl) executeLoadDataIngest(ctx context.Context, conn *sqlwrapper.LoggingConn, quotedTableName string, options *driverbase.BulkIngestOptions, stream array.RecordReader, typeConverter sqlwrapper.TypeConverter) (int64, error) {
	batchSize := options.IngestBatchSize
	if batchSize == 0 {
		batchSize = 10000
	}
	it, err := sqlwrapper.NewRowBufferIterator(stream, batchSize, typeConverter)
	if err != nil {
		return -1, c.ErrorHelper.WrapIO(err, "failed to create row buffer iterator")
	}

	writerCtx, cancel := context.WithCancel(ctx)
	r, w := io.Pipe()
	readerName := fmt.Sprintf("adbc_ingest_%d", loadReaderCounter.Add(1))
	gomysql.RegisterReaderHandler(readerName, func() io.Reader { return r })
	defer gomysql.DeregisterReaderHandler(readerName)

	done := make(chan struct{})
	var writerErr error
	go func() {
		writerErr = writeLoadData(writerCtx, w, it, len(stream.Schema().Fields()))
		// Signal EOF to the server even on a source error. Returning that error
		// from Read would make go-sql-driver discard the SQL connection.
		_ = w.Close()
		close(done)
	}()
	// Stop and join the producer before the caller may release or rebind stream.
	defer func() {
		cancel()
		_ = r.Close()
		<-done
	}()

	var colNames, assignments []string
	for i, field := range stream.Schema().Fields() {
		name := quoteIdentifier(field.Name)
		switch field.Type.ID() {
		case arrow.BINARY, arrow.LARGE_BINARY, arrow.BINARY_VIEW, arrow.FIXED_SIZE_BINARY:
			// Transport binary values as ASCII hex so the file can remain UTF-8.
			variable := fmt.Sprintf("@adbc_binary_%d", i)
			colNames = append(colNames, variable)
			assignments = append(assignments, name+" = UNHEX("+variable+")")
		default:
			colNames = append(colNames, name)
		}
	}

	query := fmt.Sprintf(
		"LOAD DATA LOCAL INFILE 'Reader::%s' INTO TABLE %s CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' LINES TERMINATED BY '\\n' (%s)",
		readerName, quotedTableName, strings.Join(colNames, ", "),
	)
	if len(assignments) > 0 {
		query += " SET " + strings.Join(assignments, ", ")
	}
	res, err := conn.ExecContext(ctx, query)
	cancel()
	_ = r.Close()
	<-done
	if err != nil {
		var mysqlErr *gomysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1054 &&
			(options.Mode == adbc.OptionValueIngestModeAppend || options.Mode == adbc.OptionValueIngestModeCreateAppend) {
			return -1, c.ErrorHelper.AlreadyExists("incompatible bulk ingest schema: %s", err)
		}
		return -1, c.ErrorHelper.WrapIO(err, "failed to execute LOAD DATA statement")
	}

	if writerErr != nil {
		return -1, c.ErrorHelper.WrapIO(writerErr, "failed to encode LOAD DATA input; some rows may have been ingested")
	}

	// LOCAL downgrades constraint and conversion errors to warnings, even in
	// strict mode. Do not report success after dropping rows or changing values.
	var level, message string
	var code int
	err = conn.QueryRowContext(ctx, "SHOW WARNINGS LIMIT 1").Scan(&level, &code, &message)
	if err == nil {
		return -1, c.ErrorHelper.WrapInvalidData(
			&gomysql.MySQLError{Number: uint16(code), Message: message},
			"LOAD DATA reported %s; some rows may have been ingested", level,
		)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return -1, c.ErrorHelper.WrapIO(err, "failed to check LOAD DATA warnings")
	}

	rowCount, err := res.RowsAffected()
	if err != nil {
		return -1, c.ErrorHelper.WrapIO(err, "failed to get rows affected")
	}
	return rowCount, nil
}

// createTableIfNeeded creates the table based on the ingest mode
func (c *mysqlConnectionImpl) createTableIfNeeded(ctx context.Context, conn *sqlwrapper.LoggingConn, quotedTableName string, schema *arrow.Schema, options *driverbase.BulkIngestOptions) error {
	switch options.Mode {
	case adbc.OptionValueIngestModeCreate:
		// Create the table (fail if exists)
		return c.createTable(ctx, conn, quotedTableName, schema, false, options.Temporary)
	case adbc.OptionValueIngestModeCreateAppend:
		// Create the table if it doesn't exist
		return c.createTable(ctx, conn, quotedTableName, schema, true, options.Temporary)
	case adbc.OptionValueIngestModeReplace:
		// Drop and recreate the table
		if err := c.dropTable(ctx, conn, quotedTableName, options.Temporary); err != nil {
			return err
		}
		return c.createTable(ctx, conn, quotedTableName, schema, false, options.Temporary)
	case adbc.OptionValueIngestModeAppend:
		// Table should already exist, do nothing
		return nil
	default:
		return c.ErrorHelper.InvalidArgument("unsupported ingest mode: %s", options.Mode)
	}
}

// createTable creates a MySQL table from Arrow schema
func (c *mysqlConnectionImpl) createTable(ctx context.Context, conn *sqlwrapper.LoggingConn, quotedTableName string, schema *arrow.Schema, ifNotExists bool, temporary bool) error {
	var queryBuilder strings.Builder
	if temporary {
		queryBuilder.WriteString("CREATE TEMPORARY TABLE ")
	} else {
		queryBuilder.WriteString("CREATE TABLE ")
	}
	if ifNotExists {
		queryBuilder.WriteString("IF NOT EXISTS ")
	}
	queryBuilder.WriteString(quotedTableName)
	queryBuilder.WriteString(" (")

	for i, field := range schema.Fields() {
		if i > 0 {
			queryBuilder.WriteString(", ")
		}

		queryBuilder.WriteString(quoteIdentifier(field.Name))
		queryBuilder.WriteString(" ")

		// Convert Arrow type to MySQL type
		mysqlType := c.arrowToMySQLType(field.Type, field.Nullable)
		queryBuilder.WriteString(mysqlType)
	}

	queryBuilder.WriteString(")")

	_, err := conn.ExecContext(ctx, queryBuilder.String())
	return err
}

// dropTable drops a MySQL table
func (c *mysqlConnectionImpl) dropTable(ctx context.Context, conn *sqlwrapper.LoggingConn, quotedTableName string, temporary bool) error {
	keyword := "TABLE"
	if temporary {
		keyword = "TEMPORARY TABLE"
	}
	dropSQL := fmt.Sprintf("DROP %s IF EXISTS %s", keyword, quotedTableName)
	_, err := conn.ExecContext(ctx, dropSQL)
	return err
}

// arrowToMySQLType converts Arrow data type to MySQL column type
func (c *mysqlConnectionImpl) arrowToMySQLType(arrowType arrow.DataType, nullable bool) string {
	var mysqlType string

	switch arrowType := arrowType.(type) {
	case *arrow.BooleanType:
		mysqlType = "BOOLEAN"
	case *arrow.Int8Type:
		mysqlType = "TINYINT"
	case *arrow.Int16Type:
		mysqlType = "SMALLINT"
	case *arrow.Int32Type:
		mysqlType = "INT"
	case *arrow.Int64Type:
		mysqlType = "BIGINT"
	case *arrow.Uint8Type:
		mysqlType = "TINYINT UNSIGNED"
	case *arrow.Uint16Type:
		mysqlType = "SMALLINT UNSIGNED"
	case *arrow.Uint32Type:
		mysqlType = "INT UNSIGNED"
	case *arrow.Uint64Type:
		mysqlType = "BIGINT UNSIGNED"
	case *arrow.Float32Type:
		mysqlType = "FLOAT"
	case *arrow.Float64Type:
		mysqlType = "DOUBLE"
	case *arrow.StringType, *arrow.LargeStringType, *arrow.StringViewType:
		mysqlType = "LONGTEXT"
	case *arrow.BinaryType, *arrow.LargeBinaryType, *arrow.BinaryViewType:
		mysqlType = "LONGBLOB"
	case *arrow.FixedSizeBinaryType:
		mysqlType = "BLOB"
	case *arrow.Date32Type:
		mysqlType = "DATE"
	case *arrow.TimestampType:

		// Determine precision based on Arrow timestamp unit
		var precision string
		switch arrowType.Unit {
		case arrow.Second:
			precision = ""
		case arrow.Millisecond:
			precision = "(3)"
		case arrow.Microsecond:
			precision = "(6)"
		case arrow.Nanosecond:
			precision = "(6)" // MySQL max is 6 digits
		default:
			// should never happen, but panic here for defensive programming
			panic(fmt.Sprintf("unexpected Arrow timestamp unit: %v", arrowType.Unit))
		}

		// Use DATETIME for timezone-naive timestamps, TIMESTAMP for timezone-aware
		if arrowType.TimeZone != "" {
			// Timezone-aware (timestamptz) -> TIMESTAMP
			mysqlType = "TIMESTAMP" + precision
		} else {
			// Timezone-naive (timestamp) -> DATETIME
			mysqlType = "DATETIME" + precision
		}
	case *arrow.Time32Type:
		// Determine precision based on Arrow time unit
		switch arrowType.Unit {
		case arrow.Second:
			mysqlType = "TIME"
		case arrow.Millisecond:
			mysqlType = "TIME(3)"
		default:
			// should never happen, but panic here for defensive programming
			panic(fmt.Sprintf("unexpected Time32 unit: %v", arrowType.Unit))
		}

	case *arrow.Time64Type:
		// Determine precision based on Arrow time unit
		switch arrowType.Unit {
		case arrow.Microsecond:
			mysqlType = "TIME(6)"
		case arrow.Nanosecond:
			mysqlType = "TIME(6)" // MySQL max is 6 digits
		default:
			// should never happen, but panic here for defensive programming
			panic(fmt.Sprintf("unexpected Time64 unit: %v", arrowType.Unit))
		}
	case arrow.DecimalType:
		mysqlType = fmt.Sprintf("DECIMAL(%d,%d)", arrowType.GetPrecision(), arrowType.GetScale())
	default:
		// Default to TEXT for unknown types
		mysqlType = "TEXT"
	}

	if nullable {
		mysqlType += " NULL"
	} else {
		mysqlType += " NOT NULL"
	}

	return mysqlType
}

func quoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
