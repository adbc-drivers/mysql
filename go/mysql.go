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
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	sqlwrapper "github.com/adbc-drivers/driverbase-go/sqlwrapper"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/go-ext/variant"
	nativemysql "github.com/go-sql-driver/mysql"
)

const (
	OptionKeyVendor               = "mysql.vendor"
	OptionKeyOIDCToken            = "mysql.auth.oidc.token"
	OptionKeyZeroDatetimeBehavior = "mysql.query.zero_datetime_behavior"
	OptionKeyIngestMethod         = "mysql.ingest.method"
	OptionKeyTinyInt1Type         = "mysql.query.tinyint1_type"

	OptionValueVendorMySQL    = "mysql"
	OptionValueVendorMariaDB  = "mariadb"
	OptionValueVendorDatabend = "databend"

	OptionValueZeroDatetimeBehaviorError         = "error"
	OptionValueZeroDatetimeBehaviorConvertToNull = "convert_to_null"

	OptionValueIngestMethodAuto     = "auto"
	OptionValueIngestMethodLoadData = "load_data"
	OptionValueIngestMethodInsert   = "insert"

	OptionValueTinyInt1TypeInt8 = "int8"
	OptionValueTinyInt1TypeBool = "bool"
)

// parseTinyInt1Type reports whether a mysql.query.tinyint1_type value reads
// signed TINYINT(1) columns as booleans. The default is int8.
func parseTinyInt1Type(value string) (bool, error) {
	switch value {
	case "", OptionValueTinyInt1TypeInt8:
		return false, nil
	case OptionValueTinyInt1TypeBool:
		return true, nil
	default:
		return false, fmt.Errorf("invalid %s value %q, expected %q or %q",
			OptionKeyTinyInt1Type, value, OptionValueTinyInt1TypeInt8, OptionValueTinyInt1TypeBool)
	}
}

func tinyInt1TypeString(isBool bool) string {
	if isBool {
		return OptionValueTinyInt1TypeBool
	}
	return OptionValueTinyInt1TypeInt8
}

type zeroDatetimeBehavior int

const (
	zeroDatetimeBehaviorError zeroDatetimeBehavior = iota
	zeroDatetimeBehaviorConvertToNull
)

func (b zeroDatetimeBehavior) String() string {
	switch b {
	case zeroDatetimeBehaviorError:
		return OptionValueZeroDatetimeBehaviorError
	case zeroDatetimeBehaviorConvertToNull:
		return OptionValueZeroDatetimeBehaviorConvertToNull
	default:
		return OptionValueZeroDatetimeBehaviorError
	}
}

func parseZeroDatetimeBehavior(value string, errorHelper *driverbase.ErrorHelper) (zeroDatetimeBehavior, error) {
	switch value {
	case OptionValueZeroDatetimeBehaviorError:
		return zeroDatetimeBehaviorError, nil
	case OptionValueZeroDatetimeBehaviorConvertToNull:
		return zeroDatetimeBehaviorConvertToNull, nil
	default:
		if errorHelper == nil {
			return zeroDatetimeBehaviorError, fmt.Errorf(
				"invalid %s value %q, expected %q or %q",
				OptionKeyZeroDatetimeBehavior,
				value,
				OptionValueZeroDatetimeBehaviorError,
				OptionValueZeroDatetimeBehaviorConvertToNull)
		}
		return zeroDatetimeBehaviorError, errorHelper.InvalidArgument(
			"invalid %s value %q, expected %q or %q",
			OptionKeyZeroDatetimeBehavior,
			value,
			OptionValueZeroDatetimeBehaviorError,
			OptionValueZeroDatetimeBehaviorConvertToNull)
	}
}

// MySQLTypeConverter provides MySQL-specific type conversion enhancements
type mySQLTypeConverter struct {
	sqlwrapper.DefaultTypeConverter

	zeroDatetimeBehavior zeroDatetimeBehavior
}

func makeTypeConverter(zeroDatetimeBehavior zeroDatetimeBehavior) sqlwrapper.TypeConverter {
	return &mySQLTypeConverter{
		VendorName:           "MySQL",
		zeroDatetimeBehavior: zeroDatetimeBehavior,
	}
}

// normalizeUnsignedTypeName converts "UNSIGNED INT" -> "INT UNSIGNED" format
// The go-sql-driver/mysql returns "UNSIGNED X" but the default type converter expects "X UNSIGNED"
func normalizeUnsignedTypeName(typeName string) string {
	if after, ok := strings.CutPrefix(typeName, "UNSIGNED "); ok {
		return after + " UNSIGNED"
	}
	return typeName
}

// ConvertRawColumnType adds the native type name to query and table schemas.
func (m *mySQLTypeConverter) ConvertRawColumnType(colType sqlwrapper.ColumnType) (arrow.DataType, bool, arrow.Metadata, error) {
	typeName := strings.ToUpper(colType.DatabaseTypeName)
	// Preserve the original casing of sql.database_type_name unless reordering UNSIGNED.
	if normalized := normalizeUnsignedTypeName(typeName); normalized != typeName {
		typeName = normalized
		colType.DatabaseTypeName = normalized
	}

	dt, nullable, metadata, err := m.convertColumnType(colType, typeName)
	if err != nil {
		return nil, false, arrow.Metadata{}, err
	}
	values := metadata.ToMap()
	values["MYSQL:type"] = strings.ToLower(typeName)
	return dt, nullable, arrow.MetadataFrom(values), nil
}

func (m *mySQLTypeConverter) convertColumnType(colType sqlwrapper.ColumnType, typeName string) (arrow.DataType, bool, arrow.Metadata, error) {
	nullable := colType.Nullable
	switch typeName {
	case "BIT":
		// Handle BIT type as binary data
		metadataMap := map[string]string{
			"sql.database_type_name": colType.DatabaseTypeName,
			"sql.column_name":        colType.Name,
		}

		if colType.Length != nil {
			metadataMap["sql.length"] = fmt.Sprintf("%d", *colType.Length)
		}

		metadata := arrow.MetadataFrom(metadataMap)
		return arrow.BinaryTypes.Binary, nullable, metadata, nil

	case "GEOMETRY", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON":
		// Convert MySQL spatial types to binary with spatial metadata
		// TODO: we should use geoarrow extension types if applicable
		metadata := arrow.MetadataFrom(map[string]string{
			"sql.database_type_name": colType.DatabaseTypeName,
			"sql.column_name":        colType.Name,
			"mysql.is_spatial":       "true",
		})
		return arrow.BinaryTypes.Binary, nullable, metadata, nil

	case "ENUM", "SET":
		// Handle ENUM/SET as string with special metadata
		metadataMap := map[string]string{
			"sql.database_type_name": colType.DatabaseTypeName,
			"sql.column_name":        colType.Name,
			"mysql.is_enum_set":      "true",
		}

		if colType.Length != nil {
			metadataMap["sql.length"] = fmt.Sprintf("%d", *colType.Length)
		}

		metadata := arrow.MetadataFrom(metadataMap)
		return arrow.BinaryTypes.String, nullable, metadata, nil

	case "DATETIME", "TIMESTAMP":
		metadataMap := map[string]string{
			sqlwrapper.MetaKeyDatabaseTypeName: colType.DatabaseTypeName,
			sqlwrapper.MetaKeyColumnName:       colType.Name,
		}

		timestampType := &arrow.TimestampType{Unit: arrow.Microsecond}
		if colType.Precision != nil {
			precision := *colType.Precision
			metadataMap[sqlwrapper.MetaKeyFractionalSecondsPrecision] = fmt.Sprintf("%d", precision)
			switch {
			case precision == 0:
				timestampType.Unit = arrow.Second
			case precision >= 1 && precision <= 3:
				timestampType.Unit = arrow.Millisecond
			case precision >= 4 && precision <= 6:
				timestampType.Unit = arrow.Microsecond
			}
		}

		if typeName == "TIMESTAMP" {
			timestampType.TimeZone = "UTC"
		}

		metadata := arrow.MetadataFrom(metadataMap)
		return timestampType, nullable, metadata, nil

	default:
		// Fall back to default conversion for standard types
		return m.DefaultTypeConverter.ConvertRawColumnType(colType)
	}
}

// CreateInserter creates MySQL-specific inserters bound to builders for enhanced performance
func (m *mySQLTypeConverter) CreateInserter(field *arrow.Field, builder array.Builder) (sqlwrapper.Inserter, error) {
	// Check for MySQL-specific types first
	switch field.Type.(type) {
	case *extensions.JSONType:
		return &mysqlJSONInserter{builder: builder}, nil
	case *arrow.BinaryType:
		if dbTypeName, ok := field.Metadata.GetValue("sql.database_type_name"); ok && dbTypeName == "BIT" {
			return &mysqlBitInserter{builder: builder.(array.BinaryLikeBuilder)}, nil
		}
		// Handle MySQL spatial types
		if isSpatial, ok := field.Metadata.GetValue("mysql.is_spatial"); ok && isSpatial == "true" {
			return &mysqlSpatialInserter{builder: builder.(array.BinaryLikeBuilder)}, nil
		}
		// Fall through to default for non-spatial binary
		return m.DefaultTypeConverter.CreateInserter(field, builder)
	case *arrow.Date32Type:
		defaultInserter, err := m.DefaultTypeConverter.CreateInserter(field, builder)
		if err != nil {
			return nil, err
		}
		return &mysqlZeroDatetimeInserter{
			builder:              builder,
			defaultInserter:      defaultInserter,
			zeroDatetimeBehavior: m.zeroDatetimeBehavior,
		}, nil
	case *arrow.Date64Type:
		defaultInserter, err := m.DefaultTypeConverter.CreateInserter(field, builder)
		if err != nil {
			return nil, err
		}
		return &mysqlZeroDatetimeInserter{
			builder:              builder,
			defaultInserter:      defaultInserter,
			zeroDatetimeBehavior: m.zeroDatetimeBehavior,
		}, nil
	case *arrow.TimestampType:
		defaultInserter, err := m.DefaultTypeConverter.CreateInserter(field, builder)
		if err != nil {
			return nil, err
		}
		return &mysqlZeroDatetimeInserter{
			builder:              builder,
			defaultInserter:      defaultInserter,
			zeroDatetimeBehavior: m.zeroDatetimeBehavior,
		}, nil
	case *arrow.Uint64Type:
		defaultInserter, err := m.DefaultTypeConverter.CreateInserter(field, builder)
		if err != nil {
			return nil, err
		}
		return &mysqlUint64Inserter{
			builder:         builder.(*array.Uint64Builder),
			defaultInserter: defaultInserter,
		}, nil
	default:
		// For all other types, use default inserter
		return m.DefaultTypeConverter.CreateInserter(field, builder)
	}
}

// MySQL-specific inserters
type mysqlJSONInserter struct {
	builder array.Builder
}

func (ins *mysqlJSONInserter) AppendValue(sqlValue any) error {
	if sqlValue == nil {
		ins.builder.AppendNull()
		return nil
	}

	t, ok := sqlValue.([]byte)
	if !ok {
		return fmt.Errorf("expected []byte for mysql json inserter, got %T", sqlValue)
	}

	// For extension types, we need to use AppendValueFromString
	// since the ExtensionBuilder doesn't implement StringLikeBuilder.Append
	return ins.builder.AppendValueFromString(string(t))
}

type mysqlBitInserter struct {
	builder array.BinaryLikeBuilder
}

func (ins *mysqlBitInserter) AppendValue(sqlValue any) error {
	if sqlValue == nil {
		ins.builder.AppendNull()
		return nil
	}

	t, ok := sqlValue.([]byte)
	if !ok {
		return fmt.Errorf("expected []byte for mysql bit inserter, got %T", sqlValue)
	}

	ins.builder.Append(t)
	return nil
}

type mysqlSpatialInserter struct {
	builder array.BinaryLikeBuilder
}

func (ins *mysqlSpatialInserter) AppendValue(sqlValue any) error {
	if sqlValue == nil {
		ins.builder.AppendNull()
		return nil
	}

	t, ok := sqlValue.([]byte)
	if !ok {
		return fmt.Errorf("expected []byte for mysql spatial inserter, got %T", sqlValue)
	}

	ins.builder.Append(t)
	return nil
}

// mysqlUint64Inserter handles BIGINT UNSIGNED values above math.MaxInt64, which
// go-sql-driver/mysql returns as []byte when using the binary protocol
type mysqlUint64Inserter struct {
	builder         *array.Uint64Builder
	defaultInserter sqlwrapper.Inserter
}

func (ins *mysqlUint64Inserter) AppendValue(sqlValue any) error {
	t, ok := sqlValue.([]byte)
	if !ok {
		return ins.defaultInserter.AppendValue(sqlValue)
	}

	parsed, err := strconv.ParseUint(string(t), 10, 64)
	if err != nil {
		return fmt.Errorf("cannot convert %q to uint64: %w", t, err)
	}
	ins.builder.Append(parsed)
	return nil
}

type mysqlZeroDatetimeInserter struct {
	builder              array.Builder
	defaultInserter      sqlwrapper.Inserter
	zeroDatetimeBehavior zeroDatetimeBehavior
}

func (ins *mysqlZeroDatetimeInserter) AppendValue(sqlValue any) error {
	isZeroDatetime, err := isZeroDatetimeValue(sqlValue)
	if err != nil {
		return err
	}
	if !isZeroDatetime {
		return ins.defaultInserter.AppendValue(sqlValue)
	}

	switch ins.zeroDatetimeBehavior {
	case zeroDatetimeBehaviorError:
		return adbc.Error{
			Code: adbc.StatusInvalidData,
			Msg:  "zero datetime value cannot be converted to Arrow date or timestamp",
		}
	case zeroDatetimeBehaviorConvertToNull:
		ins.builder.AppendNull()
		return nil
	default:
		return adbc.Error{
			Code: adbc.StatusInvalidData,
			Msg:  "zero datetime value cannot be converted to Arrow date or timestamp",
		}
	}
}

func isZeroDatetimeValue(sqlValue any) (bool, error) {
	switch v := sqlValue.(type) {
	case nil:
		return false, nil
	case []byte:
		return hasZeroDatePrefix(string(v)), nil
	case string:
		return hasZeroDatePrefix(v), nil
	default:
		return false, nil
	}
}

func hasZeroDatePrefix(value string) bool {
	if len(value) < len("0000-00-00") {
		return false
	}
	if value[4] != '-' || value[7] != '-' {
		return false
	}

	year := value[:4]
	month := value[5:7]
	day := value[8:10]
	return year == "0000" || month == "00" || day == "00"
}

// ConvertArrowToGo implements MySQL-specific Arrow value to Go value conversion
func (m *mySQLTypeConverter) ConvertArrowToGo(arrowArray arrow.Array, index int, field *arrow.Field) (any, error) {
	if arrowArray.IsNull(index) {
		return nil, nil
	}

	// Handle MySQL-specific Arrow to Go conversions
	switch a := arrowArray.(type) {
	case *extensions.JSONArray:
		// Handle JSON extension type arrays
		jsonStr := a.ValueStr(index)
		v := variant.New(jsonStr)
		return v, nil

	case *array.Time32:
		// For MySQL driver, always convert Time32 arrays to time-only format strings
		// This handles both explicit TIME column metadata and parameter binding scenarios
		timeType := a.DataType().(*arrow.Time32Type)
		t := a.Value(index).ToTime(timeType.Unit)
		return t.Format("15:04:05.000000"), nil

	case *array.Time64:
		// For MySQL driver, always convert Time64 arrays to time-only format strings
		// This handles both explicit TIME column metadata and parameter binding scenarios
		timeType := a.DataType().(*arrow.Time64Type)
		t := a.Value(index).ToTime(timeType.Unit)
		return t.Format("15:04:05.000000"), nil

	case *array.Timestamp:
		timestampType := a.DataType().(*arrow.TimestampType)
		rawValue := a.Value(index)
		t := rawValue.ToTime(timestampType.Unit)

		// For nanosecond precision, truncate to microseconds
		if timestampType.Unit == arrow.Nanosecond {
			microseconds := t.UnixMicro()
			converted := time.UnixMicro(microseconds).UTC()
			return converted, nil
		}

		return m.DefaultTypeConverter.ConvertArrowToGo(arrowArray, index, field)

	case *array.Float16:
		return a.Value(index).Float32(), nil

	default:
		// For all other types, use default conversion
		return m.DefaultTypeConverter.ConvertArrowToGo(arrowArray, index, field)
	}
}

// mysqlConnectionImpl extends sqlwrapper connection with MySQL-specific functionality
type mysqlConnectionImpl struct {
	*sqlwrapper.ConnectionImplBase // Embed sqlwrapper connection for all standard functionality

	sessionID            uint64
	serverUUID           string
	version              string
	vendor               string
	zeroDatetimeBehavior zeroDatetimeBehavior
	// tinyInt1IsBool is whether the client reads signed TINYINT(1) columns as
	// booleans, so GetTableSchema can do the same
	tinyInt1IsBool bool
}

// implements BulkIngester interface
var _ sqlwrapper.BulkIngester = (*mysqlConnectionImpl)(nil)

// implements CurrentNameSpacer interface
var _ driverbase.CurrentNamespacer = (*mysqlConnectionImpl)(nil)

// implements TableTypeLister interface
var _ driverbase.TableTypeLister = (*mysqlConnectionImpl)(nil)

// mysqlConnectionFactory creates MySQL connections
type mysqlConnectionFactory struct {
}

func (f *mysqlConnectionFactory) CreateDatabase(database *sqlwrapper.DatabaseImplBase) (sqlwrapper.DatabaseImpl, error) {
	return &mysqlDatabase{
		DatabaseImplBase:     database,
		vendor:               OptionValueVendorMySQL,
		zeroDatetimeBehavior: zeroDatetimeBehaviorError,
	}, nil
}

func (f *mysqlConnectionFactory) CreateConnection(
	ctx context.Context,
	conn *sqlwrapper.ConnectionImplBase,
) (sqlwrapper.ConnectionImpl, error) {
	// Wrap the pre-built sqlwrapper connection with MySQL-specific functionality
	db := conn.Database.Derived.(*mysqlDatabase)
	c := &mysqlConnectionImpl{
		ConnectionImplBase:   conn,
		vendor:               db.vendor,
		zeroDatetimeBehavior: db.zeroDatetimeBehavior,
		tinyInt1IsBool:       db.tinyInt1IsBool != nil && *db.tinyInt1IsBool,
	}
	if c.vendor == OptionValueVendorMySQL {
		if err := c.Conn.QueryRowContext(ctx, "SELECT CONNECTION_ID(), @@server_uuid").Scan(&c.sessionID, &c.serverUUID); err != nil {
			return nil, c.ErrorHelper.WrapIO(err, "get session identity")
		}
	}
	return c, nil
}

func (f *mysqlConnectionFactory) CreateStatement(stmt *sqlwrapper.StatementImplBase) (sqlwrapper.StatementImpl, error) {
	return &mysqlStatement{
		StatementImplBase:    stmt,
		zeroDatetimeBehavior: stmt.Conn.Derived.(*mysqlConnectionImpl).zeroDatetimeBehavior,
	}, nil
}

type mysqlDatabase struct {
	*sqlwrapper.DatabaseImplBase

	vendor               string
	zeroDatetimeBehavior zeroDatetimeBehavior
	// tinyInt1IsBool is whether the pool's client reads signed TINYINT(1)
	// columns as booleans. The pool is configured when the database is
	// created, so it's set once, right after that, and can't change. It's
	// nil until then.
	tinyInt1IsBool *bool
}

func (db *mysqlDatabase) SetOptions(ctx context.Context, opts map[string]string) error {
	for key, value := range opts {
		if err := db.SetOption(ctx, key, value); err != nil {
			return err
		}
	}
	return nil
}

func (db *mysqlDatabase) GetOption(ctx context.Context, key string) (string, error) {
	switch key {
	case OptionKeyVendor:
		return db.vendor, nil
	case OptionKeyZeroDatetimeBehavior:
		return db.zeroDatetimeBehavior.String(), nil
	case OptionKeyTinyInt1Type:
		return tinyInt1TypeString(db.tinyInt1IsBool != nil && *db.tinyInt1IsBool), nil
	default:
		return db.DatabaseImplBase.GetOption(ctx, key)
	}
}

func (db *mysqlDatabase) SetOption(ctx context.Context, key, value string) error {
	switch key {
	case OptionKeyVendor:
		db.vendor = strings.ToLower(strings.TrimSpace(value))
		if db.vendor == "" {
			db.vendor = OptionValueVendorMySQL
		}
		return nil
	case OptionKeyZeroDatetimeBehavior:
		behavior, err := parseZeroDatetimeBehavior(value, &db.ErrorHelper)
		if err != nil {
			return err
		}
		db.zeroDatetimeBehavior = behavior
		return nil
	case OptionKeyTinyInt1Type:
		isBool, err := parseTinyInt1Type(value)
		if err != nil {
			return db.ErrorHelper.InvalidArgument("%s", err)
		}
		if db.tinyInt1IsBool != nil && isBool != *db.tinyInt1IsBool {
			return db.ErrorHelper.InvalidState("%s can only be set when the database is created", OptionKeyTinyInt1Type)
		}
		db.tinyInt1IsBool = &isBool
		return nil
	default:
		return db.DatabaseImplBase.SetOption(ctx, key, value)
	}
}

type mysqlStatement struct {
	*sqlwrapper.StatementImplBase

	zeroDatetimeBehavior zeroDatetimeBehavior
	// The zero value uses automatic method selection.
	ingestMethod string
}

func (s *mysqlStatement) MakeTypeConverter(vendorName string) sqlwrapper.TypeConverter {
	return makeTypeConverter(s.zeroDatetimeBehavior)
}

// SetSubstraitPlan translates the Substrait plan into SQL and sets it as the
// statement's query.
func (s *mysqlStatement) SetSubstraitPlan(ctx context.Context, plan []byte) error {
	query, err := substraitToSQL(plan)
	if err != nil {
		if errors.Is(err, errSubstraitUnsupported) {
			err = s.Base().ErrorHelper.NotImplemented("%s", err)
		} else {
			err = s.Base().ErrorHelper.InvalidArgument("%s", err)
		}
		// Don't leave a previously set query behind to be executed by mistake
		return errors.Join(err, s.SetSqlQuery(ctx, ""))
	}
	return s.SetSqlQuery(ctx, query)
}

func (c *mysqlConnectionImpl) NewStatement(ctx context.Context) (adbc.StatementWithContext, error) {
	stmt, err := c.ConnectionImplBase.NewStatement(ctx)
	if err != nil {
		return nil, err
	}
	if err := stmt.SetOption(ctx, OptionKeyZeroDatetimeBehavior, c.zeroDatetimeBehavior.String()); err != nil {
		closeErr := stmt.Close(ctx)
		if closeErr != nil {
			return nil, errors.Join(err, closeErr)
		}
		return nil, err
	}
	return stmt, nil
}

func (c *mysqlConnectionImpl) GetOption(ctx context.Context, key string) (string, error) {
	switch key {
	case OptionKeyZeroDatetimeBehavior:
		return c.zeroDatetimeBehavior.String(), nil
	default:
		return c.ConnectionImplBase.GetOption(ctx, key)
	}
}

func (c *mysqlConnectionImpl) SetOption(ctx context.Context, key, value string) error {
	switch key {
	case OptionKeyZeroDatetimeBehavior:
		behavior, err := parseZeroDatetimeBehavior(value, &c.Base().ErrorHelper)
		if err != nil {
			return err
		}
		c.zeroDatetimeBehavior = behavior
		return nil
	default:
		return c.ConnectionImplBase.SetOption(ctx, key, value)
	}
}

func (s *mysqlStatement) GetOption(ctx context.Context, key string) (string, error) {
	switch key {
	case OptionKeyIngestMethod:
		if s.ingestMethod == "" {
			return OptionValueIngestMethodAuto, nil
		}
		return s.ingestMethod, nil
	case OptionKeyZeroDatetimeBehavior:
		return s.zeroDatetimeBehavior.String(), nil
	default:
		return s.StatementImplBase.GetOption(ctx, key)
	}
}

func (s *mysqlStatement) SetOption(ctx context.Context, key, value string) error {
	switch key {
	case OptionKeyIngestMethod:
		switch value {
		case OptionValueIngestMethodAuto, OptionValueIngestMethodLoadData, OptionValueIngestMethodInsert:
			s.ingestMethod = value
			return nil
		default:
			return s.Base().ErrorHelper.InvalidArgument("invalid %s value %q, expected %q, %q, or %q", key, value,
				OptionValueIngestMethodAuto, OptionValueIngestMethodLoadData, OptionValueIngestMethodInsert)
		}
	case adbc.OptionValueIngestTargetDBSchema:
		if value != "" {
			return s.Base().ErrorHelper.InvalidArgument("specify the target MySQL database as the catalog via %s", adbc.OptionValueIngestTargetCatalog)
		}
		return s.StatementImplBase.SetOption(ctx, key, value)
	case OptionKeyZeroDatetimeBehavior:
		behavior, err := parseZeroDatetimeBehavior(value, &s.Base().ErrorHelper)
		if err != nil {
			return err
		}
		s.zeroDatetimeBehavior = behavior
		return nil
	default:
		return s.StatementImplBase.SetOption(ctx, key, value)
	}
}

// infoSqlIdentifierQuoteChar is the Flight SQL GetSqlInfo code for
// SQL_IDENTIFIER_QUOTE_CHAR, in the [500, 1000) XDBC range reserved by ADBC.
const infoSqlIdentifierQuoteChar = 504

type mysqlDriver struct {
	*sqlwrapper.Driver
}

func (d *mysqlDriver) NewDatabaseWithContext(ctx context.Context, opts map[string]string) (adbc.DatabaseWithContext, error) {
	db, err := d.Driver.NewDatabaseWithContext(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := db.SetOptions(ctx, map[string]string{
		OptionKeyVendor: opts[OptionKeyVendor],
		// The same value CreateDB configured the pool with
		OptionKeyTinyInt1Type: opts[OptionKeyTinyInt1Type],
	}); err != nil {
		return nil, errors.Join(err, db.Close(ctx))
	}
	return db, nil
}

// NewDriver constructs the ADBC Driver for "mysql".
func NewDriver(alloc memory.Allocator) driverbase.DriverWithContext {
	factory := &mysqlConnectionFactory{}
	driver := sqlwrapper.NewDriver(alloc, "mysql", "MySQL", NewMySQLDBFactory()).
		WithDatabaseFactory(factory).
		WithConnectionFactory(factory).
		WithStatementFactory(factory).
		WithErrorInspector(MySQLErrorInspector{})
	driver.DriverInfo.MustRegister(map[adbc.InfoCode]any{
		adbc.InfoCode(flightsql.SqlInfoSchemaTerm):  "",
		adbc.InfoCode(flightsql.SqlInfoCatalogTerm): "database",
		adbc.InfoDriverName:                         "ADBC Driver Foundry Driver for MySQL",
		adbc.InfoVendorSql:                          true,
		adbc.InfoVendorSubstrait:                    true,
		adbc.InfoCode(infoSqlIdentifierQuoteChar):   "`",
	})
	return &mysqlDriver{Driver: driver}
}

func (s *mysqlStatement) InterruptQuery(ctx context.Context, cancelQuery context.CancelFunc) error {
	c := s.Conn.Derived.(*mysqlConnectionImpl)
	if c.vendor != OptionValueVendorMySQL {
		cancelQuery()
		return nil
	}
	// On a UUID mismatch EXP(1000) raises ER_DATA_OUT_OF_RANGE before KILL
	// receives a thread ID. This avoids relying on a reserved thread ID.
	query := fmt.Sprintf("KILL QUERY IF(@@server_uuid = X'%x', %d, EXP(1000))", c.serverUUID, c.sessionID)
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	control, err := c.Db.Driver().(databaseConnector).Connect(ctx)
	if err != nil {
		cancelQuery()
		return err
	}
	_, err = control.(driver.ExecerContext).ExecContext(ctx, query, nil)
	closeErr := control.Close()
	if err != nil {
		cancelQuery()
		var mysqlErr *nativemysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1690 {
			err = s.Base().ErrorHelper.InvalidState("control connection reached a different MySQL server")
		}
	}
	return errors.Join(err, closeErr)
}

type mysqlRecordReader struct {
	array.RecordReader

	errorHelper *driverbase.ErrorHelper
}

func (r *mysqlRecordReader) Err() error {
	return r.errorHelper.WrapIO(r.RecordReader.Err(), "read query results")
}

func (s *mysqlStatement) ExecuteQuery(ctx context.Context) (array.RecordReader, int64, error) {
	reader, count, err := s.StatementImplBase.ExecuteQuery(ctx)
	if err != nil || reader == nil {
		return reader, count, err
	}
	return &mysqlRecordReader{reader, &s.Base().ErrorHelper}, count, nil
}
