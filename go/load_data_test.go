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
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/adbc-drivers/driverbase-go/sqlwrapper"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteLoadData_Basic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "int", Type: arrow.PrimitiveTypes.Int32},
		{Name: "str", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	b.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2}, nil)
	b.Field(1).(*array.StringBuilder).AppendValues([]string{"a", "b"}, nil)

	rec := b.NewRecordBatch()
	defer rec.Release()

	rr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rr.Release()

	tc := &mySQLTypeConverter{
		VendorName: "MySQL",
	}
	it, err := sqlwrapper.NewRowBufferIterator(rr, 5, tc)
	require.NoError(t, err)

	var buf bytes.Buffer
	err = writeLoadData(context.Background(), &buf, it, 2)
	require.NoError(t, err)

	expected := "1\ta\n2\tb\n"
	assert.Equal(t, expected, buf.String())
}

func TestWriteLoadData_Escaping(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "str", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	// Testing backslash, newline, tab, and carriage return
	b.Field(0).(*array.StringBuilder).AppendValues([]string{
		"back\\slash",
		"new\nline",
		"ta\bt",
		"ta\bt\tend",
		"ctrl\x1az",
		"\\N",
		"",
		"car\rriage",
		"null\x00byte",
	}, nil)

	rec := b.NewRecordBatch()
	defer rec.Release()

	rr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rr.Release()

	tc := &mySQLTypeConverter{
		VendorName: "MySQL",
	}
	it, err := sqlwrapper.NewRowBufferIterator(rr, 5, tc)
	require.NoError(t, err)

	var buf bytes.Buffer
	err = writeLoadData(context.Background(), &buf, it, 1)
	require.NoError(t, err)

	// In TSV, backslash is escaped as \\, newline as \n, tab as \t
	// We handle \, \n, \t, \r, \b, \Z (Ctrl+Z), and \0 (Null byte)
	expected := "back\\\\slash\nnew\\nline\nta\\bt\nta\\bt\\tend\nctrl\\Zz\n\\\\N\n\ncar\\rriage\nnull\\0byte\n"
	assert.Equal(t, expected, buf.String())
}

func TestWriteLoadData_Nulls(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "int", Type: arrow.PrimitiveTypes.Int32},
		{Name: "str", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	b.Field(0).(*array.Int32Builder).AppendValues([]int32{0, 1}, []bool{false, true})
	b.Field(1).(*array.StringBuilder).AppendValues([]string{"", "val"}, []bool{false, true})

	rec := b.NewRecordBatch()
	defer rec.Release()

	rr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rr.Release()

	tc := &mySQLTypeConverter{
		VendorName: "MySQL",
	}
	it, err := sqlwrapper.NewRowBufferIterator(rr, 5, tc)
	require.NoError(t, err)

	var buf bytes.Buffer
	err = writeLoadData(context.Background(), &buf, it, 2)
	require.NoError(t, err)

	// Row 1: Null int, Null string -> \N\t\N\n
	// Row 2: 1 int, val string -> 1\tval\n
	expected := "\\N\t\\N\n1\tval\n"
	assert.Equal(t, expected, buf.String())
}

func TestWriteLoadData_Batching(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "int", Type: arrow.PrimitiveTypes.Int32},
	}, nil)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	for i := 1; i <= 10; i++ {
		b.Field(0).(*array.Int32Builder).Append(int32(i))
	}

	rec := b.NewRecordBatch()
	defer rec.Release()

	rr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rr.Release()

	tc := &mySQLTypeConverter{
		VendorName: "MySQL",
	}
	// Set batch size to 3 to test multiple writes
	it, err := sqlwrapper.NewRowBufferIterator(rr, 3, tc)
	require.NoError(t, err)

	var buf bytes.Buffer
	err = writeLoadData(context.Background(), &buf, it, 1)
	require.NoError(t, err)

	expected := "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n"
	assert.Equal(t, expected, buf.String())
}

func TestWriteLoadData_Types(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "bool", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "float", Type: arrow.PrimitiveTypes.Float64},
		{Name: "bin", Type: arrow.BinaryTypes.Binary},
	}, nil)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	b.Field(0).(*array.BooleanBuilder).AppendValues([]bool{true, false}, nil)
	b.Field(1).(*array.Float64Builder).AppendValues([]float64{1.23, 4.56}, nil)
	b.Field(2).(*array.BinaryBuilder).AppendValues([][]byte{[]byte("bin1"), []byte("bin2")}, nil)

	rec := b.NewRecordBatch()
	defer rec.Release()

	rr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rr.Release()

	tc := &mySQLTypeConverter{
		VendorName: "MySQL",
	}
	it, err := sqlwrapper.NewRowBufferIterator(rr, 5, tc)
	require.NoError(t, err)

	var buf bytes.Buffer
	err = writeLoadData(context.Background(), &buf, it, 3)
	require.NoError(t, err)

	// Boolean true/false might be formatted as 1/0 or true/false depending on TypeConverter.
	// MySQL driver usually prefers 1/0 for boolean.
	expected := "1\t1.23\t62696e31\n0\t4.56\t62696e32\n"
	assert.Equal(t, expected, buf.String())
}

func TestWriteLoadData_AdditionalTypes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		dtype arrow.DataType
		json  string
		want  string
	}{
		{"json", func() arrow.DataType { t, _ := extensions.NewJSONType(arrow.BinaryTypes.String); return t }(), strconv.Quote(`{"key":"tab\tvalue"}`), `{"key":"tab\\tvalue"}`},
		{"int8", arrow.PrimitiveTypes.Int8, `-128`, "-128"},
		{"int16", arrow.PrimitiveTypes.Int16, `-32768`, "-32768"},
		{"int64", arrow.PrimitiveTypes.Int64, `-9223372036854775808`, "-9223372036854775808"},
		{"uint32", arrow.PrimitiveTypes.Uint32, `4294967295`, "4294967295"},
		{"uint64", arrow.PrimitiveTypes.Uint64, `18446744073709551615`, "18446744073709551615"},
		{"date32", arrow.FixedWidthTypes.Date32, `"2026-03-13"`, "2026-03-13 00:00:00"},
		{"timestamp", arrow.FixedWidthTypes.Timestamp_us, `"2026-03-13T12:34:56.123456Z"`, "2026-03-13 12:34:56.123456"},
		{"timestamp_ns", arrow.FixedWidthTypes.Timestamp_ns, `"2026-03-13T12:34:56.123456789Z"`, "2026-03-13 12:34:56.123456"},
		{"timestamptz", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "America/New_York"}, `"2026-03-13 12:34:56.123456Z"`, "2026-03-13 12:34:56.123456"},
		{"time32", arrow.FixedWidthTypes.Time32s, `"12:34:56"`, "12:34:56.000000"},
		{"time64", arrow.FixedWidthTypes.Time64us, `"12:34:56.123456"`, "12:34:56.123456"},
		{"decimal128", &arrow.Decimal128Type{Precision: 20, Scale: 4}, `"1234567890123456.7890"`, "1234567890123456.789"},
		{"binary", arrow.BinaryTypes.Binary, `"AP8JXA=="`, "00ff095c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: tc.dtype, Nullable: true}}, nil)
			rec, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(`[{"value":`+tc.json+`},{"value":null}]`))
			require.NoError(t, err)
			defer rec.Release()
			rr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
			require.NoError(t, err)
			defer rr.Release()
			it, err := sqlwrapper.NewRowBufferIterator(rr, 1, makeTypeConverter(zeroDatetimeBehaviorError))
			require.NoError(t, err)
			var buf bytes.Buffer
			require.NoError(t, writeLoadData(t.Context(), &buf, it, 1))
			assert.Equal(t, tc.want+"\n\\N\n", buf.String())
		})
	}
}

func TestWriteLoadData_ReaderError(t *testing.T) {
	sentinel := errors.New("source stream failed")
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	rr := array.ReaderFromIter(schema, func(yield func(arrow.RecordBatch, error) bool) { yield(nil, sentinel) })
	defer rr.Release()
	it, err := sqlwrapper.NewRowBufferIterator(rr, 1, makeTypeConverter(zeroDatetimeBehaviorError))
	require.NoError(t, err)
	var buf bytes.Buffer
	require.ErrorIs(t, writeLoadData(t.Context(), &buf, it, 1), sentinel)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, writeLoadData(ctx, &buf, it, 1), context.Canceled)
}
