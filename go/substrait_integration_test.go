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

package mysql_test

import (
	"fmt"
	"io/fs"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/goccy/go-yaml"
	substrait "github.com/substrait-io/substrait"
	"github.com/substrait-io/substrait-go/v8/expr"
	substraitext "github.com/substrait-io/substrait-go/v8/extensions"
	"github.com/substrait-io/substrait-go/v8/functions"
	"github.com/substrait-io/substrait-go/v8/plan"
	"github.com/substrait-io/substrait-go/v8/testcases/parser"
	"github.com/substrait-io/substrait-go/v8/types"
	"github.com/substrait-io/substrait-protobuf/go/substraitpb"
	"google.golang.org/protobuf/proto"
)

func (s *MySQLTestSuite) TestSubstraitNamedTable() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_read",
		"CREATE TABLE substrait_read (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(255), value DOUBLE)",
		"INSERT INTO substrait_read VALUES (1, 'a', 1.5), (2, NULL, NULL), (3, 'c', -2.0)",
		"DROP TABLE IF EXISTS secondary.substrait_read",
		"CREATE TABLE secondary.substrait_read (id BIGINT NOT NULL)",
		"INSERT INTO secondary.substrait_read VALUES (42)",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		for _, query := range []string{"DROP TABLE substrait_read", "DROP TABLE secondary.substrait_read"} {
			s.NoError(s.stmt.SetSqlQuery(s.ctx, query))
			_, err := s.stmt.ExecuteUpdate(s.ctx)
			s.NoError(err)
		}
	}()

	baseSchema := types.NamedStruct{
		Names: []string{"id", "name", "value"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types: []types.Type{
				&types.Int64Type{Nullability: types.NullabilityRequired},
				&types.StringType{Nullability: types.NullabilityNullable},
				&types.Float64Type{Nullability: types.NullabilityNullable},
			},
		},
	}
	secondarySchema := types.NamedStruct{
		Names: []string{"id"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types:       []types.Type{&types.Int64Type{Nullability: types.NullabilityRequired}},
		},
	}

	for _, tc := range []struct {
		name     string
		build    func(b plan.Builder) (*plan.Plan, error)
		expected string
	}{
		{
			name: "table",
			build: func(b plan.Builder) (*plan.Plan, error) {
				return b.Plan(b.NamedScan([]string{"substrait_read"}, baseSchema), baseSchema.Names)
			},
			expected: "SELECT id, name, value FROM substrait_read",
		},
		{
			name: "database_table",
			build: func(b plan.Builder) (*plan.Plan, error) {
				return b.Plan(b.NamedScan([]string{"secondary", "substrait_read"}, secondarySchema), []string{"x"})
			},
			expected: "SELECT id AS x FROM secondary.substrait_read",
		},
		{
			name: "emit_and_rename",
			build: func(b plan.Builder) (*plan.Plan, error) {
				scan, err := b.NamedScan([]string{"substrait_read"}, baseSchema).Remap(2, 0)
				if err != nil {
					return nil, err
				}
				return b.Plan(scan, []string{"v", "i"})
			},
			expected: "SELECT value AS v, id AS i FROM substrait_read",
		},
	} {
		s.Run(tc.name, func() {
			p, err := tc.build(plan.NewBuilderDefault())
			s.Require().NoError(err)
			pb, err := p.ToProto()
			s.Require().NoError(err)
			serialized, err := proto.Marshal(pb)
			s.Require().NoError(err)

			stmt, err := s.cnxn.NewStatement(s.ctx)
			s.Require().NoError(err)
			defer func() { s.NoError(stmt.Close(s.ctx)) }()

			s.Require().NoError(stmt.SetSqlQuery(s.ctx, tc.expected))
			expectedRdr, _, err := stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			s.Require().True(expectedRdr.Next())
			expected := expectedRdr.RecordBatch()
			expected.Retain()
			defer expected.Release()
			expectedRdr.Release()

			s.Require().NoError(stmt.SetSubstraitPlan(s.ctx, serialized))
			schema, err := stmt.(adbc.StatementExecuteSchema).ExecuteSchema(s.ctx)
			s.Require().NoError(err)
			s.Truef(expected.Schema().Equal(schema), "expected: %s\ngot: %s", expected.Schema(), schema)

			rdr, _, err := stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			defer rdr.Release()
			s.Require().True(rdr.Next())
			got := rdr.RecordBatch()
			// Both queries scan the same table in primary key order
			s.Truef(array.RecordEqual(expected, got), "expected: %s\ngot: %s", expected, got)
			s.False(rdr.Next())
			s.NoError(rdr.Err())
		})
	}

	s.Run("unsupported", func() {
		p, err := plan.NewBuilderDefault().Plan(
			plan.NewBuilderDefault().NamedScan([]string{"a", "b", "c"}, secondarySchema), []string{"id"})
		s.Require().NoError(err)
		pb, err := p.ToProto()
		s.Require().NoError(err)
		serialized, err := proto.Marshal(pb)
		s.Require().NoError(err)

		// A rejected plan must not leave the previous query in place
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, "SELECT 1"))
		var adbcErr adbc.Error
		s.Require().ErrorAs(s.stmt.SetSubstraitPlan(s.ctx, serialized), &adbcErr)
		s.Equal(adbc.StatusNotImplemented, adbcErr.Code)
		_, _, err = s.stmt.ExecuteQuery(s.ctx)
		s.Error(err)
	})

	s.Run("malformed", func() {
		var adbcErr adbc.Error
		s.Require().ErrorAs(s.stmt.SetSubstraitPlan(s.ctx, []byte{0xff, 0xff, 0xff}), &adbcErr)
		s.Equal(adbc.StatusInvalidArgument, adbcErr.Code)
	})
}

// substraitPlan serializes a plan, optionally adjusting its protobuf form
// first.
func (s *MySQLTestSuite) substraitPlan(p *plan.Plan, adjust func(*substraitpb.Plan)) []byte {
	pb, err := p.ToProto()
	s.Require().NoError(err)
	if adjust != nil {
		adjust(pb)
	}
	serialized, err := proto.Marshal(pb)
	s.Require().NoError(err)
	return serialized
}

// substraitIDs runs a plan whose single output column is a BIGINT id.
func (s *MySQLTestSuite) substraitIDs(serialized []byte) ([]int64, error) {
	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()
	if err := stmt.SetSubstraitPlan(s.ctx, serialized); err != nil {
		return nil, err
	}
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	ids := []int64{}
	for rdr.Next() {
		ids = append(ids, rdr.RecordBatch().Column(0).(*array.Int64).Int64Values()...)
	}
	s.Require().NoError(rdr.Err())
	return ids, nil
}

func (s *MySQLTestSuite) TestSubstraitFilter() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_filter",
		"CREATE TABLE substrait_filter (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(20), f FLOAT, d DATE)",
		"INSERT INTO substrait_filter VALUES (1, 'abc', 0.1, '2024-01-01'), (2, 'ABC', 1.5, '2024-06-01'), (3, 'abc ', NULL, NULL), (4, NULL, 2.5, '2023-12-31'), (5, 'ábc', -1, '2025-01-01')",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_filter"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	baseSchema := types.NamedStruct{
		Names: []string{"id", "name", "f", "d"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types: []types.Type{
				&types.Int64Type{Nullability: types.NullabilityRequired},
				&types.StringType{Nullability: types.NullabilityNullable},
				&types.Float32Type{Nullability: types.NullabilityNullable},
				&types.DateType{Nullability: types.NullabilityNullable},
			},
		},
	}
	const (
		cmp     = substraitext.SubstraitDefaultURNPrefix + "functions_comparison"
		boolean = substraitext.SubstraitDefaultURNPrefix + "functions_boolean"
	)
	date := func(v string) expr.Expression {
		d, err := time.Parse(time.DateOnly, v)
		s.Require().NoError(err)
		return expr.NewPrimitiveLiteral(types.Date(d.Unix()/86400), false)
	}
	type builders struct {
		col func(int32) expr.Expression
		fn  func(string, string, ...types.FuncArg) expr.Expression
	}

	for _, tc := range []struct {
		name string
		cond func(b builders) expr.Expression
		// inRead puts the condition in the ReadRel's filter instead of a
		// FilterRel, and inBestEffort in its best_effort_filter
		inRead       bool
		inBestEffort bool
		expected     []int64
		unsupported  bool
	}{
		{
			name:     "is_null",
			cond:     func(b builders) expr.Expression { return b.fn(cmp, "is_null", b.col(1)) },
			expected: []int64{4},
		},
		{
			name: "float_equal",
			cond: func(b builders) expr.Expression {
				return b.fn(cmp, "equal", b.col(2), expr.NewPrimitiveLiteral(float32(0.1), false))
			},
			expected: []int64{1},
		},
		{
			name: "date_between",
			cond: func(b builders) expr.Expression {
				return b.fn(cmp, "between", b.col(3), date("2024-01-01"), date("2024-12-31"))
			},
			expected: []int64{1, 2},
		},
		{
			name: "is_distinct_from_null",
			cond: func(b builders) expr.Expression {
				return b.fn(cmp, "is_distinct_from", b.col(2), expr.NewNullLiteral(&types.Float32Type{Nullability: types.NullabilityNullable}))
			},
			expected: []int64{1, 2, 4, 5},
		},
		{
			// Row 3 is NULL on both sides of the OR, so it is dropped
			name: "boolean_logic",
			cond: func(b builders) expr.Expression {
				return b.fn(boolean, "or",
					b.fn(boolean, "not", b.fn(cmp, "gte", b.col(2), expr.NewPrimitiveLiteral(float32(0), false))),
					b.fn(boolean, "and", b.fn(cmp, "gt", b.col(0), expr.NewPrimitiveLiteral(int64(1), false)), b.fn(cmp, "lt", b.col(3), date("2024-12-31"))))
			},
			expected: []int64{2, 4, 5},
		},
		{
			// Row 3's f is NULL, so the first condition picks TRUE for it
			name: "if_then",
			cond: func(b builders) expr.Expression {
				ifThen, err := expr.NewIfThen(
					expr.IfThenPair{If: b.fn(cmp, "is_null", b.col(2)), Then: expr.NewPrimitiveLiteral(true, true)},
					b.fn(cmp, "gt", b.col(2), expr.NewPrimitiveLiteral(float32(1), false)))
				s.Require().NoError(err)
				return ifThen
			},
			expected: []int64{2, 3, 4},
		},
		{
			name: "in_list",
			cond: func(b builders) expr.Expression {
				return &expr.SingularOrList{Value: b.col(0), Options: []expr.Expression{
					expr.NewPrimitiveLiteral(int64(1), false), expr.NewPrimitiveLiteral(int64(3), false), expr.NewPrimitiveLiteral(int64(9), false),
				}}
			},
			expected: []int64{1, 3},
		},
		{
			name: "date_in_list",
			cond: func(b builders) expr.Expression {
				return &expr.SingularOrList{Value: b.col(3), Options: []expr.Expression{date("2024-01-01"), date("2025-01-01")}}
			},
			expected: []int64{1, 5},
		},
		{
			// A NULL option makes every value that matches no other option
			// NULL, so the negation drops every row
			name: "not_in_list_with_null",
			cond: func(b builders) expr.Expression {
				return b.fn(boolean, "not", &expr.SingularOrList{Value: b.col(2), Options: []expr.Expression{
					expr.NewPrimitiveLiteral(float32(0.1), false), expr.NewNullLiteral(&types.Float32Type{Nullability: types.NullabilityNullable}),
				}})
			},
			expected: []int64{},
		},
		{
			// An empty list matches no rows, even NULL ones
			name: "not_in_empty_list",
			cond: func(b builders) expr.Expression {
				return b.fn(boolean, "not", &expr.SingularOrList{Value: b.col(2)})
			},
			expected: []int64{1, 2, 3, 4, 5},
		},
		{
			name: "multi_in_list",
			cond: func(b builders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{b.col(0), b.col(3)}, Options: [][]expr.Expression{
					{expr.NewPrimitiveLiteral(int64(1), false), date("2024-01-01")},
					{expr.NewPrimitiveLiteral(int64(2), false), date("2025-01-01")},
				}}
			},
			expected: []int64{1},
		},
		{
			// Row 3 compares (3, NULL) with (3, NULL), which is NULL, so the
			// negation drops it too
			name: "not_multi_in_list_with_null",
			cond: func(b builders) expr.Expression {
				return b.fn(boolean, "not", &expr.MultiOrList{Value: []expr.Expression{b.col(0), b.col(3)}, Options: [][]expr.Expression{
					{expr.NewPrimitiveLiteral(int64(1), false), date("2024-01-01")},
					{expr.NewPrimitiveLiteral(int64(2), false), date("2025-01-01")},
					{expr.NewPrimitiveLiteral(int64(3), false), expr.NewNullLiteral(&types.DateType{Nullability: types.NullabilityNullable})},
				}})
			},
			expected: []int64{2, 4, 5},
		},
		{
			name: "read_filter",
			cond: func(b builders) expr.Expression {
				return b.fn(cmp, "lte", b.col(0), expr.NewPrimitiveLiteral(int64(2), false))
			},
			inRead:   true,
			expected: []int64{1, 2},
		},
		{
			// between is FALSE, not NULL, if the comparison with the non-null
			// bound is FALSE, as for rows with f > 0
			name: "between_null_literal_bound",
			cond: func(b builders) expr.Expression {
				return b.fn(boolean, "not", b.fn(cmp, "between", b.col(2), expr.NewNullLiteral(&types.Float32Type{Nullability: types.NullabilityNullable}), expr.NewPrimitiveLiteral(float32(0), false)))
			},
			expected: []int64{1, 2, 4},
		},
		{
			// 1 > 0, so between is FALSE even for row 3, whose f is NULL
			name: "between_null_column_bound",
			cond: func(b builders) expr.Expression {
				return b.fn(boolean, "not", b.fn(cmp, "between", expr.NewPrimitiveLiteral(float32(1), false), b.col(2), expr.NewPrimitiveLiteral(float32(0), false)))
			},
			expected: []int64{1, 2, 3, 4, 5},
		},
		{
			name: "between_null_upper_bound",
			cond: func(b builders) expr.Expression {
				return b.fn(boolean, "not", b.fn(cmp, "between", b.col(0), expr.NewPrimitiveLiteral(int64(5), false), expr.NewNullLiteral(&types.Int64Type{Nullability: types.NullabilityNullable})))
			},
			expected: []int64{1, 2, 3, 4},
		},
		{
			// Can't be translated, so it's ignored and all rows are returned
			name: "unsupported_best_effort_filter",
			cond: func(b builders) expr.Expression {
				return b.fn(cmp, "equal", b.col(1), expr.NewPrimitiveLiteral("abc", false))
			},
			inBestEffort: true,
			expected:     []int64{1, 2, 3, 4, 5},
		},
		{
			name: "string_equal",
			cond: func(b builders) expr.Expression {
				return b.fn(cmp, "equal", b.col(1), expr.NewPrimitiveLiteral("abc", false))
			},
			unsupported: true,
		},
	} {
		s.Run(tc.name, func() {
			b := plan.NewBuilderDefault()
			scan := b.NamedScan([]string{"substrait_filter"}, baseSchema)
			cond := tc.cond(builders{
				col: func(idx int32) expr.Expression {
					ref, err := b.RootFieldRef(scan, idx)
					s.Require().NoError(err)
					return ref
				},
				fn: func(urn, name string, args ...types.FuncArg) expr.Expression {
					f, err := b.ScalarFn(urn, name, nil, args...)
					s.Require().NoError(err)
					return f
				},
			})
			filter, err := b.Filter(scan, cond)
			s.Require().NoError(err)
			ids, err := filter.Remap(0)
			s.Require().NoError(err)
			p, err := b.Plan(ids, []string{"id"})
			s.Require().NoError(err)
			serialized := s.substraitPlan(p, func(pb *substraitpb.Plan) {
				if tc.inRead || tc.inBestEffort {
					// Move the condition into the ReadRel, keeping the emit
					filterRel := pb.Relations[0].GetRoot().Input.GetFilter()
					read := filterRel.Input.GetRead()
					if tc.inRead {
						read.Filter = filterRel.Condition
					} else {
						read.BestEffortFilter = filterRel.Condition
					}
					read.Common = filterRel.Common
					pb.Relations[0].GetRoot().Input = filterRel.Input
				}
			})

			got, err := s.substraitIDs(serialized)
			if tc.unsupported {
				var adbcErr adbc.Error
				s.Require().ErrorAs(err, &adbcErr)
				s.Equal(adbc.StatusNotImplemented, adbcErr.Code)
				return
			}
			s.Require().NoError(err)
			slices.Sort(got)
			s.Equal(tc.expected, got)
		})
	}
}

func (s *MySQLTestSuite) TestSubstraitFetch() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_fetch",
		"CREATE TABLE substrait_fetch (id BIGINT NOT NULL PRIMARY KEY)",
		"INSERT INTO substrait_fetch VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10)",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_fetch"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	schema := types.NamedStruct{
		Names: []string{"id"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types:       []types.Type{&types.Int64Type{Nullability: types.NullabilityRequired}},
		},
	}
	const cmp = substraitext.SubstraitDefaultURNPrefix + "functions_comparison"
	// filter adds a filter comparing id with v
	filter := func(b plan.Builder, input plan.Rel, fn string, v int64) (plan.Rel, error) {
		ref, err := b.RootFieldRef(input, 0)
		if err != nil {
			return nil, err
		}
		cond, err := b.ScalarFn(cmp, fn, nil, ref, expr.NewPrimitiveLiteral(v, false))
		if err != nil {
			return nil, err
		}
		return b.Filter(input, cond)
	}

	// Without a sort, the rows a fetch returns aren't defined; these expect
	// MySQL to scan the table in primary key order
	for _, tc := range []struct {
		name     string
		build    func(b plan.Builder, scan plan.Rel) (plan.Rel, error)
		expected []int64
	}{
		{
			name:     "limit",
			build:    func(b plan.Builder, scan plan.Rel) (plan.Rel, error) { return b.Fetch(scan, 0, 3) },
			expected: []int64{1, 2, 3},
		},
		{
			name:     "zero_limit",
			build:    func(b plan.Builder, scan plan.Rel) (plan.Rel, error) { return b.Fetch(scan, 0, 0) },
			expected: []int64{},
		},
		{
			name:     "offset",
			build:    func(b plan.Builder, scan plan.Rel) (plan.Rel, error) { return b.Fetch(scan, 8, -1) },
			expected: []int64{9, 10},
		},
		{
			name:     "offset_past_end",
			build:    func(b plan.Builder, scan plan.Rel) (plan.Rel, error) { return b.Fetch(scan, 20, 5) },
			expected: []int64{},
		},
		{
			name: "fetch_over_filter",
			build: func(b plan.Builder, scan plan.Rel) (plan.Rel, error) {
				f, err := filter(b, scan, "gt", 5)
				if err != nil {
					return nil, err
				}
				return b.Fetch(f, 1, 2)
			},
			expected: []int64{7, 8},
		},
		{
			// A filter merged into the fetch's WHERE would return 3, 4 and 5
			name: "filter_over_fetch",
			build: func(b plan.Builder, scan plan.Rel) (plan.Rel, error) {
				f, err := b.Fetch(scan, 0, 3)
				if err != nil {
					return nil, err
				}
				return filter(b, f, "gte", 3)
			},
			expected: []int64{3},
		},
		{
			name: "fetch_over_fetch",
			build: func(b plan.Builder, scan plan.Rel) (plan.Rel, error) {
				f, err := b.Fetch(scan, 1, 5)
				if err != nil {
					return nil, err
				}
				return b.Fetch(f, 2, 10)
			},
			expected: []int64{4, 5, 6},
		},
	} {
		s.Run(tc.name, func() {
			b := plan.NewBuilderDefault()
			rel, err := tc.build(b, b.NamedScan([]string{"substrait_fetch"}, schema))
			s.Require().NoError(err)
			p, err := b.Plan(rel, []string{"id"})
			s.Require().NoError(err)

			got, err := s.substraitIDs(s.substraitPlan(p, nil))
			s.Require().NoError(err)
			slices.Sort(got)
			s.Equal(tc.expected, got)
		})
	}

	// The subquery's columns get generated names, since emit can repeat a
	// column, which a subquery can't have twice under the same name
	s.Run("repeated_column_in_subquery", func() {
		b := plan.NewBuilderDefault()
		f, err := b.Fetch(b.NamedScan([]string{"substrait_fetch"}, schema), 0, 2)
		s.Require().NoError(err)
		remapped, err := f.Remap(0, 0)
		s.Require().NoError(err)
		rel, err := filter(b, remapped, "gte", 2)
		s.Require().NoError(err)
		p, err := b.Plan(rel, []string{"x", "y"})
		s.Require().NoError(err)

		stmt, err := s.cnxn.NewStatement(s.ctx)
		s.Require().NoError(err)
		defer func() { s.NoError(stmt.Close(s.ctx)) }()
		s.Require().NoError(stmt.SetSubstraitPlan(s.ctx, s.substraitPlan(p, nil)))
		schema, err := stmt.(adbc.StatementExecuteSchema).ExecuteSchema(s.ctx)
		s.Require().NoError(err)
		s.Equal([]string{"x", "y"}, []string{schema.Field(0).Name, schema.Field(1).Name})

		rdr, _, err := stmt.ExecuteQuery(s.ctx)
		s.Require().NoError(err)
		defer rdr.Release()
		s.Require().True(rdr.Next())
		rec := rdr.RecordBatch()
		s.Equal([]int64{2}, rec.Column(0).(*array.Int64).Int64Values())
		s.Equal([]int64{2}, rec.Column(1).(*array.Int64).Int64Values())
		s.False(rdr.Next())
		s.NoError(rdr.Err())
	})
}

func (s *MySQLTestSuite) TestSubstraitSort() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_sort",
		"CREATE TABLE substrait_sort (id BIGINT NOT NULL PRIMARY KEY, v BIGINT)",
		"INSERT INTO substrait_sort VALUES (1, 30), (2, NULL), (3, 10), (4, 20), (5, NULL)",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_sort"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	schema := types.NamedStruct{
		Names: []string{"id", "v"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types: []types.Type{
				&types.Int64Type{Nullability: types.NullabilityRequired},
				&types.Int64Type{Nullability: types.NullabilityNullable},
			},
		},
	}
	// sortByV sorts by v in the given direction, then by id
	sortByV := func(b plan.Builder, input plan.Rel, direction types.SortDirection) (plan.Rel, error) {
		v, err := b.RootFieldRef(input, 1)
		if err != nil {
			return nil, err
		}
		id, err := b.RootFieldRef(input, 0)
		if err != nil {
			return nil, err
		}
		return b.Sort(input, expr.SortField{Expr: v, Kind: direction}, expr.SortField{Expr: id, Kind: types.SortAscNullsFirst})
	}
	sortScan := func(direction types.SortDirection) func(b plan.Builder, scan plan.Rel) (plan.Rel, error) {
		return func(b plan.Builder, scan plan.Rel) (plan.Rel, error) { return sortByV(b, scan, direction) }
	}

	for _, tc := range []struct {
		name  string
		build func(b plan.Builder, scan plan.Rel) (plan.Rel, error)
		// names are the root names of the plan's two columns, id and v
		names    []string
		expected []int64
	}{
		{name: "asc_nulls_first", build: sortScan(types.SortAscNullsFirst), expected: []int64{2, 5, 3, 4, 1}},
		{name: "asc_nulls_last", build: sortScan(types.SortAscNullsLast), expected: []int64{3, 4, 1, 2, 5}},
		{name: "desc_nulls_first", build: sortScan(types.SortDescNullsFirst), expected: []int64{2, 5, 1, 4, 3}},
		{name: "desc_nulls_last", build: sortScan(types.SortDescNullsLast), expected: []int64{1, 4, 3, 2, 5}},
		{
			// Unqualified, ORDER BY `v` would sort by the output column v,
			// which is the table's id
			name:     "output_named_like_key",
			build:    sortScan(types.SortAscNullsFirst),
			names:    []string{"v", "id"},
			expected: []int64{2, 5, 3, 4, 1},
		},
		{
			name: "top_n",
			build: func(b plan.Builder, scan plan.Rel) (plan.Rel, error) {
				sort, err := sortByV(b, scan, types.SortDescNullsLast)
				if err != nil {
					return nil, err
				}
				return b.Fetch(sort, 0, 2)
			},
			expected: []int64{1, 4},
		},
		{
			// The fetch returns the first 3 rows in primary key order
			name: "sort_over_fetch",
			build: func(b plan.Builder, scan plan.Rel) (plan.Rel, error) {
				fetch, err := b.Fetch(scan, 0, 3)
				if err != nil {
					return nil, err
				}
				return sortByV(b, fetch, types.SortAscNullsLast)
			},
			expected: []int64{3, 1, 2},
		},
		{
			// The filter over the fetch reads it as a subquery, and has to
			// keep its order
			name: "order_kept_through_subquery",
			build: func(b plan.Builder, scan plan.Rel) (plan.Rel, error) {
				sort, err := sortByV(b, scan, types.SortDescNullsLast)
				if err != nil {
					return nil, err
				}
				fetch, err := b.Fetch(sort, 0, 4)
				if err != nil {
					return nil, err
				}
				ref, err := b.RootFieldRef(fetch, 0)
				if err != nil {
					return nil, err
				}
				cond, err := b.ScalarFn(substraitext.SubstraitDefaultURNPrefix+"functions_comparison", "gt", nil, ref, expr.NewPrimitiveLiteral(int64(1), false))
				if err != nil {
					return nil, err
				}
				return b.Filter(fetch, cond)
			},
			expected: []int64{4, 3, 2},
		},
	} {
		s.Run(tc.name, func() {
			b := plan.NewBuilderDefault()
			rel, err := tc.build(b, b.NamedScan([]string{"substrait_sort"}, schema))
			s.Require().NoError(err)
			names := tc.names
			if names == nil {
				names = []string{"id", "v"}
			}
			p, err := b.Plan(rel, names)
			s.Require().NoError(err)

			got, err := s.substraitIDs(s.substraitPlan(p, nil))
			s.Require().NoError(err)
			s.Equal(tc.expected, got)
		})
	}
}

func (s *MySQLTestSuite) TestSubstraitReadProjection() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_read_projection",
		"CREATE TABLE substrait_read_projection (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(20), v BIGINT)",
		"INSERT INTO substrait_read_projection VALUES (1, 'a', 10), (2, 'b', 20), (3, NULL, 30), (4, 'd', NULL)",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_read_projection"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	schema := types.NamedStruct{
		Names: []string{"id", "name", "v"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types: []types.Type{
				&types.Int64Type{Nullability: types.NullabilityRequired},
				&types.StringType{Nullability: types.NullabilityNullable},
				&types.Int64Type{Nullability: types.NullabilityNullable},
			},
		},
	}
	cmp := substraitext.SubstraitDefaultURNPrefix + "functions_comparison"

	for _, tc := range []struct {
		name   string
		fields []int32
		// filter is the read's filter, which references the base schema
		filter func(b plan.Builder, base plan.Rel) expr.Expression
		// sortBy is the projected column to sort by
		sortBy   int32
		names    []string
		expected string
	}{
		{
			name:     "reordered_subset",
			fields:   []int32{2, 0},
			sortBy:   1,
			names:    []string{"v", "id"},
			expected: "SELECT v, id FROM substrait_read_projection ORDER BY id",
		},
		{
			name:   "filter_on_unprojected_column",
			fields: []int32{0},
			filter: func(b plan.Builder, base plan.Rel) expr.Expression {
				ref, err := b.RootFieldRef(base, 2)
				s.Require().NoError(err)
				f, err := b.ScalarFn(cmp, "gt", nil, ref, expr.NewPrimitiveLiteral(int64(15), false))
				s.Require().NoError(err)
				return f
			},
			names:    []string{"id"},
			expected: "SELECT id FROM substrait_read_projection WHERE v > 15 ORDER BY id",
		},
		{
			name:     "string_column",
			fields:   []int32{1, 0},
			sortBy:   1,
			names:    []string{"name", "id"},
			expected: "SELECT name, id FROM substrait_read_projection ORDER BY id",
		},
	} {
		s.Run(tc.name, func() {
			// The builder doesn't account for projections, so the plan is built
			// over a read of just the projected columns, and the base schema and
			// projection are set afterwards
			b := plan.NewBuilderDefault()
			projected := types.NamedStruct{Struct: types.StructType{Nullability: types.NullabilityRequired}}
			items := make([]*substraitpb.Expression_MaskExpression_StructItem, len(tc.fields))
			for i, field := range tc.fields {
				projected.Names = append(projected.Names, schema.Names[field])
				projected.Struct.Types = append(projected.Struct.Types, schema.Struct.Types[field])
				items[i] = &substraitpb.Expression_MaskExpression_StructItem{Field: field}
			}
			var filter expr.Expression
			if tc.filter != nil {
				filter = tc.filter(b, b.NamedScan([]string{"substrait_read_projection"}, schema))
			}
			scan := b.NamedScan([]string{"substrait_read_projection"}, projected)
			ref, err := b.RootFieldRef(scan, tc.sortBy)
			s.Require().NoError(err)
			sort, err := b.Sort(scan, expr.SortField{Expr: ref, Kind: types.SortAscNullsFirst})
			s.Require().NoError(err)
			p, err := b.Plan(sort, tc.names)
			s.Require().NoError(err)
			serialized := s.substraitPlan(p, func(pb *substraitpb.Plan) {
				read := pb.GetRelations()[0].GetRoot().GetInput().GetSort().GetInput().GetRead()
				read.BaseSchema = schema.ToProto()
				read.Projection = &substraitpb.Expression_MaskExpression{
					Select: &substraitpb.Expression_MaskExpression_StructSelect{StructItems: items},
				}
				if filter != nil {
					read.Filter = filter.ToProto()
				}
			})

			stmt, err := s.cnxn.NewStatement(s.ctx)
			s.Require().NoError(err)
			defer func() { s.NoError(stmt.Close(s.ctx)) }()

			s.Require().NoError(stmt.SetSqlQuery(s.ctx, tc.expected))
			expectedRdr, _, err := stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			s.Require().True(expectedRdr.Next())
			expected := expectedRdr.RecordBatch()
			expected.Retain()
			defer expected.Release()
			expectedRdr.Release()

			s.Require().NoError(stmt.SetSubstraitPlan(s.ctx, serialized))
			rdr, _, err := stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			defer rdr.Release()
			s.Require().True(rdr.Next())
			got := rdr.RecordBatch()
			s.Truef(array.RecordEqual(expected, got), "expected: %s\ngot: %s", expected, got)
			s.False(rdr.Next())
			s.NoError(rdr.Err())
		})
	}
}

func (s *MySQLTestSuite) TestSubstraitProject() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_project",
		"CREATE TABLE substrait_project (id BIGINT NOT NULL PRIMARY KEY, flag BOOLEAN, v BIGINT)",
		"INSERT INTO substrait_project VALUES (1, 0, 10), (2, 1, 20), (3, 2, NULL), (4, -1, 40), (5, NULL, 50)",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_project"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	schema := types.NamedStruct{
		Names: []string{"id", "flag", "v"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types: []types.Type{
				&types.Int64Type{Nullability: types.NullabilityRequired},
				&types.BooleanType{Nullability: types.NullabilityNullable},
				&types.Int64Type{Nullability: types.NullabilityNullable},
			},
		},
	}
	const (
		cmp     = substraitext.SubstraitDefaultURNPrefix + "functions_comparison"
		boolean = substraitext.SubstraitDefaultURNPrefix + "functions_boolean"
	)
	type builders struct {
		b    plan.Builder
		scan plan.Rel
		col  func(plan.Rel, int32) expr.Expression
		fn   func(string, string, ...types.FuncArg) expr.Expression
		i64  func(int64) expr.Expression
	}
	idAsc := func(b builders, rel plan.Rel) expr.SortField {
		return expr.SortField{Expr: b.col(rel, 0), Kind: types.SortAscNullsFirst}
	}

	// Results must match the SQL path: the same values, with the same types
	s.Run("same_as_sql", func() {
		for _, tc := range []struct {
			name     string
			build    func(b builders) (plan.Rel, error)
			names    []string
			expected string
		}{
			{
				name: "expressions",
				build: func(b builders) (plan.Rel, error) {
					p, err := b.b.Project(b.scan, b.fn(cmp, "gt", b.col(b.scan, 0), b.i64(2)), b.i64(5), expr.NewPrimitiveLiteral(1.5, false))
					if err != nil {
						return nil, err
					}
					return p.Remap(0, 3, 4, 5)
				},
				names:    []string{"id", "gt", "five", "fp"},
				expected: "SELECT id, id > 2 AS gt, 5 AS five, 1.5e0 AS fp FROM substrait_project ORDER BY id",
			},
			{
				name: "columns",
				build: func(b builders) (plan.Rel, error) {
					p, err := b.b.Project(b.scan, b.col(b.scan, 2), b.col(b.scan, 1))
					if err != nil {
						return nil, err
					}
					return p.Remap(3, 4)
				},
				names:    []string{"x", "y"},
				expected: "SELECT v AS x, flag AS y FROM substrait_project ORDER BY id",
			},
			{
				// flag is NULL in row 5, so it falls through to id > 3
				name: "if_then",
				build: func(b builders) (plan.Rel, error) {
					ifThen, err := expr.NewIfThen(
						expr.IfThenPair{If: b.col(b.scan, 1), Then: b.col(b.scan, 2)},
						expr.NewPrimitiveLiteral(int64(-1), true),
						expr.IfThenPair{If: b.fn(cmp, "gt", b.col(b.scan, 0), b.i64(3)), Then: expr.NewPrimitiveLiteral(int64(0), true)})
					if err != nil {
						return nil, err
					}
					p, err := b.b.Project(b.scan, ifThen)
					if err != nil {
						return nil, err
					}
					return p.Remap(3)
				},
				names:    []string{"x"},
				expected: "SELECT CASE WHEN flag <> 0 THEN v WHEN id > 3 THEN 0 ELSE -1 END AS x FROM substrait_project ORDER BY id",
			},
			{
				// Without an else, rows that match no case are NULL. A NULL
				// case never matches.
				name: "switch",
				build: func(b builders) (plan.Rel, error) {
					sw, err := expr.NewSwitch(b.col(b.scan, 2), nil,
						struct {
							If   expr.Literal
							Then expr.Expression
						}{expr.NewPrimitiveLiteral(int64(10), false), b.col(b.scan, 0)},
						struct {
							If   expr.Literal
							Then expr.Expression
						}{expr.NewNullLiteral(&types.Int64Type{Nullability: types.NullabilityNullable}), b.i64(100)},
						struct {
							If   expr.Literal
							Then expr.Expression
						}{expr.NewPrimitiveLiteral(int64(50), false), b.i64(5)})
					if err != nil {
						return nil, err
					}
					p, err := b.b.Project(b.scan, sw)
					if err != nil {
						return nil, err
					}
					return p.Remap(3)
				},
				names:    []string{"x"},
				expected: "SELECT CASE v WHEN 10 THEN id WHEN 50 THEN 5 END AS x FROM substrait_project ORDER BY id",
			},
		} {
			s.Run(tc.name, func() {
				b := plan.NewBuilderDefault()
				scan := b.NamedScan([]string{"substrait_project"}, schema)
				rel, err := tc.build(builders{b: b, scan: scan,
					col: func(rel plan.Rel, idx int32) expr.Expression {
						ref, err := b.RootFieldRef(rel, idx)
						s.Require().NoError(err)
						return ref
					},
					fn: func(urn, name string, args ...types.FuncArg) expr.Expression {
						f, err := b.ScalarFn(urn, name, nil, args...)
						s.Require().NoError(err)
						return f
					},
					i64: func(v int64) expr.Expression { return expr.NewPrimitiveLiteral(v, false) },
				})
				s.Require().NoError(err)
				p, err := b.Plan(rel, tc.names)
				s.Require().NoError(err)

				stmt, err := s.cnxn.NewStatement(s.ctx)
				s.Require().NoError(err)
				defer func() { s.NoError(stmt.Close(s.ctx)) }()

				s.Require().NoError(stmt.SetSqlQuery(s.ctx, tc.expected))
				expectedRdr, _, err := stmt.ExecuteQuery(s.ctx)
				s.Require().NoError(err)
				s.Require().True(expectedRdr.Next())
				expected := expectedRdr.RecordBatch()
				expected.Retain()
				defer expected.Release()
				expectedRdr.Release()

				s.Require().NoError(stmt.SetSubstraitPlan(s.ctx, s.substraitPlan(p, nil)))
				planSchema, err := stmt.(adbc.StatementExecuteSchema).ExecuteSchema(s.ctx)
				s.Require().NoError(err)
				s.Truef(expected.Schema().Equal(planSchema), "expected: %s\ngot: %s", expected.Schema(), planSchema)

				rdr, _, err := stmt.ExecuteQuery(s.ctx)
				s.Require().NoError(err)
				defer rdr.Release()
				s.Require().True(rdr.Next())
				got := rdr.RecordBatch()
				s.Truef(array.RecordEqual(expected, got), "expected: %s\ngot: %s", expected, got)
				s.False(rdr.Next())
				s.NoError(rdr.Err())
			})
		}
	})

	for _, tc := range []struct {
		name  string
		build func(b builders) (plan.Rel, error)
		// names are the root names, which default to the input columns
		names    []string
		expected []int64
	}{
		{
			// Rows 3 and 4 hold 2 and -1, which are true
			name: "boolean_column_as_condition",
			build: func(b builders) (plan.Rel, error) {
				return b.b.Filter(b.scan, b.col(b.scan, 1))
			},
			expected: []int64{2, 3, 4},
		},
		{
			name: "boolean_column_equal_true",
			build: func(b builders) (plan.Rel, error) {
				return b.b.Filter(b.scan, b.fn(cmp, "equal", b.col(b.scan, 1), expr.NewPrimitiveLiteral(true, false)))
			},
			expected: []int64{2, 3, 4},
		},
		{
			name: "boolean_column_is_not_true",
			build: func(b builders) (plan.Rel, error) {
				return b.b.Filter(b.scan, b.fn(cmp, "is_not_true", b.col(b.scan, 1)))
			},
			expected: []int64{1, 5},
		},
		{
			name: "boolean_column_not",
			build: func(b builders) (plan.Rel, error) {
				return b.b.Filter(b.scan, b.fn(boolean, "not", b.col(b.scan, 1)))
			},
			expected: []int64{1},
		},
		{
			name: "boolean_column_is_null",
			build: func(b builders) (plan.Rel, error) {
				return b.b.Filter(b.scan, b.fn(cmp, "is_null", b.col(b.scan, 1)))
			},
			expected: []int64{5},
		},
		{
			// -1 sorts as true, not before false
			name: "sort_by_boolean_column",
			build: func(b builders) (plan.Rel, error) {
				return b.b.Sort(b.scan,
					expr.SortField{Expr: b.col(b.scan, 1), Kind: types.SortDescNullsLast},
					idAsc(b, b.scan))
			},
			expected: []int64{2, 3, 4, 1, 5},
		},
		{
			name: "filter_over_projected_expression",
			build: func(b builders) (plan.Rel, error) {
				p, err := b.b.Project(b.scan, b.fn(cmp, "gt", b.col(b.scan, 2), b.i64(15)))
				if err != nil {
					return nil, err
				}
				return b.b.Filter(p, b.col(p, 3))
			},
			expected: []int64{2, 4, 5},
		},
		{
			name: "sort_by_projected_expression",
			build: func(b builders) (plan.Rel, error) {
				p, err := b.b.Project(b.scan, b.fn(cmp, "gt", b.col(b.scan, 2), b.i64(15)))
				if err != nil {
					return nil, err
				}
				return b.b.Sort(p, expr.SortField{Expr: b.col(p, 3), Kind: types.SortDescNullsLast}, idAsc(b, p))
			},
			expected: []int64{2, 4, 5, 1, 3},
		},
		{
			// A projected integer isn't read as a column position, which
			// would sort by the output column v in descending order
			name: "sort_by_projected_literal",
			build: func(b builders) (plan.Rel, error) {
				p, err := b.b.Project(b.scan, b.i64(3))
				if err != nil {
					return nil, err
				}
				return b.b.Sort(p, expr.SortField{Expr: b.col(p, 3), Kind: types.SortDescNullsLast}, idAsc(b, p))
			},
			names:    []string{"id", "flag", "v", "three"},
			expected: []int64{1, 2, 3, 4, 5},
		},
		{
			// The key uses the table's flag, not the output column named flag,
			// which is the table's id
			name: "sort_by_expression_with_output_named_like_column",
			build: func(b builders) (plan.Rel, error) {
				p, err := b.b.Project(b.scan, b.fn(boolean, "and", b.col(b.scan, 1)))
				if err != nil {
					return nil, err
				}
				sort, err := b.b.Sort(p, expr.SortField{Expr: b.col(p, 3), Kind: types.SortAscNullsFirst}, expr.SortField{Expr: b.col(p, 0), Kind: types.SortDescNullsLast})
				if err != nil {
					return nil, err
				}
				return sort.Remap(0)
			},
			names:    []string{"flag"},
			expected: []int64{5, 1, 4, 3, 2},
		},
		{
			name: "sort_by_constant_boolean",
			build: func(b builders) (plan.Rel, error) {
				return b.b.Sort(b.scan,
					expr.SortField{Expr: b.fn(boolean, "not", expr.NewPrimitiveLiteral(false, false)), Kind: types.SortAscNullsFirst},
					expr.SortField{Expr: b.col(b.scan, 2), Kind: types.SortDescNullsLast})
			},
			expected: []int64{5, 4, 2, 1, 3},
		},
		{
			name: "sort_by_projected_constant_boolean",
			build: func(b builders) (plan.Rel, error) {
				p, err := b.b.Project(b.scan, b.fn(boolean, "not", expr.NewPrimitiveLiteral(false, false)))
				if err != nil {
					return nil, err
				}
				return b.b.Sort(p,
					expr.SortField{Expr: b.col(p, 3), Kind: types.SortAscNullsFirst},
					expr.SortField{Expr: b.col(p, 2), Kind: types.SortDescNullsLast})
			},
			expected: []int64{5, 4, 2, 1, 3},
		},
		{
			name: "sort_by_literal_through_two_projects",
			build: func(b builders) (plan.Rel, error) {
				inner, err := b.b.Project(b.scan, b.i64(3))
				if err != nil {
					return nil, err
				}
				outer, err := b.b.Project(inner, b.col(inner, 3))
				if err != nil {
					return nil, err
				}
				sort, err := b.b.Sort(outer, expr.SortField{Expr: b.col(outer, 4), Kind: types.SortDescNullsLast}, idAsc(b, outer))
				if err != nil {
					return nil, err
				}
				return sort.Remap(0)
			},
			expected: []int64{1, 2, 3, 4, 5},
		},
		{
			// The filter is applied to a subquery, whose flag column holds the
			// table's values
			name: "boolean_subquery_column_as_condition",
			build: func(b builders) (plan.Rel, error) {
				fetch, err := b.b.Fetch(b.scan, 0, 5)
				if err != nil {
					return nil, err
				}
				return b.b.Filter(fetch, b.col(fetch, 1))
			},
			expected: []int64{2, 3, 4},
		},
		{
			name: "sort_by_boolean_subquery_column",
			build: func(b builders) (plan.Rel, error) {
				fetch, err := b.b.Fetch(b.scan, 0, 5)
				if err != nil {
					return nil, err
				}
				return b.b.Sort(fetch,
					expr.SortField{Expr: b.col(fetch, 1), Kind: types.SortDescNullsLast},
					idAsc(b, fetch))
			},
			expected: []int64{2, 3, 4, 1, 5},
		},
		{
			// The fetch returns the first 3 rows in primary key order
			name: "filter_over_projected_expression_over_fetch",
			build: func(b builders) (plan.Rel, error) {
				fetch, err := b.b.Fetch(b.scan, 0, 3)
				if err != nil {
					return nil, err
				}
				p, err := b.b.Project(fetch, b.fn(cmp, "gt", b.col(fetch, 0), b.i64(1)))
				if err != nil {
					return nil, err
				}
				return b.b.Filter(p, b.col(p, 3))
			},
			expected: []int64{2, 3},
		},
	} {
		s.Run(tc.name, func() {
			b := plan.NewBuilderDefault()
			scan := b.NamedScan([]string{"substrait_project"}, schema)
			rel, err := tc.build(builders{b: b, scan: scan,
				col: func(rel plan.Rel, idx int32) expr.Expression {
					ref, err := b.RootFieldRef(rel, idx)
					s.Require().NoError(err)
					return ref
				},
				fn: func(urn, name string, args ...types.FuncArg) expr.Expression {
					f, err := b.ScalarFn(urn, name, nil, args...)
					s.Require().NoError(err)
					return f
				},
				i64: func(v int64) expr.Expression { return expr.NewPrimitiveLiteral(v, false) },
			})
			s.Require().NoError(err)
			names := tc.names
			if names == nil {
				names = []string{"id", "flag", "v", "extra"}[:rel.RecordType().FieldCount()]
			}
			p, err := b.Plan(rel, names)
			s.Require().NoError(err)

			got, err := s.substraitIDs(s.substraitPlan(p, nil))
			s.Require().NoError(err)
			s.Equal(tc.expected, got)
		})
	}
}

// TestSubstraitZeroDate checks null tests on a NOT NULL DATE column holding
// a zero date, which MySQL's IS NULL treats as NULL.
func (s *MySQLTestSuite) TestSubstraitZeroDate() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_zero_date",
		"CREATE TABLE substrait_zero_date (id BIGINT NOT NULL PRIMARY KEY, d DATE NOT NULL)",
		// IGNORE allows zero dates despite NO_ZERO_DATE and strict mode
		"INSERT IGNORE INTO substrait_zero_date VALUES (1, '0000-00-00'), (2, '2024-01-01')",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_zero_date"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	schema := types.NamedStruct{
		Names: []string{"id", "d"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types: []types.Type{
				&types.Int64Type{Nullability: types.NullabilityRequired},
				&types.DateType{Nullability: types.NullabilityRequired},
			},
		},
	}
	for _, tc := range []struct {
		fn       string
		expected []int64
	}{
		{"is_null", []int64{}},
		{"is_not_null", []int64{1, 2}},
	} {
		s.Run(tc.fn, func() {
			b := plan.NewBuilderDefault()
			scan := b.NamedScan([]string{"substrait_zero_date"}, schema)
			ref, err := b.RootFieldRef(scan, 1)
			s.Require().NoError(err)
			cond, err := b.ScalarFn(substraitext.SubstraitDefaultURNPrefix+"functions_comparison", tc.fn, nil, ref)
			s.Require().NoError(err)
			filter, err := b.Filter(scan, cond)
			s.Require().NoError(err)
			ids, err := filter.Remap(0)
			s.Require().NoError(err)
			p, err := b.Plan(ids, []string{"id"})
			s.Require().NoError(err)

			got, err := s.substraitIDs(s.substraitPlan(p, nil))
			s.Require().NoError(err)
			slices.Sort(got)
			s.Equal(tc.expected, got)
		})
	}
}

// substraitDialectFunctions reads the scalar function implementations listed
// in substrait_dialect.yaml, keyed the way substrait-go identifies function
// variants (e.g. "equal:any_any").
//
// TODO: use substrait-go's dialect support (functions.LoadDialect) instead
// once we can upgrade to a version that reads the dialect format defined in
// the Substrait specification. v8 only reads an older, incompatible format.
type substraitDialectFunction struct {
	Source         string   `yaml:"source"`
	Name           string   `yaml:"name"`
	SupportedImpls []string `yaml:"supported_impls"`
}

func substraitDialectFunctions() (map[substraitext.ID]bool, error) {
	data, err := os.ReadFile("substrait_dialect.yaml")
	if err != nil {
		return nil, err
	}
	var dialect struct {
		Dependencies                map[string]string          `yaml:"dependencies"`
		SupportedScalarFunctions    []substraitDialectFunction `yaml:"supported_scalar_functions"`
		SupportedAggregateFunctions []substraitDialectFunction `yaml:"supported_aggregate_functions"`
	}
	if err := yaml.Unmarshal(data, &dialect); err != nil {
		return nil, err
	}
	functions := map[substraitext.ID]bool{}
	for _, fn := range slices.Concat(dialect.SupportedScalarFunctions, dialect.SupportedAggregateFunctions) {
		urn, ok := dialect.Dependencies[fn.Source]
		if !ok {
			return nil, fmt.Errorf("function %s uses undeclared dependency %q", fn.Name, fn.Source)
		}
		for _, impl := range fn.SupportedImpls {
			functions[substraitext.ID{URN: urn, Name: fn.Name + ":" + impl}] = true
		}
	}
	return functions, nil
}

// substraitCaseException marks Substrait test cases whose outcome differs
// from what substrait_dialect.yaml implies.
type substraitCaseException struct {
	reason string
	match  func(tc *parser.TestCase) bool
	// skip means the case isn't run at all; otherwise the translator must
	// refuse it
	skip bool
}

var substraitCaseExceptions = []substraitCaseException{
	{
		// The dialect can't express this: listing FP32/FP64 implies all
		// their literals are supported
		reason: "MySQL has no infinity or NaN literals",
		match: func(tc *parser.TestCase) bool {
			// The expected result is a literal in the generated query too
			return tc.FuncType == parser.ScalarFuncType &&
				slices.ContainsFunc(append([]*parser.CaseLiteral{tc.Result}, tc.Args...), func(arg *parser.CaseLiteral) bool {
					return isNonFinite(arg.Value)
				})
		},
	},
	{
		reason: "MySQL can't store infinity or NaN",
		match: func(tc *parser.TestCase) bool {
			if tc.FuncType != parser.AggregateFuncType {
				return false
			}
			columns, err := tc.GetAggregateColumnsData()
			if err != nil {
				return false
			}
			return isNonFinite(tc.Result.Value) || slices.ContainsFunc(columns, func(column []expr.Literal) bool {
				return slices.ContainsFunc(column, func(lit expr.Literal) bool { return isNonFinite(lit) })
			})
		},
		skip: true,
	},
	{
		// Can't be compared with the result, since the types differ
		reason: "the test case expects a sum of decimals with a different scale",
		match: func(tc *parser.TestCase) bool {
			if tc.FuncType != parser.AggregateFuncType || tc.FuncName != "sum" || len(tc.AggregateArgs) != 1 {
				return false
			}
			arg, ok := tc.GetArgTypes()[0].(*types.DecimalType)
			result, ok2 := tc.Result.Type.(*types.DecimalType)
			return ok && ok2 && arg.Scale != result.Scale
		},
		skip: true,
	},
	{
		// Can't be compared with the expected result, since the types differ
		reason: "the test case expects a boolean result from a function returning decimal",
		match: func(tc *parser.TestCase) bool {
			return tc.String() == "nullif(null::decimal?<38,0>, null::decimal?<38,0>) = null::boolean?"
		},
		skip: true,
	},
}

func isNonFinite(lit any) bool {
	switch v := lit.(type) {
	case *expr.PrimitiveLiteral[float32]:
		return math.IsInf(float64(v.Value), 0) || math.IsNaN(float64(v.Value))
	case *expr.PrimitiveLiteral[float64]:
		return math.IsInf(v.Value, 0) || math.IsNaN(v.Value)
	}
	return false
}

// TestSubstraitFunctionCases runs the comparison and boolean function test
// cases, and all aggregate function test cases, from the Substrait
// specification. A scalar case f(args) = result becomes the condition
// is_not_distinct_from(f(args), result) in a filter over a one-row table, so
// the row is returned exactly when the function gives the expected result,
// including NULL. An aggregate case's values are loaded into a table, and the
// condition filters the aggregate's single row in the same way. Cases whose
// function implementation is listed in substrait_dialect.yaml must give the
// expected result, and all others must be rejected as unsupported, unless an
// entry in substraitCaseExceptions says otherwise. This also keeps the
// dialect in sync with the translator.
func (s *MySQLTestSuite) TestSubstraitFunctionCases() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_one",
		"CREATE TABLE substrait_one (id BIGINT NOT NULL PRIMARY KEY)",
		"INSERT INTO substrait_one VALUES (1)",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_one"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()
	schema := types.NamedStruct{
		Names: []string{"id"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types:       []types.Type{&types.Int64Type{Nullability: types.NullabilityRequired}},
		},
	}
	dialect, err := substraitDialectFunctions()
	s.Require().NoError(err)
	collection := substraitext.GetDefaultCollectionWithNoError()
	funcRegistry := functions.NewFunctionRegistry(collection)
	testsFS := substrait.GetSubstraitTestsFS()
	// Outcomes per function variant, and the number of cases each exception
	// matched
	passed := map[substraitext.ID]int{}
	refused := map[substraitext.ID]int{}
	exceptionMatches := make([]int, len(substraitCaseExceptions))
	var paths []string
	for _, dir := range []string{"tests/cases/comparison", "tests/cases/boolean"} {
		entries, err := fs.ReadDir(testsFS, dir)
		s.Require().NoError(err)
		for _, entry := range entries {
			paths = append(paths, dir+"/"+entry.Name())
		}
	}
	// The other aggregate test files use enum arguments, which substrait-go
	// can't parse
	paths = append(paths,
		"tests/cases/aggregate_generic/count.test",
		"tests/cases/aggregate_approx/approx_count_distinct.test",
		"tests/cases/arithmetic/sum.test",
		"tests/cases/arithmetic/min.test",
		"tests/cases/arithmetic/max.test",
		"tests/cases/arithmetic_decimal/sum_decimal.test",
		"tests/cases/arithmetic_decimal/min_decimal.test",
		"tests/cases/arithmetic_decimal/max_decimal.test",
	)
	for _, path := range paths {
		{
			file, err := parser.ParseTestCaseFileFromFS(testsFS, path)
			s.Require().NoError(err, path)
			for _, tc := range file.TestCases {
				var exception *substraitCaseException
				for i := range substraitCaseExceptions {
					if substraitCaseExceptions[i].match(tc) {
						exceptionMatches[i]++
						exception = &substraitCaseExceptions[i]
						break
					}
				}

				if tc.FuncType == parser.AggregateFuncType {
					s.Run(tc.String(), func() {
						if exception != nil && exception.skip {
							s.T().Skip(exception.reason)
						}
						id, ok := s.runAggregateCase(tc, funcRegistry, dialect, exception)
						switch {
						case ok:
							passed[id]++
						case len(tc.Options) == 0:
							// Options are never supported, so only count
							// other refusals
							refused[id]++
						}
					})
					continue
				}
				s.Run(tc.String(), func() {
					if exception != nil && exception.skip {
						s.T().Skip(exception.reason)
					}
					b := plan.NewBuilderDefault()
					scan := b.NamedScan([]string{"substrait_one"}, schema)
					reg := b.GetExprBuilder().Reg
					fn, err := tc.GetScalarFunctionInvocation(&reg, funcRegistry)
					s.Require().NoError(err)
					// Function options aren't supported, and a dialect lists
					// the ones it requires
					inDialect := dialect[fn.ID()] && len(tc.Options) == 0

					cond, err := b.ScalarFn(substraitext.SubstraitDefaultURNPrefix+"functions_comparison", "is_not_distinct_from", nil, fn, tc.Result.Value)
					s.Require().NoError(err)
					filter, err := b.Filter(scan, cond)
					s.Require().NoError(err)
					p, err := b.Plan(filter, []string{"id"})
					s.Require().NoError(err)

					ids, err := s.substraitIDs(s.substraitPlan(p, nil))
					if !inDialect || exception != nil {
						reason := "not in substrait_dialect.yaml"
						if exception != nil {
							reason = exception.reason
						}
						var adbcErr adbc.Error
						s.Require().ErrorAs(err, &adbcErr, "expected the case to be refused: %s", reason)
						s.Require().Equal(adbc.StatusNotImplemented, adbcErr.Code, "%s", err)
						refused[fn.ID()]++
						return
					}
					s.Require().NoError(err, "%s is in substrait_dialect.yaml", fn.ID())
					s.Equal([]int64{1}, ids, "result differs from %s", tc.Result)
					passed[fn.ID()]++
				})
			}
		}
	}

	// The harness checks results with is_not_distinct_from, which is
	// translated by the code under test, so make sure a wrong expected value
	// is caught
	s.Run("negative_control", func() {
		b := plan.NewBuilderDefault()
		scan := b.NamedScan([]string{"substrait_one"}, schema)
		const cmp = substraitext.SubstraitDefaultURNPrefix + "functions_comparison"
		eq, err := b.ScalarFn(cmp, "equal", nil, expr.NewPrimitiveLiteral(int64(1), false), expr.NewPrimitiveLiteral(int64(1), false))
		s.Require().NoError(err)
		for _, tc := range []struct {
			expected expr.Expression
			ids      []int64
		}{
			{expr.NewPrimitiveLiteral(true, false), []int64{1}},
			{expr.NewPrimitiveLiteral(false, false), []int64{}},
			{expr.NewNullLiteral(&types.BooleanType{Nullability: types.NullabilityNullable}), []int64{}},
		} {
			cond, err := b.ScalarFn(cmp, "is_not_distinct_from", nil, eq, tc.expected)
			s.Require().NoError(err)
			filter, err := b.Filter(scan, cond)
			s.Require().NoError(err)
			p, err := b.Plan(filter, []string{"id"})
			s.Require().NoError(err)
			ids, err := s.substraitIDs(s.substraitPlan(p, nil))
			s.Require().NoError(err)
			s.Equal(tc.ids, ids, "equal(1, 1) compared with %s", tc.expected)
		}
	})

	for i, exception := range substraitCaseExceptions {
		s.Positivef(exceptionMatches[i], "exception %q matches no test cases", exception.reason)
	}
	// Variants without any test cases upstream, such as is_distinct_from,
	// are only covered by TestSubstraitFilter
	for id := range refused {
		if dialect[id] {
			s.Positivef(passed[id], "every test case for %s was refused", id)
		}
	}
	s.T().Logf("Substrait function cases passed: %v", passed)
	s.T().Logf("Substrait function cases refused: %v", refused)
}

// runAggregateCase runs an aggregate function test case from the Substrait
// specification, and reports whether it passed or was refused.
func (s *MySQLTestSuite) runAggregateCase(tc *parser.TestCase, funcRegistry functions.FunctionRegistry, dialect map[substraitext.ID]bool, exception *substraitCaseException) (substraitext.ID, bool) {
	columns, err := tc.GetAggregateColumnsData()
	s.Require().NoError(err)
	columnTypes := tc.GetArgTypes()
	names := make([]string, len(columnTypes))
	definitions := make([]string, len(columnTypes))
	for i, typ := range columnTypes {
		names[i] = fmt.Sprintf("c%d", i)
		var sqlType string
		switch typ := typ.(type) {
		case *types.BooleanType:
			sqlType = "BOOLEAN"
		case *types.Int8Type:
			sqlType = "TINYINT"
		case *types.Int16Type:
			sqlType = "SMALLINT"
		case *types.Int32Type:
			sqlType = "INT"
		case *types.Int64Type:
			sqlType = "BIGINT"
		case *types.Float32Type:
			sqlType = "FLOAT"
		case *types.Float64Type:
			sqlType = "DOUBLE"
		case *types.DecimalType:
			sqlType = fmt.Sprintf("DECIMAL(%d, %d)", typ.Precision, typ.Scale)
		default:
			s.Failf("unsupported column type", "%s", typ)
		}
		definitions[i] = names[i] + " " + sqlType
	}
	queries := []string{
		"DROP TABLE IF EXISTS substrait_aggregate_case",
		"CREATE TABLE substrait_aggregate_case (" + strings.Join(definitions, ", ") + ")",
	}
	for row := range columns[0] {
		values := make([]string, len(columns))
		for i, column := range columns {
			switch v := column[row].(type) {
			case *expr.NullLiteral:
				values[i] = "NULL"
			case interface{ ValueString() string }:
				values[i] = v.ValueString()
			default:
				s.Failf("unsupported value", "%s", v)
			}
		}
		queries = append(queries, "INSERT INTO substrait_aggregate_case VALUES ("+strings.Join(values, ", ")+")")
	}
	for _, query := range queries {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err, query)
	}

	b := plan.NewBuilderDefault()
	nullable := make([]types.Type, len(columnTypes))
	for i, typ := range columnTypes {
		nullable[i] = typ.WithNullability(types.NullabilityNullable)
	}
	scan := b.NamedScan([]string{"substrait_aggregate_case"}, types.NamedStruct{
		Names:  names,
		Struct: types.StructType{Nullability: types.NullabilityRequired, Types: nullable},
	})
	reg := b.GetExprBuilder().Reg
	fn, err := tc.GetAggregateFunctionInvocation(&reg, funcRegistry)
	s.Require().NoError(err)
	// Function options aren't supported, and a dialect lists the ones it
	// requires
	inDialect := dialect[fn.ID()] && len(tc.Options) == 0

	// The count makes a row for substraitIDs to read
	count, err := b.AggregateFn(substraitext.SubstraitDefaultURNPrefix+"functions_aggregate_generic", "count", nil)
	s.Require().NoError(err)
	agg, err := b.AggregateColumns(scan, []plan.AggRelMeasure{b.Measure(fn, nil), b.Measure(count, nil)})
	s.Require().NoError(err)
	// Cases expecting an error have no result to compare with
	expectError := tc.Result.SubstraitError != nil
	var output plan.Rel = agg
	if !expectError {
		result, err := b.RootFieldRef(agg, 0)
		s.Require().NoError(err)
		cond, err := b.ScalarFn(substraitext.SubstraitDefaultURNPrefix+"functions_comparison", "is_not_distinct_from", nil, result, tc.Result.Value)
		s.Require().NoError(err)
		output, err = b.Filter(agg, cond)
		s.Require().NoError(err)
	}
	output, err = output.Remap(1)
	s.Require().NoError(err)
	p, err := b.Plan(output, []string{"n"})
	s.Require().NoError(err)

	ids, err := s.substraitIDs(s.substraitPlan(p, nil))
	if !inDialect || exception != nil {
		reason := "not in substrait_dialect.yaml"
		if exception != nil {
			reason = exception.reason
		}
		var adbcErr adbc.Error
		s.Require().ErrorAs(err, &adbcErr, "expected the case to be refused: %s", reason)
		s.Require().Equal(adbc.StatusNotImplemented, adbcErr.Code, "%s", err)
		return fn.ID(), false
	}
	if expectError {
		s.Require().Error(err, "%s should fail", tc)
		return fn.ID(), true
	}
	s.Require().NoError(err, "%s is in substrait_dialect.yaml", fn.ID())
	s.Equal([]int64{int64(len(columns[0]))}, ids, "result differs from %s", tc.Result)
	return fn.ID(), true
}
