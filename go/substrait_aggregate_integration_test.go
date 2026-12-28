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

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/substrait-io/substrait-go/v8/expr"
	substraitext "github.com/substrait-io/substrait-go/v8/extensions"
	"github.com/substrait-io/substrait-go/v8/plan"
	"github.com/substrait-io/substrait-go/v8/types"
)

// queryTable runs a query, either SQL or a serialized Substrait plan, and
// returns all of its rows.
func (s *MySQLTestSuite) queryTable(sql string, substraitPlan []byte) arrow.Table {
	stmt, err := s.cnxn.NewStatement(s.ctx)
	s.Require().NoError(err)
	defer func() { s.NoError(stmt.Close(s.ctx)) }()
	if substraitPlan != nil {
		s.Require().NoError(stmt.SetSubstraitPlan(s.ctx, substraitPlan))
	} else {
		s.Require().NoError(stmt.SetSqlQuery(s.ctx, sql))
	}
	rdr, _, err := stmt.ExecuteQuery(s.ctx)
	s.Require().NoError(err)
	defer rdr.Release()
	var records []arrow.RecordBatch
	for rdr.Next() {
		rec := rdr.RecordBatch()
		rec.Retain()
		records = append(records, rec)
	}
	s.Require().NoError(rdr.Err())
	table := array.NewTableFromRecords(rdr.Schema(), records)
	for _, rec := range records {
		rec.Release()
	}
	return table
}

func (s *MySQLTestSuite) TestSubstraitAggregate() {
	for _, query := range []string{
		"DROP TABLE IF EXISTS substrait_aggregate",
		"CREATE TABLE substrait_aggregate (id BIGINT NOT NULL PRIMARY KEY, k INT, b BOOLEAN, v BIGINT, f DOUBLE, d DECIMAL(10, 2), dt DATE, r FLOAT)",
		"INSERT INTO substrait_aggregate VALUES " +
			"(1, 1, 1, 10, 1.5, 1.25, '2024-01-01', 1), (2, 1, 0, 20, NULL, 2.50, '2024-06-01', 2), " +
			"(3, 2, 2, NULL, 2.5, NULL, NULL, 0.1), (4, NULL, -1, 40, -1.0, 3.75, '2023-01-01', 2), " +
			"(5, NULL, NULL, 50, 4.0, -1.00, '2025-01-01', NULL), (6, 2, 0, 60, 0.5, 0.10, '2024-03-03', 0.2)",
	} {
		s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, query))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.Require().NoError(err)
	}
	defer func() {
		s.NoError(s.stmt.SetSqlQuery(s.ctx, "DROP TABLE substrait_aggregate"))
		_, err := s.stmt.ExecuteUpdate(s.ctx)
		s.NoError(err)
	}()

	schema := types.NamedStruct{
		Names: []string{"id", "k", "b", "v", "f", "d", "dt", "r"},
		Struct: types.StructType{
			Nullability: types.NullabilityRequired,
			Types: []types.Type{
				&types.Int64Type{Nullability: types.NullabilityRequired},
				&types.Int32Type{Nullability: types.NullabilityNullable},
				&types.BooleanType{Nullability: types.NullabilityNullable},
				&types.Int64Type{Nullability: types.NullabilityNullable},
				&types.Float64Type{Nullability: types.NullabilityNullable},
				&types.DecimalType{Precision: 10, Scale: 2, Nullability: types.NullabilityNullable},
				&types.DateType{Nullability: types.NullabilityNullable},
				&types.Float32Type{Nullability: types.NullabilityNullable},
			},
		},
	}
	const (
		prefix     = substraitext.SubstraitDefaultURNPrefix
		cmp        = prefix + "functions_comparison"
		generic    = prefix + "functions_aggregate_generic"
		arithmetic = prefix + "functions_arithmetic"
		decimal    = prefix + "functions_arithmetic_decimal"
		datetime   = prefix + "functions_datetime"
		boolean    = prefix + "functions_boolean"
	)
	type builders struct {
		b       plan.Builder
		scan    plan.Rel
		col     func(plan.Rel, int32) expr.Expression
		fn      func(string, string, ...types.FuncArg) expr.Expression
		measure func(urn, name string, filter expr.Expression, args ...types.FuncArg) plan.AggRelMeasure
		// sorted sorts by the given columns, ascending with NULLs first,
		// since groups come in no particular order
		sorted func(plan.Rel, ...int32) (plan.Rel, error)
	}
	i64 := func(v int64) expr.Expression { return expr.NewPrimitiveLiteral(v, false) }

	for _, tc := range []struct {
		name  string
		build func(b builders) (plan.Rel, error)
		names []string
		// expected is the equivalent SQL query
		expected string
	}{
		{
			name: "group_by",
			build: func(b builders) (plan.Rel, error) {
				agg, err := b.b.AggregateColumns(b.scan, []plan.AggRelMeasure{
					b.measure(generic, "count", nil),
					b.measure(generic, "count:any", nil, b.col(b.scan, 3)),
					b.measure(arithmetic, "sum", nil, b.col(b.scan, 3)),
					b.measure(arithmetic, "sum0", nil, b.col(b.scan, 3)),
					b.measure(arithmetic, "min", nil, b.col(b.scan, 4)),
					b.measure(arithmetic, "avg", nil, b.col(b.scan, 4)),
					b.measure(decimal, "max", nil, b.col(b.scan, 5)),
					b.measure(decimal, "sum", nil, b.col(b.scan, 5)),
					b.measure(datetime, "min", nil, b.col(b.scan, 6)),
				}, 1)
				if err != nil {
					return nil, err
				}
				return b.sorted(agg, 0)
			},
			names: []string{"k", "n", "nv", "s", "s0", "mn", "av", "mx", "sd", "mdt"},
			expected: "SELECT k, COUNT(*) AS n, COUNT(v) AS nv, SUM(v) AS s, COALESCE(SUM(v), 0) AS s0, MIN(f) AS mn, " +
				"AVG(f) AS av, MAX(d) AS mx, SUM(d) AS sd, MIN(dt) AS mdt FROM substrait_aggregate GROUP BY k ORDER BY k",
		},
		{
			// b holds -1 and 2, which are true
			name: "bool_and_bool_or",
			build: func(b builders) (plan.Rel, error) {
				agg, err := b.b.AggregateColumns(b.scan, []plan.AggRelMeasure{
					b.measure(boolean, "bool_and", nil, b.col(b.scan, 2)),
					b.measure(boolean, "bool_or", nil, b.col(b.scan, 2)),
				}, 1)
				if err != nil {
					return nil, err
				}
				return b.sorted(agg, 0)
			},
			names:    []string{"k", "a", "o"},
			expected: "SELECT k, MIN(b <> 0) AS a, MAX(b <> 0) AS o FROM substrait_aggregate GROUP BY k ORDER BY k",
		},
		{
			// Without groups, there is a row even for no input rows
			name: "global_over_no_rows",
			build: func(b builders) (plan.Rel, error) {
				filter, err := b.b.Filter(b.scan, b.fn(cmp, "gt", b.col(b.scan, 0), i64(100)))
				if err != nil {
					return nil, err
				}
				return b.b.AggregateColumns(filter, []plan.AggRelMeasure{
					b.measure(generic, "count", nil),
					b.measure(arithmetic, "sum", nil, b.col(filter, 3)),
				})
			},
			names:    []string{"n", "s"},
			expected: "SELECT COUNT(*) AS n, SUM(v) AS s FROM substrait_aggregate WHERE id > 100",
		},
		{
			name: "groups_over_no_rows",
			build: func(b builders) (plan.Rel, error) {
				filter, err := b.b.Filter(b.scan, b.fn(cmp, "gt", b.col(b.scan, 0), i64(100)))
				if err != nil {
					return nil, err
				}
				return b.b.AggregateColumns(filter, []plan.AggRelMeasure{b.measure(generic, "count", nil)}, 1)
			},
			names:    []string{"k", "n"},
			expected: "SELECT k, COUNT(*) AS n FROM substrait_aggregate WHERE id > 100 GROUP BY k",
		},
		{
			// A constant key makes one group, but none for no input rows
			name: "integer_literal_key",
			build: func(b builders) (plan.Rel, error) {
				return b.b.AggregateExprs(b.scan, []plan.AggRelMeasure{b.measure(generic, "count", nil)}, []expr.Expression{i64(7)})
			},
			names:    []string{"k", "n"},
			expected: "SELECT 7 AS k, COUNT(*) AS n FROM substrait_aggregate",
		},
		{
			name: "integer_literal_key_over_no_rows",
			build: func(b builders) (plan.Rel, error) {
				filter, err := b.b.Filter(b.scan, b.fn(cmp, "gt", b.col(b.scan, 0), i64(100)))
				if err != nil {
					return nil, err
				}
				return b.b.AggregateExprs(filter, []plan.AggRelMeasure{b.measure(generic, "count", nil)}, []expr.Expression{i64(7)})
			},
			names: []string{"k", "n"},
			// GROUP BY k would group by the table's k
			expected: "SELECT 7 AS k, COUNT(*) AS n FROM substrait_aggregate WHERE id > 100 GROUP BY 'constant'",
		},
		{
			// v > 25 is NULL, false or true
			name: "group_by_boolean_expression",
			build: func(b builders) (plan.Rel, error) {
				agg, err := b.b.AggregateExprs(b.scan, []plan.AggRelMeasure{b.measure(generic, "count", nil)},
					[]expr.Expression{b.fn(cmp, "gt", b.col(b.scan, 3), i64(25))})
				if err != nil {
					return nil, err
				}
				return b.sorted(agg, 0)
			},
			names:    []string{"big", "n"},
			expected: "SELECT v > 25 AS big, COUNT(*) AS n FROM substrait_aggregate GROUP BY big ORDER BY big",
		},
		{
			name: "distinct_and_measure_filters",
			build: func(b builders) (plan.Rel, error) {
				big := b.fn(cmp, "gt", b.col(b.scan, 3), i64(15))
				count := b.measure(generic, "count:any", big, b.col(b.scan, 1))
				distinct, err := expr.NewAggregateFunc(b.b.GetExprBuilder().Reg, count.Measure().ID(), nil,
					types.AggInvocationDistinct, types.AggPhaseInitialToResult, nil, b.col(b.scan, 1))
				if err != nil {
					return nil, err
				}
				return b.b.AggregateColumns(b.scan, []plan.AggRelMeasure{
					b.measure(generic, "count", big),
					b.b.Measure(distinct, big),
					b.measure(arithmetic, "sum0", b.fn(cmp, "gt", b.col(b.scan, 3), i64(100)), b.col(b.scan, 3)),
				})
			},
			names: []string{"n", "nk", "s0"},
			expected: "SELECT COUNT(CASE WHEN v > 15 THEN 1 END) AS n, COUNT(DISTINCT CASE WHEN v > 15 THEN k END) AS nk, " +
				"COALESCE(SUM(CASE WHEN v > 100 THEN v END), 0) AS s0 FROM substrait_aggregate",
		},
		{
			// A filter on an aggregate, like HAVING
			name: "filter_over_aggregate",
			build: func(b builders) (plan.Rel, error) {
				agg, err := b.b.AggregateColumns(b.scan, []plan.AggRelMeasure{b.measure(arithmetic, "sum", nil, b.col(b.scan, 3))}, 1)
				if err != nil {
					return nil, err
				}
				filter, err := b.b.Filter(agg, b.fn(cmp, "gt", b.col(agg, 1), i64(30)))
				if err != nil {
					return nil, err
				}
				return b.sorted(filter, 0)
			},
			names:    []string{"k", "s"},
			expected: "SELECT k, SUM(v) AS s FROM substrait_aggregate GROUP BY k HAVING SUM(v) > 30 ORDER BY k",
		},
		{
			// MySQL averages FLOATs as doubles, but the average of fp32 is an
			// fp32: for 0.1 and 0.2, 0.15000000596 instead of 0.15000000224
			name: "fp32_avg_compared",
			build: func(b builders) (plan.Rel, error) {
				agg, err := b.b.AggregateColumns(b.scan, []plan.AggRelMeasure{b.measure(arithmetic, "avg", nil, b.col(b.scan, 7))}, 1)
				if err != nil {
					return nil, err
				}
				return b.b.Filter(agg, b.fn(cmp, "equal", b.col(agg, 1), expr.NewPrimitiveLiteral(float32(0.15), false)))
			},
			names:    []string{"k", "a"},
			expected: "SELECT k, CAST(AVG(r) AS FLOAT) AS a FROM substrait_aggregate GROUP BY k HAVING k = 2",
		},
		{
			// Groups of the first few rows by id
			name: "over_fetch",
			build: func(b builders) (plan.Rel, error) {
				sorted, err := b.sorted(b.scan, 0)
				if err != nil {
					return nil, err
				}
				fetch, err := b.b.Fetch(sorted, 0, 3)
				if err != nil {
					return nil, err
				}
				agg, err := b.b.AggregateColumns(fetch, []plan.AggRelMeasure{b.measure(generic, "count", nil)}, 1)
				if err != nil {
					return nil, err
				}
				return b.sorted(agg, 0)
			},
			names:    []string{"k", "n"},
			expected: "SELECT k, COUNT(*) AS n FROM (SELECT k FROM substrait_aggregate ORDER BY id LIMIT 3) AS s GROUP BY k ORDER BY k",
		},
	} {
		s.Run(tc.name, func() {
			b := plan.NewBuilderDefault()
			scan := b.NamedScan([]string{"substrait_aggregate"}, schema)
			col := func(rel plan.Rel, idx int32) expr.Expression {
				ref, err := b.RootFieldRef(rel, idx)
				s.Require().NoError(err)
				return ref
			}
			rel, err := tc.build(builders{
				b:    b,
				scan: scan,
				col:  col,
				fn: func(urn, name string, args ...types.FuncArg) expr.Expression {
					f, err := b.ScalarFn(urn, name, nil, args...)
					s.Require().NoError(err)
					return f
				},
				measure: func(urn, name string, filter expr.Expression, args ...types.FuncArg) plan.AggRelMeasure {
					f, err := b.AggregateFn(urn, name, nil, args...)
					s.Require().NoError(err)
					return b.Measure(f, filter)
				},
				sorted: func(rel plan.Rel, cols ...int32) (plan.Rel, error) {
					fields := make([]expr.SortField, len(cols))
					for i, c := range cols {
						fields[i] = expr.SortField{Expr: col(rel, c), Kind: types.SortAscNullsFirst}
					}
					return b.Sort(rel, fields...)
				},
			})
			s.Require().NoError(err)
			p, err := b.Plan(rel, tc.names)
			s.Require().NoError(err)

			expected := s.queryTable(tc.expected, nil)
			defer expected.Release()
			got := s.queryTable("", s.substraitPlan(p, nil))
			defer got.Release()
			s.Truef(expected.Schema().Equal(got.Schema()), "expected: %s\ngot: %s", expected.Schema(), got.Schema())
			s.Truef(array.TableEqual(expected, got), "expected:\n%s\ngot:\n%s", tableString(expected), tableString(got))
		})
	}

	// The comparison above would pass if both queries failed to return rows
	s.Run("negative_control", func() {
		a := s.queryTable("SELECT COUNT(*) AS n FROM substrait_aggregate", nil)
		defer a.Release()
		b := s.queryTable("SELECT COUNT(*) AS n FROM substrait_aggregate WHERE id > 1", nil)
		defer b.Release()
		s.EqualValues(1, a.NumRows())
		s.False(array.TableEqual(a, b))
	})
}

// tableString formats a table's rows for failure messages.
func tableString(t arrow.Table) string {
	rdr := array.NewTableReader(t, -1)
	defer rdr.Release()
	var out string
	for rdr.Next() {
		out += fmt.Sprintf("%v\n", rdr.RecordBatch())
	}
	return out
}
