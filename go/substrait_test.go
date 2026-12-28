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
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/substrait-io/substrait-go/v8/expr"
	"github.com/substrait-io/substrait-go/v8/literal"
	"github.com/substrait-io/substrait-go/v8/plan"
	"github.com/substrait-io/substrait-go/v8/types"
	"github.com/substrait-io/substrait-protobuf/go/substraitpb"
	extensionspb "github.com/substrait-io/substrait-protobuf/go/substraitpb/extensions"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
)

var testBaseSchema = types.NamedStruct{
	Names: []string{"id", "name", "weird`col"},
	Struct: types.StructType{
		Nullability: types.NullabilityRequired,
		Types: []types.Type{
			&types.Int64Type{Nullability: types.NullabilityRequired},
			&types.StringType{Nullability: types.NullabilityNullable},
			&types.Float64Type{Nullability: types.NullabilityNullable},
		},
	},
}

// buildPlan serializes a plan built with the substrait-go builder, the way a
// real producer would hand it to the driver.
func buildPlan(t *testing.T, build func(b plan.Builder) (*plan.Plan, error)) []byte {
	t.Helper()
	p, err := build(plan.NewBuilderDefault())
	require.NoError(t, err)
	pb, err := p.ToProto()
	require.NoError(t, err)
	serialized, err := proto.Marshal(pb)
	require.NoError(t, err)
	return serialized
}

func TestSubstraitNamedTable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		build    func(b plan.Builder) (*plan.Plan, error)
		expected string
	}{
		{
			name: "table",
			build: func(b plan.Builder) (*plan.Plan, error) {
				return b.Plan(b.NamedScan([]string{"t"}, testBaseSchema), testBaseSchema.Names)
			},
			expected: "SELECT `id` AS `id`, `name` AS `name`, `weird``col` AS `weird``col` FROM `t`",
		},
		{
			name: "database_table",
			build: func(b plan.Builder) (*plan.Plan, error) {
				return b.Plan(b.NamedScan([]string{"db", "t`x"}, testBaseSchema), testBaseSchema.Names)
			},
			expected: "SELECT `id` AS `id`, `name` AS `name`, `weird``col` AS `weird``col` FROM `db`.`t``x`",
		},
		{
			name: "root_names",
			build: func(b plan.Builder) (*plan.Plan, error) {
				return b.Plan(b.NamedScan([]string{"t"}, testBaseSchema), []string{"a", "b", "c"})
			},
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t`",
		},
		{
			name: "emit",
			build: func(b plan.Builder) (*plan.Plan, error) {
				scan, err := b.NamedScan([]string{"t"}, testBaseSchema).Remap(1, 0, 1)
				if err != nil {
					return nil, err
				}
				return b.Plan(scan, []string{"x", "y", "z"})
			},
			expected: "SELECT `name` AS `x`, `id` AS `y`, `name` AS `z` FROM `t`",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, err := substraitToSQL(buildPlan(t, tc.build))
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

func namedTableRead(names ...string) *substraitpb.ReadRel {
	return &substraitpb.ReadRel{
		BaseSchema: &substraitpb.NamedStruct{
			Names: []string{"id"},
			Struct: &substraitpb.Type_Struct{Types: []*substraitpb.Type{
				{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{}}},
			}},
		},
		ReadType: &substraitpb.ReadRel_NamedTable_{NamedTable: &substraitpb.ReadRel_NamedTable{Names: names}},
	}
}

// columnOfType returns a read of a table with a single column of type t.
func columnOfType(t *substraitpb.Type) *substraitpb.ReadRel {
	read := namedTableRead("t")
	read.BaseSchema.Struct.Types = []*substraitpb.Type{t}
	return read
}

func rootPlan(rel *substraitpb.Rel, names ...string) *substraitpb.Plan {
	return &substraitpb.Plan{Relations: []*substraitpb.PlanRel{{
		RelType: &substraitpb.PlanRel_Root{Root: &substraitpb.RelRoot{Input: rel, Names: names}},
	}}}
}

func readPlan(read *substraitpb.ReadRel, names ...string) *substraitpb.Plan {
	return rootPlan(&substraitpb.Rel{RelType: &substraitpb.Rel_Read{Read: read}}, names...)
}

func TestSubstraitErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		plan        func() *substraitpb.Plan
		unsupported bool
	}{
		{
			name: "bare_rel",
			plan: func() *substraitpb.Plan {
				return &substraitpb.Plan{Relations: []*substraitpb.PlanRel{{
					RelType: &substraitpb.PlanRel_Rel{Rel: &substraitpb.Rel{RelType: &substraitpb.Rel_Read{Read: namedTableRead("t")}}},
				}}}
			},
			unsupported: true,
		},
		{
			name: "root_without_names",
			plan: func() *substraitpb.Plan { return readPlan(namedTableRead("t")) },
		},
		{
			name: "no_relations",
			plan: func() *substraitpb.Plan { return &substraitpb.Plan{} },
		},
		{
			name: "multiple_relations",
			plan: func() *substraitpb.Plan {
				p := readPlan(namedTableRead("t"), "id")
				p.Relations = append(p.Relations, p.Relations[0])
				return p
			},
			unsupported: true,
		},
		{
			name: "parameter_bindings",
			plan: func() *substraitpb.Plan {
				p := readPlan(namedTableRead("t"), "id")
				p.ParameterBindings = []*substraitpb.DynamicParameterBinding{{}}
				return p
			},
			unsupported: true,
		},
		{
			name: "join_rel",
			plan: func() *substraitpb.Plan {
				return rootPlan(&substraitpb.Rel{RelType: &substraitpb.Rel_Join{Join: &substraitpb.JoinRel{}}}, "id")
			},
			unsupported: true,
		},
		{
			name: "virtual_table",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.ReadType = &substraitpb.ReadRel_VirtualTable_{VirtualTable: &substraitpb.ReadRel_VirtualTable{}}
				return readPlan(read, "id")
			},
			unsupported: true,
		},
		{
			name: "projection_without_columns",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.Projection = &substraitpb.Expression_MaskExpression{Select: &substraitpb.Expression_MaskExpression_StructSelect{StructItems: nil}}
				return readPlan(read)
			},
			unsupported: true,
		},
		{
			name: "projection_of_nested_field",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.Projection = &substraitpb.Expression_MaskExpression{Select: &substraitpb.Expression_MaskExpression_StructSelect{StructItems: []*substraitpb.Expression_MaskExpression_StructItem{{
					Child: &substraitpb.Expression_MaskExpression_Select{Type: &substraitpb.Expression_MaskExpression_Select_Struct{
						Struct: &substraitpb.Expression_MaskExpression_StructSelect{},
					}},
				}}}}
				return readPlan(read, "id")
			},
			unsupported: true,
		},
		{
			name: "projection_field_out_of_range",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.Projection = &substraitpb.Expression_MaskExpression{Select: &substraitpb.Expression_MaskExpression_StructSelect{StructItems: []*substraitpb.Expression_MaskExpression_StructItem{{Field: 1}}}}
				return readPlan(read, "id")
			},
		},
		{
			name: "projection_negative_field",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.Projection = &substraitpb.Expression_MaskExpression{Select: &substraitpb.Expression_MaskExpression_StructSelect{StructItems: []*substraitpb.Expression_MaskExpression_StructItem{{Field: -1}}}}
				return readPlan(read, "id")
			},
		},
		{
			name:        "three_part_name",
			plan:        func() *substraitpb.Plan { return readPlan(namedTableRead("c", "s", "t"), "id") },
			unsupported: true,
		},
		{
			name: "struct_column",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema.Names = []string{"s", "f"}
				read.BaseSchema.Struct.Types = []*substraitpb.Type{{Kind: &substraitpb.Type_Struct_{Struct: &substraitpb.Type_Struct{
					Types: []*substraitpb.Type{{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{}}}},
				}}}}
				return readPlan(read, "s", "f")
			},
			unsupported: true,
		},
		{
			// The struct's field adds a name, so this must not be reported as
			// a names/types mismatch
			name: "list_of_struct_column",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema.Names = []string{"l", "f"}
				read.BaseSchema.Struct.Types = []*substraitpb.Type{{Kind: &substraitpb.Type_List_{List: &substraitpb.Type_List{
					Type: &substraitpb.Type{Kind: &substraitpb.Type_Struct_{Struct: &substraitpb.Type_Struct{
						Types: []*substraitpb.Type{{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{}}}},
					}}},
				}}}}
				return readPlan(read, "l")
			},
			unsupported: true,
		},
		{
			name: "map_column",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema.Names = []string{"m"}
				read.BaseSchema.Struct.Types = []*substraitpb.Type{{Kind: &substraitpb.Type_Map_{Map: &substraitpb.Type_Map{
					Key:   &substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{}}},
					Value: &substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{}}},
				}}}}
				return readPlan(read, "m")
			},
			unsupported: true,
		},
		{
			name: "empty_table_name",
			plan: func() *substraitpb.Plan { return readPlan(namedTableRead("db", ""), "id") },
		},
		{
			name: "no_base_schema",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema = nil
				return readPlan(read, "id")
			},
		},
		{
			name: "base_schema_mismatch",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema.Names = []string{"a", "b"}
				return readPlan(read, "a", "b")
			},
		},
		{
			name: "root_names_mismatch",
			plan: func() *substraitpb.Plan { return readPlan(namedTableRead("t"), "a", "b") },
		},
		{
			name: "duplicate_root_names",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.Common = &substraitpb.RelCommon{EmitKind: &substraitpb.RelCommon_Emit_{
					Emit: &substraitpb.RelCommon_Emit{OutputMapping: []int32{0, 0}},
				}}
				return readPlan(read, "Ж", "ж")
			},
			unsupported: true,
		},
		{
			name: "emit_out_of_range",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.Common = &substraitpb.RelCommon{EmitKind: &substraitpb.RelCommon_Emit_{
					Emit: &substraitpb.RelCommon_Emit{OutputMapping: []int32{1}},
				}}
				return readPlan(read, "id")
			},
		},
		{
			name: "no_input",
			plan: func() *substraitpb.Plan { return rootPlan(nil, "id") },
		},
		{
			name:        "rel_without_type",
			plan:        func() *substraitpb.Plan { return rootPlan(&substraitpb.Rel{}, "id") },
			unsupported: true,
		},
		{
			name: "read_without_type",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.ReadType = nil
				return readPlan(read, "id")
			},
			unsupported: true,
		},
		{
			name: "no_table_name",
			plan: func() *substraitpb.Plan { return readPlan(namedTableRead(), "id") },
		},
		{
			name: "empty_column_name",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema.Names = []string{""}
				return readPlan(read, "id")
			},
		},
		{
			name: "column_without_type",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema.Struct.Types = []*substraitpb.Type{{}}
				return readPlan(read, "id")
			},
			unsupported: true,
		},
		{
			// The alias may stand for a struct, whose field names would
			// otherwise trip the names/types count check
			name: "type_alias_column",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BaseSchema.Names = []string{"s", "f"}
				read.BaseSchema.Struct.Types = []*substraitpb.Type{{Kind: &substraitpb.Type_Alias{Alias: &substraitpb.Type_TypeAliasReference{}}}}
				return readPlan(read, "s")
			},
			unsupported: true,
		},
		{
			name: "uuid_column",
			plan: func() *substraitpb.Plan {
				return readPlan(columnOfType(&substraitpb.Type{Kind: &substraitpb.Type_Uuid{Uuid: &substraitpb.Type_UUID{}}}), "id")
			},
			unsupported: true,
		},
		{
			name: "deprecated_timestamp_column",
			plan: func() *substraitpb.Plan {
				return readPlan(columnOfType(&substraitpb.Type{Kind: &substraitpb.Type_Timestamp_{Timestamp: &substraitpb.Type_Timestamp{}}}), "id") //nolint:staticcheck // deprecated types must be refused
			},
			unsupported: true,
		},
		{
			name: "interval_column",
			plan: func() *substraitpb.Plan {
				return readPlan(columnOfType(&substraitpb.Type{Kind: &substraitpb.Type_IntervalDay_{IntervalDay: &substraitpb.Type_IntervalDay{}}}), "id")
			},
			unsupported: true,
		},
		{
			name: "user_defined_column",
			plan: func() *substraitpb.Plan {
				return readPlan(columnOfType(&substraitpb.Type{Kind: &substraitpb.Type_UserDefined_{UserDefined: &substraitpb.Type_UserDefined{}}}), "id")
			},
			unsupported: true,
		},
		{
			name: "nanosecond_timestamp_column",
			plan: func() *substraitpb.Plan {
				return readPlan(columnOfType(&substraitpb.Type{Kind: &substraitpb.Type_PrecisionTimestamp_{
					PrecisionTimestamp: &substraitpb.Type_PrecisionTimestamp{Precision: 9},
				}}), "id")
			},
			unsupported: true,
		},
		{
			name: "column_type_variation",
			plan: func() *substraitpb.Plan {
				return readPlan(columnOfType(&substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{TypeVariationReference: 1}}}), "id")
			},
			unsupported: true,
		},
		{
			name: "filter_without_expression_type",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.Filter = &substraitpb.Expression{}
				return readPlan(read, "id")
			},
			unsupported: true,
		},
		{
			name: "malformed_best_effort_filter",
			plan: func() *substraitpb.Plan {
				read := namedTableRead("t")
				read.BestEffortFilter = &substraitpb.Expression{RexType: &substraitpb.Expression_Selection{
					Selection: &substraitpb.Expression_FieldReference{
						ReferenceType: &substraitpb.Expression_FieldReference_DirectReference{DirectReference: &substraitpb.Expression_ReferenceSegment{
							ReferenceType: &substraitpb.Expression_ReferenceSegment_StructField_{StructField: &substraitpb.Expression_ReferenceSegment_StructField{Field: 5}},
						}},
						RootType: &substraitpb.Expression_FieldReference_RootReference_{RootReference: &substraitpb.Expression_FieldReference_RootReference{}},
					},
				}}
				return readPlan(read, "id")
			},
		},
		{
			name: "filter_rel_without_condition",
			plan: func() *substraitpb.Plan {
				return rootPlan(&substraitpb.Rel{RelType: &substraitpb.Rel_Filter{Filter: &substraitpb.FilterRel{
					Input: &substraitpb.Rel{RelType: &substraitpb.Rel_Read{Read: namedTableRead("t")}},
				}}}, "id")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := planToSQL(tc.plan())
			require.Error(t, err)
			if tc.unsupported {
				assert.ErrorIs(t, err, errSubstraitUnsupported)
			} else {
				assert.ErrorIs(t, err, errSubstraitInvalid)
			}
		})
	}
}

func TestSubstraitMalformedBytes(t *testing.T) {
	for _, serialized := range [][]byte{{0xff, 0xff, 0xff}, nil} {
		_, err := substraitToSQL(serialized)
		assert.ErrorIs(t, err, errSubstraitInvalid)
	}
}

const (
	urnComparison = "extension:io.substrait:functions_comparison"
	urnBoolean    = "extension:io.substrait:functions_boolean"
)

// filterBuilders builds expressions over a scan of testBaseSchema.
type filterBuilders struct {
	t    *testing.T
	b    plan.Builder
	scan plan.Rel
}

func (f filterBuilders) col(idx int32) expr.Expression {
	ref, err := f.b.RootFieldRef(f.scan, idx)
	require.NoError(f.t, err)
	return ref
}

func (f filterBuilders) fn(urn, name string, args ...types.FuncArg) expr.Expression {
	fn, err := f.b.ScalarFn(urn, name, nil, args...)
	require.NoError(f.t, err)
	return fn
}

func lit[T int8 | int16 | int32 | int64 | float32 | float64 | bool | types.Date](v T) expr.Expression {
	return expr.NewPrimitiveLiteral(v, false)
}

// ifThen builds an if expression, whose last argument is the else.
func ifThen(t *testing.T, args ...expr.Expression) expr.Expression {
	t.Helper()
	var pairs []expr.IfThenPair
	for i := 0; i+1 < len(args); i += 2 {
		pairs = append(pairs, expr.IfThenPair{If: args[i], Then: args[i+1]})
	}
	e, err := expr.NewIfThen(pairs[0], args[len(args)-1], pairs[1:]...)
	require.NoError(t, err)
	return e
}

type switchCase = struct {
	If   expr.Literal
	Then expr.Expression
}

// switchExpr builds a switch expression with an optional else.
func switchExpr(t *testing.T, match, elseExpr expr.Expression, cases ...switchCase) expr.Expression {
	t.Helper()
	e, err := expr.NewSwitch(match, elseExpr, cases...)
	require.NoError(t, err)
	return e
}

func decimalLit(t *testing.T, v string) expr.Expression {
	l, err := literal.NewDecimalFromString(v, false)
	require.NoError(t, err)
	return l
}

// filterPlan builds SELECT id FROM t WHERE <cond> as a FilterRel over a
// NamedTable read of testBaseSchema.
func filterPlan(t *testing.T, cond func(f filterBuilders) expr.Expression) *substraitpb.Plan {
	t.Helper()
	b := plan.NewBuilderDefault()
	f := filterBuilders{t: t, b: b, scan: b.NamedScan([]string{"t"}, testBaseSchema)}
	filter, err := b.Filter(f.scan, cond(f))
	require.NoError(t, err)
	ids, err := filter.Remap(0)
	require.NoError(t, err)
	p, err := b.Plan(ids, []string{"id"})
	require.NoError(t, err)
	pb, err := p.ToProto()
	require.NoError(t, err)
	return pb
}

// filterInput returns the FilterRel of a plan built by filterPlan.
func filterInput(p *substraitpb.Plan) *substraitpb.FilterRel {
	return p.GetRelations()[0].GetRoot().GetInput().GetFilter()
}

func TestSubstraitFilterSQL(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cond     func(f filterBuilders) expr.Expression
		adjust   func(p *substraitpb.Plan)
		expected string
	}{
		{
			name:     "comparison",
			cond:     func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "gt", f.col(0), lit(int64(5))) },
			expected: "SELECT `id` AS `id` FROM `t` WHERE (`id` > 5)",
		},
		{
			name: "negative_literals",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnBoolean, "and",
					f.fn(urnComparison, "lt", f.col(0), lit(int64(-5))),
					f.fn(urnComparison, "equal", f.col(2), lit(-1.5)),
					f.fn(urnComparison, "not_equal", f.col(2), lit(math.Copysign(0, -1))))
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE ((`id` < (-5)) AND (`weird``col` = (-1.5e+00)) AND (`weird``col` <> (-0e+00)))",
		},
		{
			name: "float32_literal",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", lit(float32(0.1)), lit(float32(0.1)))
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (1.0000000149011612e-01 = 1.0000000149011612e-01)",
		},
		{
			name: "decimal_literals",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnBoolean, "or",
					f.fn(urnComparison, "equal", decimalLit(f.t, "1.75"), decimalLit(f.t, "9.05")),
					f.fn(urnComparison, "equal", decimalLit(f.t, "-0.05"), decimalLit(f.t, "0.01")),
					f.fn(urnComparison, "equal", decimalLit(f.t, "-12"), decimalLit(f.t, "34")),
					f.fn(urnComparison, "equal", decimalLit(f.t, "99999999999999999999999999999999999999"), decimalLit(f.t, "-99999999999999999999999999999999999999")))
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE ((1.75 = 9.05) OR ((-0.05) = 0.01) OR ((-12) = 34) OR " +
				"(99999999999999999999999999999999999999 = (-99999999999999999999999999999999999999)))",
		},
		{
			name: "date_literal",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "between", lit(types.Date(0)), lit(types.Date(-1)), lit(types.Date(19723)))
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (DATE '1970-01-01' BETWEEN DATE '1969-12-31' AND DATE '2024-01-01')",
		},
		{
			name: "null_tests",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnBoolean, "or",
					f.fn(urnComparison, "is_null", f.col(1)),
					f.fn(urnComparison, "is_not_null", f.col(2)),
					f.fn(urnComparison, "is_distinct_from", f.col(2), expr.NewNullLiteral(&types.Float64Type{Nullability: types.NullabilityNullable})),
					f.fn(urnComparison, "is_not_distinct_from", f.col(0), lit(int64(1))))
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE ((`name` <=> NULL) OR (NOT (`weird``col` <=> NULL)) OR " +
				"(NOT (`weird``col` <=> NULL)) OR (`id` <=> 1))",
		},
		{
			name: "boolean_logic",
			cond: func(f filterBuilders) expr.Expression {
				eq := f.fn(urnComparison, "equal", f.col(0), lit(int64(1)))
				return f.fn(urnBoolean, "and",
					f.fn(urnBoolean, "not", eq),
					f.fn(urnBoolean, "xor", eq, lit(true)),
					f.fn(urnBoolean, "and_not", lit(false), eq),
					f.fn(urnComparison, "is_not_true", eq),
					f.fn(urnComparison, "is_false", eq))
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE ((NOT (`id` = 1)) AND ((`id` = 1) XOR TRUE) AND " +
				"(FALSE AND (NOT (`id` = 1))) AND ((`id` = 1) IS NOT TRUE) AND ((`id` = 1) IS FALSE))",
		},
		{
			name:     "empty_and",
			cond:     func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "and") },
			expected: "SELECT `id` AS `id` FROM `t` WHERE TRUE",
		},
		{
			name:     "empty_or",
			cond:     func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "or") },
			expected: "SELECT `id` AS `id` FROM `t` WHERE FALSE",
		},
		{
			name: "in_list",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.SingularOrList{Value: f.col(0), Options: []expr.Expression{lit(int64(1)), f.col(0), lit(int64(-3))}}
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (`id` IN (1, `id`, (-3)))",
		},
		{
			name: "in_list_of_constants",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.SingularOrList{Value: lit(1.5), Options: []expr.Expression{lit(2.5)}}
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (1.5e+00 IN (2.5e+00))",
		},
		{
			// MySQL has no IN (), and an empty OR is FALSE
			name: "empty_in_list",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnBoolean, "not", &expr.SingularOrList{Value: f.col(0)})
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (NOT FALSE)",
		},
		{
			name: "multi_in_list",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0), f.col(2)}, Options: [][]expr.Expression{
					{lit(int64(1)), lit(1.5)},
					{lit(int64(2)), f.col(2)},
				}}
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (ROW(`id`, `weird``col`) IN (ROW(1, 1.5e+00), ROW(2, `weird``col`)))",
		},
		{
			name: "multi_in_list_of_one_field",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0)}, Options: [][]expr.Expression{{lit(int64(1))}, {lit(int64(2))}}}
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (`id` IN (1, 2))",
		},
		{
			name: "empty_multi_in_list",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0), f.col(2)}}
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE FALSE",
		},
		{
			name: "if_then",
			cond: func(f filterBuilders) expr.Expression {
				return ifThen(f.t,
					f.fn(urnComparison, "gt", f.col(0), lit(int64(5))), expr.NewPrimitiveLiteral(true, true),
					f.fn(urnComparison, "is_null", f.col(2)), expr.NewPrimitiveLiteral(false, true),
					f.fn(urnComparison, "gt", f.col(2), lit(1.5)))
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (CASE WHEN (`id` > 5) THEN TRUE WHEN (`weird``col` <=> NULL) THEN FALSE ELSE (`weird``col` > 1.5e+00) END)",
		},
		{
			// An if expression without an else is NULL when no condition holds
			name: "if_then_without_else",
			cond: func(f filterBuilders) expr.Expression {
				return ifThen(f.t, f.fn(urnComparison, "gt", f.col(0), lit(int64(5))), lit(true), lit(false))
			},
			adjust: func(p *substraitpb.Plan) {
				filterInput(p).Condition.GetIfThen().Else = nil
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (CASE WHEN (`id` > 5) THEN TRUE END)",
		},
		{
			name: "switch",
			cond: func(f filterBuilders) expr.Expression {
				return switchExpr(f.t, f.col(0), lit(false),
					switchCase{expr.NewPrimitiveLiteral(int64(1), false), f.fn(urnComparison, "is_null", f.col(2))},
					switchCase{expr.NewNullLiteral(&types.Int64Type{Nullability: types.NullabilityNullable}), lit(true)})
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (CASE `id` WHEN 1 THEN (`weird``col` <=> NULL) WHEN NULL THEN TRUE ELSE FALSE END)",
		},
		{
			// The second filter's field reference points into the first
			// filter's emitted columns
			name: "stacked_filters_with_emit",
			cond: func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "is_null", f.col(1)) },
			adjust: func(p *substraitpb.Plan) {
				inner := filterInput(p)
				inner.Common = &substraitpb.RelCommon{EmitKind: &substraitpb.RelCommon_Emit_{
					Emit: &substraitpb.RelCommon_Emit{OutputMapping: []int32{2, 0}},
				}}
				outerCond := proto.Clone(inner.Condition).(*substraitpb.Expression)
				outerCond.GetScalarFunction().Arguments[0].GetValue().GetSelection().GetDirectReference().GetStructField().Field = 0
				p.Relations[0].GetRoot().Input = &substraitpb.Rel{RelType: &substraitpb.Rel_Filter{Filter: &substraitpb.FilterRel{
					Common: &substraitpb.RelCommon{EmitKind: &substraitpb.RelCommon_Emit_{
						Emit: &substraitpb.RelCommon_Emit{OutputMapping: []int32{1}},
					}},
					Input:     p.Relations[0].GetRoot().Input,
					Condition: outerCond,
				}}}
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (`name` <=> NULL) AND (`weird``col` <=> NULL)",
		},
		{
			// A best-effort filter that can't be translated is ignored, since
			// the producer filters the results again
			name: "unsupported_best_effort_filter",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", f.col(1), expr.NewNullLiteral(&types.StringType{Nullability: types.NullabilityNullable}))
			},
			adjust: func(p *substraitpb.Plan) {
				filter := filterInput(p)
				read := filter.Input.GetRead()
				read.BestEffortFilter = filter.Condition
				read.Filter = &substraitpb.Expression{RexType: &substraitpb.Expression_Literal_{
					Literal: &substraitpb.Expression_Literal{LiteralType: &substraitpb.Expression_Literal_Boolean{Boolean: true}},
				}}
				read.Common = filter.Common
				p.Relations[0].GetRoot().Input = filter.Input
			},
			expected: "SELECT `id` AS `id` FROM `t` WHERE TRUE",
		},
		{
			// A ReadRel's filters reference the base schema, before its emit
			name: "read_filters",
			cond: func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "gt", f.col(0), lit(int64(1))) },
			adjust: func(p *substraitpb.Plan) {
				filter := filterInput(p)
				read := filter.Input.GetRead()
				read.Filter = filter.Condition
				read.BestEffortFilter = proto.Clone(filter.Condition).(*substraitpb.Expression)
				read.Common = &substraitpb.RelCommon{EmitKind: &substraitpb.RelCommon_Emit_{
					Emit: &substraitpb.RelCommon_Emit{OutputMapping: []int32{2}},
				}}
				p.Relations[0].GetRoot().Input = filter.Input
			},
			expected: "SELECT `weird``col` AS `id` FROM `t` WHERE (`id` > 1) AND (`id` > 1)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filterPlan(t, tc.cond)
			if tc.adjust != nil {
				tc.adjust(p)
			}
			query, err := planToSQL(p)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

func TestSubstraitFilterErrors(t *testing.T) {
	// eq builds id = 1, which the adjust functions below then break
	eq := func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "equal", f.col(0), lit(int64(1))) }
	condition := func(p *substraitpb.Plan) *substraitpb.Expression { return filterInput(p).Condition }
	function := func(p *substraitpb.Plan) *substraitpb.Expression_ScalarFunction {
		return condition(p).GetScalarFunction()
	}
	arg := func(p *substraitpb.Plan, i int) *substraitpb.Expression {
		return function(p).Arguments[i].GetValue()
	}

	for _, tc := range []struct {
		name        string
		cond        func(f filterBuilders) expr.Expression
		adjust      func(p *substraitpb.Plan)
		unsupported bool
	}{
		{
			name: "string_comparison",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", f.col(1), expr.NewNullLiteral(&types.StringType{Nullability: types.NullabilityNullable}))
			},
			unsupported: true,
		},
		{
			name: "string_between",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "between", f.col(1), f.col(1), f.col(1))
			},
			unsupported: true,
		},
		{
			name: "mismatched_types",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				arg(p, 1).GetLiteral().LiteralType = &substraitpb.Expression_Literal_I32{I32: 1}
			},
		},
		{
			name: "in_list_without_value",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.SingularOrList{Value: f.col(0), Options: []expr.Expression{lit(int64(1))}}
			},
			adjust: func(p *substraitpb.Plan) { condition(p).GetSingularOrList().Value = nil },
		},
		{
			name:   "if_then_without_clauses",
			cond:   func(f filterBuilders) expr.Expression { return ifThen(f.t, lit(true), lit(true), lit(false)) },
			adjust: func(p *substraitpb.Plan) { condition(p).GetIfThen().Ifs = nil },
		},
		{
			name:   "if_clause_without_result",
			cond:   func(f filterBuilders) expr.Expression { return ifThen(f.t, lit(true), lit(true), lit(false)) },
			adjust: func(p *substraitpb.Plan) { condition(p).GetIfThen().Ifs[0].Then = nil },
		},
		{
			name: "if_condition_not_boolean",
			cond: func(f filterBuilders) expr.Expression { return ifThen(f.t, lit(true), lit(true), lit(false)) },
			adjust: func(p *substraitpb.Plan) {
				condition(p).GetIfThen().Ifs[0].If = expr.NewPrimitiveLiteral(int64(1), false).ToProto()
			},
		},
		{
			name: "if_then_results_of_different_types",
			cond: func(f filterBuilders) expr.Expression { return ifThen(f.t, lit(true), lit(true), lit(false)) },
			adjust: func(p *substraitpb.Plan) {
				condition(p).GetIfThen().Else = expr.NewPrimitiveLiteral(int64(1), false).ToProto()
			},
		},
		{
			name: "if_then_unsupported_result",
			cond: func(f filterBuilders) expr.Expression { return ifThen(f.t, lit(true), lit(true), lit(false)) },
			adjust: func(p *substraitpb.Plan) {
				condition(p).GetIfThen().Else = &substraitpb.Expression{}
			},
			unsupported: true,
		},
		{
			name: "switch_without_match",
			cond: func(f filterBuilders) expr.Expression {
				return switchExpr(f.t, f.col(0), lit(false), switchCase{expr.NewPrimitiveLiteral(int64(1), false), lit(true)})
			},
			adjust: func(p *substraitpb.Plan) { condition(p).GetSwitchExpression().Match = nil },
		},
		{
			name: "switch_without_cases",
			cond: func(f filterBuilders) expr.Expression {
				return switchExpr(f.t, f.col(0), lit(false), switchCase{expr.NewPrimitiveLiteral(int64(1), false), lit(true)})
			},
			adjust: func(p *substraitpb.Plan) { condition(p).GetSwitchExpression().Ifs = nil },
		},
		{
			name: "switch_value_of_different_type",
			cond: func(f filterBuilders) expr.Expression {
				return switchExpr(f.t, f.col(0), lit(false), switchCase{expr.NewPrimitiveLiteral(int64(1), false), lit(true)})
			},
			adjust: func(p *substraitpb.Plan) {
				condition(p).GetSwitchExpression().Ifs[0].If = expr.NewPrimitiveLiteral(int32(1), false).ToProto().GetLiteral()
			},
		},
		{
			name: "switch_results_of_different_types",
			cond: func(f filterBuilders) expr.Expression {
				return switchExpr(f.t, f.col(0), lit(false), switchCase{expr.NewPrimitiveLiteral(int64(1), false), lit(true)})
			},
			adjust: func(p *substraitpb.Plan) {
				condition(p).GetSwitchExpression().Else = expr.NewPrimitiveLiteral(int64(1), false).ToProto()
			},
		},
		{
			// Strings compare by collation
			name: "switch_on_string",
			cond: func(f filterBuilders) expr.Expression {
				return switchExpr(f.t, f.col(1), lit(false), switchCase{expr.NewNullLiteral(&types.StringType{Nullability: types.NullabilityNullable}), lit(true)})
			},
			unsupported: true,
		},
		{
			name: "string_in_list",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.SingularOrList{Value: f.col(1), Options: []expr.Expression{f.col(1)}}
			},
			unsupported: true,
		},
		{
			// Types are checked even without options
			name: "string_in_empty_list",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.SingularOrList{Value: f.col(1)}
			},
			unsupported: true,
		},
		{
			name: "in_list_mismatched_types",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.SingularOrList{Value: f.col(0), Options: []expr.Expression{lit(int64(1)), lit(int32(2))}}
			},
		},
		{
			name: "multi_in_list_without_values",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0)}, Options: [][]expr.Expression{{lit(int64(1))}}}
			},
			adjust: func(p *substraitpb.Plan) { condition(p).GetMultiOrList().Value = nil },
		},
		{
			name: "multi_in_list_wrong_field_count",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0), f.col(2)}, Options: [][]expr.Expression{{lit(int64(1))}}}
			},
		},
		{
			name: "multi_in_list_mismatched_types",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0), f.col(2)}, Options: [][]expr.Expression{{lit(int64(1)), lit(int64(2))}}}
			},
		},
		{
			// Mismatched types make the plan invalid, even if one of them is
			// unsupported
			name: "multi_in_list_string_mismatched_types",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(1)}, Options: [][]expr.Expression{{lit(int64(1))}}}
			},
		},
		{
			name: "string_multi_in_list",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0), f.col(1)}}
			},
			unsupported: true,
		},
		{
			name: "multi_in_list_unsupported_option",
			cond: func(f filterBuilders) expr.Expression {
				return &expr.MultiOrList{Value: []expr.Expression{f.col(0)}, Options: [][]expr.Expression{{lit(int64(1))}}}
			},
			adjust: func(p *substraitpb.Plan) {
				condition(p).GetMultiOrList().Options[0].Fields[0] = &substraitpb.Expression{}
			},
			unsupported: true,
		},
		{
			// A string column compared with an integer is malformed, not
			// just an unsupported string comparison
			name: "mismatched_types_with_string",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				ref := proto.Clone(arg(p, 0)).(*substraitpb.Expression)
				ref.GetSelection().GetDirectReference().GetStructField().Field = 1
				function(p).Arguments[1] = &substraitpb.FunctionArgument{ArgType: &substraitpb.FunctionArgument_Value{Value: ref}}
			},
		},
		{
			name: "decimal_scale_mismatch",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", decimalLit(f.t, "1.05"), decimalLit(f.t, "2.05"))
			},
			adjust: func(p *substraitpb.Plan) {
				d := arg(p, 1).GetLiteral().GetDecimal()
				d.Precision, d.Scale = 4, 3
			},
		},
		{
			name: "timestamp_precision_mismatch",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				types := filterInput(p).Input.GetRead().BaseSchema.Struct.Types
				types[0] = &substraitpb.Type{Kind: &substraitpb.Type_PrecisionTimestamp_{PrecisionTimestamp: &substraitpb.Type_PrecisionTimestamp{Precision: 6}}}
				types[2] = &substraitpb.Type{Kind: &substraitpb.Type_PrecisionTimestamp_{PrecisionTimestamp: &substraitpb.Type_PrecisionTimestamp{Precision: 3}}}
				ref := proto.Clone(arg(p, 0)).(*substraitpb.Expression)
				ref.GetSelection().GetDirectReference().GetStructField().Field = 2
				function(p).Arguments[1] = &substraitpb.FunctionArgument{ArgType: &substraitpb.FunctionArgument_Value{Value: ref}}
			},
		},
		{
			name: "null_literal_of_unsupported_type",
			cond: func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "is_null", f.col(0)) },
			adjust: func(p *substraitpb.Plan) {
				function(p).Arguments[0] = &substraitpb.FunctionArgument{ArgType: &substraitpb.FunctionArgument_Value{
					Value: &substraitpb.Expression{RexType: &substraitpb.Expression_Literal_{Literal: &substraitpb.Expression_Literal{
						LiteralType: &substraitpb.Expression_Literal_Null{Null: &substraitpb.Type{Kind: &substraitpb.Type_Uuid{Uuid: &substraitpb.Type_UUID{}}}},
					}}},
				}}
			},
			unsupported: true,
		},
		{
			name: "null_literal_type_variation",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				arg(p, 1).GetLiteral().LiteralType = &substraitpb.Expression_Literal_Null{
					Null: &substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{TypeVariationReference: 1}}},
				}
			},
			unsupported: true,
		},
		{
			// The deprecated field would otherwise make and(false) look like
			// and(), which is TRUE
			name: "deprecated_args",
			cond: func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "and") },
			adjust: func(p *substraitpb.Plan) {
				function(p).Args = []*substraitpb.Expression{{RexType: &substraitpb.Expression_Literal_{ //nolint:staticcheck // testing that it isn't ignored
					Literal: &substraitpb.Expression_Literal{LiteralType: &substraitpb.Expression_Literal_Boolean{Boolean: false}},
				}}}
			},
			unsupported: true,
		},
		{
			name: "i8_out_of_range",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", lit(int8(1)), lit(int8(1)))
			},
			adjust: func(p *substraitpb.Plan) {
				arg(p, 0).GetLiteral().LiteralType = &substraitpb.Expression_Literal_I8{I8: 1000}
			},
		},
		{
			name: "i16_out_of_range",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", lit(int16(1)), lit(int16(1)))
			},
			adjust: func(p *substraitpb.Plan) {
				arg(p, 1).GetLiteral().LiteralType = &substraitpb.Expression_Literal_I16{I16: -40000}
			},
		},
		{
			name: "non_boolean_condition",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				filterInput(p).Condition = arg(p, 0)
			},
		},
		{
			name: "non_boolean_output_type",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				function(p).OutputType = &substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{}}}
			},
		},
		{
			name:   "no_output_type",
			cond:   eq,
			adjust: func(p *substraitpb.Plan) { function(p).OutputType = nil },
		},
		{
			name: "non_boolean_argument",
			cond: func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "not", lit(true)) },
			adjust: func(p *substraitpb.Plan) {
				function(p).Arguments[0] = &substraitpb.FunctionArgument{ArgType: &substraitpb.FunctionArgument_Value{
					Value: &substraitpb.Expression{RexType: &substraitpb.Expression_Literal_{Literal: &substraitpb.Expression_Literal{
						LiteralType: &substraitpb.Expression_Literal_I64{I64: 1},
					}}},
				}}
			},
		},
		{
			name:   "wrong_arity",
			cond:   eq,
			adjust: func(p *substraitpb.Plan) { function(p).Arguments = function(p).Arguments[:1] },
		},
		{
			name:   "undeclared_function",
			cond:   eq,
			adjust: func(p *substraitpb.Plan) { function(p).FunctionReference = 42 },
		},
		{
			name: "undeclared_urn",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				p.Extensions[0].GetExtensionFunction().ExtensionUrnReference = 42
			},
		},
		{
			name: "duplicate_function_anchor",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				p.Extensions = append(p.Extensions, p.Extensions[0])
			},
		},
		{
			name: "duplicate_urn_anchor",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				p.ExtensionUrns = append(p.ExtensionUrns, p.ExtensionUrns[0])
			},
		},
		{
			name: "unknown_function",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				p.Extensions[0].GetExtensionFunction().Name = "like:str_str"
			},
			unsupported: true,
		},
		{
			name: "unknown_urn",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				p.ExtensionUrns[0].Urn = "extension:example:functions_comparison"
			},
			unsupported: true,
		},
		{
			name: "function_options",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				function(p).Options = []*substraitpb.FunctionOption{{Name: "nan_equality"}}
			},
			unsupported: true,
		},
		{
			name: "enum_argument",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				function(p).Arguments[1] = &substraitpb.FunctionArgument{ArgType: &substraitpb.FunctionArgument_Enum{Enum: "x"}}
			},
			unsupported: true,
		},
		{
			name:   "field_reference_out_of_range",
			cond:   eq,
			adjust: func(p *substraitpb.Plan) { arg(p, 0).GetSelection().GetDirectReference().GetStructField().Field = 3 },
		},
		{
			name: "outer_reference",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				arg(p, 0).GetSelection().RootType = &substraitpb.Expression_FieldReference_OuterReference_{
					OuterReference: &substraitpb.Expression_FieldReference_OuterReference{},
				}
			},
			unsupported: true,
		},
		{
			name: "cast",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				filterInput(p).Condition = &substraitpb.Expression{RexType: &substraitpb.Expression_Cast_{
					Cast: &substraitpb.Expression_Cast{Type: boolType, Input: arg(p, 0)},
				}}
			},
			unsupported: true,
		},
		{
			name:        "infinite_literal",
			cond:        func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "lt", f.col(2), lit(math.Inf(1))) },
			unsupported: true,
		},
		{
			name:        "nan_literal",
			cond:        func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "lt", f.col(2), lit(math.NaN())) },
			unsupported: true,
		},
		{
			name: "date_literal_out_of_range",
			cond: func(f filterBuilders) expr.Expression {
				// 0999-12-31
				return f.fn(urnComparison, "equal", lit(types.Date(-354286)), lit(types.Date(0)))
			},
			unsupported: true,
		},
		{
			name: "decimal_scale_over_30",
			cond: func(f filterBuilders) expr.Expression {
				v := "0." + strings.Repeat("1", 31)
				return f.fn(urnComparison, "equal", decimalLit(f.t, v), decimalLit(f.t, v))
			},
			unsupported: true,
		},
		{
			name: "decimal_wrong_length",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", decimalLit(f.t, "1"), decimalLit(f.t, "1"))
			},
			adjust: func(p *substraitpb.Plan) {
				d := arg(p, 0).GetLiteral().GetDecimal()
				d.Value = d.Value[:8]
			},
		},
		{
			name: "decimal_exceeds_precision",
			cond: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "equal", decimalLit(f.t, "100"), decimalLit(f.t, "100"))
			},
			adjust: func(p *substraitpb.Plan) {
				d := arg(p, 0).GetLiteral().GetDecimal()
				d.Precision = 2
			},
		},
		{
			name: "literal_type_variation",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				arg(p, 1).GetLiteral().TypeVariationReference = 1
			},
			unsupported: true,
		},
		{
			name: "untyped_null",
			cond: eq,
			adjust: func(p *substraitpb.Plan) {
				arg(p, 1).GetLiteral().LiteralType = &substraitpb.Expression_Literal_Null{Null: &substraitpb.Type{}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filterPlan(t, tc.cond)
			if tc.adjust != nil {
				tc.adjust(p)
			}
			_, err := planToSQL(p)
			require.Error(t, err)
			if tc.unsupported {
				assert.ErrorIs(t, err, errSubstraitUnsupported)
			} else {
				assert.ErrorIs(t, err, errSubstraitInvalid)
			}
		})
	}
}

// TestSubstraitDialectTypes checks that checkSupportedType accepts exactly the
// supported_types listed in substrait_dialect.yaml.
func TestSubstraitDialectTypes(t *testing.T) {
	data, err := os.ReadFile("substrait_dialect.yaml")
	require.NoError(t, err)
	var dialect struct {
		SupportedTypes []any `yaml:"supported_types"`
	}
	require.NoError(t, yaml.Unmarshal(data, &dialect))
	// Dialect type names are the upper-cased names of Type's kind fields.
	// Each is mapped to its limits, keyed by the type parameter they limit.
	limitParams := map[string]string{"max_precision": "precision", "max_scale": "scale"}
	listed := map[string]map[string]int32{}
	for _, entry := range dialect.SupportedTypes {
		switch e := entry.(type) {
		case string:
			listed[e] = nil
		case map[string]any:
			name, ok := e["type"].(string)
			require.True(t, ok, "%v", e)
			listed[name] = map[string]int32{}
			for key, value := range e {
				if key == "type" {
					continue
				}
				param, ok := limitParams[key]
				require.True(t, ok, "unexpected %s for %s", key, name)
				listed[name][param] = int32(value.(uint64))
			}
		default:
			t.Fatalf("unexpected supported_types entry %v", entry)
		}
	}

	kinds := (&substraitpb.Type{}).ProtoReflect().Descriptor().Oneofs().ByName("kind").Fields()
	for i := range kinds.Len() {
		field := kinds.Get(i)
		name := strings.ToUpper(string(field.Name()))
		t.Run(name, func(t *testing.T) {
			// typeWith returns the type with one parameter set, if any
			typeWith := func(param string, value int32) *substraitpb.Type {
				typ := &substraitpb.Type{}
				kind := typ.ProtoReflect().NewField(field)
				if param != "" {
					p := kind.Message().Descriptor().Fields().ByName(protoreflect.Name(param))
					require.NotNil(t, p, "%s has no %s", name, param)
					kind.Message().Set(p, protoreflect.ValueOfInt32(value))
				}
				typ.ProtoReflect().Set(field, kind)
				return typ
			}
			limits, ok := listed[name]
			delete(listed, name)
			if !ok {
				assert.ErrorIs(t, checkSupportedType(typeWith("", 0)), errSubstraitUnsupported)
				return
			}
			assert.NoError(t, checkSupportedType(typeWith("", 0)))
			for param, limit := range limits {
				assert.NoError(t, checkSupportedType(typeWith(param, limit)), "%s %d", param, limit)
				assert.ErrorIs(t, checkSupportedType(typeWith(param, limit+1)), errSubstraitUnsupported, "%s %d", param, limit+1)
			}
		})
	}
	assert.Empty(t, listed, "dialect types that aren't Type kinds")
}

// fetchPlan builds a plan over a NamedTable read of testBaseSchema, with the
// relations added by build, and root names.
func fetchPlan(t *testing.T, build func(f filterBuilders) (plan.Rel, error), names ...string) *substraitpb.Plan {
	t.Helper()
	b := plan.NewBuilderDefault()
	rel, err := build(filterBuilders{t: t, b: b, scan: b.NamedScan([]string{"t"}, testBaseSchema)})
	require.NoError(t, err)
	p, err := b.Plan(rel, names)
	require.NoError(t, err)
	pb, err := p.ToProto()
	require.NoError(t, err)
	return pb
}

// fetchRemap adds a FetchRel with an emit over input.
func fetchRemap(b plan.Builder, input plan.Rel, offset, count int64, remap ...int32) (plan.Rel, error) {
	fetch, err := b.Fetch(input, offset, count)
	if err != nil {
		return nil, err
	}
	return fetch.Remap(remap...)
}

// literalExpr wraps a literal in an expression.
func literalExpr(lit *substraitpb.Expression_Literal) *substraitpb.Expression {
	return &substraitpb.Expression{RexType: &substraitpb.Expression_Literal_{Literal: lit}}
}

func TestSubstraitFetchSQL(t *testing.T) {
	allColumns := []string{"a", "b", "c"}
	fetch := func(offset, count int64) func(f filterBuilders) (plan.Rel, error) {
		return func(f filterBuilders) (plan.Rel, error) { return f.b.Fetch(f.scan, offset, count) }
	}
	for _, tc := range []struct {
		name     string
		build    func(f filterBuilders) (plan.Rel, error)
		names    []string
		adjust   func(p *substraitpb.Plan)
		expected string
	}{
		{
			name:     "limit",
			build:    fetch(0, 3),
			names:    allColumns,
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t` LIMIT 3",
		},
		{
			name:     "zero_limit",
			build:    fetch(0, 0),
			names:    allColumns,
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t` LIMIT 0",
		},
		{
			// MySQL has no OFFSET without LIMIT
			name:     "offset",
			build:    fetch(2, -1),
			names:    allColumns,
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t` LIMIT 18446744073709551615 OFFSET 2",
		},
		{
			name:     "limit_and_offset",
			build:    fetch(2, 3),
			names:    allColumns,
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t` LIMIT 3 OFFSET 2",
		},
		{
			name:     "all_rows",
			build:    fetch(0, -1),
			names:    allColumns,
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t`",
		},
		{
			name:  "expression_bounds",
			build: fetch(0, -1),
			names: allColumns,
			adjust: func(p *substraitpb.Plan) {
				fetch := p.GetRelations()[0].GetRoot().GetInput().GetFetch()
				fetch.OffsetMode = &substraitpb.FetchRel_OffsetExpr{OffsetExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_I32{I32: 4},
				})}
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_I64{I64: 5},
				})}
			},
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t` LIMIT 5 OFFSET 4",
		},
		{
			// A NULL offset is 0, and a NULL count means all rows
			name:  "null_expression_bounds",
			build: fetch(1, 1),
			names: allColumns,
			adjust: func(p *substraitpb.Plan) {
				fetch := p.GetRelations()[0].GetRoot().GetInput().GetFetch()
				null := literalExpr(&substraitpb.Expression_Literal{LiteralType: &substraitpb.Expression_Literal_Null{
					Null: &substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{Nullability: substraitpb.Type_NULLABILITY_NULLABLE}}},
				}})
				fetch.OffsetMode = &substraitpb.FetchRel_OffsetExpr{OffsetExpr: null}
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: null}
			},
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t`",
		},
		{
			name: "fetch_over_filter",
			build: func(f filterBuilders) (plan.Rel, error) {
				filter, err := f.b.Filter(f.scan, f.fn(urnComparison, "gt", f.col(0), lit(int64(5))))
				if err != nil {
					return nil, err
				}
				return fetchRemap(f.b, filter, 0, 3, 0)
			},
			names:    []string{"id"},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (`id` > 5) LIMIT 3",
		},
		{
			// The filter has to be applied after the LIMIT
			name: "filter_over_fetch",
			build: func(f filterBuilders) (plan.Rel, error) {
				fetch, err := f.b.Fetch(f.scan, 0, 3)
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(fetch, 0)
				if err != nil {
					return nil, err
				}
				filter, err := f.b.Filter(fetch, f.fn(urnComparison, "gt", ref, lit(int64(5))))
				if err != nil {
					return nil, err
				}
				return filter.Remap(0)
			},
			names: []string{"id"},
			expected: "SELECT `c0` AS `id` FROM (SELECT `id` AS `c0`, `name` AS `c1`, `weird``col` AS `c2` FROM `t` LIMIT 3) AS `sub` " +
				"WHERE (`c0` > 5)",
		},
		{
			name: "fetch_over_fetch",
			build: func(f filterBuilders) (plan.Rel, error) {
				inner, err := f.b.Fetch(f.scan, 1, 5)
				if err != nil {
					return nil, err
				}
				return f.b.Fetch(inner, 2, 10)
			},
			names: allColumns,
			expected: "SELECT `c0` AS `a`, `c1` AS `b`, `c2` AS `c` FROM (SELECT `id` AS `c0`, `name` AS `c1`, `weird``col` AS `c2` FROM `t` " +
				"LIMIT 5 OFFSET 1) AS `sub` LIMIT 10 OFFSET 2",
		},
		{
			// emit can repeat a column, which a subquery can't have twice
			// under the same name
			name: "repeated_column_in_subquery",
			build: func(f filterBuilders) (plan.Rel, error) {
				fetch, err := fetchRemap(f.b, f.scan, 0, 3, 0, 0)
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(fetch, 1)
				if err != nil {
					return nil, err
				}
				return f.b.Filter(fetch, f.fn(urnComparison, "is_not_null", ref))
			},
			names:    []string{"x", "y"},
			expected: "SELECT `c0` AS `x`, `c1` AS `y` FROM (SELECT `id` AS `c0`, `id` AS `c1` FROM `t` LIMIT 3) AS `sub` WHERE (NOT (`c1` <=> NULL))",
		},
		{
			name: "nested_subqueries",
			build: func(f filterBuilders) (plan.Rel, error) {
				first, err := fetchRemap(f.b, f.scan, 0, 10, 0)
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(first, 0)
				if err != nil {
					return nil, err
				}
				filter, err := f.b.Filter(first, f.fn(urnComparison, "gt", ref, lit(int64(5))))
				if err != nil {
					return nil, err
				}
				second, err := f.b.Fetch(filter, 0, 2)
				if err != nil {
					return nil, err
				}
				ref, err = f.b.RootFieldRef(second, 0)
				if err != nil {
					return nil, err
				}
				return f.b.Filter(second, f.fn(urnComparison, "lt", ref, lit(int64(8))))
			},
			names: []string{"id"},
			expected: "SELECT `c0` AS `id` FROM (SELECT `c0` AS `c0` FROM (SELECT `id` AS `c0` FROM `t` LIMIT 10) AS `sub` " +
				"WHERE (`c0` > 5) LIMIT 2) AS `sub` WHERE (`c0` < 8)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fetchPlan(t, tc.build, tc.names...)
			if tc.adjust != nil {
				tc.adjust(p)
			}
			query, err := planToSQL(p)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

func TestSubstraitFetchErrors(t *testing.T) {
	i64 := func(v int64) *substraitpb.Expression {
		return literalExpr(&substraitpb.Expression_Literal{LiteralType: &substraitpb.Expression_Literal_I64{I64: v}})
	}
	for _, tc := range []struct {
		name        string
		adjust      func(fetch *substraitpb.FetchRel)
		unsupported bool
	}{
		{
			name:   "negative_offset",
			adjust: func(fetch *substraitpb.FetchRel) { fetch.OffsetMode = &substraitpb.FetchRel_Offset{Offset: -1} }, //nolint:staticcheck // deprecated, but still produced
		},
		{
			// -1 means all rows, but other negative counts are invalid
			name:   "negative_count",
			adjust: func(fetch *substraitpb.FetchRel) { fetch.CountMode = &substraitpb.FetchRel_Count{Count: -2} }, //nolint:staticcheck // deprecated, but still produced
		},
		{
			name: "negative_offset_expression",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.OffsetMode = &substraitpb.FetchRel_OffsetExpr{OffsetExpr: i64(-1)}
			},
		},
		{
			name: "negative_count_expression",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: i64(-1)}
			},
		},
		{
			name: "non_integer_count",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_Fp64{Fp64: 3},
				})}
			},
		},
		{
			name: "non_integer_null_count",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_Null{Null: &substraitpb.Type{Kind: &substraitpb.Type_String_{String_: &substraitpb.Type_String{}}}},
				})}
			},
		},
		{
			name: "null_count_type_variation",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_Null{Null: &substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{TypeVariationReference: 7}}}},
				})}
			},
			unsupported: true,
		},
		{
			name: "untyped_null_count",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_Null{Null: &substraitpb.Type{}},
				})}
			},
		},
		{
			// Possibly from a newer Substrait version
			name: "count_literal_without_type",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{})}
			},
			unsupported: true,
		},
		{
			// e.g. an unsigned integer from an extension
			name: "user_defined_count",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_UserDefined_{UserDefined: &substraitpb.Expression_Literal_UserDefined{}},
				})}
			},
			unsupported: true,
		},
		{
			name: "i8_count_out_of_range",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_I8{I8: 1000},
				})}
			},
		},
		{
			// MySQL's LIMIT only takes constants
			name: "column_count",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: &substraitpb.Expression{RexType: &substraitpb.Expression_Selection{
					Selection: &substraitpb.Expression_FieldReference{
						ReferenceType: &substraitpb.Expression_FieldReference_DirectReference{DirectReference: &substraitpb.Expression_ReferenceSegment{
							ReferenceType: &substraitpb.Expression_ReferenceSegment_StructField_{StructField: &substraitpb.Expression_ReferenceSegment_StructField{}},
						}},
						RootType: &substraitpb.Expression_FieldReference_RootReference_{RootReference: &substraitpb.Expression_FieldReference_RootReference{}},
					},
				}}}
			},
			unsupported: true,
		},
		{
			name: "count_type_variation",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.CountMode = &substraitpb.FetchRel_CountExpr{CountExpr: literalExpr(&substraitpb.Expression_Literal{
					LiteralType: &substraitpb.Expression_Literal_I64{I64: 1}, TypeVariationReference: 1,
				})}
			},
			unsupported: true,
		},
		{
			name: "enhancement",
			adjust: func(fetch *substraitpb.FetchRel) {
				fetch.AdvancedExtension = &extensionspb.AdvancedExtension{Enhancement: &anypb.Any{}}
			},
			unsupported: true,
		},
		{
			name:   "no_input",
			adjust: func(fetch *substraitpb.FetchRel) { fetch.Input = nil },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fetchPlan(t, func(f filterBuilders) (plan.Rel, error) { return f.b.Fetch(f.scan, 0, 3) }, "a", "b", "c")
			tc.adjust(p.GetRelations()[0].GetRoot().GetInput().GetFetch())
			_, err := planToSQL(p)
			require.Error(t, err)
			if tc.unsupported {
				assert.ErrorIs(t, err, errSubstraitUnsupported)
			} else {
				assert.ErrorIs(t, err, errSubstraitInvalid)
			}
		})
	}
}

// sortBy returns sort fields on columns of rel, alternating column index and
// direction.
func sortBy(f filterBuilders, rel plan.Rel, keys ...any) []expr.SortField {
	f.t.Helper()
	var fields []expr.SortField
	for i := 0; i < len(keys); i += 2 {
		ref, err := f.b.RootFieldRef(rel, int32(keys[i].(int)))
		require.NoError(f.t, err)
		fields = append(fields, expr.SortField{Expr: ref, Kind: keys[i+1].(types.SortDirection)})
	}
	return fields
}

func TestSubstraitSortSQL(t *testing.T) {
	allColumns := []string{"a", "b", "c"}
	sortScan := func(keys ...any) func(f filterBuilders) (plan.Rel, error) {
		return func(f filterBuilders) (plan.Rel, error) { return f.b.Sort(f.scan, sortBy(f, f.scan, keys...)...) }
	}
	const selectAll = "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t`"
	for _, tc := range []struct {
		name     string
		build    func(f filterBuilders) (plan.Rel, error)
		names    []string
		adjust   func(p *substraitpb.Plan)
		expected string
	}{
		{
			// MySQL's default order puts NULLs first for ASC and last for DESC
			name:     "asc_nulls_first",
			build:    sortScan(0, types.SortAscNullsFirst),
			names:    allColumns,
			expected: selectAll + " ORDER BY `t`.`id` ASC",
		},
		{
			name:     "desc_nulls_last",
			build:    sortScan(0, types.SortDescNullsLast),
			names:    allColumns,
			expected: selectAll + " ORDER BY `t`.`id` DESC",
		},
		{
			name:     "asc_nulls_last",
			build:    sortScan(2, types.SortAscNullsLast),
			names:    allColumns,
			expected: selectAll + " ORDER BY (`t`.`weird``col` <=> NULL) ASC, `t`.`weird``col` ASC",
		},
		{
			name:     "desc_nulls_first",
			build:    sortScan(2, types.SortDescNullsFirst),
			names:    allColumns,
			expected: selectAll + " ORDER BY (`t`.`weird``col` <=> NULL) DESC, `t`.`weird``col` DESC",
		},
		{
			name:     "multiple_keys",
			build:    sortScan(2, types.SortDescNullsLast, 0, types.SortAscNullsFirst),
			names:    allColumns,
			expected: selectAll + " ORDER BY `t`.`weird``col` DESC, `t`.`id` ASC",
		},
		{
			// Unqualified, ORDER BY `id` would sort by the output column
			// named id, which is weird`col
			name:     "keys_qualified_against_output_names",
			build:    sortScan(0, types.SortAscNullsFirst),
			names:    []string{"weird`col", "x", "id"},
			expected: "SELECT `id` AS `weird``col`, `name` AS `x`, `weird``col` AS `id` FROM `t` ORDER BY `t`.`id` ASC",
		},
		{
			name: "database_table",
			build: func(f filterBuilders) (plan.Rel, error) {
				scan := f.b.NamedScan([]string{"db", "t"}, testBaseSchema)
				return f.b.Sort(scan, sortBy(f, scan, 0, types.SortAscNullsFirst)...)
			},
			names:    allColumns,
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `db`.`t` ORDER BY `db`.`t`.`id` ASC",
		},
		{
			name: "expression_key",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.Sort(f.scan, expr.SortField{
					Expr: f.fn(urnComparison, "gt", f.col(0), lit(int64(5))),
					Kind: types.SortDescNullsLast,
				})
			},
			names:    allColumns,
			expected: selectAll + " ORDER BY (`t`.`id` > 5) DESC",
		},
		{
			// A constant doesn't change the order, and MySQL would read an
			// integer as a column position
			name: "literal_key",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.Sort(f.scan,
					expr.SortField{Expr: lit(int64(2)), Kind: types.SortDescNullsLast},
					sortBy(f, f.scan, 0, types.SortAscNullsFirst)[0])
			},
			names:    allColumns,
			expected: selectAll + " ORDER BY `t`.`id` ASC",
		},
		{
			name: "only_literal_keys",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.Sort(f.scan, expr.SortField{Expr: lit(int64(2)), Kind: types.SortDescNullsLast})
			},
			names:    allColumns,
			expected: selectAll,
		},
		{
			// The new keys come first, and the previous order breaks ties
			name: "sort_over_sort",
			build: func(f filterBuilders) (plan.Rel, error) {
				first, err := f.b.Sort(f.scan, sortBy(f, f.scan, 0, types.SortAscNullsFirst)...)
				if err != nil {
					return nil, err
				}
				return f.b.Sort(first, sortBy(f, first, 2, types.SortDescNullsLast)...)
			},
			names:    allColumns,
			expected: selectAll + " ORDER BY `t`.`weird``col` DESC, `t`.`id` ASC",
		},
		{
			// The emit drops the sort key, which still orders the rows
			name: "emit_without_key",
			build: func(f filterBuilders) (plan.Rel, error) {
				sort, err := f.b.Sort(f.scan, sortBy(f, f.scan, 2, types.SortDescNullsLast)...)
				if err != nil {
					return nil, err
				}
				return sort.Remap(0)
			},
			names:    []string{"id"},
			expected: "SELECT `id` AS `id` FROM `t` ORDER BY `t`.`weird``col` DESC",
		},
		{
			name: "filter_and_fetch_over_sort",
			build: func(f filterBuilders) (plan.Rel, error) {
				sort, err := f.b.Sort(f.scan, sortBy(f, f.scan, 0, types.SortDescNullsLast)...)
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(sort, 0)
				if err != nil {
					return nil, err
				}
				filter, err := f.b.Filter(sort, f.fn(urnComparison, "gt", ref, lit(int64(5))))
				if err != nil {
					return nil, err
				}
				return f.b.Fetch(filter, 0, 3)
			},
			names:    allColumns,
			expected: selectAll + " WHERE (`id` > 5) ORDER BY `t`.`id` DESC LIMIT 3",
		},
		{
			// The sort applies to the rows the fetch returns
			name: "sort_over_fetch",
			build: func(f filterBuilders) (plan.Rel, error) {
				fetch, err := f.b.Fetch(f.scan, 0, 3)
				if err != nil {
					return nil, err
				}
				return f.b.Sort(fetch, sortBy(f, fetch, 0, types.SortDescNullsLast)...)
			},
			names: allColumns,
			expected: "SELECT `c0` AS `a`, `c1` AS `b`, `c2` AS `c` FROM (SELECT `id` AS `c0`, `name` AS `c1`, `weird``col` AS `c2` FROM `t` LIMIT 3) AS `sub` " +
				"ORDER BY `sub`.`c0` DESC",
		},
		{
			// A subquery's order isn't kept, so the outer query sorts again by
			// the keys, which the subquery returns as hidden columns
			name: "order_kept_through_subquery",
			build: func(f filterBuilders) (plan.Rel, error) {
				sort, err := f.b.Sort(f.scan, sortBy(f, f.scan, 2, types.SortAscNullsLast)...)
				if err != nil {
					return nil, err
				}
				fetch, err := fetchRemap(f.b, sort, 0, 5, 0)
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(fetch, 0)
				if err != nil {
					return nil, err
				}
				return f.b.Filter(fetch, f.fn(urnComparison, "gt", ref, lit(int64(1))))
			},
			names: []string{"id"},
			expected: "SELECT `c0` AS `id` FROM (SELECT `id` AS `c0`, `t`.`weird``col` AS `c1` FROM `t` " +
				"ORDER BY (`t`.`weird``col` <=> NULL) ASC, `t`.`weird``col` ASC LIMIT 5) AS `sub` " +
				"WHERE (`c0` > 1) ORDER BY (`sub`.`c1` <=> NULL) ASC, `sub`.`c1` ASC",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fetchPlan(t, tc.build, tc.names...)
			if tc.adjust != nil {
				tc.adjust(p)
			}
			query, err := planToSQL(p)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

// TestSubstraitSortConstantKeys checks that integer literals, including
// decimals without a scale, are omitted to avoid column positions, while
// boolean expressions can be sorted directly.
func TestSubstraitSortConstantKeys(t *testing.T) {
	const selectAll = "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t`"
	for _, tc := range []struct {
		name     string
		key      func(f filterBuilders) expr.Expression
		expected string
	}{
		{"integer_literal", func(f filterBuilders) expr.Expression { return lit(int64(2)) }, selectAll},
		{"decimal_literal_without_scale", func(f filterBuilders) expr.Expression { return decimalLit(f.t, "2") }, selectAll},
		{"decimal_literal", func(f filterBuilders) expr.Expression { return decimalLit(f.t, "2.5") }, selectAll + " ORDER BY 2.5 ASC"},
		{"boolean_literal", func(f filterBuilders) expr.Expression { return lit(true) }, selectAll + " ORDER BY TRUE ASC"},
		{"empty_and", func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "and") }, selectAll + " ORDER BY TRUE ASC"},
		{"empty_or", func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "or") }, selectAll + " ORDER BY FALSE ASC"},
		{"and_of_literal", func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "and", lit(true)) }, selectAll + " ORDER BY (TRUE) ASC"},
		{"or_of_literal", func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "or", lit(false)) }, selectAll + " ORDER BY (FALSE) ASC"},
		{"not_of_literal", func(f filterBuilders) expr.Expression { return f.fn(urnBoolean, "not", lit(false)) }, selectAll + " ORDER BY (NOT FALSE) ASC"},
		{"nested", func(f filterBuilders) expr.Expression {
			return f.fn(urnBoolean, "and", f.fn(urnBoolean, "not", f.fn(urnBoolean, "not", lit(true))))
		}, selectAll + " ORDER BY ((NOT (NOT TRUE))) ASC"},
		{"comparison_of_literals", func(f filterBuilders) expr.Expression {
			return f.fn(urnComparison, "lt", lit(int64(1)), lit(int64(2)))
		}, selectAll + " ORDER BY (1 < 2) ASC"},
		{"is_null_of_literal", func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "is_null", lit(int64(1))) }, selectAll + " ORDER BY (1 <=> NULL) ASC"},
		{"with_column", func(f filterBuilders) expr.Expression {
			return f.fn(urnComparison, "lt", lit(int64(1)), f.col(0))
		}, selectAll + " ORDER BY (1 < `t`.`id`) ASC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fetchPlan(t, func(f filterBuilders) (plan.Rel, error) {
				return f.b.Sort(f.scan, expr.SortField{Expr: tc.key(f), Kind: types.SortAscNullsFirst})
			}, "a", "b", "c")
			sql, err := planToSQL(p)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, sql)
		})
	}
}

func TestSubstraitSortErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		adjust      func(sort *substraitpb.SortRel)
		unsupported bool
	}{
		{
			name:   "no_sort_fields",
			adjust: func(sort *substraitpb.SortRel) { sort.Sorts = nil },
		},
		{
			name: "unspecified_direction",
			adjust: func(sort *substraitpb.SortRel) {
				sort.Sorts[0].SortKind = &substraitpb.SortField_Direction{Direction: substraitpb.SortField_SORT_DIRECTION_UNSPECIFIED}
			},
		},
		{
			name: "clustered",
			adjust: func(sort *substraitpb.SortRel) {
				sort.Sorts[0].SortKind = &substraitpb.SortField_Direction{Direction: substraitpb.SortField_SORT_DIRECTION_CLUSTERED}
			},
			unsupported: true,
		},
		{
			name: "unknown_direction",
			adjust: func(sort *substraitpb.SortRel) {
				sort.Sorts[0].SortKind = &substraitpb.SortField_Direction{Direction: 42}
			},
			unsupported: true,
		},
		{
			name: "comparison_function",
			adjust: func(sort *substraitpb.SortRel) {
				sort.Sorts[0].SortKind = &substraitpb.SortField_ComparisonFunctionReference{ComparisonFunctionReference: 1}
			},
			unsupported: true,
		},
		{
			name:        "no_sort_kind",
			adjust:      func(sort *substraitpb.SortRel) { sort.Sorts[0].SortKind = nil },
			unsupported: true,
		},
		{
			name:   "no_expression",
			adjust: func(sort *substraitpb.SortRel) { sort.Sorts[0].Expr = nil },
		},
		{
			name: "string_key",
			adjust: func(sort *substraitpb.SortRel) {
				sort.Sorts[0].Expr.GetSelection().GetDirectReference().GetStructField().Field = 1
			},
			unsupported: true,
		},
		{
			name: "key_out_of_range",
			adjust: func(sort *substraitpb.SortRel) {
				sort.Sorts[0].Expr.GetSelection().GetDirectReference().GetStructField().Field = 3
			},
		},
		{
			name: "enhancement",
			adjust: func(sort *substraitpb.SortRel) {
				sort.AdvancedExtension = &extensionspb.AdvancedExtension{Enhancement: &anypb.Any{}}
			},
			unsupported: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fetchPlan(t, func(f filterBuilders) (plan.Rel, error) {
				return f.b.Sort(f.scan, sortBy(f, f.scan, 0, types.SortAscNullsFirst)...)
			}, "a", "b", "c")
			tc.adjust(p.GetRelations()[0].GetRoot().GetInput().GetSort())
			_, err := planToSQL(p)
			require.Error(t, err)
			if tc.unsupported {
				assert.ErrorIs(t, err, errSubstraitUnsupported)
			} else {
				assert.ErrorIs(t, err, errSubstraitInvalid)
			}
		})
	}
}

// boolBaseSchema has a boolean column, which is usually a TINYINT(1).
var boolBaseSchema = types.NamedStruct{
	Names: []string{"id", "b"},
	Struct: types.StructType{
		Nullability: types.NullabilityRequired,
		Types: []types.Type{
			&types.Int64Type{Nullability: types.NullabilityRequired},
			&types.BooleanType{Nullability: types.NullabilityNullable},
		},
	},
}

// projectedReadPlan builds a plan over a read of testBaseSchema that projects
// fields. The builder doesn't account for projections, so build gets a read of
// just the projected columns, and the base schema and projection are set
// afterwards. readFilter, if set, is built against the base schema and becomes
// the read's filter.
func projectedReadPlan(t *testing.T, fields []int32, readFilter func(f filterBuilders) expr.Expression, build func(f filterBuilders) (plan.Rel, error), names ...string) *substraitpb.Plan {
	t.Helper()
	b := plan.NewBuilderDefault()
	projected := types.NamedStruct{Struct: types.StructType{Nullability: types.NullabilityRequired}}
	items := make([]*substraitpb.Expression_MaskExpression_StructItem, len(fields))
	for i, field := range fields {
		projected.Names = append(projected.Names, fmt.Sprintf("c%d", i))
		projected.Struct.Types = append(projected.Struct.Types, testBaseSchema.Struct.Types[field])
		items[i] = &substraitpb.Expression_MaskExpression_StructItem{Field: field}
	}
	var filter expr.Expression
	if readFilter != nil {
		filter = readFilter(filterBuilders{t: t, b: b, scan: b.NamedScan([]string{"t"}, testBaseSchema)})
	}
	rel, err := build(filterBuilders{t: t, b: b, scan: b.NamedScan([]string{"t"}, projected)})
	require.NoError(t, err)
	p, err := b.Plan(rel, names)
	require.NoError(t, err)
	pb, err := p.ToProto()
	require.NoError(t, err)

	read := pb.GetRelations()[0].GetRoot().GetInput()
	for read.GetRead() == nil {
		switch r := read.GetRelType().(type) {
		case *substraitpb.Rel_Filter:
			read = r.Filter.GetInput()
		case *substraitpb.Rel_Fetch:
			read = r.Fetch.GetInput()
		case *substraitpb.Rel_Sort:
			read = r.Sort.GetInput()
		case *substraitpb.Rel_Project:
			read = r.Project.GetInput()
		default:
			require.FailNowf(t, "unexpected relation", "%T", r)
		}
	}
	read.GetRead().BaseSchema = testBaseSchema.ToProto()
	read.GetRead().Projection = &substraitpb.Expression_MaskExpression{
		Select: &substraitpb.Expression_MaskExpression_StructSelect{StructItems: items},
	}
	if filter != nil {
		read.GetRead().Filter = filter.ToProto()
	}
	return pb
}

func TestSubstraitReadProjectionSQL(t *testing.T) {
	scan := func(f filterBuilders) (plan.Rel, error) { return f.scan, nil }
	for _, tc := range []struct {
		name       string
		fields     []int32
		readFilter func(f filterBuilders) expr.Expression
		build      func(f filterBuilders) (plan.Rel, error)
		adjust     func(read *substraitpb.ReadRel)
		names      []string
		expected   string
	}{
		{
			name:     "reordered_subset",
			fields:   []int32{2, 0},
			build:    scan,
			names:    []string{"x", "y"},
			expected: "SELECT `weird``col` AS `x`, `id` AS `y` FROM `t`",
		},
		{
			name:     "repeated_column",
			fields:   []int32{0, 0},
			build:    scan,
			names:    []string{"a", "b"},
			expected: "SELECT `id` AS `a`, `id` AS `b` FROM `t`",
		},
		{
			name:   "maintain_singular_struct",
			fields: []int32{1},
			build:  scan,
			adjust: func(read *substraitpb.ReadRel) {
				read.Projection.MaintainSingularStruct = true
			},
			names:    []string{"name"},
			expected: "SELECT `name` AS `name` FROM `t`",
		},
		{
			name:   "without_select",
			fields: []int32{0, 1, 2},
			build:  scan,
			adjust: func(read *substraitpb.ReadRel) {
				read.Projection.Select = nil
			},
			names:    []string{"a", "b", "c"},
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c` FROM `t`",
		},
		{
			// The read's filter references the base schema
			name:   "filter_on_unprojected_column",
			fields: []int32{0},
			readFilter: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "gt", f.col(2), lit(1.5))
			},
			build:    scan,
			names:    []string{"id"},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (`weird``col` > 1.5e+00)",
		},
		{
			name:   "best_effort_filter_on_unprojected_column",
			fields: []int32{0},
			readFilter: func(f filterBuilders) expr.Expression {
				return f.fn(urnComparison, "gt", f.col(2), lit(1.5))
			},
			build: scan,
			adjust: func(read *substraitpb.ReadRel) {
				read.BestEffortFilter, read.Filter = read.Filter, nil
			},
			names:    []string{"id"},
			expected: "SELECT `id` AS `id` FROM `t` WHERE (`weird``col` > 1.5e+00)",
		},
		{
			// Emit maps the projected columns
			name:     "emit",
			fields:   []int32{2, 0},
			build:    func(f filterBuilders) (plan.Rel, error) { return f.scan.Remap(1) },
			names:    []string{"id"},
			expected: "SELECT `id` AS `id` FROM `t`",
		},
		{
			// Relations above the read reference the projected columns
			name:   "filter_and_project_over_projection",
			fields: []int32{2, 0},
			build: func(f filterBuilders) (plan.Rel, error) {
				filter, err := f.b.Filter(f.scan, f.fn(urnComparison, "gt", f.col(1), lit(int64(5))))
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(filter, 0)
				if err != nil {
					return nil, err
				}
				p, err := f.b.Project(filter, f.fn(urnComparison, "lt", ref, lit(2.5)))
				if err != nil {
					return nil, err
				}
				return p.Remap(1, 2)
			},
			names:    []string{"id", "lt"},
			expected: "SELECT `id` AS `id`, (`weird``col` < 2.5e+00) AS `lt` FROM `t` WHERE (`id` > 5)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := projectedReadPlan(t, tc.fields, tc.readFilter, tc.build, tc.names...)
			if tc.adjust != nil {
				tc.adjust(p.GetRelations()[0].GetRoot().GetInput().GetRead())
			}
			query, err := planToSQL(p)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

func TestSubstraitProjectSQL(t *testing.T) {
	// project adds expressions to a read of testBaseSchema, and keeps only them
	project := func(exprs func(f filterBuilders) []expr.Expression) func(f filterBuilders) (plan.Rel, error) {
		return func(f filterBuilders) (plan.Rel, error) {
			es := exprs(f)
			p, err := f.b.Project(f.scan, es...)
			if err != nil {
				return nil, err
			}
			remap := make([]int32, len(es))
			for i := range es {
				remap[i] = int32(len(testBaseSchema.Names) + i)
			}
			return p.Remap(remap...)
		}
	}
	gt := func(f filterBuilders) expr.Expression { return f.fn(urnComparison, "gt", f.col(0), lit(int64(5))) }
	for _, tc := range []struct {
		name     string
		build    func(f filterBuilders) (plan.Rel, error)
		names    []string
		expected string
	}{
		{
			name: "all_input_columns_and_expression",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.Project(f.scan, gt(f))
			},
			names:    []string{"a", "b", "c", "d"},
			expected: "SELECT `id` AS `a`, `name` AS `b`, `weird``col` AS `c`, (`id` > 5) AS `d` FROM `t`",
		},
		{
			name: "in_list",
			build: project(func(f filterBuilders) []expr.Expression {
				return []expr.Expression{&expr.SingularOrList{Value: f.col(0), Options: []expr.Expression{lit(int64(1)), lit(int64(2))}}}
			}),
			names:    []string{"a"},
			expected: "SELECT (`id` IN (1, 2)) AS `a` FROM `t`",
		},
		{
			// A switch without an else is NULL when no case matches
			name: "switch",
			build: project(func(f filterBuilders) []expr.Expression {
				return []expr.Expression{switchExpr(f.t, f.col(2), nil,
					switchCase{expr.NewPrimitiveLiteral(1.5, false), f.col(0)},
					switchCase{expr.NewPrimitiveLiteral(2.5, false), lit(int64(7))})}
			}),
			names:    []string{"a"},
			expected: "SELECT (CASE `weird``col` WHEN 1.5e+00 THEN `id` WHEN 2.5e+00 THEN 7 END) AS `a` FROM `t`",
		},
		{
			name: "literals",
			build: project(func(f filterBuilders) []expr.Expression {
				return []expr.Expression{lit(int64(5)), lit(true), expr.NewNullLiteral(&types.Int64Type{Nullability: types.NullabilityNullable})}
			}),
			names:    []string{"a", "b", "c"},
			expected: "SELECT 5 AS `a`, TRUE AS `b`, NULL AS `c` FROM `t`",
		},
		{
			name: "column",
			build: project(func(f filterBuilders) []expr.Expression {
				return []expr.Expression{f.col(1)}
			}),
			names:    []string{"a"},
			expected: "SELECT `name` AS `a` FROM `t`",
		},
		{
			// References point to the input, not to earlier expressions
			name: "stacked_projects",
			build: func(f filterBuilders) (plan.Rel, error) {
				first, err := f.b.Project(f.scan, gt(f))
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(first, 3)
				if err != nil {
					return nil, err
				}
				second, err := f.b.Project(first, f.fn(urnBoolean, "not", ref))
				if err != nil {
					return nil, err
				}
				return second.Remap(4)
			},
			names:    []string{"a"},
			expected: "SELECT (NOT (`id` > 5)) AS `a` FROM `t`",
		},
		{
			name: "filter_over_project",
			build: func(f filterBuilders) (plan.Rel, error) {
				p, err := f.b.Project(f.scan, gt(f))
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(p, 3)
				if err != nil {
					return nil, err
				}
				filter, err := f.b.Filter(p, ref)
				if err != nil {
					return nil, err
				}
				return filter.Remap(0)
			},
			names:    []string{"a"},
			expected: "SELECT `id` AS `a` FROM `t` WHERE (`id` > 5)",
		},
		{
			// Column references in the key are qualified, since ORDER BY could
			// otherwise resolve them to the output column named id
			name: "sort_over_project",
			build: func(f filterBuilders) (plan.Rel, error) {
				p, err := f.b.Project(f.scan, gt(f))
				if err != nil {
					return nil, err
				}
				sort, err := f.b.Sort(p, sortBy(f, p, 3, types.SortDescNullsLast)...)
				if err != nil {
					return nil, err
				}
				return sort.Remap(1)
			},
			names:    []string{"id"},
			expected: "SELECT `name` AS `id` FROM `t` ORDER BY (`t`.`id` > 5) DESC",
		},
		{
			// A projected integer would otherwise be read as a column position
			name: "sort_by_projected_literal",
			build: func(f filterBuilders) (plan.Rel, error) {
				p, err := f.b.Project(f.scan, lit(int64(2)))
				if err != nil {
					return nil, err
				}
				sort, err := f.b.Sort(p, sortBy(f, p, 3, types.SortAscNullsFirst)...)
				if err != nil {
					return nil, err
				}
				return sort.Remap(0)
			},
			names:    []string{"id"},
			expected: "SELECT `id` AS `id` FROM `t`",
		},
		{
			// The filter applies after the fetch, so the expression moves to
			// the subquery
			name: "filter_over_project_over_fetch",
			build: func(f filterBuilders) (plan.Rel, error) {
				fetch, err := f.b.Fetch(f.scan, 0, 3)
				if err != nil {
					return nil, err
				}
				ref, err := f.b.RootFieldRef(fetch, 0)
				if err != nil {
					return nil, err
				}
				p, err := f.b.Project(fetch, f.fn(urnComparison, "gt", ref, lit(int64(5))))
				if err != nil {
					return nil, err
				}
				pRemapped, err := p.Remap(0, 3)
				if err != nil {
					return nil, err
				}
				ref, err = f.b.RootFieldRef(pRemapped, 1)
				if err != nil {
					return nil, err
				}
				return f.b.Filter(pRemapped, f.fn(urnBoolean, "not", ref))
			},
			names: []string{"a", "b"},
			expected: "SELECT `c0` AS `a`, `c1` AS `b` FROM (SELECT `id` AS `c0`, (`id` > 5) AS `c1` FROM `t` LIMIT 3) AS `sub` " +
				"WHERE (NOT (`c1` <> 0))",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, err := planToSQL(fetchPlan(t, tc.build, tc.names...))
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

func TestSubstraitBooleanColumnSQL(t *testing.T) {
	for _, tc := range []struct {
		name     string
		build    func(b plan.Builder, scan plan.Rel, col func(plan.Rel, int32) expr.Expression, fn func(string, string, ...types.FuncArg) expr.Expression) (plan.Rel, error)
		names    []string
		expected string
	}{
		{
			name: "read",
			build: func(b plan.Builder, scan plan.Rel, col func(plan.Rel, int32) expr.Expression, fn func(string, string, ...types.FuncArg) expr.Expression) (plan.Rel, error) {
				return scan, nil
			},
			names:    []string{"id", "b"},
			expected: "SELECT `id` AS `id`, `b` AS `b` FROM `t`",
		},
		{
			name: "condition",
			build: func(b plan.Builder, scan plan.Rel, col func(plan.Rel, int32) expr.Expression, fn func(string, string, ...types.FuncArg) expr.Expression) (plan.Rel, error) {
				return b.Filter(scan, col(scan, 1))
			},
			names:    []string{"id", "b"},
			expected: "SELECT `id` AS `id`, `b` AS `b` FROM `t` WHERE (`b` <> 0)",
		},
		{
			name: "comparison",
			build: func(b plan.Builder, scan plan.Rel, col func(plan.Rel, int32) expr.Expression, fn func(string, string, ...types.FuncArg) expr.Expression) (plan.Rel, error) {
				return b.Filter(scan, fn(urnComparison, "equal", col(scan, 1), lit(true)))
			},
			names:    []string{"id", "b"},
			expected: "SELECT `id` AS `id`, `b` AS `b` FROM `t` WHERE ((`b` <> 0) = TRUE)",
		},
		{
			// The projected column stays plain, so MySQL reports its type
			name: "projected_column",
			build: func(b plan.Builder, scan plan.Rel, col func(plan.Rel, int32) expr.Expression, fn func(string, string, ...types.FuncArg) expr.Expression) (plan.Rel, error) {
				p, err := b.Project(scan, col(scan, 1), fn(urnBoolean, "not", col(scan, 1)))
				if err != nil {
					return nil, err
				}
				return p.Remap(2, 3)
			},
			names:    []string{"x", "y"},
			expected: "SELECT `b` AS `x`, (NOT (`b` <> 0)) AS `y` FROM `t`",
		},
		{
			name: "sort_key",
			build: func(b plan.Builder, scan plan.Rel, col func(plan.Rel, int32) expr.Expression, fn func(string, string, ...types.FuncArg) expr.Expression) (plan.Rel, error) {
				return b.Sort(scan, expr.SortField{Expr: col(scan, 1), Kind: types.SortDescNullsLast})
			},
			names:    []string{"id", "b"},
			expected: "SELECT `id` AS `id`, `b` AS `b` FROM `t` ORDER BY (`t`.`b` <> 0) DESC",
		},
		{
			// The key is qualified like one written directly in the sort
			name: "sort_by_projected_single_argument_and",
			build: func(b plan.Builder, scan plan.Rel, col func(plan.Rel, int32) expr.Expression, fn func(string, string, ...types.FuncArg) expr.Expression) (plan.Rel, error) {
				p, err := b.Project(scan, fn(urnBoolean, "and", col(scan, 1)))
				if err != nil {
					return nil, err
				}
				sort, err := b.Sort(p, expr.SortField{Expr: col(p, 2), Kind: types.SortDescNullsLast})
				if err != nil {
					return nil, err
				}
				return sort.Remap(0)
			},
			names:    []string{"b"},
			expected: "SELECT `id` AS `b` FROM `t` ORDER BY ((`t`.`b` <> 0)) DESC",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := plan.NewBuilderDefault()
			col := func(rel plan.Rel, idx int32) expr.Expression {
				ref, err := b.RootFieldRef(rel, idx)
				require.NoError(t, err)
				return ref
			}
			fn := func(urn, name string, args ...types.FuncArg) expr.Expression {
				f, err := b.ScalarFn(urn, name, nil, args...)
				require.NoError(t, err)
				return f
			}
			rel, err := tc.build(b, b.NamedScan([]string{"t"}, boolBaseSchema), col, fn)
			require.NoError(t, err)
			p, err := b.Plan(rel, tc.names)
			require.NoError(t, err)
			pb, err := p.ToProto()
			require.NoError(t, err)
			query, err := planToSQL(pb)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

func TestSubstraitProjectErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		adjust      func(project *substraitpb.ProjectRel)
		unsupported bool
	}{
		{
			name:   "no_expressions",
			adjust: func(project *substraitpb.ProjectRel) { project.Expressions = nil },
		},
		{
			name:   "no_input",
			adjust: func(project *substraitpb.ProjectRel) { project.Input = nil },
		},
		{
			name: "enhancement",
			adjust: func(project *substraitpb.ProjectRel) {
				project.AdvancedExtension = &extensionspb.AdvancedExtension{Enhancement: &anypb.Any{}}
			},
			unsupported: true,
		},
		{
			name: "column_out_of_range",
			adjust: func(project *substraitpb.ProjectRel) {
				project.Expressions[0].GetSelection().GetDirectReference().GetStructField().Field = 3
			},
		},
		{
			// Expressions only see the input, not earlier expressions
			name: "column_of_earlier_expression",
			adjust: func(project *substraitpb.ProjectRel) {
				project.Expressions[1] = proto.Clone(project.Expressions[0]).(*substraitpb.Expression)
				project.Expressions[1].GetSelection().GetDirectReference().GetStructField().Field = 3
			},
		},
		{
			name: "function_of_earlier_expression",
			adjust: func(project *substraitpb.ProjectRel) {
				arg := project.Expressions[1].GetScalarFunction().GetArguments()[0].GetValue()
				arg.GetSelection().GetDirectReference().GetStructField().Field = 3
			},
		},
		{
			name: "window_function",
			adjust: func(project *substraitpb.ProjectRel) {
				project.Expressions[0] = &substraitpb.Expression{RexType: &substraitpb.Expression_WindowFunction_{WindowFunction: &substraitpb.Expression_WindowFunction{}}}
			},
			unsupported: true,
		},
		{
			name:        "expression_without_type",
			adjust:      func(project *substraitpb.ProjectRel) { project.Expressions[0] = &substraitpb.Expression{} },
			unsupported: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fetchPlan(t, func(f filterBuilders) (plan.Rel, error) {
				return f.b.Project(f.scan, f.col(0), f.fn(urnComparison, "is_null", f.col(0)))
			}, "a", "b", "c", "d", "e")
			tc.adjust(p.GetRelations()[0].GetRoot().GetInput().GetProject())
			_, err := planToSQL(p)
			require.Error(t, err)
			if tc.unsupported {
				assert.ErrorIs(t, err, errSubstraitUnsupported)
			} else {
				assert.ErrorIs(t, err, errSubstraitInvalid)
			}
		})
	}
}

const (
	urnAggregateGeneric = "extension:io.substrait:functions_aggregate_generic"
	urnArithmetic       = "extension:io.substrait:functions_arithmetic"
)

// measure builds a measure of an aggregate function, with an optional filter.
func (f filterBuilders) measure(urn, name string, filter expr.Expression, args ...types.FuncArg) plan.AggRelMeasure {
	fn, err := f.b.AggregateFn(urn, name, nil, args...)
	require.NoError(f.t, err)
	return f.b.Measure(fn, filter)
}

// aggregateInput returns the AggregateRel under a plan's root, or under the
// relations above it.
func aggregateInput(p *substraitpb.Plan) *substraitpb.AggregateRel {
	rel := p.GetRelations()[0].GetRoot().GetInput()
	for rel.GetAggregate() == nil {
		switch r := rel.GetRelType().(type) {
		case *substraitpb.Rel_Filter:
			rel = r.Filter.GetInput()
		case *substraitpb.Rel_Fetch:
			rel = r.Fetch.GetInput()
		case *substraitpb.Rel_Sort:
			rel = r.Sort.GetInput()
		case *substraitpb.Rel_Project:
			rel = r.Project.GetInput()
		default:
			return nil
		}
	}
	return rel.GetAggregate()
}

func TestSubstraitAggregateSQL(t *testing.T) {
	countStar := func(f filterBuilders) plan.AggRelMeasure { return f.measure(urnAggregateGeneric, "count", nil) }
	for _, tc := range []struct {
		name     string
		build    func(f filterBuilders) (plan.Rel, error)
		adjust   func(p *substraitpb.Plan)
		names    []string
		expected string
	}{
		{
			name: "global",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{
					countStar(f),
					f.measure(urnAggregateGeneric, "count:any", nil, f.col(1)),
					f.measure(urnArithmetic, "sum", nil, f.col(0)),
					f.measure(urnArithmetic, "sum0", nil, f.col(0)),
					f.measure(urnArithmetic, "avg", nil, f.col(2)),
					f.measure(urnArithmetic, "avg", nil, lit(float32(2.5))),
					f.measure(urnArithmetic, "min", nil, f.col(2)),
					f.measure(urnArithmetic, "max", nil, f.col(0)),
				})
			},
			names: []string{"a", "b", "c", "d", "e", "e32", "f", "g"},
			expected: "SELECT COUNT(*) AS `a`, COUNT(`name`) AS `b`, SUM(`id`) AS `c`, COALESCE(SUM(`id`), 0) AS `d`, " +
				"AVG(`weird``col`) AS `e`, CAST(AVG(2.5e+00) AS FLOAT) AS `e32`, MIN(`weird``col`) AS `f`, MAX(`id`) AS `g` FROM `t`",
		},
		{
			name: "group_by",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{f.measure(urnArithmetic, "sum", nil, f.col(2))}, 0)
			},
			names:    []string{"id", "s"},
			expected: "SELECT `id` AS `id`, SUM(`weird``col`) AS `s` FROM `t` GROUP BY `id`",
		},
		{
			// Grouping without measures, as for SELECT DISTINCT
			name: "group_by_without_measures",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, nil, 2, 0)
			},
			names:    []string{"w", "id"},
			expected: "SELECT `weird``col` AS `w`, `id` AS `id` FROM `t` GROUP BY `weird``col`, `id`",
		},
		{
			name: "group_by_expression",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateExprs(f.scan, []plan.AggRelMeasure{countStar(f)},
					[]expr.Expression{f.fn(urnComparison, "gt", f.col(0), lit(int64(5)))})
			},
			names:    []string{"k", "n"},
			expected: "SELECT (`id` > 5) AS `k`, COUNT(*) AS `n` FROM `t` GROUP BY (`id` > 5)",
		},
		{
			// MySQL would read 5 as a column position. Without another key,
			// GROUP BY NULL still makes one group, and none for no rows.
			name: "group_by_integer_literal",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateExprs(f.scan, []plan.AggRelMeasure{countStar(f)}, []expr.Expression{lit(int64(5))})
			},
			names:    []string{"k", "n"},
			expected: "SELECT 5 AS `k`, COUNT(*) AS `n` FROM `t` GROUP BY NULL",
		},
		{
			// A decimal without a scale is written as an integer
			name: "group_by_decimal_literal_without_scale",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateExprs(f.scan, []plan.AggRelMeasure{countStar(f)}, []expr.Expression{decimalLit(f.t, "2"), f.col(0)})
			},
			names:    []string{"k", "id", "n"},
			expected: "SELECT 2 AS `k`, `id` AS `id`, COUNT(*) AS `n` FROM `t` GROUP BY `id`",
		},
		{
			name: "group_by_decimal_literal",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateExprs(f.scan, []plan.AggRelMeasure{countStar(f)}, []expr.Expression{decimalLit(f.t, "2.5")})
			},
			names:    []string{"k", "n"},
			expected: "SELECT 2.5 AS `k`, COUNT(*) AS `n` FROM `t` GROUP BY 2.5",
		},
		{
			name: "group_by_integer_literal_and_column",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateExprs(f.scan, []plan.AggRelMeasure{countStar(f)}, []expr.Expression{lit(int64(5)), f.col(0)})
			},
			names:    []string{"k", "id", "n"},
			expected: "SELECT 5 AS `k`, `id` AS `id`, COUNT(*) AS `n` FROM `t` GROUP BY `id`",
		},
		{
			// An empty grouping set folds all rows into one, like no grouping
			// sets
			name: "empty_grouping_set",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateExprs(f.scan, []plan.AggRelMeasure{countStar(f)}, []expr.Expression{})
			},
			names:    []string{"n"},
			expected: "SELECT COUNT(*) AS `n` FROM `t`",
		},
		{
			name: "deprecated_grouping_expressions",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{countStar(f)}, 0)
			},
			adjust: func(p *substraitpb.Plan) {
				agg := aggregateInput(p)
				agg.Groupings[0] = &substraitpb.AggregateRel_Grouping{GroupingExpressions: agg.GroupingExpressions}
				agg.GroupingExpressions = nil
			},
			names:    []string{"id", "n"},
			expected: "SELECT `id` AS `id`, COUNT(*) AS `n` FROM `t` GROUP BY `id`",
		},
		{
			// Filtered out rows are NULL, which the functions ignore
			name: "measure_filters_and_distinct",
			build: func(f filterBuilders) (plan.Rel, error) {
				gt := f.fn(urnComparison, "gt", f.col(2), lit(1.5))
				distinct := f.measure(urnAggregateGeneric, "count:any", gt, f.col(0))
				fn, err := expr.NewAggregateFunc(f.b.GetExprBuilder().Reg, distinct.Measure().ID(), nil,
					types.AggInvocationDistinct, types.AggPhaseInitialToResult, nil, f.col(0))
				require.NoError(f.t, err)
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{
					f.measure(urnAggregateGeneric, "count", gt),
					f.b.Measure(fn, gt),
					f.measure(urnArithmetic, "sum0", gt, f.col(0)),
				})
			},
			names: []string{"a", "b", "c"},
			expected: "SELECT COUNT(CASE WHEN (`weird``col` > 1.5e+00) THEN 1 END) AS `a`, " +
				"COUNT(DISTINCT CASE WHEN (`weird``col` > 1.5e+00) THEN `id` END) AS `b`, " +
				"COALESCE(SUM(CASE WHEN (`weird``col` > 1.5e+00) THEN `id` END), 0) AS `c` FROM `t`",
		},
		{
			name: "bool_and_bool_or",
			build: func(f filterBuilders) (plan.Rel, error) {
				gt := f.fn(urnComparison, "gt", f.col(0), lit(int64(5)))
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{
					f.measure(urnBoolean, "bool_and", nil, gt),
					f.measure(urnBoolean, "bool_or", nil, gt),
				})
			},
			names:    []string{"a", "o"},
			expected: "SELECT MIN((`id` > 5)) AS `a`, MAX((`id` > 5)) AS `o` FROM `t`",
		},
		{
			// The filter applies before grouping
			name: "over_filter",
			build: func(f filterBuilders) (plan.Rel, error) {
				filter, err := f.b.Filter(f.scan, f.fn(urnComparison, "gt", f.col(0), lit(int64(5))))
				if err != nil {
					return nil, err
				}
				return f.b.AggregateColumns(filter, []plan.AggRelMeasure{countStar(f)}, 2)
			},
			names:    []string{"w", "n"},
			expected: "SELECT `weird``col` AS `w`, COUNT(*) AS `n` FROM `t` WHERE (`id` > 5) GROUP BY `weird``col`",
		},
		{
			// The input's order doesn't change the groups
			name: "over_sort",
			build: func(f filterBuilders) (plan.Rel, error) {
				sort, err := f.b.Sort(f.scan, expr.SortField{Expr: f.col(2), Kind: types.SortAscNullsFirst})
				if err != nil {
					return nil, err
				}
				return f.b.AggregateColumns(sort, []plan.AggRelMeasure{countStar(f)}, 0)
			},
			names:    []string{"id", "n"},
			expected: "SELECT `id` AS `id`, COUNT(*) AS `n` FROM `t` GROUP BY `id`",
		},
		{
			name: "over_fetch",
			build: func(f filterBuilders) (plan.Rel, error) {
				fetch, err := f.b.Fetch(f.scan, 0, 10)
				if err != nil {
					return nil, err
				}
				return f.b.AggregateColumns(fetch, []plan.AggRelMeasure{countStar(f)})
			},
			names:    []string{"n"},
			expected: "SELECT COUNT(*) AS `n` FROM (SELECT `id` AS `c0`, `name` AS `c1`, `weird``col` AS `c2` FROM `t` LIMIT 10) AS `sub`",
		},
		{
			// A filter on aggregates, like HAVING, reads them from a subquery
			name: "filter_over_aggregate",
			build: func(f filterBuilders) (plan.Rel, error) {
				agg, err := f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{countStar(f)}, 0)
				if err != nil {
					return nil, err
				}
				n, err := f.b.RootFieldRef(agg, 1)
				if err != nil {
					return nil, err
				}
				return f.b.Filter(agg, f.fn(urnComparison, "gt", n, lit(int64(1))))
			},
			names:    []string{"id", "n"},
			expected: "SELECT `c0` AS `id`, `c1` AS `n` FROM (SELECT `id` AS `c0`, COUNT(*) AS `c1` FROM `t` GROUP BY `id`) AS `sub` WHERE (`c1` > 1)",
		},
		{
			name: "sort_and_fetch_over_aggregate",
			build: func(f filterBuilders) (plan.Rel, error) {
				agg, err := f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{countStar(f)}, 0)
				if err != nil {
					return nil, err
				}
				fetch, err := f.b.Fetch(agg, 0, 3)
				if err != nil {
					return nil, err
				}
				n, err := f.b.RootFieldRef(fetch, 1)
				if err != nil {
					return nil, err
				}
				return f.b.Sort(fetch, expr.SortField{Expr: n, Kind: types.SortDescNullsLast})
			},
			names: []string{"id", "n"},
			expected: "SELECT `c0` AS `id`, `c1` AS `n` FROM (SELECT `id` AS `c0`, COUNT(*) AS `c1` FROM `t` GROUP BY `id` LIMIT 3) AS `sub` " +
				"ORDER BY `sub`.`c1` DESC",
		},
		{
			name: "project_over_aggregate",
			build: func(f filterBuilders) (plan.Rel, error) {
				agg, err := f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{countStar(f)}, 0)
				if err != nil {
					return nil, err
				}
				n, err := f.b.RootFieldRef(agg, 1)
				if err != nil {
					return nil, err
				}
				p, err := f.b.Project(agg, f.fn(urnComparison, "gt", n, lit(int64(1))))
				if err != nil {
					return nil, err
				}
				return p.Remap(0, 2)
			},
			names:    []string{"id", "many"},
			expected: "SELECT `c0` AS `id`, (`c1` > 1) AS `many` FROM (SELECT `id` AS `c0`, COUNT(*) AS `c1` FROM `t` GROUP BY `id`) AS `sub`",
		},
		{
			name: "emit",
			build: func(f filterBuilders) (plan.Rel, error) {
				agg, err := f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{countStar(f)}, 0)
				if err != nil {
					return nil, err
				}
				return agg.Remap(1, 0)
			},
			names:    []string{"n", "id"},
			expected: "SELECT COUNT(*) AS `n`, `id` AS `id` FROM `t` GROUP BY `id`",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fetchPlan(t, tc.build, tc.names...)
			if tc.adjust != nil {
				tc.adjust(p)
			}
			query, err := planToSQL(p)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, query)
		})
	}
}

func TestSubstraitAggregateErrors(t *testing.T) {
	countByID := func(f filterBuilders) (plan.Rel, error) {
		return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{f.measure(urnAggregateGeneric, "count", nil)}, 0)
	}
	sumByID := func(f filterBuilders) (plan.Rel, error) {
		return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{f.measure(urnArithmetic, "sum", nil, f.col(2))}, 0)
	}
	measure := func(p *substraitpb.Plan) *substraitpb.AggregateFunction {
		return aggregateInput(p).Measures[0].Measure
	}
	for _, tc := range []struct {
		name        string
		build       func(f filterBuilders) (plan.Rel, error)
		adjust      func(p *substraitpb.Plan)
		names       []string
		unsupported bool
	}{
		{
			name: "grouping_sets",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateExprs(f.scan, []plan.AggRelMeasure{f.measure(urnAggregateGeneric, "count", nil)},
					[]expr.Expression{f.col(0)}, []expr.Expression{})
			},
			unsupported: true,
		},
		{
			name:  "no_groupings_or_measures",
			build: countByID,
			adjust: func(p *substraitpb.Plan) {
				agg := aggregateInput(p)
				agg.Groupings, agg.GroupingExpressions, agg.Measures = nil, nil, nil
			},
		},
		{
			// An empty grouping set without measures has no columns
			name:  "no_columns",
			build: countByID,
			adjust: func(p *substraitpb.Plan) {
				agg := aggregateInput(p)
				agg.Groupings[0].ExpressionReferences, agg.GroupingExpressions, agg.Measures = nil, nil, nil
			},
		},
		{
			name:   "grouping_expressions_without_grouping_sets",
			build:  countByID,
			adjust: func(p *substraitpb.Plan) { aggregateInput(p).Groupings = nil },
		},
		{
			name:   "unreferenced_grouping_expression",
			build:  countByID,
			adjust: func(p *substraitpb.Plan) { aggregateInput(p).Groupings[0].ExpressionReferences = nil },
		},
		{
			name:   "grouping_reference_out_of_range",
			build:  countByID,
			adjust: func(p *substraitpb.Plan) { aggregateInput(p).Groupings[0].ExpressionReferences = []uint32{0, 1} },
		},
		{
			name:  "grouping_expressions_and_references",
			build: countByID,
			adjust: func(p *substraitpb.Plan) {
				agg := aggregateInput(p)
				agg.Groupings[0].GroupingExpressions = agg.GroupingExpressions
			},
		},
		{
			// Strings are grouped by collation
			name: "group_by_string",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{f.measure(urnAggregateGeneric, "count", nil)}, 1)
			},
			unsupported: true,
		},
		{
			name:  "options",
			build: sumByID,
			adjust: func(p *substraitpb.Plan) {
				measure(p).Options = []*substraitpb.FunctionOption{{Name: "overflow", Preference: []string{"ERROR"}}}
			},
			unsupported: true,
		},
		{
			name:  "sorts",
			build: sumByID,
			adjust: func(p *substraitpb.Plan) {
				measure(p).Sorts = []*substraitpb.SortField{{Expr: measure(p).Arguments[0].GetValue()}}
			},
			unsupported: true,
		},
		{
			name:  "intermediate_phase",
			build: sumByID,
			adjust: func(p *substraitpb.Plan) {
				measure(p).Phase = substraitpb.AggregationPhase_AGGREGATION_PHASE_INITIAL_TO_INTERMEDIATE
			},
			unsupported: true,
		},
		{
			name:   "no_output_type",
			build:  sumByID,
			adjust: func(p *substraitpb.Plan) { measure(p).OutputType = nil },
		},
		{
			name:   "no_function",
			build:  sumByID,
			adjust: func(p *substraitpb.Plan) { aggregateInput(p).Measures[0].Measure = nil },
		},
		{
			name:   "undeclared_function",
			build:  sumByID,
			adjust: func(p *substraitpb.Plan) { measure(p).FunctionReference = 99 },
		},
		{
			name:  "wrong_argument_count",
			build: sumByID,
			adjust: func(p *substraitpb.Plan) {
				measure(p).Arguments = append(measure(p).Arguments, measure(p).Arguments[0])
			},
		},
		{
			// MySQL's average of integers has a different scale
			name: "avg_of_integers",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{f.measure(urnArithmetic, "avg", nil, f.col(0))})
			},
			names:       []string{"a"},
			unsupported: true,
		},
		{
			name: "unsupported_function",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{f.measure(urnArithmetic, "std_dev", nil, f.col(2))})
			},
			names:       []string{"s"},
			unsupported: true,
		},
		{
			// Strings are compared by collation
			name: "distinct_string",
			build: func(f filterBuilders) (plan.Rel, error) {
				return f.b.AggregateColumns(f.scan, []plan.AggRelMeasure{f.measure(urnAggregateGeneric, "count:any", nil, f.col(1))})
			},
			adjust: func(p *substraitpb.Plan) {
				measure(p).Invocation = substraitpb.AggregateFunction_AGGREGATION_INVOCATION_DISTINCT
			},
			names:       []string{"n"},
			unsupported: true,
		},
		{
			name:  "distinct_count_star",
			build: countByID,
			adjust: func(p *substraitpb.Plan) {
				measure(p).Invocation = substraitpb.AggregateFunction_AGGREGATION_INVOCATION_DISTINCT
			},
		},
		{
			name:  "measure_filter_not_boolean",
			build: countByID,
			adjust: func(p *substraitpb.Plan) {
				aggregateInput(p).Measures[0].Filter = expr.NewPrimitiveLiteral(int64(1), false).ToProto()
			},
		},
		{
			name:  "unsupported_argument",
			build: sumByID,
			adjust: func(p *substraitpb.Plan) {
				measure(p).Arguments[0] = &substraitpb.FunctionArgument{ArgType: &substraitpb.FunctionArgument_Value{Value: &substraitpb.Expression{}}}
			},
			unsupported: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			names := tc.names
			if names == nil {
				names = []string{"id", "n"}
			}
			p := fetchPlan(t, tc.build, names...)
			if tc.adjust != nil {
				tc.adjust(p)
			}
			_, err := planToSQL(p)
			require.Error(t, err)
			if tc.unsupported {
				assert.ErrorIs(t, err, errSubstraitUnsupported)
			} else {
				assert.ErrorIs(t, err, errSubstraitInvalid)
			}
		})
	}
}
