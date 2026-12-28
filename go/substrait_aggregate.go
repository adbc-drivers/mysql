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
	"strings"

	substraitpb "github.com/substrait-io/substrait-protobuf/go/substraitpb"
)

const (
	urnFunctionsAggregateGeneric = "extension:io.substrait:functions_aggregate_generic"
	urnFunctionsArithmetic       = "extension:io.substrait:functions_arithmetic"
	urnFunctionsDecimal          = "extension:io.substrait:functions_arithmetic_decimal"
	urnFunctionsDatetime         = "extension:io.substrait:functions_datetime"
)

// aggregateRelToQuery translates an AggregateRel with at most one grouping
// set into a SELECT with GROUP BY. Its output is the grouping expressions,
// followed by the measures.
func (t *substraitTranslator) aggregateRelToQuery(agg *substraitpb.AggregateRel) (*selectQuery, error) {
	if agg.GetAdvancedExtension().GetEnhancement() != nil {
		return nil, substraitUnsupported("AggregateRel advanced extension enhancements")
	}
	if len(agg.GetGroupings()) > 1 {
		return nil, substraitUnsupported("AggregateRel with %d grouping sets (expected at most 1)", len(agg.GetGroupings()))
	}
	if len(agg.GetGroupings()) == 0 && len(agg.GetMeasures()) == 0 {
		return nil, substraitInvalid("AggregateRel has neither groupings nor measures")
	}
	keyExprs, err := groupingExpressions(agg)
	if err != nil {
		return nil, err
	}
	if len(keyExprs) == 0 && len(agg.GetMeasures()) == 0 {
		return nil, substraitInvalid("AggregateRel has no output columns")
	}

	q, err := t.relToQuery(agg.GetInput())
	if err != nil {
		return nil, err
	}
	// Rows are grouped after the input's LIMIT, and only once
	if q.limited() || q.aggregated {
		q = q.wrap()
	}
	// The input's order doesn't matter for the groups, and with
	// ONLY_FULL_GROUP_BY, MySQL rejects ORDER BY keys that aren't grouped
	q.orderBy = nil

	input := q.columns
	columns := make([]sqlExpr, 0, len(keyExprs)+len(agg.GetMeasures()))
	groupBy := []string{}
	for _, e := range keyExprs {
		key, err := t.exprToSQL(e, input)
		if err != nil {
			return nil, err
		}
		if !isComparableType(key.typ) {
			return nil, substraitUnsupported("grouping by type %T", key.typ.GetKind())
		}
		// MySQL reads an integer literal in GROUP BY as a column position.
		// A constant doesn't change the groups, so it's left out.
		if !key.integerLiteral {
			groupBy = append(groupBy, key.sql)
		}
		columns = append(columns, key)
	}
	for _, m := range agg.GetMeasures() {
		measure, err := t.measureToSQL(m, input)
		if err != nil {
			return nil, err
		}
		columns = append(columns, measure)
	}

	q.columns = columns
	q.aggregated = true
	switch {
	case len(agg.GetGroupings()) == 0 || len(keyExprs) == 0:
		// A single empty grouping set is the same as no grouping sets: all
		// rows are folded into one, even if there are none
		q.groupBy = nil
	case len(groupBy) == 0:
		// Every key is an integer literal. There is still one group, but
		// none for an empty input.
		q.groupBy = []string{"NULL"}
	default:
		q.groupBy = groupBy
	}
	return q, applyEmit(q, agg.GetCommon())
}

// groupingExpressions returns the expressions of an AggregateRel's grouping
// set, which has either references into the relation's grouping
// expressions, or, in the deprecated form, the expressions themselves.
func groupingExpressions(agg *substraitpb.AggregateRel) ([]*substraitpb.Expression, error) {
	if len(agg.GetGroupings()) == 0 {
		if len(agg.GetGroupingExpressions()) > 0 {
			return nil, substraitInvalid("AggregateRel has grouping expressions but no grouping sets")
		}
		return nil, nil
	}
	grouping := agg.GetGroupings()[0]
	deprecated := grouping.GetGroupingExpressions() //nolint:staticcheck // must not be ignored
	if len(deprecated) > 0 {
		if len(agg.GetGroupingExpressions()) > 0 || len(grouping.GetExpressionReferences()) > 0 {
			return nil, substraitInvalid("grouping set has both expressions and references")
		}
		return deprecated, nil
	}
	exprs := agg.GetGroupingExpressions()
	referenced := make([]bool, len(exprs))
	for _, ref := range grouping.GetExpressionReferences() {
		if int(ref) >= len(exprs) {
			return nil, substraitInvalid("grouping expression reference %d out of range [0, %d)", ref, len(exprs))
		}
		referenced[ref] = true
	}
	for i, ok := range referenced {
		if !ok {
			return nil, substraitInvalid("grouping expression %d isn't in any grouping set", i)
		}
	}
	// The output has a column per grouping expression, in their order
	return exprs, nil
}

// measureToSQL translates a measure into an aggregate function call. A
// measure's filter becomes a CASE that turns the argument into NULL for
// filtered out rows, which every supported function ignores.
func (t *substraitTranslator) measureToSQL(m *substraitpb.AggregateRel_Measure, input []sqlExpr) (sqlExpr, error) {
	fn := m.GetMeasure()
	if fn == nil {
		return sqlExpr{}, substraitInvalid("measure has no aggregate function")
	}
	decl, ok := t.functions[fn.GetFunctionReference()]
	if !ok {
		return sqlExpr{}, substraitInvalid("undeclared function anchor %d", fn.GetFunctionReference())
	}
	what := "aggregate function " + decl.name
	if len(fn.GetOptions()) > 0 {
		return sqlExpr{}, substraitUnsupported("options for %s", what)
	}
	if len(fn.GetArgs()) > 0 { //nolint:staticcheck // must not be ignored
		return sqlExpr{}, substraitUnsupported("deprecated args field for %s", what)
	}
	if len(fn.GetSorts()) > 0 {
		return sqlExpr{}, substraitUnsupported("sorts for %s", what)
	}
	switch fn.GetPhase() {
	case substraitpb.AggregationPhase_AGGREGATION_PHASE_INITIAL_TO_RESULT,
		substraitpb.AggregationPhase_AGGREGATION_PHASE_UNSPECIFIED:
	default:
		return sqlExpr{}, substraitUnsupported("aggregation phase %s for %s", fn.GetPhase(), what)
	}
	if fn.GetOutputType().GetKind() == nil {
		return sqlExpr{}, substraitInvalid("%s has no output type", what)
	}
	if err := checkSupportedType(fn.GetOutputType()); err != nil {
		return sqlExpr{}, err
	}
	var distinct bool
	switch fn.GetInvocation() {
	case substraitpb.AggregateFunction_AGGREGATION_INVOCATION_UNSPECIFIED,
		substraitpb.AggregateFunction_AGGREGATION_INVOCATION_ALL:
	case substraitpb.AggregateFunction_AGGREGATION_INVOCATION_DISTINCT:
		distinct = true
	default:
		return sqlExpr{}, substraitUnsupported("aggregation invocation %s for %s", fn.GetInvocation(), what)
	}

	args := make([]sqlExpr, len(fn.GetArguments()))
	for i, arg := range fn.GetArguments() {
		value := arg.GetValue()
		if value == nil {
			return sqlExpr{}, substraitUnsupported("non-value arguments for %s", what)
		}
		var err error
		if args[i], err = t.exprToSQL(value, input); err != nil {
			return sqlExpr{}, err
		}
	}
	var filter string
	if m.GetFilter() != nil {
		cond, err := t.exprToSQL(m.GetFilter(), input)
		if err != nil {
			return sqlExpr{}, err
		}
		if err := checkBoolean("measure filter", []sqlExpr{cond}); err != nil {
			return sqlExpr{}, err
		}
		filter = cond.sql
	}

	sql, err := aggregateFunctionToSQL(decl, what, args, distinct, filter)
	if err != nil {
		return sqlExpr{}, err
	}
	return sqlExpr{sql: sql, typ: fn.GetOutputType()}, nil
}

// aggregateFunctionToSQL writes the call of a supported aggregate function.
func aggregateFunctionToSQL(decl extensionFunction, what string, args []sqlExpr, distinct bool, filter string) (string, error) {
	// call writes fn over the single argument, applying the filter and
	// DISTINCT
	call := func(fn string) (string, error) {
		if len(args) != 1 {
			return "", substraitInvalid("%s expects 1 argument, got %d", what, len(args))
		}
		// DISTINCT compares values, which must be compared the way
		// Substrait does
		if distinct && !isComparableType(args[0].typ) {
			return "", substraitUnsupported("distinct %s of type %T", what, args[0].typ.GetKind())
		}
		arg := args[0].sql
		if filter != "" {
			arg = "CASE WHEN " + filter + " THEN " + arg + " END"
		}
		if distinct {
			arg = "DISTINCT " + arg
		}
		return fn + "(" + arg + ")", nil
	}
	argIs := func(kinds ...func(*substraitpb.Type) bool) error {
		if len(args) != 1 {
			return substraitInvalid("%s expects 1 argument, got %d", what, len(args))
		}
		for _, kind := range kinds {
			if kind(args[0].typ) {
				return nil
			}
		}
		return substraitUnsupported("%s of type %T", what, args[0].typ.GetKind())
	}

	switch {
	case decl.urn == urnFunctionsAggregateGeneric && decl.name == "count":
		if len(args) == 0 {
			if distinct {
				return "", substraitInvalid("%s without arguments can't be distinct", what)
			}
			if filter != "" {
				return "COUNT(CASE WHEN " + filter + " THEN 1 END)", nil
			}
			return "COUNT(*)", nil
		}
		return call("COUNT")

	case (decl.urn == urnFunctionsArithmetic || decl.urn == urnFunctionsDecimal) &&
		(decl.name == "sum" || decl.name == "sum0"):
		if err := argIs(isIntegerType, isFloatType, isDecimalType); err != nil {
			return "", err
		}
		sql, err := call("SUM")
		if err != nil || decl.name == "sum" {
			return sql, err
		}
		// sum0 is 0 instead of NULL when there are no values
		return "COALESCE(" + sql + ", 0)", nil

	case decl.urn == urnFunctionsArithmetic && decl.name == "avg":
		// MySQL's AVG of integers and decimals has a larger scale than
		// Substrait's, so only floating point averages are the same
		if err := argIs(isFloatType); err != nil {
			return "", err
		}
		sql, err := call("AVG")
		if err != nil || args[0].typ.GetFp32() == nil {
			return sql, err
		}
		// MySQL averages FLOATs as doubles, while Substrait's average of fp32
		// is an fp32
		return "CAST(" + sql + " AS FLOAT)", nil

	case (decl.urn == urnFunctionsArithmetic || decl.urn == urnFunctionsDecimal || decl.urn == urnFunctionsDatetime) &&
		(decl.name == "min" || decl.name == "max"):
		if err := argIs(isIntegerType, isFloatType, isDecimalType, isDatetimeType); err != nil {
			return "", err
		}
		return call(strings.ToUpper(decl.name))

	case decl.urn == urnFunctionsBoolean && (decl.name == "bool_and" || decl.name == "bool_or"):
		// Booleans are 0 or 1, so all are true if the smallest is, and one is
		// if the largest is
		if err := argIs(func(t *substraitpb.Type) bool { return t.GetBool() != nil }); err != nil {
			return "", err
		}
		if decl.name == "bool_and" {
			return call("MIN")
		}
		return call("MAX")
	}
	return "", substraitUnsupported("aggregate function %s from %s", decl.name, decl.urn)
}

func isIntegerType(t *substraitpb.Type) bool {
	return t.GetI8() != nil || t.GetI16() != nil || t.GetI32() != nil || t.GetI64() != nil
}

func isFloatType(t *substraitpb.Type) bool {
	return t.GetFp32() != nil || t.GetFp64() != nil
}

func isDecimalType(t *substraitpb.Type) bool {
	return t.GetDecimal() != nil
}

func isDatetimeType(t *substraitpb.Type) bool {
	return t.GetDate() != nil || t.GetPrecisionTimestamp() != nil || t.GetPrecisionTimestampTz() != nil
}
