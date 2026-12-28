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
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	substraitpb "github.com/substrait-io/substrait-protobuf/go/substraitpb"
	"google.golang.org/protobuf/proto"
)

// Errors returned by the Substrait translator. errSubstraitUnsupported marks
// valid plans that use features the translator does not handle yet;
// errSubstraitInvalid marks malformed plans.
var (
	errSubstraitUnsupported = errors.New("unsupported Substrait feature")
	errSubstraitInvalid     = errors.New("invalid Substrait plan")
)

func substraitUnsupported(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errSubstraitUnsupported, fmt.Sprintf(format, args...))
}

func substraitInvalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errSubstraitInvalid, fmt.Sprintf(format, args...))
}

// substraitToSQL decodes a serialized Substrait plan and translates it into a
// MySQL query.
func substraitToSQL(serialized []byte) (string, error) {
	var plan substraitpb.Plan
	if err := proto.Unmarshal(serialized, &plan); err != nil {
		return "", substraitInvalid("failed to decode plan: %s", err)
	}
	return planToSQL(&plan)
}

// sqlExpr is a translated expression along with its Substrait type.
type sqlExpr struct {
	sql string
	typ *substraitpb.Type
	// column is the unquoted name of the column, for expressions that are a
	// column of a table or subquery
	column string
	// integerLiteral marks literals MySQL would read as column positions in
	// ORDER BY and GROUP BY, including through references to projected
	// literals.
	integerLiteral bool
	// qualified is the expression with its column references qualified. It's
	// set for projected expressions that aren't a column.
	qualified string
}

// selectQuery is the SQL form of a relation: a SELECT from a table or a
// subquery, whose output columns and filter predicates are expressions over
// the columns of what it reads. The table name is stored unquoted; toSQL
// quotes it.
type selectQuery struct {
	table []string
	// from, if set, is a subquery read instead of table. Its columns are
	// named by subqueryColumn.
	from    *selectQuery
	columns []sqlExpr
	// hidden are extra columns selected after columns, holding the keys of
	// orderBy when q is read as a subquery
	hidden []string
	where  []string
	// groupBy holds the GROUP BY keys. aggregated is set once the columns
	// are aggregates and grouping keys, even without a GROUP BY, so that
	// filters, sorts and projections are applied to a subquery.
	groupBy    []string
	aggregated bool
	orderBy    []sortKey
	// offset is the number of rows to skip, and limit the number of rows to
	// return, or noLimit
	offset int64
	limit  int64
}

// sortKey is an ORDER BY key. Column references in expr are qualified, since
// ORDER BY would otherwise resolve them to output columns with the same name.
type sortKey struct {
	expr       string
	desc       bool
	nullsFirst bool
}

const noLimit = -1

// maxLimit is the largest row count MySQL accepts, used to skip rows without
// limiting the rest.
const maxLimit = "18446744073709551615"

func newSelectQuery(table []string, columns []sqlExpr) *selectQuery {
	return &selectQuery{table: table, columns: columns, limit: noLimit}
}

// limited reports whether q has a LIMIT or OFFSET, which is applied after its
// WHERE clause.
func (q *selectQuery) limited() bool {
	return q.offset > 0 || q.limit != noLimit
}

// subqueryColumn names a subquery's i-th output column. Generated names
// keep the columns unique, as MySQL requires for subqueries, even if emit
// repeats a column.
func subqueryColumn(i int) string {
	return "c" + strconv.Itoa(i)
}

// wrap returns a query that reads q as a subquery, so that filters and
// limits can be applied after q's. MySQL doesn't keep a subquery's order, so
// q's sort keys are added to the subquery as hidden columns, and the new
// query is sorted by them.
func (q *selectQuery) wrap() *selectQuery {
	w := &selectQuery{from: q, limit: noLimit}
	w.columns = make([]sqlExpr, len(q.columns))
	for i, col := range q.columns {
		name := subqueryColumn(i)
		w.columns[i] = sqlExpr{sql: quoteIdentifier(name), typ: col.typ, column: name}
	}
	for i, key := range q.orderBy {
		q.hidden = append(q.hidden, key.expr)
		key.expr = w.qualifier() + "." + quoteIdentifier(subqueryColumn(len(q.columns)+i))
		w.orderBy = append(w.orderBy, key)
	}
	return w
}

// qualifier returns the quoted name of what q reads, for qualifying its
// columns.
func (q *selectQuery) qualifier() string {
	if q.from != nil {
		return "`sub`"
	}
	quoted := make([]string, len(q.table))
	for i, part := range q.table {
		quoted[i] = quoteIdentifier(part)
	}
	return strings.Join(quoted, ".")
}

// qualifiedColumns returns q's columns with column references qualified.
func (q *selectQuery) qualifiedColumns() []sqlExpr {
	columns := make([]sqlExpr, len(q.columns))
	for i, col := range q.columns {
		columns[i] = col
		if col.column != "" {
			columns[i].sql = q.qualifier() + "." + quoteIdentifier(col.column)
		} else if col.qualified != "" {
			columns[i].sql = col.qualified
		}
	}
	return columns
}

// toSQL renders q, aliasing each output column to the corresponding name.
func (q *selectQuery) toSQL(names []string) string {
	var sb strings.Builder
	sb.WriteString("SELECT ")
	for i, col := range q.columns {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(col.sql)
		sb.WriteString(" AS ")
		sb.WriteString(quoteIdentifier(names[i]))
	}
	for i, expr := range q.hidden {
		sb.WriteString(", ")
		sb.WriteString(expr)
		sb.WriteString(" AS ")
		sb.WriteString(quoteIdentifier(subqueryColumn(len(q.columns) + i)))
	}
	sb.WriteString(" FROM ")
	if q.from != nil {
		names := make([]string, len(q.from.columns))
		for i := range names {
			names[i] = subqueryColumn(i)
		}
		sb.WriteString("(")
		sb.WriteString(q.from.toSQL(names))
		sb.WriteString(") AS `sub`")
	} else {
		sb.WriteString(q.qualifier())
	}
	if len(q.where) > 0 {
		sb.WriteString(" WHERE ")
		sb.WriteString(strings.Join(q.where, " AND "))
	}
	if len(q.groupBy) > 0 {
		sb.WriteString(" GROUP BY ")
		sb.WriteString(strings.Join(q.groupBy, ", "))
	}
	if len(q.orderBy) > 0 {
		sb.WriteString(" ORDER BY ")
		for i, key := range q.orderBy {
			if i > 0 {
				sb.WriteString(", ")
			}
			// MySQL sorts NULLs first in ascending order and last in
			// descending order. Otherwise, sort by whether the key is NULL
			// first.
			if key.nullsFirst == key.desc {
				sb.WriteString(isNullToSQL(key.expr))
				if key.desc {
					sb.WriteString(" DESC, ")
				} else {
					sb.WriteString(" ASC, ")
				}
			}
			sb.WriteString(key.expr)
			if key.desc {
				sb.WriteString(" DESC")
			} else {
				sb.WriteString(" ASC")
			}
		}
	}
	if q.limited() {
		sb.WriteString(" LIMIT ")
		if q.limit == noLimit {
			// MySQL has no OFFSET without LIMIT
			sb.WriteString(maxLimit)
		} else {
			sb.WriteString(strconv.FormatInt(q.limit, 10))
		}
		if q.offset > 0 {
			sb.WriteString(" OFFSET ")
			sb.WriteString(strconv.FormatInt(q.offset, 10))
		}
	}
	return sb.String()
}

// substraitTranslator holds plan-level state needed while translating
// relations, such as the declared extension functions.
type substraitTranslator struct {
	functions map[uint32]extensionFunction
}

type extensionFunction struct {
	urn  string
	name string
}

// planToSQL translates a Substrait plan into a MySQL query. Currently only
// FilterRels, FetchRels, SortRels, ProjectRels and AggregateRels over a
// ReadRel over a NamedTable are supported.
func planToSQL(plan *substraitpb.Plan) (string, error) {
	if len(plan.GetParameterBindings()) > 0 {
		return "", substraitUnsupported("parameter bindings")
	}
	if plan.GetAdvancedExtensions().GetEnhancement() != nil {
		return "", substraitUnsupported("plan advanced extension enhancements")
	}
	switch len(plan.GetRelations()) {
	case 0:
		return "", substraitInvalid("plan has no relations")
	case 1:
	default:
		return "", substraitUnsupported("plans with %d relations (expected exactly 1)", len(plan.GetRelations()))
	}

	var root *substraitpb.RelRoot
	switch r := plan.GetRelations()[0].GetRelType().(type) {
	case *substraitpb.PlanRel_Root:
		root = r.Root
	case *substraitpb.PlanRel_Rel:
		// A bare Rel is meant for references and CTEs, not as the query root
		return "", substraitUnsupported("plans without a RelRoot")
	default:
		// Also covers relation types added in newer Substrait versions, which
		// decode as unknown fields with no relation type set
		return "", substraitUnsupported("plan relation type %T", r)
	}

	t, err := newSubstraitTranslator(plan)
	if err != nil {
		return "", err
	}
	q, err := t.relToQuery(root.GetInput())
	if err != nil {
		return "", err
	}
	// Nested columns aren't supported, so every output field has exactly one name
	if len(root.GetNames()) != len(q.columns) {
		return "", substraitInvalid("root has %d names but relation produces %d columns", len(root.GetNames()), len(q.columns))
	}
	// MySQL compares column names case-insensitively, and duplicate names
	// break queries that wrap this one, such as ExecuteSchema's
	seen := make(map[string]bool, len(root.GetNames()))
	for _, name := range root.GetNames() {
		key := strings.ToLower(name)
		if seen[key] {
			return "", substraitUnsupported("duplicate output column name %q (names are case-insensitive in MySQL)", name)
		}
		seen[key] = true
	}
	return q.toSQL(root.GetNames()), nil
}

func newSubstraitTranslator(plan *substraitpb.Plan) (*substraitTranslator, error) {
	urns := make(map[uint32]string, len(plan.GetExtensionUrns()))
	for _, urn := range plan.GetExtensionUrns() {
		if _, ok := urns[urn.GetExtensionUrnAnchor()]; ok {
			return nil, substraitInvalid("duplicate extension URN anchor %d", urn.GetExtensionUrnAnchor())
		}
		urns[urn.GetExtensionUrnAnchor()] = urn.GetUrn()
	}

	t := &substraitTranslator{functions: map[uint32]extensionFunction{}}
	for _, decl := range plan.GetExtensions() {
		fn := decl.GetExtensionFunction()
		if fn == nil {
			// Extension types and type variations only matter where they are
			// used, and are rejected there
			continue
		}
		urn, ok := urns[fn.GetExtensionUrnReference()]
		if !ok {
			return nil, substraitInvalid("function %q references undeclared extension URN anchor %d", fn.GetName(), fn.GetExtensionUrnReference())
		}
		if _, ok := t.functions[fn.GetFunctionAnchor()]; ok {
			return nil, substraitInvalid("duplicate function anchor %d", fn.GetFunctionAnchor())
		}
		// Names may be compound (e.g. "equal:any_any"). Argument types are
		// checked against the arguments themselves, so the signature isn't
		// needed.
		name, _, _ := strings.Cut(fn.GetName(), ":")
		t.functions[fn.GetFunctionAnchor()] = extensionFunction{urn: urn, name: name}
	}
	return t, nil
}

func (t *substraitTranslator) relToQuery(rel *substraitpb.Rel) (*selectQuery, error) {
	if rel == nil {
		return nil, substraitInvalid("missing relation")
	}
	switch r := rel.GetRelType().(type) {
	case *substraitpb.Rel_Read:
		return t.readRelToQuery(r.Read)
	case *substraitpb.Rel_Filter:
		return t.filterRelToQuery(r.Filter)
	case *substraitpb.Rel_Fetch:
		return t.fetchRelToQuery(r.Fetch)
	case *substraitpb.Rel_Sort:
		return t.sortRelToQuery(r.Sort)
	case *substraitpb.Rel_Project:
		return t.projectRelToQuery(r.Project)
	case *substraitpb.Rel_Aggregate:
		return t.aggregateRelToQuery(r.Aggregate)
	default:
		return nil, substraitUnsupported("relation type %T", rel.GetRelType())
	}
}

func (t *substraitTranslator) readRelToQuery(read *substraitpb.ReadRel) (*selectQuery, error) {
	if read.GetAdvancedExtension().GetEnhancement() != nil {
		return nil, substraitUnsupported("ReadRel advanced extension enhancements")
	}

	namedTable := read.GetNamedTable()
	if namedTable == nil {
		return nil, substraitUnsupported("ReadRel read type %T", read.GetReadType())
	}
	if namedTable.GetAdvancedExtension().GetEnhancement() != nil {
		return nil, substraitUnsupported("NamedTable advanced extension enhancements")
	}
	if err := checkNamedTable(namedTable.GetNames()); err != nil {
		return nil, err
	}

	columns, err := baseSchemaColumns(read.GetBaseSchema())
	if err != nil {
		return nil, err
	}
	q := newSelectQuery(namedTable.GetNames(), columns)

	// Both filters reference the base schema, so they are added before the
	// projection and emit are applied
	if filter := read.GetFilter(); filter != nil {
		if err := t.addFilter(q, filter); err != nil {
			return nil, err
		}
	}
	// A best-effort filter may be applied in full or not at all, since the
	// producer filters the results again. It is only applied if it can be
	// translated exactly, and malformed ones are still rejected.
	if filter := read.GetBestEffortFilter(); filter != nil {
		if err := t.addFilter(q, filter); err != nil && !errors.Is(err, errSubstraitUnsupported) {
			return nil, err
		}
	}
	if err := applyReadProjection(q, read.GetProjection()); err != nil {
		return nil, err
	}
	return q, applyEmit(q, read.GetCommon())
}

// applyReadProjection keeps the base schema columns a ReadRel's projection
// selects, in the order of its items. A projection without a select keeps all
// of them. maintain_singular_struct doesn't matter, since the selected
// columns are always top-level fields of a row.
func applyReadProjection(q *selectQuery, projection *substraitpb.Expression_MaskExpression) error {
	if projection.GetSelect() == nil {
		return nil
	}
	items := projection.GetSelect().GetStructItems()
	if len(items) == 0 {
		return substraitUnsupported("ReadRel projection without columns")
	}
	columns := make([]sqlExpr, len(items))
	for i, item := range items {
		if item.GetChild() != nil {
			return substraitUnsupported("ReadRel projection of nested fields")
		}
		field := item.GetField()
		if field < 0 || int(field) >= len(q.columns) {
			return substraitInvalid("ReadRel projection field %d out of range [0, %d)", field, len(q.columns))
		}
		columns[i] = q.columns[field]
	}
	q.columns = columns
	return nil
}

func (t *substraitTranslator) filterRelToQuery(filter *substraitpb.FilterRel) (*selectQuery, error) {
	if filter.GetAdvancedExtension().GetEnhancement() != nil {
		return nil, substraitUnsupported("FilterRel advanced extension enhancements")
	}
	if filter.GetCondition() == nil {
		return nil, substraitInvalid("FilterRel has no condition")
	}
	// A filter only drops rows, so it can be merged into its input's WHERE
	// clause, unless the input has a LIMIT or aggregates, which have to be
	// applied first
	q, err := t.relToQuery(filter.GetInput())
	if err != nil {
		return nil, err
	}
	if q.limited() || q.aggregated {
		q = q.wrap()
	}
	if err := t.addFilter(q, filter.GetCondition()); err != nil {
		return nil, err
	}
	return q, applyEmit(q, filter.GetCommon())
}

func (t *substraitTranslator) fetchRelToQuery(fetch *substraitpb.FetchRel) (*selectQuery, error) {
	if fetch.GetAdvancedExtension().GetEnhancement() != nil {
		return nil, substraitUnsupported("FetchRel advanced extension enhancements")
	}
	offset, limit, err := fetchBounds(fetch)
	if err != nil {
		return nil, err
	}
	q, err := t.relToQuery(fetch.GetInput())
	if err != nil {
		return nil, err
	}
	if offset > 0 || limit != noLimit {
		// Limits are only combined through a subquery, rather than by
		// computing a combined offset and limit
		if q.limited() {
			q = q.wrap()
		}
		q.offset, q.limit = offset, limit
	}
	return q, applyEmit(q, fetch.GetCommon())
}

func (t *substraitTranslator) projectRelToQuery(project *substraitpb.ProjectRel) (*selectQuery, error) {
	if project.GetAdvancedExtension().GetEnhancement() != nil {
		return nil, substraitUnsupported("ProjectRel advanced extension enhancements")
	}
	if len(project.GetExpressions()) == 0 {
		return nil, substraitInvalid("ProjectRel has no expressions")
	}
	q, err := t.relToQuery(project.GetInput())
	if err != nil {
		return nil, err
	}
	// Expressions over aggregates are computed from a subquery
	if q.aggregated {
		q = q.wrap()
	}
	// Expressions are added to the select list, so filters and sorts above
	// them use them directly. They can't reference each other.
	input, qualified := q.columns, q.qualifiedColumns()
	columns := slices.Clone(input)
	for _, e := range project.GetExpressions() {
		// A column stays as it is, so MySQL reports its original type
		if selection := e.GetSelection(); selection != nil {
			col, err := fieldReferenceColumn(selection, input)
			if err != nil {
				return nil, err
			}
			columns = append(columns, col)
			continue
		}
		col, err := t.exprToSQL(e, input)
		if err != nil {
			return nil, err
		}
		qualifiedCol, err := t.exprToSQL(e, qualified)
		if err != nil {
			return nil, err
		}
		col.qualified = qualifiedCol.sql
		columns = append(columns, col)
	}
	q.columns = columns
	return q, applyEmit(q, project.GetCommon())
}

func (t *substraitTranslator) sortRelToQuery(sort *substraitpb.SortRel) (*selectQuery, error) {
	if sort.GetAdvancedExtension().GetEnhancement() != nil {
		return nil, substraitUnsupported("SortRel advanced extension enhancements")
	}
	if len(sort.GetSorts()) == 0 {
		return nil, substraitInvalid("SortRel has no sort fields")
	}
	q, err := t.relToQuery(sort.GetInput())
	if err != nil {
		return nil, err
	}
	// The sort applies to the rows after the input's LIMIT, and to
	// aggregates through a subquery
	if q.limited() || q.aggregated {
		q = q.wrap()
	}
	input := q.qualifiedColumns()
	var keys []sortKey
	for _, field := range sort.GetSorts() {
		key, ok, err := t.sortFieldToKey(field, input)
		if err != nil {
			return nil, err
		}
		if ok {
			keys = append(keys, key)
		}
	}
	// A previous order is kept for rows the new keys don't order, which is
	// correct whether or not sorts are meant to be stable
	q.orderBy = append(keys, q.orderBy...)
	return q, applyEmit(q, sort.GetCommon())
}

// sortFieldToKey translates a sort field. It returns false for integer
// literals, which MySQL would read as column positions.
func (t *substraitTranslator) sortFieldToKey(field *substraitpb.SortField, input []sqlExpr) (sortKey, bool, error) {
	if field.GetExpr() == nil {
		return sortKey{}, false, substraitInvalid("sort field has no expression")
	}
	var key sortKey
	switch k := field.GetSortKind().(type) {
	case *substraitpb.SortField_Direction:
		switch k.Direction {
		case substraitpb.SortField_SORT_DIRECTION_ASC_NULLS_FIRST:
			key.nullsFirst = true
		case substraitpb.SortField_SORT_DIRECTION_ASC_NULLS_LAST:
		case substraitpb.SortField_SORT_DIRECTION_DESC_NULLS_FIRST:
			key.desc, key.nullsFirst = true, true
		case substraitpb.SortField_SORT_DIRECTION_DESC_NULLS_LAST:
			key.desc = true
		case substraitpb.SortField_SORT_DIRECTION_UNSPECIFIED:
			return sortKey{}, false, substraitInvalid("sort field without a direction")
		default:
			// Includes CLUSTERED, and directions added in newer Substrait
			// versions
			return sortKey{}, false, substraitUnsupported("sort direction %s", k.Direction)
		}
	case *substraitpb.SortField_ComparisonFunctionReference:
		return sortKey{}, false, substraitUnsupported("sorting with comparison functions")
	default:
		// Also covers sort kinds added in newer Substrait versions
		return sortKey{}, false, substraitUnsupported("sort field without a known sort kind")
	}

	expr, err := t.exprToSQL(field.GetExpr(), input)
	if err != nil {
		return sortKey{}, false, err
	}
	if !isComparableType(expr.typ) {
		return sortKey{}, false, substraitUnsupported("sorting by type %T", expr.typ.GetKind())
	}
	if expr.integerLiteral {
		return sortKey{}, false, nil
	}
	key.expr = expr.sql
	return key, true, nil
}

// fetchBounds returns a FetchRel's offset and its count, or noLimit if all
// rows are returned. Only literal offsets and counts are supported, since
// MySQL's LIMIT and OFFSET take constants.
func fetchBounds(fetch *substraitpb.FetchRel) (offset, limit int64, err error) {
	switch o := fetch.GetOffsetMode().(type) {
	case nil:
	case *substraitpb.FetchRel_Offset:
		offset = o.Offset //nolint:staticcheck // still produced, e.g. by substrait-go
		if offset < 0 {
			return 0, 0, substraitInvalid("negative FetchRel offset %d", offset)
		}
	case *substraitpb.FetchRel_OffsetExpr:
		// A NULL offset is treated as 0
		if offset, err = fetchBound("offset", o.OffsetExpr, 0); err != nil {
			return 0, 0, err
		}
	default:
		return 0, 0, substraitUnsupported("FetchRel offset mode %T", o)
	}

	limit = noLimit
	switch c := fetch.GetCountMode().(type) {
	case nil:
	case *substraitpb.FetchRel_Count:
		// -1 means all rows
		limit = c.Count //nolint:staticcheck // still produced, e.g. by substrait-go
		if limit < noLimit {
			return 0, 0, substraitInvalid("negative FetchRel count %d", limit)
		}
	case *substraitpb.FetchRel_CountExpr:
		// A NULL count means all rows
		if limit, err = fetchBound("count", c.CountExpr, noLimit); err != nil {
			return 0, 0, err
		}
	default:
		return 0, 0, substraitUnsupported("FetchRel count mode %T", c)
	}
	return offset, limit, nil
}

// fetchBound evaluates a FetchRel offset or count expression, which must be a
// non-negative integer literal, or a NULL literal, for which it returns
// ifNull.
func fetchBound(name string, e *substraitpb.Expression, ifNull int64) (int64, error) {
	lit := e.GetLiteral()
	if lit == nil {
		return 0, substraitUnsupported("non-literal FetchRel %s", name)
	}
	if lit.GetTypeVariationReference() != 0 {
		return 0, substraitUnsupported("literals with type variations")
	}
	var v int64
	switch l := lit.GetLiteralType().(type) {
	case *substraitpb.Expression_Literal_I8:
		// I8 and I16 literals are stored as int32
		if l.I8 < math.MinInt8 || l.I8 > math.MaxInt8 {
			return 0, substraitInvalid("i8 literal %d out of range", l.I8)
		}
		v = int64(l.I8)
	case *substraitpb.Expression_Literal_I16:
		if l.I16 < math.MinInt16 || l.I16 > math.MaxInt16 {
			return 0, substraitInvalid("i16 literal %d out of range", l.I16)
		}
		v = int64(l.I16)
	case *substraitpb.Expression_Literal_I32:
		v = int64(l.I32)
	case *substraitpb.Expression_Literal_I64:
		v = l.I64
	case *substraitpb.Expression_Literal_Null:
		if l.Null.GetKind() == nil {
			return 0, substraitInvalid("null literal has no type")
		}
		if err := checkSupportedType(l.Null); err != nil {
			return 0, err
		}
		switch l.Null.GetKind().(type) {
		case *substraitpb.Type_I8_, *substraitpb.Type_I16_, *substraitpb.Type_I32_, *substraitpb.Type_I64_:
			return ifNull, nil
		}
		return 0, substraitInvalid("FetchRel %s must be an integer", name)
	case *substraitpb.Expression_Literal_UserDefined_:
		// Possibly an integer type defined in an extension
		return 0, substraitUnsupported("user-defined literals")
	case nil:
		// Also covers literal types added in newer Substrait versions
		return 0, substraitUnsupported("literal without a known type")
	default:
		return 0, substraitInvalid("FetchRel %s must be an integer", name)
	}
	if v < 0 {
		return 0, substraitInvalid("negative FetchRel %s %d", name, v)
	}
	return v, nil
}

// addFilter adds a predicate over q's current output columns to q's WHERE
// clause.
func (t *substraitTranslator) addFilter(q *selectQuery, condition *substraitpb.Expression) error {
	cond, err := t.exprToSQL(condition, q.columns)
	if err != nil {
		return err
	}
	if cond.typ.GetBool() == nil {
		return substraitInvalid("filter condition must be boolean")
	}
	q.where = append(q.where, cond.sql)
	return nil
}

// checkNamedTable validates a NamedTable name. MySQL databases are exposed as
// ADBC catalogs, so a name is either [table] or [database, table].
func checkNamedTable(names []string) error {
	switch len(names) {
	case 0:
		return substraitInvalid("NamedTable has no name")
	case 1, 2:
	default:
		return substraitUnsupported("NamedTable with %d name parts (expected [table] or [database, table])", len(names))
	}
	if slices.Contains(names, "") {
		return substraitInvalid("NamedTable has an empty name part")
	}
	return nil
}

// baseSchemaColumns returns the top-level columns of a ReadRel's base
// schema. Nested columns are not supported, so names and types must line up
// one-to-one: names include the fields of structs nested anywhere, including
// inside lists and maps.
func baseSchemaColumns(schema *substraitpb.NamedStruct) ([]sqlExpr, error) {
	if schema == nil {
		return nil, substraitInvalid("ReadRel has no base_schema")
	}
	names := schema.GetNames()
	types := schema.GetStruct().GetTypes()
	// Checked before the names, which also include the fields of nested
	// types
	for _, t := range types {
		if err := checkSupportedType(t); err != nil {
			return nil, err
		}
	}
	if len(names) != len(types) {
		return nil, substraitInvalid("base_schema has %d names but %d types", len(names), len(types))
	}
	if len(names) == 0 {
		return nil, substraitInvalid("base_schema has no columns")
	}
	columns := make([]sqlExpr, len(names))
	for i, name := range names {
		if name == "" {
			return nil, substraitInvalid("base_schema has an empty column name")
		}
		columns[i] = sqlExpr{sql: quoteIdentifier(name), typ: types[i], column: name}
	}
	return columns, nil
}

// maxTimePrecision is the highest fractional seconds precision MySQL
// supports (microseconds).
const maxTimePrecision = 6

// MySQL's maximum DECIMAL scale
const maxDecimalScale = 30

// checkSupportedType checks that t is one of the supported_types in
// substrait_dialect.yaml.
func checkSupportedType(t *substraitpb.Type) error {
	var variation interface{ GetTypeVariationReference() uint32 }
	precision := int32(-1)
	switch k := t.GetKind().(type) {
	case *substraitpb.Type_Bool:
		variation = k.Bool
	case *substraitpb.Type_I8_:
		variation = k.I8
	case *substraitpb.Type_I16_:
		variation = k.I16
	case *substraitpb.Type_I32_:
		variation = k.I32
	case *substraitpb.Type_I64_:
		variation = k.I64
	case *substraitpb.Type_Fp32:
		variation = k.Fp32
	case *substraitpb.Type_Fp64:
		variation = k.Fp64
	case *substraitpb.Type_Binary_:
		variation = k.Binary
	case *substraitpb.Type_FixedBinary_:
		variation = k.FixedBinary
	case *substraitpb.Type_String_:
		variation = k.String_
	case *substraitpb.Type_Varchar:
		variation = k.Varchar
	case *substraitpb.Type_FixedChar_:
		variation = k.FixedChar
	case *substraitpb.Type_Decimal_:
		variation = k.Decimal
		if k.Decimal.GetScale() > maxDecimalScale {
			return substraitUnsupported("decimals with scale %d (MySQL supports up to %d)", k.Decimal.GetScale(), maxDecimalScale)
		}
	case *substraitpb.Type_Date_:
		variation = k.Date
	case *substraitpb.Type_PrecisionTime_:
		variation, precision = k.PrecisionTime, k.PrecisionTime.GetPrecision()
	case *substraitpb.Type_PrecisionTimestamp_:
		variation, precision = k.PrecisionTimestamp, k.PrecisionTimestamp.GetPrecision()
	case *substraitpb.Type_PrecisionTimestampTz:
		variation, precision = k.PrecisionTimestampTz, k.PrecisionTimestampTz.GetPrecision()
	case nil:
		// Possibly a type added in a newer Substrait version
		return substraitUnsupported("type without a known kind")
	default:
		// Includes nested types, the deprecated timestamp and time types,
		// intervals, UUIDs and user-defined types
		return substraitUnsupported("type %T", k)
	}
	if variation.GetTypeVariationReference() != 0 {
		return substraitUnsupported("type variations")
	}
	if precision > maxTimePrecision {
		return substraitUnsupported("%T with precision %d (MySQL supports up to %d)", t.GetKind(), precision, maxTimePrecision)
	}
	return nil
}

// applyEmit narrows q's output columns according to RelCommon's emit
// mapping, if any.
func applyEmit(q *selectQuery, common *substraitpb.RelCommon) error {
	if common.GetAdvancedExtension().GetEnhancement() != nil {
		return substraitUnsupported("RelCommon advanced extension enhancements")
	}
	emit := common.GetEmit()
	if emit == nil {
		return nil
	}
	mapping := emit.GetOutputMapping()
	if len(mapping) == 0 {
		return substraitInvalid("emit has an empty output_mapping")
	}
	columns := make([]sqlExpr, len(mapping))
	for i, idx := range mapping {
		if idx < 0 || int(idx) >= len(q.columns) {
			return substraitInvalid("emit output_mapping index %d out of range [0, %d)", idx, len(q.columns))
		}
		columns[i] = q.columns[idx]
	}
	q.columns = columns
	return nil
}

const (
	urnFunctionsComparison = "extension:io.substrait:functions_comparison"
	urnFunctionsBoolean    = "extension:io.substrait:functions_boolean"
)

// Types of translated literals and functions. Nullability doesn't matter for
// translation.
var (
	boolType = &substraitpb.Type{Kind: &substraitpb.Type_Bool{Bool: &substraitpb.Type_Boolean{}}}
	i8Type   = &substraitpb.Type{Kind: &substraitpb.Type_I8_{I8: &substraitpb.Type_I8{}}}
	i16Type  = &substraitpb.Type{Kind: &substraitpb.Type_I16_{I16: &substraitpb.Type_I16{}}}
	i32Type  = &substraitpb.Type{Kind: &substraitpb.Type_I32_{I32: &substraitpb.Type_I32{}}}
	i64Type  = &substraitpb.Type{Kind: &substraitpb.Type_I64_{I64: &substraitpb.Type_I64{}}}
	fp32Type = &substraitpb.Type{Kind: &substraitpb.Type_Fp32{Fp32: &substraitpb.Type_FP32{}}}
	fp64Type = &substraitpb.Type{Kind: &substraitpb.Type_Fp64{Fp64: &substraitpb.Type_FP64{}}}
	dateType = &substraitpb.Type{Kind: &substraitpb.Type_Date_{Date: &substraitpb.Type_Date{}}}
)

// exprToSQL translates an expression whose field references point into
// input. The generated SQL is either atomic or parenthesized, so it can be
// embedded in larger expressions as-is.
func (t *substraitTranslator) exprToSQL(e *substraitpb.Expression, input []sqlExpr) (sqlExpr, error) {
	switch e := e.GetRexType().(type) {
	case *substraitpb.Expression_Selection:
		return fieldReferenceToSQL(e.Selection, input)
	case *substraitpb.Expression_Literal_:
		return literalToSQL(e.Literal)
	case *substraitpb.Expression_ScalarFunction_:
		return t.scalarFunctionToSQL(e.ScalarFunction, input)
	case *substraitpb.Expression_SingularOrList_:
		return t.singularOrListToSQL(e.SingularOrList, input)
	case *substraitpb.Expression_MultiOrList_:
		return t.multiOrListToSQL(e.MultiOrList, input)
	case *substraitpb.Expression_IfThen_:
		return t.ifThenToSQL(e.IfThen, input)
	case *substraitpb.Expression_SwitchExpression_:
		return t.switchToSQL(e.SwitchExpression, input)
	case nil:
		// Also covers expression types added in newer Substrait versions
		return sqlExpr{}, substraitUnsupported("expression without a known type")
	default:
		return sqlExpr{}, substraitUnsupported("expression type %T", e)
	}
}

// fieldReferenceToSQL translates a field reference used in an expression.
// Boolean columns are usually TINYINT(1) columns, which can hold other values
// than 0 and 1, and are compared as booleans.
func fieldReferenceToSQL(ref *substraitpb.Expression_FieldReference, input []sqlExpr) (sqlExpr, error) {
	col, err := fieldReferenceColumn(ref, input)
	if err != nil {
		return sqlExpr{}, err
	}
	if col.column != "" && col.typ.GetBool() != nil {
		return sqlExpr{sql: "(" + col.sql + " <> 0)", typ: col.typ}, nil
	}
	return col, nil
}

// fieldReferenceColumn returns the column a field reference points to.
func fieldReferenceColumn(ref *substraitpb.Expression_FieldReference, input []sqlExpr) (sqlExpr, error) {
	if ref.GetRootReference() == nil {
		return sqlExpr{}, substraitUnsupported("field references other than root references")
	}
	field := ref.GetDirectReference().GetStructField()
	if field == nil {
		return sqlExpr{}, substraitUnsupported("field references other than direct struct field references")
	}
	if field.GetChild() != nil {
		return sqlExpr{}, substraitUnsupported("nested field references")
	}
	idx := field.GetField()
	if idx < 0 || int(idx) >= len(input) {
		return sqlExpr{}, substraitInvalid("field reference %d out of range [0, %d)", idx, len(input))
	}
	return input[idx], nil
}

// MySQL's supported DATE range, as days since the Unix epoch
var (
	minDateLiteral = int32(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400)
	maxDateLiteral = int32(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC).Unix() / 86400)
)

func literalToSQL(lit *substraitpb.Expression_Literal) (sqlExpr, error) {
	if lit.GetTypeVariationReference() != 0 {
		return sqlExpr{}, substraitUnsupported("literals with type variations")
	}
	switch l := lit.GetLiteralType().(type) {
	case *substraitpb.Expression_Literal_Boolean:
		if l.Boolean {
			return sqlExpr{sql: "TRUE", typ: boolType}, nil
		}
		return sqlExpr{sql: "FALSE", typ: boolType}, nil
	case *substraitpb.Expression_Literal_I8:
		// I8 and I16 literals are stored as int32
		if l.I8 < math.MinInt8 || l.I8 > math.MaxInt8 {
			return sqlExpr{}, substraitInvalid("i8 literal %d out of range", l.I8)
		}
		return sqlExpr{sql: intLiteralToSQL(int64(l.I8)), typ: i8Type, integerLiteral: true}, nil
	case *substraitpb.Expression_Literal_I16:
		if l.I16 < math.MinInt16 || l.I16 > math.MaxInt16 {
			return sqlExpr{}, substraitInvalid("i16 literal %d out of range", l.I16)
		}
		return sqlExpr{sql: intLiteralToSQL(int64(l.I16)), typ: i16Type, integerLiteral: true}, nil
	case *substraitpb.Expression_Literal_I32:
		return sqlExpr{sql: intLiteralToSQL(int64(l.I32)), typ: i32Type, integerLiteral: true}, nil
	case *substraitpb.Expression_Literal_I64:
		return sqlExpr{sql: intLiteralToSQL(l.I64), typ: i64Type, integerLiteral: true}, nil
	case *substraitpb.Expression_Literal_Fp32:
		s, err := floatLiteralToSQL(float64(l.Fp32))
		return sqlExpr{sql: s, typ: fp32Type}, err
	case *substraitpb.Expression_Literal_Fp64:
		s, err := floatLiteralToSQL(l.Fp64)
		return sqlExpr{sql: s, typ: fp64Type}, err
	case *substraitpb.Expression_Literal_Decimal_:
		sql, err := decimalLiteralToSQL(l.Decimal)
		if err != nil {
			return sqlExpr{}, err
		}
		typ := &substraitpb.Type{Kind: &substraitpb.Type_Decimal_{Decimal: &substraitpb.Type_Decimal{
			Precision: l.Decimal.GetPrecision(),
			Scale:     l.Decimal.GetScale(),
		}}}
		// Without a scale, the literal is written as an integer
		return sqlExpr{sql: sql, typ: typ, integerLiteral: l.Decimal.GetScale() == 0}, nil
	case *substraitpb.Expression_Literal_Date:
		if l.Date < minDateLiteral || l.Date > maxDateLiteral {
			return sqlExpr{}, substraitUnsupported("date literals outside MySQL's range 1000-01-01 to 9999-12-31")
		}
		date := time.Unix(int64(l.Date)*86400, 0).UTC().Format(time.DateOnly)
		return sqlExpr{sql: "DATE '" + date + "'", typ: dateType}, nil
	case *substraitpb.Expression_Literal_Null:
		if l.Null.GetKind() == nil {
			return sqlExpr{}, substraitInvalid("null literal has no type")
		}
		if err := checkSupportedType(l.Null); err != nil {
			return sqlExpr{}, err
		}
		return sqlExpr{sql: "NULL", typ: l.Null}, nil
	case nil:
		// Also covers literal types added in newer Substrait versions
		return sqlExpr{}, substraitUnsupported("literal without a known type")
	default:
		return sqlExpr{}, substraitUnsupported("literal type %T", l)
	}
}

// intLiteralToSQL parenthesizes negative values, so that a minus sign can't
// combine with a preceding operator.
func intLiteralToSQL(v int64) string {
	s := strconv.FormatInt(v, 10)
	if v < 0 {
		return "(" + s + ")"
	}
	return s
}

// floatLiteralToSQL renders a floating point literal in exponent notation,
// so MySQL treats it as a DOUBLE rather than an exact DECIMAL. FP32 values are
// widened first, so they compare equal to the same value in a FLOAT column.
func floatLiteralToSQL(v float64) (string, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "", substraitUnsupported("non-finite floating point literals")
	}
	s := strconv.FormatFloat(v, 'e', -1, 64)
	if math.Signbit(v) {
		return "(" + s + ")", nil
	}
	return s, nil
}

// decimalLiteralToSQL renders a decimal literal as an exact value, which
// MySQL parses as a DECIMAL.
func decimalLiteralToSQL(lit *substraitpb.Expression_Literal_Decimal) (string, error) {
	value := lit.GetValue()
	if len(value) != 16 {
		return "", substraitInvalid("decimal literal must have 16 bytes, got %d", len(value))
	}
	precision, scale := lit.GetPrecision(), lit.GetScale()
	if precision < 1 || precision > 38 || scale < 0 || scale > precision {
		return "", substraitInvalid("invalid decimal literal precision %d and scale %d", precision, scale)
	}
	if scale > maxDecimalScale {
		return "", substraitUnsupported("decimal literals with scale over %d", maxDecimalScale)
	}

	// The value is a little-endian two's complement integer
	bigEndian := make([]byte, len(value))
	for i, b := range value {
		bigEndian[len(value)-1-i] = b
	}
	unscaled := new(big.Int).SetBytes(bigEndian)
	if bigEndian[0]&0x80 != 0 {
		unscaled.Sub(unscaled, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	digits := new(big.Int).Abs(unscaled).String()
	if len(digits) > int(precision) {
		return "", substraitInvalid("decimal literal does not fit precision %d", precision)
	}

	if scale > 0 {
		if len(digits) <= int(scale) {
			digits = strings.Repeat("0", int(scale)-len(digits)+1) + digits
		}
		digits = digits[:len(digits)-int(scale)] + "." + digits[len(digits)-int(scale):]
	}
	if unscaled.Sign() < 0 {
		return "(-" + digits + ")", nil
	}
	return digits, nil
}

// checkComparable checks that comparison operands have the same type, and
// that it is one MySQL compares the way Substrait does. what names the
// comparison in errors, such as "function equal".
func checkComparable(what string, args []sqlExpr) error {
	// Mismatched types make the plan invalid, whether or not the types are
	// supported
	for _, arg := range args[1:] {
		if !sameType(arg.typ, args[0].typ) {
			return substraitInvalid("%s compares values of different types", what)
		}
	}
	if !isComparableType(args[0].typ) {
		return substraitUnsupported("comparisons of type %T (%s)", args[0].typ.GetKind(), what)
	}
	return nil
}

// isComparableType reports whether MySQL compares and sorts values of type t
// the way Substrait does.
func isComparableType(t *substraitpb.Type) bool {
	switch t.GetKind().(type) {
	case *substraitpb.Type_Bool,
		*substraitpb.Type_I8_, *substraitpb.Type_I16_, *substraitpb.Type_I32_, *substraitpb.Type_I64_,
		*substraitpb.Type_Fp32, *substraitpb.Type_Fp64,
		*substraitpb.Type_Decimal_, *substraitpb.Type_Date_,
		*substraitpb.Type_PrecisionTimestamp_, *substraitpb.Type_PrecisionTimestampTz:
		return true
	}
	return false
}

// sameType reports whether a and b are the same type, including type
// parameters but ignoring nullability.
func sameType(a, b *substraitpb.Type) bool {
	if fmt.Sprintf("%T", a.GetKind()) != fmt.Sprintf("%T", b.GetKind()) {
		return false
	}
	switch {
	case a.GetDecimal() != nil:
		return a.GetDecimal().GetPrecision() == b.GetDecimal().GetPrecision() &&
			a.GetDecimal().GetScale() == b.GetDecimal().GetScale()
	case a.GetPrecisionTimestamp() != nil:
		return a.GetPrecisionTimestamp().GetPrecision() == b.GetPrecisionTimestamp().GetPrecision()
	case a.GetPrecisionTimestampTz() != nil:
		return a.GetPrecisionTimestampTz().GetPrecision() == b.GetPrecisionTimestampTz().GetPrecision()
	}
	return true
}

// checkBoolean checks that args are booleans. what names the expression in
// errors, such as "function and".
func checkBoolean(what string, args []sqlExpr) error {
	for _, arg := range args {
		if arg.typ.GetBool() == nil {
			return substraitInvalid("%s expects boolean arguments", what)
		}
	}
	return nil
}

var binaryComparisonOperators = map[string]string{
	"equal":                "=",
	"not_equal":            "<>",
	"lt":                   "<",
	"lte":                  "<=",
	"gt":                   ">",
	"gte":                  ">=",
	"is_not_distinct_from": "<=>",
}

var booleanTests = map[string]string{
	"is_true":      "IS TRUE",
	"is_not_true":  "IS NOT TRUE",
	"is_false":     "IS FALSE",
	"is_not_false": "IS NOT FALSE",
}

func (t *substraitTranslator) scalarFunctionToSQL(fn *substraitpb.Expression_ScalarFunction, input []sqlExpr) (sqlExpr, error) {
	decl, ok := t.functions[fn.GetFunctionReference()]
	if !ok {
		return sqlExpr{}, substraitInvalid("undeclared function anchor %d", fn.GetFunctionReference())
	}
	if len(fn.GetOptions()) > 0 {
		return sqlExpr{}, substraitUnsupported("options for function %s", decl.name)
	}
	if fn.GetOutputType().GetKind() == nil {
		return sqlExpr{}, substraitInvalid("function %s has no output type", decl.name)
	}
	if len(fn.GetArgs()) > 0 { //nolint:staticcheck // must not be ignored
		// Superseded by arguments, which would otherwise look empty
		return sqlExpr{}, substraitUnsupported("deprecated args field for function %s", decl.name)
	}

	args := make([]sqlExpr, len(fn.GetArguments()))
	for i, arg := range fn.GetArguments() {
		value := arg.GetValue()
		if value == nil {
			return sqlExpr{}, substraitUnsupported("non-value arguments for function %s", decl.name)
		}
		var err error
		if args[i], err = t.exprToSQL(value, input); err != nil {
			return sqlExpr{}, err
		}
	}

	sql, err := functionToSQL(decl, args)
	if err != nil {
		return sqlExpr{}, err
	}
	// Every supported function returns a boolean
	if fn.GetOutputType().GetBool() == nil {
		return sqlExpr{}, substraitInvalid("function %s must return a boolean", decl.name)
	}
	if err := checkSupportedType(fn.GetOutputType()); err != nil {
		return sqlExpr{}, err
	}
	return sqlExpr{sql: sql, typ: fn.GetOutputType()}, nil
}

// exprsToSQL translates a list of expressions.
func (t *substraitTranslator) exprsToSQL(exprs []*substraitpb.Expression, input []sqlExpr) ([]sqlExpr, error) {
	out := make([]sqlExpr, len(exprs))
	for i, e := range exprs {
		var err error
		if out[i], err = t.exprToSQL(e, input); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// singularOrListToSQL translates value = option1 OR value = option2 OR ...
// into IN, which has the same result, including for NULLs.
func (t *substraitTranslator) singularOrListToSQL(list *substraitpb.Expression_SingularOrList, input []sqlExpr) (sqlExpr, error) {
	if list.GetValue() == nil {
		return sqlExpr{}, substraitInvalid("IN list without a value")
	}
	value, err := t.exprToSQL(list.GetValue(), input)
	if err != nil {
		return sqlExpr{}, err
	}
	options, err := t.exprsToSQL(list.GetOptions(), input)
	if err != nil {
		return sqlExpr{}, err
	}
	if err := checkComparable("IN list", append([]sqlExpr{value}, options...)); err != nil {
		return sqlExpr{}, err
	}
	if len(options) == 0 {
		// An empty OR, which MySQL can't write as IN ()
		return sqlExpr{sql: "FALSE", typ: boolType}, nil
	}
	parts := make([]string, len(options))
	for i, option := range options {
		parts[i] = option.sql
	}
	return sqlExpr{
		sql: "(" + value.sql + " IN (" + strings.Join(parts, ", ") + "))",
		typ: boolType,
	}, nil
}

// multiOrListToSQL translates a multi-value IN list into a row constructor
// IN list. MySQL compares rows field by field, combining the results with
// AND, as Substrait does.
func (t *substraitTranslator) multiOrListToSQL(list *substraitpb.Expression_MultiOrList, input []sqlExpr) (sqlExpr, error) {
	if len(list.GetValue()) == 0 {
		return sqlExpr{}, substraitInvalid("multi-value IN list without values")
	}
	values, err := t.exprsToSQL(list.GetValue(), input)
	if err != nil {
		return sqlExpr{}, err
	}
	// columns[j] holds the j-th value followed by the j-th field of each
	// option, which must all have the same type
	columns := make([][]sqlExpr, len(values))
	for j, value := range values {
		columns[j] = []sqlExpr{value}
	}
	records := make([]string, len(list.GetOptions()))
	for i, record := range list.GetOptions() {
		if len(record.GetFields()) != len(values) {
			return sqlExpr{}, substraitInvalid("multi-value IN list option %d has %d fields, expected %d", i, len(record.GetFields()), len(values))
		}
		fields, err := t.exprsToSQL(record.GetFields(), input)
		if err != nil {
			return sqlExpr{}, err
		}
		parts := make([]string, len(fields))
		for j, field := range fields {
			columns[j] = append(columns[j], field)
			parts[j] = field.sql
		}
		records[i] = rowToSQL(parts)
	}
	for _, column := range columns {
		if err := checkComparable("IN list", column); err != nil {
			return sqlExpr{}, err
		}
	}
	if len(records) == 0 {
		return sqlExpr{sql: "FALSE", typ: boolType}, nil
	}
	parts := make([]string, len(values))
	for i, value := range values {
		parts[i] = value.sql
	}
	return sqlExpr{
		sql: "(" + rowToSQL(parts) + " IN (" + strings.Join(records, ", ") + "))",
		typ: boolType,
	}, nil
}

// ifThenToSQL translates an if expression into a searched CASE. Like
// Substrait, CASE takes the first branch whose condition is TRUE, skipping
// FALSE and NULL ones.
func (t *substraitTranslator) ifThenToSQL(ifThen *substraitpb.Expression_IfThen, input []sqlExpr) (sqlExpr, error) {
	if len(ifThen.GetIfs()) == 0 {
		return sqlExpr{}, substraitInvalid("if expression without if clauses")
	}
	var sb strings.Builder
	sb.WriteString("(CASE")
	results := make([]sqlExpr, 0, len(ifThen.GetIfs())+1)
	for _, clause := range ifThen.GetIfs() {
		if clause.GetIf() == nil || clause.GetThen() == nil {
			return sqlExpr{}, substraitInvalid("if clause without a condition or result")
		}
		cond, err := t.exprToSQL(clause.GetIf(), input)
		if err != nil {
			return sqlExpr{}, err
		}
		if err := checkBoolean("if condition", []sqlExpr{cond}); err != nil {
			return sqlExpr{}, err
		}
		then, err := t.exprToSQL(clause.GetThen(), input)
		if err != nil {
			return sqlExpr{}, err
		}
		results = append(results, then)
		sb.WriteString(" WHEN " + cond.sql + " THEN " + then.sql)
	}
	return t.finishCase(&sb, "if expression", results, ifThen.GetElse(), input)
}

// switchToSQL translates a switch expression into a simple CASE, which
// compares the match value with each literal using =. A NULL match value or
// literal never matches.
func (t *substraitTranslator) switchToSQL(sw *substraitpb.Expression_SwitchExpression, input []sqlExpr) (sqlExpr, error) {
	if sw.GetMatch() == nil {
		return sqlExpr{}, substraitInvalid("switch expression without a match value")
	}
	if len(sw.GetIfs()) == 0 {
		return sqlExpr{}, substraitInvalid("switch expression without cases")
	}
	match, err := t.exprToSQL(sw.GetMatch(), input)
	if err != nil {
		return sqlExpr{}, err
	}
	var sb strings.Builder
	sb.WriteString("(CASE " + match.sql)
	values := []sqlExpr{match}
	results := make([]sqlExpr, 0, len(sw.GetIfs())+1)
	for _, clause := range sw.GetIfs() {
		if clause.GetIf() == nil || clause.GetThen() == nil {
			return sqlExpr{}, substraitInvalid("switch case without a value or result")
		}
		value, err := literalToSQL(clause.GetIf())
		if err != nil {
			return sqlExpr{}, err
		}
		values = append(values, value)
		then, err := t.exprToSQL(clause.GetThen(), input)
		if err != nil {
			return sqlExpr{}, err
		}
		results = append(results, then)
		sb.WriteString(" WHEN " + value.sql + " THEN " + then.sql)
	}
	// The cases are compared with the match value, like an IN list
	if err := checkComparable("switch expression", values); err != nil {
		return sqlExpr{}, err
	}
	return t.finishCase(&sb, "switch expression", results, sw.GetElse(), input)
}

// finishCase adds the ELSE branch, if any, to a CASE expression, and checks
// that all its results have the same type. Without an ELSE branch, CASE
// returns NULL when no branch is taken.
func (t *substraitTranslator) finishCase(sb *strings.Builder, what string, results []sqlExpr, elseExpr *substraitpb.Expression, input []sqlExpr) (sqlExpr, error) {
	if elseExpr != nil {
		e, err := t.exprToSQL(elseExpr, input)
		if err != nil {
			return sqlExpr{}, err
		}
		results = append(results, e)
		sb.WriteString(" ELSE " + e.sql)
	}
	sb.WriteString(" END)")
	for _, result := range results[1:] {
		if !sameType(result.typ, results[0].typ) {
			return sqlExpr{}, substraitInvalid("%s has results of different types", what)
		}
	}
	return sqlExpr{sql: sb.String(), typ: results[0].typ}, nil
}

// rowToSQL writes a row constructor. A single field is written as is, since
// MySQL reads (x) as x anyway.
func rowToSQL(fields []string) string {
	if len(fields) == 1 {
		return fields[0]
	}
	return "ROW(" + strings.Join(fields, ", ") + ")"
}

// isNullToSQL tests whether expr is NULL. IS NULL isn't used, since it also
// matches zero dates in NOT NULL DATE and DATETIME columns, and, with
// sql_auto_is_null, the last inserted AUTO_INCREMENT row.
func isNullToSQL(expr string) string {
	return "(" + expr + " <=> NULL)"
}

func functionToSQL(decl extensionFunction, args []sqlExpr) (string, error) {
	arity := func(n int) error {
		if len(args) != n {
			return substraitInvalid("function %s expects %d arguments, got %d", decl.name, n, len(args))
		}
		return nil
	}

	switch decl.urn {
	case urnFunctionsComparison:
		if op, ok := binaryComparisonOperators[decl.name]; ok {
			if err := arity(2); err != nil {
				return "", err
			}
			if err := checkComparable("function "+decl.name, args); err != nil {
				return "", err
			}
			return "(" + args[0].sql + " " + op + " " + args[1].sql + ")", nil
		}
		if test, ok := booleanTests[decl.name]; ok {
			if err := arity(1); err != nil {
				return "", err
			}
			if err := checkBoolean("function "+decl.name, args); err != nil {
				return "", err
			}
			return "(" + args[0].sql + " " + test + ")", nil
		}
		switch decl.name {
		case "is_null":
			if err := arity(1); err != nil {
				return "", err
			}
			return isNullToSQL(args[0].sql), nil
		case "is_not_null":
			if err := arity(1); err != nil {
				return "", err
			}
			return "(NOT " + isNullToSQL(args[0].sql) + ")", nil
		case "is_distinct_from":
			if err := arity(2); err != nil {
				return "", err
			}
			if err := checkComparable("function "+decl.name, args); err != nil {
				return "", err
			}
			return "(NOT (" + args[0].sql + " <=> " + args[1].sql + "))", nil
		case "between":
			if err := arity(3); err != nil {
				return "", err
			}
			if err := checkComparable("function "+decl.name, args); err != nil {
				return "", err
			}
			return "(" + args[0].sql + " BETWEEN " + args[1].sql + " AND " + args[2].sql + ")", nil
		}
	case urnFunctionsBoolean:
		switch decl.name {
		case "and", "or":
			if err := checkBoolean("function "+decl.name, args); err != nil {
				return "", err
			}
			if len(args) == 0 {
				// The identity of each operation
				if decl.name == "and" {
					return "TRUE", nil
				}
				return "FALSE", nil
			}
			parts := make([]string, len(args))
			for i, arg := range args {
				parts[i] = arg.sql
			}
			return "(" + strings.Join(parts, " "+strings.ToUpper(decl.name)+" ") + ")", nil
		case "and_not", "xor":
			if err := arity(2); err != nil {
				return "", err
			}
			if err := checkBoolean("function "+decl.name, args); err != nil {
				return "", err
			}
			if decl.name == "and_not" {
				return "(" + args[0].sql + " AND (NOT " + args[1].sql + "))", nil
			}
			return "(" + args[0].sql + " XOR " + args[1].sql + ")", nil
		case "not":
			if err := arity(1); err != nil {
				return "", err
			}
			if err := checkBoolean("function "+decl.name, args); err != nil {
				return "", err
			}
			return "(NOT " + args[0].sql + ")", nil
		}
	}
	return "", substraitUnsupported("function %s from %s", decl.name, decl.urn)
}
