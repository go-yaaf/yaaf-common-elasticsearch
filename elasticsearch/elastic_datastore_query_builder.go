package elasticsearch

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/elastic/go-elasticsearch/v9/typedapi/types"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types/enums/sortorder"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

// region Query builders -----------------------------------------------------------------------------------------------

// Build the typedAPI sort combinations slice.
func (s *elasticDatastoreQuery) buildSort() []types.SortCombinations {
	total := len(s.ascOrders) + len(s.descOrders)
	if total == 0 {
		return nil
	}
	result := make([]types.SortCombinations, 0, total)
	for _, field := range s.ascOrders {
		so := types.SortOptions{
			SortOptions: map[string]types.FieldSort{
				field: {Order: &sortorder.Asc},
			},
		}
		result = append(result, so)
	}
	for _, field := range s.descOrders {
		so := types.SortOptions{
			SortOptions: map[string]types.FieldSort{
				field: {Order: &sortorder.Desc},
			},
		}
		result = append(result, so)
	}
	return result
}

// Build the typedAPI query object.
func (s *elasticDatastoreQuery) buildQuery() (*types.Query, error) {
	// If there is a single non-nested filter and no range filter, no need for bool wrapper when positive.
	if qf := s.getSingleFilter(); qf != nil && len(s.rangeField) == 0 {
		if _, nested := s.isNestedField(qf); !nested {
			fn, ok := queryTerms[qf.GetOperator()]
			if !ok {
				return nil, fmt.Errorf("unsupported query operator: %s", qf.GetOperator())
			}
			query, inc := fn(qf)
			if query != nil {
				if inc {
					return query, nil
				}
				return &types.Query{Bool: &types.BoolQuery{MustNot: []types.Query{*query}}}, nil
			}
		}
	}

	rootQuery := &types.BoolQuery{
		Filter:  make([]types.Query, 0),
		MustNot: make([]types.Query, 0),
	}

	andQueries := make([]types.Query, 0)
	orQueries := make([]types.Query, 0)
	notQueries := make([]types.Query, 0)

	groups := make(map[string]*types.Query)

	// Initialize match all (AND) conditions
	for _, list := range s.allFilters {
		for _, qf := range list {
			f, inc, added, err := s.processOperator(qf, groups)
			if err != nil {
				return nil, err
			}
			if f == nil || !added {
				continue
			}
			if inc {
				andQueries = append(andQueries, *f)
			} else {
				notQueries = append(notQueries, *f)
			}
		}
	}

	// Initialize match any (OR) conditions — pass nil groups so each OR clause stays independent
	for _, list := range s.anyFilters {
		for _, qf := range list {
			f, inc, _, err := s.processOperator(qf, nil)
			if err != nil {
				return nil, err
			}
			if f == nil {
				continue
			}
			if inc {
				orQueries = append(orQueries, *f)
			} else {
				notQueries = append(notQueries, *f)
			}
		}
	}

	// Add all AND queries to filter
	rootFilters := make([]types.Query, 0, len(andQueries)+2)
	rootFilters = append(rootFilters, andQueries...)

	if len(orQueries) > 0 {
		globalOr := types.Query{Bool: &types.BoolQuery{Should: orQueries}}
		rootFilters = append(rootFilters, globalOr)
	}

	// If range is defined, add it to the filters
	if len(s.rangeField) > 0 {
		rf, err := s.getRangeFilter()
		if err != nil {
			return nil, ElasticError(err)
		}
		rootFilters = append(rootFilters, rf)
	}

	rootQuery.Filter = rootFilters
	rootQuery.MustNot = notQueries
	return &types.Query{Bool: rootQuery}, nil
}

// getSingleFilter returns the filter only if there is exactly one filter in the query.
func (s *elasticDatastoreQuery) getSingleFilter() database.QueryFilter {
	var single database.QueryFilter
	count := 0
	for _, filters := range s.allFilters {
		for _, qf := range filters {
			single = qf
			count++
			if count > 1 {
				return nil
			}
		}
	}
	for _, filters := range s.anyFilters {
		for _, qf := range filters {
			single = qf
			count++
			if count > 1 {
				return nil
			}
		}
	}
	if count == 1 {
		return single
	}
	return nil
}

// processOperator builds a query clause for qf, wrapping dot-separated fields in a NestedQuery.
// For AND groups sharing a nested path, it appends to the existing group and returns added=false
// so the caller does not emit a duplicate nested query clause.
func (s *elasticDatastoreQuery) processOperator(qf database.QueryFilter, groups map[string]*types.Query) (*types.Query, bool, bool, error) {
	fn, ok := queryTerms[qf.GetOperator()]
	if !ok {
		return nil, false, false, fmt.Errorf("unsupported query operator: %s", qf.GetOperator())
	}

	f, inc := fn(qf)
	if f == nil {
		return nil, false, false, nil
	}

	path, nested := s.isNestedField(qf)
	if !nested {
		return f, inc, true, nil
	}

	addToNested := func(q *types.Query) {
		if inc {
			q.Nested.Query.Bool.Must = append(q.Nested.Query.Bool.Must, *f)
		} else {
			q.Nested.Query.Bool.MustNot = append(q.Nested.Query.Bool.MustNot, *f)
		}
	}

	if groups != nil {
		if q, exists := groups[path]; exists {
			addToNested(q)
			return q, true, false, nil
		}
	}

	q := types.NewQuery()
	q.Nested = types.NewNestedQuery()
	q.Nested.Path = path
	q.Nested.Query = types.Query{
		Bool: &types.BoolQuery{
			Must:    make([]types.Query, 0, 1),
			MustNot: make([]types.Query, 0),
		},
	}
	addToNested(q)
	if groups != nil {
		groups[path] = q
	}
	return q, true, true, nil
}

// isNestedField reports whether the field uses dot notation (e.g., "group.field").
func (s *elasticDatastoreQuery) isNestedField(qf database.QueryFilter) (path string, result bool) {
	field := qf.GetField()
	dotIndex := strings.Index(field, ".")
	if dotIndex <= 0 {
		return "", false
	}
	return field[:dotIndex], true
}

// endregion

// region Calculate range filter DSL -----------------------------------------------------------------------------------

func (s *elasticDatastoreQuery) getRangeFilter() (types.Query, error) {
	rangeQuery := make(map[string]types.RangeQuery, 1)
	drq := types.NewDateRangeQuery()

	format := "epoch_millis"
	fromStr := strconv.FormatInt(int64(s.rangeFrom), 10)
	toStr := strconv.FormatInt(int64(s.rangeTo), 10)
	drq.Gte = &fromStr
	drq.Lte = &toStr
	drq.Format = &format

	rangeQuery[s.rangeField] = drq
	if path, nested := s.isNestedField(database.F(s.rangeField)); nested {
		nestedQuery := types.NewNestedQuery()
		nestedQuery.Path = path
		nestedQuery.Query = types.Query{Range: rangeQuery}
		return types.Query{Nested: nestedQuery}, nil
	}
	return types.Query{Range: rangeQuery}, nil
}

// endregion

// region Map of query term builders -----------------------------------------------------------------------------------

var queryTerms = map[database.QueryOperator]func(qf database.QueryFilter) (*types.Query, bool){
	database.Eq: func(qf database.QueryFilter) (*types.Query, bool) {
		values := qf.GetValues()
		if len(values) == 0 {
			return nil, true
		}
		term := map[string]types.TermQuery{
			qf.GetField(): {Value: values[0]},
		}
		return &types.Query{Term: term}, true
	},
	database.Neq: func(qf database.QueryFilter) (*types.Query, bool) {
		values := qf.GetValues()
		if len(values) == 0 {
			return nil, true
		}
		term := map[string]types.TermQuery{
			qf.GetField(): {Value: values[0]},
		}
		return &types.Query{Term: term}, false
	},
	database.Like: func(qf database.QueryFilter) (*types.Query, bool) {
		if len(qf.GetValues()) == 0 {
			return nil, true
		}
		val := qf.GetStringValue(0)
		if !strings.Contains(val, "*") {
			val += "*"
		}
		term := map[string]types.WildcardQuery{
			qf.GetField(): {Value: &val},
		}
		return &types.Query{Wildcard: term}, true
	},
	database.NotLike: func(qf database.QueryFilter) (*types.Query, bool) {
		if len(qf.GetValues()) == 0 {
			return nil, true
		}
		val := qf.GetStringValue(0)
		if !strings.Contains(val, "*") {
			val += "*"
		}
		term := map[string]types.WildcardQuery{
			qf.GetField(): {Value: &val},
		}
		return &types.Query{Wildcard: term}, false
	},
	database.Gt: func(qf database.QueryFilter) (*types.Query, bool) {
		values := qf.GetValues()
		if len(values) == 0 {
			return nil, true
		}
		val, err := anyToFloat64(values[0])
		if err != nil {
			return nil, true
		}
		rqm := map[string]types.RangeQuery{
			qf.GetField(): types.NumberRangeQuery{Gt: &val},
		}
		return &types.Query{Range: rqm}, true
	},
	database.Gte: func(qf database.QueryFilter) (*types.Query, bool) {
		values := qf.GetValues()
		if len(values) == 0 {
			return nil, true
		}
		val, err := anyToFloat64(values[0])
		if err != nil {
			return nil, true
		}
		rqm := map[string]types.RangeQuery{
			qf.GetField(): types.NumberRangeQuery{Gte: &val},
		}
		return &types.Query{Range: rqm}, true
	},
	database.Lt: func(qf database.QueryFilter) (*types.Query, bool) {
		values := qf.GetValues()
		if len(values) == 0 {
			return nil, true
		}
		val, err := anyToFloat64(values[0])
		if err != nil {
			return nil, true
		}
		rqm := map[string]types.RangeQuery{
			qf.GetField(): types.NumberRangeQuery{Lt: &val},
		}
		return &types.Query{Range: rqm}, true
	},
	database.Lte: func(qf database.QueryFilter) (*types.Query, bool) {
		values := qf.GetValues()
		if len(values) == 0 {
			return nil, true
		}
		val, err := anyToFloat64(values[0])
		if err != nil {
			return nil, true
		}
		rqm := map[string]types.RangeQuery{
			qf.GetField(): types.NumberRangeQuery{Lte: &val},
		}
		return &types.Query{Range: rqm}, true
	},
	database.In:          include,
	database.NotIn:       notInclude,
	database.Between:     between,
	database.Contains:    contains,
	database.NotContains: notContains,
	database.Empty: func(qf database.QueryFilter) (*types.Query, bool) {
		return &types.Query{Exists: &types.ExistsQuery{Field: qf.GetField()}}, false
	},
	database.True: func(qf database.QueryFilter) (*types.Query, bool) {
		term := map[string]types.TermQuery{
			qf.GetField(): {Value: true},
		}
		return &types.Query{Term: term}, true
	},
	database.False: func(qf database.QueryFilter) (*types.Query, bool) {
		term := map[string]types.TermQuery{
			qf.GetField(): {Value: false},
		}
		return &types.Query{Term: term}, true
	},
}

// Convert numeric/string value to types.Float64.
func anyToFloat64(v any) (types.Float64, error) {
	switch r := v.(type) {
	case float64:
		return types.Float64(r), nil
	case float32:
		return types.Float64(r), nil
	case int:
		return types.Float64(r), nil
	case int64:
		return types.Float64(r), nil
	case int32:
		return types.Float64(r), nil
	case int16:
		return types.Float64(r), nil
	case int8:
		return types.Float64(r), nil
	case uint:
		return types.Float64(r), nil
	case uint64:
		return types.Float64(r), nil
	case uint32:
		return types.Float64(r), nil
	case uint16:
		return types.Float64(r), nil
	case uint8:
		return types.Float64(r), nil
	case entity.Timestamp:
		return types.Float64(r), nil
	case json.Number:
		res, err := r.Float64()
		return types.Float64(res), err
	case string:
		res, err := strconv.ParseFloat(r, 64)
		return types.Float64(res), err
	default:
		return types.Float64(0), errors.New("not converted")
	}
}

// Build include query
func include(qf database.QueryFilter) (*types.Query, bool) {
	tqm := map[string]types.TermsQueryField{
		qf.GetField(): qf.GetValues(),
	}
	return &types.Query{Terms: &types.TermsQuery{TermsQuery: tqm}}, true
}

// Build not include query
func notInclude(qf database.QueryFilter) (*types.Query, bool) {
	tqm := map[string]types.TermsQueryField{
		qf.GetField(): qf.GetValues(),
	}
	return &types.Query{Terms: &types.TermsQuery{TermsQuery: tqm}}, false
}

// Build between query
func between(qf database.QueryFilter) (*types.Query, bool) {
	values := qf.GetValues()
	if len(values) == 0 {
		return nil, true
	}

	nrq := types.NumberRangeQuery{}

	val1, err := anyToFloat64(values[0])
	if err != nil {
		return nil, true
	}
	nrq.Gte = &val1

	if len(values) > 1 {
		val2, err := anyToFloat64(values[1])
		if err != nil {
			return nil, true
		}
		nrq.Lte = &val2
	}

	rqm := map[string]types.RangeQuery{
		qf.GetField(): nrq,
	}
	return &types.Query{Range: rqm}, true
}

// Build contains query
func contains(qf database.QueryFilter) (*types.Query, bool) {
	if len(qf.GetValues()) == 0 {
		return nil, true
	}

	tsm := map[string]types.TermsSetQuery{
		qf.GetField(): {Terms: []types.FieldValue{qf.GetStringValue(0)}},
	}
	return &types.Query{TermsSet: tsm}, true
}

// Build not contains query
func notContains(qf database.QueryFilter) (*types.Query, bool) {
	if len(qf.GetValues()) == 0 {
		return nil, true
	}

	tsm := map[string]types.TermsSetQuery{
		qf.GetField(): {Terms: []types.FieldValue{qf.GetStringValue(0)}},
	}
	return &types.Query{TermsSet: tsm}, false
}

// endregion
