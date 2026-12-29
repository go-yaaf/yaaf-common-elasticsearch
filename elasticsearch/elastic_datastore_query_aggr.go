package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/elastic/go-elasticsearch/v9/typedapi/core/search"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types/enums/expandwildcard"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

const maxCountResponseBytes = 1 << 20 // 1 MiB cap for count response decoding

// countResponse parses the Elasticsearch _count API response.
type countResponse struct {
	Count int64 `json:"count"`
}

// region QueryBuilder Execution Methods -------------------------------------------------------------------------------

// Count executes a query based on the criteria and returns the count of matching documents.
func (s *elasticDatastoreQuery) Count(ctx context.Context, keys ...string) (int64, error) {
	ctx = normalizeContext(ctx)
	query, err := s.buildQuery()
	if err != nil {
		return 0, err
	}

	pattern := indexPattern(s.factory, keys...)
	req := &search.Request{Query: query}

	queryBytes, er := json.Marshal(req)
	if er != nil {
		return 0, ElasticError(er)
	}

	res, err := s.dbs.esClient.Count(
		s.dbs.esClient.Count.WithContext(ctx),
		s.dbs.esClient.Count.WithIndex(pattern),
		s.dbs.esClient.Count.WithExpandWildcards("all"),
		s.dbs.esClient.Count.WithBody(bytes.NewReader(queryBytes)),
	)
	if err != nil {
		return 0, ElasticError(err)
	}
	if res == nil {
		return 0, nil
	}
	defer func() {
		_ = res.Body.Close()
	}()

	if res.IsError() {
		return 0, ElasticError(fmt.Errorf("%s: %s", res.Status(), res.String()))
	}

	var cr countResponse
	if err = json.NewDecoder(io.LimitReader(res.Body, maxCountResponseBytes)).Decode(&cr); err != nil {
		return 0, ElasticError(fmt.Errorf("error parsing count response body: %w", err))
	}

	return cr.Count, nil
}

// Aggregation executes an aggregation function on the field for matching documents.
// Supported functions: count, avg, sum, min, max.
func (s *elasticDatastoreQuery) Aggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (float64, error) {
	ctx = normalizeContext(ctx)
	query, err := s.buildQuery()
	if err != nil {
		return 0, err
	}

	pattern := indexPattern(s.factory, keys...)
	size := 0

	queryAggregations := *types.NewAggregations()

	switch function {
	case database.AVG:
		queryAggregations.Avg = types.NewAverageAggregation()
		queryAggregations.Avg.Field = &field
	case database.SUM:
		queryAggregations.Sum = types.NewSumAggregation()
		queryAggregations.Sum.Field = &field
	case database.MIN:
		queryAggregations.Min = types.NewMinAggregation()
		queryAggregations.Min.Field = &field
	case database.MAX:
		queryAggregations.Max = types.NewMaxAggregation()
		queryAggregations.Max.Field = &field
	case database.COUNT:
		queryAggregations.Cardinality = types.NewCardinalityAggregation()
		queryAggregations.Cardinality.Field = &field
		pre := 40000
		queryAggregations.Cardinality.PrecisionThreshold = &pre
	default:
		return 0, fmt.Errorf("aggregation function: %s is not supported", function)
	}

	// Check for nested field
	if path, nested := s.isNestedField(database.Filter(field)); nested {
		queryAggregations.Nested = types.NewNestedAggregation()
		queryAggregations.Nested.Path = &path
	}

	req := &search.Request{Size: &size, Query: query, Aggregations: map[string]types.Aggregations{"aggs": queryAggregations}}

	searchObject := s.dbs.tClient.Search().Index(pattern).
		ExpandWildcards(expandwildcard.All).
		Request(req)

	// Log before executing the request
	s.logLastQuery(ctx, searchObject)
	res, err := searchObject.Do(ctx)
	if err != nil {
		return 0, ElasticError(err)
	}
	if res == nil || len(res.Aggregations) == 0 {
		return 0, nil
	}
	result, ok := res.Aggregations["aggs"]
	if !ok {
		return 0, fmt.Errorf("can't find aggregated value: aggs")
	}
	return s.getAggregatedValue(result)
}

// GroupCount executes the query grouped by field and returns the count per group.
func (s *elasticDatastoreQuery) GroupCount(ctx context.Context, field string, keys ...string) (map[any]int64, int64, error) {
	ctx = normalizeContext(ctx)
	out, total, err := s.GroupAggregation(ctx, field, database.COUNT, keys...)
	if err != nil {
		return nil, 0, err
	}
	result := make(map[any]int64, len(out))
	for v, c := range out {
		result[v] = c.Key
	}
	return result, int64(total), nil
}

// GroupAggregation executes the query grouped by field and returns the aggregated value per group.
// Each data point includes the document count and the calculated value; total is the sum across buckets.
// Supported functions: count, avg, sum, min, max.
func (s *elasticDatastoreQuery) GroupAggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (map[any]entity.Tuple[int64, float64], float64, error) {
	ctx = normalizeContext(ctx)
	result := make(map[any]entity.Tuple[int64, float64])
	total := float64(0)

	query, err := s.buildQuery()
	if err != nil {
		return result, total, err
	}

	pattern := indexPattern(s.factory, keys...)
	size := 0

	queryAggregations := *types.NewAggregations()
	queryAggregations.Terms = types.NewTermsAggregation()
	queryAggregations.Terms.Field = &field
	queryAggregations.Terms.Size = &s.limit

	s.addSubAggregation(&queryAggregations, field, function)

	req := &search.Request{Size: &size, Query: query, Aggregations: map[string]types.Aggregations{"aggs": queryAggregations}}

	searchObject := s.dbs.tClient.Search().Index(pattern).
		ExpandWildcards(expandwildcard.All).
		Request(req)

	// Log before executing the request
	s.logLastQuery(ctx, searchObject)
	res, err := searchObject.Do(ctx)
	if err != nil {
		return result, total, ElasticError(err)
	}
	if res == nil || len(res.Aggregations) == 0 {
		return result, 0, nil
	}
	return s.processGroupAggregateResults(res.Aggregations["aggs"])
}

// Histogram returns time series data points based on the time field.
// Supported functions: count, avg, sum, min, max.
func (s *elasticDatastoreQuery) Histogram(ctx context.Context, field string, function database.AggFunc, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]entity.Tuple[int64, float64], float64, error) {
	ctx = normalizeContext(ctx)
	result := make(map[entity.Timestamp]entity.Tuple[int64, float64])
	total := float64(0)

	query, err := s.buildQuery()
	if err != nil {
		return result, 0, err
	}

	pattern := indexPattern(s.factory, keys...)
	size := 0

	queryAggregations, err := s.getIntervalAggregation(timeField, interval)
	if err != nil {
		return nil, 0, err
	}

	var rootAggregation *types.Aggregations

	// Check for nested timeField
	if path, nested := s.isNestedField(database.Filter(timeField)); nested {
		rootAggregation = types.NewAggregations()
		rootAggregation.Nested = types.NewNestedAggregation()
		rootAggregation.Nested.Path = &path

		s.addSubAggregation(queryAggregations, field, function)
		rootAggregation.Aggregations = map[string]types.Aggregations{"nested": *queryAggregations}
	} else {
		s.addSubAggregation(queryAggregations, field, function)
		rootAggregation = queryAggregations
	}

	req := &search.Request{Size: &size, Query: query, Aggregations: map[string]types.Aggregations{"0": *rootAggregation}}
	searchObject := s.dbs.tClient.Search().Index(pattern).ExpandWildcards(expandwildcard.All).Request(req)
	s.logLastQuery(ctx, searchObject)

	res, err := searchObject.Do(ctx)
	if err != nil {
		return result, total, ElasticError(err)
	}
	if res == nil || len(res.Aggregations) == 0 {
		return result, 0, nil
	}

	return s.processHistogramAggregateResults(res.Aggregations["0"])
}

// Histogram2D returns two-dimensional time series data points based on the time field and dimension field.
// Supported functions: count, avg, sum, min, max.
func (s *elasticDatastoreQuery) Histogram2D(ctx context.Context, field string, function database.AggFunc, dim, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]map[any]entity.Tuple[int64, float64], float64, error) {
	ctx = normalizeContext(ctx)
	result := make(map[entity.Timestamp]map[any]entity.Tuple[int64, float64])
	total := float64(0)

	query, err := s.buildQuery()
	if err != nil {
		return result, 0, err
	}

	pattern := indexPattern(s.factory, keys...)
	size := 0

	queryAggregations, err := s.getIntervalAggregation(timeField, interval)
	if err != nil {
		return nil, 0, err
	}

	var rootAggregation *types.Aggregations

	// Check for nested timeField
	if path, nested := s.isNestedField(database.Filter(timeField)); nested {
		rootAggregation = types.NewAggregations()
		rootAggregation.Nested = types.NewNestedAggregation()
		rootAggregation.Nested.Path = &path
		s.addGroupAggregation(queryAggregations, field, function, dim)
		rootAggregation.Aggregations = map[string]types.Aggregations{"nested": *queryAggregations}
	} else {
		s.addGroupAggregation(queryAggregations, field, function, dim)
		rootAggregation = queryAggregations
	}

	req := &search.Request{Size: &size, Query: query, Aggregations: map[string]types.Aggregations{"0": *rootAggregation}}
	searchObject := s.dbs.tClient.Search().Index(pattern).ExpandWildcards(expandwildcard.All).Request(req)
	s.logLastQuery(ctx, searchObject)

	res, err := searchObject.Do(ctx)
	if err != nil {
		return result, total, ElasticError(err)
	}
	if res == nil || len(res.Aggregations) == 0 {
		return result, 0, nil
	}

	return s.processHistogram2DAggregateBucket(res.Aggregations["0"], string(function))
}

// NestedHistogram2D returns two-dimensional time series data points for a nested time field.
func (s *elasticDatastoreQuery) NestedHistogram2D(ctx context.Context, field string, function database.AggFunc, dim, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]map[any]entity.Tuple[int64, float64], float64, error) {
	ctx = normalizeContext(ctx)
	result := make(map[entity.Timestamp]map[any]entity.Tuple[int64, float64])
	total := float64(0)

	query, err := s.buildQuery()
	if err != nil {
		return result, 0, err
	}

	pattern := indexPattern(s.factory, keys...)
	size := 0

	queryAggregations := *types.NewAggregations()

	// Check for nested timeField
	if path, nested := s.isNestedField(database.Filter(timeField)); nested {
		queryAggregations.Nested = types.NewNestedAggregation()
		queryAggregations.Nested.Path = &path
	}

	timeAgg := *types.NewAggregations()

	if interval > 0 {
		fixedInterval := s.getInterval(interval)
		if len(fixedInterval) == 0 {
			return nil, 0, fmt.Errorf("%v - unsupported interval", interval)
		}
		timeAgg.DateHistogram = &types.DateHistogramAggregation{Field: &timeField, FixedInterval: &fixedInterval}
	} else {
		timeAgg.AutoDateHistogram = &types.AutoDateHistogramAggregation{Buckets: &s.limit, Field: &timeField}
	}

	s.addGroupAggregation(&timeAgg, field, function, dim)
	queryAggregations.Aggregations = map[string]types.Aggregations{"nested_agg": timeAgg}

	req := &search.Request{Size: &size, Query: query, Aggregations: map[string]types.Aggregations{"0": queryAggregations}}

	searchObject := s.dbs.tClient.Search().Index(pattern).
		ExpandWildcards(expandwildcard.All).
		Request(req)

	// Log before executing the request
	s.logLastQuery(ctx, searchObject)
	res, err := searchObject.Do(ctx)
	if err != nil {
		return result, total, ElasticError(err)
	}
	if res == nil || len(res.Aggregations) == 0 {
		return result, 0, nil
	}

	return s.processHistogram2DAggregateBucket(res.Aggregations["0"], string(function))
}

// endregion

// region Internal aggregation helper methods --------------------------------------------------------------------------

func (s *elasticDatastoreQuery) getIntervalAggregation(timeField string, interval time.Duration) (*types.Aggregations, error) {
	queryAggregations := types.NewAggregations()
	if interval > 0 {
		fixedInterval := s.getInterval(interval)
		if len(fixedInterval) == 0 {
			return nil, fmt.Errorf("%v - unsupported interval", interval)
		}
		queryAggregations.DateHistogram = &types.DateHistogramAggregation{
			Field:         &timeField,
			FixedInterval: &fixedInterval,
		}
	} else {
		queryAggregations.AutoDateHistogram = &types.AutoDateHistogramAggregation{
			Buckets: &s.limit,
			Field:   &timeField,
		}
	}
	return queryAggregations, nil
}

// Convert time.Duration interval to Elasticsearch duration string.
func (s *elasticDatastoreQuery) getInterval(interval time.Duration) string {
	if interval <= 0 {
		return ""
	}
	if interval < time.Second {
		if interval < time.Millisecond {
			return ""
		}
		return fmt.Sprintf("%dms", interval/time.Millisecond)
	}
	if interval < time.Minute {
		return fmt.Sprintf("%ds", interval/time.Second)
	}
	if interval < time.Hour {
		return fmt.Sprintf("%dm", interval/time.Minute)
	}
	if interval < 24*time.Hour {
		return fmt.Sprintf("%dh", interval/time.Hour)
	}
	return fmt.Sprintf("%dd", interval/(24*time.Hour))
}

// Extract aggregated float value from different aggregate types.
func (s *elasticDatastoreQuery) getAggregatedValue(aggregate types.Aggregate) (float64, error) {
	switch v := aggregate.(type) {
	case *types.CardinalityAggregate:
		return float64(v.Value), nil
	case *types.AvgAggregate:
		if v.Value == nil {
			return 0, nil
		}
		return float64(*v.Value), nil
	case *types.MinAggregate:
		if v.Value == nil {
			return 0, nil
		}
		return float64(*v.Value), nil
	case *types.MaxAggregate:
		if v.Value == nil {
			return 0, nil
		}
		return float64(*v.Value), nil
	case *types.SumAggregate:
		if v.Value == nil {
			return 0, nil
		}
		return float64(*v.Value), nil
	default:
		return 0, fmt.Errorf("unsupported aggregation type: %v", v)
	}
}

// Add group by dimension
func (s *elasticDatastoreQuery) addGroupAggregation(aggregations *types.Aggregations, field string, function database.AggFunc, dim string) {
	fieldAgg := types.NewAggregations()
	fieldAgg.Terms = types.NewTermsAggregation()
	fieldAgg.Terms.Field = &dim

	s.addSubAggregation(fieldAgg, field, function)
	aggregations.Aggregations[string(function)] = *fieldAgg
}

// Add sub aggregation to an existing aggregation
func (s *elasticDatastoreQuery) addSubAggregation(aggregations *types.Aggregations, field string, function database.AggFunc) {
	switch function {
	case database.SUM:
		subAgg := types.NewAggregations()
		subAgg.Sum = types.NewSumAggregation()
		subAgg.Sum.Field = &field
		aggregations.Aggregations[AGG_SUM] = *subAgg
	case database.AVG:
		subAgg := types.NewAggregations()
		subAgg.Avg = types.NewAverageAggregation()
		subAgg.Avg.Field = &field
		aggregations.Aggregations[AGG_AVG] = *subAgg
	case database.MIN:
		subAgg := types.NewAggregations()
		subAgg.Min = types.NewMinAggregation()
		subAgg.Min.Field = &field
		aggregations.Aggregations[AGG_MIN] = *subAgg
	case database.MAX:
		subAgg := types.NewAggregations()
		subAgg.Max = types.NewMaxAggregation()
		subAgg.Max.Field = &field
		aggregations.Aggregations[AGG_MAX] = *subAgg
	}
}

// Process histogram aggregation results
func (s *elasticDatastoreQuery) processHistogramAggregateResults(aggregate types.Aggregate) (map[entity.Timestamp]entity.Tuple[int64, float64], float64, error) {
	result := make(map[entity.Timestamp]entity.Tuple[int64, float64])
	total := float64(0)

	switch tr := aggregate.(type) {
	case *types.DateHistogramAggregate:
		if buckets, ok := tr.Buckets.([]types.DateHistogramBucket); ok {
			for _, b := range buckets {
				if tpl, err := s.processHistogramAggregateBucket(&b); err == nil {
					result[entity.Timestamp(b.Key)] = tpl
					total += float64(tpl.Key)
				}
			}
		}
	case *types.AutoDateHistogramAggregate:
		if buckets, ok := tr.Buckets.([]types.DateHistogramBucket); ok {
			for _, b := range buckets {
				if tpl, err := s.processHistogramAggregateBucket(&b); err == nil {
					result[entity.Timestamp(b.Key)] = tpl
					total += float64(tpl.Key)
				}
			}
		}
	case *types.NestedAggregate:
		agg, ok := tr.Aggregations["nested"]
		if !ok {
			return result, total, nil
		}
		return s.processHistogramAggregateResults(agg)
	}

	return result, total, nil
}

// Process group aggregation results
func (s *elasticDatastoreQuery) processGroupAggregateResults(aggregate types.Aggregate) (map[any]entity.Tuple[int64, float64], float64, error) {
	result := make(map[any]entity.Tuple[int64, float64])
	total := float64(0)

	switch v := aggregate.(type) {
	case *types.StringTermsAggregate:
		if stb, ok2 := v.Buckets.([]types.StringTermsBucket); ok2 {
			for _, b := range stb {
				val := float64(b.DocCount)
				if av, err := s.processGroupAggregateBucket(b.Aggregations); err == nil {
					val = av
				}
				result[b.Key] = entity.Tuple[int64, float64]{Key: b.DocCount, Value: val}
				total += val
			}
		}
		return result, total, nil
	case *types.LongTermsAggregate:
		if stb, ok2 := v.Buckets.([]types.LongTermsBucket); ok2 {
			for _, b := range stb {
				val := float64(b.DocCount)
				if av, err := s.processGroupAggregateBucket(b.Aggregations); err == nil {
					val = av
				}
				result[b.Key] = entity.Tuple[int64, float64]{Key: b.DocCount, Value: val}
				total += val
			}
		}
		return result, total, nil
	case *types.DoubleTermsAggregate:
		if stb, ok2 := v.Buckets.([]types.DoubleTermsBucket); ok2 {
			for _, b := range stb {
				val := float64(b.DocCount)
				if av, err := s.processGroupAggregateBucket(b.Aggregations); err == nil {
					val = av
				}
				result[b.Key] = entity.Tuple[int64, float64]{Key: b.DocCount, Value: val}
				total += val
			}
		}
		return result, total, nil
	default:
		return result, total, fmt.Errorf("unsupported aggregation type: %v", v)
	}
}

// Process histogram aggregation results bucket
func (s *elasticDatastoreQuery) processHistogramAggregateBucket(bucket *types.DateHistogramBucket) (entity.Tuple[int64, float64], error) {
	result := entity.Tuple[int64, float64]{Key: bucket.DocCount, Value: float64(bucket.DocCount)}
	for _, v := range bucket.Aggregations {
		if val, err := s.getAggregatedValue(v); err == nil {
			result.Value = val
		}
	}
	return result, nil
}

// Process group aggregation results bucket
func (s *elasticDatastoreQuery) processGroupAggregateBucket(aggregates map[string]types.Aggregate) (float64, error) {
	for _, aggType := range aggregates {
		return s.getAggregatedValue(aggType)
	}
	return 0, errors.New("aggregate type not supported")
}

// Process 2D histogram aggregation results
func (s *elasticDatastoreQuery) processHistogram2DAggregateBucket(aggregate types.Aggregate, aggregationName string) (map[entity.Timestamp]map[any]entity.Tuple[int64, float64], float64, error) {
	result := make(map[entity.Timestamp]map[any]entity.Tuple[int64, float64])
	docCount := float64(0)

	if aggregate == nil {
		return result, docCount, nil
	}

	var dhb []types.DateHistogramBucket
	switch agg := aggregate.(type) {
	case *types.NestedAggregate:
		sub, ok := agg.Aggregations["nested"]
		if !ok {
			sub, ok = agg.Aggregations["nested_agg"]
		}
		if !ok {
			return result, docCount, nil
		}
		return s.processHistogram2DAggregateBucket(sub, aggregationName)
	case *types.DateHistogramAggregate:
		buckets, ok := agg.Buckets.([]types.DateHistogramBucket)
		if !ok {
			return result, docCount, nil
		}
		dhb = buckets
	case *types.AutoDateHistogramAggregate:
		buckets, ok := agg.Buckets.([]types.DateHistogramBucket)
		if !ok {
			return result, docCount, nil
		}
		dhb = buckets
	default:
		return result, docCount, fmt.Errorf("unsupported aggregation type: %T", aggregate)
	}

	for _, b := range dhb {
		if dp, cnt, err := s.processGroupAggregateResults(b.Aggregations[aggregationName]); err == nil {
			result[entity.Timestamp(b.Key)] = dp
			docCount += cnt
		}
	}

	return result, docCount, nil
}

// endregion
