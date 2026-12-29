package elasticsearch

import (
	"context"
	"encoding/json"
	"io"
	"strings"

	"github.com/elastic/go-elasticsearch/v9/typedapi/core/search"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types/enums/expandwildcard"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/utils"
)

const maxLoggedQueryBytes = 1 << 20 // 1 MiB cap for debugging query body reads

var _ database.IQuery = (*elasticDatastoreQuery)(nil)

// region queryBuilder internal structure ------------------------------------------------------------------------------

type elasticDatastoreQuery struct {
	dbs        *ElasticStore                          // A reference to the underlying IDatastore
	factory    entity.EntityFactory                   // The entity factory method
	allFilters [][]database.QueryFilter               // List of lists of AND filters
	anyFilters [][]database.QueryFilter               // List of lists of OR filters
	ascOrders  []string                               // List of fields for ASC order
	descOrders []string                               // List of fields for DESC order
	callbacks  []func(in entity.Entity) entity.Entity // List of entity transformation callback functions
	page       int                                    // Page number (for pagination)
	limit      int                                    // Page size: how many results in a page (for pagination)
	rangeField string                                 // Field name for range filter (must be timestamp field)
	lastQuery  string                                 // Holds the native query DSL of the last query (for debugging)
	rangeFrom  entity.Timestamp                       // Start timestamp for range filter
	rangeTo    entity.Timestamp                       // End timestamp for range filter
}

// endregion

// region QueryBuilder Construction Methods ----------------------------------------------------------------------------

// Apply adds a callback to apply on each result entity in the query.
func (s *elasticDatastoreQuery) Apply(cb func(in entity.Entity) entity.Entity) database.IQuery {
	if cb != nil {
		s.callbacks = append(s.callbacks, cb)
	}
	return s
}

// Filter adds a single field filter.
func (s *elasticDatastoreQuery) Filter(filter database.QueryFilter) database.IQuery {
	if filter.IsActive() {
		s.allFilters = append(s.allFilters, []database.QueryFilter{filter})
	}
	return s
}

// Range adds a time frame filter on a specific time field.
func (s *elasticDatastoreQuery) Range(field string, from entity.Timestamp, to entity.Timestamp) database.IQuery {
	s.rangeField = field
	s.rangeFrom = from
	s.rangeTo = to
	return s
}

// MatchAll adds a list of filters, all of which must be satisfied (AND).
func (s *elasticDatastoreQuery) MatchAll(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.allFilters = append(s.allFilters, list)
	}
	return s
}

// MatchAny adds a list of filters, any of which must be satisfied (OR).
func (s *elasticDatastoreQuery) MatchAny(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.anyFilters = append(s.anyFilters, list)
	}
	return s
}

// Sort adds a sort order by field. Expected format: field_name or field_name+ (ASC), field_name- (DESC).
func (s *elasticDatastoreQuery) Sort(sort string) database.IQuery {
	if sort == "" {
		return s
	}

	if strings.HasSuffix(sort, "-") {
		s.descOrders = append(s.descOrders, sort[:len(sort)-1])
	} else if strings.HasSuffix(sort, "+") {
		s.ascOrders = append(s.ascOrders, sort[:len(sort)-1])
	} else {
		s.ascOrders = append(s.ascOrders, sort)
	}
	return s
}

// Limit sets page size limit (for pagination).
func (s *elasticDatastoreQuery) Limit(limit int) database.IQuery {
	s.limit = limit
	return s
}

// Page sets requested page number (for pagination).
func (s *elasticDatastoreQuery) Page(page int) database.IQuery {
	s.page = page
	return s
}

// endregion

// region QueryBuilder Find Execution Methods --------------------------------------------------------------------------

// List executes a query to get a list of entities by IDs (other criteria are ignored).
func (s *elasticDatastoreQuery) List(ctx context.Context, entityIDs []string, keys ...string) (out []entity.Entity, err error) {
	ctx = normalizeContext(ctx)
	result, err := s.dbs.List(ctx, s.factory, entityIDs, keys...)
	if err != nil {
		return nil, err
	}

	out = make([]entity.Entity, 0, len(result))
	for _, ent := range result {
		if transformed := s.processCallbacks(ent); transformed != nil {
			out = append(out, transformed)
		}
	}
	return out, nil
}

// Find executes the query based on criteria, order, and pagination.
// Each result entity is transformed through the registered callback chain.
func (s *elasticDatastoreQuery) Find(ctx context.Context, keys ...string) ([]entity.Entity, int64, error) {
	ctx = normalizeContext(ctx)
	query, err := s.buildQuery()
	if err != nil {
		return nil, 0, err
	}

	pattern := indexPattern(s.factory, keys...)
	size := s.limit
	if size < 0 {
		size = 0
	}

	page := s.page - 1
	if page < 0 {
		page = 0
	}
	from := page * size

	req := &search.Request{Size: &size, From: &from, Query: query}
	req.Sort = s.buildSort()

	// Calculate document count
	totalHits, er := s.Count(ctx, keys...)
	if er != nil {
		return nil, 0, er
	}

	searchObject := s.dbs.tClient.Search().Index(pattern).
		ExpandWildcards(expandwildcard.All).
		AllowNoIndices(true).
		Request(req)

	// Log before executing the request
	s.logLastQuery(ctx, searchObject)
	res, err := searchObject.Do(ctx)
	if err != nil {
		return nil, 0, ElasticError(err)
	}
	if res == nil {
		return []entity.Entity{}, totalHits, nil
	}

	result := make([]entity.Entity, 0, len(res.Hits.Hits))
	for _, hit := range res.Hits.Hits {
		ent := s.factory()
		if jer := json.Unmarshal(hit.Source_, &ent); jer == nil {
			if transformed := s.processCallbacks(ent); transformed != nil {
				result = append(result, transformed)
			}
		}
	}

	return result, totalHits, nil
}

// Select executes the query and returns only the requested fields for each matching document.
func (s *elasticDatastoreQuery) Select(ctx context.Context, fields ...string) ([]entity.Json, error) {
	ctx = normalizeContext(ctx)
	entities, _, err := s.Find(ctx)
	if err != nil {
		return nil, err
	}

	filterFields := func(in entity.Json) entity.Json {
		if len(fields) == 0 {
			return in
		}
		out := make(entity.Json, len(fields))
		for _, f := range fields {
			if v, ok := in[f]; ok {
				out[f] = v
			}
		}
		return out
	}

	result := make([]entity.Json, 0, len(entities))
	for _, ent := range entities {
		data, jer := json.Marshal(ent)
		if jer != nil {
			return nil, jer
		}
		j := entity.Json{}
		if er := json.Unmarshal(data, &j); er != nil {
			return nil, er
		}
		result = append(result, filterFields(j))
	}

	return result, nil
}

// FindSingle executes the query and returns the first matching entity.
func (s *elasticDatastoreQuery) FindSingle(ctx context.Context, keys ...string) (ent entity.Entity, err error) {
	ctx = normalizeContext(ctx)
	list, _, fe := s.Find(ctx, keys...)
	if fe != nil {
		return nil, fe
	}
	if len(list) == 0 {
		return nil, errDocNotFound
	}
	return list[0], nil
}

// GetMap executes the query and returns results as a map of entity ID to Entity.
func (s *elasticDatastoreQuery) GetMap(ctx context.Context, keys ...string) (out map[string]entity.Entity, err error) {
	ctx = normalizeContext(ctx)
	list, _, fe := s.Find(ctx, keys...)
	if fe != nil {
		return nil, fe
	}
	out = make(map[string]entity.Entity, len(list))
	for _, ent := range list {
		out[ent.ID()] = ent
	}
	return out, nil
}

// GetIDs executes the query and returns a list of IDs of matching entities.
func (s *elasticDatastoreQuery) GetIDs(ctx context.Context, keys ...string) (out []string, err error) {
	ctx = normalizeContext(ctx)
	list, _, fe := s.Find(ctx, keys...)
	if fe != nil {
		return nil, fe
	}
	out = make([]string, 0, len(list))
	for _, ent := range list {
		out = append(out, ent.ID())
	}
	return out, nil
}

// endregion

// region QueryBuilder Delete and Update Execution Methods -------------------------------------------------------------

// Delete removes entities matching the query criteria.
func (s *elasticDatastoreQuery) Delete(ctx context.Context, keys ...string) (total int64, err error) {
	ctx = normalizeContext(ctx)
	list, _, fe := s.Find(ctx, keys...)
	if fe != nil {
		return 0, fe
	}
	if len(list) == 0 {
		return 0, nil
	}

	deleteIds := make([]string, 0, len(list))
	for _, ent := range list {
		deleteIds = append(deleteIds, ent.ID())
	}

	return s.dbs.BulkDelete(ctx, s.factory, deleteIds, keys...)
}

// SetField updates a single field of all documents matching the query criteria.
func (s *elasticDatastoreQuery) SetField(ctx context.Context, field string, value any, keys ...string) (total int64, err error) {
	fields := map[string]any{field: value}
	return s.SetFields(ctx, fields, keys...)
}

// SetFields updates multiple fields of all documents matching the query criteria.
func (s *elasticDatastoreQuery) SetFields(ctx context.Context, fields map[string]any, keys ...string) (total int64, err error) {
	ctx = normalizeContext(ctx)
	list, _, fe := s.Find(ctx, keys...)
	if fe != nil {
		return 0, fe
	}
	if len(list) == 0 {
		return 0, nil
	}

	changeList := make([]entity.Entity, 0, len(list))
	for _, ent := range list {
		raw, er := utils.JsonUtils().ToJson(ent)
		if er != nil {
			continue
		}

		for f, v := range fields {
			raw[f] = v
		}

		if changed, _ := utils.JsonUtils().FromJson(s.factory, raw); changed != nil {
			changeList = append(changeList, changed)
		}
	}

	if len(changeList) == 0 {
		return 0, nil
	}

	return s.dbs.BulkUpdate(ctx, changeList)
}

// endregion

// region QueryBuilder Internal Methods --------------------------------------------------------------------------------

// Transform the entity through the chain of callbacks
func (s *elasticDatastoreQuery) processCallbacks(in entity.Entity) (out entity.Entity) {
	if len(s.callbacks) == 0 {
		return in
	}

	tmp := in
	for _, cb := range s.callbacks {
		out = cb(tmp)
		if out == nil {
			return nil
		}
		tmp = out
	}
	return out
}

// endregion

// region QueryBuilder ToString Methods --------------------------------------------------------------------------------

// ToString returns the string representation of the last executed query.
func (s *elasticDatastoreQuery) ToString() string {
	return s.lastQuery
}

// String returns the string representation of the last executed query.
func (s *elasticDatastoreQuery) String() string {
	return s.lastQuery
}

// logLastQuery records the serialized request body for debugging.
func (s *elasticDatastoreQuery) logLastQuery(ctx context.Context, so *search.Search) {
	req, err := so.HttpRequest(ctx)
	if err != nil || req == nil || req.Body == nil {
		return
	}
	defer func() {
		_ = req.Body.Close()
	}()

	body, err := io.ReadAll(io.LimitReader(req.Body, maxLoggedQueryBytes))
	if err != nil {
		return
	}
	s.lastQuery = string(body)
	s.dbs.setLastQuery(s.lastQuery)
}

// endregion
