package elasticsearch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testEmbedded struct {
	Tag string `json:"tag"`
}

type testEntity struct {
	entity.BaseEntity
	*testEmbedded
	Key      string  `json:"key"`
	Name     string  `json:"name"`
	Count    int     `json:"count"`
	Small    int8    `json:"small"`
	Medium   int32   `json:"medium"`
	Unsigned uint64  `json:"unsigned"`
	Score    float64 `json:"score"`
	Active   bool    `json:"active"`
	hidden   string  // unexported; must be ignored in index template
}

func (e *testEntity) TABLE() string { return "items-{accountId}-{year}.{month}" }
func (e *testEntity) NAME() string  { return e.Name }
func (e *testEntity) KEY() string   { return e.Key }

func newTestEntity() entity.Entity {
	return &testEntity{testEmbedded: &testEmbedded{}, hidden: "secret"}
}

type testValueEntity struct {
	Id   string `json:"id"`
	Name string `json:"name"`
}

func (e testValueEntity) ID() string    { return e.Id }
func (e testValueEntity) TABLE() string { return "valitems" }
func (e testValueEntity) NAME() string  { return e.Name }
func (e testValueEntity) KEY() string   { return "" }

func newTestValueEntity() entity.Entity { return testValueEntity{} }

// roundTripFunc adapts an http.HandlerFunc into an in-process http.RoundTripper
// so unit tests do not require opening loopback TCP sockets.
type roundTripFunc func(req *http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// newMockStore creates an ElasticStore backed by an in-process http.RoundTripper.
func newMockStore(t *testing.T, handler http.HandlerFunc) *ElasticStore {
	t.Helper()
	cfg := elasticsearch.Config{
		Addresses:     []string{"http://mock-es:9200"},
		RetryOnStatus: []int{502, 503, 504, 429},
		RetryBackoff:  retryBackoff,
		MaxRetries:    2,
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if err := req.Context().Err(); err != nil {
				return nil, err
			}
			rec := httptest.NewRecorder()
			handler(rec, req)
			res := rec.Result()
			res.Request = req
			return res, nil
		}),
	}
	esClient, err := elasticsearch.NewClient(cfg)
	require.NoError(t, err)
	typedClient, err := elasticsearch.NewTypedClient(cfg)
	require.NoError(t, err)
	store := &ElasticStore{
		esClient: esClient,
		tClient:  typedClient,
		url:      "http://mock-es:9200",
		URI:      "http://mock-es:9200",
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func writeJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Elastic-Product", "Elasticsearch")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func TestParseElasticUrl(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		uri      string
		wantHost string
		wantUser string
		wantPwd  string
		wantErr  bool
	}{
		{"empty defaults to localhost", "", "http://localhost:9200", "", "", false},
		{"elastic scheme", "elastic://user:pass@es.local:9200", "http://es.local:9200", "user", "pass", false},
		{"elastics scheme", "elastics://es.local:9200", "https://es.local:9200", "", "", false},
		{"https scheme", "https://es.local:9200", "https://es.local:9200", "", "", false},
		{"http scheme", "http://127.0.0.1:9200", "http://127.0.0.1:9200", "", "", false},
		{"unsupported scheme", "ftp://es.local:21", "", "", "", true},
		{"invalid prefix scheme", "httpfoo://es.local:9200", "", "", "", true},
		{"missing host", "http://", "", "", "", true},
		{"invalid uri", "://bad", "", "", "", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hosts, user, pwd, err := parseElasticUrl(tc.uri)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, hosts, 1)
			assert.Equal(t, tc.wantHost, hosts[0])
			assert.Equal(t, tc.wantUser, user)
			assert.Equal(t, tc.wantPwd, pwd)
		})
	}
}

func TestNewElasticStore_InvalidURI(t *testing.T) {
	t.Setenv("ELASTICSEARCH_HOSTS", "")
	ds, err := NewElasticStore("ftp://invalid:21")
	assert.Nil(t, ds)
	require.Error(t, err)

	ds, err = NewElasticStore("http://")
	assert.Nil(t, ds)
	require.Error(t, err)
}

func TestGetHostsFromEnvironment(t *testing.T) {
	t.Setenv("ELASTICSEARCH_HOSTS", " es1:9200 , http://es2:9200 , https://es3:9200 , ")
	hosts := getHostsFromEnvironment()
	assert.Equal(t, []string{"https://es1:9200", "http://es2:9200", "https://es3:9200"}, hosts)

	t.Setenv("ELASTICSEARCH_HOSTS", "")
	assert.Nil(t, getHostsFromEnvironment())
}

func TestIndexHelpers(t *testing.T) {
	t.Parallel()

	now := time.Now()
	year := now.Format("2006")
	month := now.Format("01")

	assert.Equal(t, fmt.Sprintf("items-acme-%s.%s", year, month), indexName("items-{accountId}-{year}.{month}", "acme"))
	assert.Equal(t, fmt.Sprintf("items-acme-%s.%s", year, month), indexName("items-{accountId}-{YYYY.MM}", "acme"))
	assert.Equal(t, fmt.Sprintf("items-acme-%s-%s", year, month), indexName("items-{accountId}-{YYYY}-{MM}", "acme"))

	assert.Equal(t, "items-*", indexPattern(newTestEntity))
	assert.Equal(t, "items-acme-*", indexPattern(newTestEntity, "acme"))
	assert.Equal(t, "valitems-*", indexPatternFromTable("valitems"))
}

func TestCreateEntityIndexTemplate(t *testing.T) {
	t.Parallel()
	store := &ElasticStore{}

	_, err := store.createEntityIndexTemplate(nil)
	require.Error(t, err)

	_, err = store.createEntityIndexTemplate(func() entity.Entity { return nil })
	require.Error(t, err)

	tmplStr, err := store.createEntityIndexTemplate(newTestEntity)
	require.NoError(t, err)
	var tmpl map[string]any
	require.NoError(t, json.Unmarshal([]byte(tmplStr), &tmpl))
	assert.Equal(t, []any{"items-*"}, tmpl["index_patterns"])

	props := tmpl["template"].(map[string]any)["mappings"].(map[string]any)["properties"].(map[string]any)
	assert.Equal(t, map[string]any{"type": "keyword"}, props["id"])
	assert.Equal(t, map[string]any{"type": "date", "format": "epoch_millis"}, props["createdOn"])
	assert.Equal(t, map[string]any{"type": "keyword"}, props["tag"])
	assert.Equal(t, map[string]any{"type": "long"}, props["count"])
	assert.Equal(t, map[string]any{"type": "short"}, props["small"])
	assert.Equal(t, map[string]any{"type": "integer"}, props["medium"])
	assert.Equal(t, map[string]any{"type": "long"}, props["unsigned"])
	assert.Equal(t, map[string]any{"type": "double"}, props["score"])
	assert.Equal(t, map[string]any{"type": "boolean"}, props["active"])
	assert.NotContains(t, props, "hidden")

	// Value struct entity must not panic
	valTmplStr, err := store.createEntityIndexTemplate(newTestValueEntity)
	require.NoError(t, err)
	assert.Contains(t, valTmplStr, `"valitems"`)
}

func TestElasticError(t *testing.T) {
	t.Parallel()
	assert.Nil(t, ElasticError(nil))

	baseErr := errors.New("plain error")
	assert.Equal(t, baseErr, ElasticError(baseErr))

	rootReason := "index_not_found_exception"
	esErr := &types.ElasticsearchError{
		ErrorCause: types.ErrorCause{
			RootCause: []types.ErrorCause{{Reason: &rootReason}},
		},
	}
	wrapped := ElasticError(esErr)
	require.Error(t, wrapped)
	assert.Equal(t, rootReason, wrapped.Error())
	var target *types.ElasticsearchError
	assert.True(t, errors.As(wrapped, &target), "errors.As must unwrap to *types.ElasticsearchError")

	causeReason := "bad_request"
	esErr2 := &types.ElasticsearchError{
		ErrorCause: types.ErrorCause{Reason: &causeReason},
	}
	wrapped2 := ElasticError(esErr2)
	assert.Equal(t, causeReason, wrapped2.Error())
	assert.True(t, errors.As(wrapped2, &target))
}

func TestQueryBuilder_OperatorsAndEdgeCases(t *testing.T) {
	t.Parallel()
	store := &ElasticStore{}

	// Unsupported operator must return error, not panic
	badFilter := database.F("x").WithFlag(1)
	q := store.Query(newTestEntity).Filter(badFilter).(*elasticDatastoreQuery)
	_, err := q.buildQuery()
	require.Error(t, err)

	// Empty, True, False, numeric types in Range operators
	q2 := store.Query(newTestEntity).MatchAll(
		database.F("a").Eq("v1"),
		database.F("b").Neq("v2"),
		database.F("c").Gt(int64(10)),
		database.F("d").Gte(uint64(20)),
		database.F("e").Lt(entity.Timestamp(100)),
		database.F("f").Lte("3.5"),
		database.F("g").In("x", "y"),
		database.F("h").NotIn("z"),
		database.F("i").Between(int32(1), float32(9.5)),
		database.F("j").Contains("tag1"),
		database.F("k").NotContains("tag2"),
		database.F("l").IsEmpty(),
		database.F("m").IsTrue(),
		database.F("n").IsFalse(),
	).Range("occ.ts", entity.Timestamp(1000), entity.Timestamp(2000)).
		Sort("score-").Sort("name+").Sort("id").(*elasticDatastoreQuery)

	built, err := q2.buildQuery()
	require.NoError(t, err)
	raw, err := json.Marshal(built)
	require.NoError(t, err)
	s := string(raw)
	assert.Contains(t, s, `"exists":{"field":"l"}`)
	assert.Contains(t, s, `"m":{"value":true}`)
	assert.Contains(t, s, `"n":{"value":false}`)
	assert.Contains(t, s, `"gte":"1000"`)
	assert.Contains(t, s, `"lte":"2000"`)
	assert.Len(t, q2.buildSort(), 3)

	// Nested AND filters on the same path must produce a single nested query clause
	qNested := store.Query(newTestEntity).MatchAll(
		database.F("meta.a").Eq("1"),
		database.F("meta.b").Eq("2"),
		database.F("meta.c").Neq("3"),
	).(*elasticDatastoreQuery)
	nb, err := qNested.buildQuery()
	require.NoError(t, err)
	require.Len(t, nb.Bool.Filter, 1)
	require.NotNil(t, nb.Bool.Filter[0].Nested)
	assert.Len(t, nb.Bool.Filter[0].Nested.Query.Bool.Must, 2)
	assert.Len(t, nb.Bool.Filter[0].Nested.Query.Bool.MustNot, 1)

	// Single nested filter must still be wrapped in a nested query
	qSingleNested := store.Query(newTestEntity).Filter(database.F("meta.a").Eq("1")).(*elasticDatastoreQuery)
	snb, err := qSingleNested.buildQuery()
	require.NoError(t, err)
	require.NotNil(t, snb.Bool)
	require.Len(t, snb.Bool.Filter, 1)
	require.NotNil(t, snb.Bool.Filter[0].Nested)
}

func TestGetIntervalAndAggHelpers(t *testing.T) {
	t.Parallel()
	q := &elasticDatastoreQuery{}

	assert.Equal(t, "", q.getInterval(0))
	assert.Equal(t, "", q.getInterval(-time.Second))
	assert.Equal(t, "", q.getInterval(500*time.Microsecond))
	assert.Equal(t, "250ms", q.getInterval(250*time.Millisecond))
	assert.Equal(t, "10s", q.getInterval(10*time.Second))
	assert.Equal(t, "5m", q.getInterval(5*time.Minute))
	assert.Equal(t, "2h", q.getInterval(2*time.Hour))
	assert.Equal(t, "3d", q.getInterval(72*time.Hour))

	// Nil *types.Float64 must not panic
	val, err := q.getAggregatedValue(&types.AvgAggregate{Value: nil})
	require.NoError(t, err)
	assert.Equal(t, float64(0), val)

	f := types.Float64(42.5)
	val, err = q.getAggregatedValue(&types.SumAggregate{Value: &f})
	require.NoError(t, err)
	assert.Equal(t, 42.5, val)

	// processHistogram2DAggregateBucket must handle nil, unknown, AutoDateHistogram, and NestedAggregate
	res, cnt, err := q.processHistogram2DAggregateBucket(nil, "sum")
	require.NoError(t, err)
	assert.Empty(t, res)
	assert.Equal(t, float64(0), cnt)

	_, _, err = q.processHistogram2DAggregateBucket(&types.AvgAggregate{}, "sum")
	require.Error(t, err)

	dhAgg := &types.DateHistogramAggregate{
		Buckets: []types.DateHistogramBucket{
			{
				Key:      1000,
				DocCount: 2,
				Aggregations: map[string]types.Aggregate{
					"count": &types.StringTermsAggregate{
						Buckets: []types.StringTermsBucket{{Key: "red", DocCount: 2}},
					},
				},
			},
		},
	}
	nestedAgg := &types.NestedAggregate{
		Aggregations: map[string]types.Aggregate{"nested_agg": dhAgg},
	}
	res, cnt, err = q.processHistogram2DAggregateBucket(nestedAgg, "count")
	require.NoError(t, err)
	assert.Equal(t, float64(2), cnt)
	assert.Equal(t, entity.Tuple[int64, float64]{Key: 2, Value: 2}, res[entity.Timestamp(1000)]["red"])

	autoAgg := &types.AutoDateHistogramAggregate{Buckets: dhAgg.Buckets}
	res, cnt, err = q.processHistogram2DAggregateBucket(autoAgg, "count")
	require.NoError(t, err)
	assert.Equal(t, float64(2), cnt)
	assert.Len(t, res, 1)
}

func TestPing_ContextCancelAndRetries(t *testing.T) {
	var attempts atomic.Int32
	store := newMockStore(t, func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) < 2 {
			writeJSON(w, http.StatusServiceUnavailable, `{}`)
			return
		}
		writeJSON(w, http.StatusOK, `{"tagline":"You Know, for Search"}`)
	})

	require.NoError(t, store.Ping(context.Background(), 3, 0))
	assert.Equal(t, int32(2), attempts.Load())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, store.Ping(ctx, 3, 1), context.Canceled)
}

func TestRetryBackoff_Concurrent(t *testing.T) {
	t.Parallel()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(attempt int) {
			defer wg.Done()
			d := retryBackoff(attempt)
			assert.Positive(t, d)
		}(i)
	}
	wg.Wait()
}

func TestNewElasticStore_RedactsURI(t *testing.T) {
	t.Setenv("ELASTICSEARCH_HOSTS", "")
	raw := "elastics://admin:s3cr3t@es.local:9200"
	ds, err := NewElasticStore(raw)
	require.NoError(t, err)
	store := ds.(*ElasticStore)
	t.Cleanup(func() { _ = store.Close() })

	assert.Equal(t, "elastics://admin:xxxxx@es.local:9200", store.URI)
	assert.NotContains(t, store.URI, "s3cr3t")
	assert.Equal(t, raw, store.rawURI)

	cloned, err := store.CloneDatastore()
	require.NoError(t, err)
	clonedStore := cloned.(*ElasticStore)
	t.Cleanup(func() { _ = clonedStore.Close() })
	assert.Equal(t, "elastics://admin:xxxxx@es.local:9200", clonedStore.URI)
	assert.Equal(t, raw, clonedStore.rawURI)
}

func TestQueryBuilder_LikeAndNotLike(t *testing.T) {
	t.Parallel()
	store := &ElasticStore{}

	cases := []struct {
		name     string
		filter   database.QueryFilter
		wantExpr string
	}{
		{"like appends wildcard", database.F("name").Like("sup"), `"wildcard":{"name":{"value":"sup*"}}`},
		{"like keeps existing surrounding wildcards", database.F("name").Like("*sup*"), `"wildcard":{"name":{"value":"*sup*"}}`},
		{"like keeps existing trailing wildcard", database.F("name").Like("sup*"), `"wildcard":{"name":{"value":"sup*"}}`},
		{"not like appends wildcard", database.F("name").NotLike("sup"), `"must_not":[{"wildcard":{"name":{"value":"sup*"}}}]`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := store.Query(newTestEntity).Filter(tc.filter).(*elasticDatastoreQuery)
			built, err := q.buildQuery()
			require.NoError(t, err)
			raw, err := json.Marshal(built)
			require.NoError(t, err)
			assert.Contains(t, string(raw), tc.wantExpr)
		})
	}
}

func TestMockCRUDAndIndexOps(t *testing.T) {
	var (
		mu              sync.Mutex
		sawIfSeqNo      string
		sawIfPrimTerm   string
		sawUpdatePath   string
		sawUpdateBody   string
		sawSeqNoRequest bool
	)
	store := newMockStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "_cat/indices"):
			writeJSON(w, http.StatusOK, `[
				{"index":"items-1","docs.count":"12"},
				{"index":"items-2","docs.count":null},
				{"index":null,"docs.count":"5"},
				{"index":"other-1","docs.count":"3"}
			]`)
		case r.Method == http.MethodHead:
			w.Header().Set("X-Elastic-Product", "Elasticsearch")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "_index_template"):
			writeJSON(w, http.StatusOK, `{"acknowledged":true}`)
		case r.Method == http.MethodPut && !strings.Contains(r.URL.Path, "_doc"):
			writeJSON(w, http.StatusOK, `{"acknowledged":true,"shards_acknowledged":true,"index":"items-a-2026.12"}`)
		case r.Method == http.MethodDelete && !strings.Contains(r.URL.Path, "_doc"):
			writeJSON(w, http.StatusOK, `{"acknowledged":true}`)
		case strings.Contains(r.URL.Path, "_count"):
			writeJSON(w, http.StatusOK, `{"count":1}`)
		case strings.Contains(r.URL.Path, "_search"):
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			if r.URL.Query().Get("seq_no_primary_term") == "true" || strings.Contains(string(body), `"seq_no_primary_term":true`) {
				sawSeqNoRequest = true
			}
			mu.Unlock()
			writeJSON(w, http.StatusOK, `{"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_index":"items-a-2026.12","_id":"1","_seq_no":7,"_primary_term":3,"_source":{"id":"1","key":"a","name":"Alice","count":5}}]}}`)
		case strings.Contains(r.URL.Path, "_update/1"):
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			sawUpdatePath = r.URL.Path
			sawUpdateBody = string(body)
			mu.Unlock()
			writeJSON(w, http.StatusOK, `{"_index":"items-a-2026.12","_id":"1","result":"updated","_version":2,"_shards":{"total":1,"successful":1,"failed":0}}`)
		case strings.Contains(r.URL.Path, "_doc/1") && r.Method == http.MethodDelete:
			writeJSON(w, http.StatusOK, `{"_index":"items-a-2026.12","_id":"1","result":"deleted"}`)
		case strings.Contains(r.URL.Path, "_doc/"):
			mu.Lock()
			if q := r.URL.Query().Get("if_seq_no"); q != "" {
				sawIfSeqNo = q
				sawIfPrimTerm = r.URL.Query().Get("if_primary_term")
			}
			mu.Unlock()
			writeJSON(w, http.StatusOK, `{"_index":"items-a-2026.12","_id":"1","result":"created","_version":1,"_shards":{"total":1,"successful":1,"failed":0}}`)
		default:
			writeJSON(w, http.StatusOK, `{}`)
		}
	})

	ctx := context.Background()

	// Index ops
	assert.True(t, store.IndexExists(ctx, "items-1"))
	name, err := store.CreateEntityIndex(ctx, newTestEntity, "a")
	require.NoError(t, err)
	assert.Equal(t, "items-a-2026.12", name)

	indices, err := store.ListIndices(ctx, "items-*")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"items-1": 12, "items-2": 0}, indices)

	ack, err := store.DropIndex(ctx, "items-1")
	require.NoError(t, err)
	assert.True(t, ack)

	// CRUD
	ent := &testEntity{BaseEntity: entity.BaseEntity{Id: "1"}, Key: "a", Name: "Alice", Count: 5}
	_, err = store.Insert(ctx, ent)
	require.NoError(t, err)

	got, err := store.Get(ctx, newTestEntity, "1", "a")
	require.NoError(t, err)
	assert.Equal(t, "Alice", got.NAME())

	ok, err := store.Exists(ctx, newTestEntity, "1", "a")
	require.NoError(t, err)
	assert.True(t, ok)

	emptyList, err := store.List(ctx, newTestEntity, nil)
	require.NoError(t, err)
	assert.Empty(t, emptyList)

	list, err := store.List(ctx, newTestEntity, []string{"1"})
	require.NoError(t, err)
	assert.Len(t, list, 1)

	_, err = store.Update(ctx, ent)
	require.NoError(t, err)
	assert.True(t, sawSeqNoRequest, "get must request seq_no_primary_term=true")
	assert.Equal(t, "7", sawIfSeqNo, "Update must send if_seq_no for OCC")
	assert.Equal(t, "3", sawIfPrimTerm, "Update must send if_primary_term for OCC")

	_, err = store.Upsert(ctx, ent)
	require.NoError(t, err)

	require.NoError(t, store.SetField(ctx, newTestEntity, "1", "name", "Bob"))
	assert.Contains(t, sawUpdatePath, "/items-a-2026.12/_update/1")
	assert.JSONEq(t, `{"doc":{"name":"Bob"}}`, sawUpdateBody)

	require.NoError(t, store.Delete(ctx, newTestEntity, "1"))

	// ExecuteQuery
	docs, err := store.ExecuteQuery(ctx, "", `{"query":{"match_all":{}}}`)
	require.NoError(t, err)
	assert.Len(t, docs, 1)
}

func TestBulkPartialFailureReporting(t *testing.T) {
	store := newMockStore(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "_bulk") {
			b, _ := io.ReadAll(r.Body)
			reqLines := strings.Split(strings.TrimSpace(string(b)), "\n")
			items := make([]string, 0, len(reqLines)/2)
			for i := 0; i < len(reqLines); i += 2 {
				var meta map[string]map[string]any
				_ = json.Unmarshal([]byte(reqLines[i]), &meta)
				for action, fields := range meta {
					id, _ := fields["_id"].(string)
					if id == "bad" {
						items = append(items, fmt.Sprintf(`{%q:{"_index":"idx","_id":"bad","status":400,"error":{"type":"mapper_parsing_exception","reason":"failed to parse"}}}`, action))
					} else {
						items = append(items, fmt.Sprintf(`{%q:{"_index":"idx","_id":%q,"status":200}}`, action, id))
					}
				}
			}
			writeJSON(w, http.StatusOK, fmt.Sprintf(`{"took":1,"errors":true,"items":[%s]}`, strings.Join(items, ",")))
			return
		}
		writeJSON(w, http.StatusOK, `{}`)
	})

	ctx := context.Background()

	// BulkInsert partial failure
	entities := []entity.Entity{
		&testEntity{BaseEntity: entity.BaseEntity{Id: "good"}, Key: "a", Name: "OK"},
		&testEntity{BaseEntity: entity.BaseEntity{Id: "bad"}, Key: "a", Name: "Bad"},
	}
	affected, err := store.BulkInsert(ctx, entities)
	assert.Equal(t, int64(1), affected)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mapper_parsing_exception")
	assert.Contains(t, err.Error(), "bad")

	// BulkDelete partial failure
	affected, err = store.BulkDelete(ctx, newTestEntity, []string{"good", "bad"}, "a")
	assert.Equal(t, int64(1), affected)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "delete")

	// BulkSetFields partial failure
	affected, err = store.BulkSetFields(ctx, newTestEntity, "name", map[string]any{
		"good": "Updated",
		"bad":  "Failed",
	}, "a")
	assert.Equal(t, int64(1), affected)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "update")
}

func TestBulkSetFields_EscapesJSONAndPreservesTypes(t *testing.T) {
	var mu sync.Mutex
	var capturedLines []string

	store := newMockStore(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "_bulk") {
			b, _ := io.ReadAll(r.Body)
			reqLines := strings.Split(strings.TrimSpace(string(b)), "\n")
			n := len(reqLines) / 2
			items := make([]string, 0, n)
			for i := 0; i < n; i++ {
				items = append(items, fmt.Sprintf(`{"update":{"_index":"idx","_id":"%d","status":200}}`, i+1))
			}
			mu.Lock()
			capturedLines = append(capturedLines, reqLines...)
			mu.Unlock()
			writeJSON(w, http.StatusOK, fmt.Sprintf(`{"took":1,"errors":false,"items":[%s]}`, strings.Join(items, ",")))
			return
		}
		writeJSON(w, http.StatusOK, `{}`)
	})

	affected, err := store.BulkSetFields(context.Background(), newTestEntity, `evil","admin":true,"x":"`, map[string]any{
		"1": `hello","injected":true`,
		"2": 42,
	}, "a")
	require.NoError(t, err)
	assert.Equal(t, int64(2), affected)

	require.Len(t, capturedLines, 4)

	var seenNumber bool
	var seenEscaped bool
	for _, line := range []string{capturedLines[1], capturedLines[3]} {
		var payload map[string]map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &payload))
		doc := payload["doc"]
		assert.Len(t, doc, 1, "doc must contain exactly one field (no JSON injection)")
		val := doc[`evil","admin":true,"x":"`]
		switch v := val.(type) {
		case string:
			assert.Equal(t, `hello","injected":true`, v)
			seenEscaped = true
		case float64:
			assert.Equal(t, float64(42), v)
			seenNumber = true
		}
	}
	assert.True(t, seenEscaped)
	assert.True(t, seenNumber)
}

func TestQuerySetFields_PropagatesBulkErrorAndRaceSafety(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var cancelAfterSearch atomic.Bool
	store := newMockStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "_count"):
			writeJSON(w, http.StatusOK, `{"count":1}`)
		case strings.Contains(r.URL.Path, "_search"):
			writeJSON(w, http.StatusOK, `{"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_index":"items-a-2026.12","_id":"1","_source":{"id":"1","key":"a","name":"Alice"}}]}}`)
			if cancelAfterSearch.Load() {
				cancel()
			}
		case strings.Contains(r.URL.Path, "_bulk"):
			writeJSON(w, http.StatusInternalServerError, `{"error":{"type":"internal_error","reason":"boom"}}`)
		default:
			writeJSON(w, http.StatusOK, `{}`)
		}
	})

	// HTTP 500 _bulk failure must now propagate as an error from Query.SetFields
	_, err := store.Query(newTestEntity).SetFields(context.Background(), map[string]any{"name": "Bob"})
	require.Error(t, err, "SetFields must propagate HTTP 500 BulkUpdate errors")
	assert.Contains(t, err.Error(), "boom")

	// Cancelled context between Find and BulkUpdate must also propagate
	cancelAfterSearch.Store(true)
	_, err = store.Query(newTestEntity).SetFields(ctx, map[string]any{"name": "Bob"})
	require.ErrorIs(t, err, context.Canceled, "SetFields must propagate context cancellation from BulkUpdate")

	// Verify concurrent Find + String() under -race
	cancelAfterSearch.Store(false)
	bgCtx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _ = store.Query(newTestEntity).Filter(database.F("key").Eq("a")).Find(bgCtx)
			_ = store.String()
		}()
	}
	wg.Wait()
}
