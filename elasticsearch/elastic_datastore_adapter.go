package elasticsearch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	elastic "github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/typedapi/core/search"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types/enums/expandwildcard"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/go-yaaf/yaaf-common/utils"
)

const (
	esDocNotFound = "not found"

	// AGG_SUM is the aggregation name used for sum sub-aggregations.
	AGG_SUM = "sum"
	// AGG_AVG is the aggregation name used for average sub-aggregations.
	AGG_AVG = "avg"
	// AGG_MIN is the aggregation name used for minimum sub-aggregations.
	AGG_MIN = "min"
	// AGG_MAX is the aggregation name used for maximum sub-aggregations.
	AGG_MAX = "max"
)

var (
	errDocNotFound                     = errors.New(esDocNotFound)
	_              database.IDatastore = (*ElasticStore)(nil)
)

// normalizeContext returns context.Background() when ctx is nil.
func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// region Elastic store definitions ------------------------------------------------------------------------------------

// ElasticStore implements database.IDatastore backed by Elasticsearch.
type ElasticStore struct {
	tClient   *elastic.TypedClient // Typed Client
	esClient  *elastic.Client      // Low level client (for bulk and count operations)
	transport *http.Transport      // Owned HTTP transport for idle connection cleanup
	url       string
	URI       string // Redacted connection URI safe for logging/inspection
	rawURI    string // Unredacted connection URI retained internally for CloneDatastore
	mu        sync.RWMutex
	lastQuery string
}

// redactURI returns URI with any password replaced by "xxxxx".
func redactURI(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return raw
	}
	return u.Redacted()
}

func (dbs *ElasticStore) setLastQuery(q string) {
	dbs.mu.Lock()
	dbs.lastQuery = q
	dbs.mu.Unlock()
}

func (dbs *ElasticStore) getLastQuery() string {
	dbs.mu.RLock()
	q := dbs.lastQuery
	dbs.mu.RUnlock()
	return q
}

// Resolve index pattern from entity class name
func indexPattern(ef entity.EntityFactory, keys ...string) (pattern string) {
	accountId := ""
	if len(keys) > 0 {
		accountId = keys[0]
	}
	return indexPatternFromTable(ef().TABLE(), accountId)
}

// Resolve index pattern from entity class name
func indexPatternFromTable(tableName string, keys ...string) (pattern string) {
	shard := ""
	if len(keys) > 0 {
		shard = keys[0]
	}
	// Custom tables conversion
	table := tableName
	idx := strings.Index(table, "-{")
	if idx > 0 {
		table = table[0:idx]
	}

	if len(shard) == 0 {
		return fmt.Sprintf("%s-*", table)
	}
	return fmt.Sprintf("%s-%s-*", table, shard)
}

// Resolve index name from entity class name
// Replace templates: {accountId}, {year}, {month}, {YYYY.MM}, {YYYY}, {MM}
func indexName(table string, keys ...string) string {
	accountId := ""
	if len(keys) > 0 {
		accountId = keys[0]
	}

	now := time.Now()
	year := now.Format("2006")
	month := now.Format("01")

	replacer := strings.NewReplacer(
		"{accountId}", accountId,
		"{year}", year,
		"{month}", month,
		"{YYYY.MM}", year+"."+month,
		"{YYYY}", year,
		"{MM}", month,
	)
	return replacer.Replace(table)
}

// newClonedTransport clones http.DefaultTransport when possible, or creates a
// transport with Go standard-library default timeouts.
func newClonedTransport() *http.Transport {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		return dt.Clone()
	}
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// retryBackoff computes a race-free exponential backoff duration for the given retry attempt.
func retryBackoff(i int) time.Duration {
	b := backoff.NewExponentialBackOff()
	d := b.NextBackOff()
	for attempt := 1; attempt < i && attempt < 10; attempt++ {
		d = b.NextBackOff()
	}
	return d
}

// NewElasticStore is a factory method that creates a new Elasticsearch IDatastore.
func NewElasticStore(URI string) (db database.IDatastore, err error) {
	// Get list of hosts
	hosts := getHostsFromEnvironment()
	user := ""
	pwd := ""

	if len(hosts) == 0 {
		hosts, user, pwd, err = parseElasticUrl(URI)
		if err != nil {
			return nil, err
		}
	}
	if len(hosts) == 0 {
		return nil, errors.New("no elasticsearch hosts configured")
	}

	transport := newClonedTransport()
	clientConfig := elastic.Config{
		Addresses: hosts,
		Username:  user,
		Password:  pwd,
		Transport: transport,

		// Retry on 429 TooManyRequests and transient gateway statuses
		RetryOnStatus: []int{502, 503, 504, 429},

		// Race-free exponential backoff: each call computes its own backoff duration.
		RetryBackoff: retryBackoff,

		// Retry up to 5 attempts
		MaxRetries: 5,
	}

	dataStore := &ElasticStore{
		url:       hosts[0],
		URI:       redactURI(URI),
		rawURI:    URI,
		transport: transport,
	}

	// Get es client for bulk and count operations
	esClient, er := elastic.NewClient(clientConfig)
	if er != nil {
		transport.CloseIdleConnections()
		return nil, er
	}
	dataStore.esClient = esClient

	// Get typed client for typed API operations
	typedClient, er := elastic.NewTypedClient(clientConfig)
	if er != nil {
		transport.CloseIdleConnections()
		return nil, er
	}
	dataStore.tClient = typedClient

	return dataStore, nil
}

// Get elasticsearch hosts from ELASTICSEARCH_HOSTS environment variable.
func getHostsFromEnvironment() []string {
	hosts := os.Getenv("ELASTICSEARCH_HOSTS")
	if len(hosts) == 0 {
		return nil
	}

	list := strings.Split(hosts, ",")
	result := make([]string, 0, len(list))
	for _, host := range list {
		trimmed := strings.TrimSpace(host)
		if len(trimmed) == 0 {
			continue
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
			result = append(result, trimmed)
		} else {
			result = append(result, "https://"+trimmed)
		}
	}
	return result
}

// Parse elasticsearch connection URI.
func parseElasticUrl(URI string) (hosts []string, user string, pwd string, err error) {
	if len(strings.TrimSpace(URI)) == 0 {
		URI = "elastic://localhost:9200"
	}

	uri, parseErr := url.Parse(strings.TrimSpace(URI))
	if parseErr != nil {
		return nil, "", "", parseErr
	}

	host := uri.Host
	if len(host) == 0 {
		return nil, "", "", fmt.Errorf("missing host in elasticsearch URI")
	}

	schema := strings.ToLower(uri.Scheme)

	if uri.User != nil {
		user = uri.User.Username()
		pwd, _ = uri.User.Password()
	}

	var hostUrl string
	switch schema {
	case "elastics", "https":
		hostUrl = "https://" + host
	case "elastic", "http":
		hostUrl = "http://" + host
	default:
		return nil, "", "", fmt.Errorf("unsupported elasticsearch schema: %s", schema)
	}

	return []string{hostUrl}, user, pwd, nil
}

// endregion

// region Factory and connectivity methods for Datastore ---------------------------------------------------------------

// Ping tests database connectivity for retries number of times with interval (in seconds) between retries.
func (dbs *ElasticStore) Ping(ctx context.Context, retries uint, interval uint) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	if retries == 0 {
		retries = 1
	}
	if retries > 10 {
		retries = 10
	}
	if interval > 60 {
		interval = 60
	}

	duration := time.Second * time.Duration(interval)

	for try := uint(1); try <= retries; try++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		res, err := dbs.tClient.Ping().Perform(ctx)
		if res != nil && res.Body != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
			_ = res.Body.Close()
		}

		if err != nil {
			logger.Warn("ping to elasticsearch failed: %s try %d of %d", err.Error(), try, retries)
		} else if res != nil && res.StatusCode == http.StatusOK {
			return nil
		} else {
			logger.Warn("ping to elasticsearch failed, try %d of %d", try, retries)
		}

		if try < retries {
			timer := time.NewTimer(duration)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("could not establish elasticsearch connection to: %s", dbs.url)
}

// Close closes idle connections held by the datastore's HTTP transport.
func (dbs *ElasticStore) Close() error {
	if dbs.transport != nil {
		dbs.transport.CloseIdleConnections()
	}
	return nil
}

// CloneDatastore returns a new ElasticStore instance configured with the same URI.
func (dbs *ElasticStore) CloneDatastore() (database.IDatastore, error) {
	return NewElasticStore(dbs.rawURI)
}

//endregion

// region Datastore Basic CRUD methods ----------------------------------------------------------------------------

// Get retrieves a single entity by ID.
func (dbs *ElasticStore) Get(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (entity.Entity, error) {
	ctx = normalizeContext(ctx)
	pattern := indexPattern(factory, keys...)
	entity := factory()

	data, _, _, _, err := dbs.get(ctx, pattern, entityID)
	if err != nil {
		return nil, err
	}
	if jer := json.Unmarshal(data, &entity); jer != nil {
		return nil, jer
	}
	return entity, nil
}

// List retrieves multiple entities by IDs.
func (dbs *ElasticStore) List(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) ([]entity.Entity, error) {
	ctx = normalizeContext(ctx)
	if len(entityIDs) == 0 {
		return []entity.Entity{}, nil
	}

	pattern := indexPattern(factory, keys...)
	size := 10000

	req := &search.Request{
		Size: &size,
		Query: &types.Query{
			Ids: &types.IdsQuery{Values: entityIDs},
		},
	}

	res, err := dbs.tClient.Search().
		Index(pattern).
		ExpandWildcards(expandwildcard.All).
		AllowNoIndices(true).
		Request(req).Do(ctx)
	if err != nil {
		return nil, ElasticError(err)
	}
	if res == nil {
		return []entity.Entity{}, nil
	}

	result := make([]entity.Entity, 0, len(res.Hits.Hits))
	for _, hit := range res.Hits.Hits {
		entity := factory()
		if jer := json.Unmarshal(hit.Source_, &entity); jer == nil {
			result = append(result, entity)
		}
	}

	return result, nil
}

// Exists checks if an entity exists by ID.
func (dbs *ElasticStore) Exists(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (bool, error) {
	ctx = normalizeContext(ctx)
	pattern := indexPattern(factory, keys...)
	return dbs.exists(ctx, pattern, entityID)
}

// Insert indexes a new entity.
func (dbs *ElasticStore) Insert(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	ctx = normalizeContext(ctx)
	index := indexName(ent.TABLE(), ent.KEY())
	if _, err := dbs.tClient.Index(index).Id(ent.ID()).Request(ent).Do(ctx); err != nil {
		return nil, ElasticError(err)
	}
	return ent, nil
}

// Update updates an existing entity only if the document exists, using optimistic concurrency control.
func (dbs *ElasticStore) Update(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	ctx = normalizeContext(ctx)
	pattern := indexPatternFromTable(ent.TABLE(), ent.KEY())
	_, index, seqNo, primaryTerm, err := dbs.get(ctx, pattern, ent.ID())
	if err != nil {
		if errors.Is(err, errDocNotFound) {
			return nil, fmt.Errorf("document: %s does not exist in index pattern: %s", ent.ID(), pattern)
		}
		return nil, err
	}
	req := dbs.tClient.Index(index).Id(ent.ID()).Request(ent)
	if seqNo != nil && primaryTerm != nil {
		req = req.IfSeqNo(strconv.FormatInt(*seqNo, 10)).IfPrimaryTerm(strconv.FormatInt(*primaryTerm, 10))
	}
	if _, er := req.Do(ctx); er != nil {
		return nil, ElasticError(er)
	}
	return ent, nil
}

// Upsert updates an entity if it exists, or creates it if it does not.
func (dbs *ElasticStore) Upsert(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	ctx = normalizeContext(ctx)
	pattern := indexPatternFromTable(ent.TABLE(), ent.KEY())
	index := indexName(ent.TABLE(), ent.KEY())

	if _, idx, _, _, err := dbs.get(ctx, pattern, ent.ID()); err == nil {
		index = idx
	} else if !errors.Is(err, errDocNotFound) {
		return nil, err
	}

	if _, err := dbs.tClient.Index(index).Id(ent.ID()).Request(ent).Do(ctx); err != nil {
		return nil, ElasticError(err)
	}
	return ent, nil
}

// Delete removes an entity by ID and shard (key).
func (dbs *ElasticStore) Delete(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) error {
	ctx = normalizeContext(ctx)
	pattern := indexPattern(factory, keys...)
	_, index, _, _, err := dbs.get(ctx, pattern, entityID)
	if err != nil {
		return err
	}
	ok, er := dbs.tClient.Delete(index, entityID).IsSuccess(ctx)
	if er != nil {
		return ElasticError(er)
	}
	if !ok {
		return fmt.Errorf("delete document: %s from index: %s success result is false", entityID, index)
	}
	return nil
}

// SetField updates a single field of the document atomically using the Elasticsearch Update API.
func (dbs *ElasticStore) SetField(ctx context.Context, factory entity.EntityFactory, entityID string, field string, value any, keys ...string) (err error) {
	fields := map[string]any{field: value}
	return dbs.SetFields(ctx, factory, entityID, fields, keys...)
}

// SetFields updates multiple fields of the document atomically using the Elasticsearch partial Update API.
func (dbs *ElasticStore) SetFields(ctx context.Context, factory entity.EntityFactory, entityID string, fields map[string]any, keys ...string) (err error) {
	ctx = normalizeContext(ctx)
	pattern := indexPattern(factory, keys...)
	_, index, _, _, err := dbs.get(ctx, pattern, entityID)
	if err != nil {
		return err
	}
	if len(fields) == 0 {
		return nil
	}
	if _, er := dbs.tClient.Update(index, entityID).Doc(fields).Do(ctx); er != nil {
		return ElasticError(er)
	}
	return nil
}

// Query is a factory method that returns a new IQuery builder for the given entity factory.
func (dbs *ElasticStore) Query(factory entity.EntityFactory) database.IQuery {
	return &elasticDatastoreQuery{
		dbs:        dbs,
		factory:    factory,
		allFilters: make([][]database.QueryFilter, 0),
		anyFilters: make([][]database.QueryFilter, 0),
		ascOrders:  make([]string, 0),
		descOrders: make([]string, 0),
		callbacks:  make([]func(in entity.Entity) entity.Entity, 0),
		limit:      100,
		page:       0,
	}
}

// String returns the last query DSL executed on this store.
func (dbs *ElasticStore) String() string {
	return dbs.getLastQuery()
}

// endregion

// region Datastore Index methods --------------------------------------------------------------------------------------

// IndexExists reports whether the named index exists.
func (dbs *ElasticStore) IndexExists(ctx context.Context, indexName string) bool {
	ctx = normalizeContext(ctx)
	exists, err := dbs.tClient.Indices.Exists(indexName).IsSuccess(ctx)
	if err != nil {
		return false
	}
	return exists
}

// CreateIndex creates an index without explicit field mapping.
func (dbs *ElasticStore) CreateIndex(ctx context.Context, indexName string) (string, error) {
	ctx = normalizeContext(ctx)
	res, err := dbs.tClient.Indices.Create(indexName).Do(ctx)
	if err != nil {
		return "", ElasticError(err)
	}
	return res.Index, nil
}

// CreateEntityIndex creates an index template with entity field mappings and creates the index.
func (dbs *ElasticStore) CreateEntityIndex(ctx context.Context, factory entity.EntityFactory, key string) (string, error) {
	ctx = normalizeContext(ctx)
	if factory == nil {
		return "", errors.New("entity factory is nil")
	}
	ent := factory()
	if ent == nil {
		return "", errors.New("entity factory returned nil")
	}
	idxName := ent.TABLE()

	// Create index template
	indexTemplate, err := dbs.createEntityIndexTemplate(factory)
	if err != nil {
		return "", err
	}
	tmplName := idxName
	if idx := strings.Index(tmplName, "{"); idx >= 0 {
		tmplName = tmplName[:idx]
	}

	res, er := dbs.tClient.Indices.PutIndexTemplate(tmplName).Raw(strings.NewReader(indexTemplate)).Do(ctx)
	if er != nil {
		return "", ElasticError(er)
	}
	logger.Info("Ack: %v", res.Acknowledged)

	// Create index
	idxName = indexName(idxName, key)
	return dbs.CreateIndex(ctx, idxName)
}

// ListIndices returns a map of index names to document counts matching the pattern.
func (dbs *ElasticStore) ListIndices(ctx context.Context, pattern string) (map[string]int, error) {
	ctx = normalizeContext(ctx)
	resp, err := dbs.tClient.Cat.Indices().Do(ctx)
	if err != nil {
		return nil, ElasticError(err)
	}
	result := make(map[string]int, len(resp))
	for _, idx := range resp {
		if idx.Index == nil {
			continue
		}
		index := *idx.Index
		if utils.StringUtils().WildCardMatch(index, pattern) {
			if idx.DocsCount == nil {
				result[index] = 0
				continue
			}
			if count, er := strconv.Atoi(*idx.DocsCount); er != nil {
				result[index] = 0
			} else {
				result[index] = count
			}
		}
	}
	return result, nil
}

// DropIndex deletes the named index.
func (dbs *ElasticStore) DropIndex(ctx context.Context, indexName string) (ack bool, err error) {
	ctx = normalizeContext(ctx)
	ack, err = dbs.tClient.Indices.Delete(indexName).IsSuccess(ctx)
	if err != nil {
		return false, ElasticError(err)
	}
	return ack, nil
}

// Internal Get a single entity by ID along with its index, sequence number, and primary term.
func (dbs *ElasticStore) get(ctx context.Context, pattern, entityID string) ([]byte, string, *int64, *int64, error) {
	req := &search.Request{
		Query: &types.Query{
			Ids: &types.IdsQuery{Values: []string{entityID}},
		},
	}

	res, err := dbs.tClient.Search().
		Index(pattern).
		ExpandWildcards(expandwildcard.All).
		Request(req).
		SeqNoPrimaryTerm(true).
		Do(ctx)
	if err != nil {
		return nil, "", nil, nil, ElasticError(err)
	}
	if res == nil || len(res.Hits.Hits) == 0 {
		return nil, "", nil, nil, errDocNotFound
	}

	hit := res.Hits.Hits[0]
	return hit.Source_, hit.Index_, hit.SeqNo_, hit.PrimaryTerm_, nil
}

// Internal Exists checks if entity exists by ID
func (dbs *ElasticStore) exists(ctx context.Context, pattern, entityID string) (bool, error) {
	_, index, _, _, err := dbs.get(ctx, pattern, entityID)
	if err != nil {
		if errors.Is(err, errDocNotFound) {
			return false, nil
		}
		return false, err
	}
	return len(index) > 0, nil
}

//endregion

// region Datastore native operations ----------------------------------------------------------------------------------

// ExecuteQuery executes a native Elasticsearch JSON query and returns matching documents or aggregations.
func (dbs *ElasticStore) ExecuteQuery(ctx context.Context, source string, query string, _ ...any) ([]entity.Json, error) {
	ctx = normalizeContext(ctx)
	r := strings.NewReader(query)

	if len(source) == 0 {
		source = "*"
	}

	res, err := dbs.tClient.Search().Index(source).Raw(r).Do(ctx)
	if err != nil {
		return nil, ElasticError(err)
	}
	if res == nil {
		return []entity.Json{}, nil
	}

	// If it is aggregated query, return list of aggregations
	if len(res.Aggregations) > 0 {
		result := make(entity.Json, len(res.Aggregations))
		for k, v := range res.Aggregations {
			result[k] = v
		}
		return []entity.Json{result}, nil
	}

	// If it is a standard query, iterate over the Hits:
	results := make([]entity.Json, 0, len(res.Hits.Hits))
	for _, hit := range res.Hits.Hits {
		result := entity.Json{}
		if jer := json.Unmarshal(hit.Source_, &result); jer != nil {
			return nil, jer
		}
		results = append(results, result)
	}
	return results, nil
}

//endregion
