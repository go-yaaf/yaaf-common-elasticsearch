package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elastic/go-elasticsearch/v9/esutil"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/logger"
)

const maxCollectedBulkErrors = 10

// bulkErrorCollector safely aggregates per-item bulk failures across workers.
type bulkErrorCollector struct {
	mu     sync.Mutex
	errs   []error
	failed int
}

func (c *bulkErrorCollector) add(action, docID string, res esutil.BulkIndexerResponseItem, err error) {
	if err != nil {
		logger.Error("OnFailure error: %s", err.Error())
	} else {
		logger.Error("OnFailure error: %s: %s", res.Error.Type, res.Error.Reason)
	}

	c.mu.Lock()
	c.failed++
	if len(c.errs) < maxCollectedBulkErrors {
		if err != nil {
			c.errs = append(c.errs, fmt.Errorf("bulk %s doc %s failed: %w", action, docID, err))
		} else {
			c.errs = append(c.errs, fmt.Errorf("bulk %s doc %s failed: %s: %s", action, docID, res.Error.Type, res.Error.Reason))
		}
	}
	c.mu.Unlock()
}

func (c *bulkErrorCollector) err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed == 0 {
		return nil
	}
	list := make([]error, len(c.errs), len(c.errs)+1)
	copy(list, c.errs)
	if c.failed > len(c.errs) {
		list = append(list, fmt.Errorf("... and %d more bulk item failures", c.failed-len(c.errs)))
	}
	return errors.Join(list...)
}

// region Bulk operations ----------------------------------------------------------------------------------------------

// BulkInsert inserts multiple entities in a batch operation.
func (dbs *ElasticStore) BulkInsert(ctx context.Context, entities []entity.Entity) (int64, error) {
	return dbs.bulkIndex(ctx, entities)
}

// BulkUpdate updates multiple entities in a batch operation.
func (dbs *ElasticStore) BulkUpdate(ctx context.Context, entities []entity.Entity) (int64, error) {
	return dbs.bulkIndex(ctx, entities)
}

// BulkUpsert updates or inserts multiple entities in a batch operation.
func (dbs *ElasticStore) BulkUpsert(ctx context.Context, entities []entity.Entity) (int64, error) {
	return dbs.bulkIndex(ctx, entities)
}

func (dbs *ElasticStore) bulkIndex(ctx context.Context, entities []entity.Entity) (int64, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(entities) == 0 {
		return 0, nil
	}

	var defaultIndex string
	for _, ent := range entities {
		if ent != nil {
			defaultIndex = indexName(ent.TABLE(), ent.KEY())
			break
		}
	}
	if defaultIndex == "" {
		return 0, nil
	}

	bi, err := dbs.getBulkIndexer(defaultIndex)
	if err != nil {
		return 0, err
	}

	var affected atomic.Int64
	var collector bulkErrorCollector
	successFunc := func(_ context.Context, _ esutil.BulkIndexerItem, _ esutil.BulkIndexerResponseItem) {
		affected.Add(1)
	}
	failureFunc := func(_ context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
		collector.add(item.Action, item.DocumentID, res, err)
	}

	var addErr error
	for _, ent := range entities {
		if ent == nil {
			continue
		}
		data, er := entity.Marshal(ent)
		if er != nil {
			logger.Error("bulk marshal error: %s", er.Error())
			if addErr == nil {
				addErr = er
			}
			continue
		}
		if err = bi.Add(ctx, esutil.BulkIndexerItem{
			Index:      indexName(ent.TABLE(), ent.KEY()),
			Action:     "index",
			DocumentID: ent.ID(),
			Body:       bytes.NewReader(data),
			OnSuccess:  successFunc,
			OnFailure:  failureFunc,
		}); err != nil {
			logger.Error("%s", err.Error())
			if addErr == nil {
				addErr = err
			}
			if ctx.Err() != nil {
				break
			}
		}
	}

	closeErr := bi.Close(ctx)
	return affected.Load(), errors.Join(closeErr, addErr, collector.err())
}

// BulkDelete deletes multiple entities by IDs in a batch operation.
func (dbs *ElasticStore) BulkDelete(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) (int64, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(entityIDs) == 0 {
		return 0, nil
	}

	index := indexName(factory().TABLE(), keys...)

	bi, err := dbs.getBulkIndexer(index)
	if err != nil {
		return 0, err
	}

	var affected atomic.Int64
	var collector bulkErrorCollector
	successFunc := func(_ context.Context, _ esutil.BulkIndexerItem, _ esutil.BulkIndexerResponseItem) {
		affected.Add(1)
	}
	failureFunc := func(_ context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
		collector.add(item.Action, item.DocumentID, res, err)
	}

	var addErr error
	for _, entId := range entityIDs {
		if err = bi.Add(ctx, esutil.BulkIndexerItem{
			Index:      index,
			Action:     "delete",
			DocumentID: entId,
			OnSuccess:  successFunc,
			OnFailure:  failureFunc,
		}); err != nil {
			logger.Error("%s", err.Error())
			if addErr == nil {
				addErr = err
			}
			if ctx.Err() != nil {
				break
			}
		}
	}

	closeErr := bi.Close(ctx)
	return affected.Load(), errors.Join(closeErr, addErr, collector.err())
}

// BulkSetFields updates a specific field of multiple entities in a single bulk operation.
// values maps entityId -> new field value.
func (dbs *ElasticStore) BulkSetFields(ctx context.Context, factory entity.EntityFactory, field string, values map[string]any, keys ...string) (int64, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(values) == 0 {
		return 0, nil
	}

	index := indexName(factory().TABLE(), keys...)

	bi, err := dbs.getBulkIndexer(index)
	if err != nil {
		return 0, err
	}

	var affected atomic.Int64
	var collector bulkErrorCollector
	successFunc := func(_ context.Context, _ esutil.BulkIndexerItem, _ esutil.BulkIndexerResponseItem) {
		affected.Add(1)
	}
	failureFunc := func(_ context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
		collector.add(item.Action, item.DocumentID, res, err)
	}

	var addErr error
	for id, val := range values {
		payload := map[string]any{
			"doc": map[string]any{
				field: val,
			},
		}
		data, er := json.Marshal(payload)
		if er != nil {
			logger.Error("bulk set fields marshal error: %s", er.Error())
			if addErr == nil {
				addErr = er
			}
			continue
		}
		if err = bi.Add(ctx, esutil.BulkIndexerItem{
			Index:      index,
			Action:     "update",
			DocumentID: id,
			Body:       bytes.NewReader(data),
			OnSuccess:  successFunc,
			OnFailure:  failureFunc,
		}); err != nil {
			logger.Error("%s", err.Error())
			if addErr == nil {
				addErr = err
			}
			if ctx.Err() != nil {
				break
			}
		}
	}

	closeErr := bi.Close(ctx)
	return affected.Load(), errors.Join(closeErr, addErr, collector.err())
}

// endregion

// region Datastore bulk helper methods --------------------------------------------------------------------------------

// getBulkIndexer creates a new Elasticsearch bulk indexer for the given default index.
func (dbs *ElasticStore) getBulkIndexer(indexName string) (esutil.BulkIndexer, error) {
	return esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
		Index:         indexName,       // The default index name
		Client:        dbs.esClient,    // The Elasticsearch client
		FlushInterval: 2 * time.Second, // The periodic flush interval
	})
}

//endregion
