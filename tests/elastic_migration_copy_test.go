// Test in memory datastore implementation tests
package test

import (
	"context"
	"fmt"
	es "github.com/go-yaaf/yaaf-common-elasticsearch/elasticsearch"
	_ "github.com/go-yaaf/yaaf-common/database"
	"github.com/stretchr/testify/require"
	"testing"
)

// region Test Suite setup & Teardown ----------------------------------------------------------------------------------

func TestMigration(t *testing.T) {
	skipCI(t)
	// Create Datastore
	uri := "elastic://localhost:9200"

	datastore, err := es.NewElasticStore(uri)
	require.NoError(t, err)
	ctx := context.Background()
	err = datastore.Ping(ctx, 5, 2)
	require.NoError(t, err)

	indices, err := datastore.ListIndices(ctx, "*")
	require.NoError(t, err)

	i := 0
	for k, v := range indices {
		i += 1
		fmt.Printf("%02d: %-30s: %d\n", i, k, v)
	}
}

// endregion
