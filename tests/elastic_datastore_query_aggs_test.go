// Test in memory datastore implementation tests
package test

import (
	"context"
	"fmt"
	es "github.com/go-yaaf/yaaf-common-elasticsearch/elasticsearch"
	. "github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"testing"
	"time"
)

type DatastoreQueryAggregationsTestSuite struct {
	suite.Suite
	sut IDatastore
}

// region Test Suite setup & Teardown ----------------------------------------------------------------------------------

func TestDatastoreQueryAggregationsTestSuite(t *testing.T) {
	skipCI(t)
	suite.Run(t, new(DatastoreQueryAggregationsTestSuite))
}

// SetupSuite will run once when the test suite begins
func (s *DatastoreQueryAggregationsTestSuite) SetupSuite() {

	// Create Datastore
	datastore, err := es.NewElasticStore("")
	require.NoError(s.T(), err)
	s.sut = datastore

	err = s.sut.Ping(context.Background(), 5, 2)
	require.NoError(s.T(), err)

	//s.createEntityIndex()
	//s.bulkInsertDocuments()
}

func (s *DatastoreQueryAggregationsTestSuite) createEntityIndex() {
	idxName, err := s.sut.CreateEntityIndex(context.Background(), NewHero, "disney")
	require.NoError(s.T(), err)
	fmt.Println(idxName)
}

// TearDownSuite will be called on test suite completion
func (s *DatastoreQueryAggregationsTestSuite) TearDownSuite() {

	//s.removeAllIndices()
	s.T().Log("Done")
}

func (s *DatastoreQueryAggregationsTestSuite) bulkInsertDocuments() {
	list := GetRandomListOfHeroes(10000)
	total, err := s.sut.BulkInsert(context.Background(), list)
	require.NoError(s.T(), err)
	logger.Info("%d documents added", total)

	// Wait some time for the indexing to complete
	time.Sleep(10 * time.Second)
}

func (s *DatastoreQueryAggregationsTestSuite) removeAllIndices() {
	// List indices
	ctx := context.Background()
	indices, err := s.sut.ListIndices(ctx, "hero-*")
	require.NoError(s.T(), err)

	for name := range indices {
		ok, er := s.sut.DropIndex(ctx, name)
		require.NoError(s.T(), er)
		require.True(s.T(), ok)
	}

}

// endregion

// region Test Query Operations ----------------------------------------------------------------------------------------

func (s *DatastoreQueryAggregationsTestSuite) TestQuery() {
	//s.singleValueAggregation()
	//s.groupCountAggregation()
	//s.groupAggregation()
	//s.countHistogram()
	//s.countHistogramAuto()
	//s.sumHistogram()
	//s.minHistogram()
	//s.maxHistogram()
	//s.avgHistogram()
	s.nativeQuery()
}

func (s *DatastoreQueryAggregationsTestSuite) singleValueAggregation() {
	ctx := context.Background()

	total, err := s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).Aggregation(ctx, "strength", "count")
	require.NoError(s.T(), err)
	fmt.Println(total, "total count")

	total, err = s.sut.Query(NewHero).MatchAll(F("color").Eq("black")).Aggregation(ctx, "strength", "count", "a")
	require.NoError(s.T(), err)
	fmt.Println(total, "total black in key=a")

	total, err = s.sut.Query(NewHero).MatchAll(F("color").Eq("black")).Aggregation(ctx, "strength", "avg")
	require.NoError(s.T(), err)
	fmt.Println(total, "average strength of black")

	total, err = s.sut.Query(NewHero).MatchAll(F("color").Eq("black")).Aggregation(ctx, "strength", "min")
	require.NoError(s.T(), err)
	fmt.Println(total, "min strength of black")

	total, err = s.sut.Query(NewHero).MatchAll(F("color").Eq("black")).Aggregation(ctx, "strength", "max")
	require.NoError(s.T(), err)
	fmt.Println(total, "max strength of black")

	total, err = s.sut.Query(NewHero).MatchAll(F("color").Eq("black")).Aggregation(ctx, "strength", "sum")
	require.NoError(s.T(), err)
	fmt.Println(total, "sum strength of black")

}

func (s *DatastoreQueryAggregationsTestSuite) groupCountAggregation() {
	ctx := context.Background()
	result, total, err := s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).GroupCount(ctx, "color")
	require.NoError(s.T(), err)
	for k, v := range result {
		fmt.Println(k, ": ", v)
	}
	fmt.Println(total)

	result, total, err = s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).GroupCount(ctx, "brain")
	require.NoError(s.T(), err)
	for k, v := range result {
		fmt.Println(k, ": ", v)
	}
	fmt.Println(total)
}

func (s *DatastoreQueryAggregationsTestSuite) groupAggregation() {
	ctx := context.Background()
	result, total, err := s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).GroupAggregation(ctx, "brain", "sum")
	require.NoError(s.T(), err)
	for k, v := range result {
		fmt.Println(k, ": ", v)
	}
	fmt.Println(total)

	result, total, err = s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).GroupAggregation(ctx, "num", "avg")
	require.NoError(s.T(), err)
	for k, v := range result {
		fmt.Println(k, ": ", v)
	}
	fmt.Println(total)
}

func (s *DatastoreQueryAggregationsTestSuite) countHistogram() {
	result, total, err := s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).Histogram(context.Background(), "color", "count", "createdOn", time.Hour*24*7)
	require.NoError(s.T(), err)
	fmt.Println(total)
	for k, v := range result {
		fmt.Println(k, ": ", v)
	}
}

func (s *DatastoreQueryAggregationsTestSuite) countHistogramAuto() {

	// Histogram with auto-interval of 20
	result, total, err := s.sut.Query(NewHero).
		MatchAll(F("key").Eq("a")).
		Limit(3).
		Histogram(context.Background(), "color", "count", "createdOn", 0)
	require.NoError(s.T(), err)
	fmt.Println(total)
	for k, v := range result {
		fmt.Println(k, ": ", v)
	}
}

func (s *DatastoreQueryAggregationsTestSuite) sumHistogram() {

	q := s.sut.Query(NewHero)
	result, total, err := q.MatchAll(F("key").Eq("a")).Histogram(context.Background(), "brain", es.AGG_SUM, "createdOn", time.Hour*24)
	require.NoError(s.T(), err)

	str := q.ToString()
	require.NotEmptyf(s.T(), str, "query is empty")

	for k, v := range result {
		fmt.Println(k, " Sum: ", v)
	}
	fmt.Println("SUM total", total, "------------------------------")
}

func (s *DatastoreQueryAggregationsTestSuite) minHistogram() {
	result, total, err := s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).Histogram(context.Background(), "brain", es.AGG_MIN, "createdOn", time.Hour*24)
	require.NoError(s.T(), err)
	for k, v := range result {
		fmt.Println(k, " Min: ", v)
	}
	fmt.Println("MIN total", total, "------------------------------")
}

func (s *DatastoreQueryAggregationsTestSuite) maxHistogram() {
	result, total, err := s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).Histogram(context.Background(), "brain", es.AGG_MAX, "createdOn", time.Hour*24)
	require.NoError(s.T(), err)
	for k, v := range result {
		fmt.Println(k, " Max: ", v)
	}
	fmt.Println("MAX total", total, "------------------------------")
}

func (s *DatastoreQueryAggregationsTestSuite) avgHistogram() {
	result, total, err := s.sut.Query(NewHero).MatchAll(F("key").Eq("a")).Histogram(context.Background(), "brain", es.AGG_AVG, "createdOn", time.Hour*24)
	require.NoError(s.T(), err)
	for k, v := range result {
		fmt.Println(k, " Avg: ", v)
	}
	fmt.Println("AVG total", total, "------------------------------")
}

func (s *DatastoreQueryAggregationsTestSuite) nativeQuery() {

	//kql := `{"aggregations":{"0":{"aggregations":{"sum":{"sum":{"field":"brain"}}},"date_histogram":{"field":"createdOn","fixed_interval":"1d"}}},"query":{"bool":{"filter":[{"term":{"key":{"value":"a"}}}]}},"size":0}`

	kql := `{"aggregations":{"0":{"aggregations":{"sum":{"sum":{"field":"score"}}},"date_histogram":{"field":"createdOn","fixed_interval":"1d"}}},"query":{"bool":{"filter":[{"term":{"ruleType":{"value":"1"}}}]}},"size":0}`

	res, err := s.sut.ExecuteQuery(context.Background(), "", kql)
	require.NoError(s.T(), err)

	require.NotNilf(s.T(), res, "result is empty")
}

// endregion

/*
{"aggregations":{"0":{"aggregations":{"sum":{"sum":{"field":"brain"}}},"date_histogram":{"field":"createdOn","fixed_interval":"1d"}}},"query":{"bool":{"filter":[{"term":{"key":{"value":"a"}}}]}},"size":0}
*/
