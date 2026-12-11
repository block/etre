// Copyright 2017-2020, Square, Inc.

package api_test

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/square/etre"
	"github.com/square/etre/api"
	"github.com/square/etre/auth"
	"github.com/square/etre/config"
	"github.com/square/etre/entity"
	"github.com/square/etre/metrics"
	"github.com/square/etre/query"
	"github.com/square/etre/test"
	"github.com/square/etre/test/mock"
)

func TestQueryBasic(t *testing.T) {
	// Test the most basic GET /entities?query=Q, no filter options
	var gotQuery query.Query
	var gotFilter etre.QueryFilter
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			gotQuery = q
			gotFilter = f
			return mock.DoStreamEntities(testEntitiesWithObjectIDs, nil)
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	q := "host=local"
	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape(q)

	var gotEntities []etre.Entity
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotEntities)
	require.NoError(t, err)

	assert.Equal(t, http.StatusOK, statusCode)
	expectQuery, _ := query.Translate(q)
	assert.Equal(t, expectQuery, gotQuery)

	expectFilter := etre.QueryFilter{}
	assert.Equal(t, expectFilter, gotFilter)

	fixInt64(gotEntities) // JSON float64(_rev) ->, int64(_rev)
	assert.Equal(t, testEntities, gotEntities)

	// -- Metrics -----------------------------------------------------------
	expectMetrics := []mock.MetricMethodArgs{
		{Method: "EntityType", StringVal: entityType},
		{Method: "Inc", Metric: metrics.Query, IntVal: 1},
		{Method: "Inc", Metric: metrics.Read, IntVal: 1},
		{Method: "Inc", Metric: metrics.ReadQuery, IntVal: 1},
		{Method: "Val", Metric: metrics.Labels, IntVal: 1},                 // label in query
		{Method: "IncLabel", Metric: metrics.LabelRead, StringVal: "host"}, // label in query
		{Method: "Val", Metric: metrics.ReadMatch, IntVal: 3},              // len(testEntities)
		{Method: "Val", Metric: metrics.LatencyMs, IntVal: 0},
	}
	fixLatencyMetric(t, 150, expectMetrics, server.metricsrec.Called)
	assert.Equal(t, expectMetrics, server.metricsrec.Called)

	// -- Auth -----------------------------------------------------------
	require.Len(t, server.auth.AuthenticateArgs, 1)
	assert.Equal(t, []mock.AuthorizeArgs{{
		Action: auth.Action{Op: auth.OP_READ, EntityType: entityType},
		Caller: auth.Caller{Name: "test", MetricGroups: []string{"test"}},
	}}, server.auth.AuthorizeArgs)

	// ----------------------------------------------------------------------
	// Multi-label query
	// ----------------------------------------------------------------------
	server.metricsrec.Reset()
	server.auth.Reset()

	q = "host=local,env=production"
	etreurl = server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape(q)

	statusCode, err = test.MakeHTTPRequest("GET", etreurl, nil, &gotEntities)
	require.NoError(t, err)

	assert.Equal(t, http.StatusOK, statusCode)

	expectQuery, _ = query.Translate(q)
	assert.Equal(t, expectQuery, gotQuery)

	expectFilter = etre.QueryFilter{}
	assert.Equal(t, expectFilter, gotFilter)

	// Don't care about the return from the mock store, that was tested above

	// -- Metrics -----------------------------------------------------------
	expectMetrics = []mock.MetricMethodArgs{
		{Method: "EntityType", StringVal: entityType},
		{Method: "Inc", Metric: metrics.Query, IntVal: 1},
		{Method: "Inc", Metric: metrics.Read, IntVal: 1},
		{Method: "Inc", Metric: metrics.ReadQuery, IntVal: 1},
		{Method: "Val", Metric: metrics.Labels, IntVal: 2},                 // label in query
		{Method: "IncLabel", Metric: metrics.LabelRead, StringVal: "host"}, // label in query
		{Method: "IncLabel", Metric: metrics.LabelRead, StringVal: "env"},  // label in query
		{Method: "Val", Metric: metrics.ReadMatch, IntVal: 3},              // len(testEntities)
		{Method: "Val", Metric: metrics.LatencyMs, IntVal: 0},
	}
	fixLatencyMetric(t, 150, expectMetrics, server.metricsrec.Called)
	assert.Equal(t, expectMetrics, server.metricsrec.Called)

	// -- Auth -----------------------------------------------------------
	require.Len(t, server.auth.AuthenticateArgs, 1)
	assert.Equal(t, []mock.AuthorizeArgs{{
		Action: auth.Action{Op: auth.OP_READ, EntityType: entityType},
		Caller: auth.Caller{Name: "test", MetricGroups: []string{"test"}},
	}}, server.auth.AuthorizeArgs)

	// ----------------------------------------------------------------------
	// Single-label exists query
	// ----------------------------------------------------------------------
	server.metricsrec.Reset()
	server.auth.Reset()

	q = "active"
	etreurl = server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape(q)

	statusCode, err = test.MakeHTTPRequest("GET", etreurl, nil, &gotEntities)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, statusCode)

	expectQuery, _ = query.Translate(q)
	assert.Equal(t, expectQuery, gotQuery)

	expectFilter = etre.QueryFilter{}
	assert.Equal(t, expectFilter, gotFilter)

	// Don't care about the return from the mock store, that was tested above

	// -- Metrics -----------------------------------------------------------
	expectMetrics = []mock.MetricMethodArgs{
		{Method: "EntityType", StringVal: entityType},
		{Method: "Inc", Metric: metrics.Query, IntVal: 1},
		{Method: "Inc", Metric: metrics.Read, IntVal: 1},
		{Method: "Inc", Metric: metrics.ReadQuery, IntVal: 1},
		{Method: "Val", Metric: metrics.Labels, IntVal: 1},                   // label in query
		{Method: "IncLabel", Metric: metrics.LabelRead, StringVal: "active"}, // label in query
		{Method: "Val", Metric: metrics.ReadMatch, IntVal: 3},                // len(testEntities)
		{Method: "Val", Metric: metrics.LatencyMs, IntVal: 0},
	}
	fixLatencyMetric(t, 150, expectMetrics, server.metricsrec.Called)
	assert.Equal(t, expectMetrics, server.metricsrec.Called)

	// -- Auth -----------------------------------------------------------
	require.Len(t, server.auth.AuthenticateArgs, 1)
	assert.Equal(t, []mock.AuthorizeArgs{{
		Action: auth.Action{Op: auth.OP_READ, EntityType: entityType},
		Caller: auth.Caller{Name: "test", MetricGroups: []string{"test"}},
	}}, server.auth.AuthorizeArgs)
}

func TestQueryNoMatches(t *testing.T) {
	// Test when GET /entities?query=Q matches no queries. This is simulated by
	// returning an empty list of entities in the mock func below. The HTTP response
	// is still 200 OK in this case because there's no error.
	var gotQuery query.Query
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			gotQuery = q
			return mock.DoStreamEntities(nil, nil)
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	q := "host=local"
	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape(q)

	var gotEntities []etre.Entity
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotEntities)
	require.NoError(t, err)

	// HTTP response is still 200 OK because query was ok, there just weren't
	// any matching queries
	assert.Equal(t, http.StatusOK, statusCode)

	expectQuery, _ := query.Translate(q)
	assert.Equal(t, expectQuery, gotQuery)

	// Empty result, no matching queries
	assert.Empty(t, gotEntities)

	// -- Metrics -----------------------------------------------------------
	expectMetrics := []mock.MetricMethodArgs{
		{Method: "EntityType", StringVal: entityType},
		{Method: "Inc", Metric: metrics.Query, IntVal: 1},
		{Method: "Inc", Metric: metrics.Read, IntVal: 1},
		{Method: "Inc", Metric: metrics.ReadQuery, IntVal: 1},
		{Method: "Val", Metric: metrics.Labels, IntVal: 1},
		{Method: "IncLabel", Metric: metrics.LabelRead, StringVal: "host"},
		{Method: "Val", Metric: metrics.ReadMatch, IntVal: 0}, // no matching queries
		{Method: "Val", Metric: metrics.LatencyMs, IntVal: 0},
	}
	fixLatencyMetric(t, 150, expectMetrics, server.metricsrec.Called)
	assert.Equal(t, expectMetrics, server.metricsrec.Called)
}

// --------------------------------------------------------------------------
// Errors
// --------------------------------------------------------------------------

func TestQueryErrorsDatabaseError(t *testing.T) {
	// Test that GET /entities/:type?query=Q handles a database error correctly.
	// Db errors (and only db errors return HTTP 503 "Service Unavailable".
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			return mock.DoStreamEntities(nil, entity.DbError{Err: fmt.Errorf("fake error"), Type: "db-read"})
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b")

	var gotError etre.Error
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)

	assert.Equal(t, http.StatusServiceUnavailable, statusCode)

	expectError := etre.Error{
		Message:    "fake error",
		Type:       "db-read",
		HTTPStatus: http.StatusServiceUnavailable, // 503
	}
	assert.Equal(t, expectError, gotError)

	// -- Metrics -----------------------------------------------------------
	expectMetrics := []mock.MetricMethodArgs{
		{Method: "EntityType", StringVal: entityType},
		{Method: "Inc", Metric: metrics.Query, IntVal: 1},
		{Method: "Inc", Metric: metrics.Read, IntVal: 1},
		{Method: "Inc", Metric: metrics.ReadQuery, IntVal: 1},
		{Method: "Val", Metric: metrics.Labels, IntVal: 1},
		{Method: "IncLabel", Metric: metrics.LabelRead, StringVal: "a"},
		{Method: "Inc", Metric: metrics.DbError, IntVal: 1}, // db error
		{Method: "Val", Metric: metrics.LatencyMs, IntVal: 0},
	}
	fixLatencyMetric(t, 150, expectMetrics, server.metricsrec.Called)
	assert.Equal(t, expectMetrics, server.metricsrec.Called)
}

func TestQueryErrorsNoEntityType(t *testing.T) {
	// Test that GET /entities?query=Q returns an error because /:type is missing.
	// Caller knows this is "URL not found" not "no entities found" because the
	// endpoint always returns 200 evenif no entities are found. But the API itself
	// must return 404 when an endpoint/route is called that isn't defined, and
	// this one isn't because the "/:type" part of the URL path is required,
	// i.e. no handler for GET /entities is defined.
	//
	// You can run "../test/coverage -test.run TestQueryErrorsNoEntityType" and
	// see that the handler is never called.
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			return mock.DoStreamEntities(nil, entity.DbError{Err: fmt.Errorf("fake error"), Type: "db-read"})
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities?query=" + url.QueryEscape("a=b")

	var gotError etre.Error
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)

	assert.Equal(t, http.StatusNotFound, statusCode)

	expectError := api.ErrEndpointNotFound
	assert.Equal(t, expectError, gotError)

	// -- Metrics -----------------------------------------------------------
	expectMetrics := []mock.MetricMethodArgs{}
	assert.Equal(t, expectMetrics, server.metricsrec.Called)

	// ----------------------------------------------------------------------
	// With trailing slash to ensure API doesn't pass "" for :type
	// ----------------------------------------------------------------------
	etreurl = server.url + etre.API_ROOT + "/entities/?query=" + url.QueryEscape("a=b")
	gotError = etre.Error{}
	statusCode, err = test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)

	assert.Equal(t, http.StatusNotFound, statusCode)
	assert.Equal(t, expectError, gotError)

	// -- Metrics -----------------------------------------------------------
	assert.Equal(t, expectMetrics, server.metricsrec.Called)
}

func TestQueryErrorsTimeout(t *testing.T) {
	// Test that GET /entities/:type?query=Q handles a database timeout correctly.
	// Db errors (and only db errors return HTTP 503 "Service Unavailable".
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			<-ctx.Done()
			return mock.DoStreamEntities(nil, entity.DbError{Err: ctx.Err(), Type: "db-read"})
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b")

	var gotError etre.Error
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)

	assert.Equal(t, http.StatusServiceUnavailable, statusCode)
	assert.Equal(t, "db-read", gotError.Type)

	if len(server.metricsrec.Called) == 8 {
		if server.metricsrec.Called[7].Metric != metrics.LatencyMs || server.metricsrec.Called[7].IntVal < 90 || server.metricsrec.Called[7].IntVal > 150 {
			t.Errorf("metrics.LatencyMs = %d, expected 90-150ms", server.metricsrec.Called[7].IntVal)
		}
		server.metricsrec.Called[7].IntVal = 0
	} else {
		t.Errorf("got %d metrics, expected 8 (can't check metrics.LatencyMs, see below)", len(server.metricsrec.Called))
	}

	// -- Metrics -----------------------------------------------------------
	expectMetrics := []mock.MetricMethodArgs{
		{Method: "EntityType", StringVal: entityType},
		{Method: "Inc", Metric: metrics.Query, IntVal: 1},
		{Method: "Inc", Metric: metrics.Read, IntVal: 1},
		{Method: "Inc", Metric: metrics.ReadQuery, IntVal: 1},
		{Method: "Val", Metric: metrics.Labels, IntVal: 1},
		{Method: "IncLabel", Metric: metrics.LabelRead, StringVal: "a"},
		{Method: "Inc", Metric: metrics.QueryTimeout, IntVal: 1}, // query timeout
		{Method: "Val", Metric: metrics.LatencyMs, IntVal: 0},
	}
	fixLatencyMetric(t, 150, expectMetrics, server.metricsrec.Called)
	assert.Equal(t, expectMetrics, server.metricsrec.Called)
}

func TestQueryLimit(t *testing.T) {
	// Test that GET /entities/:type?query=Q&limit=N caps the result set
	var gotFilter etre.QueryFilter
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			gotFilter = f
			return mock.DoStreamEntities(testEntitiesWithObjectIDs, nil)
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b") + "&limit=2"

	var gotEntities []etre.Entity
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotEntities)
	require.NoError(t, err)

	assert.Equal(t, http.StatusOK, statusCode)
	assert.Equal(t, int64(2), gotFilter.Limit)
}

func TestQueryLimitZero(t *testing.T) {
	// Test that limit=0 means no limit (backward compat with clients that don't set limit)
	var gotFilter etre.QueryFilter
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			gotFilter = f
			return mock.DoStreamEntities(testEntitiesWithObjectIDs, nil)
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b") + "&limit=0"

	var gotEntities []etre.Entity
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotEntities)
	require.NoError(t, err)

	assert.Equal(t, http.StatusOK, statusCode)
	assert.Equal(t, int64(0), gotFilter.Limit)
}

func TestQueryErrorsInvalidLimitNegative(t *testing.T) {
	// Test that a negative limit returns HTTP 400 with an invalid-query error
	store := mock.EntityStore{}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b") + "&limit=-1"

	var gotError etre.Error
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)

	assert.Equal(t, http.StatusBadRequest, statusCode)
	assert.Equal(t, "invalid-query", gotError.Type)
	assert.Contains(t, gotError.Message, "invalid limit")
}

func TestQueryErrorsInvalidLimitNonNumeric(t *testing.T) {
	// Test that a non-numeric limit returns HTTP 400 with an invalid-query error
	store := mock.EntityStore{}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b") + "&limit=abc"

	var gotError etre.Error
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)

	assert.Equal(t, http.StatusBadRequest, statusCode)
	assert.Equal(t, "invalid-query", gotError.Type)
	assert.Contains(t, gotError.Message, "invalid limit")
}

func TestResponseCompression(t *testing.T) {
	// Stand up the server
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			return mock.DoStreamEntities(testEntitiesWithObjectIDs, nil)
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	// Make the http request.
	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("foo=bar")
	req, err := http.NewRequest("GET", etreurl, nil)
	require.NoError(t, err)

	// Make the request
	// Note that the http client automatically enables gzip, so we don't have to set the "Accept-Encoding" header.
	res, err := http.DefaultClient.Do(req)
	defer res.Body.Close()
	require.NoError(t, err)

	// The http client strips the "Content-Encoding" header so we can't check it directly.
	// Instead, we have to check the "Uncompressed" flag, which will be *true* if the content came back compressed and was decompressed by the http client.
	assert.True(t, res.Uncompressed, "The server did not send a compressed response. If it had sent a compressed response then the client would have uncompressed it and res.Uncompressed would be true.")

	// Make sure content type is correct
	assert.Equal(t, "application/json", res.Header.Get("Content-Type"))
}

func TestQueryErrorsInvalidIDPredicate(t *testing.T) {
	// End-to-end check with the real entity.Store: _id>1 must return HTTP 400
	// instead of panicking in an unrecovered worker goroutine.
	realStore := entity.NewStore(
		map[string]*mongo.Collection{entityType: nil},
		nil,
		config.EntityConfig{Types: []string{entityType}, BatchSize: 10},
	)
	store := mock.EntityStore{
		StreamEntitiesFunc: realStore.StreamEntities,
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("_id>1")

	var gotError etre.Error
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)

	assert.Equal(t, http.StatusBadRequest, statusCode)
	assert.Equal(t, "invalid-query", gotError.Type)
	assert.Contains(t, gotError.Message, "invalid _id value type: int")
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.ClientError, IntVal: 1,
	})
}

func TestQueryErrorsContextDeadlineWithoutDbError(t *testing.T) {
	// When StreamEntities closes its channel on ctx.Done() without emitting a
	// DbError, the handler must still classify context.DeadlineExceeded as a
	// query timeout (HTTP 503 + metrics.QueryTimeout), not HTTP 500 + APIError.
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			ch := make(chan entity.EntityResult)
			go func() {
				defer close(ch)
				<-ctx.Done()
			}()
			return ch
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b")
	req, err := http.NewRequest("GET", etreurl, nil)
	require.NoError(t, err)
	req.Header.Set(etre.QUERY_TIMEOUT_HEADER, "50ms")

	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()

	var gotError etre.Error
	require.NoError(t, json.NewDecoder(res.Body).Decode(&gotError))

	assert.Equal(t, http.StatusServiceUnavailable, res.StatusCode)
	assert.Equal(t, "db-query", gotError.Type)
	assert.Equal(t, context.DeadlineExceeded.Error(), gotError.Message)
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.QueryTimeout, IntVal: 1,
	})
	assert.NotContains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.APIError, IntVal: 1,
	})
}

func TestQueryErrorsMidStreamGzipDoesNotCorruptStream(t *testing.T) {
	// If a DB error occurs after streaming has started with gzip enabled, the
	// handler must not inject raw uncompressed JSON into the gzip stream.
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			ch := make(chan entity.EntityResult, 2)
			ch <- entity.EntityResult{Entity: testEntitiesWithObjectIDs[0]}
			ch <- entity.EntityResult{Err: entity.DbError{Err: fmt.Errorf("mid-stream failure"), Type: "db-read-cursor"}}
			close(ch)
			return ch
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b")
	req, err := http.NewRequest("GET", etreurl, nil)
	require.NoError(t, err)
	req.Header.Set("Accept-Encoding", "gzip")

	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()

	assert.Equal(t, http.StatusOK, res.StatusCode)
	assert.Equal(t, "gzip", res.Header.Get("Content-Encoding"))

	gzr, err := gzip.NewReader(res.Body)
	require.NoError(t, err)
	defer gzr.Close()

	body, err := io.ReadAll(gzr)
	require.NoError(t, err)
	assert.NotContains(t, string(body), "db-read-cursor")

	var entities []etre.Entity
	assert.Error(t, json.Unmarshal(body, &entities), "incomplete mid-stream JSON must fail to unmarshal")
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.DbError, IntVal: 1,
	})
}

// fixLatencyMetric is a helper function that fixes the non-deterministic latency to ensure actual==expected for assertions.
// Since latency is non-deterministic, it can cause tests to fail intermittently. This function replaces the latency metric
// in the "expect" metrics with the "actual" value, so that the test can pass.
// It also asserts that the actual latency is between 0 and the provided max value, to ensure that the latency is within acceptable limits.
func fixLatencyMetric(t *testing.T, max int, expect, actual []mock.MetricMethodArgs) {
	t.Helper()
	if len(actual) != len(expect) {
		// Something else is wrong, the test is going to fail anyway. Let it fail.
		return
	}
	for i, _ := range actual {
		if actual[i].Metric == metrics.LatencyMs && expect[i].Metric == metrics.LatencyMs && actual[i].Method == expect[i].Method {
			assert.True(t, actual[i].IntVal >= 0 && actual[i].IntVal <= int64(max), "Latency metric value %d must be between 0 and %d.", actual[i].IntVal, max)
			expect[i].IntVal = actual[i].IntVal
		}
	}
}
