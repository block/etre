// Copyright 2017-2026, Square, Inc.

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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/square/etre"
	"github.com/square/etre/config"
	"github.com/square/etre/entity"
	"github.com/square/etre/metrics"
	"github.com/square/etre/query"
	"github.com/square/etre/test"
	"github.com/square/etre/test/mock"
)

func readGzipEntitiesResponse(t *testing.T, serverURL, queryTimeout string) (int, string, []byte) {
	t.Helper()
	etreurl := serverURL + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b")
	req, err := http.NewRequest("GET", etreurl, nil)
	require.NoError(t, err)
	req.Header.Set("Accept-Encoding", "gzip")
	if queryTimeout != "" {
		req.Header.Set(etre.QUERY_TIMEOUT_HEADER, queryTimeout)
	}

	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()

	gzr, err := gzip.NewReader(res.Body)
	require.NoError(t, err)
	defer gzr.Close()

	body, err := io.ReadAll(gzr)
	require.NoError(t, err, "gzip stream must stay well formed")
	return res.StatusCode, res.Header.Get("Content-Encoding"), body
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
	server.ts.Close()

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
	var gotError etre.Error
	require.NoError(t, json.NewDecoder(res.Body).Decode(&gotError))
	res.Body.Close()
	server.ts.Close()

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

	statusCode, contentEncoding, body := readGzipEntitiesResponse(t, server.url, "")
	server.ts.Close()

	assert.Equal(t, http.StatusOK, statusCode)
	assert.Equal(t, "gzip", contentEncoding)
	assert.NotContains(t, string(body), "db-read-cursor")

	var entities []etre.Entity
	assert.Error(t, json.Unmarshal(body, &entities), "incomplete mid-stream JSON must fail to unmarshal")
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.DbError, IntVal: 1,
	})
}

func TestQueryErrorsMidStreamTimeoutInLoop(t *testing.T) {
	// If the context deadline expires while reading subsequent entities from the
	// stream, the in-loop ctx.Err() check must record QueryTimeout and keep the
	// active gzip stream well formed.
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			ch := make(chan entity.EntityResult, 2)
			ch <- entity.EntityResult{Entity: testEntitiesWithObjectIDs[0]}
			go func() {
				defer close(ch)
				<-ctx.Done()
				ch <- entity.EntityResult{Entity: testEntitiesWithObjectIDs[1]}
			}()
			return ch
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	_, _, body := readGzipEntitiesResponse(t, server.url, "50ms")
	server.ts.Close()

	var entities []etre.Entity
	assert.Error(t, json.Unmarshal(body, &entities))
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.QueryTimeout, IntVal: 1,
	})
	assert.NotContains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.APIError, IntVal: 1,
	})
}

func TestQueryErrorsEncodeFailureGzip(t *testing.T) {
	// If JSON encoding fails after gzip output has started, the handler must not
	// write a second status header or uncompressed error JSON into the gzip stream.
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			ch := make(chan entity.EntityResult, 1)
			ch <- entity.EntityResult{Entity: etre.Entity{"bad": make(chan int)}}
			close(ch)
			return ch
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	_, _, body := readGzipEntitiesResponse(t, server.url, "")
	server.ts.Close()

	var entities []etre.Entity
	assert.Error(t, json.Unmarshal(body, &entities))
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.APIError, IntVal: 1,
	})
}

func TestQueryErrorsClientCancelDoesNotCountAsDbError(t *testing.T) {
	// A client disconnect (context.Canceled) must not increment metrics.DbError
	// or metrics.QueryTimeout.
	started := make(chan struct{})
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			ch := make(chan entity.EntityResult)
			close(started)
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
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, "GET", etreurl, nil)
	require.NoError(t, err)

	go func() {
		<-started
		cancel()
	}()

	_, err = http.DefaultClient.Do(req)
	require.ErrorIs(t, err, context.Canceled)
	server.ts.Close()

	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.APIError, IntVal: 1,
	})
	assert.NotContains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.DbError, IntVal: 1,
	})
	assert.NotContains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.QueryTimeout, IntVal: 1,
	})
}

func TestQueryErrorsWrappedDeadlineExceeded(t *testing.T) {
	// A driver error wrapping context.DeadlineExceeded must still be classified as
	// QueryTimeout on reads.
	store := mock.EntityStore{
		StreamEntitiesFunc: func(ctx context.Context, entityType string, q query.Query, f etre.QueryFilter) <-chan entity.EntityResult {
			return mock.DoStreamEntities(nil, entity.DbError{
				Err:  fmt.Errorf("driver timeout: %w", context.DeadlineExceeded),
				Type: "db-query",
			})
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	etreurl := server.url + etre.API_ROOT + "/entities/" + entityType +
		"?query=" + url.QueryEscape("a=b")

	var gotError etre.Error
	statusCode, err := test.MakeHTTPRequest("GET", etreurl, nil, &gotError)
	require.NoError(t, err)
	server.ts.Close()

	assert.Equal(t, http.StatusServiceUnavailable, statusCode)
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.QueryTimeout, IntVal: 1,
	})
	assert.NotContains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.DbError, IntVal: 1,
	})
}

func TestPostEntityWrappedDeadlineExceeded(t *testing.T) {
	// A write DbError wrapping context.DeadlineExceeded must record
	// metrics.QueryTimeout rather than metrics.DbError.
	store := mock.EntityStore{
		CreateEntitiesFunc: func(ctx context.Context, wo entity.WriteOp, entities []etre.Entity) ([]string, error) {
			return []string{}, entity.DbError{
				Err:  fmt.Errorf("driver timeout: %w", context.DeadlineExceeded),
				Type: "db-insert",
			}
		},
	}
	server := setup(t, defaultConfig, store)
	defer server.ts.Close()

	payload, err := json.Marshal(etre.Entity{"host": "local"})
	require.NoError(t, err)

	etreurl := server.url + etre.API_ROOT + "/entity/" + entityType

	var gotWR etre.WriteResult
	statusCode, err := test.MakeHTTPRequest("POST", etreurl, payload, &gotWR)
	require.NoError(t, err)
	server.ts.Close()

	assert.Equal(t, http.StatusBadRequest, statusCode)
	assert.Contains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.QueryTimeout, IntVal: 1,
	})
	assert.NotContains(t, server.metricsrec.Called, mock.MetricMethodArgs{
		Method: "Inc", Metric: metrics.DbError, IntVal: 1,
	})
}
