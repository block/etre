// Copyright 2017, Square, Inc.

// Package test provides helper functions for tests.
package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

var Headers = map[string]string{}

// MakeHTTPRequest is a helper function for making an http request. The
// response body of the http request is unmarshalled into the struct pointed to
// by the respStruct argument (if it's not nil). The status code of the
// response is returned.
func MakeHTTPRequest(httpVerb, url string, payload []byte, respStruct any) (int, error) {
	var statusCode int

	// Make the http request.
	req, err := http.NewRequestWithContext(context.Background(), httpVerb, url, bytes.NewReader(payload))
	if err != nil {
		return statusCode, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range Headers {
		req.Header.Set(k, v)
	}
	res, err := (http.DefaultClient).Do(req)
	if err != nil {
		return statusCode, err
	}
	defer res.Body.Close()

	body, err := io.ReadAll(res.Body)
	if err != nil {
		return statusCode, err
	}

	// Decode response into respSruct
	if respStruct != nil && len(body) > 0 {
		if err := json.Unmarshal(body, &respStruct); err != nil {
			return statusCode, fmt.Errorf("Can't decode response body: %w: %s", err, string(body))
		}
		// Any time we get a JSON response, we should be getting application/json content type
		if len(res.Header["Content-Type"]) != 1 || res.Header["Content-Type"][0] != "application/json" {
			return statusCode, fmt.Errorf("server returned incorrect Content-Type: %s", res.Header["Content-Type"])
		}
	}

	statusCode = res.StatusCode

	return statusCode, nil
}
