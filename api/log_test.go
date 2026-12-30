package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/square/etre"
	"github.com/square/etre/auth"
	"github.com/square/etre/test/mock"
)

// logBuffer collects JSON log messages. It is safe for concurrent use because
// handlers from other tests can still be logging.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// message returns the first message with the given text.
func (b *logBuffer) message(t *testing.T, text string) map[string]any {
	t.Helper()
	for line := range strings.Lines(b.String()) {
		var msg map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &msg))
		if msg["msg"] == text {
			return msg
		}
	}
	require.Fail(t, "message not logged", "%q not in:\n%s", text, b.String())
	return nil
}

// TestLogJSON tests that messages about a request can be encoded as JSON and do
// not have the request headers, which can have credentials.
func TestLogJSON(t *testing.T) {
	server := setup(t, defaultConfig, mock.EntityStore{})
	server.auth.AuthenticateFunc = func(*http.Request) (auth.Caller, error) {
		return auth.Caller{Name: "alice"}, fmt.Errorf("test deny")
	}

	var buf logBuffer
	// SetDefault also redirects the log package, so restore both.
	origLogger, origWriter, origFlags := slog.Default(), log.Writer(), log.Flags()
	defer func() {
		slog.SetDefault(origLogger)
		log.SetOutput(origWriter)
		log.SetFlags(origFlags)
	}()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))

	path := etre.API_ROOT + "/entities/" + entityType + "?query=x"
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.url+path, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "test-credential")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	server.ts.Close() // wait for the handler to return

	assert.NotContains(t, buf.String(), "test-credential")

	authMsg := buf.message(t, "AUTH: failed to authenticate")
	assert.Equal(t, "WARN", authMsg["level"])
	assert.Equal(t, "test deny", authMsg["error"])
	assert.Equal(t, "alice", authMsg["caller"].(map[string]any)["Name"])
	assert.Equal(t, path, authMsg["request"].(map[string]any)["url"])

	readMsg := buf.message(t, "API READ ERROR")
	assert.Equal(t, "WARN", readMsg["level"])
	assert.InDelta(t, http.StatusUnauthorized, readMsg["http_status"], 0)
}
