package etre

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDebug(t *testing.T) {
	var buf bytes.Buffer
	origLogger, origEnabled := debugLog, DebugEnabled
	defer func() { debugLog, DebugEnabled = origLogger, origEnabled }()
	debugLog = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	DebugEnabled = false
	Debug("not printed")
	(&cdcClient{}).debug("not printed")
	assert.Empty(t, buf.String())

	DebugEnabled = true
	Debug("n=%d\n", 1)
	assert.Contains(t, buf.String(), "level=DEBUG msg=\"n=1\" source=debug_test.go:")

	buf.Reset()
	(&cdcClient{dbg: true}).debug("n=%d", 2)
	assert.Contains(t, buf.String(), "level=DEBUG msg=\"n=2\" source=debug_test.go:")
}
