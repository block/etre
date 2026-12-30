// Copyright 2017-2021, Square, Inc.

package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/square/etre/config"
)

func TestDatasourceConfigDefaults(t *testing.T) {
	d := config.DatasourceConfig{
		URL:            "a",
		Database:       "b",
		ConnectTimeout: "c",
		QueryTimeout:   "d",
		MaxConnections: 123,
		TLSCert:        "e",
		TLSKey:         "f",
		TLSCA:          "g",
		Username:       "h",
		Password:       "i",
		Source:         "j",
		Mechanism:      "k",
	}
	c := config.DatasourceConfig{}
	c = c.WithDefaults(d)
	assert.Equal(t, d, c)

	c = config.DatasourceConfig{
		URL:            "c1",
		MaxConnections: 5,
	}
	m := config.DatasourceConfig{
		URL:            "c1", // from c
		Database:       "b",
		ConnectTimeout: "c",
		QueryTimeout:   "d",
		MaxConnections: 5, // from c
		TLSCert:        "e",
		TLSKey:         "f",
		TLSCA:          "g",
		Username:       "h",
		Password:       "i",
		Source:         "j",
		Mechanism:      "k",
	}
	c = c.WithDefaults(d)
	assert.Equal(t, m, c)
}

func TestLoadEmpty(t *testing.T) {
	cfg := config.Default()
	got, err := config.Load("../test/config/empty.yaml", cfg)
	require.NoError(t, err)
	assert.Equal(t, cfg, got)
}

func TestLoadTest001(t *testing.T) {
	got, err := config.Load("../test/config/test001.yaml", config.Default())
	require.NoError(t, err)

	expect := config.Default()
	expect.Server.Addr = "10.0.0.1:1234"
	expect.Datasource.URL = "mongodb://10.0.0.2:4567"
	expect.Datasource.Database = "test_db"
	expect.Entity.Types = []string{"test"}
	expect.Entity.BatchSize = 5000
	expect.Metrics.QueryLatencySLA = "10ms"
	assert.Equal(t, expect, got)
}

func TestLoadTest002(t *testing.T) {
	got, err := config.Load("../test/config/test002.yaml", config.Default())
	require.NoError(t, err)

	expect := config.Default()
	expect.CDC.Disabled = true // testing this
	assert.Equal(t, expect, got)
}

func TestLoadTestACL(t *testing.T) {
	got, err := config.Load("../test/config/testACL.yaml", config.Default())
	require.NoError(t, err)

	expect := config.Default()
	expect.Security.ACL = []config.ACL{
		{
			Role:  "dba",
			Admin: true,
		},
		{
			Role: "eng",
			Read: []string{"node", "host"},
		},
		{
			Role:  "loader",
			CDC:   true,
			Read:  []string{"node", "host", "dns"},
			Write: []string{"node", "host", "dns"},
		},
	}
	assert.Equal(t, expect, got)
}

// TestLoadYAML locks in how config files are decoded, so that a different YAML
// package or version can't change what an existing config file means.
func TestLoadYAML(t *testing.T) {
	tests := []struct {
		name   string
		yaml   string
		expect func(*config.Config)
	}{
		{
			name: "yes, no, on, and off are bools",
			yaml: "cdc:\n  disabled: yes\nsecurity:\n  acl:\n  - role: a\n    admin: on\n    cdc: off\n  - role: b\n    admin: no\n",
			expect: func(c *config.Config) {
				c.CDC.Disabled = true
				c.Security.ACL = []config.ACL{{Role: "a", Admin: true}, {Role: "b"}}
			},
		},
		{
			name:   "yes and numbers stay as written in strings",
			yaml:   "entity:\n  types: [yes, 010, 1.0]\n",
			expect: func(c *config.Config) { c.Entity.Types = []string{"yes", "010", "1.0"} },
		},
		{
			name:   "leading zero is octal in ints",
			yaml:   "entity:\n  batch_size: 010\n",
			expect: func(c *config.Config) { c.Entity.BatchSize = 8 },
		},
		{
			name:   "empty value clears the default",
			yaml:   "server:\n  addr:\n",
			expect: func(c *config.Config) { c.Server.Addr = "" },
		},
		{
			name:   "empty section clears the defaults",
			yaml:   "entity:\n",
			expect: func(c *config.Config) { c.Entity = config.EntityConfig{} },
		},
		{
			name:   "last duplicate key wins",
			yaml:   "server:\n  addr: a\n  addr: b\n",
			expect: func(c *config.Config) { c.Server.Addr = "b" },
		},
		{
			name:   "unknown keys are ignored",
			yaml:   "nope: 1\nserver:\n  addr: a\n",
			expect: func(c *config.Config) { c.Server.Addr = "a" },
		},
		{
			name:   "merge key",
			yaml:   "x: &x\n  addr: a\nserver:\n  <<: *x\n  tls_cert: c\n",
			expect: func(c *config.Config) { c.Server.Addr = "a"; c.Server.TLSCert = "c" },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "etre.yaml")
			require.NoError(t, os.WriteFile(file, []byte(tt.yaml), 0o600))
			got, err := config.Load(file, config.Default())
			require.NoError(t, err)

			expect := config.Default()
			tt.expect(&expect)
			assert.Equal(t, expect, got)
		})
	}
}
