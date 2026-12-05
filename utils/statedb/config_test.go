/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statedb

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/utils/connection"
)

//nolint:gosec //hardcoded credentials are fine for testing
func TestDatasourceName(t *testing.T) {
	t.Parallel()
	c1 := &Config{
		Endpoints:   []*connection.Endpoint{{Host: "localhost", Port: 5433}},
		Username:    "yugabyte_user",
		Password:    "yugabyte_pass",
		Database:    "yugabyte_db",
		LoadBalance: false,
	}
	e1 := "postgres://yugabyte_user:yugabyte_pass@localhost:5433/" +
		"yugabyte_db?sslmode=disable"
	connString, err := c1.DataSourceName()
	require.NoError(t, err)
	require.Equal(t, e1, connString)

	c2 := &Config{
		Endpoints: []*connection.Endpoint{
			{Host: "host1", Port: 1111},
			{Host: "host2", Port: 2222},
		},
		Username:    "yugabyte",
		Password:    "yugabyte",
		Database:    "yugabyte",
		LoadBalance: true,
	}
	//nolint:gosec // fake password.
	e2 := "postgres://yugabyte:yugabyte@host1:1111,host2:2222/yugabyte?sslmode=disable&load_balance=true"
	connString, err = c2.DataSourceName()
	require.NoError(t, err)
	require.Equal(t, e2, connString)
}

//nolint:gosec //hardcoded credentials are fine for testing
func TestConfigMarshalJSONRedactsPassword(t *testing.T) {
	t.Parallel()
	c := &Config{
		Endpoints: []*connection.Endpoint{{Host: "localhost", Port: 5433}},
		Username:  "yugabyte_user",
		Password:  "yugabyte_pass",
		Database:  "yugabyte_db",
	}

	for _, v := range []any{c, *c, struct{ DB *Config }{DB: c}} {
		out, err := json.Marshal(v)
		require.NoError(t, err)
		require.NotContains(t, string(out), "yugabyte_pass")
		require.Contains(t, string(out), redactedPassword)
		require.Contains(t, string(out), "yugabyte_user")
	}
	// Marshaling must not mutate the original config.
	require.Equal(t, "yugabyte_pass", c.Password)

	out, err := json.Marshal(&Config{})
	require.NoError(t, err)
	require.NotContains(t, string(out), redactedPassword)
}
