/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statedb

import (
	"encoding/json"
	"fmt"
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
func TestSecretRedaction(t *testing.T) {
	t.Parallel()
	c := &Config{
		Endpoints: []*connection.Endpoint{{Host: "localhost", Port: 5433}},
		Username:  "yugabyte_user",
		Password:  "yugabyte_pass",
		Database:  "yugabyte_db",
	}
	jsonOf := func(v any) string {
		out, err := json.Marshal(v)
		require.NoError(t, err)
		return string(out)
	}

	for _, tc := range []struct {
		name string
		out  string
	}{
		{name: "json pointer", out: jsonOf(c)},
		{name: "json value", out: jsonOf(*c)},
		{name: "json nested", out: jsonOf(struct{ DB *Config }{DB: c})},
		{name: "fmt v", out: fmt.Sprintf("%v", *c)},
		{name: "fmt +v", out: fmt.Sprintf("%+v", *c)},
		{name: "fmt #v", out: fmt.Sprintf("%#v", *c)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NotContains(t, tc.out, "yugabyte_pass")
			require.Contains(t, tc.out, "[REDACTED]")
		})
	}

	// Redaction must not affect the value used to connect.
	dsn, err := c.DataSourceName()
	require.NoError(t, err)
	require.Contains(t, dsn, "yugabyte_pass")

	require.Empty(t, Secret("").String())
	require.JSONEq(t, `""`, jsonOf(Secret("")))
}
