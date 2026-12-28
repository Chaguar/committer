/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statedb

import (
	"encoding/json"

	"github.com/Chaguar/common/utils/retry"

	"github.com/Chaguar/committer/utils/connection"
)

type (
	// Config is the configuration for database initialization and connection.
	// This configuration is shared across multiple services (VC, Query) and the db init CLI command.
	Config struct {
		Endpoints            []*connection.Endpoint `mapstructure:"endpoints" default:"localhost:5433"`
		Username             string                 `mapstructure:"username"`
		Password             Secret                 `mapstructure:"password"`
		Database             string                 `mapstructure:"database" default:"yugabyte"`
		MaxConnections       int32                  `mapstructure:"max-connections" default:"20" validate:"gt=0"`
		MinConnections       int32                  `mapstructure:"min-connections" default:"1" validate:"gte=0"`
		LoadBalance          bool                   `mapstructure:"load-balance"`
		Retry                *retry.Profile         `mapstructure:"retry" default:"max-elapsed-time=10m"`
		TLS                  TLSConfig              `mapstructure:"tls"`
		TablePreSplitTablets int                    `mapstructure:"table-pre-split-tablets"`
	}

	// Secret is a string that redacts itself when marshaled or printed, so that dumping a
	// config that holds it (e.g., the debug log of the decoded config) does not leak it.
	// Use string(s) to read the actual value.
	Secret string

	// TLSConfig holds the database TLS mode and its necessary credentials.
	TLSConfig struct {
		Mode       string `mapstructure:"mode"`
		CACertPath string `mapstructure:"ca-cert-path"`
	}
)

// DataSourceName returns the data source name of the database.
func (d *Config) DataSourceName() (string, error) {
	return DataSourceName(DataSourceNameParams{
		Username:        d.Username,
		Password:        string(d.Password),
		Database:        d.Database,
		EndpointsString: d.EndpointsString(),
		LoadBalance:     d.LoadBalance,
		TLS:             d.TLS,
	})
}

// EndpointsString returns the address:port as a string with comma as a separator between endpoints.
func (d *Config) EndpointsString() string {
	return connection.AddressString(d.Endpoints...)
}

// String returns a placeholder instead of the secret, or an empty string if it is unset.
func (s Secret) String() string {
	if s == "" {
		return ""
	}
	return "[REDACTED]"
}

// GoString redacts the secret for %#v as well.
func (s Secret) GoString() string {
	return s.String()
}

// MarshalJSON serializes the redacted form of the secret.
func (s Secret) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}
