/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package config

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/statedb"
)

func TestDatabaseMTLSConfigTemplate(t *testing.T) {
	t.Parallel()

	tlsConfig := statedb.TLSConfig{
		Mode:       connection.MutualTLSMode,
		CACertPath: "/pki/ca.pem",
		CertPath:   "/pki/client #1.crt",
		KeyPath:    "/pki/client: key.pem",
	}
	systemConfig := &SystemConfig{DB: DatabaseConfig{
		Name:      "state_db",
		Username:  "vc",
		Password:  "secret",
		Endpoints: []*connection.Endpoint{{Host: "db", Port: 5432}},
		TLS:       tlsConfig,
	}}
	configPath := CreateTempConfigFromTemplate(t, `{{ include "database" . }}`, systemConfig)

	conf, _, err := ReadVCYamlAndSetupLogging(NewViperWithVCDefaults(), configPath)
	require.NoError(t, err)
	require.Equal(t, tlsConfig, conf.Database.TLS)
}
