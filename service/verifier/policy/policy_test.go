/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package policy

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/api/msppb"
	"github.com/Chaguar/common/common/channelconfig"
	"github.com/Chaguar/common/protoutil"
	"github.com/Chaguar/common/utils/testcrypto"
	"github.com/hyperledger/fabric-lib-go/bccsp/factory"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/statedb"
	"github.com/Chaguar/committer/utils/test"
	"github.com/Chaguar/committer/utils/testsig"
)

func TestGetUpdatesFromNamespace(t *testing.T) {
	t.Parallel()
	t.Log("meta namespace")
	items := make([]*applicationpb.ReadWrite, 5)
	for i := range items {
		items[i] = &applicationpb.ReadWrite{
			Key:   fmt.Appendf(nil, "key-%d", i),
			Value: protoutil.MarshalOrPanic(MakeECDSAThresholdRuleNsPolicy(fmt.Appendf(nil, "value-%d", i))),
		}
	}
	tx := &applicationpb.TxNamespace{
		NsId:       committerpb.MetaNamespaceID,
		ReadWrites: items,
	}
	update := GetUpdatesFromNamespace(tx)
	require.NotNil(t, update)
	require.NotNil(t, update.GetNamespacePolicies())
	require.Nil(t, update.Config)
	require.Len(t, update.NamespacePolicies.Policies, len(items))
	for i, p := range update.NamespacePolicies.Policies {
		require.Equal(t, items[i].Key, []byte(p.Namespace))
		require.Equal(t, items[i].Value, p.Policy)
	}

	t.Log("config namespace")

	expectedValue := []byte("test config")
	tx = &applicationpb.TxNamespace{
		NsId: committerpb.ConfigKey,
		BlindWrites: []*applicationpb.Write{{
			Key:   []byte(committerpb.ConfigKey),
			Value: expectedValue,
		}},
	}

	update = GetUpdatesFromNamespace(tx)
	require.NotNil(t, update)
	require.NotNil(t, update.Config)
	require.Nil(t, update.NamespacePolicies)
	require.Equal(t, expectedValue, update.Config.Envelope)
}

func TestParsePolicyItem(t *testing.T) {
	t.Parallel()
	_, verificationKey := testsig.NewKeyPair(signature.Ecdsa)
	p := MakeECDSAThresholdRuleNsPolicy(verificationKey)

	for _, ns := range []string{"0", "1"} {
		t.Run(fmt.Sprintf("valid policy ns: '%s'", ns), func(t *testing.T) {
			pd := MakePolicy(t, ns, p)
			retP, err := CreateNamespaceVerifier(pd, nil)
			require.NoError(t, err)
			require.NotNil(t, retP)
			pol, err := UnmarshalNamespacePolicy(pd.Policy)
			require.NoError(t, err)
			test.RequireProtoEqual(t, p, pol)
		})
	}

	for _, ns := range []string{
		"x", "abc_d", "a5_9z",
		strings.Repeat("a", 55),
	} {
		t.Run(fmt.Sprintf("valid ns: '%s'", ns), func(t *testing.T) {
			pd := MakePolicy(t, ns, p)
			_, err := CreateNamespaceVerifier(pd, nil)
			require.NoError(t, err)
		})
	}

	for _, ns := range []string{
		"", "abc_$", "a-", "go!", "My Namespace", "my name", "ABC_D", "new\nline",
		strings.Repeat("a", 56),
		committerpb.MetaNamespaceID, committerpb.ConfigNamespaceID,
		committerpb.SnapshotNamespaceID, committerpb.CheckpointNamespaceID,
	} {
		t.Run(fmt.Sprintf("invalid ns: '%s'", ns), func(t *testing.T) {
			t.Parallel()
			pd := MakePolicy(t, ns, p)
			_, err := CreateNamespaceVerifier(pd, nil)
			require.ErrorIs(t, err, ErrInvalidNamespaceID)
		})
	}

	t.Run("invalid policy", func(t *testing.T) {
		pd := MakePolicy(t, "0", p)
		pd.Policy = protoutil.MarshalOrPanic(MakeECDSAThresholdRuleNsPolicy([]byte("bad-policy")))
		_, err := CreateNamespaceVerifier(pd, nil)
		require.Error(t, err)
	})
}

func TestNamespaceSQLIdentifierLength(t *testing.T) {
	t.Parallel()
	nsID := strings.Repeat("a", maxNamespaceIDLength)
	query := statedb.MakeNsTablesQuery(nsID, 0)
	require.NotContains(t, query, "${")
	declarations := regexp.MustCompile(`(?m)^CREATE (?:TABLE IF NOT EXISTS|(?:OR REPLACE )?FUNCTION) ([a-z0-9_]+)`)
	matches := declarations.FindAllStringSubmatch(query, -1)
	require.Len(t, matches, 4)

	names := make([]string, 0, len(matches))
	for _, match := range matches {
		require.LessOrEqual(t, len(match[1]), 63, "identifier: %s", match[1])
		names = append(names, match[1])
	}
	tableName := statedb.TableName(nsID)
	require.ElementsMatch(t, []string{tableName, "val_ns_" + nsID, "ins_ns_" + nsID, "upd_ns_" + nsID}, names)

	// The PRIMARY KEY declaration also generates a schema-scoped index name.
	require.LessOrEqual(t, len(tableName+"_pkey"), 63)
}

// TestParseChannelPolicy covers the config-block channel policies resolved by the
// verifier (see [SystemNamespacePolicies]): LifecycleEndorsement (-> _meta),
// SnapshotEndorsement (-> _snapshot), and CheckpointEndorsement (-> _checkpoint).
// All entries share the same resolution logic (ParseChannelPolicy), so they are
// exercised through one table-driven test reusing the production namespace/path table.
func TestParseChannelPolicy(t *testing.T) {
	t.Parallel()

	for _, snp := range SystemNamespacePolicies {
		t.Run(snp.NamespaceID+": valid bundle returns verifier", func(t *testing.T) {
			t.Parallel()
			bundle, cryptoPath := createTestBundle(t)

			nsVerifier, err := ParseChannelPolicy(bundle, snp.PolicyPath)
			require.NoError(t, err)
			require.NotNil(t, nsVerifier)

			endorser := workload.NewPolicyEndorserFromMsp(t, cryptoPath)

			tx := &applicationpb.Tx{
				Namespaces: []*applicationpb.TxNamespace{{
					NsId:        snp.NamespaceID,
					BlindWrites: []*applicationpb.Write{{Key: []byte("test")}},
				}},
			}
			endorsements, err := endorser.EndorseTxNs("tx-1", tx, 0)
			require.NoError(t, err)
			tx.Endorsements = []*applicationpb.Endorsements{endorsements}

			require.NoError(t, nsVerifier.VerifyNs("tx-1", tx, 0))
		})

		t.Run(snp.NamespaceID+": rejects invalid endorsement", func(t *testing.T) {
			t.Parallel()
			bundle, _ := createTestBundle(t)

			nsVerifier, err := ParseChannelPolicy(bundle, snp.PolicyPath)
			require.NoError(t, err)

			// Use a valid Identity proto but from an unknown MSP,
			// so the MSP manager can deserialize it but the policy won't be satisfied.
			tx := &applicationpb.Tx{
				Namespaces: []*applicationpb.TxNamespace{{
					NsId:        snp.NamespaceID,
					BlindWrites: []*applicationpb.Write{{Key: []byte("test")}},
				}},
				Endorsements: []*applicationpb.Endorsements{{
					EndorsementsWithIdentity: []*applicationpb.EndorsementWithIdentity{{
						Identity:    msppb.NewIdentity("unknown-org", []byte("unknown-cert")),
						Endorsement: []byte("bad-sig"),
					}},
				}},
			}

			require.Error(t, nsVerifier.VerifyNs("tx-1", tx, 0))
		})
	}
}

func TestValidateConfigTx(t *testing.T) {
	t.Parallel()

	t.Run("valid config tx", func(t *testing.T) {
		t.Parallel()
		configBlock, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(t.TempDir(), &testcrypto.ConfigBlock{
			PeerOrganizationCount: 1,
		})
		require.NoError(t, err)
		require.NoError(t, ValidateConfigTx(configBlock.Data.Data[0]))
	})

	t.Run("invalid envelope", func(t *testing.T) {
		t.Parallel()
		err := ValidateConfigTx([]byte("not-an-envelope"))
		require.Error(t, err)
		require.Contains(t, err.Error(), "error unmarshalling envelope")
	})
}

func createTestBundle(t *testing.T) (*channelconfig.Bundle, string) {
	t.Helper()
	cryptoPath := t.TempDir()
	configBlock, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(cryptoPath, &testcrypto.ConfigBlock{
		PeerOrganizationCount: 2,
	})
	require.NoError(t, err)

	envelope, err := protoutil.UnmarshalEnvelope(configBlock.Data.Data[0])
	require.NoError(t, err)
	bundle, err := channelconfig.NewBundleFromEnvelope(envelope, factory.GetDefault())
	require.NoError(t, err)
	return bundle, cryptoPath
}
