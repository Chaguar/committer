/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/msp"
	"github.com/Chaguar/common/protoutil"
	"github.com/Chaguar/common/tools/cryptogen"
	"github.com/Chaguar/common/utils/testcrypto"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/integration/runner"
	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/testsig"
)

// TestMixOfValidAndInvalidSign runs with ML-DSA-65 only: every other integration test already
// covers ECDSA endorsements, and TestLoadGenWithTLSModes covers ML-DSA-65 TLS.
func TestMixOfValidAndInvalidSign(t *testing.T) {
	t.Parallel()
	const scheme = signature.Mldsa
	c := runner.NewRuntime(t, &runner.Config{
		SignatureScheme: scheme,
		NumVerifiers:    2,
		BlockSize:       4,
		BlockTimeout:    2 * time.Second,
	})
	const thresholdNS, mspNS = "1", "2"
	c.SystemConfig.Policy.NamespacePolicies[mspNS] = &workload.Policy{Scheme: workload.PolicySchemeMSP}
	txBuilder, err := workload.NewTxBuilderFromPolicy(c.SystemConfig.Policy, nil)
	require.NoError(t, err)
	c.TxBuilder = txBuilder
	policies := c.TxBuilder.TxEndorser.VerificationPolicies()
	require.Equal(t, scheme, policies[thresholdNS].GetThresholdRule().GetScheme())
	require.NotEmpty(t, policies[mspNS].GetMspRule())

	peers, err := testcrypto.GetPeersIdentities(c.OrdererEnv.ArtifactsPath)
	require.NoError(t, err)
	require.Len(t, peers, 2)
	for _, peer := range peers {
		certPEM, certErr := peer.GetCertificatePEM()
		require.NoError(t, certErr)
		cert, certErr := testsig.GetCertFromBytes(certPEM)
		require.NoError(t, certErr)
		requireMLDSA65Key(t, cert)
	}
	validMSP, err := testsig.NewNsEndorserFromMsp(testsig.CreatorCertificate, peers...)
	require.NoError(t, err)

	// Keep the second required signer. Replace only the first client with its own MSP's admin:
	// channel trust is unchanged, but the namespace policy names the client, not the admin.
	org := peers[0].GetMSPIdentifier()
	domain := org + ".com"
	admin, err := testcrypto.GetSigningIdentities(&msp.DirLoadParameters{
		MspName: org,
		MspDir: filepath.Join(c.OrdererEnv.ArtifactsPath, cryptogen.PeerOrganizationsDir, domain,
			cryptogen.UsersDir, "Admin@"+domain, cryptogen.MSPDir),
	})
	require.NoError(t, err)
	require.Len(t, admin, 1)
	wrongMSP, err := testsig.NewNsEndorserFromMsp(testsig.CreatorCertificate, admin[0], peers[1])
	require.NoError(t, err)
	otherKey, _ := testsig.NewKeyPair(scheme)
	wrongKey, err := testsig.NewNsEndorserFromKey(scheme, otherKey)
	require.NoError(t, err)

	c.Start(t, runner.FullTxPath)
	c.CreateNamespacesAndCommit(t, thresholdNS, mspNS)
	cases := []struct {
		name, ns string
		signer   *testsig.NsEndorser
		status   committerpb.Status
	}{
		{name: "threshold-authorized", ns: thresholdNS, status: committerpb.Status_COMMITTED},
		{
			name: "threshold-other-key", ns: thresholdNS, signer: wrongKey,
			status: committerpb.Status_ABORTED_SIGNATURE_INVALID,
		},
		{name: "msp-authorized", ns: mspNS, signer: validMSP, status: committerpb.Status_COMMITTED},
		{name: "msp-unauthorized", ns: mspNS, signer: wrongMSP, status: committerpb.Status_ABORTED_SIGNATURE_INVALID},
	}
	txs := make([]*servicepb.LoadGenTx, 0, len(cases))
	expected := make([]committerpb.Status, 0, len(cases))
	for _, tc := range cases {
		nonce := []byte(tc.name)
		tx := &applicationpb.Tx{Namespaces: []*applicationpb.TxNamespace{{
			NsId: tc.ns, BlindWrites: []*applicationpb.Write{{Key: nonce}},
		}}}
		if tc.signer != nil {
			endorsement, signErr := tc.signer.EndorseTxNs(protoutil.ComputeTxID(nonce, c.TxBuilder.EnvCreator), tx, 0)
			require.NoError(t, signErr)
			tx.Endorsements = []*applicationpb.Endorsements{endorsement}
		}
		txs = append(txs, c.TxBuilder.MakeTxWithNonce(nonce, tx))
		expected = append(expected, tc.status)
	}
	c.SendTransactionsToOrderer(t, txs, expected)
}
