/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package verifier

import (
	"context"
	"crypto/mldsa"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/common/policydsl"
	"github.com/Chaguar/common/msp"
	"github.com/Chaguar/common/protoutil"
	"github.com/Chaguar/common/tools/cryptogen"
	"github.com/Chaguar/common/utils/certificate"
	"github.com/Chaguar/common/utils/testcrypto"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/service/verifier/policy"
	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/serve"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/test"
	"github.com/Chaguar/committer/utils/testsig"
)

const (
	testTimeout = 3 * time.Second
	fakeTxID    = "fake-id"
)

type cryptoParameters struct {
	cryptoPath     string
	update         *servicepb.VerifierUpdates
	metaTxEndorser *testsig.NsEndorser
	dataTxEndorser *testsig.NsEndorser
}

func TestVerifierSecureConnection(t *testing.T) {
	t.Parallel()
	test.RunSecureConnectionTest(
		t,
		func(t *testing.T, serverTLS, _ connection.TLSConfig) test.RPCAttempt {
			t.Helper()
			config, serverConfig := defaultConfigWithTLS(serverTLS)
			_ = newTestState(t, config, serverConfig)
			return func(ctx context.Context, t *testing.T, cfg connection.TLSConfig) error {
				t.Helper()
				client := createVerifierClientWithTLS(t, &serverConfig.GRPC.Endpoint, cfg)
				_, err := client.StartStream(ctx)
				return err
			}
		},
	)
}

func TestNoVerificationKeySet(t *testing.T) {
	t.Parallel()
	config, serverConfig := defaultConfigWithTLS(test.InsecureTLSConfig)
	c := newTestState(t, config, serverConfig)

	stream, err := c.Client.StartStream(t.Context())
	require.NoError(t, err)

	err = stream.Send(&servicepb.VerifierBatch{})
	require.NoError(t, err)

	t.Log("We should not receive any results with empty batch")
	_, ok := readStream(t, stream, testTimeout)
	require.False(t, ok)
}

func TestNoInput(t *testing.T) {
	t.Parallel()
	config, serverConfig := defaultConfigWithTLS(test.InsecureTLSConfig)
	c := newTestState(t, config, serverConfig)

	stream, err := c.Client.StartStream(t.Context())
	require.NoError(t, err)

	cp := defaultCryptoParameters(t)
	err = stream.Send(&servicepb.VerifierBatch{Update: cp.update})
	require.NoError(t, err)

	_, ok := readStream(t, stream, testTimeout)
	require.False(t, ok)
}

func TestMinimalInput(t *testing.T) {
	t.Parallel()
	config, serverConfig := defaultConfigWithTLS(test.InsecureTLSConfig)
	c := newTestState(t, config, serverConfig)

	stream, err := c.Client.StartStream(t.Context())
	require.NoError(t, err)

	cp := defaultCryptoParameters(t)

	tx1 := &applicationpb.Tx{
		Namespaces: []*applicationpb.TxNamespace{{
			NsId:      "1",
			NsVersion: 0,
			BlindWrites: []*applicationpb.Write{{
				Key: []byte("0001"),
			}},
		}},
	}
	s, err := cp.dataTxEndorser.EndorseTxNs(fakeTxID, tx1, 0)
	require.NoError(t, err)
	tx1.Endorsements = append(tx1.Endorsements, s)

	tx2 := &applicationpb.Tx{
		Namespaces: []*applicationpb.TxNamespace{{
			NsId:      "1",
			NsVersion: 0,
			BlindWrites: []*applicationpb.Write{{
				Key: []byte("0010"),
			}},
		}},
	}

	s, err = cp.dataTxEndorser.EndorseTxNs(fakeTxID, tx2, 0)
	require.NoError(t, err)
	tx2.Endorsements = append(tx2.Endorsements, s)

	tx3 := &applicationpb.Tx{
		Namespaces: []*applicationpb.TxNamespace{{
			NsId:      committerpb.MetaNamespaceID,
			NsVersion: 0,
			BlindWrites: []*applicationpb.Write{{
				Key: []byte("0011"),
			}},
		}},
	}
	s, err = cp.metaTxEndorser.EndorseTxNs(fakeTxID, tx3, 0)
	require.NoError(t, err)
	tx3.Endorsements = append(tx3.Endorsements, s)

	err = stream.Send(&servicepb.VerifierBatch{
		Update: cp.update,
		Requests: []*servicepb.TxWithRef{
			{Ref: committerpb.NewTxRef(fakeTxID, 1, 1), Content: tx1},
			{Ref: committerpb.NewTxRef(fakeTxID, 1, 1), Content: tx2},
			{Ref: committerpb.NewTxRef(fakeTxID, 1, 1), Content: tx3},
		},
	})
	require.NoError(t, err)

	ret, ok := readStream(t, stream, testTimeout)
	require.True(t, ok)
	require.Len(t, ret, 3)
}

func TestConfigRefreshRetainsNoneThresholdPolicy(t *testing.T) {
	t.Parallel()

	cryptoPath := t.TempDir()
	initialBlock, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(cryptoPath, &testcrypto.ConfigBlock{})
	require.NoError(t, err)
	refreshedBlock, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(cryptoPath, &testcrypto.ConfigBlock{
		PeerOrganizationCount: 1,
	})
	require.NoError(t, err)

	config, serverConfig := defaultConfigQuickCutoff()
	c := newTestState(t, config, serverConfig)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	stream, err := c.Client.StartStream(ctx)
	require.NoError(t, err)

	const namespace = "unsigned"
	nsPolicy := policy.MakePolicy(t, namespace, &applicationpb.NamespacePolicy{
		Rule: &applicationpb.NamespacePolicy_ThresholdRule{
			ThresholdRule: &applicationpb.ThresholdRule{Scheme: signature.NoScheme},
		},
	})
	tx := makeTX(namespace)
	tx.Endorsements = []*applicationpb.Endorsements{{}}

	// Step 1: Install the NONE policy and verify an unsigned transaction.
	t.Log("Step 1: Install the NONE policy and verify an unsigned transaction")
	requireTestCase(t, stream, &testCase{
		update: &servicepb.VerifierUpdates{
			Config:            &applicationpb.ConfigTransaction{Envelope: initialBlock.Data.Data[0]},
			NamespacePolicies: &applicationpb.NamespacePolicies{Policies: []*applicationpb.PolicyItem{nsPolicy}},
		},
		req:            &servicepb.TxWithRef{Ref: committerpb.NewTxRef(fakeTxID, 1, 0), Content: tx},
		expectedStatus: committerpb.Status_COMMITTED,
	})

	// Step 2: Refresh the config without resending the policy, then verify another unsigned transaction.
	t.Log("Step 2: Refresh the config and verify an unsigned transaction under the retained policy")
	requireTestCase(t, stream, &testCase{
		update: &servicepb.VerifierUpdates{
			Config: &applicationpb.ConfigTransaction{Envelope: refreshedBlock.Data.Data[0]},
		},
		req:            &servicepb.TxWithRef{Ref: committerpb.NewTxRef("after-refresh", 2, 0), Content: tx},
		expectedStatus: committerpb.Status_COMMITTED,
	})
}

func TestSignatureRule(t *testing.T) {
	t.Parallel()
	for _, keyAlgorithm := range []string{cryptogen.ECDSA, cryptogen.MLDSA65} {
		t.Run(keyAlgorithm, func(t *testing.T) {
			t.Parallel()
			checkSignatureRule(t, keyAlgorithm)
		})
	}
}

func checkSignatureRule(t *testing.T, keyAlgorithm string) {
	t.Helper()
	config, serverConfig := defaultConfigQuickCutoff()
	c := newTestState(t, config, serverConfig)

	stream, err := c.Client.StartStream(t.Context())
	require.NoError(t, err)

	const namespace = "2"
	configTx, identities := signatureRuleCrypto(t, keyAlgorithm)
	authorized := identities[:2]
	update := &servicepb.VerifierUpdates{
		Config: configTx,
		NamespacePolicies: &applicationpb.NamespacePolicies{
			Policies: []*applicationpb.PolicyItem{signatureRulePolicy(t, namespace, authorized)},
		},
	}

	var cachedReq *servicepb.TxWithRef
	for _, tc := range []struct {
		name       string
		certType   int
		identities []msp.SigningIdentity
		tamper     bool
		status     committerpb.Status
	}{
		{
			name: "cached certificate IDs", certType: testsig.CreatorID,
			identities: authorized, status: committerpb.Status_COMMITTED,
		},
		{
			name: "full certificates", certType: testsig.CreatorCertificate,
			identities: authorized, status: committerpb.Status_COMMITTED,
		},
		{
			name: "tampered signed data", certType: testsig.CreatorCertificate, identities: authorized,
			tamper: true, status: committerpb.Status_ABORTED_SIGNATURE_INVALID,
		},
		{
			name: "client not named in policy from an authorized MSP", certType: testsig.CreatorCertificate,
			identities: identities[1:], status: committerpb.Status_ABORTED_SIGNATURE_INVALID,
		},
	} {
		t.Log(tc.name)
		signer, signerErr := testsig.NewNsEndorserFromMsp(tc.certType, tc.identities...)
		require.NoError(t, signerErr)
		req := &servicepb.TxWithRef{Ref: committerpb.NewTxRef(fakeTxID, 1, 1), Content: makeTX(namespace)}
		endorse(t, req.Content, signer)
		if tc.tamper {
			req.Content.Namespaces[0].BlindWrites[0].Key = []byte("changed after signing")
		}

		requireTestCase(t, stream, &testCase{update: update, req: req, expectedStatus: tc.status})
		update = nil
		if tc.certType == testsig.CreatorID {
			cachedReq = req
		}
	}

	// Recheck the same valid endorsement after its MSPs leave the channel.
	configBlock, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(t.TempDir(), &testcrypto.ConfigBlock{})
	require.NoError(t, err)
	requireTestCase(t, stream, &testCase{
		update: &servicepb.VerifierUpdates{
			Config: &applicationpb.ConfigTransaction{Envelope: configBlock.Data.Data[0]},
		},
		req:            cachedReq,
		expectedStatus: committerpb.Status_ABORTED_SIGNATURE_INVALID,
	})
}

func signatureRulePolicy(t *testing.T, namespace string, identities []msp.SigningIdentity) *applicationpb.PolicyItem {
	t.Helper()
	serialized := make([][]byte, len(identities))
	for i, id := range identities {
		var err error
		serialized[i], err = id.Serialize()
		require.NoError(t, err)
	}
	return policy.MakePolicy(t, namespace, &applicationpb.NamespacePolicy{
		Rule: &applicationpb.NamespacePolicy_MspRule{
			MspRule: protoutil.MarshalOrPanic(policydsl.Envelope(
				policydsl.And(policydsl.SignedBy(0), policydsl.SignedBy(1)), serialized,
			)),
		},
	})
}

func signatureRuleCrypto(t *testing.T, keyAlgorithm string) (*applicationpb.ConfigTransaction, []msp.SigningIdentity) {
	t.Helper()
	const org = "peer-org-0"
	const user = "other"
	const domain = org + ".com"
	config := &testcrypto.ConfigBlock{
		PeerOrganizationCount: 2,
		PublicKeyAlgorithm:    keyAlgorithm,
		OrgUsers:              map[string][]string{org: {user}},
	}

	cryptoPath := t.TempDir()
	block, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(cryptoPath, config)
	require.NoError(t, err)

	identities, err := testcrypto.GetPeersIdentities(cryptoPath)
	require.NoError(t, err)
	require.Len(t, identities, int(config.PeerOrganizationCount))

	// This client shares an MSP with an authorized signer but is not named in the policy.
	named, err := testcrypto.GetSigningIdentities(&msp.DirLoadParameters{
		MspName: org,
		MspDir: filepath.Join(cryptoPath, cryptogen.PeerOrganizationsDir,
			domain, cryptogen.UsersDir, user+"@"+domain, cryptogen.MSPDir),
	})
	require.NoError(t, err)
	identities = append(identities, named...)

	if keyAlgorithm == cryptogen.MLDSA65 {
		for _, identity := range identities {
			requireMLDSA65Identity(t, identity)
		}
	}

	return &applicationpb.ConfigTransaction{Envelope: block.Data.Data[0]}, identities
}

func requireMLDSA65Identity(t *testing.T, identity msp.SigningIdentity) {
	t.Helper()
	certPEM, err := identity.GetCertificatePEM()
	require.NoError(t, err)
	cert, err := certificate.GetCertFromBytes(certPEM)
	require.NoError(t, err)

	pub, ok := cert.PublicKey.(*mldsa.PublicKey)
	require.Truef(t, ok, "expected ML-DSA key for %s, got %T", identity.GetMSPIdentifier(), cert.PublicKey)
	require.Equal(t, mldsa.MLDSA65(), pub.Parameters(), identity.GetMSPIdentifier())
}

func TestMLDSAThresholdMixedStream(t *testing.T) {
	t.Parallel()
	config, serverConfig := defaultConfigQuickCutoff()
	c := newTestState(t, config, serverConfig)
	stream, err := c.Client.StartStream(t.Context())
	require.NoError(t, err)

	cp := defaultCryptoParameters(t)
	signingKey, verificationKey := testsig.NewKeyPair(signature.Mldsa)
	signer, err := testsig.NewNsEndorserFromKey(signature.Mldsa, signingKey)
	require.NoError(t, err)
	nsPolicy := &applicationpb.NamespacePolicy{Rule: &applicationpb.NamespacePolicy_ThresholdRule{
		ThresholdRule: &applicationpb.ThresholdRule{Scheme: signature.Mldsa, PublicKey: verificationKey},
	}}
	policies := cp.update.NamespacePolicies
	policies.Policies = append(policies.Policies, policy.MakePolicy(t, "2", nsPolicy))

	// Step 1: A valid ECDSA endorsement cannot rescue an invalid ML-DSA endorsement.
	t.Log("Step 1: Reject a mixed transaction with an invalid ML-DSA endorsement")
	badTx := makeTX("1", "2")
	legacy, err := cp.dataTxEndorser.EndorseTxNs("bad", badTx, 0)
	require.NoError(t, err)
	invalid := testsig.CreateEndorsementsForThresholdRule([]byte{1})[0]
	badTx.Endorsements = []*applicationpb.Endorsements{legacy, invalid}
	requireTestCase(t, stream, &testCase{
		update:         cp.update,
		req:            &servicepb.TxWithRef{Ref: committerpb.NewTxRef("bad", 1, 0), Content: badTx},
		expectedStatus: committerpb.Status_ABORTED_SIGNATURE_INVALID,
	})

	// Step 2: Both policies still verify on the same stream.
	t.Log("Step 2: Accept a later mixed transaction with both valid endorsements")
	goodTx := makeTX("1", "2")
	legacy, err = cp.dataTxEndorser.EndorseTxNs("good", goodTx, 0)
	require.NoError(t, err)
	pq, err := signer.EndorseTxNs("good", goodTx, 1)
	require.NoError(t, err)
	goodTx.Endorsements = []*applicationpb.Endorsements{legacy, pq}
	requireTestCase(t, stream, &testCase{
		req:            &servicepb.TxWithRef{Ref: committerpb.NewTxRef("good", 1, 1), Content: goodTx},
		expectedStatus: committerpb.Status_COMMITTED,
	})
}

func TestBadSignature(t *testing.T) {
	t.Parallel()
	config, serverConfig := defaultConfigQuickCutoff()
	c := newTestState(t, config, serverConfig)

	stream, err := c.Client.StartStream(t.Context())
	require.NoError(t, err)

	cp := defaultCryptoParameters(t)
	err = stream.Send(&servicepb.VerifierBatch{Update: cp.update})
	require.NoError(t, err)

	requireTestCase(t, stream, &testCase{
		req: &servicepb.TxWithRef{
			Ref: committerpb.NewTxRef(fakeTxID, 1, 0),
			Content: &applicationpb.Tx{
				Namespaces: []*applicationpb.TxNamespace{{
					NsId:      "1",
					NsVersion: 0,
					ReadWrites: []*applicationpb.ReadWrite{
						{Key: make([]byte, 0)},
					},
				}},
				Endorsements: testsig.CreateEndorsementsForThresholdRule([]byte{0}, []byte{1}, []byte{2}),
			},
		},
		expectedStatus: committerpb.Status_ABORTED_SIGNATURE_INVALID,
	})
}

func TestUpdatePolicies(t *testing.T) {
	t.Parallel()
	config, serverConfig := defaultConfigQuickCutoff()
	c := newTestState(t, config, serverConfig)

	ns1 := "ns1"
	ns2 := "ns2"
	tx := makeTX(ns1, ns2)

	t.Run("invalid update stops stream", func(t *testing.T) {
		t.Parallel()
		stream, err := c.Client.StartStream(t.Context())
		require.NoError(t, err)

		cp := defaultCryptoParameters(t)

		ns1Policy, _ := makePolicyItem(t, ns1)
		ns2Policy, _ := makePolicyItem(t, ns2)
		err = stream.Send(&servicepb.VerifierBatch{
			Update: &servicepb.VerifierUpdates{
				Config: cp.update.Config,
				NamespacePolicies: &applicationpb.NamespacePolicies{
					Policies: []*applicationpb.PolicyItem{ns1Policy, ns2Policy},
				},
			},
		})
		require.NoError(t, err)

		// We attempt a bad policies update.
		// We expect no update since one of the given policies are invalid.
		p3, _ := makePolicyItem(t, ns1)
		err = stream.Send(&servicepb.VerifierBatch{
			Update: &servicepb.VerifierUpdates{
				NamespacePolicies: &applicationpb.NamespacePolicies{
					Policies: []*applicationpb.PolicyItem{
						p3,
						policy.MakePolicy(t, ns2, policy.MakeECDSAThresholdRuleNsPolicy([]byte("bad-key"))),
					},
				},
			},
		})
		require.NoError(t, err)

		_, err = stream.Recv()
		require.Error(t, err)
		require.Contains(t, err.Error(), ErrUpdatePolicies.Error())
	})

	t.Run("partial update", func(t *testing.T) {
		t.Parallel()
		stream, err := c.Client.StartStream(t.Context())
		require.NoError(t, err)

		cp := defaultCryptoParameters(t)

		ns1Policy, ns1Signer := makePolicyItem(t, ns1)
		ns2Policy, _ := makePolicyItem(t, ns2)
		err = stream.Send(&servicepb.VerifierBatch{
			Update: &servicepb.VerifierUpdates{
				Config: cp.update.Config,
				NamespacePolicies: &applicationpb.NamespacePolicies{
					Policies: []*applicationpb.PolicyItem{ns1Policy, ns2Policy},
				},
			},
		})
		require.NoError(t, err)

		ns2PolicyUpdate, ns2Signer := makePolicyItem(t, ns2)
		err = stream.Send(&servicepb.VerifierBatch{
			Update: &servicepb.VerifierUpdates{
				NamespacePolicies: &applicationpb.NamespacePolicies{
					Policies: []*applicationpb.PolicyItem{ns2PolicyUpdate},
				},
			},
		})
		require.NoError(t, err)

		endorse(t, tx, ns1Signer, ns2Signer)
		requireTestCase(t, stream, &testCase{
			req: &servicepb.TxWithRef{
				Ref:     committerpb.NewTxRef(fakeTxID, 1, 1),
				Content: tx,
			},
			expectedStatus: committerpb.Status_COMMITTED,
		})
	})
}

func TestMultipleUpdatePolicies(t *testing.T) {
	t.Parallel()
	config, serverConfig := defaultConfigQuickCutoff()
	c := newTestState(t, config, serverConfig)

	ns := make([]string, 101)
	for i := range ns {
		ns[i] = fmt.Sprintf("%d", i)
	}

	stream, err := c.Client.StartStream(t.Context())
	require.NoError(t, err)

	cp := defaultCryptoParameters(t)

	// Each policy update will update a unique namespace, and the common namespace.
	updateCount := len(ns) - 1
	uniqueNsEndorsers := make([]*testsig.NsEndorser, updateCount)
	commonNsEndorsers := make([]*testsig.NsEndorser, updateCount)
	for i := range updateCount {
		uniqueNsPolicy, uniqueNsEndorser := makePolicyItem(t, ns[i])
		uniqueNsEndorsers[i] = uniqueNsEndorser
		commonNsPolicy, commonNsEndorser := makePolicyItem(t, ns[len(ns)-1])
		commonNsEndorsers[i] = commonNsEndorser
		p := &servicepb.VerifierUpdates{
			Config: cp.update.Config,
			NamespacePolicies: &applicationpb.NamespacePolicies{
				Policies: []*applicationpb.PolicyItem{uniqueNsPolicy, commonNsPolicy},
			},
		}
		err = stream.Send(&servicepb.VerifierBatch{
			Update: p,
		})
		require.NoError(t, err)
	}

	// The following TX updates all the namespaces.
	// We attempt this TX with each of the attempted policies for the common namespace.
	// One and only one should succeed.
	tx := makeTX(ns...)
	success := 0
	for i := range updateCount {
		endorse(t, tx, append(uniqueNsEndorsers, commonNsEndorsers[i])...)
		require.NoError(t, stream.Send(&servicepb.VerifierBatch{
			Requests: []*servicepb.TxWithRef{{
				Ref:     committerpb.NewTxRef(fakeTxID, 0, 0),
				Content: tx,
			}},
		}))

		txStatus, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, txStatus)
		require.Len(t, txStatus.TxResult, 1)
		if txStatus.TxResult[0].Status.Status == committerpb.Status_COMMITTED {
			success++
		}
	}
	require.Equal(t, 1, success)

	// The following TX updates all the namespaces but the common one.
	// It must succeed.
	tx = makeTX(ns[:updateCount]...)
	endorse(t, tx, uniqueNsEndorsers...)
	requireTestCase(t, stream, &testCase{
		req: &servicepb.TxWithRef{
			Ref:     committerpb.NewTxRef(fakeTxID, 1, 1),
			Content: tx,
		},
		expectedStatus: committerpb.Status_COMMITTED,
	})
}

type testCase struct {
	update         *servicepb.VerifierUpdates
	req            *servicepb.TxWithRef
	expectedStatus committerpb.Status
}

func endorse(t *testing.T, tx *applicationpb.Tx, signers ...*testsig.NsEndorser) {
	t.Helper()
	tx.Endorsements = make([]*applicationpb.Endorsements, len(signers))
	for i, s := range signers {
		endorsements, err := s.EndorseTxNs(fakeTxID, tx, i)
		require.NoError(t, err)
		tx.Endorsements[i] = endorsements
	}
}

func makeTX(namespaces ...string) *applicationpb.Tx {
	tx := &applicationpb.Tx{
		Namespaces: make([]*applicationpb.TxNamespace, len(namespaces)),
	}
	for i, ns := range namespaces {
		tx.Namespaces[i] = &applicationpb.TxNamespace{
			NsId:      ns,
			NsVersion: 0,
			BlindWrites: []*applicationpb.Write{{
				Key: []byte("0001"),
			}},
		}
	}
	return tx
}

func makePolicyItem(t *testing.T, ns string) (*applicationpb.PolicyItem, *testsig.NsEndorser) {
	t.Helper()
	signingKey, verificationKey := testsig.NewKeyPair(signature.Ecdsa)
	txEndorser, err := testsig.NewNsEndorserFromKey(signature.Ecdsa, signingKey)
	require.NoError(t, err)
	return policy.MakePolicy(t, ns, policy.MakeECDSAThresholdRuleNsPolicy(verificationKey)), txEndorser
}

func requireTestCase(
	t *testing.T,
	stream servicepb.Verifier_StartStreamClient,
	tt *testCase,
) {
	t.Helper()
	err := stream.Send(&servicepb.VerifierBatch{
		Update:   tt.update,
		Requests: []*servicepb.TxWithRef{tt.req},
	})
	require.NoError(t, err)

	txStatus, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, txStatus)
	require.Len(t, txStatus.TxResult, 1)
	resp := txStatus.TxResult[0].Status
	require.NotNil(t, resp)
	test.RequireProtoEqual(t, tt.req.Ref, resp.Ref)
	require.Equal(t, tt.expectedStatus.String(), resp.Status.String())
}

// State test state.
type State struct {
	Service *Server
	Client  servicepb.VerifierClient
}

func newTestState(tb testing.TB, config *Config, serverConfig *serve.Config) *State {
	tb.Helper()
	service := New(config)
	test.RunServiceAndServeForTest(tb.Context(), tb, service, serverConfig)

	return &State{
		Service: service,
		Client:  createVerifierClientWithTLS(tb, &serverConfig.GRPC.Endpoint, test.InsecureTLSConfig),
	}
}

func readStream(
	t *testing.T,
	stream servicepb.Verifier_StartStreamClient,
	timeout time.Duration,
) ([]*servicepb.TxResult, bool) {
	t.Helper()
	outputChan := make(chan []*servicepb.TxResult, 1)
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	go func() {
		response, err := stream.Recv()
		if err == nil && response != nil && len(response.TxResult) > 0 {
			channel.NewWriter(ctx, outputChan).Write(response.TxResult)
		}
	}()
	return channel.NewReader(ctx, outputChan).Read()
}

func defaultCryptoParameters(tb testing.TB) cryptoParameters {
	tb.Helper()
	ret := cryptoParameters{
		cryptoPath: tb.TempDir(),
	}

	configBlock, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(ret.cryptoPath, &testcrypto.ConfigBlock{
		PeerOrganizationCount: 2,
	})
	require.NoError(tb, err)

	// Meta-namespace uses LifecycleEndorsement policy (MSP-based) from the config block.
	ret.metaTxEndorser = workload.NewPolicyEndorserFromMsp(tb, ret.cryptoPath)
	require.NoError(tb, err)

	dataTxSigningKey, dataTxVerificationKey := testsig.NewKeyPair(signature.Ecdsa)
	ret.dataTxEndorser, err = testsig.NewNsEndorserFromKey(signature.Ecdsa, dataTxSigningKey)
	require.NoError(tb, err)
	ret.update = &servicepb.VerifierUpdates{
		Config: &applicationpb.ConfigTransaction{
			Envelope: configBlock.Data.Data[0],
		},
		NamespacePolicies: &applicationpb.NamespacePolicies{
			Policies: []*applicationpb.PolicyItem{
				policy.MakePolicy(tb, "1", policy.MakeECDSAThresholdRuleNsPolicy(dataTxVerificationKey)),
			},
		},
	}
	return ret
}

func defaultConfigWithTLS(tlsConfig connection.TLSConfig) (*Config, *serve.Config) {
	config := &Config{
		BatchSizeCutoff:   3,
		BatchTimeCutoff:   1 * time.Hour,
		Parallelism:       3,
		ChannelBufferSize: 1,
	}
	return config, test.NewLocalHostServiceConfig(tlsConfig)
}

func defaultConfigQuickCutoff() (*Config, *serve.Config) {
	config, serverConfig := defaultConfigWithTLS(test.InsecureTLSConfig)
	config.BatchSizeCutoff = 1
	return config, serverConfig
}

//nolint:ireturn // returning a gRPC client interface is intentional for test purpose.
func createVerifierClientWithTLS(
	tb testing.TB,
	ep *connection.Endpoint,
	tlsCfg connection.TLSConfig,
) servicepb.VerifierClient {
	tb.Helper()
	return test.CreateClientWithTLS(tb, ep, tlsCfg, servicepb.NewVerifierClient)
}
