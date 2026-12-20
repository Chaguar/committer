/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package signature_test

import (
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"math/big"
	"slices"
	"testing"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/testsig"
)

func TestMLDSAThresholdVerification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		params mldsa.Parameters
	}{
		{"ML-DSA-44", mldsa.MLDSA44()},
		{"ML-DSA-65", mldsa.MLDSA65()},
		{"ML-DSA-87", mldsa.MLDSA87()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testMLDSAThresholdVerification(t, tc.params)
		})
	}
}

func TestMLDSAThresholdRejectsInvalidKeys(t *testing.T) {
	t.Parallel()
	sk, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(sk.PublicKey())
	require.NoError(t, err)
	edKey, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	edDER, err := x509.MarshalPKIXPublicKey(edKey)
	require.NoError(t, err)
	var sequence asn1.RawValue
	_, err = asn1.Unmarshal(der, &sequence)
	require.NoError(t, err)
	sequence.FullBytes = nil
	sequence.Bytes = append(sequence.Bytes, asn1.NullBytes...)
	extraField, err := asn1.Marshal(sequence)
	require.NoError(t, err)

	var spki struct {
		Algorithm pkix.AlgorithmIdentifier
		PublicKey asn1.BitString
	}
	_, err = asn1.Unmarshal(der, &spki)
	require.NoError(t, err)
	spki.Algorithm.Parameters = asn1.NullRawValue
	withNullParams, err := asn1.Marshal(spki)
	require.NoError(t, err)

	template := &x509.Certificate{SerialNumber: big.NewInt(1)}
	certDER, err := x509.CreateCertificate(nil, template, template, sk.PublicKey(), sk)
	require.NoError(t, err)

	const parseErr = "cannot parse ML-DSA public key"
	for _, tc := range []struct {
		name        string
		key         []byte
		expectedErr string
	}{
		{"empty", nil, parseErr},
		{"truncated DER", der[:len(der)-1], parseErr},
		{"concatenated DER", slices.Concat(der, der), parseErr},
		{"NULL algorithm parameters", withNullParams, parseErr},
		{"DER certificate", certDER, parseErr},
		{"extra SPKI field", extraField, "not canonical DER SubjectPublicKeyInfo"},
		{"bare key", sk.PublicKey().Bytes(), parseErr},
		{"PEM", pem.EncodeToMemory(&pem.Block{Type: publicKeyPEMType, Bytes: der}), parseErr},
		{"Ed25519 SPKI", edDER, "public key is not ML-DSA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := signature.NewNsVerifierFromKey(signature.Mldsa, tc.key)
			require.ErrorContains(t, err, tc.expectedErr)
		})
	}
}

func testMLDSAThresholdVerification(t *testing.T, params mldsa.Parameters) {
	t.Helper()
	sk, err := mldsa.GenerateKey(params)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(sk.PublicKey())
	require.NoError(t, err)
	v, err := signature.NewNsVerifierFromKey("mL-dSa", der)
	require.NoError(t, err)

	const txID = "txid"
	tx := newMLDSATx()
	msg, err := tx.Namespaces[0].QuickASN1Marshal(txID, tx.Metadata)
	require.NoError(t, err)
	good, err := sk.Sign(nil, msg, nil)
	require.NoError(t, err)
	wrongSigner, err := mldsa.GenerateKey(params)
	require.NoError(t, err)
	wrong, err := wrongSigner.Sign(nil, msg, nil)
	require.NoError(t, err)
	contextual, err := sk.Sign(nil, msg, &mldsa.Options{Context: "other"})
	require.NoError(t, err)
	digest := sha256.Sum256(msg)
	prehashed, err := sk.Sign(nil, digest[:], nil)
	require.NoError(t, err)

	tx.Endorsements = testsig.CreateEndorsementsForThresholdRule(good)
	require.NoError(t, v.VerifyNs(txID, tx, 0))
	// A later invalid endorsement must not invalidate the first one.
	tx.Endorsements[0].EndorsementsWithIdentity = append(tx.Endorsements[0].EndorsementsWithIdentity,
		&applicationpb.EndorsementWithIdentity{Endorsement: wrong})
	require.NoError(t, v.VerifyNs(txID, tx, 0))

	for _, tc := range []struct {
		name      string
		sig       []byte
		metadata  string
		wantCause string
	}{
		{name: "tampered metadata", sig: good, metadata: "tampered"},
		{name: "wrong signer", sig: wrong},
		{name: "malformed signature", sig: good[:len(good)-1], wantCause: "invalid signature length"},
		{name: "nonempty context", sig: contextual},
		{name: "prehashed message", sig: prehashed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tx := newMLDSATx()
			if tc.metadata != "" {
				tx.Metadata[0] = []byte(tc.metadata)
			}
			// With unchanged metadata, the valid second endorsement must not rescue the first.
			tx.Endorsements = []*applicationpb.Endorsements{{
				EndorsementsWithIdentity: []*applicationpb.EndorsementWithIdentity{
					{Endorsement: tc.sig},
					{Endorsement: good},
				},
			}}
			err := v.VerifyNs(txID, tx, 0)
			require.ErrorIs(t, err, signature.ErrSignatureMismatch)
			if tc.wantCause != "" {
				require.ErrorContains(t, err, tc.wantCause)
			}
		})
	}
}

func newMLDSATx() *applicationpb.Tx {
	return &applicationpb.Tx{
		Namespaces: []*applicationpb.TxNamespace{{NsId: "ns", NsVersion: 1}},
		Metadata:   [][]byte{[]byte("value")},
	}
}
