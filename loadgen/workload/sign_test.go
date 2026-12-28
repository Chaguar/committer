/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package workload

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/common/crypto/tlsgen"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/testsig"
)

func TestNewPolicyEndorserMLDSAKeyPath(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	signingKey, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	verificationKey, err := x509.MarshalPKIXPublicKey(key.PublicKey())
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1)}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, key.PublicKey(), key)
	require.NoError(t, err)

	signingKeyPath := writeTestFile(t, dir, "key.der", signingKey)
	pemKeyPath := writeTestFile(t, dir, "priv_sk",
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: signingKey}))
	verificationKeyPath := writeTestFile(t, dir, "pub.der", verificationKey)
	mldsaCertPath := writeTestFile(t, dir, "mldsa-cert.pem",
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}))

	for _, tc := range []struct {
		name    string
		keyPath *KeyPath
	}{
		{
			name:    "DER verification key",
			keyPath: &KeyPath{SigningKey: signingKeyPath, VerificationKey: verificationKeyPath},
		},
		{
			name:    "ML-DSA sign certificate",
			keyPath: &KeyPath{SigningKey: signingKeyPath, SignCertificate: mldsaCertPath},
		},
		{
			name:    "PEM signing key and certificate",
			keyPath: &KeyPath{SigningKey: pemKeyPath, SignCertificate: mldsaCertPath},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			policy := &Policy{Scheme: signature.Mldsa, KeyPath: tc.keyPath}
			endorser, nsPolicy := newPolicyEndorser("", policy)
			requireEndorsementVerifies(t, endorser, nsPolicy)
		})
	}
}

func TestNewPolicyEndorserMLDSARejectsECDSACertificate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	signingKey, _ := testsig.NewKeyPair(signature.Mldsa)
	ca, err := tlsgen.NewCA()
	require.NoError(t, err)
	certPath := writeTestFile(t, dir, "ecdsa-cert.pem", ca.CertBytes())
	policy := &Policy{
		Scheme: signature.Mldsa,
		KeyPath: &KeyPath{
			SigningKey:      writeTestFile(t, dir, "key.der", signingKey),
			SignCertificate: certPath,
		},
	}
	require.PanicsWithError(t, "could not read sign cert from "+certPath+
		": certificate public key type *ecdsa.PublicKey does not match scheme ML-DSA",
		func() { newPolicyEndorser("", policy) })
}

func requireEndorsementVerifies(
	t *testing.T, endorser *testsig.NsEndorser, nsPolicy *applicationpb.NamespacePolicy,
) {
	t.Helper()
	verifier, err := signature.NewNsVerifier(nsPolicy, nil)
	require.NoError(t, err)
	const txID = "tx"
	tx := &applicationpb.Tx{Namespaces: []*applicationpb.TxNamespace{{NsId: "ns"}}}
	endorsement, err := endorser.EndorseTxNs(txID, tx, 0)
	require.NoError(t, err)
	tx.Endorsements = []*applicationpb.Endorsements{endorsement}
	require.NoError(t, verifier.VerifyNs(txID, tx, 0))
}

func writeTestFile(t *testing.T, dir, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, content, 0o600))
	return path
}
