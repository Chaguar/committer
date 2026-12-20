/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package testsig

import (
	"crypto/mldsa"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"strings"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/msp"
	"github.com/Chaguar/common/utils/certificate"
	"github.com/cockroachdb/errors"
	"github.com/hyperledger/fabric-lib-go/bccsp"

	"github.com/Chaguar/committer/utils/signature"
)

// NsEndorser endorse a transaction's namespace.
// It converts a TX into a ASN1 message, and then uses the message endorser interface to endorse it.
// It also implements the endorser interface, which can endorse raw messages.
type NsEndorser struct {
	endorser
}

var dummyEndorsement = CreateEndorsementsForThresholdRule(make([]byte, 0))[0]

// NewNsEndorserFromKey creates a new NsEndorser according to the key and scheme.
func NewNsEndorserFromKey(scheme signature.Scheme, key []byte) (*NsEndorser, error) {
	var e endorser
	switch strings.ToUpper(scheme) {
	case signature.NoScheme, "":
		e = nil
	case signature.Ecdsa:
		signingKey, err := ParseSigningKey(key)
		if err != nil {
			return nil, err
		}
		signer, err := newEcdsaSigner(signingKey)
		if err != nil {
			return nil, err
		}
		e = &keyEndorser{signer: signer}
	case signature.Bls:
		sk := big.NewInt(0)
		sk.SetBytes(key)
		e = &keyEndorser{signer: &blsSigner{sk}}
	case signature.Eddsa:
		e = &keyEndorser{signer: &eddsaSigner{PrivateKey: key}}
	case signature.Mldsa:
		if block, _ := pem.Decode(key); block != nil {
			if block.Type != "PRIVATE KEY" {
				return nil, errors.Newf("unsupported ML-DSA signing key PEM block type: %s", block.Type)
			}
			key = block.Bytes
		}
		sk, err := x509.ParsePKCS8PrivateKey(key)
		if err != nil {
			return nil, errors.Wrap(err, "cannot parse ML-DSA signing key")
		}
		mldsaKey, ok := sk.(*mldsa.PrivateKey)
		if !ok {
			return nil, errors.New("signing key is not ML-DSA")
		}
		e = &mlDSAEndorser{key: mldsaKey}
	default:
		return nil, errors.Newf("scheme '%v' not supported", scheme)
	}
	return &NsEndorser{endorser: e}, nil
}

// NewNsEndorserFromMsp creates a new NsEndorser using identities.
// This endorser will create an endorsement for each MSP provided.
func NewNsEndorserFromMsp(certType int, identities ...msp.SigningIdentity) (*NsEndorser, error) {
	e := &mspEndorser{
		certType:   certType,
		identities: identities,
		mspIDs:     make([][]byte, len(identities)),
		certsBytes: make([][]byte, len(identities)),
	}
	for i, id := range identities {
		e.mspIDs[i] = []byte(id.GetMSPIdentifier())
		idBytes, err := id.GetCertificatePEM()
		if err != nil {
			return nil, err
		}
		if certType == CreatorID {
			idBytes, err = certificate.DigestPemContent(idBytes, bccsp.SHA256)
			if err != nil {
				return nil, err
			}
		}
		e.certsBytes[i] = idBytes
	}
	return &NsEndorser{endorser: e}, nil
}

// EndorseTxNs endorses a transaction's namespace.
func (v *NsEndorser) EndorseTxNs(txID string, tx *applicationpb.Tx, nsIdx int) (*applicationpb.Endorsements, error) {
	if nsIdx < 0 || nsIdx >= len(tx.Namespaces) {
		return nil, errors.New("namespace index out of range")
	}
	if v.endorser == nil {
		return dummyEndorsement, nil
	}
	// QuickASN1Marshal encodes the namespace directly instead of reflecting over an intermediate
	// struct tree, and produces the same bytes.
	msg, err := tx.Namespaces[nsIdx].QuickASN1Marshal(txID, tx.Metadata)
	if err != nil {
		return nil, err
	}
	return v.Endorse(msg)
}
