/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package signature

import (
	"bytes"
	"crypto/mldsa"
	"crypto/x509"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/msp"
	"github.com/cockroachdb/errors"
)

// mlDSAVerifier verifies pure ML-DSA signatures over the raw message. Unlike keyVerifier, it does
// not prehash, so it cannot be a digestVerifier.
type mlDSAVerifier struct {
	key *mldsa.PublicKey
}

// newMLDSAVerifier accepts only a canonical DER SubjectPublicKeyInfo for ML-DSA-44, -65, or -87.
func newMLDSAVerifier(der []byte) (*mlDSAVerifier, error) {
	parsed, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, errors.Wrap(err, "cannot parse ML-DSA public key")
	}

	key, ok := parsed.(*mldsa.PublicKey)
	if !ok {
		return nil, errors.New("public key is not ML-DSA")
	}

	// ParsePKIXPublicKey can ignore extra fields inside the SPKI sequence.
	canonical, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		return nil, errors.Wrap(err, "cannot encode ML-DSA public key")
	}
	if !bytes.Equal(der, canonical) {
		return nil, errors.New("ML-DSA public key is not canonical DER SubjectPublicKeyInfo")
	}

	return &mlDSAVerifier{key: key}, nil
}

// UpdateIdentities is nop for mlDSAVerifier.
func (*mlDSAVerifier) UpdateIdentities(msp.IdentityDeserializer) error {
	return nil
}

// Verify checks only the first endorsement, like other threshold verifiers.
func (v *mlDSAVerifier) Verify(data []byte, endorsements []*applicationpb.EndorsementWithIdentity) error {
	if len(endorsements) == 0 {
		return errors.New("no endorsements provided for key-based verification")
	}

	if err := mldsa.Verify(v.key, data, endorsements[0].GetEndorsement(), nil); err != nil {
		return errors.Join(ErrSignatureMismatch, err)
	}
	return nil
}
