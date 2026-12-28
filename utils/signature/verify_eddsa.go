/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package signature

import (
	"crypto/ed25519"

	"github.com/cockroachdb/errors"
)

// edDSAVerifier verifies using the EdDSA scheme.
type edDSAVerifier struct {
	PublicKey ed25519.PublicKey
}

var defaultOptions = ed25519.Options{
	Context: "Example_ed25519ctx",
}

func newEdDSAVerifier(key []byte) (*edDSAVerifier, error) {
	// ed25519.VerifyWithOptions panics if the public key has the wrong length.
	if len(key) != ed25519.PublicKeySize {
		return nil, errors.Newf("invalid EdDSA public key length: got %d, want %d", len(key), ed25519.PublicKeySize)
	}
	return &edDSAVerifier{PublicKey: key}, nil
}

// verifyDigest verifies a digest given a signature.
func (v *edDSAVerifier) verifyDigest(digest Digest, signature Signature) error {
	err := ed25519.VerifyWithOptions(v.PublicKey, digest, signature, &defaultOptions)
	if err != nil {
		return errors.Join(ErrSignatureMismatch, err)
	}
	return nil
}
