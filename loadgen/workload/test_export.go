/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package workload

import (
	"sync"
	"testing"

	"github.com/Chaguar/common/utils/testcrypto"
	"github.com/stretchr/testify/require"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/testsig"
)

// GenerateTransactions builds and signs count transactions for tests and benchmarks, splitting them
// across the profile's workers. A transaction depends only on its index, so the TX IDs and contents,
// returned in index order, are the same for any number of workers.
func GenerateTransactions(tb testing.TB, p *Profile, count int) []*servicepb.LoadGenTx {
	tb.Helper()
	if p == nil {
		p = DefaultProfile(1)
	}
	require.Positive(tb, count)
	gens, err := newIndependentTxGenerators(p, NewTxCounter(p.Transaction))
	require.NoError(tb, err)

	txs := make([]*servicepb.LoadGenTx, count)
	chunk := (count + len(gens) - 1) / len(gens)
	var wg sync.WaitGroup
	for i, g := range gens {
		n := min(chunk, count-i*chunk)
		if n <= 0 {
			break
		}
		wg.Go(func() {
			batch, base := g.buildBatch(uint64(n)) //nolint:gosec // n is positive.
			copy(txs[base:], g.signBatch(batch, base))
		})
	}
	wg.Wait()
	return txs
}

// DefaultProfileWithScheme is DefaultProfile with the generated namespace signed by scheme.
func DefaultProfileWithScheme(workers uint32, scheme signature.Scheme) *Profile {
	p := DefaultProfile(workers)
	p.Policy.NamespacePolicies[DefaultGeneratedNamespaceID].Scheme = scheme
	return p
}

// DefaultProfile is used for testing and benchmarking.
func DefaultProfile(workers uint32) *Profile {
	return &Profile{
		// We use a small block to reduce the CPU load during tests.
		Block: BlockProfile{MaxSize: 10},
		Transaction: TransactionProfile{
			KeySize:            32,
			ReadWriteValueSize: 32,
			ReadWriteCount:     2,
		},
		Policy: PolicyProfile{
			NamespacePolicies: map[string]*Policy{
				DefaultGeneratedNamespaceID: {Scheme: signature.NoScheme},
			},
		},
		Seed:    249822374033311501,
		Workers: workers,
	}
}

// NewPolicyEndorserFromMsp creates an MSP-based endorser and namespace policy from the
// peer organization crypto artifacts under artifactsPath.
func NewPolicyEndorserFromMsp(tb testing.TB, artifactsPath string) *testsig.NsEndorser {
	tb.Helper()
	signingIdentities, err := testcrypto.GetPeersIdentities(artifactsPath)
	require.NoError(tb, err)
	endorser, _ := newPolicyEndorserFromMSP(signingIdentities)
	return endorser
}

// QueueFull reports whether the stream's queue holds as many batches as its buffer allows.
func (s *TxStream) QueueFull() bool {
	return len(s.queue) == cap(s.queue)
}
