/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package verifier

import (
	"crypto/rand"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	"github.com/Chaguar/common/api/committerpb"
	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/service/verifier/policy"
	"github.com/Chaguar/committer/utils"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/test"
	"github.com/Chaguar/committer/utils/testsig"
)

const (
	// benchVerifierBatchSize is the number of transactions in one request, and the batch-size-cutoff
	// the benchmark sets. A response can still mix requests' results; they map back through Ref.BlockNum.
	benchVerifierBatchSize = 500
	// benchVerifierPoolSize is the number of distinct signed transactions the benchmark cycles through.
	// Signing is kept out of the timed region, and ML-DSA signing is slow, so the pool is reused
	// instead of signing b.N transactions.
	benchVerifierPoolSize = 2_048
	benchVerifierNs       = "1"
)

// BenchmarkVerifier measures one verifier server's throughput and per-transaction latency, per
// signature scheme, with settings for a high load: 128 parallel workers, 500-transaction batches, a
// 2 ms batch cutoff and a 1,000-entry channel buffer. The "max" row sends as fast as the stream
// accepts and gives the server's capacity. The other rows pace the requests to a share of the
// capacity that row measured, and give the latency at that load. A deployment with N verifiers puts
// 1/N of the coordinator's rate on each, so its added latency is the row whose share is closest to
// that load over the capacity. Paced rates are a share of the capacity because above it the queue
// grows for the whole run, and the latency would measure the run's length rather than the server.
//
// Latency runs from the request's send to the arrival of its response, so it includes the gRPC round
// trip, the server's batching (batch-time-cutoff) and any queueing.
func BenchmarkVerifier(b *testing.B) {
	flogging.ActivateSpec("fatal")
	for _, scheme := range signature.AllRealSchemes {
		// capacity is the rate of the last "max" run, which is the one Go reports.
		var capacity float64
		b.Run(scheme+"/load=max", func(b *testing.B) {
			capacity = benchmarkVerifier(b, scheme, 0)
		})
		for _, percent := range []int{50, 80} {
			b.Run(fmt.Sprintf("%s/load=%d%%", scheme, percent), func(b *testing.B) {
				if capacity == 0 {
					b.Skip("the load=max row must run first to measure the capacity")
				}
				benchmarkVerifier(b, scheme, int(capacity)*percent/100)
			})
		}
	}
}

// benchmarkVerifier runs one benchmark and returns the rate it reached, in transactions a second.
func benchmarkVerifier(b *testing.B, scheme signature.Scheme, rate int) float64 {
	b.Helper()
	config, serverConfig := defaultConfigWithTLS(test.InsecureTLSConfig)
	config.Parallelism = 128
	config.BatchSizeCutoff = benchVerifierBatchSize
	config.BatchTimeCutoff = 2 * time.Millisecond
	config.ChannelBufferSize = 1_000
	c := newTestState(b, config, serverConfig)

	update, requests := benchVerifierWorkload(b, scheme, b.N)

	stream, err := c.Client.StartStream(b.Context())
	require.NoError(b, err)
	// Install the policy before the timer starts, so the first timed request does not carry it.
	require.NoError(b, stream.Send(&servicepb.VerifierBatch{Update: update}))

	sentAtNano := make([]atomic.Int64, len(requests))

	b.ResetTimer()
	start := time.Now()
	var g errgroup.Group
	g.Go(func() error {
		for i, reqs := range requests {
			if rate > 0 {
				// Pace the requests to rate transactions a second from start.
				offset := time.Duration(i*benchVerifierBatchSize) * time.Second / time.Duration(rate)
				time.Sleep(time.Until(start.Add(offset)))
			}
			sentAtNano[i].Store(time.Now().UnixNano())
			if err := stream.Send(&servicepb.VerifierBatch{Requests: reqs}); err != nil {
				return err
			}
		}
		return nil
	})

	// Read results until every sent transaction has one.
	latencies := make([]time.Duration, 0, len(sentAtNano)*benchVerifierBatchSize)
	invalid := 0
	for len(latencies) < cap(latencies) {
		resp, err := stream.Recv()
		require.NoError(b, err)
		nowNano := time.Now().UnixNano()
		for _, res := range resp.TxResult {
			latencies = append(latencies, time.Duration(nowNano-sentAtNano[res.Status.Ref.BlockNum].Load()))
			if res.Status.Status != committerpb.Status_COMMITTED {
				invalid++
			}
		}
	}
	elapsed := time.Since(start)
	b.StopTimer()
	require.NoError(b, g.Wait())
	require.Zero(b, invalid, "the verifier rejected valid transactions")

	slices.Sort(latencies)
	reached := float64(len(latencies)) / elapsed.Seconds()
	b.ReportMetric(reached, "tx/s")
	b.ReportMetric(percentile(latencies, 0.50).Seconds()*1e3, "p50-ms")
	b.ReportMetric(percentile(latencies, 0.99).Seconds()*1e3, "p99-ms")
	// ns/op means nothing for a paced run, whose duration the rate sets; hide it.
	b.ReportMetric(0, "ns/op")
	return reached
}

// benchVerifierWorkload returns a policy update with a threshold rule of the scheme for namespace
// benchVerifierNs, and requests holding txCount transactions it endorses, built before the timer
// starts. The requests cycle through benchVerifierPoolSize distinct transactions, each of the load
// generator's default shape: two read-writes with 32-byte keys and values.
func benchVerifierWorkload(
	b *testing.B, scheme signature.Scheme, txCount int,
) (*servicepb.VerifierUpdates, [][]*servicepb.TxWithRef) {
	b.Helper()
	cp := defaultCryptoParameters(b)
	signingKey, verificationKey := testsig.NewKeyPair(scheme)
	endorser, err := testsig.NewNsEndorserFromKey(scheme, signingKey)
	require.NoError(b, err)
	cp.update.NamespacePolicies.Policies = []*applicationpb.PolicyItem{
		policy.MakePolicy(b, benchVerifierNs, &applicationpb.NamespacePolicy{
			Rule: &applicationpb.NamespacePolicy_ThresholdRule{
				ThresholdRule: &applicationpb.ThresholdRule{Scheme: scheme, PublicKey: verificationKey},
			},
		}),
	}
	pool := make([]*applicationpb.Tx, benchVerifierPoolSize)
	for i := range pool {
		tx := &applicationpb.Tx{Namespaces: []*applicationpb.TxNamespace{{
			NsId: benchVerifierNs,
			ReadWrites: []*applicationpb.ReadWrite{
				{Key: utils.MustRead(rand.Reader, 32), Value: utils.MustRead(rand.Reader, 32)},
				{Key: utils.MustRead(rand.Reader, 32), Value: utils.MustRead(rand.Reader, 32)},
			},
		}}}
		endorsement, endorseErr := endorser.EndorseTxNs(benchVerifierTxID(i), tx, 0)
		require.NoError(b, endorseErr)
		tx.Endorsements = []*applicationpb.Endorsements{endorsement}
		pool[i] = tx
	}

	// A request's block number is its index, so that a result maps back to the send time of its request.
	requests := make([][]*servicepb.TxWithRef, (txCount+benchVerifierBatchSize-1)/benchVerifierBatchSize)
	for i := range requests {
		requests[i] = make([]*servicepb.TxWithRef, benchVerifierBatchSize)
		for j := range requests[i] {
			k := (i*benchVerifierBatchSize + j) % len(pool)
			requests[i][j] = &servicepb.TxWithRef{
				Ref:     committerpb.NewTxRef(benchVerifierTxID(k), uint64(i), uint32(j)),
				Content: pool[k],
			}
		}
	}
	return cp.update, requests
}

func benchVerifierTxID(i int) string {
	return fmt.Sprintf("bench-tx-%d", i)
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	return sorted[min(len(sorted)-1, int(q*float64(len(sorted))))]
}
