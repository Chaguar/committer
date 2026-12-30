/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package adapters

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Chaguar/common/api/applicationpb"
	commontypes "github.com/Chaguar/common/api/types"
	"github.com/Chaguar/common/utils/testcrypto"
	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	ab "github.com/hyperledger/fabric-protos-go-apiv2/orderer"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/loadgen/workload"
	"github.com/Chaguar/committer/mock"
	"github.com/Chaguar/committer/utils/connection"
	"github.com/Chaguar/committer/utils/ordererdial"
	"github.com/Chaguar/committer/utils/serialization"
	"github.com/Chaguar/committer/utils/serve"
	"github.com/Chaguar/committer/utils/signature"
	"github.com/Chaguar/committer/utils/test"
)

const channelForTest = "my-channel"

type (
	broadcastTestEnv struct {
		*mock.OrdererTestEnv
		fakeServers map[uint32][]*commontypes.OrdererEndpoint
		downServers map[uint32][]*commontypes.OrdererEndpoint
		nextBlock   uint64
	}

	expectedSubmit struct {
		success       int
		unavailable   int
		unimplemented int
	}

	// discardRouter acknowledges every envelope it receives and keeps none of them.
	discardRouter struct {
		ab.UnimplementedAtomicBroadcastServer
	}
)

var broadcastSuccess = ab.BroadcastResponse{Status: common.Status_SUCCESS}

// BenchmarkBroadcastPath measures the rate the orderer adapter can offer to routers that acknowledge and
// discard every envelope: generation, the envelope mapping and the gRPC sends. The shape is the end-to-end
// arm's: BFT, so every envelope goes to each of four parties, over 16 streams, without TLS. The routers run
// in the benchmark's process and share its CPU, so the rate is a lower bound on what the load generator
// alone can offer.
func BenchmarkBroadcastPath(b *testing.B) {
	flogging.ActivateSpec("fatal")
	const parties, streams uint32 = 4, 16
	for _, scheme := range signature.AllSchemes {
		b.Run(scheme, func(b *testing.B) {
			// One discarding router per party, and a client config that reaches them.
			noTLS := connection.TLSConfig{Mode: connection.NoneTLSMode}
			serverConfigs := make([]*serve.Config, parties)
			endpoints := make([]*commontypes.OrdererEndpoint, parties)
			for id := range parties {
				serverConfigs[id] = test.NewPreAllocatedLocalHostServerConfig(b, noTLS)
				endpoints[id] = &commontypes.OrdererEndpoint{
					ID:   id,
					Host: serverConfigs[id].GRPC.Endpoint.Host,
					Port: serverConfigs[id].GRPC.Endpoint.Port,
				}
			}
			test.ServeManyWithConfigForTest(b.Context(), b, &discardRouter{}, serverConfigs...)

			artifactsPath := b.TempDir()
			_, err := testcrypto.CreateOrExtendConfigBlockWithCrypto(artifactsPath, &testcrypto.ConfigBlock{
				ChannelID:        channelForTest,
				OrdererEndpoints: endpoints,
			})
			require.NoError(b, err)
			ordererConfig := mock.GetOrdererConnConfig(artifactsPath, noTLS)
			broadcasters := make([]Broadcaster, streams)
			for i := range broadcasters {
				broadcasters[i], err = NewBroadcastStream(b.Context(), &ordererConfig)
				require.NoError(b, err)
			}
			b.Cleanup(func() { connection.CloseConnectionsLog(broadcasters...) })

			// One timed round costs more than Go's benchtime, so b.N stays at 1 or 2 and the run would be
			// the streams' start-up and overshoot; timing at least 20 blocks per stream lets both average
			// out. Blocks are smaller than BenchmarkSubmitPath's so those blocks hold few enough
			// transactions to sign into the queue in seconds, even with ML-DSA.
			const blockSize = 1_000
			n := max(uint64(b.N), 20*uint64(streams)*blockSize) //nolint:gosec // int -> uint64.
			adapter, stream := newSendPathBench(b, scheme, blockSize, n)
			sendN := func(n uint64) uint64 {
				sentBefore := setSendLimit(adapter, n)
				g, gCtx := errgroup.WithContext(b.Context())
				for _, br := range broadcasters {
					g.Go(func() error {
						return sendBlocks(gCtx, adapter, stream, workload.MapToEnvelopeBatch, br.SendBatch)
					})
				}
				require.NoError(b, g.Wait())
				return adapter.res.Metrics.GetState().TransactionsSent - sentBefore
			}

			// Warm up with one batch from every worker, as BenchmarkGenTx does, so the timer excludes startup.
			sendN(uint64(adapter.res.Profile.Workers) * sendPathGenBatch)
			// Wait for the queue to fill, so the timed run measures the send path rather than signing.
			require.Eventually(b, stream.TxStream.QueueFull, 5*time.Minute, 10*time.Millisecond)
			b.ResetTimer()
			reportSentRate(b, sendN(n))
		})
	}
}

func TestBroadcast(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		tlsMode string
		ftLevel string
	}{
		{tlsMode: connection.NoneTLSMode, ftLevel: ordererdial.BFT},
		{tlsMode: connection.OneSideTLSMode, ftLevel: ordererdial.BFT},
		{tlsMode: connection.MutualTLSMode, ftLevel: ordererdial.BFT},
		{tlsMode: connection.MutualTLSMode, ftLevel: ordererdial.CFT},
	} {
		t.Run(fmt.Sprintf("tls-mode:%s %s", tc.tlsMode, tc.ftLevel), func(t *testing.T) {
			t.Parallel()
			e := newBroadcastTestEnv(t, tc.tlsMode, tc.ftLevel)
			expectedSuccess := 1
			if tc.ftLevel == ordererdial.BFT {
				expectedSuccess = 3
			}
			e.submit(t, e.AllEndpoints, expectedSubmit{success: expectedSuccess})
		})
	}
}

func TestBroadcastBFT(t *testing.T) {
	t.Parallel()

	e := newBroadcastTestEnv(t, connection.MutualTLSMode, ordererdial.BFT)
	t.Log("All good")
	e.submit(t, e.AllEndpoints, expectedSubmit{
		success: 3,
	})

	t.Log("One server down")
	ep0 := e.EndpointsOfID(0)
	ep1 := e.EndpointsOfID(1)
	ep2 := e.EndpointsOfID(2)
	ep := slices.Concat(ep0, ep1, ep2[:1], e.downServers[2][:1])
	e.submit(t, ep, expectedSubmit{
		success: 3,
	})

	t.Log("Two servers down")
	ep = slices.Concat(ep0, ep1, e.downServers[2])
	e.submit(t, ep, expectedSubmit{
		success:     2,
		unavailable: 1,
	})

	t.Log("One incorrect server")
	ep = slices.Concat(ep0, ep1, e.fakeServers[2][:1])
	e.submit(t, ep, expectedSubmit{
		success:       2,
		unimplemented: 1,
	})

	t.Log("Insufficient quorum")
	ep = slices.Concat(ep0, e.downServers[1], e.downServers[2])
	e.submit(t, ep, expectedSubmit{
		success:     1,
		unavailable: 2,
	})
}

func newBroadcastTestEnv(t *testing.T, tlsMode, ftLevel string) *broadcastTestEnv {
	t.Helper()
	// Create the credentials for both server and client using the same CA.
	// In this test, we are using the same server TLS config for all the orderer instances for simplicity.
	serverTLSConfig, clientTLSConfig := test.CreateServerAndClientTLSConfig(t, tlsMode)
	e := mock.NewOrdererTestEnv(t, &mock.OrdererTestParameters{
		ChanID:          channelForTest,
		NumIDs:          3,
		ServerPerID:     2,
		ServerTLSConfig: serverTLSConfig,
		ClientTLSConfig: clientTLSConfig,
		OrdererConfig: &mock.OrdererConfig{
			BlockSize:        1,
			SendGenesisBlock: true,
		},
	})
	e.OrdererConnConfig.FaultToleranceLevel = ftLevel

	sc := make([]*serve.Config, 0, len(e.AllServerConfig))
	fakeEndpoints := make(map[uint32][]*commontypes.OrdererEndpoint)
	downServers := make(map[uint32][]*commontypes.OrdererEndpoint)
	for id := range e.NumIDs {
		fakeEp := make([]*commontypes.OrdererEndpoint, e.ServerPerID)
		downEp := make([]*commontypes.OrdererEndpoint, e.ServerPerID)
		for i := range e.ServerPerID {
			fakeServer := test.NewPreAllocatedLocalHostServerConfig(t, serverTLSConfig)
			sc = append(sc, fakeServer)
			fakeEp[i] = &commontypes.OrdererEndpoint{
				ID:   id,
				Host: sc[i].GRPC.Endpoint.Host,
				Port: sc[i].GRPC.Endpoint.Port,
			}

			downServer := test.NewPreAllocatedLocalHostServerConfig(t, serverTLSConfig)
			downEp[i] = &commontypes.OrdererEndpoint{
				ID:   id,
				Host: downServer.GRPC.Endpoint.Host,
				Port: downServer.GRPC.Endpoint.Port,
			}
		}
		fakeEndpoints[id] = fakeEp
		downServers[id] = downEp
	}
	fakeServers := test.ServeManyWithConfigForTest(t.Context(), t, nil, sc...)
	require.Len(t, fakeServers.ServersStop, len(e.AllServerConfig))

	t.Log("Read config block")
	b := e.GetBlock(t, 0)
	require.Len(t, b.Data.Data, 1)
	return &broadcastTestEnv{
		OrdererTestEnv: e,
		fakeServers:    fakeEndpoints,
		downServers:    downServers,
		nextBlock:      1,
	}
}

func (e *broadcastTestEnv) submit(
	t *testing.T,
	endpoints []*commontypes.OrdererEndpoint,
	expected expectedSubmit,
) {
	t.Helper()
	e.SubmitConfigBlock(t, &testcrypto.ConfigBlock{OrdererEndpoints: endpoints})
	b := e.GetBlock(t, e.nextBlock)
	require.Len(t, b.Data.Data, 1)
	e.nextBlock++

	// We create a new stream for each request to ensure GRPC does not cache the latest state.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	stream, err := NewBroadcastStream(ctx, &e.OrdererConnConfig)
	require.NoError(t, err)
	defer connection.CloseConnectionsLog(stream)

	txb := workload.TxBuilder{ChannelID: channelForTest}
	txs := []*servicepb.LoadGenTx{txb.MakeTx(&applicationpb.Tx{})}
	err = stream.SendBatch(workload.MapToEnvelopeBatch(0, txs))
	if err != nil {
		t.Logf("Response error:\n%s", err)
	}
	if expected.unavailable > 0 {
		require.Error(t, err)
	} else if expected.unimplemented == 0 {
		// Unimplemented sometimes not responding with error, so we cannot enforce it.
		require.NoError(t, err)
	}

	if err != nil {
		errStr := err.Error()
		// We verify that we didn't get more Unavailable or Unimplemented than expected.
		// Unimplemented sometimes returns Unavailable or no error at all, so we might not get exact value.
		unavailableCount := strings.Count(errStr, "Unavailable")
		unimplementedCount := strings.Count(errStr, "Unimplemented")
		require.LessOrEqual(t, unavailableCount, expected.unavailable+expected.unimplemented, err)
		require.LessOrEqual(t, unimplementedCount, expected.unimplemented, err)
	}

	b = e.GetBlock(t, e.nextBlock)
	e.nextBlock++
	require.Len(t, b.Data.Data, len(txs))
	for i, d := range b.Data.Data {
		_, hdr, marshalErr := serialization.UnwrapEnvelope(d)
		require.NoError(t, marshalErr)
		require.Equal(t, txs[i].Id, hdr.TxId)
	}
}

func (r *discardRouter) RegisterService(s serve.Servers) {
	ab.RegisterAtomicBroadcastServer(s.GRPC, r)
}

func (*discardRouter) Broadcast(stream ab.AtomicBroadcast_BroadcastServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return err //nolint:wrapcheck // already a GRPC error.
		}
		if err := stream.Send(&broadcastSuccess); err != nil {
			return err //nolint:wrapcheck // already a GRPC error.
		}
	}
}
