/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package coordinator

import (
	"context"

	"github.com/Chaguar/common/api/committerpb"
	"google.golang.org/grpc"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/service/coordinator/dependencygraph"
)

type (
	// verifierAdaptor implements the serviceAdaptor interface for the verifier service.
	verifierAdaptor struct {
		policyMgr *policyManager
	}

	// verifierStream implements the serviceStream interface for signature verification.
	verifierStream struct {
		stream        grpc.BidiStreamingClient[servicepb.VerifierBatch, servicepb.TxStatusBatch]
		policyMgr     *policyManager
		policyVersion uint64
	}
)

var sigInvalidTxStatus = committerpb.Status_ABORTED_SIGNATURE_INVALID

// newVerifierManager creates the manager for the verifier services. It:
// 1. Sends transactions to be verified to the verifier services.
// 2. Receives the status of the transactions from the verifier services.
// 3. Forwards the verified transaction nodes to the validator-committer manager.
func newVerifierManager(p serviceManagerParams, policyMgr *policyManager) *serviceManager {
	logger.Info("Initializing new VerifierManager")
	p.adaptor = &verifierAdaptor{policyMgr: policyMgr}
	return &serviceManager{params: p}
}

// NewStream creates a new verifierStream and starts a new stream with the signature verifier server.
//
//nolint:ireturn // returns stream interface by design.
func (va *verifierAdaptor) NewStream(ctx context.Context, conn *grpc.ClientConn) (serviceStream, error) {
	s, err := servicepb.NewVerifierClient(conn).StartStream(ctx)
	if err != nil {
		return nil, err
	}
	return &verifierStream{stream: s, policyMgr: va.policyMgr}, nil
}

// ApplyResult applies a transaction status to the node.
func (*verifierAdaptor) ApplyResult(txNode *dependencygraph.TransactionNode, status *committerpb.TxStatus) {
	if status.Status != committerpb.Status_COMMITTED {
		txNode.VCTx.PrelimInvalidTxStatus = &status.Status
	}
}

// Send converts a batch of transaction nodes to a verifier batch request.
//
// NOTE: We forward the full VerifierTx (servicepb.TxWithRef) as received from the coordinator,
// so the verifier receives the complete transaction content, including the metadata field.
// Reconstructing the content here would risk dropping fields (see bugfix #629).
func (vs *verifierStream) Send(txsNode dependencygraph.TxNodeBatch) error {
	request := &servicepb.VerifierBatch{
		Requests: make([]*servicepb.TxWithRef, len(txsNode)),
	}

	request.Update, vs.policyVersion = vs.policyMgr.getUpdates(vs.policyVersion)

	for i, txNode := range txsNode {
		request.Requests[i] = txNode.VerifierTx
	}

	return vs.stream.Send(request)
}

// Recv receives a result batch from the service.
func (vs *verifierStream) Recv() (*servicepb.TxStatusBatch, error) {
	return vs.stream.Recv()
}
