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
	// vcAdaptor implements the serviceAdaptor interface for the validator-committer service.
	vcAdaptor struct {
		policyMgr *policyManager
	}

	// vcStream implements the serviceStream interface for the validator-committer service.
	vcStream struct {
		stream grpc.BidiStreamingClient[servicepb.VcBatch, servicepb.TxStatusBatch]
	}
)

// newValidatorCommitterManager creates the manager for the VC services. It:
// 1. Sends transactions to be validated and committed to the VC services.
// 2. Receives the status of the transactions from the VC services.
// 3. Forwards the validated transaction nodes to the dependency graph manager.
// 4. Forwards the status of the transactions to the coordinator.
//
// The request/response API that any vcservice can serve is not part of this manager; see
// validatorCommitterAPI.
func newValidatorCommitterManager(p serviceManagerParams, policyMgr *policyManager) *serviceManager {
	logger.Info("Initializing new ValidatorCommitterManager")
	p.adaptor = &vcAdaptor{policyMgr: policyMgr}
	return &serviceManager{params: p}
}

// NewStream creates a new vcStream and starts a new stream with the validator-committer service.
//
//nolint:ireturn // returns stream interface by design.
func (*vcAdaptor) NewStream(ctx context.Context, conn *grpc.ClientConn) (serviceStream, error) {
	s, err := servicepb.NewValidationAndCommitServiceClient(conn).StartValidateAndCommitStream(ctx)
	if err != nil {
		return nil, err
	}
	return &vcStream{stream: s}, nil
}

// ApplyResult applies a transaction status to the node and updates the policies if needed.
func (vca *vcAdaptor) ApplyResult(txNode *dependencygraph.TransactionNode, status *committerpb.TxStatus) {
	if status.Status == committerpb.Status_COMMITTED {
		// Updating policy before sending transaction nodes to the dependency
		// graph manager to free dependent transactions. Otherwise, dependent transactions
		// might be validated against a stale policy.
		vca.policyMgr.updateFromTx(txNode.VCTx.Namespaces)
	}
}

// Send converts a batch of transaction nodes to a VcBatch and sends it to the VC service.
func (vs *vcStream) Send(txsNode dependencygraph.TxNodeBatch) error {
	vcBatch := &servicepb.VcBatch{
		Transactions: make([]*servicepb.VcTx, len(txsNode)),
	}
	for i, txNode := range txsNode {
		vcBatch.Transactions[i] = txNode.VCTx
	}

	logger.Debugf("Sending batch with %d transactions to VC service", len(txsNode))
	return vs.stream.Send(vcBatch)
}

// Recv receives a result batch from the service.
func (vs *vcStream) Recv() (*servicepb.TxStatusBatch, error) {
	return vs.stream.Recv()
}
