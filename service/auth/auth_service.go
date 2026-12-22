/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package auth

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Chaguar/common/api/committerpb"
	"github.com/Chaguar/common/common/channelconfig"
	"github.com/Chaguar/common/common/util"
	"github.com/Chaguar/common/protoutil"
	"github.com/cockroachdb/errors"
	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Chaguar/committer/api/servicepb"
	"github.com/Chaguar/committer/utils/channel"
	"github.com/Chaguar/committer/utils/grpcerror"
	"github.com/Chaguar/committer/utils/monitoring"
	"github.com/Chaguar/committer/utils/serve"
	"github.com/Chaguar/committer/utils/statedb"
)

var logger = flogging.MustGetLogger("auth")

// authEnvelopeType is the header type an authentication envelope carries.
const authEnvelopeType = int32(common.HeaderType_MESSAGE)

type (
	// Service is the authentication and authorization service.
	// It holds no per-connection state, so any instance can serve any client's request.
	Service struct {
		committerpb.UnimplementedAuthServiceServer

		config  *Config
		metrics *perfMetrics
		// challengeLimiter throttles the two RPCs reachable without a token. Nil when the limit is disabled.
		challengeLimiter *rate.Limiter
		ready            *channel.Ready
		healthcheck      *health.Server

		// db and configProvider are set by Run, which opens the database pool they read from.
		db             *database
		configProvider *configProvider
	}

	// parsedEnvelope holds the pieces verifyEnvelope inspects. payloadData is empty for a genuine
	// authentication envelope; nonce is what the client claims from the SignatureHeader.
	parsedEnvelope struct {
		chdr        *common.ChannelHeader
		payloadData []byte
		nonce       []byte
		signedData  *protoutil.SignedData
	}
)

var (
	// errStaleEnvelope is returned when an authentication envelope's timestamp is missing, invalid,
	// or outside the configured freshness window.
	errStaleEnvelope = errors.New("authentication envelope is stale")
	// errCertBindingMismatch is returned when the envelope's claimed TLS certificate hash does not
	// match the certificate presented on the connection.
	errCertBindingMismatch = errors.New("TLS certificate binding mismatch")
	// errEnvelopeScope is returned when an envelope is not scoped to authentication for this channel
	// (wrong header type or channel id, or a non-empty payload).
	errEnvelopeScope = errors.New("envelope is not an authentication request for this channel")
	// errNoEnvelope is returned when the request carries no signed envelope at all.
	errNoEnvelope = errors.New("signed envelope is required")
	// errUnknownScope is returned when a requested scope names an RPC the resource servers do not protect.
	errUnknownScope = errors.New("requested scope names an unknown RPC")
	// errEmptyScope is returned when a requested scope names no RPC: such a token could reach nothing, so it is
	// refused before the nonce is consumed.
	errEmptyScope = errors.New("requested scope names no RPC")
	// errAuthenticationFailed is returned when an envelope fails parsing or verification. The reason is only logged
	// at debug, so a client cannot learn which check its envelope failed.
	errAuthenticationFailed = errors.New("authentication failed")
	// errRateLimited is returned when a challenge RPC arrives after its rate limit is spent. It is created once
	// because refusals are the flood path, where a new error per call would capture a stack trace every time.
	errRateLimited = errors.New("rate limit exceeded")
)

// protectedRPCs are the gRPC full-method names of the services the resource servers protect, read from their
// generated descriptors: the only names a token's scope may list.
var protectedRPCs = func() map[string]bool {
	protected := make(map[string]bool)
	for _, desc := range []*grpc.ServiceDesc{
		&committerpb.QueryService_ServiceDesc, &committerpb.SidecarService_ServiceDesc, &peer.Deliver_ServiceDesc,
	} {
		for _, m := range desc.Methods {
			protected[fmt.Sprintf("/%s/%s", desc.ServiceName, m.MethodName)] = true
		}
		for _, st := range desc.Streams {
			protected[fmt.Sprintf("/%s/%s", desc.ServiceName, st.StreamName)] = true
		}
	}
	return protected
}()

// NewAuthService creates a new AuthService from a configuration.
func NewAuthService(config *Config) (*Service, error) {
	if err := config.ChallengeRateLimit.Validate(); err != nil {
		return nil, fmt.Errorf("invalid challenge rate limit: %w", err)
	}

	return &Service{
		config:           config,
		metrics:          newAuthServiceMetrics(),
		challengeLimiter: serve.NewRateLimiter(&config.ChallengeRateLimit),
		ready:            channel.NewReady(),
		healthcheck:      serve.DefaultHealthCheckService(),
	}, nil
}

// Run opens the database pool, starts the configuration refresh and the expired-record sweep, signals
// readiness, and blocks until the context is done.
func (s *Service) Run(ctx context.Context) error {
	logger.Infof("Starting auth service with token TTL: %s, and nonce TTL: %s",
		s.config.TokenTTL, s.config.NonceTTL)

	pool, err := statedb.NewPool(ctx, s.config.Database)
	if err != nil {
		return err
	}
	defer pool.Close()

	s.db = &database{
		pool:  pool,
		retry: s.config.Database.Retry,
	}
	s.configProvider = &configProvider{
		db:      s.db,
		metrics: s.metrics,
	}

	g, gCtx := errgroup.WithContext(ctx)
	g.Go(func() error { return s.configProvider.run(gCtx, s.config.ConfigRefreshInterval) })
	g.Go(func() error { return s.sweepExpiredRecords(gCtx) })

	s.ready.SignalReady()
	defer s.ready.Reset()

	return g.Wait()
}

// WaitForReady waits until the service is ready to answer requests, or returns false if the context
// ended first.
func (s *Service) WaitForReady(ctx context.Context) bool {
	return s.ready.WaitForReady(ctx)
}

// RegisterService registers the AuthService's gRPC handlers and monitoring server.
func (s *Service) RegisterService(srv serve.Servers) {
	committerpb.RegisterAuthServiceServer(srv.GRPC, s)
	healthgrpc.RegisterHealthServer(srv.GRPC, s.healthcheck)
	monitoring.RegisterMonitoringServer(srv.HTTP, s.metrics.Provider)
	serve.RegisterServerMetrics(srv.StatsHandler, s.metrics.serverMetrics)
}

// IssueNonce issues a single-use nonce for the client's next AuthenticateIdentity.
func (s *Service) IssueNonce(
	ctx context.Context, _ *emptypb.Empty,
) (*committerpb.IssueNonceResponse, error) {
	if err := s.allowChallenge(); err != nil {
		return nil, grpcerror.WrapResourceExhaustedOrCancelled(ctx, err)
	}
	expireTime := time.Now().Add(s.config.NonceTTL)
	nonce, err := s.db.insertNonce(ctx, expireTime)
	if err != nil {
		if ctx.Err() != nil {
			return nil, grpcerror.WrapCancelled(ctx.Err())
		}
		logger.Errorf("Failed to issue a nonce: %+v", err)
		return nil, grpcerror.WrapInternalError(errors.New("failed to issue a nonce"))
	}
	return &committerpb.IssueNonceResponse{
		Nonce:      nonce,
		ExpireTime: timestamppb.New(expireTime),
	}, nil
}

// AuthenticateIdentity exchanges a signed envelope for a cert-bound token. The signature is verified once here;
// subsequent authorization carries the identity forward via the persisted token record.
func (s *Service) AuthenticateIdentity(
	ctx context.Context, req *committerpb.AuthenticateIdentityRequest,
) (*committerpb.AuthenticateIdentityResponse, error) {
	if err := s.allowChallenge(); err != nil {
		return nil, grpcerror.WrapResourceExhaustedOrCancelled(ctx, err)
	}
	bundle, err := s.configProvider.current()
	if err != nil {
		return nil, grpcerror.WrapUnavailable(err)
	}
	if req.GetSignedEnvelope() == nil {
		return nil, grpcerror.WrapInvalidArgument(errNoEnvelope)
	}
	scope, err := normalizeScope(req.GetRequestedScope())
	if err != nil {
		return nil, grpcerror.WrapInvalidArgument(err)
	}

	now := time.Now()
	parsed, err := parseSignedEnvelope(req.GetSignedEnvelope())
	if err != nil {
		logger.Debugf("Envelope parsing failed: %v", err)
		return nil, grpcerror.WrapUnauthenticated(errAuthenticationFailed)
	}

	// Consume the nonce before verifying the signature: consuming it first stops a replayer from making
	// the service repeat the expensive signature check.
	err = s.db.consumeNonce(ctx, parsed.nonce, now)
	switch {
	case errors.Is(err, errNonceNotFound):
		return nil, grpcerror.WrapUnauthenticated(fmt.Errorf("authentication failed: %w", err))
	case err != nil:
		if ctx.Err() != nil {
			return nil, grpcerror.WrapCancelled(ctx.Err())
		}
		logger.Errorf("Failed to consume the nonce: %+v", err)
		return nil, grpcerror.WrapInternalError(errors.New("failed to consume the nonce"))
	}

	certHash := util.ExtractCertificateHashFromContext(ctx)
	identityExpiresAt, err := s.verifyEnvelope(parsed, bundle, certHash, now)
	if err != nil {
		logger.Debugf("Envelope verification failed: %v", err)
		return nil, grpcerror.WrapUnauthenticated(errAuthenticationFailed)
	}

	expireTime := now.Add(s.config.TokenTTL)
	if !identityExpiresAt.IsZero() && identityExpiresAt.Before(expireTime) {
		expireTime = identityExpiresAt // A token never outlives the identity it stands for.
	}
	rec := &servicepb.TokenRecord{
		Identity:    parsed.signedData.Identity,
		TlsCertHash: certHash,
		Scope:       scope,
		ExpireTime:  timestamppb.New(expireTime),
	}
	token, err := s.db.insertToken(ctx, rec)
	if err != nil {
		if ctx.Err() != nil {
			return nil, grpcerror.WrapCancelled(ctx.Err())
		}
		logger.Errorf("Failed to issue a token: %+v", err)
		return nil, grpcerror.WrapInternalError(errors.New("failed to issue a token"))
	}

	return &committerpb.AuthenticateIdentityResponse{
		Token:      token,
		ExpireTime: rec.GetExpireTime(),
	}, nil
}

// AuthorizeIdentity resolves a token, checks its expiry, binding and scope, and evaluates the resource policy
// against its identity. Once ACL enforcement is implemented, a resource server will call it per RPC and, for a
// stream, whenever its cached decision lapses, so expiry and configuration changes both take effect.
func (s *Service) AuthorizeIdentity(
	ctx context.Context, req *committerpb.AuthorizeIdentityRequest,
) (*committerpb.AuthorizeIdentityResponse, error) {
	bundle, err := s.configProvider.current()
	if err != nil {
		return nil, grpcerror.WrapUnavailable(err)
	}

	tokenRecord, err := s.db.readToken(ctx, req.GetToken())
	switch {
	case errors.Is(err, errTokenNotFound):
		return nil, grpcerror.WrapUnauthenticated(fmt.Errorf("authorization failed: %w", err))
	case err != nil:
		if ctx.Err() != nil {
			return nil, grpcerror.WrapCancelled(ctx.Err())
		}
		logger.Errorf("Failed to read the token record: %+v", err)
		return nil, grpcerror.WrapInternalError(errors.New("failed to read the token record"))
	}
	if !time.Now().Before(tokenRecord.GetExpireTime().AsTime()) {
		return nil, grpcerror.WrapUnauthenticated(errors.New("token has expired"))
	}

	// The certificate presented at the resource server must match the one the token was bound to, so
	// a leaked token cannot be replayed from a different connection.
	if !bytes.Equal(tokenRecord.GetTlsCertHash(), req.GetTlsCertHash()) {
		return nil, grpcerror.WrapUnauthenticated(errors.New("token is not bound to this certificate"))
	}

	if !slices.Contains(tokenRecord.GetScope(), req.GetResource()) {
		return nil, grpcerror.WrapPermissionDenied(
			errors.Newf("resource %s is outside the token scope", req.GetResource()),
		)
	}

	if err = evaluateResourcePolicy(bundle, req.GetResource(), tokenRecord.GetIdentity()); err != nil {
		logger.Debugf("Authorization denied for [%s]: %v", req.GetResource(), err)
		return nil, grpcerror.WrapPermissionDenied(errors.New("identity is not authorized for this resource"))
	}

	return &committerpb.AuthorizeIdentityResponse{
		TokenExpireTime: tokenRecord.GetExpireTime(),
	}, nil
}

// sweepExpiredRecords periodically deletes expired token and nonce records.
func (s *Service) sweepExpiredRecords(ctx context.Context) error {
	ticker := time.NewTicker(s.config.SweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			deletedTokens, deletedNonces, err := s.db.deleteExpired(ctx, time.Now())
			if err != nil {
				logger.Errorf("Sweeping expired records failed: %+v", err)
			} else if deletedTokens+deletedNonces > 0 {
				logger.Debugf("Swept %d expired tokens and %d expired nonces", deletedTokens, deletedNonces)
			}
		}
	}
}

func (s *Service) allowChallenge() error {
	if s.challengeLimiter == nil || s.challengeLimiter.Allow() {
		return nil
	}
	return errRateLimited
}

// verifyEnvelope checks scoping, freshness, certificate binding, MSP resolution, expiry and the signature, then
// returns when the identity expires (zero if it never does). Consuming the nonce stays in AuthenticateIdentity:
// it is the one stateful step.
func (s *Service) verifyEnvelope(
	parsed *parsedEnvelope, bundle *channelconfig.Bundle, certHash []byte, now time.Time,
) (time.Time, error) {
	chdr := parsed.chdr
	if chdr.GetType() != authEnvelopeType {
		return time.Time{}, errors.Wrapf(errEnvelopeScope, "unexpected header type %d", chdr.GetType())
	}
	if expected := bundle.ConfigtxValidator().ChannelID(); chdr.GetChannelId() != expected {
		return time.Time{}, errors.Wrapf(errEnvelopeScope,
			"channel %q does not match %q", chdr.GetChannelId(), expected)
	}
	if len(parsed.payloadData) != 0 {
		return time.Time{}, errors.Wrapf(errEnvelopeScope,
			"authentication envelope must carry an empty payload, got %d bytes", len(parsed.payloadData))
	}

	if err := validateTimestamp(chdr.GetTimestamp(), s.config.EnvelopeFreshnessWindow, now); err != nil {
		return time.Time{}, err
	}

	// The token binds to the certificate on the connection, and the envelope must claim exactly that one:
	// a hash without a certificate, or a certificate without its hash, is refused rather than left unbound.
	if !bytes.Equal(chdr.GetTlsCertHash(), certHash) {
		return time.Time{}, errCertBindingMismatch
	}

	signedData := parsed.signedData
	identity, err := bundle.MSPManager().DeserializeIdentity(signedData.Identity)
	if err != nil {
		return time.Time{}, errors.Wrap(err, "failed to deserialize identity")
	}
	if err = identity.Validate(); err != nil {
		return time.Time{}, errors.Wrap(err, "identity is not valid")
	}
	// Validate ignores certificate expiry, so it is checked here.
	expiresAt := identity.ExpiresAt()
	if !expiresAt.IsZero() && !now.Before(expiresAt) {
		return time.Time{}, errors.Newf("identity expired at %s", expiresAt)
	}
	if err = identity.Verify(signedData.Data, signedData.Signature); err != nil {
		return time.Time{}, errors.Wrap(err, "signature verification failed")
	}

	return expiresAt, nil
}

// parseSignedEnvelope unpacks the envelope into the pieces verifyEnvelope inspects. The nonce comes from
// the SignatureHeader, which the signature covers, so a replayer cannot swap in a fresh one.
func parseSignedEnvelope(env *common.Envelope) (*parsedEnvelope, error) {
	payload, err := protoutil.UnmarshalPayload(env.Payload)
	if err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal payload")
	}
	if payload.Header == nil {
		return nil, errors.New("envelope payload has no header")
	}
	chdr, err := protoutil.UnmarshalChannelHeader(payload.Header.ChannelHeader)
	if err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal channel header")
	}
	shdr, err := protoutil.UnmarshalSignatureHeader(payload.Header.SignatureHeader)
	if err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal signature header")
	}
	creator, err := protoutil.UnmarshalIdentity(shdr.GetCreator())
	if err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal the creator identity")
	}
	return &parsedEnvelope{
		chdr:        chdr,
		payloadData: payload.Data,
		nonce:       shdr.GetNonce(),
		signedData:  &protoutil.SignedData{Data: env.Payload, Identity: creator, Signature: env.Signature},
	}, nil
}

// validateTimestamp rejects a missing, unrepresentable or out-of-window timestamp.
func validateTimestamp(ts *timestamppb.Timestamp, window time.Duration, now time.Time) error {
	if err := ts.CheckValid(); err != nil {
		return errors.Wrap(errors.Join(errStaleEnvelope, err), "invalid timestamp")
	}

	t := ts.AsTime()
	if t.Before(now.Add(-window)) || t.After(now.Add(window)) {
		return errors.Wrapf(errStaleEnvelope,
			"timestamp %s is outside the freshness window of %s around %s", t, window, now)
	}
	return nil
}

// normalizeScope trims and de-duplicates a requested scope of gRPC full-method names, refusing an empty scope
// and any entry that is not a protected RPC.
func normalizeScope(requested []string) ([]string, error) {
	var normalized []string
	for _, entry := range requested {
		entry = strings.TrimSpace(entry)
		if entry == "" || slices.Contains(normalized, entry) {
			continue
		}
		if !protectedRPCs[entry] {
			return nil, errors.Wrapf(errUnknownScope, "%q", entry)
		}
		normalized = append(normalized, entry)
	}
	if len(normalized) == 0 {
		return nil, errEmptyScope
	}
	return normalized, nil
}
