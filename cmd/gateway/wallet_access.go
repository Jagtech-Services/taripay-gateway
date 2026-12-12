package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-lib/v3/walletGRPC"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn"
)

// eventStreamProbeWindow is how long the startup check waits for the wallet to
// refuse the transaction event stream. go-tari-lib's StreamTransactionEvents gives
// no signal that the stream was accepted, and an idle wallet sends nothing, so a
// stream still open and quiet after this long counts as allowed. A refusal arrives
// one round trip after the stream opens, so this only has to cover a slow network;
// it delays every startup against a healthy, idle wallet by this much.
//
// 2s is a PLACEHOLDER, UNCONFIRMED value, same caveat as the tunables in main.go: a
// reasonable-sounding guess, not project-owner-approved.
const eventStreamProbeWindow = 2 * time.Second

// newWalletClient returns go-tari-lib's client for the layer-1 wallet at
// cfg.WalletGRPCAddress, connected with cfg's credentials and TLS settings through
// walletconn's dial options. walletGRPC.New performs no I/O (the connection is made
// on first use), so a wallet that is down surfaces through the calls, not here.
// Building the dial options reads the CA file, so a bad one is an error here,
// before anything talks to the wallet.
func newWalletClient(cfg *config.Config) (*walletGRPC.Client, error) {
	opts, err := walletconn.DialOptions(walletconn.Settings{
		Username:   cfg.WalletGRPCUsername,
		Password:   cfg.WalletGRPCPassword,
		CAFile:     cfg.WalletGRPCTLSCAFile,
		ServerName: cfg.WalletGRPCTLSServerName,
	})
	if err != nil {
		return nil, err
	}
	wallet, err := walletGRPC.New(cfg.WalletGRPCAddress, opts...)
	if err != nil {
		return nil, fmt.Errorf("wallet grpc client: %w", err)
	}
	return wallet, nil
}

// checkL1WalletAtStartup runs the layer-1 wallet's startup checks, in order:
// whether it accepts the gateway's connection, credentials and every method the
// gateway uses (checkWalletAccess, holding the event stream open for up to
// streamWindow), then which network it is on (checkL1WalletNetwork). An error means
// the gateway must not start; a wallet that is down only gets warnings.
func checkL1WalletAtStartup(ctx context.Context, wallet *walletGRPC.Client, network string, streamWindow time.Duration) error {
	if err := checkWalletAccess(ctx, walletAccessProbes(wallet, streamWindow)); err != nil {
		return err
	}
	return checkL1WalletNetwork(ctx, wallet.GetAddresses, network)
}

// startupProbePaymentID is the payment ID the startup check asks the wallet about.
// No invoice uses it: invoice payment IDs are UUIDs.
const startupProbePaymentID = "taripay-startup-check"

// walletAccessProbe is one read-only call to the layer-1 wallet, of a kind the
// gateway makes in normal operation, made once at startup to learn whether the
// wallet lets the gateway make it.
type walletAccessProbe struct {
	// method is the call's name in the wallet's grpc_server_allow_methods.
	method string
	call   func(ctx context.Context) error
}

// walletAccessProbes returns one probe per method in walletconn.RequiredMethods,
// each through the go-tari-lib call the gateway itself uses. None changes anything
// in the wallet.
func walletAccessProbes(wallet *walletGRPC.Client, streamWindow time.Duration) []walletAccessProbe {
	return []walletAccessProbe{
		{"get_complete_address", func(ctx context.Context) error {
			_, err := wallet.GetAddresses(ctx)
			return err
		}},
		{"get_payment_id_address", func(ctx context.Context) error {
			_, err := wallet.GetPaymentIdAddress(ctx, startupProbePaymentID)
			return err
		}},
		{"get_completed_transactions", func(ctx context.Context) error {
			_, err := wallet.GetCompletedTransactionsByPaymentID(ctx, startupProbePaymentID)
			return err
		}},
		{"get_state", func(ctx context.Context) error {
			_, err := wallet.GetWalletState(ctx)
			return err
		}},
		{"check_connectivity", func(ctx context.Context) error {
			_, err := wallet.GetWalletConnectivity(ctx)
			return err
		}},
		{"identify", func(ctx context.Context) error {
			_, err := wallet.Identify(ctx)
			return err
		}},
		{"get_balance", func(ctx context.Context) error {
			_, err := wallet.GetBalances(ctx)
			return err
		}},
		{"stream_transaction_events", func(ctx context.Context) error {
			return probeEventStream(ctx, wallet.StreamTransactionEvents, streamWindow)
		}},
	}
}

// checkWalletAccess makes each probe once, each within walletRPCTimeout, and
// returns an error, which stops the gateway, when the wallet refuses the gateway's
// credentials or any of the methods it needs, or when the gateway rejects the
// wallet's TLS certificate (walletconn.IsCertificateRejected): each is a
// configuration error to fix (in the gateway's credentials and TLS settings or the
// wallet's grpc_authentication, certificate and grpc_server_allow_methods), not an
// outage that will pass. A refused credential or certificate ends the check at once;
// refused methods are collected, so one error names all of them.
//
// A wallet that cannot be reached only gets a warning and ends the check, as at
// startup before: the gateway starts and waits for it. Any other error from one
// method (an older wallet without it, an internal error) is a warning too, and the
// check goes on.
func checkWalletAccess(ctx context.Context, probes []walletAccessProbe) error {
	var refused []string
	for _, p := range probes {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		err := p.call(callCtx)
		cancel()
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return nil // shutting down
		}
		switch code := status.Code(err); {
		case code == codes.Unauthenticated:
			return fmt.Errorf("layer-1 wallet: %w; refusing to start", err)
		case code == codes.PermissionDenied:
			refused = append(refused, p.method)
		case walletconn.IsCertificateRejected(err):
			// Checked before walletUnreachable: gRPC reports it as Unavailable too.
			return fmt.Errorf("layer-1 wallet: %w; refusing to start", err)
		case walletUnreachable(err):
			if len(refused) == 0 {
				log.Printf("gateway: WARNING: layer-1 wallet not reachable yet, so whether it accepts the gateway's gRPC credentials and allows the methods the gateway uses could not be checked at startup: %v", err)
				return nil
			}
			// The refusals already found are certain: report them.
			return refusedMethodsError(refused)
		default:
			log.Printf("gateway: WARNING: layer-1 wallet: startup check of %s failed: %v", p.method, err)
		}
	}
	if len(refused) > 0 {
		return refusedMethodsError(refused)
	}
	log.Printf("gateway: layer-1 wallet answered every gRPC method the gateway uses")
	return nil
}

// refusedMethodsError is the error for methods the wallet's allowlist leaves out.
func refusedMethodsError(refused []string) error {
	quoted := make([]string, len(refused))
	for i, m := range refused {
		quoted[i] = fmt.Sprintf("%q", m)
	}
	return fmt.Errorf("layer-1 wallet refused gRPC methods the gateway needs, because its grpc_server_allow_methods setting does not list them: add %s to grpc_server_allow_methods in the wallet's config file and restart the wallet. The gateway uses exactly these methods: %s; refusing to start",
		strings.Join(quoted, ", "), strings.Join(walletconn.RequiredMethods, ", "))
}

// walletUnreachable reports whether err means the wallet could not be reached or
// did not answer in time, rather than an answer from it.
func walletUnreachable(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return true
	}
	return false
}

// probeEventStream opens the wallet's transaction event stream (open is
// walletGRPC.Client.StreamTransactionEvents in production) and returns the error it
// ends with, if it ends with one within window. A stream that delivers an event,
// ends cleanly, or is still open and quiet when window ends counts as allowed. The
// stream is closed before returning.
func probeEventStream(ctx context.Context, open eventwatcher.EventSourceFunc, window time.Duration) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	events, errs := open(ctx)
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case _, ok := <-events:
		if ok {
			return nil
		}
		// The stream ended; go-tari-lib sends its error, if any, before closing.
		return <-errs
	case err := <-errs:
		return err
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
