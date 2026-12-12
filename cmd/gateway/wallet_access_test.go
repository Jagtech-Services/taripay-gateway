package main

import (
	"context"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-lib/v3/address"
	"github.com/Jagtech-Services/go-tari-lib/v3/walletGRPC"

	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn"
	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn/walletconntest"
)

const (
	testWalletUser     = "taripay"
	testWalletPassword = "wallet-grpc-password-0123456789abcdef"
	// testStreamWindow keeps the event stream probe short in tests.
	testStreamWindow = 200 * time.Millisecond
)

// dialTestWallet dials addr the way main does: walletconn's dial options through
// go-tari-lib's walletGRPC.New.
func dialTestWallet(t *testing.T, addr string, s walletconn.Settings) *walletGRPC.Client {
	t.Helper()
	opts, err := walletconn.DialOptions(s)
	if err != nil {
		t.Fatalf("DialOptions() error = %v", err)
	}
	client, err := walletGRPC.New(addr, opts...)
	if err != nil {
		t.Fatalf("walletGRPC.New() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// startTestWallet starts a stand-in wallet on mainnet that requires the test
// credentials and serves allow (nil: every method).
func startTestWallet(t *testing.T, allow []string) *walletconntest.Server {
	t.Helper()
	return walletconntest.Start(t, walletconntest.Options{
		Username: testWalletUser,
		Password: testWalletPassword,
		Allow:    allow,
		Wallet:   &walletconntest.Wallet{OneSidedAddress: testL1Address(t, address.MainNet, "")},
	})
}

// ---- flags ----

// TestParseFlags_WalletGRPCPasswordIsNotARegisteredFlag: like the Postgres DSN and
// the HMAC secret, the wallet gRPC password must not be settable on the command line.
func TestParseFlags_WalletGRPCPasswordIsNotARegisteredFlag(t *testing.T) {
	for _, arg := range []string{"-wallet-grpc-password=" + testWalletPassword, "-wallet-grpc-pass=" + testWalletPassword} {
		if _, _, err := parseFlags(newTestFlagSet(), []string{arg}); err == nil {
			t.Errorf("parseFlags(%s) error = nil, want an unknown-flag error", strings.SplitN(arg, "=", 2)[0])
		}
	}
}

func TestParseFlags_WalletGRPCConnectionFlags(t *testing.T) {
	flags, _, err := parseFlags(newTestFlagSet(), []string{
		"-wallet-grpc-username=taripay",
		"-wallet-grpc-tls-ca-file=/etc/taripay/wallet_ca.pem",
		"-wallet-grpc-tls-server-name=localhost",
	})
	if err != nil {
		t.Fatalf("parseFlags() error = %v", err)
	}
	if flags.WalletGRPCUsername != "taripay" || flags.WalletGRPCTLSCAFile != "/etc/taripay/wallet_ca.pem" || flags.WalletGRPCTLSServerName != "localhost" {
		t.Errorf("flags = username %q, CA file %q, server name %q", flags.WalletGRPCUsername, flags.WalletGRPCTLSCAFile, flags.WalletGRPCTLSServerName)
	}

	flags, _, err = parseFlags(newTestFlagSet(), nil)
	if err != nil {
		t.Fatalf("parseFlags() error = %v", err)
	}
	if flags.WalletGRPCUsername != "" || flags.WalletGRPCTLSCAFile != "" || flags.WalletGRPCTLSServerName != "" {
		t.Errorf("no flags given: wallet gRPC flags = %q, %q, %q; want all empty", flags.WalletGRPCUsername, flags.WalletGRPCTLSCAFile, flags.WalletGRPCTLSServerName)
	}
}

// ---- checkL1WalletNetwork ----

// TestCheckL1WalletNetwork_RefusalStopsStartup: a wallet that refuses the gateway's
// credentials or the address method is misconfigured, not down, so the startup
// check returns an error (main stops) instead of only warning. A wallet that is
// unavailable still only warns.
func TestCheckL1WalletNetwork_RefusalStopsStartup(t *testing.T) {
	ctx := context.Background()
	answer := func(err error) walletAddressesFunc {
		return func(context.Context) (*tari_generated.GetCompleteAddressResponse, error) { return nil, err }
	}
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
		if err := checkL1WalletNetwork(ctx, answer(status.Error(code, "refused")), "mainnet"); err == nil {
			t.Errorf("%s: error = nil, want startup to stop", code)
		}
	}

	logBuf := captureLog(t)
	if err := checkL1WalletNetwork(ctx, answer(status.Error(codes.Unavailable, "connection refused")), "mainnet"); err != nil {
		t.Errorf("Unavailable: error = %v, want only a warning", err)
	}
	if !strings.Contains(logBuf.String(), "WARNING") {
		t.Errorf("Unavailable: log %q has no warning", logBuf.String())
	}

	// End to end: the real client, refused by a wallet that wants other credentials.
	srv := startTestWallet(t, nil)
	wrong := dialTestWallet(t, srv.Addr, walletconn.Settings{Username: testWalletUser, Password: "not-the-password-0123456789"})
	err := checkL1WalletNetwork(ctx, wrong.GetAddresses, "mainnet")
	if err == nil {
		t.Fatal("wrong password: error = nil, want startup to stop")
	}
	for _, want := range []string{"refused the gateway's gRPC credentials", "TARIPAY_WALLET_GRPC_USERNAME", "TARIPAY_WALLET_GRPC_PASSWORD", "refusing to start"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "not-the-password") {
		t.Errorf("error %q repeats the password", err)
	}

	right := dialTestWallet(t, srv.Addr, walletconn.Settings{Username: testWalletUser, Password: testWalletPassword})
	if err := checkL1WalletNetwork(ctx, right.GetAddresses, "mainnet"); err != nil {
		t.Errorf("right credentials: error = %v", err)
	}
}

// ---- checkWalletAccess ----

// TestCheckWalletAccess_AllowedWallet: against a wallet that takes the gateway's
// credentials and serves every method it needs, the check passes, and it has called
// each of those methods, the event stream included.
func TestCheckWalletAccess_AllowedWallet(t *testing.T) {
	srv := startTestWallet(t, walletconn.RequiredMethods)
	client := dialTestWallet(t, srv.Addr, walletconn.Settings{Username: testWalletUser, Password: testWalletPassword})
	logBuf := captureLog(t)

	if err := checkWalletAccess(context.Background(), walletAccessProbes(client, testStreamWindow)); err != nil {
		t.Fatalf("checkWalletAccess() error = %v", err)
	}
	called := srv.Calls()
	for _, m := range walletconn.RequiredMethods {
		if !slices.Contains(called, m) {
			t.Errorf("the startup check did not call %s; it called %v", m, called)
		}
	}
	for _, m := range called {
		if !slices.Contains(walletconn.RequiredMethods, m) {
			t.Errorf("the startup check called %s, which is not in walletconn.RequiredMethods", m)
		}
	}
	if strings.Contains(logBuf.String(), "WARNING") {
		t.Errorf("log has a warning for a healthy wallet: %s", logBuf.String())
	}
}

// TestCheckWalletAccess_RefusedCredentials: wrong or missing credentials stop
// startup with an error saying the wallet refused them and which settings to check.
// The check stops at the first refusal rather than collecting one per method.
func TestCheckWalletAccess_RefusedCredentials(t *testing.T) {
	srv := startTestWallet(t, nil)
	for _, tc := range []struct {
		name     string
		settings walletconn.Settings
		want     string
	}{
		{"wrong password", walletconn.Settings{Username: testWalletUser, Password: "not-the-password-0123456789"}, "match the username and password"},
		{"none", walletconn.Settings{}, "sent none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(srv.Calls())
			client := dialTestWallet(t, srv.Addr, tc.settings)
			err := checkWalletAccess(context.Background(), walletAccessProbes(client, testStreamWindow))
			if err == nil {
				t.Fatal("checkWalletAccess() error = nil, want startup to stop")
			}
			for _, want := range []string{"refused the gateway's gRPC credentials", "TARIPAY_WALLET_GRPC_USERNAME", "TARIPAY_WALLET_GRPC_PASSWORD", "grpc_authentication", "refusing to start", tc.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "not-the-password") {
				t.Errorf("error %q repeats the password", err)
			}
			if calls := len(srv.Calls()) - before; calls != 1 {
				t.Errorf("the check made %d calls after the credentials were refused, want it to stop at the first", calls)
			}
		})
	}
}

// TestCheckWalletAccess_MethodsNotAllowed: methods missing from the wallet's
// grpc_server_allow_methods stop startup with one error naming every one of them,
// the event stream included.
func TestCheckWalletAccess_MethodsNotAllowed(t *testing.T) {
	var allow []string
	for _, m := range walletconn.RequiredMethods {
		if m != "get_state" && m != "stream_transaction_events" {
			allow = append(allow, m)
		}
	}
	srv := startTestWallet(t, allow)
	client := dialTestWallet(t, srv.Addr, walletconn.Settings{Username: testWalletUser, Password: testWalletPassword})

	err := checkWalletAccess(context.Background(), walletAccessProbes(client, testStreamWindow))
	if err == nil {
		t.Fatal("checkWalletAccess() error = nil, want startup to stop")
	}
	for _, want := range []string{`"get_state"`, `"stream_transaction_events"`, "grpc_server_allow_methods", "refusing to start", strings.Join(walletconn.RequiredMethods, ", ")} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), `"identify"`) {
		t.Errorf("error %q asks for a method the wallet already allows", err)
	}
}

// TestCheckWalletAccess_WalletDownOnlyWarns: a wallet that is not reachable keeps
// today's behaviour: a warning, and the gateway starts.
func TestCheckWalletAccess_WalletDownOnlyWarns(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	down := lis.Addr().String()
	_ = lis.Close()

	client := dialTestWallet(t, down, walletconn.Settings{Username: testWalletUser, Password: testWalletPassword})
	logBuf := captureLog(t)
	if err := checkWalletAccess(context.Background(), walletAccessProbes(client, testStreamWindow)); err != nil {
		t.Errorf("checkWalletAccess() error = %v, want only a warning", err)
	}
	logged := logBuf.String()
	if !strings.Contains(logged, "WARNING") || !strings.Contains(logged, "not reachable") {
		t.Errorf("log %q, want a WARNING that the wallet is not reachable", logged)
	}
	if n := strings.Count(logged, "WARNING"); n != 1 {
		t.Errorf("log has %d warnings, want one (the check stops at the first unreachable call):\n%s", n, logged)
	}
}

// TestCheckWalletAccess_Classification covers the outcomes with stand-in probes: a
// refusal found before the wallet went away still stops startup; an unexpected
// error from one method is a warning and the check goes on.
func TestCheckWalletAccess_Classification(t *testing.T) {
	ctx := context.Background()
	probe := func(method string, err error, calls *[]string) walletAccessProbe {
		return walletAccessProbe{method: method, call: func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Errorf("%s probed without a deadline", method)
			}
			*calls = append(*calls, method)
			return err
		}}
	}

	var calls []string
	err := checkWalletAccess(ctx, []walletAccessProbe{
		probe("get_state", status.Error(codes.PermissionDenied, "`GetState` method not allowed by configuration"), &calls),
		probe("identify", status.Error(codes.Unavailable, "connection refused"), &calls),
		probe("get_balance", nil, &calls),
	})
	if err == nil || !strings.Contains(err.Error(), `"get_state"`) {
		t.Errorf("refusal then outage: error = %v, want the refusal of get_state", err)
	}
	if !slices.Equal(calls, []string{"get_state", "identify"}) {
		t.Errorf("calls = %v, want the check to stop at the outage", calls)
	}

	calls = nil
	logBuf := captureLog(t)
	err = checkWalletAccess(ctx, []walletAccessProbe{
		probe("get_payment_id_address", status.Error(codes.Unimplemented, "unknown method"), &calls),
		probe("get_balance", status.Error(codes.Internal, "database busy"), &calls),
		probe("identify", nil, &calls),
	})
	if err != nil {
		t.Errorf("unexpected errors: error = %v, want only warnings", err)
	}
	if len(calls) != 3 {
		t.Errorf("calls = %v, want every probe made", calls)
	}
	for _, want := range []string{"get_payment_id_address", "get_balance", "WARNING"} {
		if !strings.Contains(logBuf.String(), want) {
			t.Errorf("log %q does not mention %q", logBuf.String(), want)
		}
	}
}

// TestProbeEventStream: the stream counts as allowed when it stays open and quiet
// for the window, delivers an event, or ends cleanly; it counts as refused when the
// wallet answers with an error.
func TestProbeEventStream(t *testing.T) {
	open := func(events []*tari_generated.TransactionEventResponse, err error, end bool) func(context.Context) (<-chan *tari_generated.TransactionEventResponse, <-chan error) {
		return func(ctx context.Context) (<-chan *tari_generated.TransactionEventResponse, <-chan error) {
			evCh := make(chan *tari_generated.TransactionEventResponse, len(events))
			errCh := make(chan error, 1)
			for _, e := range events {
				evCh <- e
			}
			switch {
			case err != nil:
				errCh <- err
				close(errCh)
				close(evCh)
			case end:
				close(errCh)
				close(evCh)
			}
			return evCh, errCh
		}
	}
	ctx := context.Background()
	refused := status.Error(codes.PermissionDenied, "`StreamTransactionEvents` method not allowed by configuration")

	start := time.Now()
	if err := probeEventStream(ctx, open(nil, nil, false), 100*time.Millisecond); err != nil {
		t.Errorf("open and quiet: error = %v", err)
	}
	if time.Since(start) < 100*time.Millisecond {
		t.Error("open and quiet: returned before the window ended")
	}
	if err := probeEventStream(ctx, open([]*tari_generated.TransactionEventResponse{{}}, nil, false), time.Minute); err != nil {
		t.Errorf("event: error = %v", err)
	}
	if err := probeEventStream(ctx, open(nil, nil, true), time.Minute); err != nil {
		t.Errorf("clean end: error = %v", err)
	}
	if err := probeEventStream(ctx, open(nil, refused, false), time.Minute); status.Code(err) != codes.PermissionDenied {
		t.Errorf("refused: error = %v, want PermissionDenied", err)
	}
}
