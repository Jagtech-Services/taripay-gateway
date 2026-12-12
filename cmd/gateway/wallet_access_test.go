package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-lib/v3/address"
	"github.com/Jagtech-Services/go-tari-lib/v3/walletGRPC"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn"
	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn/walletconntest"
)

const (
	testWalletUser     = "taripay"
	testWalletPassword = "wallet-grpc-password-0123456789abcdef"
	// testStreamWindow keeps the event stream probe short in tests.
	testStreamWindow = 200 * time.Millisecond
)

// dialTestWallet connects to the wallet at addr with s through newWalletClient,
// which main uses too.
func dialTestWallet(t *testing.T, addr string, s walletconn.Settings) *walletGRPC.Client {
	t.Helper()
	client, err := newWalletClient(&config.Config{
		WalletGRPCAddress:       addr,
		WalletGRPCUsername:      s.Username,
		WalletGRPCPassword:      s.Password,
		WalletGRPCTLSCAFile:     s.CAFile,
		WalletGRPCTLSServerName: s.ServerName,
	})
	if err != nil {
		t.Fatalf("newWalletClient() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// startTestTLSWallet starts a stand-in wallet like startTestWallet's, serving TLS
// with a certificate that names only localhost, as one from the wallet's
// create-tls-certs is reached by another name, and returns it with the path of a
// file holding its CA certificate.
func startTestTLSWallet(t *testing.T, network address.Network) (*walletconntest.Server, string) {
	t.Helper()
	ca := walletconntest.NewCA(t)
	srv := walletconntest.Start(t, walletconntest.Options{
		Username:    testWalletUser,
		Password:    testWalletPassword,
		Allow:       walletconn.RequiredMethods,
		Certificate: ca.Issue(t, "localhost"),
		Wallet:      &walletconntest.Wallet{OneSidedAddress: testL1Address(t, network, "")},
	})
	return srv, ca.WriteFile(t)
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

// TestCheckWalletAccess_CertificateRejected: a wallet certificate the gateway
// rejects, because another CA issued it than the one in the CA file or because it
// does not carry the server name, is a configuration error as certain as a refused
// password, so it stops startup instead of being logged as a wallet not reachable
// yet. (A wallet that is down still only warns: TestCheckWalletAccess_WalletDownOnlyWarns.)
func TestCheckWalletAccess_CertificateRejected(t *testing.T) {
	srv, caFile := startTestTLSWallet(t, address.MainNet)
	untrusted := walletconntest.NewCA(t).WriteFile(t)
	for _, tc := range []struct {
		name     string
		settings walletconn.Settings
		want     string
	}{
		{"CA file of another CA", walletconn.Settings{Username: testWalletUser, Password: testWalletPassword, CAFile: untrusted, ServerName: "localhost"}, "unknown authority"},
		{"server name not in the certificate", walletconn.Settings{Username: testWalletUser, Password: testWalletPassword, CAFile: caFile, ServerName: "127.0.0.1"}, "certificate for 127.0.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := dialTestWallet(t, srv.Addr, tc.settings)
			logBuf := captureLog(t)
			err := checkWalletAccess(context.Background(), walletAccessProbes(client, testStreamWindow))
			if err == nil {
				t.Fatalf("checkWalletAccess() error = nil, want startup to stop; log:\n%s", logBuf)
			}
			for _, want := range []string{"could not set up TLS", "TARIPAY_WALLET_GRPC_TLS_CA_FILE", "TARIPAY_WALLET_GRPC_TLS_SERVER_NAME", "refusing to start", tc.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
			if strings.Contains(logBuf.String(), "not reachable") {
				t.Errorf("a rejected certificate was logged as an outage:\n%s", logBuf)
			}

			if err := checkL1WalletNetwork(context.Background(), client.GetAddresses, "mainnet"); err == nil || !strings.Contains(err.Error(), "refusing to start") {
				t.Errorf("checkL1WalletNetwork() error = %v, want startup to stop", err)
			}
		})
	}
}

// TestNewWalletClient_UsesTheConfiguredConnection: the client built from the
// configuration (config.Load, then newWalletClient, as in main) uses the
// configured CA file, server name and credentials, and checkL1WalletAtStartup then
// passes, having checked every method the gateway uses and the wallet's network.
// Leaving any one of those settings out, or a wallet on another network, fails.
func TestNewWalletClient_UsesTheConfiguredConnection(t *testing.T) {
	srv, caFile := startTestTLSWallet(t, address.MainNet)
	ctx := context.Background()
	full := config.Flags{WalletGRPCUsername: testWalletUser, WalletGRPCTLSCAFile: caFile, WalletGRPCTLSServerName: "localhost"}
	connect := func(t *testing.T, addr string, flags config.Flags, password string) (*walletGRPC.Client, *config.Config) {
		t.Helper()
		t.Setenv("TARIPAY_WALLET_GRPC_PASSWORD", password)
		flags.WalletGRPCAddress, flags.Network, flags.PostgresDSN = addr, "mainnet", "postgres://example/db"
		cfg, err := config.Load(flags)
		if err != nil {
			t.Fatalf("config.Load() error = %v", err)
		}
		wallet, err := newWalletClient(cfg)
		if err != nil {
			t.Fatalf("newWalletClient() error = %v", err)
		}
		t.Cleanup(func() { _ = wallet.Close() })
		return wallet, cfg
	}

	t.Run("every setting", func(t *testing.T) {
		wallet, cfg := connect(t, srv.Addr, full, testWalletPassword)
		logBuf := captureLog(t)
		if err := checkL1WalletAtStartup(ctx, wallet, cfg.Network, testStreamWindow); err != nil {
			t.Fatalf("checkL1WalletAtStartup() error = %v", err)
		}
		called := srv.Calls()
		for _, m := range walletconn.RequiredMethods {
			if !slices.Contains(called, m) {
				t.Errorf("the startup check did not call %s; it called %v", m, called)
			}
		}
		logged := logBuf.String()
		if !strings.Contains(logged, "layer-1 wallet is on mainnet") || strings.Contains(logged, "WARNING") {
			t.Errorf("log = %q, want the wallet's network and no warning", logged)
		}
	})

	t.Run("no credentials", func(t *testing.T) {
		noCredentials := full
		noCredentials.WalletGRPCUsername = ""
		wallet, cfg := connect(t, srv.Addr, noCredentials, "")
		if err := checkL1WalletAtStartup(ctx, wallet, cfg.Network, testStreamWindow); err == nil || !strings.Contains(err.Error(), "sent none") {
			t.Errorf("checkL1WalletAtStartup() error = %v, want the wallet's refusal of a gateway that sent no credentials", err)
		}
	})

	t.Run("no server name", func(t *testing.T) {
		// The default server name is the address's host, 127.0.0.1, which the
		// certificate does not carry.
		noServerName := full
		noServerName.WalletGRPCTLSServerName = ""
		wallet, cfg := connect(t, srv.Addr, noServerName, testWalletPassword)
		if err := checkL1WalletAtStartup(ctx, wallet, cfg.Network, testStreamWindow); err == nil || !strings.Contains(err.Error(), "certificate for 127.0.0.1") {
			t.Errorf("checkL1WalletAtStartup() error = %v, want the certificate rejected for its name", err)
		}
	})

	t.Run("no TLS", func(t *testing.T) {
		// A plaintext gateway cannot tell a TLS wallet from one that closed the
		// connection, so this only warns, saying what to check.
		wallet, cfg := connect(t, srv.Addr, config.Flags{WalletGRPCUsername: testWalletUser}, testWalletPassword)
		logBuf := captureLog(t)
		if err := checkL1WalletAtStartup(ctx, wallet, cfg.Network, testStreamWindow); err != nil {
			t.Errorf("checkL1WalletAtStartup() error = %v, want only warnings", err)
		}
		if logged := logBuf.String(); !strings.Contains(logged, "WARNING") || !strings.Contains(logged, "grpc_tls_enabled") {
			t.Errorf("log = %q, want a warning that names grpc_tls_enabled", logged)
		}
	})

	t.Run("wallet on another network", func(t *testing.T) {
		other, otherCAFile := startTestTLSWallet(t, address.Esmeralda)
		flags := full
		flags.WalletGRPCTLSCAFile = otherCAFile
		wallet, cfg := connect(t, other.Addr, flags, testWalletPassword)
		if err := checkL1WalletAtStartup(ctx, wallet, cfg.Network, testStreamWindow); err == nil || !strings.Contains(err.Error(), "esmeralda") {
			t.Errorf("checkL1WalletAtStartup() error = %v, want the network mismatch", err)
		}
	})
}

// ---- main ----

// runMainEnv, set to 1 in a child process's environment, makes TestGatewayMainChild
// run main there. It does not start with TARIPAY_, so main does not report it as a
// misspelled setting.
const runMainEnv = "GATEWAY_TEST_RUN_MAIN"

// runMainArgsEnv, in a child process's environment, holds the command-line
// arguments TestGatewayMainChild runs main with, separated by spaces; none if it
// is unset.
const runMainArgsEnv = "GATEWAY_TEST_MAIN_ARGS"

// TestGatewayMainChild runs main in the child process runGatewayMain starts, and
// does nothing anywhere else.
func TestGatewayMainChild(t *testing.T) {
	if os.Getenv(runMainEnv) != "1" {
		return
	}
	os.Args = append([]string{"gateway"}, strings.Fields(os.Getenv(runMainArgsEnv))...)
	main()
}

// runGatewayMain runs main in a child process (this test binary, running
// TestGatewayMainChild) whose only TARIPAY_ and GRPC_GO_LOG_ variables are
// settings, and returns its combined output and its exit error.
func runGatewayMain(t *testing.T, settings ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := gatewayMainCommand(ctx, settings...).CombinedOutput()
	return string(out), err
}

// gatewayMainCommand is the command runGatewayMain runs: this test binary, running
// main in TestGatewayMainChild, with settings as its only TARIPAY_ variables, and
// its only GRPC_GO_LOG_ ones (gRPC's logging, which would otherwise change what
// main writes with whatever the environment running the tests has set). main's
// command-line arguments are the runMainArgsEnv setting, if settings has one.
func gatewayMainCommand(ctx context.Context, settings ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGatewayMainChild$")
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "TARIPAY_") && !strings.HasPrefix(kv, "GRPC_GO_LOG_") && !strings.HasPrefix(kv, runMainEnv+"=") && !strings.HasPrefix(kv, runMainArgsEnv+"=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, runMainEnv+"=1")
	cmd.Env = append(cmd.Env, settings...)
	return cmd
}

// unusedLocalAddr returns a 127.0.0.1 address no one was listening on a moment ago.
func unusedLocalAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

// TestGatewayMain_ChecksTheWalletAtStartup runs main itself against a stand-in
// wallet that requires credentials and TLS, with a certificate naming only
// localhost, as a create-tls-certs wallet reached by its IP address. With the right
// settings main connects, passes the wallet checks and goes on to the database
// (which is not there, so it then stops). With a wrong password, or a CA file that
// did not issue the wallet's certificate, it stops at the wallet check, before the
// database.
func TestGatewayMain_ChecksTheWalletAtStartup(t *testing.T) {
	srv, caFile := startTestTLSWallet(t, address.MainNet)
	untrusted := walletconntest.NewCA(t).WriteFile(t)
	noDatabase := unusedLocalAddr(t)

	settings := func(password, caFile string) []string {
		return []string{
			"TARIPAY_NETWORK=mainnet",
			"TARIPAY_WALLET_GRPC_ADDR=" + srv.Addr,
			"TARIPAY_WALLET_GRPC_USERNAME=" + testWalletUser,
			"TARIPAY_WALLET_GRPC_PASSWORD=" + password,
			"TARIPAY_WALLET_GRPC_TLS_CA_FILE=" + caFile,
			"TARIPAY_WALLET_GRPC_TLS_SERVER_NAME=localhost",
			"TARIPAY_HTTP_LISTEN_ADDR=127.0.0.1:0",
			"TARIPAY_POSTGRES_DSN=postgres://taripay@" + noDatabase + "/taripay?sslmode=disable&connect_timeout=5",
		}
	}
	const reachedDatabase = "gateway: db: "

	out, err := runGatewayMain(t, settings(testWalletPassword, caFile)...)
	if err == nil {
		t.Errorf("right settings: main exited cleanly, want it to stop at the missing database")
	}
	for _, want := range []string{"layer-1 wallet answered every gRPC method the gateway uses", "layer-1 wallet is on mainnet", reachedDatabase} {
		if !strings.Contains(out, want) {
			t.Errorf("right settings: output does not contain %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "WARNING: layer-1 wallet") {
		t.Errorf("right settings: output warns about the wallet:\n%s", out)
	}

	for _, tc := range []struct {
		name, password, caFile, want string
	}{
		{"wrong password", "not-the-password-0123456789abcdef", caFile, "refused the gateway's gRPC credentials"},
		{"CA file of another CA", testWalletPassword, untrusted, "could not set up TLS"},
	} {
		out, err := runGatewayMain(t, settings(tc.password, tc.caFile)...)
		if err == nil {
			t.Errorf("%s: main exited cleanly, want it to stop", tc.name)
		}
		for _, want := range []string{tc.want, "refusing to start"} {
			if !strings.Contains(out, want) {
				t.Errorf("%s: output does not contain %q:\n%s", tc.name, want, out)
			}
		}
		if strings.Contains(out, reachedDatabase) {
			t.Errorf("%s: main went on to the database:\n%s", tc.name, out)
		}
	}
}

// TestGatewayMain_UsesTheWalletConnectionThroughout runs main past its startup,
// against a database and a stand-in wallet that requires credentials and TLS, and
// checks that what main starts after the startup check reaches the wallet over the
// same connection: GET /health's wallet check, a new invoice's address, and the
// layer-1 wallet check the event stream's catch-up runs (startLayer1Checks), which
// must look the open invoice up. Then the wallet refuses the gateway, first two
// methods its allowlist no longer lists, then (restarted after an outage) the
// gateway's credentials, and each refusal must be explained, naming what to change,
// in the lines GET /health's wallet check and the layer-1 wallet check write through
// their failureLogs, and in the event stream's: a refusal that follows an outage is
// a new failure, logged at once, not a repeat that rate limiting holds back.
func TestGatewayMain_UsesTheWalletConnectionThroughout(t *testing.T) {
	newTestStore(t) // an empty, migrated database; skips without TARIPAY_TEST_POSTGRES_DSN
	walletAddress := testL1Address(t, address.MainNet, "")
	ca := walletconntest.NewCA(t)
	walletOptions := walletconntest.Options{
		Username:    testWalletUser,
		Password:    testWalletPassword,
		Allow:       walletconn.RequiredMethods,
		Certificate: ca.Issue(t, "localhost"),
		Wallet:      &walletconntest.Wallet{OneSidedAddress: walletAddress, ScannedHeight: 1000},
	}
	srv := walletconntest.Start(t, walletOptions)
	const (
		apiToken          = "main-test-api-token-0123456789abcdef0123456789abcdef"
		newWalletPassword = "new-wallet-grpc-password-0123456789abcdef"
	)
	httpAddr := unusedLocalAddr(t)
	baseURL := "http://" + httpAddr

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel() // kills main if the test ends before stopping it
	out := &syncBuffer{}
	cmd := gatewayMainCommand(ctx,
		"TARIPAY_NETWORK=mainnet",
		"TARIPAY_WALLET_GRPC_ADDR="+srv.Addr,
		"TARIPAY_WALLET_GRPC_USERNAME="+testWalletUser,
		"TARIPAY_WALLET_GRPC_PASSWORD="+testWalletPassword,
		"TARIPAY_WALLET_GRPC_TLS_CA_FILE="+ca.WriteFile(t),
		"TARIPAY_WALLET_GRPC_TLS_SERVER_NAME=localhost",
		"TARIPAY_HTTP_LISTEN_ADDR="+httpAddr,
		"TARIPAY_POSTGRES_DSN="+os.Getenv("TARIPAY_TEST_POSTGRES_DSN"),
		"TARIPAY_API_AUTH_TOKEN="+apiToken,
	)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start main: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	// waitUntil polls cond. The limit allows for the event stream's reconnect
	// backoff, which doubles from 1s on every short-lived stream up to
	// eventWatcherMaxBackoff (30s).
	waitUntil := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for !cond() {
			select {
			case err := <-exited:
				t.Fatalf("main exited (%v) while waiting for %s; its output:\n%s", err, what, out.String())
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; main's output:\n%s", what, out.String())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	// endEventStream ends the gateway's transaction event stream cleanly, as a
	// wallet that drops it does. It waits until the stand-in has the stream open:
	// the gateway logs its catch-up, and that it is opening the stream, before the
	// stand-in has admitted it, so ending the streams open when the test sees those
	// lines can end none. A stream missed that way stays open, so no reconnect
	// comes, nor the catch-up before it, and the layer-1 wallet check next runs on
	// its timer (reconcileInterval, 2 minutes), after waitUntil has given up.
	endEventStream := func(when string) {
		t.Helper()
		waitUntil("the event stream to be open, to end it "+when, func() bool {
			return slices.Contains(srv.EndStreams(), "stream_transaction_events")
		})
	}
	// logged reports whether one line of main's output contains every part.
	logged := func(parts ...string) bool {
		for _, line := range strings.Split(out.String(), "\n") {
			if !slices.ContainsFunc(parts, func(p string) bool { return !strings.Contains(line, p) }) {
				return true
			}
		}
		return false
	}
	client := &http.Client{Timeout: 10 * time.Second}
	health := func() (int, healthResponse, error) {
		resp, err := client.Get(baseURL + "/health")
		if err != nil {
			return 0, healthResponse{}, err
		}
		defer resp.Body.Close()
		var got healthResponse
		err = json.NewDecoder(resp.Body).Decode(&got)
		return resp.StatusCode, got, err
	}
	// probedAndLogged runs GET /health's checks once more, then reports whether
	// one line contains every part.
	probedAndLogged := func(parts ...string) func() bool {
		return func() bool {
			_, _, _ = health()
			return logged(parts...)
		}
	}
	wantUnhealthy := func(when string) {
		t.Helper()
		code, got, err := health()
		if err != nil {
			t.Fatalf("GET /health %s: %v", when, err)
		}
		if code != http.StatusServiceUnavailable || got.WalletConnected || !got.DBConnected {
			t.Errorf("GET /health %s = %d %+v, want 503 with the wallet not connected and the database connected", when, code, got)
		}
	}

	// Started: GET /health's wallet check and the stream's first catch-up went
	// through the connection the startup check used.
	var (
		code int
		got  healthResponse
	)
	waitUntil("GET /health to answer", func() bool {
		var err error
		code, got, err = health()
		return err == nil
	})
	if code != http.StatusOK || !got.WalletConnected || !got.DBConnected {
		t.Fatalf("GET /health = %d %+v, want 200 with the wallet and the database connected; main's output:\n%s", code, got, out.String())
	}
	waitUntil("the first catch-up's wallet check", func() bool {
		return logged("gateway: eventwatcher: reconcile: checked 0 open layer-1 invoice(s) in the wallet")
	})
	if !logged("layer-1 wallet answered every gRPC method the gateway uses") || logged("WARNING: layer-1 wallet") {
		t.Errorf("want the startup check passed without a wallet warning; main's output:\n%s", out.String())
	}

	// A new invoice gets its address from the wallet.
	req, err := http.NewRequest(http.MethodPost, baseURL+"/invoice", strings.NewReader(`{"order_ref":"main-test-order","amount_utari":1000}`))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiToken)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	var inv invoiceResponse
	decodeErr := json.NewDecoder(resp.Body).Decode(&inv)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || decodeErr != nil || inv.Address != walletAddress {
		t.Fatalf("POST /invoice = %d %+v (decode error %v), want 201 with the wallet's address %s; main's output:\n%s", resp.StatusCode, inv, decodeErr, walletAddress, out.String())
	}

	// The wallet drops the event stream: the catch-up before it reopens looks the
	// open invoice up in the wallet.
	endEventStream("after the invoice was created")
	waitUntil("the catch-up after the stream ended to check the open invoice", func() bool {
		return logged("gateway: eventwatcher: reconcile: checked 1 open layer-1 invoice(s) in the wallet")
	})

	// The wallet's allowlist stops listing two methods the gateway uses: each
	// check that uses one says which method to add.
	srv.SetAllow(slices.DeleteFunc(slices.Clone(walletconn.RequiredMethods), func(m string) bool {
		return m == "get_state" || m == "check_connectivity"
	}))
	endEventStream("after the allowlist changed")
	wantUnhealthy("with check_connectivity not allowed")
	const methodNotListed = "because its grpc_server_allow_methods setting does not list it: add "
	waitUntil("GET /health's wallet check to log the refused method", probedAndLogged(
		"gateway: health: wallet connectivity check: ", "the wallet refused the gRPC method CheckConnectivity "+methodNotListed+`"check_connectivity"`))
	waitUntil("the layer-1 wallet check to log the refused method", func() bool {
		return logged("gateway: wallet check: ", "the wallet refused the gRPC method GetState "+methodNotListed+`"get_state"`)
	})

	// The wallet shuts down and, after an outage the checks report, starts again
	// with another password. Each check then logs the refused credentials at once.
	srv.Stop()
	waitUntil("GET /health's wallet check to log the outage", probedAndLogged("gateway: health: wallet connectivity check: ", "code = Unavailable"))
	waitUntil("the layer-1 wallet check to log the outage", func() bool {
		return logged("gateway: wallet check: ", "code = Unavailable")
	})
	restarted := walletOptions
	restarted.Addr, restarted.Password = srv.Addr, newWalletPassword
	walletconntest.Start(t, restarted)
	const credentialsRefused = "check that TARIPAY_WALLET_GRPC_USERNAME (wallet_grpc_username) and TARIPAY_WALLET_GRPC_PASSWORD (wallet_grpc_password) match"
	waitUntil("GET /health's wallet check to log the refused credentials", probedAndLogged(
		"gateway: health: wallet connectivity check: ", "the wallet refused the gateway's gRPC credentials on CheckConnectivity", credentialsRefused))
	wantUnhealthy("with the credentials refused")
	for _, want := range [][]string{
		{"gateway: wallet check: ", "the wallet refused the gateway's gRPC credentials on GetState", credentialsRefused},
		{"gateway: eventwatcher: ", "the wallet refused the gateway's gRPC credentials on StreamTransactionEvents", credentialsRefused},
	} {
		waitUntil("a log line with "+strings.Join(want, " ... "), func() bool { return logged(want...) })
	}

	// SIGTERM, as from a service manager, stops main cleanly.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal main: %v", err)
	}
	select {
	case err := <-exited:
		if err != nil || !logged("gateway: shutting down") {
			t.Errorf("main exited with %v, want a clean shutdown; its output:\n%s", err, out.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("main did not exit within 30s of SIGTERM; its output:\n%s", out.String())
	}
	for _, secret := range []string{testWalletPassword, newWalletPassword, apiToken} {
		if strings.Contains(out.String(), secret) {
			t.Errorf("main's output contains a secret it was given")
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
