package walletconn_test

import (
	"context"
	"encoding/base64"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-lib/v3/walletGRPC"

	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn"
	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn/walletconntest"
)

const (
	testUsername = "taripay"
	testPassword = "wallet-grpc-password-0123456789abcdef"
)

// These tests dial an in-process stand-in for the wallet's gRPC server through
// go-tari-lib's walletGRPC.New with DialOptions, as cmd/gateway's newWalletClient
// does, so they exercise the real dial options, credentials and error explanations
// end to end. (cmd/gateway's own tests go through newWalletClient and main.)

func dial(t *testing.T, addr string, s walletconn.Settings) *walletGRPC.Client {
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

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// firstStreamResult opens the wallet's transaction event stream through
// go-tari-lib and returns its first event or its error.
func firstStreamResult(t *testing.T, client *walletGRPC.Client) (*tari_generated.TransactionEventResponse, error) {
	t.Helper()
	ctx := testContext(t)
	events, errs := client.StreamTransactionEvents(ctx)
	select {
	case event, ok := <-events:
		if ok {
			return event, nil
		}
		return nil, <-errs
	case err := <-errs:
		return nil, err
	case <-ctx.Done():
		t.Fatal("no event and no error from the transaction event stream")
		return nil, nil
	}
}

var testEvent = &tari_generated.TransactionEventResponse{Transaction: &tari_generated.TransactionEvent{Event: "received", TxId: "tx-1"}}

// TestDial_CredentialsAreSentOnEveryCall: with the right username and password the
// wallet answers unary calls and the transaction event stream, over a plaintext
// connection (the per-call credentials must not demand TLS).
func TestDial_CredentialsAreSentOnEveryCall(t *testing.T) {
	srv := walletconntest.Start(t, walletconntest.Options{
		Username: testUsername,
		Password: testPassword,
		Wallet:   &walletconntest.Wallet{ScannedHeight: 42, Events: []*tari_generated.TransactionEventResponse{testEvent}},
	})
	client := dial(t, srv.Addr, walletconn.Settings{Username: testUsername, Password: testPassword})

	state, err := client.GetWalletState(testContext(t))
	if err != nil {
		t.Fatalf("GetWalletState() error = %v", err)
	}
	if state.GetScannedHeight() != 42 {
		t.Errorf("scanned height = %d, want 42", state.GetScannedHeight())
	}

	event, err := firstStreamResult(t, client)
	if err != nil {
		t.Fatalf("transaction event stream: error = %v, want the event (the stream must carry the credentials too)", err)
	}
	if event.GetTransaction().GetTxId() != "tx-1" {
		t.Errorf("event = %v, want tx-1", event)
	}
}

// TestDial_RefusedCredentials: a wrong password, a wrong username and no credentials
// at all are refused by the wallet with Unauthenticated, on unary calls and on the
// stream alike, and the error says the wallet refused the gateway's credentials and
// which settings to check, without repeating the password.
func TestDial_RefusedCredentials(t *testing.T) {
	srv := walletconntest.Start(t, walletconntest.Options{Username: testUsername, Password: testPassword})

	for _, tc := range []struct {
		name     string
		settings walletconn.Settings
		want     string
	}{
		{"wrong password", walletconn.Settings{Username: testUsername, Password: "not-the-password-0123456789"}, "check that"},
		{"wrong username", walletconn.Settings{Username: "someone-else", Password: testPassword}, "check that"},
		{"no credentials", walletconn.Settings{}, "sent none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := dial(t, srv.Addr, tc.settings)

			_, unaryErr := client.GetWalletState(testContext(t))
			_, streamErr := firstStreamResult(t, client)
			for call, err := range map[string]error{"GetWalletState": unaryErr, "StreamTransactionEvents": streamErr} {
				if status.Code(err) != codes.Unauthenticated {
					t.Fatalf("%s: error = %v, want Unauthenticated", call, err)
				}
				if !walletconn.IsRefusal(err) {
					t.Errorf("%s: IsRefusal(%v) = false", call, err)
				}
				msg := err.Error()
				for _, want := range []string{"refused the gateway's gRPC credentials", "TARIPAY_WALLET_GRPC_USERNAME", "TARIPAY_WALLET_GRPC_PASSWORD", "grpc_authentication", "Auth failed", tc.want} {
					if !strings.Contains(msg, want) {
						t.Errorf("%s: error %q does not contain %q", call, msg, want)
					}
				}
				assertNoSecret(t, msg, tc.settings)
			}
		})
	}
}

// TestDial_MethodNotAllowed: a method the wallet's grpc_server_allow_methods leaves
// out is refused with PermissionDenied, and the error names the entry to add.
func TestDial_MethodNotAllowed(t *testing.T) {
	var allow []string
	for _, m := range walletconn.RequiredMethods {
		if m != "get_state" && m != "stream_transaction_events" {
			allow = append(allow, m)
		}
	}
	srv := walletconntest.Start(t, walletconntest.Options{Allow: allow})
	client := dial(t, srv.Addr, walletconn.Settings{})

	if _, err := client.Identify(testContext(t)); err != nil {
		t.Errorf("Identify (allowed) error = %v", err)
	}

	_, unaryErr := client.GetWalletState(testContext(t))
	_, streamErr := firstStreamResult(t, client)
	for method, err := range map[string]error{"get_state": unaryErr, "stream_transaction_events": streamErr} {
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("%s: error = %v, want PermissionDenied", method, err)
		}
		if !walletconn.IsRefusal(err) {
			t.Errorf("%s: IsRefusal(%v) = false", method, err)
		}
		var werr *walletconn.Error
		if !errors.As(err, &werr) || werr.Method != method {
			t.Errorf("%s: error %v does not carry the method name %q", method, err, method)
		}
		for _, want := range []string{`add "` + method + `" to grpc_server_allow_methods`, "not allowed by configuration"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: error %q does not contain %q", method, err, want)
			}
		}
	}
}

// TestDial_WalletDownIsNotARefusal: a wallet that is not listening is an outage, not
// a configuration error, and is reported as gRPC reports it.
func TestDial_WalletDownIsNotARefusal(t *testing.T) {
	// A port that was just free: nothing listens on it.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	down := lis.Addr().String()
	_ = lis.Close()
	client := dial(t, down, walletconn.Settings{Username: testUsername, Password: testPassword})
	_, err = client.GetWalletState(testContext(t))
	if status.Code(err) != codes.Unavailable || walletconn.IsRefusal(err) || walletconn.IsCertificateRejected(err) {
		t.Errorf("wallet down: error = %v, want Unavailable, and neither a refusal nor a rejected certificate", err)
	}
	var werr *walletconn.Error
	if errors.As(err, &werr) {
		t.Errorf("wallet down: error %v was explained as %+v", err, werr)
	}
}

// TestDial_TLS: with the wallet's CA file the gateway connects over TLS (credentials
// included); a CA that did not issue the wallet's certificate, or a plaintext
// gateway, cannot connect.
func TestDial_TLS(t *testing.T) {
	ca := walletconntest.NewCA(t)
	srv := walletconntest.Start(t, walletconntest.Options{
		Username:    testUsername,
		Password:    testPassword,
		Certificate: ca.Issue(t, "localhost", "127.0.0.1"),
		Wallet:      &walletconntest.Wallet{ScannedHeight: 7, Events: []*tari_generated.TransactionEventResponse{testEvent}},
	})
	caFile := ca.WriteFile(t)

	// The server name config.Load picks by default (the address's host), and none
	// at all (gRPC then checks the address's host itself), both work.
	for _, serverName := range []string{"127.0.0.1", ""} {
		client := dial(t, srv.Addr, walletconn.Settings{Username: testUsername, Password: testPassword, CAFile: caFile, ServerName: serverName})
		if state, err := client.GetWalletState(testContext(t)); err != nil || state.GetScannedHeight() != 7 {
			t.Errorf("server name %q: GetWalletState() = %v, %v; want height 7", serverName, state, err)
		}
		if _, err := firstStreamResult(t, client); err != nil {
			t.Errorf("server name %q: transaction event stream error = %v", serverName, err)
		}
	}

	untrusted := walletconntest.NewCA(t).WriteFile(t)
	client := dial(t, srv.Addr, walletconn.Settings{Username: testUsername, Password: testPassword, CAFile: untrusted, ServerName: "127.0.0.1"})
	_, err := client.GetWalletState(testContext(t))
	if err == nil {
		t.Fatal("untrusted CA: GetWalletState() error = nil, want a TLS failure")
	}
	if walletconn.IsRefusal(err) {
		t.Errorf("untrusted CA: %v counted as a refusal", err)
	}
	if !walletconn.IsCertificateRejected(err) {
		t.Errorf("untrusted CA: IsCertificateRejected(%v) = false", err)
	}
	for _, want := range []string{"TLS", "TARIPAY_WALLET_GRPC_TLS_CA_FILE", "wallet_ca.pem"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("untrusted CA: error %q does not contain %q", err, want)
		}
	}
	assertNoSecret(t, err.Error(), walletconn.Settings{Username: testUsername, Password: testPassword})

	// A gateway left on plaintext when the wallet turned TLS on is told how to
	// follow.
	plaintext := dial(t, srv.Addr, walletconn.Settings{Username: testUsername, Password: testPassword})
	_, err = plaintext.GetWalletState(testContext(t))
	if err == nil {
		t.Fatal("plaintext gateway, TLS wallet: GetWalletState() error = nil, want a failure")
	}
	if walletconn.IsRefusal(err) {
		t.Errorf("plaintext gateway, TLS wallet: %v counted as a refusal", err)
	}
	// A plaintext gateway cannot tell this from a wallet that closed the
	// connection, so it is not counted as a certain misconfiguration.
	if walletconn.IsCertificateRejected(err) {
		t.Errorf("plaintext gateway, TLS wallet: IsCertificateRejected(%v) = true", err)
	}
	for _, want := range []string{"grpc_tls_enabled", "TARIPAY_WALLET_GRPC_TLS_CA_FILE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("plaintext gateway, TLS wallet: error %q does not contain %q", err, want)
		}
	}
	assertNoSecret(t, err.Error(), walletconn.Settings{Username: testUsername, Password: testPassword})
}

// TestDial_TLSServerName: the wallet's own create-tls-certs certificate names
// localhost, 127.0.0.1 and 0.0.0.0 only. A certificate naming only localhost, reached
// at 127.0.0.1, is accepted when the server name is set to localhost and refused
// otherwise.
func TestDial_TLSServerName(t *testing.T) {
	ca := walletconntest.NewCA(t)
	srv := walletconntest.Start(t, walletconntest.Options{Certificate: ca.Issue(t, "localhost")})
	caFile := ca.WriteFile(t)

	client := dial(t, srv.Addr, walletconn.Settings{CAFile: caFile, ServerName: "localhost"})
	if _, err := client.GetWalletState(testContext(t)); err != nil {
		t.Errorf("server name localhost: GetWalletState() error = %v", err)
	}

	for _, serverName := range []string{"127.0.0.1", ""} {
		client := dial(t, srv.Addr, walletconn.Settings{CAFile: caFile, ServerName: serverName})
		_, err := client.GetWalletState(testContext(t))
		if err == nil {
			t.Errorf("server name %q: GetWalletState() error = nil, want a certificate name mismatch", serverName)
			continue
		}
		if !strings.Contains(err.Error(), "TARIPAY_WALLET_GRPC_TLS_SERVER_NAME") {
			t.Errorf("server name %q: error %q does not name TARIPAY_WALLET_GRPC_TLS_SERVER_NAME", serverName, err)
		}
		if !walletconn.IsCertificateRejected(err) {
			t.Errorf("server name %q: IsCertificateRejected(%v) = false", serverName, err)
		}
	}
}

// TestIsCertificateRejected: only a certificate the gateway's TLS check rejected
// counts; a refusal, an outage, or a handshake cut short does not.
func TestIsCertificateRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"unknown authority", status.Error(codes.Unavailable, `connection error: desc = "transport: authentication handshake failed: tls: failed to verify certificate: x509: certificate signed by unknown authority"`), true},
		{"name mismatch", status.Error(codes.Unavailable, `connection error: desc = "transport: authentication handshake failed: tls: failed to verify certificate: x509: certificate is valid for localhost, not wallet"`), true},
		{"expired", status.Error(codes.Unavailable, `connection error: desc = "transport: authentication handshake failed: tls: failed to verify certificate: x509: certificate has expired or is not yet valid"`), true},
		{"handshake cut short", status.Error(codes.Unavailable, `connection error: desc = "transport: authentication handshake failed: EOF"`), false},
		{"connection refused", status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp 127.0.0.1:18143: connect: connection refused"`), false},
		{"another code", status.Error(codes.Internal, "authentication handshake failed: tls: failed to verify certificate"), false},
		{"refusal", status.Error(codes.Unauthenticated, "Auth failed"), false},
		{"not gRPC", errors.New("authentication handshake failed: tls: failed to verify certificate"), false},
		{"nil", nil, false},
	} {
		if got := walletconn.IsCertificateRejected(tc.err); got != tc.want {
			t.Errorf("%s: IsCertificateRejected(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

// TestDialOptions_BadCAFile: a CA file that cannot be read or holds no usable
// certificate stops the gateway before it talks to the wallet, with an error naming
// the setting and the file but not its contents.
func TestDialOptions_BadCAFile(t *testing.T) {
	ca := walletconntest.NewCA(t)
	other := walletconntest.NewCA(t)
	const keyMarker = "secret-key-material-do-not-print"
	keyPEM := "-----BEGIN PRIVATE KEY-----\n" + base64.StdEncoding.EncodeToString([]byte(keyMarker)) + "\n-----END PRIVATE KEY-----\n"
	badCert := "-----BEGIN CERTIFICATE-----\n" + base64.StdEncoding.EncodeToString([]byte("not a certificate")) + "\n-----END CERTIFICATE-----\n"

	for _, tc := range []struct {
		name, path, want string
	}{
		{"missing", filepath.Join(t.TempDir(), "absent.pem"), "read"},
		{"empty", walletconntest.WriteFile(t, "empty.pem", nil), "no certificate"},
		{"not PEM", walletconntest.WriteFile(t, "text.pem", []byte("hello "+keyMarker)), "no certificate"},
		{"private key only", walletconntest.WriteFile(t, "server.key", []byte(keyPEM)), "private key"},
		{"certificate and private key", walletconntest.WriteFile(t, "both.pem", append(append([]byte{}, ca.PEM...), keyPEM...)), "private key"},
		{"unparseable certificate", walletconntest.WriteFile(t, "bad.pem", []byte(badCert)), "certificate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := walletconn.DialOptions(walletconn.Settings{CAFile: tc.path, ServerName: "localhost"})
			if err == nil {
				t.Fatal("DialOptions() error = nil, want an error")
			}
			for _, want := range []string{"TARIPAY_WALLET_GRPC_TLS_CA_FILE", tc.path, tc.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
			if strings.Contains(err.Error(), keyMarker) || strings.Contains(err.Error(), "hello") {
				t.Errorf("error %q repeats the file's contents", err)
			}
		})
	}

	// Several CA certificates in one file are fine.
	bundle := walletconntest.WriteFile(t, "bundle.pem", append(append([]byte{}, other.PEM...), ca.PEM...))
	if _, err := walletconn.DialOptions(walletconn.Settings{CAFile: bundle, ServerName: "localhost"}); err != nil {
		t.Errorf("CA bundle: DialOptions() error = %v", err)
	}
}

// TestDialOptions_AlwaysSetTransportCredentials: go-tari-lib's walletGRPC.New uses
// exactly the options it is given, so they must always include transport
// credentials; without any, gRPC refuses to dial. A client with no settings at all
// must still work against a wallet with none.
func TestDialOptions_AlwaysSetTransportCredentials(t *testing.T) {
	srv := walletconntest.Start(t, walletconntest.Options{})
	client := dial(t, srv.Addr, walletconn.Settings{})
	if _, err := client.GetWalletState(testContext(t)); err != nil {
		t.Errorf("no settings: GetWalletState() error = %v", err)
	}
}

// TestRequiredMethods_AreWalletMethods: every name in RequiredMethods is the
// grpc_server_allow_methods name of a method of the wallet's gRPC service.
func TestRequiredMethods_AreWalletMethods(t *testing.T) {
	var names []string
	for _, m := range tari_generated.Wallet_ServiceDesc.Methods {
		names = append(names, walletconntest.AllowName(m.MethodName))
	}
	for _, s := range tari_generated.Wallet_ServiceDesc.Streams {
		names = append(names, walletconntest.AllowName(s.StreamName))
	}
	for _, m := range walletconn.RequiredMethods {
		if !slices.Contains(names, m) {
			t.Errorf("RequiredMethods lists %q, which is not a wallet gRPC method", m)
		}
	}
	for _, spending := range []string{"transfer", "coin_split", "create_burn_transaction", "send_sha_atomic_swap_transaction", "broadcast_signed_one_sided_transaction"} {
		if slices.Contains(walletconn.RequiredMethods, spending) {
			t.Errorf("RequiredMethods lists the spending method %q", spending)
		}
	}
}

// TestRequiredMethods_MatchREADME: the allowlist the README tells operators to give
// the wallet is exactly RequiredMethods.
func TestRequiredMethods_MatchREADME(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatalf("read README: %v", err)
	}
	_, block, ok := strings.Cut(string(raw), "grpc_server_allow_methods = [")
	if !ok {
		t.Fatal("README has no grpc_server_allow_methods = [ ... ] example")
	}
	block, _, _ = strings.Cut(block, "]")
	var documented []string
	for _, field := range strings.Split(block, ",") {
		if name := strings.Trim(strings.TrimSpace(field), `"`); name != "" {
			documented = append(documented, name)
		}
	}
	want := slices.Clone(walletconn.RequiredMethods)
	slices.Sort(want)
	slices.Sort(documented)
	if !slices.Equal(documented, want) {
		t.Errorf("README allowlist = %v, want RequiredMethods %v", documented, want)
	}
}

// assertNoSecret fails the test if msg holds the password or the encoded credentials.
func assertNoSecret(t *testing.T, msg string, s walletconn.Settings) {
	t.Helper()
	if s.Password == "" {
		return
	}
	header := base64.StdEncoding.EncodeToString([]byte(s.Username + ":" + s.Password))
	if strings.Contains(msg, s.Password) || strings.Contains(msg, header) {
		t.Errorf("message reveals the credentials: %q", msg)
	}
}
