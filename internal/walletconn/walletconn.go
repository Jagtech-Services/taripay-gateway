// Package walletconn builds the gRPC dial options the gateway connects to the
// layer-1 wallet (minotari_console_wallet) with: plaintext or TLS, HTTP Basic
// credentials on every call when configured, and errors that tell the operator what
// to fix when the wallet refuses the gateway.
//
// It only configures the connection. Every wallet call still goes through
// go-tari-lib's walletGRPC package, whose New uses exactly the dial options it is
// given (and insecure transport credentials only when given none), which is why
// DialOptions always includes transport credentials.
//
// The wallet behaviour this package relies on is from tari-project/tari, checked at
// release v6.3.0 and on the development branch (commit 21e28a8) on 2026-12-11:
//   - Credentials: grpc_authentication = { username, password } in the wallet's
//     config. Each call must carry "authorization: Basic base64(username:password)"
//     metadata; the wallet answers a call without valid credentials with
//     Unauthenticated "Auth failed"
//     (applications/minotari_app_grpc/src/authentication/{basic_auth.rs,
//     server_interceptor.rs}).
//   - TLS: grpc_tls_enabled = true makes the wallet serve TLS with server.pem and
//     server.key from its config directory, which its create-tls-certs command
//     writes along with wallet_ca.pem, the CA certificate to give clients. That
//     certificate names localhost, 127.0.0.1 and 0.0.0.0 only
//     (applications/minotari_app_grpc/src/tls/{certs.rs,identity.rs}).
//   - Allowlist: grpc_server_allow_methods lists the methods the wallet serves; it
//     answers any other with PermissionDenied "`<Method>` method not allowed by
//     configuration" (applications/minotari_console_wallet/src/grpc/
//     wallet_grpc_server.rs, check_wallet_grpc_method_enabled; the names are in
//     base_layer/wallet/src/grpc_method.rs).
package walletconn

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// RequiredMethods is every wallet gRPC method the gateway calls, by its name in the
// wallet's grpc_server_allow_methods setting: the minimal allowlist for a wallet
// that serves only the gateway. None of them can spend. The go-tari-lib
// walletGRPC.Client calls that use each one:
//
//	get_complete_address        GetAddresses (startup network check, admin dashboard)
//	get_payment_id_address      GetPaymentIdAddress (each new invoice's address)
//	get_completed_transactions  GetCompletedTransactionsByPaymentID (payment lookups)
//	get_state                   GetWalletState (chain height, expiry gate)
//	check_connectivity          GetWalletConnectivity (GET /health)
//	identify                    Identify (admin dashboard)
//	get_balance                 GetBalances (admin dashboard)
//	stream_transaction_events   StreamTransactionEvents (live payment events)
//
// Keep it in step with cmd/gateway's startup check and the README, which tests
// compare against it.
var RequiredMethods = []string{
	"get_complete_address",
	"get_payment_id_address",
	"get_completed_transactions",
	"get_state",
	"check_connectivity",
	"identify",
	"get_balance",
	"stream_transaction_events",
}

// Settings are the wallet connection settings, as config.Load resolved and checked
// them.
type Settings struct {
	// Username and Password are sent on every call when Username is not empty.
	Username, Password string
	// CAFile, when not empty, turns TLS on: a PEM file of the CA certificates the
	// wallet's certificate must chain to. Only these are trusted, not the system's
	// CA store.
	CAFile string
	// ServerName is the name the wallet's certificate must carry. Empty means the
	// host in the dial address, as gRPC does.
	ServerName string
}

// The settings the messages below tell the operator to check, each as "environment
// variable (config file key)". TestSettingNames_AreTheGatewaySettings checks that
// both halves of each set the gateway setting it is named for.
const (
	usernameSetting   = "TARIPAY_WALLET_GRPC_USERNAME (wallet_grpc_username)"
	passwordSetting   = "TARIPAY_WALLET_GRPC_PASSWORD (wallet_grpc_password)"
	caFileSetting     = "TARIPAY_WALLET_GRPC_TLS_CA_FILE (wallet_grpc_tls_ca_file)"
	serverNameSetting = "TARIPAY_WALLET_GRPC_TLS_SERVER_NAME (wallet_grpc_tls_server_name)"
)

// DialOptions returns the options to pass to walletGRPC.New. They always include
// transport credentials: TLS with s.CAFile's certificates as the only roots,
// s.ServerName and at least TLS 1.2 when s.CAFile is set, plaintext otherwise. With
// s.Username set they add the credentials to every call, the event stream
// included. They also explain refusals (see Error).
//
// The error, returned when s.CAFile cannot be read or holds no usable certificate,
// names the setting and the file but never the file's contents. The caller must
// stop: nothing has talked to the wallet yet.
func DialOptions(s Settings) ([]grpc.DialOption, error) {
	transport := insecure.NewCredentials()
	if s.CAFile != "" {
		roots, err := loadCAFile(s.CAFile)
		if err != nil {
			return nil, err
		}
		transport = credentials.NewTLS(&tls.Config{
			RootCAs:    roots,
			ServerName: s.ServerName,
			MinVersion: tls.VersionTLS12,
		})
	}

	x := explainer{credentials: s.Username != "", tls: s.CAFile != "", serverName: s.ServerName}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(transport),
		grpc.WithChainUnaryInterceptor(x.unary),
		grpc.WithChainStreamInterceptor(x.stream),
	}
	if s.Username != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(newBasicAuth(s.Username, s.Password)))
	}
	return opts, nil
}

// loadCAFile reads a PEM file of CA certificates into a pool. A private key in the
// file is refused: the gateway needs only the wallet's CA certificate, and a key
// there means the wrong file (such as the wallet's server.key) was copied.
func loadCAFile(path string) (*x509.CertPool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("wallet gRPC TLS: %s: cannot read it: %w", caFileSetting, err)
	}
	pool := x509.NewCertPool()
	certs := 0
	for rest := raw; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		switch {
		case strings.Contains(block.Type, "PRIVATE KEY"):
			return nil, fmt.Errorf("wallet gRPC TLS: %s %q holds a private key: give the gateway only the wallet's CA certificate (wallet_ca.pem), never a private key such as the wallet's server.key", caFileSetting, path)
		case block.Type == "CERTIFICATE":
			cert, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, fmt.Errorf("wallet gRPC TLS: %s %q holds a CERTIFICATE block that is not a valid certificate: %v", caFileSetting, path, err)
			}
			pool.AddCert(cert)
			certs++
		}
	}
	if certs == 0 {
		return nil, fmt.Errorf("wallet gRPC TLS: %s %q holds no certificate (a PEM \"BEGIN CERTIFICATE\" block): it must be the wallet's CA certificate, the wallet_ca.pem its create-tls-certs command writes", caFileSetting, path)
	}
	return pool, nil
}

// basicAuth adds the wallet's HTTP Basic credentials to every call. It never prints
// them: String, GoString and Format are redacted (Format for every fmt verb, since
// with only String and GoString a verb such as %d prints the fields), and nothing
// here logs.
type basicAuth struct {
	header string
}

func newBasicAuth(username, password string) basicAuth {
	return basicAuth{header: "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))}
}

// GetRequestMetadata implements credentials.PerRPCCredentials.
func (b basicAuth) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": b.header}, nil
}

// RequireTransportSecurity implements credentials.PerRPCCredentials. It is false
// because the usual setup is a wallet on the gateway's own host, on loopback,
// without TLS; config.Config.Warnings warns when credentials would cross a network
// in clear.
func (basicAuth) RequireTransportSecurity() bool { return false }

const redactedBasicAuth = "walletconn.basicAuth{<redacted>}"

func (basicAuth) String() string   { return redactedBasicAuth }
func (basicAuth) GoString() string { return redactedBasicAuth }

// Format implements fmt.Formatter: every verb prints the redacted form.
func (basicAuth) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redactedBasicAuth) }

// Error is a wallet gRPC error the gateway explains to the operator: a refusal of
// its credentials (Code Unauthenticated), of a method missing from the wallet's
// grpc_server_allow_methods (Code PermissionDenied), or a TLS mismatch (Code
// Unavailable: a failed handshake, or a plaintext gateway talking to a wallet that
// serves TLS). Error() says what to fix, followed by the original error,
// which it wraps, so status.Code still reports the original code.
type Error struct {
	// Code is the wallet's gRPC status code.
	Code codes.Code
	// Method is the refused call's name in grpc_server_allow_methods, such as
	// "get_state".
	Method string

	msg string
	err error
}

func (e *Error) Error() string { return fmt.Sprintf("%s (%v)", e.msg, e.err) }

func (e *Error) Unwrap() error { return e.err }

// IsRefusal reports whether err is the wallet refusing the gateway's credentials or
// a method: a configuration error to fix, not an outage to wait out.
func IsRefusal(err error) bool {
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied:
		return true
	}
	return false
}

// IsCertificateRejected reports whether err is the gateway rejecting the wallet's
// TLS certificate: one that does not chain to the CA file, does not carry the
// server name, or is outside its validity period. Like a refusal, that is a
// configuration error to fix, not an outage to wait out: the wallet presents the
// same certificate on every attempt.
//
// gRPC reports it as Unavailable, as it does an outage, so it is recognised by its
// message: grpc-go's "authentication handshake failed" (internal/transport/
// http2_client.go) around crypto/tls's "tls: failed to verify certificate"
// (CertificateVerificationError, which also covers the name check). A handshake
// that fails for another reason, such as the connection closing part way, is not
// counted: that can be a wallet restarting.
func IsCertificateRejected(err error) bool {
	if status.Code(err) != codes.Unavailable {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "authentication handshake failed") && strings.Contains(msg, "tls: failed to verify certificate")
}

// explainer turns refusals into Errors, on every call made with the dial options.
type explainer struct {
	credentials bool
	tls         bool
	serverName  string
}

func (x explainer) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return x.explain(invoker(ctx, method, req, reply, cc, opts...), method)
}

func (x explainer) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	cs, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		return nil, x.explain(err, method)
	}
	return &explainedStream{ClientStream: cs, x: x, method: method}, nil
}

// explainedStream explains the errors a stream's messages bring: on a server
// stream, a refusal arrives on the first RecvMsg, not when the stream opens.
type explainedStream struct {
	grpc.ClientStream
	x      explainer
	method string
}

// RecvMsg explains a refusal; io.EOF and every other error pass through unchanged.
func (s *explainedStream) RecvMsg(m any) error {
	return s.x.explain(s.ClientStream.RecvMsg(m), s.method)
}

// explain returns err as an *Error when it is a refusal or a failed TLS handshake,
// and unchanged otherwise (nil, io.EOF, an outage).
func (x explainer) explain(err error, fullMethod string) error {
	if err == nil {
		return nil
	}
	var explained *Error
	if errors.As(err, &explained) {
		return err
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	rpc := fullMethod[strings.LastIndex(fullMethod, "/")+1:]
	method := allowName(rpc)

	var msg string
	switch st.Code() {
	case codes.Unauthenticated:
		if x.credentials {
			msg = fmt.Sprintf("the wallet refused the gateway's gRPC credentials on %s: check that %s and %s match the username and password of the wallet's grpc_authentication setting",
				rpc, usernameSetting, passwordSetting)
		} else {
			msg = fmt.Sprintf("the wallet refused the gateway's gRPC credentials on %s: the wallet requires a username and password (its grpc_authentication setting) and the gateway sent none; set %s and %s to them",
				rpc, usernameSetting, passwordSetting)
		}
	case codes.PermissionDenied:
		msg = fmt.Sprintf("the wallet refused the gRPC method %s because its grpc_server_allow_methods setting does not list it: add %q to grpc_server_allow_methods in the wallet's config file and restart the wallet",
			rpc, method)
	case codes.Unavailable:
		// gRPC reports a TLS mismatch as a connection failure; these are the
		// messages grpc-go's transport gives it (internal/transport/http2_client.go).
		switch {
		case x.tls && strings.Contains(st.Message(), "authentication handshake failed"):
			name := fmt.Sprintf("%q", x.serverName)
			if x.serverName == "" {
				name = "the host in the wallet gRPC address"
			}
			msg = fmt.Sprintf("could not set up TLS with the wallet: check that the wallet has grpc_tls_enabled = true, that %s holds the CA certificate that issued the wallet's certificate (wallet_ca.pem, from the wallet's create-tls-certs command), and that the wallet's certificate names %s, the name %s sets. A certificate from create-tls-certs names only localhost, 127.0.0.1 and 0.0.0.0, so a wallet reached by any other name needs the server name set to localhost",
				caFileSetting, name, serverNameSetting)
		case !x.tls && strings.Contains(st.Message(), "error reading server preface"):
			msg = fmt.Sprintf("the wallet closed the connection without answering in gRPC; if the wallet has grpc_tls_enabled = true, the gateway must use TLS too: set %s to the wallet's CA certificate (wallet_ca.pem)",
				caFileSetting)
		default:
			return err
		}
	default:
		return err
	}
	return &Error{Code: st.Code(), Method: method, msg: msg, err: err}
}

// allowName is the wallet's grpc_server_allow_methods name for a gRPC method name:
// "GetPaymentIdAddress" becomes "get_payment_id_address", by the conversion the
// wallet's own test wallet_proto_all_methods_covered_by_wallet_grpc_method uses
// (an underscore before every capital but the first, then lower case).
func allowName(rpc string) string {
	var b strings.Builder
	for i, r := range rpc {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			r += 'a' - 'A'
		}
		b.WriteRune(r)
	}
	return b.String()
}
