// Package walletconntest runs an in-process stand-in for minotari_console_wallet's
// gRPC server, for tests. Like the wallet it can require HTTP Basic credentials,
// refuse methods missing from an allowlist, and serve TLS, answering each refusal
// with the status code and message the wallet uses. It also makes the CA and server
// certificates those TLS tests need.
//
// The wallet behaviour copied here is from tari-project/tari (v6.3.0 and the
// development branch, checked 2026-12-11):
// applications/minotari_app_grpc/src/authentication/{basic_auth.rs,
// server_interceptor.rs} for credentials (a refusal is Unauthenticated "Auth
// failed"), and applications/minotari_console_wallet/src/grpc/wallet_grpc_server.rs
// check_wallet_grpc_method_enabled for the allowlist (a refusal is
// PermissionDenied "`<Method>` method not allowed by configuration").
package walletconntest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// Options configures a Server.
type Options struct {
	// Username and Password, when Password is not empty, are the credentials every
	// call must carry, as the wallet's grpc_authentication setting.
	Username, Password string
	// Allow lists the methods served, by their grpc_server_allow_methods names
	// ("get_state"), until Server.SetAllow changes it. Nil serves every method, as
	// the wallet does by default.
	Allow []string
	// Certificate, when not nil, makes the server speak TLS with it.
	Certificate *tls.Certificate
	// Wallet answers the calls that are let through; nil means &Wallet{}.
	Wallet tari_generated.WalletServer
	// Addr is the host:port to listen on, such as a stopped Server's Addr, to
	// start a wallet again where the gateway expects it. Empty means a free port
	// on 127.0.0.1.
	Addr string
}

// Server is a running stand-in wallet gRPC server.
type Server struct {
	// Addr is the server's host:port on 127.0.0.1.
	Addr string

	opts Options
	srv  *grpc.Server

	mu       sync.Mutex
	calls    []string
	allow    []string           // as Options.Allow
	streams  map[int]openStream // each open server stream, until it ends
	streamID int
}

// openStream is a server stream the Server has admitted and not yet ended.
type openStream struct {
	name string             // its method's allowlist name, such as "stream_transaction_events"
	end  context.CancelFunc // ends it, as EndStreams does
}

// Start starts a Server on opts.Addr, or a free port on 127.0.0.1. It stops when
// the test ends.
func Start(t testing.TB, opts Options) *Server {
	t.Helper()
	if opts.Wallet == nil {
		opts.Wallet = &Wallet{}
	}
	s := &Server{opts: opts, allow: opts.Allow, streams: map[int]openStream{}}

	serverOpts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if err := s.admit(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			return handler(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := s.admit(ss.Context(), info.FullMethod); err != nil {
				return err
			}
			ctx, untrack := s.trackStream(ss.Context(), info.FullMethod)
			defer untrack()
			return handler(srv, &endableStream{ServerStream: ss, ctx: ctx})
		}),
	}
	if opts.Certificate != nil {
		serverOpts = append(serverOpts, grpc.Creds(credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{*opts.Certificate},
			MinVersion:   tls.VersionTLS12,
		})))
	}
	s.srv = grpc.NewServer(serverOpts...)
	tari_generated.RegisterWalletServer(s.srv, opts.Wallet)

	addr := opts.Addr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("walletconntest: listen: %v", err)
	}
	s.Addr = lis.Addr().String()
	go func() { _ = s.srv.Serve(lis) }()
	t.Cleanup(s.Stop)
	return s
}

// Stop stops the server at once, closing its connections, as a wallet that shuts
// down does. Start with Options.Addr set to s.Addr starts a wallet there again.
func (s *Server) Stop() {
	s.srv.Stop()
}

// SetAllow changes the methods the server serves from now on, as the wallet's
// grpc_server_allow_methods setting does when the wallet restarts with a new list
// (see Options.Allow). Like the wallet, the server checks a call when it starts, so
// a stream already open is not affected: a restarted wallet has dropped those,
// which EndStreams does.
func (s *Server) SetAllow(allow []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.allow = allow
}

// EndStreams ends every server stream open now, such as the transaction event
// stream, cleanly, and returns the allowlist names of the streams it ended, in
// order; the client then opens them again.
//
// A stream is open here only once the server has admitted it, a moment after the
// client started opening it, so a stream the client is still opening is not ended.
// A test that must end a stream, such as one the client has just said it is
// opening, calls EndStreams until the stream's name is among those returned.
func (s *Server) EndStreams() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ended []string
	for id, stream := range s.streams {
		stream.end()
		delete(s.streams, id)
		ended = append(ended, stream.name)
	}
	slices.Sort(ended)
	return ended
}

// trackStream returns the context the handler of an open stream of fullMethod runs
// with, which EndStreams cancels, and the function that stops tracking it when it
// ends.
func (s *Server) trackStream(parent context.Context, fullMethod string) (context.Context, func()) {
	ctx, end := context.WithCancel(parent)
	s.mu.Lock()
	id := s.streamID
	s.streamID++
	s.streams[id] = openStream{name: AllowName(rpcName(fullMethod)), end: end}
	s.mu.Unlock()
	return ctx, func() {
		s.mu.Lock()
		delete(s.streams, id)
		s.mu.Unlock()
		end()
	}
}

// endableStream is a server stream whose handler sees ctx, which EndStreams can
// cancel, as its context.
type endableStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *endableStream) Context() context.Context { return s.ctx }

// Calls returns the allowlist names of the calls that reached the server, in
// order, whether they were let through or not.
func (s *Server) Calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

// admit checks a call's credentials and then its method, in the wallet's order:
// the authentication interceptor runs before the method handler's allowlist check.
func (s *Server) admit(ctx context.Context, fullMethod string) error {
	rpc := rpcName(fullMethod)
	name := AllowName(rpc)
	s.mu.Lock()
	s.calls = append(s.calls, name)
	allow := s.allow
	s.mu.Unlock()

	if s.opts.Password != "" && !s.validCredentials(ctx) {
		return status.Error(codes.Unauthenticated, "Auth failed")
	}
	if allow != nil && !contains(allow, name) {
		return status.Errorf(codes.PermissionDenied, "`%s` method not allowed by configuration", rpc)
	}
	return nil
}

// validCredentials parses the authorization metadata the way the wallet's
// BasicAuthCredentials::parse_header does: a scheme, one space, then standard
// padded base64 of username:password, split at the first colon.
func (s *Server) validCredentials(ctx context.Context) bool {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	if len(values) != 1 {
		return false
	}
	scheme, encoded, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "basic") {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return false
	}
	username, password, ok := strings.Cut(string(decoded), ":")
	return ok && username == s.opts.Username && password == s.opts.Password
}

// rpcName is the method name at the end of a full gRPC method name:
// "/tari.rpc.Wallet/GetState" becomes "GetState".
func rpcName(fullMethod string) string {
	return fullMethod[strings.LastIndex(fullMethod, "/")+1:]
}

// AllowName is the wallet's grpc_server_allow_methods name for a gRPC method name:
// "GetPaymentIdAddress" becomes "get_payment_id_address". It is the conversion the
// wallet's own test wallet_proto_all_methods_covered_by_wallet_grpc_method uses.
func AllowName(rpc string) string {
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

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// Wallet answers every wallet call the gateway makes, with fixed values.
type Wallet struct {
	tari_generated.UnimplementedWalletServer

	// OneSidedAddress is the one-sided base58 address GetCompleteAddress and
	// GetPaymentIdAddress return.
	OneSidedAddress string
	// ScannedHeight is the height GetState reports.
	ScannedHeight uint64
	// Events are sent, in order, on every StreamTransactionEvents call, which then
	// stays open until the caller goes away.
	Events []*tari_generated.TransactionEventResponse
}

func (w *Wallet) GetCompleteAddress(context.Context, *tari_generated.Empty) (*tari_generated.GetCompleteAddressResponse, error) {
	return &tari_generated.GetCompleteAddressResponse{OneSidedAddressBase58: w.OneSidedAddress}, nil
}

func (w *Wallet) GetPaymentIdAddress(context.Context, *tari_generated.GetPaymentIdAddressRequest) (*tari_generated.GetCompleteAddressResponse, error) {
	return &tari_generated.GetCompleteAddressResponse{OneSidedAddressBase58: w.OneSidedAddress}, nil
}

func (w *Wallet) GetCompletedTransactions(*tari_generated.GetCompletedTransactionsRequest, grpc.ServerStreamingServer[tari_generated.GetCompletedTransactionsResponse]) error {
	return nil
}

func (w *Wallet) GetState(context.Context, *tari_generated.GetStateRequest) (*tari_generated.GetStateResponse, error) {
	return &tari_generated.GetStateResponse{
		ScannedHeight: w.ScannedHeight,
		Network:       &tari_generated.NetworkStatusResponse{Status: tari_generated.ConnectivityStatus_Online},
	}, nil
}

func (w *Wallet) CheckConnectivity(context.Context, *tari_generated.GetConnectivityRequest) (*tari_generated.CheckConnectivityResponse, error) {
	return &tari_generated.CheckConnectivityResponse{Status: tari_generated.CheckConnectivityResponse_Online}, nil
}

func (w *Wallet) Identify(context.Context, *tari_generated.GetIdentityRequest) (*tari_generated.GetIdentityResponse, error) {
	return &tari_generated.GetIdentityResponse{}, nil
}

func (w *Wallet) GetBalance(context.Context, *tari_generated.GetBalanceRequest) (*tari_generated.GetBalanceResponse, error) {
	return &tari_generated.GetBalanceResponse{}, nil
}

func (w *Wallet) StreamTransactionEvents(_ *tari_generated.TransactionEventRequest, stream grpc.ServerStreamingServer[tari_generated.TransactionEventResponse]) error {
	for _, event := range w.Events {
		if err := stream.Send(event); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// CA is a certificate authority for TLS tests.
type CA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	// PEM is the CA certificate, PEM-encoded, as in the wallet's wallet_ca.pem.
	PEM []byte
}

// NewCA makes a new self-signed CA.
func NewCA(t testing.TB) *CA {
	t.Helper()
	key := newKey(t)
	template := &x509.Certificate{
		SerialNumber:          serial(t),
		Subject:               pkix.Name{CommonName: "walletconntest CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("walletconntest: create CA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("walletconntest: parse CA certificate: %v", err)
	}
	return &CA{cert: cert, key: key, PEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// Issue makes a server certificate signed by ca that names hosts: each is an IP
// address subject alternative name if it parses as one, a DNS name otherwise, as
// the wallet's create-tls-certs does.
func (ca *CA) Issue(t testing.TB, hosts ...string) *tls.Certificate {
	t.Helper()
	key := newKey(t)
	template := &x509.Certificate{
		SerialNumber: serial(t),
		Subject:      pkix.Name{CommonName: "walletconntest wallet"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			template.IPAddresses = append(template.IPAddresses, ip)
		} else {
			template.DNSNames = append(template.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("walletconntest: create server certificate: %v", err)
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// WriteFile writes the CA certificate to a new file in a temporary directory and
// returns its path.
func (ca *CA) WriteFile(t testing.TB) string {
	t.Helper()
	return WriteFile(t, "wallet_ca.pem", ca.PEM)
}

// WriteFile writes contents to name in a new temporary directory and returns the
// file's path.
func WriteFile(t testing.TB, name string, contents []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, contents, 0o600); err != nil {
		t.Fatalf("walletconntest: write %s: %v", name, err)
	}
	return path
}

func newKey(t testing.TB) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("walletconntest: generate key: %v", err)
	}
	return key
}

func serial(t testing.TB) *big.Int {
	t.Helper()
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatalf("walletconntest: serial number: %v", err)
	}
	return n
}
