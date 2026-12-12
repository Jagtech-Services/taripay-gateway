// Command gateway is TariPay Gateway's HTTP bootstrap: invoice creation, wallet
// address resolution, Postgres persistence (Phase 1a), plus Phase 1b's event-watcher/
// webhook delivery loop and HTMX admin UI, all wired up here.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/grpclog"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/admin"
	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/httpauth"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/logline"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// version is this binary's version stamp — the task brief part 4 (I13/I27)
// version-stamp fix. Overridden at build time via
// `-ldflags "-X main.version=<value>"` (see docker/gateway/Dockerfile's
// `go build` invocation); left as "dev" for local/unstamped builds (e.g. `go run`,
// `go test`, or a manual `go build` with no ldflags override). Printed at startup
// and exposed via GET /health's response body below.
var version = "dev"

// eventWatcherInitialBackoff/eventWatcherMaxBackoff bound the restart-with-backoff
// loop around Watcher.Run below: on a stream error, wait, then retry, doubling the
// wait each time up to the cap. 30s is a PLACEHOLDER, UNCONFIRMED max — a
// reasonable-sounding guess, not project-owner-approved.
const (
	eventWatcherInitialBackoff = 1 * time.Second
	eventWatcherMaxBackoff     = 30 * time.Second
)

// ttlSweepTickerInterval is how often runTTLSweepLoop runs the expiry sweep. 60s is
// a PLACEHOLDER, UNCONFIRMED value, not a project-owner-approved one:
// an invoice past its deadline is closed within roughly one interval. A payment
// event arriving inside that window is handled by eventwatcher's applyTransaction,
// which applies the same deadline itself.
const ttlSweepTickerInterval = 60 * time.Second

// maxInvoiceBodyBytes caps POST /invoice's request body via http.MaxBytesReader
// (task brief part 2, security-boundaries persona I5): this is an unauthenticated,
// all-interfaces listener, so an unbounded request body is a trivial memory-
// exhaustion vector. 64 KiB is a PLACEHOLDER, UNCONFIRMED value — same
// "reasonable-sounding guess, not project-owner-approved" caveat as
// eventWatcherMaxBackoff above: a createInvoiceRequest
// body is two small string/int fields and will never legitimately approach this
// size, so 64 KiB leaves generous headroom while still bounding the worst case.
const maxInvoiceBodyBytes = 64 * 1024

// httpServer{Read,ReadHeader,Write,Idle}Timeout bound how long the unauthenticated
// http.Server below will wait on a slow/stalled client at each stage of a request
// (task brief part 2, security-boundaries persona I5) — an unbounded default
// timeout on an all-interfaces listener is a slow-client resource-exhaustion
// vector (a client that opens a connection and trickles bytes, or never sends a
// body, ties up a server goroutine indefinitely). All four are PLACEHOLDER,
// UNCONFIRMED values, same caveat as maxInvoiceBodyBytes above — "reasonable
// defaults for a small JSON API", not load-tested or project-owner-approved.
const (
	httpServerReadHeaderTimeout = 10 * time.Second
	httpServerReadTimeout       = 30 * time.Second
	httpServerWriteTimeout      = 30 * time.Second
	httpServerIdleTimeout       = 60 * time.Second
)

// confirmationCheckInterval is how often the gateway re-checks layer-1 payments
// that are waiting to reach the confirmation depth (eventwatcher.Watcher.ConfirmDue).
// The wallet sends no event when a payment merely gets deeper, so a payment is
// confirmed within roughly one interval of reaching the depth. 30s is a
// PLACEHOLDER, UNCONFIRMED value: short against Tari's two-minute target block
// time, and one wallet call per waiting payment per pass.
const confirmationCheckInterval = 30 * time.Second

// reconcileInterval is how often every open layer-1 invoice is looked up in the
// wallet (eventwatcher.Watcher.Reconcile), whatever the live event stream says.
// It bounds how long a payment whose event was missed goes unnoticed, and the
// expiry sweep only expires a layer-1 invoice after such a pass has completed
// past its deadline. Two minutes is a PLACEHOLDER, UNCONFIRMED value: one wallet
// call per open invoice per pass, at roughly Tari's target block time.
const reconcileInterval = 2 * time.Minute

// closedLookbackInterval and closedLookbackWindow drive the look-back over
// recently closed layer-1 invoices (eventwatcher.Watcher.ReconcileClosed), which
// catches late payments and overpayments the live event stream missed: every
// closedLookbackInterval, and whenever the stream reconnects, every invoice that
// closed, or whose expiry passed, within closedLookbackWindow is looked up again
// (an invoice held open by the expiry gate can close long after its expiry). 30 minutes and 24 hours
// are PLACEHOLDER, UNCONFIRMED values: one wallet call per invoice closed in the
// last day, per pass.
const (
	closedLookbackInterval = 30 * time.Minute
	closedLookbackWindow   = 24 * time.Hour
)

// eventWatcherHealthyRun is how long the live event stream must stay open for the
// reconnect backoff to start again from eventWatcherInitialBackoff, so one long
// outage does not slow every later reconnect. It is also how long a stream that
// had been failing must stay open to be logged as succeeding again
// (runEventWatcherWithBackoff), so the log calls the stream recovered exactly when
// the backoff does. One minute is a PLACEHOLDER, UNCONFIRMED value: long enough
// that a wallet which accepts the stream and drops it at once is not counted as
// back, short against the two-minute wallet check that covers the gap.
const eventWatcherHealthyRun = time.Minute

// walletRPCTimeout bounds every unary wallet gRPC call this gateway makes (address
// resolution on POST /invoice, Reconcile's per-invoice history lookup, the admin
// dashboard's identity/balance reads). Before this, those calls went through
// go-tari-lib's deprecated package-level functions, which hardcode
// context.Background(): a hung wallet stalled invoice creation and blocked the
// event watcher from ever starting. The live event stream is NOT bounded by this —
// it is long-lived by design and is cancelled by the shutdown context instead.
//
// 15s is a PLACEHOLDER, UNCONFIRMED value — same "reasonable-sounding guess, not
// project-owner-approved" caveat as this file's other tunables.
const walletRPCTimeout = 15 * time.Second

// parseFlags registers this binary's CLI flags on fs and parses args against them,
// returning the resulting config.Flags (ready to pass straight into config.Load) and
// whether -version was passed. Extracted out of main() specifically so
// main_test.go's TestParseFlags_* tests can exercise flag registration/parsing
// directly (e.g. confirming -postgres-dsn/-webhook-hmac-secret are rejected as
// unknown flags — see this function's PostgresDSN/WebhookHMACSecret comment below)
// without needing a subprocess harness around the real os.Args/flag.CommandLine.
//
// -postgres-dsn and -webhook-hmac-secret are deliberately NOT registered here (I3
// security-boundaries fix, task brief part 3): a CLI flag's value lands in
// /proc/<pid>/cmdline, `ps`, and shell history, which is a real exposure for these
// two genuinely secret values. Both remain settable via env var
// (TARIPAY_POSTGRES_DSN / TARIPAY_WEBHOOK_HMAC_SECRET) or the TOML config file, per
// config.Load's existing flag > env > file > default precedence — only the flag
// layer is removed for these two fields specifically; config.Flags.PostgresDSN/
// config.Flags.WebhookHMACSecret themselves are untouched (see that struct's doc
// comment), so the returned config.Flags below simply never populates them (left at
// their zero value ""), letting config.Load fall through to env/file for both.
// -admin-auth-token is still registered (an earlier, documented decision); the env
// var is the safer way to set it, for the same process-list reason. The wallet gRPC
// password has no flag either (TARIPAY_WALLET_GRPC_PASSWORD or the config file
// only), while its username, which is not secret, has -wallet-grpc-username.
//
// -confirmation-depth and -invoice-ttl-minutes fill config.Flags' pointer fields
// only when they were actually given (fs.Visit), so an absent flag falls through to
// the env var, config file and default rather than overriding them with 0.
func parseFlags(fs *flag.FlagSet, args []string) (flags config.Flags, printVersion bool, err error) {
	configFile := fs.String("config", "", "Path to a TOML config file (env: TARIPAY_CONFIG_FILE)")
	network := fs.String("network", "", "Tari network the wallets must be on: "+strings.Join(config.Networks, ", ")+" (env: TARIPAY_NETWORK; default: "+config.DefaultNetwork+")")
	walletGRPCAddr := fs.String("wallet-grpc-addr", "", "minotari_console_wallet gRPC address (env: TARIPAY_WALLET_GRPC_ADDR; default: "+config.DefaultWalletGRPCAddress+")")
	walletGRPCUsername := fs.String("wallet-grpc-username", "", "Username of the wallet's grpc_authentication setting; the password is TARIPAY_WALLET_GRPC_PASSWORD, which has no flag (env: TARIPAY_WALLET_GRPC_USERNAME; no default, no credentials are sent if unset)")
	walletGRPCTLSCAFile := fs.String("wallet-grpc-tls-ca-file", "", "PEM file of the CA certificate(s) the wallet's TLS certificate must chain to, such as the wallet's wallet_ca.pem; setting it turns TLS on (env: TARIPAY_WALLET_GRPC_TLS_CA_FILE; no default, plaintext if unset)")
	walletGRPCTLSServerName := fs.String("wallet-grpc-tls-server-name", "", "Name the wallet's TLS certificate must carry; localhost for a certificate from the wallet's create-tls-certs reached by another name (env: TARIPAY_WALLET_GRPC_TLS_SERVER_NAME; default: the host in the wallet gRPC address)")
	httpAddr := fs.String("http-addr", "", "HTTP listen address (env: TARIPAY_HTTP_LISTEN_ADDR; default: "+config.DefaultHTTPListenAddr+")")
	confirmationDepth := fs.Int("confirmation-depth", 0, fmt.Sprintf("Confirmations a layer-1 payment needs, at least 1 (env: TARIPAY_CONFIRMATION_DEPTH; default: %d)", config.DefaultConfirmationDepth))
	invoiceTTLMinutes := fs.Int("invoice-ttl-minutes", 0, fmt.Sprintf("Minutes a new invoice can be paid for, at least 1 (env: TARIPAY_INVOICE_TTL_MINUTES; default: %d)", config.DefaultInvoiceTTLMinutes))
	webhookCallbackURL := fs.String("webhook-callback-url", "", "Merchant webhook callback URL (env: TARIPAY_WEBHOOK_CALLBACK_URL; no default, webhook delivery disabled if unset)")
	adminAuthToken := fs.String("admin-auth-token", "", "Shared bearer token required on all /admin* routes; prefer the env var, a flag's value is visible in the process list (env: TARIPAY_ADMIN_AUTH_TOKEN; no default, admin routes are NOT registered at all if unset)")
	ootleWalletdURL := fs.String("ootle-walletd-url", "", "tari_ootle_walletd JSON-RPC address for Ootle (layer 2) invoices (env: TARIPAY_OOTLE_WALLETD_URL; no default, Ootle invoices are disabled if unset)")
	pv := fs.Bool("version", false, "Print the gateway version and exit")

	if err := fs.Parse(args); err != nil {
		return config.Flags{}, false, err
	}

	flags = config.Flags{
		ConfigFile:              *configFile,
		Network:                 *network,
		WalletGRPCAddress:       *walletGRPCAddr,
		WalletGRPCUsername:      *walletGRPCUsername,
		WalletGRPCTLSCAFile:     *walletGRPCTLSCAFile,
		WalletGRPCTLSServerName: *walletGRPCTLSServerName,
		HTTPListenAddr:          *httpAddr,
		WebhookCallbackURL:      *webhookCallbackURL,
		AdminAuthToken:          *adminAuthToken,
		OotleWalletdURL:         *ootleWalletdURL,
		// PostgresDSN/WebhookHMACSecret: intentionally left unset (see this
		// function's doc comment above) — config.Load still resolves both
		// from env var/config file.
	}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "confirmation-depth":
			flags.ConfirmationDepth = confirmationDepth
		case "invoice-ttl-minutes":
			flags.InvoiceTTLMinutes = invoiceTTLMinutes
		}
	})
	return flags, *pv, nil
}

// setUpLogging makes every log entry the gateway writes one physical line on
// stderr. It installs one logline.Writer around stderr as the output of both
// loggers in the process: the standard logger, which every log line in this code
// and the HTTP server's own errors (newHTTPServer) go through, and gRPC's logger
// (grpcLogger), which gRPC would otherwise build around os.Stderr itself. A log
// shipper such as journald or Docker's json-file driver takes each physical line
// as an entry, so an entry with line breaks inside it (pgx's connection error, a
// recovered handler panic's stack trace, gRPC's resolver state at info level)
// would otherwise be split, its later lines without the timestamp and prefix it
// starts with. main calls this before anything is logged and before any gRPC use,
// as grpclog.SetLoggerV2 requires.
func setUpLogging(stderr io.Writer) {
	w := logline.NewWriter(stderr)
	log.SetOutput(w)
	if l, ok := grpcLogger(w, os.Getenv); ok {
		grpclog.SetLoggerV2(l)
	}
}

// grpcLogger returns the logger gRPC should use in place of the one it builds for
// itself, which writes straight to os.Stderr. It has the same settings, read from
// the same environment variables in the same way (grpc-go v1.86.0,
// grpclog/loggerv2.go newLoggerV2), and writes the severities they enable to out
// and the rest nowhere:
//   - GRPC_GO_LOG_SEVERITY_LEVEL: unset, empty, ERROR or error logs errors only;
//     WARNING or warning adds warnings; INFO or info adds information too; any
//     other value logs nothing (gRPC compares exactly, so "Info" is not info).
//   - GRPC_GO_LOG_VERBOSITY_LEVEL: an integer, otherwise 0.
//
// At info, gRPC logs a channel's resolver state and load-balancer config as
// indented JSON over many lines, which out (a logline.Writer) keeps as one entry.
//
// With GRPC_GO_LOG_FORMATTER=json (in any case) ok is false, and gRPC's own logger
// should stay: grpclog has no public way to build a logger that formats JSON, and
// that logger's entries are one line each already, because encoding/json escapes
// the line breaks in a message.
func grpcLogger(out io.Writer, getenv func(string) string) (l grpclog.LoggerV2, ok bool) {
	if strings.EqualFold(getenv("GRPC_GO_LOG_FORMATTER"), "json") {
		return nil, false
	}
	infoW, warningW, errorW := io.Discard, io.Discard, io.Discard
	switch getenv("GRPC_GO_LOG_SEVERITY_LEVEL") {
	case "", "ERROR", "error":
		errorW = out
	case "WARNING", "warning":
		warningW = out
	case "INFO", "info":
		infoW = out
	}
	var verbosity int
	if v, err := strconv.Atoi(getenv("GRPC_GO_LOG_VERBOSITY_LEVEL")); err == nil {
		verbosity = v
	}
	return grpclog.NewLoggerV2WithVerbosity(infoW, warningW, errorW, verbosity), true
}

func main() {
	setUpLogging(os.Stderr)

	// The flag package would print a parse error, and the whole usage text after
	// it (two lines for each flag), straight to stderr: each line its own entry to
	// a log shipper, none with a timestamp or a "gateway: ..." prefix, on every
	// restart of a container with a mistyped flag in its command. So it prints
	// nothing here: a parse error is logged as one entry, and the usage is printed
	// only when it is asked for with -h or -help.
	fs := flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	flags, printVersion, err := parseFlags(fs, os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fs.SetOutput(os.Stderr)
		fs.Usage()
		return
	}
	if err != nil {
		log.Printf("gateway: %v; run with -h to list the flags", err)
		os.Exit(2) // as flag.ExitOnError did: the usual exit status for a usage error
	}

	if printVersion {
		fmt.Println(version)
		return
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Misspelled variables first, so they are reported even when the setting they
	// were meant to provide is required and config.Load fails without it.
	for _, name := range config.UnknownEnvVars(os.Environ()) {
		log.Printf("gateway: WARNING: environment variable %s is not a setting this gateway recognises and is ignored; check its spelling", name)
	}

	cfg, err := config.Load(flags)
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}

	// The effective configuration, once, with secrets shown only as set or unset;
	// then everything that is allowed but is probably a mistake.
	log.Printf("gateway: version %s, configuration: %s", version, cfg.Summary())
	for _, warning := range cfg.Warnings() {
		log.Printf("gateway: WARNING: %s", warning)
	}

	if err := checkWebhookConfig(cfg.WebhookCallbackURL, cfg.WebhookHMACSecret); err != nil {
		log.Fatalf("gateway: %v", err)
	}

	// Unlike the webhook fields above, an unset admin auth token is NOT just a
	// "warn and keep going" situation (S1/I19 admin-auth fix, task brief "fix
	// C2 and add auth", part 2): the admin surface (wallet balance, every
	// order, webhook-delivery replay) is a real, operator-only attack surface
	// on an all-interfaces listener, and running it unauthenticated because the
	// operator forgot to set one env var is exactly the finding this fix
	// closes. So this is louder than a WARNING, and — critically — the admin
	// routes are simply never registered on the mux at all below (see
	// registerAdminRoutes), so /admin* 404s rather than silently serving
	// unauthenticated.
	if cfg.AdminAuthToken == "" {
		log.Printf("gateway: WARNING: no admin auth token configured (TARIPAY_ADMIN_AUTH_TOKEN) — admin routes (/admin, /admin/invoices, /admin/webhooks/*/retry) will NOT be registered at all until this is set")
	}

	// One wallet gRPC client for the whole process (single-tenant: one gateway, one
	// wallet), with the TLS settings and credentials from cfg (newWalletClient). A
	// wallet that is down at startup surfaces through the individual calls and GET
	// /health, not here.
	wallet, err := newWalletClient(cfg)
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}
	defer func() { _ = wallet.Close() }()

	// Does the layer-1 wallet accept the gateway's TLS settings and credentials,
	// allow every method the gateway uses, and is it on cfg.Network? A refusal, a
	// rejected certificate or another network stops the gateway here, before the
	// database is touched, naming what to fix. A wallet that is down only warns:
	// every invoice address it hands out later is checked against the network by
	// the resolver below, so that check holds then too.
	if err := checkL1WalletAtStartup(ctx, wallet, cfg.Network, eventStreamProbeWindow); err != nil {
		log.Fatalf("gateway: %v", err)
	}

	database, err := db.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}
	defer database.Close()

	if err := database.Migrate(ctx); err != nil {
		log.Fatalf("gateway: migrate: %v", err)
	}

	// Wire the wallet client's GetPaymentIdAddress, bounded by walletRPCTimeout,
	// as invoice.Store's address resolver; each address it returns must belong
	// to cfg.Network (see newL1AddressResolver).
	resolveAddress := newL1AddressResolver(ctx, wallet.GetPaymentIdAddress, cfg.Network)
	getCompletedByPaymentID := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		defer cancel()
		return wallet.GetCompletedTransactionsByPaymentID(callCtx, paymentID)
	}
	// walletStatus reads the wallet's sync state: the height it has scanned the
	// chain up to and whether it has a working base-node connection. The expiry
	// sweep only trusts wallet checks made while the wallet is online and its
	// height moves at the chain's pace (eventwatcher.WithExpiryGate).
	walletStatus := func(ctx context.Context) (eventwatcher.WalletStatus, error) {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		defer cancel()
		state, err := wallet.GetWalletState(callCtx)
		if err != nil {
			return eventwatcher.WalletStatus{}, fmt.Errorf("wallet GetState: %w", err)
		}
		return eventwatcher.WalletStatus{
			ScannedHeight: state.GetScannedHeight(),
			Online:        state.GetNetwork().GetStatus() == tari_generated.ConnectivityStatus_Online,
		}, nil
	}
	// tipHeight is the chain height payments' confirmations are counted against:
	// the height the wallet has scanned up to.
	tipHeight := func(ctx context.Context) (uint64, error) {
		status, err := walletStatus(ctx)
		return status.ScannedHeight, err
	}
	// identify feeds the admin dashboard. Identify's own PublicAddress is the
	// wallet's network (peer-to-peer) address, which a wallet that is not
	// publicly reachable leaves empty (observed on Esmeralda, 2026-12-10). The
	// dashboard wants the address funds arrive at, so when it is empty the
	// wallet's one-sided Tari address is used instead. A failure to fetch that
	// is not fatal: the dashboard then says the address was not reported.
	identify := func() (*tari_generated.GetIdentityResponse, error) {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		defer cancel()
		resp, err := wallet.Identify(callCtx)
		if err != nil {
			return nil, err
		}
		if resp.GetPublicAddress() == "" {
			if addrs, addrErr := wallet.GetAddresses(callCtx); addrErr != nil {
				log.Printf("gateway: admin: get wallet addresses: %v", addrErr)
			} else {
				resp.PublicAddress = addrs.GetOneSidedAddressBase58()
			}
		}
		return resp, nil
	}
	getBalances := func() (*tari_generated.GetBalanceResponse, error) {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		defer cancel()
		return wallet.GetBalances(callCtx)
	}
	getWalletConnectivity := func() (*tari_generated.CheckConnectivityResponse, error) {
		// Bounded by healthCheckTimeout so GET /health's wallet check cannot
		// outlive the probe's own deadline.
		callCtx, cancel := context.WithTimeout(ctx, healthCheckTimeout)
		defer cancel()
		return wallet.GetWalletConnectivity(callCtx)
	}

	invoiceStore := invoice.NewStore(database.Pool, resolveAddress)
	webhookStore := webhook.NewStore(database.Pool)
	sender := webhook.NewSender(cfg.WebhookHMACSecret)

	// The webhook worker is the only sender of webhooks: the watcher and the
	// expiry sweep queue delivery rows and nudge it. It also retries failed
	// deliveries with backoff (see webhook.Worker). It sends every delivery,
	// including ones queued before a change of URL, to the callback URL configured
	// now; with none configured it sends nothing and Run returns at once.
	webhookWorker := newWebhookWorker(webhookStore, sender, cfg.WebhookCallbackURL)
	go webhookWorker.Run(ctx, webhook.DefaultPollInterval)

	watcher := eventwatcher.NewWatcher(invoiceStore, webhookStore, sender, cfg.WebhookCallbackURL, wallet.StreamTransactionEvents).
		WithSettleGrace(time.Duration(cfg.PaymentSettleGraceMinutes)*time.Minute).
		WithConfirmationDepth(cfg.ConfirmationDepth, tipHeight, getCompletedByPaymentID).
		WithExpiryGate(walletStatus, eventwatcher.DefaultWalletCheckMargin, eventwatcher.DefaultWalletStaleAfter, eventwatcher.DefaultWalletRecoveryDelay).
		WithAsyncDelivery(webhookWorker)
	startLayer1Checks(ctx, watcher, getCompletedByPaymentID, defaultLayer1Schedule)
	log.Printf("gateway: layer-1 payments are confirmed at %d confirmation(s)", cfg.ConfirmationDepth)

	// Ootle (layer 2) invoices are optional: without a wallet daemon URL they are
	// not offered, and a layer-1-only deployment behaves as before, except that
	// Ootle invoices still open from a run that had Ootle on are held and reported
	// (ootleOff). Ootle payments are found by polling the wallet daemon. While
	// polls are not completing, Ootle invoices are neither issued (the gateway
	// could not see them paid) nor expired, and GET /health reports the daemon as
	// unavailable (startOotle).
	var ootleHealth ootleHealthFunc
	if cfg.OotleWalletdURL == "" {
		ootleHealth = ootleOff(ctx, invoiceStore.ListNonTerminal)
	} else {
		client := ootle.NewClient(cfg.OotleWalletdURL, cfg.OotleWalletdAPIKey)
		ootleHealth, err = startOotle(ctx, client, cfg, time.Duration(cfg.OotlePollSeconds)*time.Second, eventwatcher.DefaultOotleListLag, invoiceStore, watcher)
		if err != nil {
			log.Fatalf("gateway: %v", err)
		}
	}

	go runTTLSweepLoop(ctx, watcher.ExpireDue, ttlSweepTickerInterval)

	adminServer, err := admin.New(invoiceStore, webhookStore, sender, identify, getBalances, cfg.WebhookCallbackURL)
	if err != nil {
		log.Fatalf("gateway: admin: %v", err)
	}

	handler := gatewayHandler(invoiceStore, time.Duration(cfg.InvoiceTTLMinutes)*time.Minute, database.Pool, getWalletConnectivity, ootleHealth, watcher, version, cfg.APIAuthToken)
	if cfg.APIAuthToken == "" {
		log.Printf("gateway: WARNING: no API auth token configured (TARIPAY_API_AUTH_TOKEN / api_auth_token) — POST /invoice and POST /invoice/{id}/cancel are DISABLED and will answer 503 until one is set")
	}
	registerAdminRoutes(handler, adminServer, cfg.AdminAuthToken)

	log.Printf("gateway: version %s, listening on %s (wallet grpc: %s)", version, cfg.HTTPListenAddr, cfg.WalletGRPCAddress)
	if listensOnEveryInterface(cfg.HTTPListenAddr) {
		// Not a WARNING: the Docker image always does this, inside its
		// container. Outside a container it means the network can reach the
		// gateway around the reverse proxy.
		log.Printf("gateway: listening on every network interface (TARIPAY_HTTP_LISTEN_ADDR %s): only the reverse proxy should be able to reach this port. In Docker that is up to the ports: entry; without Docker, set TARIPAY_HTTP_LISTEN_ADDR to 127.0.0.1:8090 or a private address", cfg.HTTPListenAddr)
	}
	httpServer := newHTTPServer(cfg.HTTPListenAddr, handler)

	go func() {
		<-ctx.Done()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("gateway: %v", err)
	}
	log.Printf("gateway: shutting down")
}

// newHTTPServer returns the gateway's HTTP server for handler on addr, with the
// httpServer*Timeout limits. Its ErrorLog is the standard logger, which is also
// what net/http falls back to without one; it is spelled out so the server's own
// errors (a recovered handler panic with its stack trace, a failed TLS handshake,
// an accept error) visibly go through the one-line writer setUpLogging installs,
// and so a later change to ErrorLog has to decide where they go.
func newHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: httpServerReadHeaderTimeout,
		ReadTimeout:       httpServerReadTimeout,
		WriteTimeout:      httpServerWriteTimeout,
		IdleTimeout:       httpServerIdleTimeout,
		ErrorLog:          log.Default(),
	}
}

// invoiceAddress picks the address an invoice hands to the payer out of
// (*walletGRPC.Client).GetPaymentIdAddress's response: the ONE-SIDED base58 address, which has
// the invoice's payment ID embedded (an integrated address). Project-owner decision
// (Alex, 2026-12-10): invoices use the one-sided integrated address, not the
// interactive one this gateway originally handed out. Returns an error rather than
// an empty address if the wallet did not supply one, so no invoice is ever created
// without somewhere to pay.
func invoiceAddress(resp *tari_generated.GetCompleteAddressResponse, paymentID string) (string, error) {
	address := resp.GetOneSidedAddressBase58()
	if address == "" {
		return "", fmt.Errorf("walletGRPC.GetPaymentIdAddress: empty one-sided address for payment_id %s", paymentID)
	}
	return address, nil
}

// paymentIDAddressFunc is the shape of walletGRPC.Client.GetPaymentIdAddress.
type paymentIDAddressFunc func(ctx context.Context, paymentID string) (*tari_generated.GetCompleteAddressResponse, error)

// walletAddressesFunc is the shape of walletGRPC.Client.GetAddresses.
type walletAddressesFunc func(ctx context.Context) (*tari_generated.GetCompleteAddressResponse, error)

// newL1AddressResolver returns invoice.Store's layer-1 address resolver. For each
// new invoice it asks the wallet (getPaymentIDAddress, which is
// walletGRPC.Client.GetPaymentIdAddress in production) for the payment ID's
// address, within walletRPCTimeout, and picks the address with invoiceAddress.
// That address must belong to network: one on another network, or one that
// cannot be decoded, is refused with an error (wrapping config.ErrWrongNetwork
// for a mismatch, naming both networks), so no invoice is created and POST
// /invoice answers 502. Because the check runs on every address, it holds even
// when the wallet was down at startup and checkL1WalletNetwork could not run.
func newL1AddressResolver(ctx context.Context, getPaymentIDAddress paymentIDAddressFunc, network string) invoice.ResolveAddressFunc {
	return func(paymentID string) (string, error) {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		defer cancel()
		resp, err := getPaymentIDAddress(callCtx, paymentID)
		if err != nil {
			return "", fmt.Errorf("wallet GetPaymentIdAddress: %w", err)
		}
		address, err := invoiceAddress(resp, paymentID)
		if err != nil {
			return "", err
		}
		if err := config.CheckL1Address(address, network); err != nil {
			return "", err
		}
		return address, nil
	}
}

// checkL1WalletNetwork asks the layer-1 wallet for its address at startup
// (getAddresses is walletGRPC.Client.GetAddresses in production), within
// walletRPCTimeout, and logs which network the wallet is on. It returns an error,
// which stops the gateway, when the wallet is on another network than network, when
// the wallet refuses the call (the gateway's credentials, or the method under its
// grpc_server_allow_methods), and when the gateway rejects the wallet's TLS
// certificate: all are configuration errors, not outages. A wallet that cannot be
// reached, or whose address cannot be decoded, is only warned about:
// newL1AddressResolver checks every invoice address again, so no invoice is created
// with an unchecked address either way.
func checkL1WalletNetwork(ctx context.Context, getAddresses walletAddressesFunc, network string) error {
	ctx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
	defer cancel()
	addrs, err := getAddresses(ctx)
	if err != nil {
		if walletconn.IsRefusal(err) || walletconn.IsCertificateRejected(err) {
			return fmt.Errorf("layer-1 wallet: %w; refusing to start", err)
		}
		log.Printf("gateway: WARNING: layer-1 wallet not reachable yet, so its network could not be checked at startup (each invoice address is still checked against %s): %v", network, err)
		return nil
	}
	detected, err := config.L1AddressNetwork(addrs.GetOneSidedAddressBase58())
	if err != nil {
		log.Printf("gateway: WARNING: could not tell which network the layer-1 wallet is on (each invoice address is still checked against %s, and refused if it cannot be decoded): %v", network, err)
		return nil
	}
	if err := config.CheckNetwork("layer-1 wallet", detected, network); err != nil {
		return err
	}
	log.Printf("gateway: layer-1 wallet is on %s", detected)
	return nil
}

// checkWebhookConfig resolves the combined webhook-callback-URL/HMAC-secret startup
// check (the S3 fail-open-HMAC-secret fix, task brief part 3): the two fields used
// to be validated independently (each just its own "warn and keep going" if unset),
// which meant a callback URL configured WITHOUT an HMAC secret still built a working
// webhook.Sender and sent real webhooks — signed with an empty key anyone can
// compute, i.e. a "valid" signature that proves nothing. This function is the one
// place that now decides all four combinations:
//
//   - both unset: warn and skip (unchanged from before — webhook delivery is simply
//     disabled, invoice creation/lookup keeps working standalone). Returns nil.
//   - callback URL unset, secret set: warn and skip (unchanged) — a secret with no
//     callback URL to sign anything for is harmless, just pointless configuration.
//     Returns nil.
//   - callback URL set, secret unset: FATAL. Per the review's exact framing (cited
//     here, not re-derived): "no callback URL => no webhooks; a callback URL with a
//     computable empty-key signature is worse than no signature at all." Returns a
//     non-nil error describing this; main() below turns that into a log.Fatalf at
//     startup — simpler to reason about than trying to suppress sending at request
//     time — rather than a runtime behavior change deep inside
//     internal/eventwatcher/internal/webhook.
//   - both set: normal operation, nothing to log. Returns nil.
//
// Whenever the callback URL is set it must also be an absolute http:// or https://
// URL with a host (webhook.ValidateCallbackURL); anything else is fatal, because
// every send to it would fail. A value such as "shop.example/webhook" used to be
// accepted, and every webhook then failed for its whole retry window. The error
// never repeats the URL, which may carry credentials.
//
// Returning an error here (rather than calling log.Fatalf directly) keeps this
// function itself trivially unit-testable — see TestCheckWebhookConfig_* in
// main_test.go and webhook_config_test.go — without needing a subprocess harness to
// observe an os.Exit.
func checkWebhookConfig(callbackURL, hmacSecret string) error {
	if callbackURL != "" {
		if err := webhook.ValidateCallbackURL(callbackURL); err != nil {
			return fmt.Errorf("webhook callback URL (TARIPAY_WEBHOOK_CALLBACK_URL) %v — refusing to start. Set it to the full address of the store's webhook endpoint, for example https://shop.example/webhook, or unset it to disable webhook delivery", err)
		}
	}
	switch {
	case callbackURL == "" && hmacSecret == "":
		log.Printf("gateway: WARNING: no webhook callback URL or HMAC secret configured (TARIPAY_WEBHOOK_CALLBACK_URL / TARIPAY_WEBHOOK_HMAC_SECRET) — webhook delivery is disabled")
		return nil
	case callbackURL == "" && hmacSecret != "":
		log.Printf("gateway: WARNING: no webhook callback URL configured (TARIPAY_WEBHOOK_CALLBACK_URL) — webhook delivery is disabled (the configured HMAC secret is unused)")
		return nil
	case callbackURL != "" && hmacSecret == "":
		// The URL itself is left out of the message: it may carry credentials.
		return errors.New("webhook callback URL (TARIPAY_WEBHOOK_CALLBACK_URL) is configured but no webhook HMAC secret (TARIPAY_WEBHOOK_HMAC_SECRET) is set — refusing to start: sending webhooks signed with an empty key produces a \"valid\" signature that proves nothing, which is worse than sending no signature at all. Set TARIPAY_WEBHOOK_HMAC_SECRET, or unset the callback URL to disable webhook delivery entirely")
	default:
		// Both set: normal operation.
		return nil
	}
}

// newWebhookWorker builds the gateway's webhook worker: it sends every delivery to
// callbackURL, and a pass over the queue that fails (the database down: every
// interval and every nudge, several times a minute) goes to a failureLog
// ("webhook: worker", the prefix those lines always had), so it is logged when it
// starts, when it changes and every failureLogEvery, not on every pass.
func newWebhookWorker(store *webhook.Store, sender webhook.SenderInterface, callbackURL string) *webhook.Worker {
	passes := newFailureLog("webhook: worker")
	return webhook.NewWorker(store, sender).
		WithCallbackURL(callbackURL).
		WithPassReport(func(err error) { passes.fail(err.Error(), err.Error()) }, passes.ok)
}

// registerAdminRoutes registers adminServer's routes onto mux, gated on authToken
// being configured (the S1/I19 admin-auth fix, task brief "fix C2 and add auth",
// part 2): if authToken is empty, this deliberately does NOT call
// adminServer.RegisterRoutes at all, so /admin* 404s (route not found) rather than
// running unauthenticated or returning a merely-confusing 401 for every request —
// a meaningfully different, more diagnostic signal that the operator forgot to
// configure TARIPAY_ADMIN_AUTH_TOKEN, per the brief's explicit requirement. The
// startup warning for this same condition is logged once in main() above; this
// function only performs the actual (non-)registration.
func registerAdminRoutes(mux *http.ServeMux, adminServer *admin.Server, authToken string) {
	if authToken == "" {
		return
	}
	adminServer.RegisterRoutes(mux, authToken)
}

// layer1Watcher is what startLayer1Checks drives: eventwatcher.Watcher in
// production, a fake in tests.
type layer1Watcher interface {
	Run(ctx context.Context) error
	Reconcile(ctx context.Context, lookup eventwatcher.GetCompletedByPaymentIDFunc) (int, error)
	ReconcileClosed(ctx context.Context, lookup eventwatcher.GetCompletedByPaymentIDFunc, since time.Time) (int, error)
	ConfirmDue(ctx context.Context, lookup eventwatcher.GetCompletedByPaymentIDFunc) (int, error)
}

// layer1Schedule says how often startLayer1Checks runs each layer-1 check:
// defaultLayer1Schedule in production, shorter in tests.
type layer1Schedule struct {
	reconcileEvery time.Duration // the wallet check of open invoices
	lookBackEvery  time.Duration // the look-back over recently closed invoices
	lookBackWindow time.Duration // how far back the look-back reaches
	confirmEvery   time.Duration // the confirmation loop
	backoff        eventWatcherBackoff
}

// defaultLayer1Schedule is the production schedule, made of this file's constants.
var defaultLayer1Schedule = layer1Schedule{
	reconcileEvery: reconcileInterval,
	lookBackEvery:  closedLookbackInterval,
	lookBackWindow: closedLookbackWindow,
	confirmEvery:   confirmationCheckInterval,
	backoff:        defaultEventWatcherBackoff,
}

// startLayer1Checks starts, until ctx is cancelled, everything that keeps the
// gateway's view of the layer-1 wallet current: the live event stream, with its
// catch-up before every (re)connect (runEventWatcherWithBackoff); the wallet check
// of every open invoice every s.reconcileEvery, which is also what lets the expiry
// sweep expire a layer-1 invoice at all (eventwatcher.WithExpiryGate), so without
// it no unpaid layer-1 invoice would ever expire while the stream stays up; the
// look-back over invoices that closed, or whose deadline passed, within
// s.lookBackWindow, every s.lookBackEvery;
// and the confirmation loop. The stream's catch-up and the timers share each
// check's failureLog. It returns a function that waits for all of them to stop.
func startLayer1Checks(ctx context.Context, w layer1Watcher, lookup eventwatcher.GetCompletedByPaymentIDFunc, s layer1Schedule) (wait func()) {
	walletCheck := loggedCheck{
		run: func(ctx context.Context) (int, error) {
			return w.Reconcile(ctx, lookup)
		},
		log: newFailureLog("gateway: wallet check"),
	}
	lookBack := loggedCheck{
		run: func(ctx context.Context) (int, error) {
			return w.ReconcileClosed(ctx, lookup, time.Now().Add(-s.lookBackWindow))
		},
		log: newFailureLog("gateway: closed-invoice look-back"),
	}
	var wg sync.WaitGroup
	start := func(loop func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			loop()
		}()
	}
	start(func() { runEventWatcherWithBackoff(ctx, w.Run, walletCheck, lookBack, s.backoff) })
	start(func() {
		runConfirmationLoop(ctx, func(ctx context.Context) (int, error) {
			return w.ConfirmDue(ctx, lookup)
		}, s.confirmEvery)
	})
	start(func() { runPeriodicCheck(ctx, walletCheck, s.reconcileEvery) })
	start(func() { runPeriodicCheck(ctx, lookBack, s.lookBackEvery) })
	return wg.Wait
}

// eventWatcherBackoff is runEventWatcherWithBackoff's reconnect policy:
// defaultEventWatcherBackoff in production, shorter in tests.
type eventWatcherBackoff struct {
	initial    time.Duration // the first wait, and the wait after a healthy run
	max        time.Duration // the longest wait
	healthyRun time.Duration // how long a stream must stay open to count as working
}

// defaultEventWatcherBackoff is the production policy, made of this file's
// constants.
var defaultEventWatcherBackoff = eventWatcherBackoff{
	initial:    eventWatcherInitialBackoff,
	max:        eventWatcherMaxBackoff,
	healthyRun: eventWatcherHealthyRun,
}

// restartWait returns how long to wait before reopening the event stream after a
// run that lasted ran, given the current backoff, and the backoff for the attempt
// after that. A run of at least b.healthyRun counted as working, so the wait starts
// again from b.initial: one long outage must not slow every later reconnect.
// Otherwise the backoff doubles, up to b.max.
func (b eventWatcherBackoff) restartWait(backoff, ran time.Duration) (wait, next time.Duration) {
	if ran >= b.healthyRun {
		backoff = b.initial
	}
	next = backoff * 2
	if next > b.max {
		next = b.max
	}
	return backoff, next
}

// runEventWatcherWithBackoff supervises run (eventwatcher.Watcher.Run) with
// restart-with-backoff on error: Run's own doc comment delegates this to its
// caller. The backoff doubles from b.initial up to b.max while the stream keeps
// failing, and starts again from the beginning once a stream has stayed open for
// b.healthyRun (eventWatcherBackoff.restartWait).
//
// Before every attempt to (re)open the stream — at startup and after every
// failure — it catches up on what the stream may have missed: walletCheck
// (watcher.Reconcile, for open invoices), then lookBack (the look-back over
// recently closed invoices) when its run is not nil. These run synchronously,
// before the stream opens. A payment that lands in the moment between the
// catch-up and the stream opening is found by the periodic wallet check
// (runPeriodicCheck with the same walletCheck), and the ledger makes any repeat
// harmless. Failures go to each check's failureLog, which the periodic checks
// share, so a wallet that stays down does not add a line per reconnect attempt.
//
// The stream's own failures go to a failureLog too, keyed on the error's text: the
// first failure, a failure with another cause and a reminder every
// failureLogEvery are logged, with the wait before the next attempt; the repeats
// in between are only counted. A stream that has been failing and then stays open
// for b.healthyRun (the time after which the backoff starts again) logs one
// "succeeding again" line, while it is still open. The catch-up counts and the
// "opening" line are logged for the first attempt, the first attempt after a
// stream failed (after it had worked, or at the start), and every attempt after
// a stream that ended cleanly, as before; for the retries in between, while the
// stream keeps failing, they are not, so an outage costs a few lines an hour
// rather than three per attempt.
func runEventWatcherWithBackoff(ctx context.Context, run func(ctx context.Context) error, walletCheck, lookBack loggedCheck, b eventWatcherBackoff) {
	streamLog := newFailureLog("gateway: eventwatcher: transaction event stream")
	backoff := b.initial
	// announce: log this attempt's catch-up counts and "opening" line. lastFailed:
	// the previous attempt's stream failed.
	announce, lastFailed := true, false
	for {
		if ctx.Err() != nil {
			return
		}

		if n, err := walletCheck.do(ctx); ctx.Err() != nil {
			return
		} else if err == nil && announce {
			log.Printf("gateway: eventwatcher: reconcile: checked %d open layer-1 invoice(s) in the wallet", n)
		}
		if lookBack.run != nil {
			if n, err := lookBack.do(ctx); ctx.Err() != nil {
				return
			} else if err == nil && n > 0 && announce {
				log.Printf("gateway: eventwatcher: closed-invoice look-back: checked %d recently closed layer-1 invoice(s) in the wallet", n)
			}
		}
		if ctx.Err() != nil {
			return
		}

		if announce {
			log.Printf("gateway: eventwatcher: opening the wallet's transaction event stream")
		}
		ran, err := runStream(ctx, run, streamLog, b.healthyRun)
		if ctx.Err() != nil {
			return
		}
		wait, next := b.restartWait(backoff, ran)
		if err != nil {
			streamLog.fail(err.Error(), fmt.Sprintf("%v (restarting in %s)", err, wait))
			// The first retry after a stream that worked (or after the first
			// attempt) is announced; the retries after it, while every stream
			// fails, are not.
			announce = !lastFailed || ran >= b.healthyRun
			lastFailed = true
		} else {
			log.Printf("gateway: eventwatcher: stream ended cleanly (restarting in %s)", wait)
			announce, lastFailed = true, false
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		backoff = next
	}
}

// runStream runs one attempt of the event stream (run) and returns how long it
// ran and how it ended. If the stream stays open for healthyRun, it records a
// success in streamLog while the stream is still open: a stream that had been
// failing is then logged as succeeding again at once, not only when it next ends.
// A stream that ran for healthyRun but ended before the timer fired is recorded
// the same way when it ends. Either way the success is recorded before runStream
// returns, so before the caller records how the stream ended.
func runStream(ctx context.Context, run func(ctx context.Context) error, streamLog *failureLog, healthyRun time.Duration) (time.Duration, error) {
	opened := time.Now()
	fired := make(chan struct{})
	healthy := time.AfterFunc(healthyRun, func() {
		defer close(fired)
		streamLog.ok()
	})
	err := run(ctx)
	ran := time.Since(opened)
	if !healthy.Stop() {
		<-fired
	} else if ran >= healthyRun && ctx.Err() == nil {
		streamLog.ok()
	}
	return ran, err
}

// runTTLSweepLoop calls expireDue (eventwatcher.Watcher.ExpireDue in production)
// once per interval until ctx is cancelled, logging the invoices it expired.
// Failures go through a failureLog, like the wallet checks': while the database is
// down every sweep fails the same way, once a minute, and that is logged when it
// starts, when the failure changes and every failureLogEvery, not on every sweep.
// A sweep that expired some invoices and failed on others logs both. Checking
// ctx.Done() in the select means an already-cancelled context returns promptly
// without waiting for a tick.
func runTTLSweepLoop(ctx context.Context, expireDue func(ctx context.Context) (int, error), interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	sweep := loggedCheck{run: expireDue, log: newFailureLog("gateway: ttl sweep loop")}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if count, _ := sweep.do(ctx); count > 0 {
				log.Printf("gateway: ttl sweep loop: expired %d invoice(s)", count)
			}
		}
	}
}

// runPeriodicCheck runs check once per interval until ctx is cancelled. Only
// failures are logged, through the check's failureLog (an incomplete pass names
// what went wrong).
func runPeriodicCheck(ctx context.Context, check loggedCheck, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = check.do(ctx)
		}
	}
}

// ootleStaleAfter is how long after the last complete Ootle poll finished the
// poller counts as blind: three poll intervals, plus the longest a poll may take
// (it lists the wallet's whole output history, bounded by 2*ootleCallTimeout).
// While the daemon answers, complete polls finish at most one interval plus one
// poll's duration apart (a poll slower than the interval is followed at once by
// the next), so a working poller is never counted as blind.
func ootleStaleAfter(pollInterval time.Duration) time.Duration {
	return 3*pollInterval + 2*ootleCallTimeout
}

// ootlePollHealth reports, without calling the wallet daemon, whether the Ootle
// poller has completed a pass recently enough to be trusted
// (eventwatcher.Watcher.OotlePollHealth): GET /health uses it (so an
// unauthenticated probe never triggers daemon calls), and so does Ootle invoice
// creation (no invoice is issued that the gateway could not see paid).
func ootlePollHealth(watcher *eventwatcher.Watcher, pollInterval time.Duration, now func() time.Time) ootleHealthFunc {
	staleAfter := ootleStaleAfter(pollInterval)
	return func(context.Context) error {
		return watcher.OotlePollHealth(now(), staleAfter)
	}
}

// runConfirmationLoop calls confirmDue (eventwatcher.Watcher.ConfirmDue in
// production) once per interval until ctx is cancelled. Only failures are logged,
// through a failureLog (while the wallet is down every pass fails the same way): a
// pass that finds payments still waiting is the normal case.
func runConfirmationLoop(ctx context.Context, confirmDue func(ctx context.Context) (int, error), interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	check := loggedCheck{run: confirmDue, log: newFailureLog("gateway: confirmation loop")}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = check.do(ctx)
		}
	}
}

// runOotlePollLoop looks for payments to Ootle invoices: once at startup, then
// every interval, until ctx is cancelled. Each poll may take up to
// 2*ootleCallTimeout. Failures go through a failureLog, like the layer-1 wallet
// checks': a daemon that stays down (or serves the wrong account) is logged when it
// starts failing, when the failure changes and every failureLogEvery, not on every
// poll.
func runOotlePollLoop(ctx context.Context, poll func(ctx context.Context) (int, error), interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	check := loggedCheck{
		run: func(ctx context.Context) (int, error) {
			pollCtx, cancel := context.WithTimeout(ctx, 2*ootleCallTimeout)
			defer cancel()
			return poll(pollCtx)
		},
		log: newFailureLog("gateway: ootle poll loop"),
	}
	for {
		if n, err := check.do(ctx); err == nil && n > 0 {
			log.Printf("gateway: ootle poll loop: checked %d new or changed output(s) against the ledger", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// cancelInvoiceFunc cancels an invoice; eventwatcher.Watcher.Cancel in production.
type cancelInvoiceFunc func(ctx context.Context, id uuid.UUID) (*invoice.Invoice, error)

// maxOrderRefBytes bounds order_ref. 255 is generous for any cart's order number or
// reference and keeps a caller from storing arbitrarily large keys.
const maxOrderRefBytes = 255

// listensOnEveryInterface reports whether addr, a listen address such as ":8090",
// listens on every network interface: no host, or an unspecified address (0.0.0.0
// or ::). A host name, or an address that does not parse, is reported as not.
func listensOnEveryInterface(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsUnspecified()
}

// orderRefBadRune returns the first character of ref that POST /invoice refuses, and
// true, or false if there is none: a control character (C0 such as NUL, CR, LF and
// ESC, DEL, or C1 such as U+009B, the one-byte CSI) or a bidirectional formatting
// character (U+202E RIGHT-TO-LEFT OVERRIDE and the like). order_ref goes into log
// lines, the admin UI and every webhook; a CR or LF there forges log lines, an
// escape sequence rewrites an operator's terminal, and a bidirectional override
// makes one order's reference display as another's. No cart's order reference
// needs any of them.
func orderRefBadRune(ref string) (rune, bool) {
	for _, r := range ref {
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
			return r, true
		}
	}
	return 0, false
}

// createInvoiceRequest is the JSON body accepted by POST /invoice.
//
// AmountUTari is decoded as uint64 (matching go-tari-lib's own convention, and this
// package's public invoiceResponse shape) rather than int64, specifically so the
// explicit math.MaxInt64 upper-bound check in the POST /invoice handler below can
// catch an oversized value BEFORE it's ever cast to int64 for storage — decoding
// straight into int64 would let json.Decoder itself silently produce a negative
// number for any input above math.MaxInt64 (wraparound), which is exactly the
// silent-negative-BIGINT bug this check (task brief part 2, security-boundaries
// persona I5) closes.
type createInvoiceRequest struct {
	OrderRef    string `json:"order_ref"`
	AmountUTari uint64 `json:"amount_utari"`
	// Chain is the network to be paid on: "l1" (the default when omitted) or
	// "ootle". For an Ootle invoice amount_utari is in the smallest unit of the
	// Ootle resource the gateway accepts (microtari for native Tari).
	Chain string `json:"chain"`
}

// invoiceResponse is the JSON shape returned for a single invoice by POST /invoice,
// POST /invoice/{id}/cancel and GET /invoice/{id}, and nested in their 409 bodies.
// README.md documents every field; keep the two in step.
type invoiceResponse struct {
	ID          string `json:"id"`
	PaymentID   string `json:"payment_id"`
	OrderRef    string `json:"order_ref"`
	AmountUTari uint64 `json:"amount_utari"`
	// AmountReceivedUTari is the confirmed amount received so far.
	AmountReceivedUTari uint64 `json:"amount_received_utari"`
	// AmountSeenUTari is the total of payments the wallet has seen for this
	// invoice that are not confirmed yet (invoice.Snapshot.AmountSeenUTari). It is
	// UNCONFIRMED: it lets a checkout page show that a payment is on its way, and
	// whether it falls short, while it confirms. It must never be used to release
	// goods; only status "confirmed" means paid.
	AmountSeenUTari uint64  `json:"amount_seen_utari"`
	Address         string  `json:"address"`
	Chain           string  `json:"chain"`
	Status          string  `json:"status"`
	CreatedAt       string  `json:"created_at"`
	ExpiresAt       string  `json:"expires_at"`
	ConfirmedAt     *string `json:"confirmed_at,omitempty"`
}

func toInvoiceResponse(snap *invoice.Snapshot) invoiceResponse {
	inv := snap.Invoice
	resp := invoiceResponse{
		ID:                  inv.ID.String(),
		PaymentID:           inv.PaymentID,
		OrderRef:            inv.OrderRef,
		AmountUTari:         inv.AmountUTari,
		AmountReceivedUTari: inv.AmountReceivedUTari,
		AmountSeenUTari:     snap.AmountSeenUTari,
		Address:             inv.Address,
		Chain:               inv.Chain,
		Status:              inv.Status,
		CreatedAt:           inv.CreatedAt.UTC().Format(time.RFC3339),
		ExpiresAt:           inv.ExpiresAt.UTC().Format(time.RFC3339),
	}
	if inv.ConfirmedAt != nil {
		s := inv.ConfirmedAt.UTC().Format(time.RFC3339)
		resp.ConfirmedAt = &s
	}
	return resp
}

// conflictResponse is the 409 body of POST /invoice and POST /invoice/{id}/cancel:
// the error and the invoice the request conflicts with, so the store can adopt,
// read or cancel that invoice without any other lookup. Both endpoints require the
// API token, so this exposes nothing a caller could not already read.
type conflictResponse struct {
	Error string `json:"error"`
	// Reason says, for a program, why POST /invoice conflicts (conflictOverdue or
	// conflictAmountOrChain), so a store plugin need not compare the invoice's
	// expires_at with its own clock to tell. Left out of the cancel endpoint's 409.
	Reason  string          `json:"reason,omitempty"`
	Invoice invoiceResponse `json:"invoice"`
}

// conflictResponse.Reason values for POST /invoice.
const (
	// conflictOverdue: the order's invoice is pending and past its expires_at but
	// not closed yet (invoice.ErrOrderRefOverdue). It may still close as confirmed
	// (an on-time payment found late) as well as expired.
	conflictOverdue = "overdue"
	// conflictAmountOrChain: the order's open invoice is for another amount or on
	// another chain (invoice.ErrOrderRefConflict).
	conflictAmountOrChain = "amount_or_chain"
)

// errorResponse is the JSON shape returned for any 4xx/5xx error.
//
// CorrelationID is only ever populated for the 502/500 "something failed on our
// end" paths (task brief part 3, I4 security-boundaries persona) — the generic
// message it accompanies deliberately omits the real error's text (a wallet gRPC
// dial address, pgx/SQL error detail, etc.) since this is an unauthenticated API
// response, but an operator investigating a bug report can grep the server log for
// this exact ID to find the real error logAndCorrelate recorded server-side. 4xx
// client-input-validation errors (bad JSON, missing/invalid fields) do not set
// this — those messages describe the CLIENT's mistake, not an internal failure,
// and were never the leak this fix closes.
type errorResponse struct {
	Error         string `json:"error"`
	CorrelationID string `json:"correlation_id,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}

// logAndCorrelate logs the full detail of a server-side failure (context describes
// where it happened, err is the real error — a wallet gRPC dial address, a pgx/SQL
// error, etc.) alongside a freshly generated correlation ID, and returns that ID.
// Callers embed the returned ID in a generic, detail-free message sent to the
// client (see errorResponse's doc comment) — this is the link an operator uses to
// find the matching full-detail log line from a user's bug report.
//
// This is task brief part 3's (I4 security-boundaries persona) fix: internal error
// text must never reach an unauthenticated API client verbatim. A per-request UUID
// generated inline is deliberately used instead of a full request-ID middleware
// framework — checked first: neither net/http's httputil nor any existing code in
// this repo has a request-ID precedent to build on, and this repo's error paths are
// few enough that inline generation at each one is simpler than introducing a new
// middleware layer for it.
func logAndCorrelate(context string, err error) string {
	id := uuid.New().String()
	log.Printf("gateway: %s: [correlation_id=%s] %v", context, id, err)
	return id
}

// writeGenericError logs err's full detail (via logAndCorrelate) and writes a
// generic, correlation-ID-bearing error response to the client — the combined
// "don't leak, but stay correlatable" response half of the part 3 fix, factored out
// since both POST /invoice's 502 path and GET /invoice/{id}'s 500 path need the
// exact same shape.
func writeGenericError(w http.ResponseWriter, status int, logContext string, err error, clientMsg string) {
	id := logAndCorrelate(logContext, err)
	writeJSON(w, status, errorResponse{Error: clientMsg, CorrelationID: id})
}

// healthResponse is the JSON body returned by GET /health (task brief part 4,
// I13/I27) — deliberately a superset of the brief's exact
// {"status":"ok","wallet_connected":bool,"db_connected":bool} example, adding
// Version (see this file's `version` var doc comment) so an operator hitting
// /health can also confirm which build is actually running.
type healthResponse struct {
	Status          string `json:"status"`
	WalletConnected bool   `json:"wallet_connected"`
	DBConnected     bool   `json:"db_connected"`
	// OotleConnected is present only when Ootle invoices are enabled: whether
	// the gateway has recently completed a poll of the Ootle wallet daemon (which
	// includes checking that it still serves the account open Ootle invoices
	// were issued for). It is read from the poller's state, not from a call to
	// the daemon. With Ootle not configured it is present, and false, while Ootle
	// invoices from a run that had it are still open (ootleOff).
	OotleConnected *bool `json:"ootle_connected,omitempty"`
	// WalletChecked is present when layer-1 expiry waits for the wallet (it
	// always does in the gateway): false once no layer-1 wallet check has
	// counted for expiry for 40 minutes, counted from the last that did or, if
	// none has since the gateway started, from its first check (so it stays true
	// for the first 40 minutes after a start), because the wallet's scanned
	// height is not moving, it is catching up or rescanning, or its checks keep
	// failing.
	// Layer-1 invoices past their deadline are then held open, and new layer-1
	// payments may be going unseen. Read from the watcher's state, not from a
	// call to the wallet.
	WalletChecked *bool  `json:"wallet_checked,omitempty"`
	Version       string `json:"version"`
}

// ootleHealthFunc checks the Ootle wallet daemon for GET /health. Nil means Ootle
// invoices are not enabled.
type ootleHealthFunc func(ctx context.Context) error

// walletCheckedFunc reports, for GET /health, why layer-1 wallet checks have
// stopped counting for expiry, or nil (eventwatcher.Watcher.L1CheckOverdue in
// production). Nil means expiry does not wait for the wallet.
type walletCheckedFunc func() error

// healthFailureKind is the failureLog key for a failure of the Ootle or layer-1
// check GET /health reports. Their text carries an age that changes on every
// probe, so it cannot be the key, or every probe would be logged; the kind of
// failure (eventwatcher.HealthError's Kind) is, so a change of reason is logged at
// once. An error without a kind is keyed on a constant: one reason.
func healthFailureKind(err error) string {
	var he *eventwatcher.HealthError
	if errors.As(err, &he) && he.Kind != "" {
		return he.Kind
	}
	return "unavailable"
}

// gatewayHandler is the handler main serves: newHandler with GET /health reporting
// the expiry gate's two signals that invoices are being held, watcher's layer-1
// checks (wallet_checked, eventwatcher.Watcher.L1CheckOverdue) and ootleHealth
// (ootle_connected; nil leaves it out), and with cancellation through watcher.
func gatewayHandler(store *invoice.Store, defaultTTL time.Duration, pool *pgxpool.Pool, getWalletConnectivity getWalletConnectivityFunc, ootleHealth ootleHealthFunc, watcher *eventwatcher.Watcher, buildVersion, apiAuthToken string) *http.ServeMux {
	walletChecked := func() error { return watcher.L1CheckOverdue(time.Now()) }
	return newHandler(store, defaultTTL, pool, getWalletConnectivity, ootleHealth, walletChecked, buildVersion, apiAuthToken, watcher.Cancel)
}

// healthCheckTimeout bounds how long GET /health's handler will wait on the
// wallet-connectivity/DB-ping checks below before giving up — task brief part 4
// (I13/I27): a health/readiness probe must itself resolve quickly and
// deterministically (an orchestrator polling this route on a short interval should
// never have its probe request itself hang indefinitely on a wedged dependency).
// The wallet and database checks run concurrently, each with this budget. 3s is a
// PLACEHOLDER, UNCONFIRMED value, same caveat as this file's other tunables: short
// enough that the JSON answer reaches a probe with a 5-second timeout (the image's
// HEALTHCHECK, cmd/healthcheck), generous for a same-host or same-network wallet
// and Postgres. A variable only so tests can shorten it; nothing changes it at run
// time.
var healthCheckTimeout = 3 * time.Second

// getWalletConnectivityFunc is GET /health's wallet call: in production the wallet
// client's (*walletGRPC.Client).GetWalletConnectivity, bounded by
// healthCheckTimeout (see main). Tests inject a fake instead so they never touch a
// real wallet gRPC connection — same DI pattern as
// invoice.ResolveAddressFunc/admin.IdentifyFunc.
type getWalletConnectivityFunc func() (*tari_generated.CheckConnectivityResponse, error)

// newHandler builds the Phase 1a HTTP surface: POST /invoice (create), GET
// /invoice/{id} (fetch current state), and (task brief part 4) GET /health
// (liveness/readiness probe, no auth). Returns the concrete *http.ServeMux (rather
// than the http.Handler interface) so main() can register Phase 1b's admin routes
// onto the same mux afterwards via adminServer.RegisterRoutes — see that method's own
// doc comment for why routes are composed this way instead of each package owning its
// own top-level handler.
//
// pool/getWalletConnectivity/buildVersion back GET /health's dependency checks and
// version stamp specifically — pool may be nil in tests that don't exercise
// /health (its DB check then always reports unreachable rather than panicking),
// and getWalletConnectivity may likewise be nil (its check then always reports
// unreachable).
//
// ootleHealth, when not nil, adds the Ootle wallet daemon to GET /health: Ootle
// payments are not detected while it is unreachable, so the gateway is not healthy.
// walletChecked, when not nil, adds whether layer-1 wallet checks still count for
// expiry: a wallet that answers but is stuck or will not catch up holds layer-1
// invoices open indefinitely, which the operator must hear about.
func newHandler(store *invoice.Store, defaultTTL time.Duration, pool *pgxpool.Pool, getWalletConnectivity getWalletConnectivityFunc, ootleHealth ootleHealthFunc, walletChecked walletCheckedFunc, buildVersion, apiAuthToken string, cancelInvoice cancelInvoiceFunc) *http.ServeMux {
	mux := http.NewServeMux()

	// POST /invoice mints an invoice and a wallet address, so it requires the
	// API bearer token. With no token configured it is disabled outright (503)
	// rather than left open. GET /invoice/{id} stays unauthenticated: the id is
	// an unguessable UUID, and a customer-facing checkout page needs to poll it.
	createInvoice := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Body-size cap: an unbounded request body is a memory-exhaustion
		// vector. The whole body is read under the cap and must hold exactly
		// one JSON value. A json.Decoder would stop at the end of the first
		// value, so a body whose object ends early would slip past the cap
		// however long it is, and trailing garbage would be ignored. Reading
		// the body in full and then json.Unmarshal (which rejects anything
		// but whitespace after the value) makes both a clean 400.
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxInvoiceBodyBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("request body too large: the limit is %d bytes", maxInvoiceBodyBytes))
				return
			}
			writeError(w, http.StatusBadRequest, "could not read the request body: "+err.Error())
			return
		}
		var req createInvoiceRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON body: the body must be a single JSON object: "+err.Error())
			return
		}
		if req.OrderRef == "" {
			writeError(w, http.StatusBadRequest, "order_ref is required")
			return
		}
		if len(req.OrderRef) > maxOrderRefBytes {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("order_ref must not exceed %d bytes", maxOrderRefBytes))
			return
		}
		if r, bad := orderRefBadRune(req.OrderRef); bad {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("order_ref must not contain control characters or bidirectional formatting characters (it contains U+%04X)", r))
			return
		}
		if req.AmountUTari == 0 {
			writeError(w, http.StatusBadRequest, "amount_utari must be greater than 0")
			return
		}
		// Upper-bound check (task brief part 2, security-boundaries persona
		// I5): amount_utari is persisted as a Postgres BIGINT (signed
		// int64) — see internal/invoice.Store.Create's `int64(inv.AmountUTari)`
		// cast. A value above math.MaxInt64 would silently become negative
		// there (two's-complement wraparound) and be misread back via
		// uint64() wraparound on the way out. Rejecting it here, before it
		// ever reaches store.Create, is simpler and clearer than trying to
		// detect/repair a wrapped-around value after the fact.
		if req.AmountUTari > math.MaxInt64 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("amount_utari must not exceed %d", uint64(math.MaxInt64)))
			return
		}

		if req.Chain == "" {
			req.Chain = invoice.ChainL1
		}
		if req.Chain != invoice.ChainL1 && req.Chain != invoice.ChainOotle {
			writeError(w, http.StatusBadRequest, `chain must be "l1" or "ootle"`)
			return
		}

		snap, created, err := store.CreateOrGetSnapshot(r.Context(), req.Chain, req.OrderRef, req.AmountUTari, defaultTTL)
		if err != nil {
			switch {
			case errors.Is(err, invoice.ErrOrderRefOverdue):
				// Not closed yet: the expiry sweep waits for a wallet check,
				// and a payment made on time may still confirm it. It can close
				// as confirmed, after which the same POST would create a new
				// invoice for a paid order, so the store must read it first.
				writeJSON(w, http.StatusConflict, conflictResponse{
					Error:   "order_ref's invoice is past its expires_at but not closed yet: a payment made on time may still confirm it. Do not bill the order again, or show the invoice's address again, while it is open. It may close as confirmed as well as expired, and once it is closed this request would create a new invoice, so read it with GET /invoice/{id} first: bill the order again only if it ends expired (or cancelled) with nothing received or seen",
					Reason:  conflictOverdue,
					Invoice: toInvoiceResponse(snap),
				})
			case errors.Is(err, invoice.ErrOrderRefConflict):
				// The order's open invoice comes back with the error, so a
				// store that lost the first response can still find it.
				writeJSON(w, http.StatusConflict, conflictResponse{
					Error:   "order_ref already has an open invoice for a different amount or chain",
					Reason:  conflictAmountOrChain,
					Invoice: toInvoiceResponse(snap),
				})
			case errors.Is(err, invoice.ErrChainUnavailable):
				// Only when the order has no open invoice: one it has is
				// answered (200 or 409) even on a chain switched off since.
				writeError(w, http.StatusBadRequest, fmt.Sprintf("chain %q is not enabled on this gateway, so no new invoice can be created on it", req.Chain))
			case errors.Is(err, invoice.ErrAddressUnavailable):
				// 502: the request was well-formed, but the wallet could not
				// supply an address. The real error (which may contain the
				// wallet gRPC dial address) is logged server-side only, never
				// returned to the client.
				writeGenericError(w, http.StatusBadGateway, "create invoice", err, "failed to create invoice: an upstream dependency (the wallet) could not complete this request")
			default:
				// The gateway's own database failed; same no-leak treatment.
				writeGenericError(w, http.StatusInternalServerError, "create invoice", err, "failed to create invoice")
			}
			return
		}

		// 201 for a new invoice, 200 when an existing open invoice for the same
		// order_ref and amount is returned (a retried request).
		status := http.StatusOK
		if created {
			status = http.StatusCreated
		}
		writeJSON(w, status, toInvoiceResponse(snap))
	})
	// POST /invoice/{id}/cancel closes an invoice nobody has paid (the store's
	// order was abandoned or cancelled). 200 with the invoice when it is now
	// cancelled (including when it already was); 409 with the invoice, in its
	// current status, when it has a payment against it or is otherwise closed.
	cancel := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(r.PathValue("id"))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid invoice id: "+err.Error())
			return
		}
		_, err = cancelInvoice(r.Context(), id)
		switch {
		case err == nil, errors.Is(err, eventwatcher.ErrNotCancellable):
			// Read the invoice back so the response has every field of the
			// invoice response (amount_seen_utari included) as it stands now.
			snap, readErr := store.GetSnapshot(r.Context(), id)
			if readErr != nil {
				writeGenericError(w, http.StatusInternalServerError, "cancel invoice: read invoice", readErr, "failed to read the invoice")
				return
			}
			if err == nil {
				writeJSON(w, http.StatusOK, toInvoiceResponse(snap))
				return
			}
			writeJSON(w, http.StatusConflict, conflictResponse{
				Error:   fmt.Sprintf("invoice is %q and cannot be cancelled: only a pending invoice (no payment seen, not closed) can be", snap.Invoice.Status),
				Invoice: toInvoiceResponse(snap),
			})
		case errors.Is(err, invoice.ErrNotFound):
			writeError(w, http.StatusNotFound, "invoice not found")
		default:
			writeGenericError(w, http.StatusInternalServerError, "cancel invoice", err, "failed to cancel invoice")
		}
	})

	if apiAuthToken == "" {
		disabled := func(w http.ResponseWriter, r *http.Request) {
			writeError(w, http.StatusServiceUnavailable, "the invoice API is disabled: no API auth token is configured on this gateway")
		}
		mux.HandleFunc("POST /invoice", disabled)
		mux.HandleFunc("POST /invoice/{id}/cancel", disabled)
	} else {
		// Every request without the right token is logged with its path and
		// remote address (at most about one line per second), so guessing at
		// the token leaves a trace an operator or a log-based blocker can act on.
		authFailures := admin.NewFailedAuthLog("gateway: invoice API")
		requireAPIToken := func(next http.Handler) http.Handler {
			protected := httpauth.RequireBearer(apiAuthToken, "taripay-api", next)
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !httpauth.ValidBearerToken(apiAuthToken, r.Header.Get("Authorization")) {
					authFailures.Record(r)
				}
				protected.ServeHTTP(w, r)
			})
		}
		mux.Handle("POST /invoice", requireAPIToken(createInvoice))
		mux.Handle("POST /invoice/{id}/cancel", requireAPIToken(cancel))
	}

	mux.HandleFunc("GET /invoice/{id}", func(w http.ResponseWriter, r *http.Request) {
		idStr := r.PathValue("id")
		id, err := uuid.Parse(idStr)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid invoice id: "+err.Error())
			return
		}

		snap, err := store.GetSnapshot(r.Context(), id)
		if err != nil {
			if errors.Is(err, invoice.ErrNotFound) {
				writeError(w, http.StatusNotFound, "invoice not found")
				return
			}
			// Any other GetSnapshot failure is a genuine internal error (e.g. a
			// pgx/SQL-level failure) — same "log full detail server-side,
			// return a generic correlatable message" treatment as the
			// wallet failure above (task brief part 3, I4 security-
			// boundaries persona): a raw pgx/SQL error string must never
			// reach this unauthenticated client.
			writeGenericError(w, http.StatusInternalServerError, "fetch invoice", err, "failed to fetch invoice")
			return
		}

		writeJSON(w, http.StatusOK, toInvoiceResponse(snap))
	})

	// No auth required (task brief part 4, I13/I27): this is an infra-level
	// liveness/readiness probe (e.g. a Docker HEALTHCHECK or an orchestrator's
	// readiness probe), not an admin route — see docker/gateway/Dockerfile's
	// HEALTHCHECK, which hits this route via cmd/healthcheck's tiny standalone
	// binary (distroless has no shell/curl to do so directly).
	mux.Handle("GET /health", newHealthEndpoint(pool, getWalletConnectivity, ootleHealth, walletChecked, buildVersion))

	return mux
}
