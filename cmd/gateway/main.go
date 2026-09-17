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
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tari-project/ootle-go/ootle"
	"github.com/tari-project/ootle-go/transport"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-lib/v3/walletGRPC"

	"github.com/Jagtech-Services/taripay-gateway/internal/admin"
	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/httpauth"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootlepay"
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
// wait each time up to the cap. 30s is a PLACEHOLDER, UNCONFIRMED max — same
// "reasonable-sounding guess, not project-owner-approved" caveat as
// config.DefaultConfirmationDepth/DefaultInvoiceTTLMinutes.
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

// ootlePollTickerInterval is how often runOotlePollLoop below calls
// watcher.PollOotleInvoices (task brief "Ootle L2 stablecoin/native-resource payment
// support in taripay-gateway", section 4). PLACEHOLDER, UNCONFIRMED value, same
// "reasonable-sounding guess, not project-owner-approved" caveat as
// ttlSweepTickerInterval/webhookRetryTickerInterval above.
const ootlePollTickerInterval = 60 * time.Second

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
// -admin-auth-token is NOT included in this fix (out of scope per the task brief:
// it's fine to keep on the command line).
func parseFlags(fs *flag.FlagSet, args []string) (flags config.Flags, printVersion bool, err error) {
	configFile := fs.String("config", "", "Path to a TOML config file (env: TARIPAY_CONFIG_FILE)")
	walletGRPCAddr := fs.String("wallet-grpc-addr", "", "minotari_console_wallet gRPC address (env: TARIPAY_WALLET_GRPC_ADDR; default: "+config.DefaultWalletGRPCAddress+")")
	httpAddr := fs.String("http-addr", "", "HTTP listen address (env: TARIPAY_HTTP_LISTEN_ADDR; default: "+config.DefaultHTTPListenAddr+")")
	webhookCallbackURL := fs.String("webhook-callback-url", "", "Merchant webhook callback URL (env: TARIPAY_WEBHOOK_CALLBACK_URL; no default, webhook delivery disabled if unset)")
	adminAuthToken := fs.String("admin-auth-token", "", "Shared bearer token required on all /admin* routes (env: TARIPAY_ADMIN_AUTH_TOKEN; no default, admin routes are NOT registered at all if unset)")
	pv := fs.Bool("version", false, "Print the gateway version and exit")

	if err := fs.Parse(args); err != nil {
		return config.Flags{}, false, err
	}

	return config.Flags{
		ConfigFile:         *configFile,
		WalletGRPCAddress:  *walletGRPCAddr,
		HTTPListenAddr:     *httpAddr,
		WebhookCallbackURL: *webhookCallbackURL,
		AdminAuthToken:     *adminAuthToken,
		// PostgresDSN/WebhookHMACSecret: intentionally left unset (see this
		// function's doc comment above) — config.Load still resolves both
		// from env var/config file.
	}, *pv, nil
}

// ootleSupport bundles this gateway's Ootle L2 wiring (task brief "Ootle L2
// stablecoin/native-resource payment support in taripay-gateway"). See
// wireOotleSupport's doc comment for the "entirely optional" contract: an L1-only
// merchant configures none of the underlying config fields and sees no behavior
// change whatsoever.
type ootleSupport struct {
	// configured reports whether every required Ootle config field was set — if
	// false, pollInvoice/sweep below are safe no-op-with-clear-error funcs (never
	// nil), and instantiateInvoice likewise, so nothing downstream needs its own
	// nil check.
	configured bool
	// instantiateInvoice is wired for invoice.Store.CreateOotle's
	// InstantiateOotleInvoiceFunc parameter (task brief section 2) — no HTTP route
	// calls CreateOotle in this dispatch (out of the task brief's explicit Scope
	// section, which lists exactly six numbered items, none of them a new HTTP
	// endpoint), so nothing calls this yet, but the DI seam is wired end-to-end
	// here exactly as the task brief's section 2 asks for, ready for whichever
	// future dispatch adds that endpoint (and/or once
	// ootlepay.ErrAddressAllocationUnsupported's upstream gap is resolved).
	instantiateInvoice invoice.InstantiateOotleInvoiceFunc
	// pollInvoice is wired into internal/eventwatcher's PollOotleInvoices via
	// runOotlePollLoop below.
	pollInvoice eventwatcher.PollOotleInvoiceFunc
	// sweep is wired into internal/admin's sweep route.
	sweep admin.SweepFunc
}

// wireOotleSupport builds this gateway's Ootle L2 wiring from cfg. Ootle support is
// entirely optional (like webhook delivery — see config.Config's own doc comment on
// its Ootle fields): it is only actually "configured" once every one of
// OotleOperatorSecret/OotleOperatorPublicKey/OotleOperatorFeeAccount/
// OotleMerchantAccount/OotleRecoveryAccount is set. If any is missing, this returns
// safe funcs that always report a clear "not configured" error rather than nil funcs
// a caller would have to guard against separately.
//
// Real, verified ootle-go@v0.2.0 API used here — see internal/ootlepay's own package
// doc comment for this dispatch's full API-verification trail:
// ootle.Connect(baseURL string, opts ...ootle.ClientOption) *ootle.Client
// (ootle-go@v0.2.0/ootle/driver.go:105) and
// transport.NewClient(baseURL string, opts ...transport.Option) *transport.Client
// (ootle-go@v0.2.0/transport/transport.go:168).
func wireOotleSupport(cfg *config.Config) ootleSupport {
	if cfg.OotleOperatorSecret == "" || cfg.OotleOperatorPublicKey == "" ||
		cfg.OotleOperatorFeeAccount == "" || cfg.OotleMerchantAccount == "" ||
		cfg.OotleRecoveryAccount == "" {
		notConfigured := errors.New("gateway: ootle support not configured (set TARIPAY_OOTLE_OPERATOR_SECRET, TARIPAY_OOTLE_OPERATOR_PUBLIC_KEY, TARIPAY_OOTLE_OPERATOR_FEE_ACCOUNT, TARIPAY_OOTLE_MERCHANT_ACCOUNT, and TARIPAY_OOTLE_RECOVERY_ACCOUNT)")
		return ootleSupport{
			configured: false,
			instantiateInvoice: func(ctx context.Context, paymentID, resourceAddress string, expectedAmount uint64) (string, error) {
				return "", notConfigured
			},
			pollInvoice: func(ctx context.Context, componentAddress string) (bool, []string, error) {
				return false, nil, notConfigured
			},
			sweep: func(ctx context.Context, componentAddress, recoveryAccount string) error {
				return notConfigured
			},
		}
	}

	ootleClient := ootle.Connect(cfg.OotleIndexerURL, ootle.WithNetwork(ootle.Network(cfg.OotleNetwork)))
	ootleTransport := transport.NewClient(cfg.OotleIndexerURL)
	payClient := ootlepay.NewClient(ootleClient.SendInstructions, ootleTransport.FetchSubstate, ootle.DecodeSubstate, cfg.OotleOperatorFeeAccount, cfg.OotleOperatorSecret, 0)

	return ootleSupport{
		configured: true,
		instantiateInvoice: func(ctx context.Context, paymentID, resourceAddress string, expectedAmount uint64) (string, error) {
			return payClient.InstantiateInvoice(ctx, paymentID, cfg.OotleMerchantAccount, resourceAddress, expectedAmount, cfg.OotleOperatorPublicKey)
		},
		pollInvoice: payClient.PollInvoice,
		sweep:       payClient.Sweep,
	}
}

// runOotlePollLoop is the periodic polling loop for Ootle L2 invoices (task brief
// section 4): every interval, it calls watcher.PollOotleInvoices once, logs the
// outcome, and repeats, until ctx is cancelled. Same shape as
// runWebhookRetryLoop/runTTLSweepLoop above (ticker, select on ctx.Done()/ticker.C).
func runOotlePollLoop(ctx context.Context, watcher *eventwatcher.Watcher, pollInvoice eventwatcher.PollOotleInvoiceFunc, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			count, err := watcher.PollOotleInvoices(ctx, pollInvoice)
			if err != nil {
				log.Printf("gateway: ootle poll loop: %v", err)
				continue
			}
			if count > 0 {
				log.Printf("gateway: ootle poll loop: examined %d non-terminal ootle invoice(s)", count)
			}
		}
	}
}

func main() {
	fs := flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	flags, printVersion, err := parseFlags(fs, os.Args[1:])
	if err != nil {
		// flag.ExitOnError above already calls os.Exit(2) on a parse error
		// (unknown flag, -h/-help, etc.) before returning here — this is
		// only reachable if that error-handling policy is ever changed to
		// something that returns instead of exiting, so it's a defensive
		// fallback, not the primary path.
		log.Fatalf("gateway: %v", err)
	}

	if printVersion {
		fmt.Println(version)
		return
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg, err := config.Load(flags)
	if err != nil {
		log.Fatalf("gateway: %v", err)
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
	// wallet). walletGRPC.New performs no I/O — the connection is established
	// lazily on first use — so a wallet that is down at startup surfaces through
	// the individual calls and GET /health, not here.
	wallet, err := walletGRPC.New(cfg.WalletGRPCAddress)
	if err != nil {
		log.Fatalf("gateway: wallet grpc client: %v", err)
	}
	defer func() { _ = wallet.Close() }()

	database, err := db.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}
	defer database.Close()

	if err := database.Migrate(ctx); err != nil {
		log.Fatalf("gateway: migrate: %v", err)
	}

	// Wire the real walletGRPC.GetPaymentIdAddress as invoice.Store's address
	// resolver — see invoiceAddress for which of the returned address forms an
	// invoice hands out.
	resolveAddress := func(paymentID string) (string, error) {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		defer cancel()
		resp, err := wallet.GetPaymentIdAddress(callCtx, paymentID)
		if err != nil {
			return "", fmt.Errorf("wallet GetPaymentIdAddress: %w", err)
		}
		return invoiceAddress(resp, paymentID)
	}
	getCompletedByPaymentID := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		callCtx, cancel := context.WithTimeout(ctx, walletRPCTimeout)
		defer cancel()
		return wallet.GetCompletedTransactionsByPaymentID(callCtx, paymentID)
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
	// deliveries with backoff (see webhook.Worker).
	webhookWorker := webhook.NewWorker(webhookStore, sender)
	go webhookWorker.Run(ctx, webhook.DefaultPollInterval)

	watcher := eventwatcher.NewWatcher(invoiceStore, webhookStore, sender, cfg.WebhookCallbackURL, wallet.StreamTransactionEvents).
		WithSettleGrace(time.Duration(cfg.PaymentSettleGraceMinutes) * time.Minute).
		WithAsyncDelivery(webhookWorker)
	go runEventWatcherWithBackoff(ctx, watcher, getCompletedByPaymentID)

	// Expiry sweep: closes invoices past their deadline and fires invoice.expired.
	// The rules (including the settlement grace period) live in
	// internal/eventwatcher.Watcher.ExpireDue.
	go runTTLSweepLoop(ctx, watcher.ExpireDue, ttlSweepTickerInterval)

	// Ootle L2 support (task brief "Ootle L2 stablecoin/native-resource payment
	// support in taripay-gateway") — see wireOotleSupport's doc comment for the
	// "entirely optional" contract this mirrors from WebhookCallbackURL/
	// AdminAuthToken. Unlike those two, an unconfigured Ootle support is not loud
	// enough to warrant its own explicit startup gate on any existing route (there
	// is no Ootle-specific HTTP route in this dispatch — see ootleSupport's own
	// doc comment on instantiateInvoice) — it only affects the poll loop
	// (started only when configured, below) and the admin sweep route (which,
	// unconfigured, cleanly errors on the rare invoice that's both chain='ootle'
	// AND trapdoor-flagged, rather than ever being silently wrong).
	ootleWiring := wireOotleSupport(cfg)
	if !ootleWiring.configured {
		log.Printf("gateway: WARNING: ootle L2 support not configured (TARIPAY_OOTLE_OPERATOR_SECRET / TARIPAY_OOTLE_OPERATOR_PUBLIC_KEY / TARIPAY_OOTLE_OPERATOR_FEE_ACCOUNT / TARIPAY_OOTLE_MERCHANT_ACCOUNT / TARIPAY_OOTLE_RECOVERY_ACCOUNT) — ootle invoice polling and the admin sweep action are disabled; L1 invoices are completely unaffected")
	} else {
		go runOotlePollLoop(ctx, watcher, ootleWiring.pollInvoice, ootlePollTickerInterval)
	}

	adminServer, err := admin.New(invoiceStore, webhookStore, sender, identify, getBalances, cfg.WebhookCallbackURL, ootleWiring.sweep, cfg.OotleRecoveryAccount)
	if err != nil {
		log.Fatalf("gateway: admin: %v", err)
	}

	handler := newHandler(invoiceStore, time.Duration(cfg.InvoiceTTLMinutes)*time.Minute, database.Pool, getWalletConnectivity, version, cfg.APIAuthToken, watcher.Cancel)
	if cfg.APIAuthToken == "" {
		log.Printf("gateway: WARNING: no API auth token configured (TARIPAY_API_AUTH_TOKEN / api_auth_token) — POST /invoice and POST /invoice/{id}/cancel are DISABLED and will answer 503 until one is set")
	}
	registerAdminRoutes(handler, adminServer, cfg.AdminAuthToken)

	log.Printf("gateway: version %s, listening on %s (wallet grpc: %s)", version, cfg.HTTPListenAddr, cfg.WalletGRPCAddress)
	httpServer := &http.Server{
		Addr:              cfg.HTTPListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: httpServerReadHeaderTimeout,
		ReadTimeout:       httpServerReadTimeout,
		WriteTimeout:      httpServerWriteTimeout,
		IdleTimeout:       httpServerIdleTimeout,
	}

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

// invoiceAddress picks the address an invoice hands to the payer out of
// walletGRPC.GetPaymentIdAddress's response: the ONE-SIDED base58 address, which has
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
// Returning an error here (rather than calling log.Fatalf directly) keeps this
// function itself trivially unit-testable — see TestCheckWebhookConfig_* in
// main_test.go — without needing a subprocess harness to observe an os.Exit.
func checkWebhookConfig(callbackURL, hmacSecret string) error {
	switch {
	case callbackURL == "" && hmacSecret == "":
		log.Printf("gateway: WARNING: no webhook callback URL or HMAC secret configured (TARIPAY_WEBHOOK_CALLBACK_URL / TARIPAY_WEBHOOK_HMAC_SECRET) — webhook delivery is disabled")
		return nil
	case callbackURL == "" && hmacSecret != "":
		log.Printf("gateway: WARNING: no webhook callback URL configured (TARIPAY_WEBHOOK_CALLBACK_URL) — webhook delivery is disabled (the configured HMAC secret is unused)")
		return nil
	case callbackURL != "" && hmacSecret == "":
		return fmt.Errorf("webhook callback URL (TARIPAY_WEBHOOK_CALLBACK_URL=%q) is configured but no webhook HMAC secret (TARIPAY_WEBHOOK_HMAC_SECRET) is set — refusing to start: sending webhooks signed with an empty key produces a \"valid\" signature that proves nothing, which is worse than sending no signature at all. Set TARIPAY_WEBHOOK_HMAC_SECRET, or unset the callback URL to disable webhook delivery entirely", callbackURL)
	default:
		// Both set: normal operation.
		return nil
	}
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

// runEventWatcherWithBackoff supervises watcher.Run with restart-with-backoff on
// error: Run's own doc comment explicitly delegates this responsibility to its
// caller. Backoff resets to eventWatcherInitialBackoff after every restart attempt
// (whether or not it succeeds) — simplest possible policy for v1; a smarter one (only
// resetting after a sustained period of successful running) is not worth the
// complexity here, since a wallet gRPC connection dropping repeatedly in a tight loop
// is itself a signal worth surfacing loudly via the resulting log spam, not silently
// smoothing over.
//
// Also runs watcher.Reconcile (the reconciliation-after-downtime fix, task brief
// part 1, S2/I7) before every attempt to (re)open the live stream below — both the
// very first attempt (gateway startup) and every restart-with-backoff reconnect
// after a stream error, since that reconnect window is exactly the downtime this
// closes. Reconcile runs SYNCHRONOUSLY here (blocking, before watcher.Run is
// called) rather than concurrently with the live stream — a deliberate
// simplification over the task brief's "your call" allowance for a concurrent
// variant: running it synchronously avoids the double-count/race concern entirely
// (no live event and no reconciled historical transaction can ever be "in flight"
// for the same invoice at the same time), rather than relying on the
// transaction ledger's idempotence to merely make such a race
// harmless. Reconciling a handful of non-terminal invoices via one gRPC call each
// is expected to be fast relative to how rarely this runs (gateway startup, and
// stream-error reconnects), so the added latency before the live stream (re)opens
// is not a practical concern.
func runEventWatcherWithBackoff(ctx context.Context, watcher *eventwatcher.Watcher, getCompletedByPaymentID eventwatcher.GetCompletedByPaymentIDFunc) {
	backoff := eventWatcherInitialBackoff
	for {
		if ctx.Err() != nil {
			return
		}

		if n, err := watcher.Reconcile(ctx, getCompletedByPaymentID); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("gateway: eventwatcher: reconcile: %v", err)
		} else {
			log.Printf("gateway: eventwatcher: reconcile: examined %d non-terminal invoice(s)", n)
		}
		if ctx.Err() != nil {
			return
		}

		err := watcher.Run(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Printf("gateway: eventwatcher: %v (restarting in %s)", err, backoff)
		} else {
			log.Printf("gateway: eventwatcher: stream ended cleanly (restarting in %s)", backoff)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}

		backoff *= 2
		if backoff > eventWatcherMaxBackoff {
			backoff = eventWatcherMaxBackoff
		}
	}
}

// runTTLSweepLoop calls expireDue (eventwatcher.Watcher.ExpireDue in production)
// once per interval until ctx is cancelled, logging the outcome. Checking ctx.Done()
// in the select means an already-cancelled context returns promptly without waiting
// for a tick.
func runTTLSweepLoop(ctx context.Context, expireDue func(ctx context.Context) (int, error), interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			count, err := expireDue(ctx)
			if err != nil {
				log.Printf("gateway: ttl sweep loop: %v", err)
				continue
			}
			if count > 0 {
				log.Printf("gateway: ttl sweep loop: expired %d invoice(s)", count)
			}
		}
	}
}

// cancelInvoiceFunc cancels an invoice; eventwatcher.Watcher.Cancel in production.
type cancelInvoiceFunc func(ctx context.Context, id uuid.UUID) (*invoice.Invoice, error)

// maxOrderRefBytes bounds order_ref. 255 is generous for any cart's order number or
// reference and keeps a caller from storing arbitrarily large keys.
const maxOrderRefBytes = 255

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
}

// invoiceResponse is the JSON shape returned for a single invoice, by both POST
// /invoice and GET /invoice/{id}.
type invoiceResponse struct {
	ID          string `json:"id"`
	PaymentID   string `json:"payment_id"`
	OrderRef    string `json:"order_ref"`
	AmountUTari uint64 `json:"amount_utari"`
	// AmountReceivedUTari is the confirmed amount received so far.
	AmountReceivedUTari uint64  `json:"amount_received_utari"`
	Address             string  `json:"address"`
	Status              string  `json:"status"`
	CreatedAt           string  `json:"created_at"`
	ExpiresAt           string  `json:"expires_at"`
	ConfirmedAt         *string `json:"confirmed_at,omitempty"`
}

func toInvoiceResponse(inv *invoice.Invoice) invoiceResponse {
	resp := invoiceResponse{
		ID:                  inv.ID.String(),
		PaymentID:           inv.PaymentID,
		OrderRef:            inv.OrderRef,
		AmountUTari:         inv.AmountUTari,
		AmountReceivedUTari: inv.AmountReceivedUTari,
		Address:             inv.Address,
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
	Version         string `json:"version"`
}

// healthCheckTimeout bounds how long GET /health's handler will wait on the
// wallet-connectivity/DB-ping checks below before giving up — task brief part 4
// (I13/I27): a health/readiness probe must itself resolve quickly and
// deterministically (an orchestrator polling this route on a short interval should
// never have its probe request itself hang indefinitely on a wedged dependency).
// 5s is a PLACEHOLDER, UNCONFIRMED value, same caveat as this file's other
// tunables — a generous-but-bounded guess for a same-host/same-network wallet
// gRPC daemon and Postgres instance, not load-tested or project-owner-approved.
const healthCheckTimeout = 5 * time.Second

// getWalletConnectivityFunc matches walletGRPC.GetWalletConnectivity's exact
// signature (task brief part 4: "CONFIRMED available in the exact pinned
// go-tari-lib dependency this repo uses"). Tests inject a fake instead of the real
// function so they never touch a real wallet gRPC connection or global walletGRPC
// package state — same DI pattern as invoice.ResolveAddressFunc/admin.IdentifyFunc.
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
func newHandler(store *invoice.Store, defaultTTL time.Duration, pool *pgxpool.Pool, getWalletConnectivity getWalletConnectivityFunc, buildVersion, apiAuthToken string, cancelInvoice cancelInvoiceFunc) *http.ServeMux {
	mux := http.NewServeMux()

	// POST /invoice mints an invoice and a wallet address, so it requires the
	// API bearer token. With no token configured it is disabled outright (503)
	// rather than left open. GET /invoice/{id} stays unauthenticated: the id is
	// an unguessable UUID, and a customer-facing checkout page needs to poll it.
	createInvoice := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Body-size cap: an unbounded request body is a memory-exhaustion
		// vector. A body over
		// the limit makes r.Body's next Read return an *http.MaxBytesError,
		// which json.NewDecoder surfaces as a normal Decode error below —
		// handled identically to any other malformed-body case, i.e. a
		// clean 400, never a panic/500.
		r.Body = http.MaxBytesReader(w, r.Body, maxInvoiceBodyBytes)

		var req createInvoiceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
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

		inv, created, err := store.CreateOrGet(r.Context(), req.OrderRef, req.AmountUTari, defaultTTL)
		if err != nil {
			if errors.Is(err, invoice.ErrOrderRefConflict) {
				writeError(w, http.StatusConflict, "order_ref already has an open invoice for a different amount")
				return
			}
			// Wallet address resolution failure (or any other Create failure) is
			// reported as a 502: the request was well-formed, but this gateway
			// could not complete it because an upstream dependency (the wallet)
			// failed. The real error (which may contain the wallet gRPC dial
			// address) is logged server-side only — task brief part 3, I4
			// security-boundaries persona — never returned verbatim to this
			// unauthenticated client.
			writeGenericError(w, http.StatusBadGateway, "create invoice", err, "failed to create invoice: an upstream dependency (the wallet) could not complete this request")
			return
		}

		// 201 for a new invoice, 200 when an existing open invoice for the same
		// order_ref and amount is returned (a retried request).
		status := http.StatusOK
		if created {
			status = http.StatusCreated
		}
		writeJSON(w, status, toInvoiceResponse(inv))
	})
	// POST /invoice/{id}/cancel closes an invoice nobody has paid (the store's
	// order was abandoned or cancelled). 200 with the invoice when it is now
	// cancelled (including when it already was); 409 with the invoice's actual
	// status when it has a payment against it or is otherwise closed.
	cancel := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(r.PathValue("id"))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid invoice id: "+err.Error())
			return
		}
		inv, err := cancelInvoice(r.Context(), id)
		switch {
		case err == nil:
			writeJSON(w, http.StatusOK, toInvoiceResponse(inv))
		case errors.Is(err, invoice.ErrNotFound):
			writeError(w, http.StatusNotFound, "invoice not found")
		case errors.Is(err, eventwatcher.ErrNotCancellable):
			writeError(w, http.StatusConflict, fmt.Sprintf("invoice is %q and cannot be cancelled: only an invoice with no payment seen can be", inv.Status))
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
		mux.Handle("POST /invoice", httpauth.RequireBearer(apiAuthToken, "taripay-api", createInvoice))
		mux.Handle("POST /invoice/{id}/cancel", httpauth.RequireBearer(apiAuthToken, "taripay-api", cancel))
	}

	mux.HandleFunc("GET /invoice/{id}", func(w http.ResponseWriter, r *http.Request) {
		idStr := r.PathValue("id")
		id, err := uuid.Parse(idStr)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid invoice id: "+err.Error())
			return
		}

		inv, err := store.GetByID(r.Context(), id)
		if err != nil {
			if errors.Is(err, invoice.ErrNotFound) {
				writeError(w, http.StatusNotFound, "invoice not found")
				return
			}
			// Any other GetByID failure is a genuine internal error (e.g. a
			// pgx/SQL-level failure) — same "log full detail server-side,
			// return a generic correlatable message" treatment as the
			// wallet failure above (task brief part 3, I4 security-
			// boundaries persona): a raw pgx/SQL error string must never
			// reach this unauthenticated client.
			writeGenericError(w, http.StatusInternalServerError, "fetch invoice", err, "failed to fetch invoice")
			return
		}

		writeJSON(w, http.StatusOK, toInvoiceResponse(inv))
	})

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		// No auth required (task brief part 4, I13/I27): this is an
		// infra-level liveness/readiness probe (e.g. a Docker HEALTHCHECK
		// or an orchestrator's readiness probe), not an admin route — see
		// docker/gateway/Dockerfile's HEALTHCHECK, which hits this route via
		// cmd/healthcheck's tiny standalone binary (distroless has no shell/
		// curl to do so directly).
		ctx, cancel := context.WithTimeout(r.Context(), healthCheckTimeout)
		defer cancel()

		walletConnected := false
		if getWalletConnectivity != nil {
			if resp, err := getWalletConnectivity(); err != nil {
				log.Printf("gateway: health: wallet connectivity check: %v", err)
			} else {
				walletConnected = resp.GetStatus() == tari_generated.CheckConnectivityResponse_Online
			}
		}

		dbConnected := false
		if pool != nil {
			if err := pool.Ping(ctx); err != nil {
				log.Printf("gateway: health: db ping: %v", err)
			} else {
				dbConnected = true
			}
		}

		status := http.StatusOK
		overall := "ok"
		if !walletConnected || !dbConnected {
			// 503, not 200 (task brief part 4's explicit requirement): an
			// orchestrator's health/readiness probe must actually reflect
			// readiness, not just "the HTTP listener answered".
			status = http.StatusServiceUnavailable
			overall = "unavailable"
		}

		writeJSON(w, status, healthResponse{
			Status:          overall,
			WalletConnected: walletConnected,
			DBConnected:     dbConnected,
			Version:         buildVersion,
		})
	})

	return mux
}
