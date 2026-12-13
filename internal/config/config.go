// Package config resolves this repo's process-wide configuration: the Tari network,
// the wallet gRPC address, the Postgres DSN, the HTTP listen address, the
// confirmation-depth threshold, the invoice TTL, webhook and auth secrets, and the
// optional Ootle settings.
//
// Resolution order for every field is CLI flag > env var > config file > default,
// following the pattern used by sibling repo go-tari-ootle-explorer's
// internal/config/config.go (see that package's doc comment) — AGENTS.md requires
// this repo match that precedent rather than inventing a new resolution order.
// Some settings have no CLI flag (see Flags for the list); for them the order
// starts at the env var. A config file key the gateway does not know is an error,
// so a misspelling cannot silently leave a setting at its default (misspelled env
// vars are reported by UnknownEnvVars).
//
// Per AGENTS.md's "no static/hardcoded assumptions" rule, every field here is
// config-driven; the only genuine defaults are ones documented and cited below (either
// as a real upstream default, a value the project owner chose, or explicitly flagged
// as an unconfirmed placeholder that the project owner has not yet locked in).
package config

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"

	"github.com/Jagtech-Services/taripay-gateway/internal/safeurl"
)

// DefaultWalletGRPCAddress matches minotari_console_wallet's own documented default
// gRPC bind address (grpc_address = "/ip4/127.0.0.1/tcp/18143" in the wallet's default
// config preset, common/config/presets/c_wallet.toml in tari-project/tari) — i.e. this
// is "point at a minotari_console_wallet started with no config overrides on this
// machine", not an arbitrary made-up port.
const DefaultWalletGRPCAddress = "127.0.0.1:18143"

// DefaultHTTPListenAddr is the address cmd/gateway listens on absent an override:
// port 8090 on the loopback interface only. The gateway speaks plain HTTP and
// relies on a reverse proxy for TLS and for keeping /admin and /health private, so
// by default nothing but a proxy on the same machine can reach it. (It used to be
// ":8090", every interface, so a gateway run outside Docker without the setting
// was open to the network, going around the proxy.) The Docker image sets
// TARIPAY_HTTP_LISTEN_ADDR=:8090 itself, because a published container port is
// forwarded to the container's network address, never to its loopback address
// (docker/gateway/Dockerfile).
const DefaultHTTPListenAddr = "127.0.0.1:8090"

// DefaultConfirmationDepth is how many confirmations a layer-1 payment needs
// before the gateway counts it as confirmed, the block holding the payment being
// the first. 10 was chosen by the project owner (Alex) on 2026-12-11. The gateway
// counts this itself against the wallet's chain height (see
// eventwatcher.Watcher.WithConfirmationDepth); the wallet's own confirmation
// setting does not shorten it. Override via TARIPAY_CONFIRMATION_DEPTH, the
// -confirmation-depth flag, or confirmation_depth in a config file (minimum 1).
const DefaultConfirmationDepth = 10

// DefaultInvoiceTTLMinutes is how long a new invoice can be paid. 30 minutes was
// confirmed by the project owner (Alex) on 2026-12-11. Override via
// TARIPAY_INVOICE_TTL_MINUTES, the -invoice-ttl-minutes flag, or
// invoice_ttl_minutes in a config file (minimum 1: an invoice must be payable for
// some time after it is created; for the maximum see checkFitsDuration).
const DefaultInvoiceTTLMinutes = 30

// DefaultPaymentSettleGraceMinutes is how long past its expires_at an invoice
// stays open when a payment was first seen on time but has not confirmed yet. 60
// minutes was confirmed by the project owner (Alex) on 2026-12-11; it comfortably
// covers DefaultConfirmationDepth blocks at Tari's two-minute target block time.
// Override via TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES or
// payment_settle_grace_minutes in a config file (no flag). 0 disables the grace
// period; for the maximum see checkFitsDuration. Config.Warnings flags a grace
// period too short for the configured depth.
const DefaultPaymentSettleGraceMinutes = 60

// DefaultOotleResourceAddress is the Ootle network's native Tari resource
// (STEALTH_TARI_RESOURCE_ADDRESS in tari-ootle
// crates/template_lib_types/src/constants.rs; go-tari-grpc-lib's
// ootle.NativeTariResourceAddress), whose smallest unit is the microtari. It is
// what Ootle invoices are paid in unless TARIPAY_OOTLE_RESOURCE_ADDRESS /
// ootle_resource_address names another resource.
const DefaultOotleResourceAddress = ootle.NativeTariResourceAddress

// DefaultOotlePollSeconds is how often the gateway asks the Ootle wallet daemon
// for received payments. 15 seconds was confirmed by the project owner (Alex) on
// 2026-12-11: it keeps a customer's wait short without hammering the wallet.
// Override via TARIPAY_OOTLE_POLL_SECONDS or ootle_poll_seconds in a config file.
const DefaultOotlePollSeconds = 15

// Env var names, following this org's <PROJECT>_<FIELD> convention (see
// go-tari-ootle-explorer's TARI_OOTLE_EXPLORER_* / this repo's TARIPAY_* prefix).
const (
	envConfigFile         = "TARIPAY_CONFIG_FILE"
	envNetwork            = "TARIPAY_NETWORK"
	envWalletGRPCAddress  = "TARIPAY_WALLET_GRPC_ADDR"
	envPostgresDSN        = "TARIPAY_POSTGRES_DSN"
	envHTTPListenAddr     = "TARIPAY_HTTP_LISTEN_ADDR"
	envConfirmationDepth  = "TARIPAY_CONFIRMATION_DEPTH"
	envInvoiceTTLMinutes  = "TARIPAY_INVOICE_TTL_MINUTES"
	envSettleGraceMinutes = "TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES"
	envWebhookCallbackURL = "TARIPAY_WEBHOOK_CALLBACK_URL"
	envWebhookHMACSecret  = "TARIPAY_WEBHOOK_HMAC_SECRET"
	envAdminAuthToken     = "TARIPAY_ADMIN_AUTH_TOKEN"
	envAPIAuthToken       = "TARIPAY_API_AUTH_TOKEN"

	envWalletGRPCUsername      = "TARIPAY_WALLET_GRPC_USERNAME"
	envWalletGRPCPassword      = "TARIPAY_WALLET_GRPC_PASSWORD"
	envWalletGRPCTLSCAFile     = "TARIPAY_WALLET_GRPC_TLS_CA_FILE"
	envWalletGRPCTLSServerName = "TARIPAY_WALLET_GRPC_TLS_SERVER_NAME"

	envOotleWalletdURL      = "TARIPAY_OOTLE_WALLETD_URL"
	envOotleWalletdAPIKey   = "TARIPAY_OOTLE_WALLETD_API_KEY"
	envOotleAccount         = "TARIPAY_OOTLE_ACCOUNT"
	envOotleResourceAddress = "TARIPAY_OOTLE_RESOURCE_ADDRESS"
	envOotlePollSeconds     = "TARIPAY_OOTLE_POLL_SECONDS"
)

// Config is the fully-resolved, ready-to-use configuration.
//
// WebhookCallbackURL/WebhookHMACSecret (Phase 1b) have no default — unlike
// PostgresDSN, an unset value here is NOT a hard error at Load() time: invoice
// creation/lookup must keep working standalone even if the merchant hasn't wired up
// webhook delivery yet. cmd/gateway is responsible for logging a warning (not
// failing startup) when either is empty, per the task brief.
//
// AdminAuthToken (the S1/I19 admin-auth fix) also has no default and is also not a
// hard Load()-time error when unset — but it is treated more strictly than
// WebhookCallbackURL/WebhookHMACSecret at the cmd/gateway call site: an unset
// AdminAuthToken means the admin routes (/admin, /admin/invoices,
// /admin/webhooks/{id}/retry) must not be registered on the mux AT ALL (so they 404
// rather than silently running unauthenticated), not just "warn and keep going" like
// the webhook fields. See cmd/gateway/main.go's admin-route wiring for that
// enforcement; this package only resolves the value.
type Config struct {
	// ConfigFile is the TOML file the configuration was read from, "" if none.
	ConfigFile string
	// Network is the Tari network every wallet the gateway uses must be on (one
	// of Networks); see DefaultNetwork. Each address a wallet hands out for an
	// invoice is checked against it.
	Network           string
	WalletGRPCAddress string

	// How the gateway connects to the layer-1 wallet's gRPC server. By default it
	// sends no credentials and does not use TLS, which matches the wallet's own
	// defaults: WalletConfig::default() sets grpc_authentication to
	// GrpcAuthentication::None and grpc_tls_enabled to false (tari-project/tari
	// base_layer/wallet/src/config.rs, checked at v6.3.0 and on the development
	// branch). That is safe only while the wallet's port is reachable from the
	// gateway's own host alone; Warnings says when it is not. See the README,
	// "Securing the wallet connection".
	//
	// WalletGRPCUsername and WalletGRPCPassword are the username and password of
	// the wallet's grpc_authentication setting. When they are set the gateway sends
	// them on every call, as HTTP Basic credentials in the authorization metadata.
	// Both or neither must be set (see checkWalletGRPCCredentials). The password is
	// a secret: env var or config file only, never a CLI flag.
	WalletGRPCUsername string
	WalletGRPCPassword string
	// WalletGRPCTLSCAFile is a PEM file of CA certificates. When it is set the
	// gateway connects with TLS and accepts only a wallet certificate issued by one
	// of them (the system's CA store is not used); when it is empty the connection
	// is plaintext. For a wallet set up with its create-tls-certs command this is
	// the wallet_ca.pem that command writes.
	WalletGRPCTLSCAFile string
	// WalletGRPCTLSServerName is the name the wallet's certificate must carry. With
	// TLS on it defaults to the host in WalletGRPCAddress, the name gRPC itself
	// would check; it is empty with TLS off. A wallet certificate from
	// create-tls-certs names only localhost, 127.0.0.1 and 0.0.0.0, so a wallet
	// reached by any other name needs this set to localhost.
	WalletGRPCTLSServerName string

	PostgresDSN       string
	HTTPListenAddr    string
	ConfirmationDepth int
	InvoiceTTLMinutes int
	// PaymentSettleGraceMinutes: see DefaultPaymentSettleGraceMinutes.
	PaymentSettleGraceMinutes int
	WebhookCallbackURL        string
	WebhookHMACSecret         string
	AdminAuthToken            string
	// APIAuthToken is the shared bearer token the store's plugin must send to
	// create invoices (POST /invoice). No default. Like PostgresDSN and
	// WebhookHMACSecret it is env-var/config-file only, never a CLI flag. If it
	// is unset, invoice creation is disabled (the endpoint answers 503) rather
	// than left open: anyone who could reach the port could otherwise mint
	// invoices and wallet addresses.
	APIAuthToken string

	// Ootle (layer 2) invoices. They are off unless OotleWalletdURL is set: it is
	// the JSON-RPC address of the merchant's own tari_ootle_walletd (for example
	// http://127.0.0.1:5100). There is no default, so a layer-1-only deployment is
	// unaffected.
	OotleWalletdURL string
	// OotleWalletdAPIKey is a wallet daemon API key the gateway sends as a bearer
	// token. Env var or config file only, never a CLI flag. If it is empty the
	// gateway asks the daemon for short-lived read-only tokens instead, which only
	// works against a daemon running with authentication "none".
	OotleWalletdAPIKey string
	// OotleAccount is the name of the wallet account that receives payments.
	// Empty means the wallet's default account.
	OotleAccount string
	// OotleResourceAddress: see DefaultOotleResourceAddress. Load returns it in the
	// form the wallet daemon lists resources in, whichever form it was set in
	// (ootleResourceAddress).
	OotleResourceAddress string
	// OotlePollSeconds: see DefaultOotlePollSeconds.
	OotlePollSeconds int
}

// Flags holds every CLI-flag-shaped override this package accepts. Callers (cmd/*
// binaries) populate this from their own flag.FlagSet after parsing; this package
// deliberately doesn't own flag registration, so it stays testable without any actual
// command-line plumbing.
//
// ConfirmationDepth/InvoiceTTLMinutes are pointers rather than plain ints so an unset
// flag (zero value 0) can be distinguished from an explicit "0" override — a plain int
// would make "flag not passed" indistinguishable from "flag explicitly set to 0" and
// therefore always win over env/file/default. cmd/gateway sets them only for flags
// that were actually given on the command line.
//
// Not every field has a real CLI flag. cmd/gateway registers -config, -network,
// -wallet-grpc-addr, -wallet-grpc-username, -wallet-grpc-tls-ca-file,
// -wallet-grpc-tls-server-name, -http-addr, -confirmation-depth,
// -invoice-ttl-minutes, -webhook-callback-url, -admin-auth-token and
// -ootle-walletd-url. The wallet gRPC password, like the API token and the Ootle
// API key, has no field here at all, so it cannot be given as a flag even by
// mistake. PaymentSettleGraceMinutes has no flag. PostgresDSN and WebhookHMACSecret
// deliberately have none either: a CLI flag's value is visible in
// /proc/<pid>/cmdline, `ps`, and shell history, which is a real exposure for two
// genuinely secret values, when the env var and config-file paths already cover the
// same need with none of that exposure. The fields stay here so callers (including
// this package's own tests) can still set them programmatically, at flag > env >
// file > default precedence like every other field. They are plain strings because
// "" is already the right "not set" sentinel for both.
type Flags struct {
	ConfigFile                string
	Network                   string
	WalletGRPCAddress         string
	WalletGRPCUsername        string
	WalletGRPCTLSCAFile       string
	WalletGRPCTLSServerName   string
	PostgresDSN               string
	HTTPListenAddr            string
	ConfirmationDepth         *int
	InvoiceTTLMinutes         *int
	PaymentSettleGraceMinutes *int
	WebhookCallbackURL        string
	WebhookHMACSecret         string
	AdminAuthToken            string
	OotleWalletdURL           string
}

// fileConfig is the raw shape decoded from an optional TOML config file. A config file
// is only read if Flags.ConfigFile or TARIPAY_CONFIG_FILE is set — there is no implicit
// default config file path, per AGENTS.md's rule against hardcoded/implicit infra
// assumptions.
type fileConfig struct {
	Network                   string `toml:"network"`
	WalletGRPCAddress         string `toml:"wallet_grpc_address"`
	WalletGRPCUsername        string `toml:"wallet_grpc_username"`
	WalletGRPCPassword        string `toml:"wallet_grpc_password"`
	WalletGRPCTLSCAFile       string `toml:"wallet_grpc_tls_ca_file"`
	WalletGRPCTLSServerName   string `toml:"wallet_grpc_tls_server_name"`
	PostgresDSN               string `toml:"postgres_dsn"`
	HTTPListenAddr            string `toml:"http_listen_addr"`
	ConfirmationDepth         *int   `toml:"confirmation_depth"`
	InvoiceTTLMinutes         *int   `toml:"invoice_ttl_minutes"`
	PaymentSettleGraceMinutes *int   `toml:"payment_settle_grace_minutes"`
	WebhookCallbackURL        string `toml:"webhook_callback_url"`
	WebhookHMACSecret         string `toml:"webhook_hmac_secret"`
	AdminAuthToken            string `toml:"admin_auth_token"`
	APIAuthToken              string `toml:"api_auth_token"`
	OotleWalletdURL           string `toml:"ootle_walletd_url"`
	OotleWalletdAPIKey        string `toml:"ootle_walletd_api_key"`
	OotleAccount              string `toml:"ootle_account"`
	OotleResourceAddress      string `toml:"ootle_resource_address"`
	OotlePollSeconds          *int   `toml:"ootle_poll_seconds"`
}

// Load resolves a Config from flags, env vars, an optional TOML config file, and this
// package's defaults, in that precedence order for every field. A key in the config
// file that is not one of the documented settings is an error.
//
// PostgresDSN has no real default (see AGENTS.md: "must error clearly if unset in a
// non-test context") — if it resolves to empty after checking every source, Load
// returns an error rather than silently falling back to some hardcoded connection
// string that would almost certainly point at the wrong database.
func Load(flags Flags) (*Config, error) {
	var file fileConfig

	configPath := firstNonEmpty(flags.ConfigFile, os.Getenv(envConfigFile))
	if configPath != "" {
		raw, err := os.ReadFile(configPath)
		if err != nil {
			return nil, fmt.Errorf("config: read %s: %w", configPath, err)
		}
		if err := decodeConfigFile(raw, &file); err != nil {
			return nil, fmt.Errorf("config: parse %s: %w", configPath, err)
		}
	}

	network := strings.ToLower(strings.TrimSpace(firstNonEmpty(flags.Network, os.Getenv(envNetwork), file.Network, DefaultNetwork)))
	if !validNetwork(network) {
		return nil, fmt.Errorf("config: %s: unknown network %q, want one of %s", envNetwork, network, networkList())
	}

	walletAddr := firstNonEmpty(flags.WalletGRPCAddress, os.Getenv(envWalletGRPCAddress), file.WalletGRPCAddress, DefaultWalletGRPCAddress)
	wallet, err := resolveWalletGRPC(flags, file, walletAddr)
	if err != nil {
		return nil, err
	}
	httpAddr := firstNonEmpty(flags.HTTPListenAddr, os.Getenv(envHTTPListenAddr), file.HTTPListenAddr, DefaultHTTPListenAddr)

	postgresDSN := firstNonEmpty(flags.PostgresDSN, os.Getenv(envPostgresDSN), file.PostgresDSN)
	if postgresDSN == "" {
		return nil, fmt.Errorf(
			"config: postgres DSN is required — set %s or postgres_dsn in a config file (it has no default, and deliberately no command-line flag, because a flag's value is visible in the process list)",
			envPostgresDSN,
		)
	}

	confirmationDepth, err := firstNonZeroIntWithEnv(flags.ConfirmationDepth, envConfirmationDepth, file.ConfirmationDepth, DefaultConfirmationDepth)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", envConfirmationDepth, err)
	}
	if confirmationDepth < 1 {
		return nil, fmt.Errorf("config: %s: must be at least 1, got %d", envConfirmationDepth, confirmationDepth)
	}

	invoiceTTLMinutes, err := firstNonZeroIntWithEnv(flags.InvoiceTTLMinutes, envInvoiceTTLMinutes, file.InvoiceTTLMinutes, DefaultInvoiceTTLMinutes)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", envInvoiceTTLMinutes, err)
	}
	if invoiceTTLMinutes < 1 {
		return nil, fmt.Errorf("config: %s: must be at least 1, got %d", envInvoiceTTLMinutes, invoiceTTLMinutes)
	}
	if err := checkFitsDuration(envInvoiceTTLMinutes, invoiceTTLMinutes, time.Minute, "minutes"); err != nil {
		return nil, err
	}

	// WebhookCallbackURL/WebhookHMACSecret: no default, and deliberately NOT
	// validated as required here (contrast PostgresDSN above) — see this
	// package's Config doc comment: cmd/gateway must still start and serve
	// invoice creation/lookup with webhook delivery unconfigured, only warning
	// (not failing) when either is empty.
	settleGraceMinutes, err := firstNonZeroIntWithEnv(flags.PaymentSettleGraceMinutes, envSettleGraceMinutes, file.PaymentSettleGraceMinutes, DefaultPaymentSettleGraceMinutes)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", envSettleGraceMinutes, err)
	}
	if settleGraceMinutes < 0 {
		return nil, fmt.Errorf("config: %s: must not be negative, got %d", envSettleGraceMinutes, settleGraceMinutes)
	}
	if err := checkFitsDuration(envSettleGraceMinutes, settleGraceMinutes, time.Minute, "minutes"); err != nil {
		return nil, err
	}

	webhookCallbackURL := firstNonEmpty(flags.WebhookCallbackURL, os.Getenv(envWebhookCallbackURL), file.WebhookCallbackURL)
	webhookHMACSecret := firstNonEmpty(flags.WebhookHMACSecret, os.Getenv(envWebhookHMACSecret), file.WebhookHMACSecret)

	// AdminAuthToken: same "no default, not a hard Load()-time error" treatment
	// as the webhook fields above — see this package's Config doc comment for
	// why cmd/gateway (not this package) enforces the stricter
	// "don't register the admin routes at all if unset" behavior.
	adminAuthToken := firstNonEmpty(flags.AdminAuthToken, os.Getenv(envAdminAuthToken), file.AdminAuthToken)

	ootlePollSeconds, err := firstNonZeroIntWithEnv(nil, envOotlePollSeconds, file.OotlePollSeconds, DefaultOotlePollSeconds)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", envOotlePollSeconds, err)
	}
	if ootlePollSeconds < 1 {
		return nil, fmt.Errorf("config: %s: must be at least 1, got %d", envOotlePollSeconds, ootlePollSeconds)
	}
	if err := checkFitsDuration(envOotlePollSeconds, ootlePollSeconds, time.Second, "seconds"); err != nil {
		return nil, err
	}
	ootleWalletdURL := firstNonEmpty(flags.OotleWalletdURL, os.Getenv(envOotleWalletdURL), file.OotleWalletdURL)
	if err := checkOotleWalletdURL(ootleWalletdURL); err != nil {
		return nil, err
	}
	ootleResource, err := ootleResourceAddress(firstNonEmpty(os.Getenv(envOotleResourceAddress), file.OotleResourceAddress, DefaultOotleResourceAddress))
	if err != nil {
		return nil, err
	}

	return &Config{
		ConfigFile:                configPath,
		Network:                   network,
		WalletGRPCAddress:         walletAddr,
		WalletGRPCUsername:        wallet.username,
		WalletGRPCPassword:        wallet.password,
		WalletGRPCTLSCAFile:       wallet.caFile,
		WalletGRPCTLSServerName:   wallet.serverName,
		PostgresDSN:               postgresDSN,
		HTTPListenAddr:            httpAddr,
		ConfirmationDepth:         confirmationDepth,
		InvoiceTTLMinutes:         invoiceTTLMinutes,
		PaymentSettleGraceMinutes: settleGraceMinutes,
		WebhookCallbackURL:        webhookCallbackURL,
		WebhookHMACSecret:         webhookHMACSecret,
		AdminAuthToken:            adminAuthToken,
		APIAuthToken:              firstNonEmpty(os.Getenv(envAPIAuthToken), file.APIAuthToken),
		OotleWalletdURL:           ootleWalletdURL,
		OotleWalletdAPIKey:        firstNonEmpty(os.Getenv(envOotleWalletdAPIKey), file.OotleWalletdAPIKey),
		OotleAccount:              firstNonEmpty(os.Getenv(envOotleAccount), file.OotleAccount),
		OotleResourceAddress:      ootleResource,
		OotlePollSeconds:          ootlePollSeconds,
	}, nil
}

// checkOotleWalletdURL checks a set Ootle wallet daemon URL at startup: an absolute
// http:// or https:// URL with a host and no query, since the client appends
// "/json_rpc" to it (safeurl.ParseHTTP also refuses a fragment and an "@" after the
// host). Otherwise the first request failed, and net/url's error, which quotes part
// of the URL and with it any password, went to the log every poll and to GET
// /health. The error never repeats the URL.
func checkOotleWalletdURL(raw string) error {
	if raw == "" {
		return nil
	}
	u, err := safeurl.ParseHTTP(raw)
	if err == nil && (u.RawQuery != "" || u.ForceQuery) {
		err = errors.New("must not have a query (?...): the gateway appends /json_rpc to it")
	}
	if err != nil {
		return fmt.Errorf("config: %s %v; set it to the wallet daemon's JSON-RPC address, for example http://127.0.0.1:5100", envOotleWalletdURL, err)
	}
	return nil
}

// ootleResourceAddress checks the configured Ootle resource and returns it in the
// form the wallet daemon lists outputs' resources in ("resource_" and 64
// lower-case hex digits; ootle.CanonicalResourceAddress). The daemon accepts the
// key without the prefix, or in upper-case hex, so such a setting worked when the
// gateway only passed it on. But the gateway also compares every output's
// resource with it, and spelled differently from the daemon's listing it would
// match none: every Ootle payment would be recorded as not counted. Anything that
// is not a resource address in any spelling is refused, as the daemon would refuse
// it on every poll. A resource address is not a secret, so the error quotes it.
func ootleResourceAddress(raw string) (string, error) {
	canonical, err := ootle.CanonicalResourceAddress(raw)
	if err != nil {
		return "", fmt.Errorf("config: %s (ootle_resource_address): %q is not an Ootle resource address: want resource_ followed by 64 hex digits, for example the native Tari resource %s", envOotleResourceAddress, raw, DefaultOotleResourceAddress)
	}
	return canonical, nil
}

// decodeConfigFile decodes a TOML config file into file, refusing any key that is
// not a known setting. The error names each unknown key and its line, never a
// value: a misspelled secret's value must not reach the log.
func decodeConfigFile(raw []byte, file *fileConfig) error {
	err := toml.NewDecoder(bytes.NewReader(raw)).DisallowUnknownFields().Decode(file)
	var strict *toml.StrictMissingError
	if !errors.As(err, &strict) {
		return err
	}
	keys := make([]string, 0, len(strict.Errors))
	for _, e := range strict.Errors {
		line, _ := e.Position()
		keys = append(keys, fmt.Sprintf("%q (line %d)", strings.Join(e.Key(), "."), line))
	}
	return fmt.Errorf("unknown setting(s) %s: check the spelling against the configuration table in the README", strings.Join(keys, ", "))
}

// checkFitsDuration returns an error naming env when v units of unit are longer
// than a Go time.Duration can hold (about 292 years). The gateway turns the
// invoice TTL, the settle grace period and the Ootle poll interval into a
// time.Duration, and a larger value would wrap around to a negative one: every
// invoice would be created already expired, the grace period would end before
// the invoice did, or the poll loop would panic. This is a technical limit, not a
// policy choice; a lower, business-sensible maximum is for the project owner to
// decide.
func checkFitsDuration(env string, v int, unit time.Duration, unitName string) error {
	limit := int64(math.MaxInt64 / unit)
	if int64(v) > limit {
		return fmt.Errorf("config: %s: must be at most %d %s (about 292 years, the longest time span the gateway can represent), got %d", env, limit, unitName, v)
	}
	return nil
}

// firstNonEmpty returns the first non-empty string in vals, or "" if all are empty.
func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// firstNonZeroIntWithEnv resolves an int field in flag > env > file > default order.
// flagVal and fileVal are pointers so "not set" (nil) is distinguishable from an
// explicit 0. envName is parsed with strconv.Atoi if non-empty; a malformed env var
// value is a hard error rather than a silent fallback to the default.
func firstNonZeroIntWithEnv(flagVal *int, envName string, fileVal *int, def int) (int, error) {
	if flagVal != nil {
		return *flagVal, nil
	}
	if raw := os.Getenv(envName); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil {
			return 0, fmt.Errorf("invalid integer %q: %w", raw, err)
		}
		return v, nil
	}
	if fileVal != nil {
		return *fileVal, nil
	}
	return def, nil
}
