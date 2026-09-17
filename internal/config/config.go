// Package config resolves this repo's process-wide configuration: the wallet gRPC
// address, the Postgres DSN, the HTTP listen address, the confirmation-depth
// threshold, and the invoice TTL.
//
// Resolution order for every field is CLI flag > env var > config file > default,
// following the pattern used by sibling repo go-tari-ootle-explorer's
// internal/config/config.go (see that package's doc comment) — AGENTS.md requires
// this repo match that precedent rather than inventing a new resolution order.
//
// Per AGENTS.md's "no static/hardcoded assumptions" rule, every field here is
// config-driven; the only genuine defaults are ones documented and cited below (either
// as a real upstream default, or explicitly flagged as an unconfirmed placeholder that
// the human project owner has not yet locked in).
package config

import (
	"fmt"
	"os"
	"strconv"

	"github.com/pelletier/go-toml/v2"
)

// DefaultWalletGRPCAddress matches minotari_console_wallet's own documented default
// gRPC bind address (grpc_address = "/ip4/127.0.0.1/tcp/18143" in the wallet's default
// config preset, common/config/presets/c_wallet.toml in tari-project/tari) — i.e. this
// is "point at a minotari_console_wallet started with no config overrides on this
// machine", not an arbitrary made-up port.
const DefaultWalletGRPCAddress = "127.0.0.1:18143"

// DefaultHTTPListenAddr is the address cmd/gateway listens on absent an override.
const DefaultHTTPListenAddr = ":8090"

// DefaultConfirmationDepth is a PLACEHOLDER, UNCONFIRMED default. It has not been
// validated against actual Tari testnet/mainnet block-time characteristics by the
// project owner (Alex) — it is a reasonable-sounding guess, nothing more. Override via
// TARIPAY_CONFIRMATION_DEPTH (or the -confirmation-depth flag) until a real value is
// set; do not treat this constant as settled guidance.
const DefaultConfirmationDepth = 3

// DefaultInvoiceTTLMinutes is a PLACEHOLDER, UNCONFIRMED default, same caveat as
// DefaultConfirmationDepth above: not yet confirmed with the project owner. Override
// via TARIPAY_INVOICE_TTL_MINUTES (or the -invoice-ttl-minutes flag) until a real value
// is set.
const DefaultInvoiceTTLMinutes = 30

// DefaultPaymentSettleGraceMinutes is a PLACEHOLDER, UNCONFIRMED default, same
// caveat as DefaultConfirmationDepth above: not yet confirmed with the project owner.
// It is how long past its expires_at an invoice stays open when a payment was first
// seen on time but has not confirmed yet. 60 minutes is a guess sized to cover slow
// confirmation, informed by one Esmeralda testnet run (2026-12-10) in which a
// payment took about 8 minutes from first seen to confirmed; it is not derived from
// Tari's confirmation rules. Override via TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES or
// payment_settle_grace_minutes in a config file. 0 disables the grace period.
const DefaultPaymentSettleGraceMinutes = 60

// DefaultOotleIndexerURL matches github.com/tari-project/ootle-go@v0.2.0's own
// transport.DefaultBaseURL — the Tari Ootle indexer's documented default REST API
// address (applications/tari_indexer/src/config.rs: api_listen_address =
// 127.0.0.1:18300, confirmed directly against that vendored dependency's
// transport/transport.go), i.e. "point at an indexer started with no config
// overrides on this machine", not an arbitrary made-up port — same precedent as
// DefaultWalletGRPCAddress above. See internal/ootlepay's package doc comment for
// the full ootle-go API research this dispatch performed.
const DefaultOotleIndexerURL = "http://127.0.0.1:18300"

// DefaultOotleNetwork matches ootle-go's own default network keyword
// (ootle.NetworkLocalNet) — i.e. "point at a local devnet" until a specific network
// is configured. Override via TARIPAY_OOTLE_NETWORK (e.g. "esmeralda") once pointed
// at a real network.
const DefaultOotleNetwork = "localnet"

// Env var names, following this org's <PROJECT>_<FIELD> convention (see
// go-tari-ootle-explorer's TARI_OOTLE_EXPLORER_* / this repo's TARIPAY_* prefix).
const (
	envConfigFile         = "TARIPAY_CONFIG_FILE"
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

	// Ootle L2 support env vars (task brief "Ootle L2 stablecoin/native-resource
	// payment support in taripay-gateway") — see Config's own doc comment on these
	// fields for why every one of them is optional (no hard Load()-time error).
	envOotleIndexerURL         = "TARIPAY_OOTLE_INDEXER_URL"
	envOotleNetwork            = "TARIPAY_OOTLE_NETWORK"
	envOotleMerchantAccount    = "TARIPAY_OOTLE_MERCHANT_ACCOUNT"
	envOotleOperatorFeeAccount = "TARIPAY_OOTLE_OPERATOR_FEE_ACCOUNT"
	envOotleOperatorSecret     = "TARIPAY_OOTLE_OPERATOR_SECRET"
	envOotleOperatorPublicKey  = "TARIPAY_OOTLE_OPERATOR_PUBLIC_KEY"
	envOotleRecoveryAccount    = "TARIPAY_OOTLE_RECOVERY_ACCOUNT"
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
	WalletGRPCAddress string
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

	// Ootle L2 support fields (task brief "Ootle L2 stablecoin/native-resource
	// payment support in taripay-gateway"). All optional — same "no default, not a
	// hard Load()-time error" treatment as WebhookCallbackURL/AdminAuthToken above:
	// Ootle support is an entirely optional, additive feature (see
	// internal/ootlepay's package doc comment and internal/db/migrations/
	// 0007_ootle_invoices), so an L1-only merchant configures none of this and sees
	// no behavior change whatsoever. cmd/gateway/main.go is responsible for
	// deciding what "not fully configured" means for wiring purposes (mirroring
	// how it already decides that for WebhookCallbackURL/AdminAuthToken); this
	// package only resolves the values.
	//
	// OotleIndexerURL/OotleNetwork have real, cited defaults (see
	// DefaultOotleIndexerURL/DefaultOotleNetwork above); the rest have none — they
	// are this specific merchant's own on-chain addresses/keys, which no default
	// could possibly guess correctly.
	OotleIndexerURL         string
	OotleNetwork            string
	OotleMerchantAccount    string // component_<hex>; where a successful Ootle payment is forwarded
	OotleOperatorFeeAccount string // component_<hex>; pays the µTari fee for operator-signed txs (sweep)
	OotleOperatorSecret     string // hex secret key signing operator-initiated txs — a genuine secret, same treatment as WebhookHMACSecret/PostgresDSN (see Flags' doc comment: no CLI flag)
	OotleOperatorPublicKey  string // hex public key committed into each invoice's on-chain `operator` field
	OotleRecoveryAccount    string // component_<hex>; where internal/admin's sweep action forwards trapdoor-held funds
}

// Flags holds every CLI-flag-shaped override this package accepts. Callers (cmd/*
// binaries) populate this from their own flag.FlagSet after parsing; this package
// deliberately doesn't own flag registration, so it stays testable without any actual
// command-line plumbing.
//
// ConfirmationDepth/InvoiceTTLMinutes are pointers rather than plain ints so an unset
// flag (zero value 0) can be distinguished from an explicit "0" override — a plain int
// would make "flag not passed" indistinguishable from "flag explicitly set to 0" and
// therefore always win over env/file/default.
//
// PostgresDSN/WebhookHMACSecret (the I3 security-boundaries fix, task brief part 3):
// these two fields remain here — this package still resolves them at flag > env >
// file > default precedence like every other field, and any caller (including this
// package's own tests) can still set them programmatically — but cmd/gateway/main.go
// deliberately no longer registers an actual `-postgres-dsn`/`-webhook-hmac-secret`
// CLI flag.String(...) to populate them from: a CLI flag's value is visible in
// /proc/<pid>/cmdline, `ps`, and shell history, which is a real exposure for two
// genuinely secret values, when the env var and config-file paths already cover the
// same need with none of that exposure. Left as plain (non-pointer) strings — unlike
// ConfirmationDepth/InvoiceTTLMinutes above — since "" is already exactly the right
// "not set" sentinel for both (see Config's own doc comment: neither has a hard
// Load()-time-required default, so there's no ambiguity a pointer would need to
// resolve).
type Flags struct {
	ConfigFile                string
	WalletGRPCAddress         string
	PostgresDSN               string
	HTTPListenAddr            string
	ConfirmationDepth         *int
	InvoiceTTLMinutes         *int
	PaymentSettleGraceMinutes *int
	WebhookCallbackURL        string
	WebhookHMACSecret         string
	AdminAuthToken            string

	// Ootle L2 support fields, mirroring Config's own fields above.
	// OotleOperatorSecret follows PostgresDSN/WebhookHMACSecret's exact precedent
	// (see this struct's existing doc comment on those two fields): this package
	// still resolves it at flag > env > file > default precedence like every other
	// field, but cmd/gateway/main.go deliberately does not register an actual CLI
	// flag for it, for the same /proc/<pid>/cmdline exposure reason.
	OotleIndexerURL         string
	OotleNetwork            string
	OotleMerchantAccount    string
	OotleOperatorFeeAccount string
	OotleOperatorSecret     string
	OotleOperatorPublicKey  string
	OotleRecoveryAccount    string
}

// fileConfig is the raw shape decoded from an optional TOML config file. A config file
// is only read if Flags.ConfigFile or TARIPAY_CONFIG_FILE is set — there is no implicit
// default config file path, per AGENTS.md's rule against hardcoded/implicit infra
// assumptions.
type fileConfig struct {
	WalletGRPCAddress         string `toml:"wallet_grpc_address"`
	PostgresDSN               string `toml:"postgres_dsn"`
	HTTPListenAddr            string `toml:"http_listen_addr"`
	ConfirmationDepth         *int   `toml:"confirmation_depth"`
	InvoiceTTLMinutes         *int   `toml:"invoice_ttl_minutes"`
	PaymentSettleGraceMinutes *int   `toml:"payment_settle_grace_minutes"`
	WebhookCallbackURL        string `toml:"webhook_callback_url"`
	WebhookHMACSecret         string `toml:"webhook_hmac_secret"`
	AdminAuthToken            string `toml:"admin_auth_token"`
	APIAuthToken              string `toml:"api_auth_token"`

	OotleIndexerURL         string `toml:"ootle_indexer_url"`
	OotleNetwork            string `toml:"ootle_network"`
	OotleMerchantAccount    string `toml:"ootle_merchant_account"`
	OotleOperatorFeeAccount string `toml:"ootle_operator_fee_account"`
	OotleOperatorSecret     string `toml:"ootle_operator_secret"`
	OotleOperatorPublicKey  string `toml:"ootle_operator_public_key"`
	OotleRecoveryAccount    string `toml:"ootle_recovery_account"`
}

// Load resolves a Config from flags, env vars, an optional TOML config file, and this
// package's defaults, in that precedence order for every field.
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
		if err := toml.Unmarshal(raw, &file); err != nil {
			return nil, fmt.Errorf("config: parse %s: %w", configPath, err)
		}
	}

	walletAddr := firstNonEmpty(flags.WalletGRPCAddress, os.Getenv(envWalletGRPCAddress), file.WalletGRPCAddress, DefaultWalletGRPCAddress)
	httpAddr := firstNonEmpty(flags.HTTPListenAddr, os.Getenv(envHTTPListenAddr), file.HTTPListenAddr, DefaultHTTPListenAddr)

	postgresDSN := firstNonEmpty(flags.PostgresDSN, os.Getenv(envPostgresDSN), file.PostgresDSN)
	if postgresDSN == "" {
		return nil, fmt.Errorf(
			"config: postgres DSN is required — set the -postgres-dsn flag, %s, or postgres_dsn in a config file (no default is provided; see AGENTS.md)",
			envPostgresDSN,
		)
	}

	confirmationDepth, err := firstNonZeroIntWithEnv(flags.ConfirmationDepth, envConfirmationDepth, file.ConfirmationDepth, DefaultConfirmationDepth)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", envConfirmationDepth, err)
	}

	invoiceTTLMinutes, err := firstNonZeroIntWithEnv(flags.InvoiceTTLMinutes, envInvoiceTTLMinutes, file.InvoiceTTLMinutes, DefaultInvoiceTTLMinutes)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", envInvoiceTTLMinutes, err)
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

	webhookCallbackURL := firstNonEmpty(flags.WebhookCallbackURL, os.Getenv(envWebhookCallbackURL), file.WebhookCallbackURL)
	webhookHMACSecret := firstNonEmpty(flags.WebhookHMACSecret, os.Getenv(envWebhookHMACSecret), file.WebhookHMACSecret)

	// AdminAuthToken: same "no default, not a hard Load()-time error" treatment
	// as the webhook fields above — see this package's Config doc comment for
	// why cmd/gateway (not this package) enforces the stricter
	// "don't register the admin routes at all if unset" behavior.
	adminAuthToken := firstNonEmpty(flags.AdminAuthToken, os.Getenv(envAdminAuthToken), file.AdminAuthToken)

	// Ootle L2 support fields (task brief "Ootle L2 stablecoin/native-resource
	// payment support in taripay-gateway") — see Config's own doc comment: every
	// field here is optional, none is a hard Load()-time error.
	ootleIndexerURL := firstNonEmpty(flags.OotleIndexerURL, os.Getenv(envOotleIndexerURL), file.OotleIndexerURL, DefaultOotleIndexerURL)
	ootleNetwork := firstNonEmpty(flags.OotleNetwork, os.Getenv(envOotleNetwork), file.OotleNetwork, DefaultOotleNetwork)
	ootleMerchantAccount := firstNonEmpty(flags.OotleMerchantAccount, os.Getenv(envOotleMerchantAccount), file.OotleMerchantAccount)
	ootleOperatorFeeAccount := firstNonEmpty(flags.OotleOperatorFeeAccount, os.Getenv(envOotleOperatorFeeAccount), file.OotleOperatorFeeAccount)
	ootleOperatorSecret := firstNonEmpty(flags.OotleOperatorSecret, os.Getenv(envOotleOperatorSecret), file.OotleOperatorSecret)
	ootleOperatorPublicKey := firstNonEmpty(flags.OotleOperatorPublicKey, os.Getenv(envOotleOperatorPublicKey), file.OotleOperatorPublicKey)
	ootleRecoveryAccount := firstNonEmpty(flags.OotleRecoveryAccount, os.Getenv(envOotleRecoveryAccount), file.OotleRecoveryAccount)

	return &Config{
		WalletGRPCAddress:         walletAddr,
		PostgresDSN:               postgresDSN,
		HTTPListenAddr:            httpAddr,
		ConfirmationDepth:         confirmationDepth,
		InvoiceTTLMinutes:         invoiceTTLMinutes,
		PaymentSettleGraceMinutes: settleGraceMinutes,
		WebhookCallbackURL:        webhookCallbackURL,
		WebhookHMACSecret:         webhookHMACSecret,
		AdminAuthToken:            adminAuthToken,
		APIAuthToken:              firstNonEmpty(os.Getenv(envAPIAuthToken), file.APIAuthToken),

		OotleIndexerURL:         ootleIndexerURL,
		OotleNetwork:            ootleNetwork,
		OotleMerchantAccount:    ootleMerchantAccount,
		OotleOperatorFeeAccount: ootleOperatorFeeAccount,
		OotleOperatorSecret:     ootleOperatorSecret,
		OotleOperatorPublicKey:  ootleOperatorPublicKey,
		OotleRecoveryAccount:    ootleRecoveryAccount,
	}, nil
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
