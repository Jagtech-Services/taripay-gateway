package config

import (
	"fmt"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"

	"github.com/Jagtech-Services/taripay-gateway/internal/safeurl"
)

// MinSecretLength is the length below which Warnings calls the admin token, the
// API token, the webhook HMAC secret or the wallet gRPC password weak. 32 random
// characters put a secret out of reach of online guessing against the admin UI, the
// invoice API and the wallet's gRPC port, and of offline guessing from one captured
// webhook signature.
//
// PROVISIONAL VALUE, not yet confirmed by the project owner (Alex). A shorter
// secret is only warned about, not refused.
const MinSecretLength = 32

// targetBlockMinutes is Tari's two-minute average target block time, the figure
// DefaultPaymentSettleGraceMinutes is also based on.
const targetBlockMinutes = 2

// slowBlockMarginPercent is the allowance, on top of the target block time, that
// Warnings leaves for blocks arriving more slowly than the target when it checks
// that the settle grace period covers the confirmation depth.
//
// PROVISIONAL VALUE, not yet confirmed by the project owner (Alex): 50% means the
// default depth of 10 needs 30 minutes, well inside the default 60-minute grace.
const slowBlockMarginPercent = 50

// otherKnownEnvVars are TARIPAY_ variables this package does not read but that
// belong to the same deployment, so UnknownEnvVars must not warn about them.
var otherKnownEnvVars = []string{
	// Read by cmd/healthcheck, which runs in the same container.
	"TARIPAY_HEALTHCHECK_URL",
	// Read by the test suite.
	"TARIPAY_TEST_POSTGRES_DSN",
}

// knownEnvVars is every TARIPAY_ variable this package reads, plus
// otherKnownEnvVars.
func knownEnvVars() map[string]bool {
	known := map[string]bool{}
	for _, name := range []string{
		envConfigFile, envNetwork, envWalletGRPCAddress, envPostgresDSN, envHTTPListenAddr,
		envWalletGRPCUsername, envWalletGRPCPassword, envWalletGRPCTLSCAFile, envWalletGRPCTLSServerName,
		envConfirmationDepth, envInvoiceTTLMinutes, envSettleGraceMinutes,
		envWebhookCallbackURL, envWebhookHMACSecret, envAdminAuthToken, envAPIAuthToken,
		envOotleWalletdURL, envOotleWalletdAPIKey, envOotleAccount, envOotleResourceAddress, envOotlePollSeconds,
	} {
		known[name] = true
	}
	for _, name := range otherKnownEnvVars {
		known[name] = true
	}
	return known
}

// UnknownEnvVars returns, sorted, the names of the TARIPAY_ variables in environ
// (os.Environ's KEY=value form) that the gateway does not recognise. A misspelled
// variable is otherwise silently ignored and its setting keeps its default.
func UnknownEnvVars(environ []string) []string {
	known := knownEnvVars()
	seen := map[string]bool{}
	var unknown []string
	for _, kv := range environ {
		name, _, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(name, "TARIPAY_") || known[name] || seen[name] {
			continue
		}
		seen[name] = true
		unknown = append(unknown, name)
	}
	sort.Strings(unknown)
	return unknown
}

// Summary describes the effective configuration on one line, as config-file
// key=value pairs, for logging at startup. Secrets (the Postgres DSN, the wallet
// gRPC password, the tokens, the HMAC secret and the Ootle API key) appear only as
// set or unset, and the webhook and Ootle URLs only as their scheme, host and port
// and a fingerprint (safeurl.Describe): a store or a proxy in front of the wallet
// daemon can take a credential in the path as easily as in the query or the user
// information, so no part of either that could hold one is logged.
func (c *Config) Summary() string {
	pairs := []struct{ key, value string }{
		{"config_file", strconv.Quote(c.ConfigFile)},
		{"network", c.Network},
		{"wallet_grpc_address", strconv.Quote(c.WalletGRPCAddress)},
		{"wallet_grpc_username", strconv.Quote(c.WalletGRPCUsername)},
		{"wallet_grpc_password", secretState(c.WalletGRPCPassword)},
		{"wallet_grpc_tls_ca_file", strconv.Quote(c.WalletGRPCTLSCAFile)},
		{"wallet_grpc_tls_server_name", strconv.Quote(c.WalletGRPCTLSServerName)},
		{"http_listen_addr", strconv.Quote(c.HTTPListenAddr)},
		{"postgres_dsn", secretState(c.PostgresDSN)},
		{"confirmation_depth", strconv.Itoa(c.ConfirmationDepth)},
		{"invoice_ttl_minutes", strconv.Itoa(c.InvoiceTTLMinutes)},
		{"payment_settle_grace_minutes", strconv.Itoa(c.PaymentSettleGraceMinutes)},
		{"webhook_callback_url", strconv.Quote(safeurl.Describe(c.WebhookCallbackURL))},
		{"webhook_hmac_secret", secretState(c.WebhookHMACSecret)},
		{"admin_auth_token", secretState(c.AdminAuthToken)},
		{"api_auth_token", secretState(c.APIAuthToken)},
		{"ootle_walletd_url", strconv.Quote(safeurl.Describe(c.OotleWalletdURL))},
		{"ootle_walletd_api_key", secretState(c.OotleWalletdAPIKey)},
		{"ootle_account", strconv.Quote(c.OotleAccount)},
		{"ootle_resource_address", strconv.Quote(c.OotleResourceAddress)},
		{"ootle_poll_seconds", strconv.Itoa(c.OotlePollSeconds)},
	}
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = p.key + "=" + p.value
	}
	return strings.Join(parts, " ")
}

// Warnings returns the problems in c that are not fatal but that an operator must
// see at startup: secrets too short to resist guessing, a wallet reached over the
// network without TLS or without credentials, and a settle grace period too short
// for the confirmation depth.
func (c *Config) Warnings() []string {
	var warnings []string

	// OPEN DECISION for the project owner (Alex), not settled: a secret shorter
	// than MinSecretLength only warns, here. The API token is all that stands
	// between anyone who can reach the proxy and creating or cancelling invoices,
	// the admin token all that guards the admin UI, and the gateway has no rate
	// limit of its own (DEPLOYMENT.md's proxy example adds one), so a short one can
	// be guessed. The alternatives are refusing to start with a short API or admin
	// token, or requiring an explicit opt-in to keep one (a setting such as
	// TARIPAY_ALLOW_SHORT_TOKENS). Either would stop a deployment that runs with a
	// short token today from starting after an upgrade until its token is replaced.
	// Until decided, this stays a startup warning.
	for _, s := range []struct{ env, key, value string }{
		{envAdminAuthToken, "admin_auth_token", c.AdminAuthToken},
		{envAPIAuthToken, "api_auth_token", c.APIAuthToken},
		{envWebhookHMACSecret, "webhook_hmac_secret", c.WebhookHMACSecret},
		{envWalletGRPCPassword, "wallet_grpc_password", c.WalletGRPCPassword},
	} {
		if s.value != "" && len(s.value) < MinSecretLength {
			warnings = append(warnings, fmt.Sprintf(
				"INSECURE: %s (%s) is shorter than %d characters and can be guessed; replace it with at least %d random characters, for example the output of `openssl rand -hex 32`",
				s.env, s.key, MinSecretLength, MinSecretLength))
		}
	}

	warnings = append(warnings, c.walletGRPCWarnings()...)
	warnings = append(warnings, c.webhookCallbackWarnings()...)
	warnings = append(warnings, c.ootleWalletdWarnings()...)

	if need := blockMinutes(c.ConfirmationDepth, slowBlockMarginPercent); c.PaymentSettleGraceMinutes < need {
		warnings = append(warnings, fmt.Sprintf(
			"confirmation_depth is %d, which takes about %d minutes at Tari's %d-minute target block time, or %d minutes allowing for slow blocks, but payment_settle_grace_minutes is only %d: a payment first seen just before its invoice expires may not reach the depth before the invoice is closed, and is then reported as payment.late. Raise %s (payment_settle_grace_minutes) to at least %d or lower the confirmation depth",
			c.ConfirmationDepth, blockMinutes(c.ConfirmationDepth, 0), targetBlockMinutes, need,
			c.PaymentSettleGraceMinutes, envSettleGraceMinutes, need))
	}

	return warnings
}

// walletGRPCWarnings warns about a wallet whose gRPC port is reached across a
// network:
//   - without TLS, the traffic, which carries every payment the gateway sees, can be
//     read and altered on the way, and a password sent with it can be read and
//     reused;
//   - without credentials, whether or not TLS is on, the gateway can only use a
//     wallet that asks for none, and such a wallet answers anyone who can reach its
//     port. The wallet's TLS does not limit who connects: it proves the wallet to
//     the gateway, and the wallet asks clients for no certificate (tari-project/tari
//     applications/minotari_console_wallet/src/wallet_modes.rs, run_grpc, gives
//     tonic's ServerTlsConfig only its own identity).
//
// A wallet on loopback (or on a unix socket) is not warned about, nor is an empty
// address (no wallet configured, as in tests).
func (c *Config) walletGRPCWarnings() []string {
	if c.WalletGRPCAddress == "" || walletGRPCIsLocal(c.WalletGRPCAddress) {
		return nil
	}
	var warnings []string
	if c.WalletGRPCTLSCAFile == "" {
		if c.WalletGRPCPassword != "" {
			warnings = append(warnings, fmt.Sprintf(
				"INSECURE: the wallet gRPC password (%s / wallet_grpc_password) is sent in clear to the wallet at %q, which is not a loopback address: anyone who can watch the network between the gateway and the wallet can read it and then use the wallet's gRPC port themselves. Turn on TLS: grpc_tls_enabled = true in the wallet's config and %s (wallet_grpc_tls_ca_file) here (see the README, \"Securing the wallet connection\")",
				envWalletGRPCPassword, c.WalletGRPCAddress, envWalletGRPCTLSCAFile))
		}
		warnings = append(warnings, fmt.Sprintf(
			"wallet gRPC traffic to %q, which is not a loopback address, is unencrypted: anyone who can watch or intercept the network between the gateway and the wallet can read the payment data it carries, or answer in the wallet's place. Turn on TLS with %s (wallet_grpc_tls_ca_file) and the wallet's grpc_tls_enabled = true, or run the wallet on the gateway's own host",
			c.WalletGRPCAddress, envWalletGRPCTLSCAFile))
	}
	if c.WalletGRPCUsername == "" {
		warnings = append(warnings, fmt.Sprintf(
			"INSECURE: no wallet gRPC credentials are set (%s / %s) for the wallet at %q, which is not a loopback address. The gateway can only use a wallet that asks for none, and such a wallet answers anyone who can reach its gRPC port: transfer and the other methods that spend included, unless its grpc_server_allow_methods leaves them out. TLS does not change that, because it proves the wallet to the gateway, not the gateway to the wallet. Set grpc_authentication in the wallet's config and the same username and password here (see the README, \"Securing the wallet connection\")",
			envWalletGRPCUsername, envWalletGRPCPassword, c.WalletGRPCAddress))
	}
	return warnings
}

// webhookCallbackWarnings warns about a webhook callback URL that is plain http://
// to a host other than this machine. Every webhook then crosses the network in
// clear: the HMAC signature stops anyone forging one, but not reading the order and
// payment data in it, or holding webhooks back. A user name or password in such a
// URL goes out in clear with every webhook, which is INSECURE. Only the host is
// named: the rest of the URL may hold credentials. A URL ParseHTTP refuses is left
// to checkWebhookConfig, which stops the gateway.
func (c *Config) webhookCallbackWarnings() []string {
	u, err := safeurl.ParseHTTP(c.WebhookCallbackURL)
	if err != nil || u.Scheme != "http" || safeurl.IsLoopbackHost(u.Hostname()) {
		return nil
	}
	var warnings []string
	if u.User != nil {
		warnings = append(warnings, fmt.Sprintf(
			"INSECURE: the webhook callback URL (%s / webhook_callback_url) has a user name or password and is http://, so they are sent in clear to %q with every webhook: anyone who can watch the network between the gateway and the store can read them. Use https://, and rotate the password",
			envWebhookCallbackURL, u.Hostname()))
	}
	warnings = append(warnings, fmt.Sprintf(
		"the webhook callback URL (%s / webhook_callback_url) is http://, not https://, to %q, which is not this machine: every webhook, with its order reference and payment amounts and any credential in the URL, crosses the network unencrypted, and anyone who can intercept it can read webhooks or hold them back (the signature stops forgery, not that). Use https:// unless the store is on a private network you trust",
		envWebhookCallbackURL, u.Hostname()))
	return warnings
}

// ootleWalletdWarnings warns, when Ootle is on, about a wallet daemon setup that
// lets others control the merchant's Ootle account:
//
//   - No API key. The gateway can then only use a daemon whose authentication is
//     "none", and such a daemon grants anyone who can reach its JSON-RPC port any
//     permission they ask for, spending the account's funds included. (Whether the
//     daemon in use does so, key or not, is checked at startup against the daemon
//     itself: cmd/gateway's startOotle.)
//   - A plain http:// URL to a host that is plainly on another machine: an IP
//     address that is not a loopback address, or a host name with a dot in it.
//     tari_ootle_walletd serves plain HTTP only, so the API key (or token) and
//     everything the daemon answers cross that network in clear, and anyone who
//     can intercept it can read the key and use it. A single-label name such as
//     "walletd" is taken to be a container on the gateway's own Docker network, as
//     the deployment guide sets it up, and is not warned about.
//   - Ootle invoices paid in a resource other than native Tari. Native Tari has
//     no owner, and its rules let nobody mint, burn, recall or freeze it
//     (tari-ootle applications/tari_ootle_app_utilities/src/genesis_resources.rs,
//     get_stealth_tari_resource). Another resource's owner can freeze its outputs
//     whatever its rules say (they bind the owner only for recall:
//     crates/engine/src/runtime/tracker_auth.rs, check_resource_access_rules),
//     and can burn them if it also holds the resource's secret view key (a burn
//     needs that key or the output's own spend key:
//     crates/engine/src/runtime/impl.rs, ResourceAction::StealthUtxoBurn); its
//     rules may let others do the same. Recall takes funds out of vaults only
//     (ResourceAction::Recall), so a payment, a stealth output, cannot be
//     recalled. A payment frozen or burnt after the gateway counted it stays
//     counted, and is logged as PAYMENT COUNTED BEFORE THIS CHECK once the wallet
//     lists it frozen or burnt (a wallet daemon with indexer_trust "trust" can
//     list a frozen output Spent first, and nothing is logged until it lists it
//     frozen). And a wallet daemon with indexer_trust "verify" takes an output
//     back after a freeze or unfreeze without checking it again, so whoever can
//     freeze an output can make one the gateway must refuse (a payer's own spend
//     key) look like an ordinary payment before the gateway sees it.
//
// Only the host is named: the rest of the URL may hold credentials.
func (c *Config) ootleWalletdWarnings() []string {
	if c.OotleWalletdURL == "" {
		return nil
	}
	var warnings []string
	if c.OotleWalletdAPIKey == "" {
		warnings = append(warnings, fmt.Sprintf(
			"INSECURE: no Ootle wallet daemon API key is set (%s / ootle_walletd_api_key), so the gateway can only use a wallet daemon whose authentication is \"none\". Such a daemon gives anyone who can reach its JSON-RPC port any permission they ask for, spending the Ootle account's funds included. Turn on the daemon's authentication and give the gateway a read-only API key (see docs/DEPLOYMENT.md, \"Give the gateway a read-only API key\")",
			envOotleWalletdAPIKey))
	}
	if u, err := safeurl.ParseHTTP(c.OotleWalletdURL); err == nil && u.Scheme == "http" && ootleHostIsRemote(u.Hostname()) {
		warnings = append(warnings, fmt.Sprintf(
			"INSECURE: the Ootle wallet daemon URL (%s / ootle_walletd_url) is http:// to %q, which is another machine: the daemon serves plain HTTP only, so its API key and everything it answers cross the network in clear, and anyone who can intercept them can use the key. Run the daemon on the gateway's own host or Docker network, or reach it through a VPN or a TLS proxy (https://)",
			envOotleWalletdURL, u.Hostname()))
	}
	if c.OotleResourceAddress != "" && !ootle.SameResource(c.OotleResourceAddress, ootle.NativeTariResourceAddress) {
		warnings = append(warnings, fmt.Sprintf(
			"Ootle invoices are paid in resource %s (%s / ootle_resource_address), not native Tari. Nobody can freeze or burn native Tari; this resource's owner can freeze its outputs and may be able to burn them, and its rules may let others do the same. A payment frozen or burnt after it was counted stays counted, although the order may have shipped; the gateway logs it as PAYMENT COUNTED BEFORE THIS CHECK once the wallet lists it frozen or burnt. And if the wallet daemon runs with indexer_trust \"verify\", whoever can freeze an output can make one the gateway must refuse look like an ordinary payment, and it is counted. Accept Ootle payments only in a resource nobody can freeze or burn, or check each Ootle payment by hand (docs/DEPLOYMENT.md, \"Wallet daemon indexer trust\")",
			c.OotleResourceAddress, envOotleResourceAddress))
	}
	return warnings
}

// ootleHostIsRemote reports whether host is plainly another machine: an IP address
// that is not a loopback address, or a name with a dot in it that is not
// "localhost". A single-label name ("walletd") is taken to be a container on the
// same Docker network. Not warned about, that is safe only if nothing but the
// gateway and the daemon is attached to that network (DEPLOYMENT.md, "Nothing else
// on the ootle network"): anything else on it could read the API key or answer in
// the daemon's place, and the gateway cannot see what is attached.
func ootleHostIsRemote(host string) bool {
	if safeurl.IsLoopbackHost(host) {
		return false
	}
	if net.ParseIP(host) != nil {
		return true
	}
	return strings.Contains(strings.TrimSuffix(host, "."), ".")
}

// blockMinutes is how many minutes depth blocks take at the target block time,
// plus extraPercent, rounded up. With extraPercent set to slowBlockMarginPercent
// it is the settle grace period a confirmation depth of depth needs. A depth too
// large to compute saturates at math.MaxInt rather than wrapping to a negative
// number that every grace period would appear to cover.
func blockMinutes(depth, extraPercent int) int {
	perBlock := targetBlockMinutes * (100 + extraPercent)
	if depth > (math.MaxInt-99)/perBlock {
		return math.MaxInt
	}
	return (depth*perBlock + 99) / 100
}

// secretState is how Summary shows a secret: whether it is set, never its value.
func secretState(s string) string {
	if s == "" {
		return "unset"
	}
	return "set"
}
