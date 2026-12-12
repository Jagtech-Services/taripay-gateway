package config

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"
)

// maxWalletGRPCUsernameBytes is the longest gRPC username the wallet accepts:
// MAX_USERNAME_LEN in tari-project/tari
// applications/minotari_app_grpc/src/authentication/basic_auth.rs (256 bytes, at
// v6.3.0 and on the development branch). A wallet configured with a longer one
// refuses to start its gRPC server, so a longer gateway username can never match.
const maxWalletGRPCUsernameBytes = 256

// walletGRPCSettings are the resolved wallet gRPC connection settings.
type walletGRPCSettings struct {
	username, password, caFile, serverName string
}

// resolveWalletGRPC resolves the wallet gRPC credentials and TLS settings (the
// password from env var or config file only) and checks them. Every error names
// the settings involved and never repeats the password or the username.
func resolveWalletGRPC(flags Flags, file fileConfig, walletAddr string) (walletGRPCSettings, error) {
	if err := checkWalletGRPCTarget(walletAddr); err != nil {
		return walletGRPCSettings{}, err
	}
	s := walletGRPCSettings{
		username:   firstNonEmpty(flags.WalletGRPCUsername, os.Getenv(envWalletGRPCUsername), file.WalletGRPCUsername),
		password:   firstNonEmpty(os.Getenv(envWalletGRPCPassword), file.WalletGRPCPassword),
		caFile:     firstNonEmpty(flags.WalletGRPCTLSCAFile, os.Getenv(envWalletGRPCTLSCAFile), file.WalletGRPCTLSCAFile),
		serverName: firstNonEmpty(flags.WalletGRPCTLSServerName, os.Getenv(envWalletGRPCTLSServerName), file.WalletGRPCTLSServerName),
	}
	if err := checkWalletGRPCCredentials(s.username, s.password); err != nil {
		return walletGRPCSettings{}, err
	}

	if s.caFile == "" {
		if s.serverName != "" {
			return walletGRPCSettings{}, fmt.Errorf("config: %s (wallet_grpc_tls_server_name) is set but %s (wallet_grpc_tls_ca_file) is not: the server name is only used with TLS, which the CA file turns on. Set the CA file to the wallet's CA certificate (wallet_ca.pem), or unset the server name",
				envWalletGRPCTLSServerName, envWalletGRPCTLSCAFile)
		}
		return s, nil
	}
	if s.serverName == "" {
		host, ok := walletGRPCHost(walletAddr)
		if !ok {
			return walletGRPCSettings{}, fmt.Errorf("config: %s (wallet_grpc_tls_ca_file) is set but the wallet gRPC address %q has no host name to check the wallet's certificate against: set %s (wallet_grpc_tls_server_name) to the name in the certificate, localhost for one made by the wallet's create-tls-certs command",
				envWalletGRPCTLSCAFile, walletAddr, envWalletGRPCTLSServerName)
		}
		s.serverName = host
	}
	return s, nil
}

// checkWalletGRPCCredentials refuses credentials the wallet could never accept. The
// wallet's own rules (tari-project/tari applications/minotari_app_grpc/src/
// authentication/basic_auth.rs, BasicAuthCredentials::new and parse_header): the
// username is at most maxWalletGRPCUsernameBytes and has no ':' (HTTP Basic
// credentials are split at the first colon, so everything after one would be read
// as the password), and both are UTF-8. The gateway also needs both or neither: a
// username alone would send an empty password, and a password alone cannot be sent.
// (The wallet itself accepts an empty username; the gateway cannot tell one from an
// unset setting, so it needs a non-empty one.)
func checkWalletGRPCCredentials(username, password string) error {
	switch {
	case username == "" && password == "":
		return nil
	case password == "":
		return fmt.Errorf("config: %s (wallet_grpc_username) is set but %s (wallet_grpc_password) is not: set both, to the username and password of the wallet's grpc_authentication setting, or neither",
			envWalletGRPCUsername, envWalletGRPCPassword)
	case username == "":
		return fmt.Errorf("config: %s (wallet_grpc_password) is set but %s (wallet_grpc_username) is not: set both, to the username and password of the wallet's grpc_authentication setting, or neither",
			envWalletGRPCPassword, envWalletGRPCUsername)
	}
	if strings.Contains(username, ":") {
		return fmt.Errorf("config: %s (wallet_grpc_username) must not contain ':': credentials are sent as username:password, so the wallet would read everything after the colon as part of the password (a wallet configured with such a username refuses every gRPC call). Put only the username there, and the password in %s (wallet_grpc_password)",
			envWalletGRPCUsername, envWalletGRPCPassword)
	}
	if len(username) > maxWalletGRPCUsernameBytes {
		return fmt.Errorf("config: %s (wallet_grpc_username) is %d bytes long; the wallet accepts at most %d",
			envWalletGRPCUsername, len(username), maxWalletGRPCUsernameBytes)
	}
	if !utf8.ValidString(username) {
		return fmt.Errorf("config: %s (wallet_grpc_username) is not valid UTF-8 text, which the wallet requires", envWalletGRPCUsername)
	}
	if !utf8.ValidString(password) {
		return fmt.Errorf("config: %s (wallet_grpc_password) is not valid UTF-8 text, which the wallet requires", envWalletGRPCPassword)
	}
	return nil
}

// checkWalletGRPCTarget refuses a wallet gRPC address that gRPC can never dial, so
// that a typo stops the gateway at startup with an error naming the setting. gRPC
// itself accepts such an address and fails every call on it with the code
// Unavailable (grpc-go v1.86.0; v1.72.0 used Unknown), the same code a wallet that
// is down gets, so the gateway would report a typo as a wallet outage and keep
// retrying.
//
// The rules are gRPC's own (grpc-go v1.86.0): the scheme must be one of its
// built-in resolvers (see splitWalletGRPCTarget); a unix socket needs a path; and
// a host:port endpoint is read as the dns resolver's parseTarget
// (internal/resolver/dns/dns_resolver.go) reads it, so a trailing colon with no port
// ("wallet:") is refused, and a host with no port at all is dialled on port 443.
// The passthrough resolver hands the endpoint to net.Dial, which needs a port. One
// rule is the gateway's own: a port must be a number from 1 to 65535, where net.Dial
// would also take a service name from /etc/services.
func checkWalletGRPCTarget(target string) error {
	bad := func(why string) error {
		return fmt.Errorf("config: %s (wallet_grpc_address) %q %s; use host:port, such as %s",
			envWalletGRPCAddress, target, why, DefaultWalletGRPCAddress)
	}
	scheme, endpoint := splitWalletGRPCTarget(target)
	switch scheme {
	case "unix", "unix-abstract":
		if endpoint == "" {
			return bad("names no socket")
		}
		return nil
	case "dns", "passthrough":
	default:
		return bad(fmt.Sprintf("uses the scheme %q, which gRPC has no resolver for (it knows dns, passthrough, unix and unix-abstract)", scheme))
	}
	if endpoint == "" {
		return bad("has no host or port")
	}
	if _, err := netip.ParseAddr(endpoint); err == nil {
		// An IP address without a port, IPv6 without brackets included.
		if scheme == "passthrough" {
			return bad("has no port")
		}
		return nil
	}
	_, port, err := net.SplitHostPort(endpoint)
	if err != nil {
		if _, _, err2 := net.SplitHostPort(endpoint + ":443"); err2 == nil && scheme == "dns" {
			return nil // a host with no port: gRPC dials port 443
		}
		if scheme == "passthrough" {
			return bad("has no port, or is not host:port")
		}
		return bad("is not host:port")
	}
	if port == "" {
		return bad("ends with a colon but has no port")
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return bad(fmt.Sprintf("has the port %q, which is not a number from 1 to 65535", port))
	}
	return nil
}

// splitWalletGRPCTarget reads a gRPC dial target the way grpc-go does
// (ClientConn.initParsedTargetAndResolverBuilder and resolver.Target.Endpoint,
// checked at v1.72.0 and again at v1.86.0): the target is parsed as a URL, and
// when its scheme names one of gRPC's built-in resolvers ("dns", "passthrough",
// "unix", "unix-abstract"; the gateway registers no others) the endpoint is the
// URL's path, or its opaque part, without a leading "/". That covers "dns:///wallet:18143",
// "dns://8.8.8.8/wallet:18143" and the opaque "dns:wallet:18143" alike. Any other
// target, including "wallet:18143" (which parses with the scheme "wallet"), is
// dialled as host:port through gRPC's default dns resolver, so it is returned whole
// with the scheme "dns".
//
// A target with "://" and a scheme gRPC has no resolver for is returned with that
// scheme and no endpoint: gRPC would dial it as a host name, which fails.
func splitWalletGRPCTarget(target string) (scheme, endpoint string) {
	u, err := url.Parse(target)
	if err != nil {
		// Such as "127.0.0.1:18143" or "[::1]:18143", which are not URLs.
		return "dns", target
	}
	switch u.Scheme {
	case "dns", "passthrough", "unix", "unix-abstract":
		endpoint = u.Path
		if endpoint == "" {
			endpoint = u.Opaque
		}
		return u.Scheme, strings.TrimPrefix(endpoint, "/")
	}
	if strings.Contains(target, "://") {
		return u.Scheme, ""
	}
	return "dns", target
}

// walletGRPCHost returns the host in a gRPC dial target: "wallet" for
// "wallet:18143", "dns:///wallet:18143" or "dns:wallet:18143", "::1" for
// "[::1]:18143". An empty host (":18143") is "localhost", because gRPC dials the
// local machine for it as net.Dial does. It reports false for a target with no
// host, such as a unix socket, or a resolver scheme gRPC does not know (see
// splitWalletGRPCTarget).
func walletGRPCHost(target string) (string, bool) {
	scheme, endpoint := splitWalletGRPCTarget(target)
	if scheme != "dns" && scheme != "passthrough" {
		return "", false
	}
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		// No port: the endpoint is the host.
		host = strings.TrimSuffix(strings.TrimPrefix(endpoint, "["), "]")
	}
	if host == "" {
		host = "localhost"
	}
	return host, true
}

// walletGRPCIsLocal reports whether a wallet at target is reached without crossing
// a network: on a loopback address, by the name localhost, or over a unix socket.
// Anything else, including a target whose host cannot be read, counts as remote.
func walletGRPCIsLocal(target string) bool {
	if scheme, _ := splitWalletGRPCTarget(target); scheme == "unix" || scheme == "unix-abstract" {
		return true
	}
	host, ok := walletGRPCHost(target)
	if !ok {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
