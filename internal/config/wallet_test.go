package config

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// The wallet gRPC connection settings: credentials, TLS, and the checks on them.

const testWalletPassword = "wallet-grpc-password-0123456789abcdef"

// TestLoad_WalletGRPCDefaults: with nothing set the gateway sends no credentials and
// does not use TLS, as the wallet itself does by default.
func TestLoad_WalletGRPCDefaults(t *testing.T) {
	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.WalletGRPCUsername != "" || cfg.WalletGRPCPassword != "" || cfg.WalletGRPCTLSCAFile != "" || cfg.WalletGRPCTLSServerName != "" {
		t.Errorf("wallet gRPC defaults = %q, (password %s), %q, %q; want all empty",
			cfg.WalletGRPCUsername, secretState(cfg.WalletGRPCPassword), cfg.WalletGRPCTLSCAFile, cfg.WalletGRPCTLSServerName)
	}
}

// TestLoad_WalletGRPCPrecedence: the username, the CA file and the server name follow
// flag > env > file; the password has no flag, so it follows env > file.
func TestLoad_WalletGRPCPrecedence(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")
	path := writeTempConfig(t, `wallet_grpc_username = "file-user"
wallet_grpc_password = "file-password"
wallet_grpc_tls_ca_file = "/file/wallet_ca.pem"
wallet_grpc_tls_server_name = "file.example"
`)

	cfg, err := Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("file: Load() error = %v", err)
	}
	if cfg.WalletGRPCUsername != "file-user" || cfg.WalletGRPCPassword != "file-password" || cfg.WalletGRPCTLSCAFile != "/file/wallet_ca.pem" || cfg.WalletGRPCTLSServerName != "file.example" {
		t.Errorf("file values not applied: username %q, password matches: %v, CA file %q, server name %q",
			cfg.WalletGRPCUsername, cfg.WalletGRPCPassword == "file-password", cfg.WalletGRPCTLSCAFile, cfg.WalletGRPCTLSServerName)
	}

	t.Setenv(envWalletGRPCUsername, "env-user")
	t.Setenv(envWalletGRPCPassword, "env-password")
	t.Setenv(envWalletGRPCTLSCAFile, "/env/wallet_ca.pem")
	t.Setenv(envWalletGRPCTLSServerName, "env.example")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("env: Load() error = %v", err)
	}
	if cfg.WalletGRPCUsername != "env-user" || cfg.WalletGRPCPassword != "env-password" || cfg.WalletGRPCTLSCAFile != "/env/wallet_ca.pem" || cfg.WalletGRPCTLSServerName != "env.example" {
		t.Errorf("env should beat file: username %q, password matches: %v, CA file %q, server name %q",
			cfg.WalletGRPCUsername, cfg.WalletGRPCPassword == "env-password", cfg.WalletGRPCTLSCAFile, cfg.WalletGRPCTLSServerName)
	}

	cfg, err = Load(Flags{
		ConfigFile:              path,
		WalletGRPCUsername:      "flag-user",
		WalletGRPCTLSCAFile:     "/flag/wallet_ca.pem",
		WalletGRPCTLSServerName: "flag.example",
	})
	if err != nil {
		t.Fatalf("flags: Load() error = %v", err)
	}
	if cfg.WalletGRPCUsername != "flag-user" || cfg.WalletGRPCTLSCAFile != "/flag/wallet_ca.pem" || cfg.WalletGRPCTLSServerName != "flag.example" {
		t.Errorf("flag should beat env: username %q, CA file %q, server name %q", cfg.WalletGRPCUsername, cfg.WalletGRPCTLSCAFile, cfg.WalletGRPCTLSServerName)
	}
	if cfg.WalletGRPCPassword != "env-password" {
		t.Error("the password from the env var was not kept when flags were given")
	}
}

// TestFlags_HasNoWalletGRPCPassword: the password cannot be passed as a flag at all,
// because a flag's value is visible in the process list. cmd/gateway's parseFlags
// test checks the command line refuses -wallet-grpc-password.
func TestFlags_HasNoWalletGRPCPassword(t *testing.T) {
	for _, name := range []string{"WalletGRPCPassword", "WalletGRPCPass", "WalletPassword"} {
		if _, ok := reflect.TypeOf(Flags{}).FieldByName(name); ok {
			t.Errorf("config.Flags has a %s field: the wallet gRPC password must not be settable as a flag", name)
		}
	}
}

// TestLoad_WalletGRPCServerNameDefault: with TLS on and no server name given, the
// wallet's certificate is checked against the host in the wallet gRPC address, the
// name gRPC itself would use. With TLS off there is no server name.
func TestLoad_WalletGRPCServerNameDefault(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")
	for _, tc := range []struct{ addr, want string }{
		{"127.0.0.1:18143", "127.0.0.1"},
		{"wallet:18143", "wallet"},
		{"wallet.internal.example:18143", "wallet.internal.example"},
		{"[::1]:18143", "::1"},
		{"dns:///wallet.internal.example:18143", "wallet.internal.example"},
		{"dns://8.8.8.8/wallet.internal.example:18143", "wallet.internal.example"},
		{"passthrough:///10.0.0.5:18143", "10.0.0.5"},
		// The opaque form of the same targets, which gRPC dials too.
		{"dns:127.0.0.1:18143", "127.0.0.1"},
		{"dns:wallet.internal.example:18143", "wallet.internal.example"},
		{"dns:[::1]:18143", "::1"},
		{"passthrough:10.0.0.5:18143", "10.0.0.5"},
		{"localhost:18143", "localhost"},
		// gRPC dials the local machine for an empty host, as net.Dial does.
		{":18143", "localhost"},
		{"wallet", "wallet"},
	} {
		cfg, err := Load(Flags{WalletGRPCAddress: tc.addr, WalletGRPCTLSCAFile: "/etc/taripay/wallet_ca.pem"})
		if err != nil {
			t.Errorf("address %q: Load() error = %v", tc.addr, err)
			continue
		}
		if cfg.WalletGRPCTLSServerName != tc.want {
			t.Errorf("address %q: WalletGRPCTLSServerName = %q, want %q", tc.addr, cfg.WalletGRPCTLSServerName, tc.want)
		}
	}

	cfg, err := Load(Flags{WalletGRPCAddress: "wallet:18143"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.WalletGRPCTLSServerName != "" {
		t.Errorf("TLS off: WalletGRPCTLSServerName = %q, want empty", cfg.WalletGRPCTLSServerName)
	}

	// An address with no host to take a name from needs the server name set: a unix
	// socket, in every form gRPC accepts. (A resolver gRPC does not have, such as
	// xds:///wallet:18143, is refused outright: see TestLoad_WalletGRPCAddressValidated.)
	for _, addr := range []string{"unix:///run/wallet.sock", "unix:/run/wallet.sock", "unix:run/wallet.sock", "unix-abstract:wallet"} {
		cfg, err := Load(Flags{WalletGRPCAddress: addr, WalletGRPCTLSCAFile: "/etc/taripay/wallet_ca.pem"})
		if err == nil {
			t.Errorf("address %q with TLS: server name %q, want an error asking for %s", addr, cfg.WalletGRPCTLSServerName, envWalletGRPCTLSServerName)
		} else if !strings.Contains(err.Error(), envWalletGRPCTLSServerName) {
			t.Errorf("address %q with TLS: error = %v, want one asking for %s", addr, err, envWalletGRPCTLSServerName)
		}
	}
	cfg, err = Load(Flags{WalletGRPCAddress: "unix:///run/wallet.sock", WalletGRPCTLSCAFile: "/etc/taripay/wallet_ca.pem", WalletGRPCTLSServerName: "localhost"})
	if err != nil || cfg.WalletGRPCTLSServerName != "localhost" {
		t.Errorf("unix socket address with a server name: server name %v, error %v", cfg, err)
	}
}

// TestLoad_WalletGRPCAddressValidated: a wallet gRPC address gRPC can never dial
// stops the gateway at startup with an error naming the setting and the address,
// instead of failing every call later with the code a wallet outage gets. Every
// form gRPC does dial is still accepted.
func TestLoad_WalletGRPCAddressValidated(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")
	for _, addr := range []string{
		"127.0.0.1:18143", "[::1]:18143", "wallet:18143", "wallet.internal.example:18143",
		":18143", "localhost:18143", "LOCALHOST:18143", "[2001:db8::1]:18143",
		"dns:///wallet:18143", "dns://8.8.8.8/wallet:18143", "dns:wallet:18143", "dns:[::1]:18143",
		"passthrough:///10.0.0.5:18143", "passthrough:10.0.0.5:18143",
		"unix:///run/wallet.sock", "unix:/run/wallet.sock", "unix:run/wallet.sock", "unix-abstract:wallet",
		// gRPC's dns resolver dials port 443 for a host or IP address with no port.
		"wallet", "10.0.0.5", "::1", "dns:///wallet",
	} {
		if _, err := Load(Flags{WalletGRPCAddress: addr}); err != nil {
			t.Errorf("address %q: Load() error = %v, want it accepted", addr, err)
		}
	}

	for _, tc := range []struct{ addr, want string }{
		{"wallet:", "ends with a colon but has no port"},
		{"127.0.0.1:", "ends with a colon but has no port"},
		{"dns:///wallet:", "ends with a colon but has no port"},
		{"wallet:abc", `has the port "abc", which is not a number from 1 to 65535`},
		{"wallet:0", `has the port "0"`},
		{"wallet:70000", `has the port "70000"`},
		{"xds:///wallet:18143", `uses the scheme "xds", which gRPC has no resolver for`},
		{"foo://wallet:18143", `uses the scheme "foo"`},
		{"https://wallet:18143", `uses the scheme "https"`},
		{"unix://", "names no socket"},
		{"unix-abstract:", "names no socket"},
		{"dns:///", "has no host or port"},
		{"passthrough:///10.0.0.5", "has no port"},
		{"passthrough:///wallet", "has no port"},
		{"wallet:18143:1", "is not host:port"},
	} {
		_, err := Load(Flags{WalletGRPCAddress: tc.addr})
		if err == nil {
			t.Errorf("address %q: Load() accepted it, want an error", tc.addr)
			continue
		}
		for _, want := range []string{envWalletGRPCAddress, "wallet_grpc_address", fmt.Sprintf("%q", tc.addr), tc.want} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("address %q: error = %v, want it to contain %q", tc.addr, err, want)
			}
		}
	}
}

// TestLoad_WalletGRPCCredentialsValidated: credentials the wallet could never accept
// stop the gateway at startup with an error naming the settings, and never repeating
// the password (or the username, which may hold a password typed into it).
func TestLoad_WalletGRPCCredentialsValidated(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	for _, tc := range []struct {
		name, username, password string
		wantInError              []string
	}{
		{"username without password", "taripay", "", []string{envWalletGRPCUsername, envWalletGRPCPassword, "wallet_grpc_password"}},
		{"password without username", "", testWalletPassword, []string{envWalletGRPCUsername, envWalletGRPCPassword, "wallet_grpc_username"}},
		{"colon in username", "taripay:" + testWalletPassword, testWalletPassword, []string{envWalletGRPCUsername, "':'"}},
		{"username too long", strings.Repeat("u", 257), testWalletPassword, []string{envWalletGRPCUsername, "256"}},
		{"username not UTF-8", "taripay\xff", testWalletPassword, []string{envWalletGRPCUsername, "UTF-8"}},
		{"password not UTF-8", "taripay", "secret\xff", []string{envWalletGRPCPassword, "UTF-8"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envWalletGRPCUsername, tc.username)
			t.Setenv(envWalletGRPCPassword, tc.password)
			_, err := Load(Flags{})
			if err == nil {
				t.Fatal("Load() error = nil, want an error")
			}
			for _, want := range tc.wantInError {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %s", err, want)
				}
			}
			if tc.password != "" && strings.Contains(err.Error(), tc.password) {
				t.Errorf("error repeats the password: %q", err)
			}
			if strings.Contains(err.Error(), "taripay:") {
				t.Errorf("error repeats the username: %q", err)
			}
		})
	}

	// The longest username the wallet accepts, 256 bytes, and any other UTF-8, are fine.
	for _, username := range []string{strings.Repeat("u", 256), "kassë-ünïcode", "taripay"} {
		t.Setenv(envWalletGRPCUsername, username)
		t.Setenv(envWalletGRPCPassword, "pass:word with colons is fine")
		cfg, err := Load(Flags{})
		if err != nil {
			t.Errorf("username %q: Load() error = %v", username, err)
			continue
		}
		if cfg.WalletGRPCUsername != username {
			t.Errorf("WalletGRPCUsername = %q, want %q", cfg.WalletGRPCUsername, username)
		}
	}
}

// TestLoad_WalletGRPCServerNameNeedsCAFile: a server name only means something with
// TLS on, so setting one without the CA file is a mistake worth stopping for.
func TestLoad_WalletGRPCServerNameNeedsCAFile(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")
	t.Setenv(envWalletGRPCTLSServerName, "localhost")
	_, err := Load(Flags{})
	if err == nil {
		t.Fatal("Load() error = nil, want an error for a server name without a CA file")
	}
	for _, want := range []string{envWalletGRPCTLSServerName, envWalletGRPCTLSCAFile} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
}

// TestLoad_WalletGRPCConfigFileKeys: the four keys are known config file settings.
func TestLoad_WalletGRPCConfigFileKeys(t *testing.T) {
	path := writeTempConfig(t, `postgres_dsn = "postgres://file/db"
wallet_grpc_address = "wallet:18143"
wallet_grpc_username = "taripay"
wallet_grpc_password = "p"
wallet_grpc_tls_ca_file = "/etc/taripay/wallet_ca.pem"
wallet_grpc_tls_server_name = "localhost"
`)
	if _, err := Load(Flags{ConfigFile: path}); err != nil {
		t.Errorf("Load() with the wallet gRPC keys: error = %v", err)
	}
}

func TestUnknownEnvVars_KnowsWalletGRPCSettings(t *testing.T) {
	environ := []string{
		"TARIPAY_WALLET_GRPC_USERNAME=taripay",
		"TARIPAY_WALLET_GRPC_PASSWORD=x",
		"TARIPAY_WALLET_GRPC_TLS_CA_FILE=/etc/taripay/wallet_ca.pem",
		"TARIPAY_WALLET_GRPC_TLS_SERVER_NAME=localhost",
		"TARIPAY_WALLET_GRPC_PASS=x", // misspelled
	}
	got := UnknownEnvVars(environ)
	if !reflect.DeepEqual(got, []string{"TARIPAY_WALLET_GRPC_PASS"}) {
		t.Errorf("UnknownEnvVars() = %v, want only the misspelled TARIPAY_WALLET_GRPC_PASS", got)
	}
}

func TestSummary_WalletGRPCSettings(t *testing.T) {
	cfg := &Config{
		WalletGRPCAddress:       "wallet:18143",
		WalletGRPCUsername:      "taripay",
		WalletGRPCPassword:      testWalletPassword,
		WalletGRPCTLSCAFile:     "/etc/taripay/wallet_ca.pem",
		WalletGRPCTLSServerName: "localhost",
	}
	got := cfg.Summary()
	if strings.Contains(got, testWalletPassword) {
		t.Errorf("Summary() reveals the wallet gRPC password: %s", got)
	}
	for _, want := range []string{
		`wallet_grpc_username="taripay"`,
		"wallet_grpc_password=set",
		`wallet_grpc_tls_ca_file="/etc/taripay/wallet_ca.pem"`,
		`wallet_grpc_tls_server_name="localhost"`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Summary() lacks %q: %s", want, got)
		}
	}

	got = (&Config{WalletGRPCAddress: "127.0.0.1:18143"}).Summary()
	for _, want := range []string{`wallet_grpc_username=""`, "wallet_grpc_password=unset", `wallet_grpc_tls_ca_file=""`, `wallet_grpc_tls_server_name=""`} {
		if !strings.Contains(got, want) {
			t.Errorf("Summary() with nothing set lacks %q: %s", want, got)
		}
	}
}

// TestWarnings_WalletGRPC: a wallet reached over the network is warned about when
// the traffic is not encrypted (loudly when a password goes with it) and, whether or
// not TLS is on, when the gateway sends no credentials; a wallet on loopback or on a
// unix socket is not.
func TestWarnings_WalletGRPC(t *testing.T) {
	long := strings.Repeat("p", MinSecretLength)
	base := func(addr string) *Config {
		return &Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60, WalletGRPCAddress: addr}
	}
	withCredentials := func(c *Config) *Config {
		c.WalletGRPCUsername, c.WalletGRPCPassword = "taripay", long
		return c
	}
	withTLS := func(c *Config) *Config {
		c.WalletGRPCTLSCAFile, c.WalletGRPCTLSServerName = "/etc/taripay/wallet_ca.pem", "localhost"
		return c
	}
	isNoCredentials := func(w string) bool {
		return strings.Contains(w, "INSECURE") && strings.Contains(w, "no wallet gRPC credentials") &&
			strings.Contains(w, envWalletGRPCUsername) && strings.Contains(w, "grpc_authentication") && strings.Contains(w, "TLS does not change that")
	}

	for _, addr := range []string{
		"127.0.0.1:18143", "127.1.2.3:18143", "localhost:18143", "LOCALHOST:18143", "[::1]:18143", ":18143",
		"dns:///localhost:18143", "dns:127.0.0.1:18143", "passthrough:127.0.0.1:18143", "dns://8.8.8.8/localhost:18143",
		"unix:///run/wallet.sock", "unix:/run/wallet.sock", "unix:run/wallet.sock", "unix-abstract:wallet",
	} {
		for name, cfg := range map[string]*Config{
			"plain":       base(addr),
			"credentials": withCredentials(base(addr)),
			"TLS":         withTLS(withCredentials(base(addr))),
		} {
			if got := cfg.Warnings(); len(got) != 0 {
				t.Errorf("local %s, %s: Warnings() = %q, want none", addr, name, got)
			}
		}
	}

	for _, addr := range []string{"wallet:18143", "10.0.0.5:18143", "[2001:db8::1]:18143", "dns:///wallet.internal.example:18143", "dns:10.0.0.5:18143"} {
		got := base(addr).Warnings()
		if len(got) != 2 || !strings.Contains(got[0], "unencrypted") || !strings.Contains(got[0], envWalletGRPCTLSCAFile) || !isNoCredentials(got[1]) {
			t.Errorf("%s without TLS or credentials: Warnings() = %q, want one saying the traffic is unencrypted and naming %s, then one saying loudly that no credentials are set", addr, got, envWalletGRPCTLSCAFile)
		}

		// TLS proves the wallet to the gateway but does not keep anyone else from
		// using a wallet that asks for no credentials.
		got = withTLS(base(addr)).Warnings()
		if len(got) != 1 || !isNoCredentials(got[0]) {
			t.Errorf("%s with TLS, without credentials: Warnings() = %q, want one saying loudly that no credentials are set", addr, got)
		}

		got = withCredentials(base(addr)).Warnings()
		if len(got) != 2 {
			t.Errorf("%s with credentials, without TLS: Warnings() = %q, want two", addr, got)
		} else {
			if !strings.Contains(got[0], "INSECURE") || !strings.Contains(got[0], envWalletGRPCPassword) || !strings.Contains(got[0], "in clear") {
				t.Errorf("%s: first warning %q should say loudly that the password crosses the network in clear", addr, got[0])
			}
			if !strings.Contains(got[1], "unencrypted") {
				t.Errorf("%s: second warning %q should say the traffic is unencrypted", addr, got[1])
			}
		}
		for _, w := range got {
			if strings.Contains(w, long) {
				t.Errorf("warning reveals the password: %q", w)
			}
		}

		if got := withTLS(withCredentials(base(addr))).Warnings(); len(got) != 0 {
			t.Errorf("%s with TLS: Warnings() = %q, want none", addr, got)
		}
	}
}

// TestWarnings_ShortWalletGRPCPassword: the wallet gRPC password is held to the same
// length as the gateway's own secrets.
func TestWarnings_ShortWalletGRPCPassword(t *testing.T) {
	short := strings.Repeat("s", MinSecretLength-1)
	cfg := &Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60, WalletGRPCAddress: "127.0.0.1:18143", WalletGRPCUsername: "taripay", WalletGRPCPassword: short}
	got := cfg.Warnings()
	if len(got) != 1 || !strings.Contains(got[0], "INSECURE") || !strings.Contains(got[0], envWalletGRPCPassword) || !strings.Contains(got[0], "wallet_grpc_password") {
		t.Fatalf("Warnings() = %q, want one INSECURE warning naming %s", got, envWalletGRPCPassword)
	}
	if strings.Contains(got[0], short) {
		t.Errorf("warning reveals the password: %q", got[0])
	}
}
