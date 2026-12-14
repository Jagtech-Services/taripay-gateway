# taripay-gateway

Self-hosted Tari (XTM) payment gateway. Self-hosted-per-merchant, BTCPay-Server-style
architecture: this service wraps a merchant-operated `minotari_console_wallet`
(daemon-mode gRPC), issues per-order invoices, and fires signed webhooks to cart
plugins (WooCommerce first) on confirmed payment. No third-party custody.

See `AGENTS.md` for architecture/contribution conventions.
To run it in production, follow the [deployment guide](docs/DEPLOYMENT.md). Serve all public traffic, the invoice API included, over TLS.

The admin UI (`/admin`, `/admin/invoices`, `/admin/webhooks`, `/admin/webhooks/*/retry`) requires the
`TARIPAY_ADMIN_AUTH_TOKEN` env var to be set; if unset, those routes are not registered
at all. To sign in from a browser, open `/admin` and enter the token as the **password**
(any username) in the browser's sign-in prompt. Scripts can send it as
`Authorization: Bearer <token>` instead. The browser sends the token with every request,
so only reach the admin UI over TLS or a trusted network.

## Configuration

Each setting is taken from the first of these that provides it: the command-line flag,
the environment variable, the TOML config file, then the default. The config file is
only read when `-config` or `TARIPAY_CONFIG_FILE` names one. Run `gateway -h` to see
the flags.

| Setting | Flag | Environment variable | Config file key | Default |
|---|---|---|---|---|
| Config file to read | `-config` | `TARIPAY_CONFIG_FILE` | (none) | none: no file is read |
| Tari network the wallets must be on | `-network` | `TARIPAY_NETWORK` | `network` | `mainnet` |
| Layer-1 wallet gRPC address | `-wallet-grpc-addr` | `TARIPAY_WALLET_GRPC_ADDR` | `wallet_grpc_address` | `127.0.0.1:18143` |
| Wallet gRPC username | `-wallet-grpc-username` | `TARIPAY_WALLET_GRPC_USERNAME` | `wallet_grpc_username` | none: no credentials are sent |
| Wallet gRPC password (secret) | none | `TARIPAY_WALLET_GRPC_PASSWORD` | `wallet_grpc_password` | none: required when a username is set |
| Wallet gRPC TLS CA file | `-wallet-grpc-tls-ca-file` | `TARIPAY_WALLET_GRPC_TLS_CA_FILE` | `wallet_grpc_tls_ca_file` | none: the connection is not encrypted |
| Wallet gRPC TLS server name | `-wallet-grpc-tls-server-name` | `TARIPAY_WALLET_GRPC_TLS_SERVER_NAME` | `wallet_grpc_tls_server_name` | the host in the wallet gRPC address |
| HTTP listen address | `-http-addr` | `TARIPAY_HTTP_LISTEN_ADDR` | `http_listen_addr` | `127.0.0.1:8090` (loopback only; the Docker image sets `:8090`, every interface of its container) |
| Postgres DSN (secret) | none | `TARIPAY_POSTGRES_DSN` | `postgres_dsn` | none: required |
| Layer-1 confirmation depth | `-confirmation-depth` | `TARIPAY_CONFIRMATION_DEPTH` | `confirmation_depth` | `10` (at least 1) |
| Invoice lifetime, in minutes | `-invoice-ttl-minutes` | `TARIPAY_INVOICE_TTL_MINUTES` | `invoice_ttl_minutes` | `30` (at least 1) |
| Settle grace period, in minutes | none | `TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES` | `payment_settle_grace_minutes` | `60` (`0` turns it off) |
| Webhook callback URL | `-webhook-callback-url` | `TARIPAY_WEBHOOK_CALLBACK_URL` | `webhook_callback_url` | none: webhooks are off |
| Webhook HMAC secret (secret) | none | `TARIPAY_WEBHOOK_HMAC_SECRET` | `webhook_hmac_secret` | none: required when a callback URL is set |
| Admin UI token (secret) | `-admin-auth-token` | `TARIPAY_ADMIN_AUTH_TOKEN` | `admin_auth_token` | none: the admin UI is off |
| Invoice API token (secret) | none | `TARIPAY_API_AUTH_TOKEN` | `api_auth_token` | none: `POST` endpoints answer `503` |
| Ootle wallet daemon URL | `-ootle-walletd-url` | `TARIPAY_OOTLE_WALLETD_URL` | `ootle_walletd_url` | none: Ootle invoices are off |
| Ootle wallet daemon API key (secret) | none | `TARIPAY_OOTLE_WALLETD_API_KEY` | `ootle_walletd_api_key` | none |
| Ootle receiving account | none | `TARIPAY_OOTLE_ACCOUNT` | `ootle_account` | the wallet's default account |
| Ootle resource invoices are paid in | none | `TARIPAY_OOTLE_RESOURCE_ADDRESS` | `ootle_resource_address` | native Tari |
| Ootle poll interval, in seconds | none | `TARIPAY_OOTLE_POLL_SECONDS` | `ootle_poll_seconds` | `15` (at least 1) |

The Postgres DSN, the wallet gRPC password, the webhook HMAC secret, the invoice API
token and the Ootle API key have no command-line flag on purpose: a flag's value can be read by any local user
through `ps` or `/proc/<pid>/cmdline`, and often ends up in shell history. The admin
token still has a flag for compatibility, but the environment variable or the config
file is the safer place for it.

Two more variables belong to the same deployment but are not gateway settings:
`TARIPAY_HEALTHCHECK_URL` is read by the `healthcheck` binary in the container image
(default `http://127.0.0.1:8090/health`), and `TARIPAY_TEST_POSTGRES_DSN` points the
test suite at a throwaway database.

### Checks at startup

- **Misspellings.** A config file key that is not in the table above stops the
  gateway with an error naming the key and its line. An environment variable that
  starts with `TARIPAY_` but is not one of the names above is reported with a warning,
  since it is otherwise ignored.
- **Effective configuration.** The gateway logs every setting once when it starts.
  Secrets appear only as `set` or `unset`, and the webhook callback URL and the Ootle
  wallet daemon URL only as their scheme, host and port and a fingerprint, such as
  `https://shop.example (sha256:5cca5043)`: their user information, path and query,
  any of which can hold a credential, are never logged. To check a URL against the
  fingerprint, run `printf %s "$URL" | sha256sum | cut -c1-8`.
- **Weak secrets.** The admin token, the API token, the webhook HMAC secret and the
  wallet gRPC password should each be at least 32 random characters, for example the output of
  `openssl rand -hex 32`. A shorter one is accepted but logged with an `INSECURE`
  warning: a short HMAC secret can be recovered offline from a single captured
  webhook. Every request refused by the admin UI or the invoice API is also logged
  with its path and remote address, at most about one line per second, with a count
  of the refusals in between.
- **Wallet connection.** The wallet gRPC settings are checked before anything talks
  to the wallet: a username without a password or the other way round, a username
  containing `:` or longer than 256 bytes, a TLS server name without a CA file, and a
  CA file that cannot be read or holds no certificate (or holds a private key) each
  stop the gateway with an error naming the setting. Then the gateway calls the
  layer-1 wallet once with each gRPC method it uses (all of them read-only; it holds
  the event stream open for up to two seconds) and stops if the wallet refuses its
  credentials, or any method because the wallet's `grpc_server_allow_methods` leaves
  it out; the error says which settings to check or lists every method to add. A
  wallet TLS certificate the gateway rejects (issued by another CA than the CA
  file's, not naming the server name, or expired) stops it too, with the TLS
  settings to check. A wallet that cannot be reached yet only gets a warning, and
  the gateway starts. A wallet reached across a network (an address that is neither
  a loopback address nor a unix socket) is warned about while TLS is off, loudly
  (`INSECURE`) when a password would be sent with it in clear, and loudly whenever no
  wallet credentials are set, TLS or not: a wallet the gateway can use without
  credentials answers anyone who can reach it. See
  [Securing the wallet connection](#securing-the-wallet-connection).
- **Network.** Every address a wallet hands out for an invoice must belong to the
  configured network: `mainnet`, `esmeralda`, `nextnet`, `stagenet`, `igor` or
  `localnet`. At startup the gateway asks each wallet for its address, logs the
  network it is on, and refuses to start if that is not the configured one. A wallet
  that cannot be reached at startup is checked when it hands out its first address
  instead, and an invoice whose address is on the wrong network is not created (the
  invoice API answers `502` and the log names both networks). The `mainnet` default
  is provisional and awaits the project owner's confirmation; it makes a gateway that
  was not told otherwise refuse a wallet left on a test network. A test deployment
  must set the network it uses, for example `TARIPAY_NETWORK=esmeralda`.
- **Confirmation depth and settle grace period.** Tari's target block time is two
  minutes, so a depth of `N` takes about `2 × N` minutes to reach after the payment is
  mined. An on-time payment that is still short of the depth when its invoice expires
  is only kept open for the settle grace period, so the grace period should cover the
  depth with room for slow blocks. The gateway warns at startup when the depth times
  three minutes (the target block time plus a provisional 50% allowance) is longer
  than the grace period. The defaults, 10 confirmations and 60 minutes, pass: 10
  blocks need about 20 minutes, or 30 with the allowance. Raise the grace period
  when you raise the depth.
- **Out-of-range values.** A value below the minimum shown in the table, or a
  negative settle grace period, stops the gateway at startup. So does an invoice
  lifetime, settle grace period or Ootle poll interval longer than about 292 years,
  the longest time span the gateway can represent: a larger value would wrap around
  to a negative one, and every invoice would be created already expired.

## Securing the wallet connection

The gateway reaches `minotari_console_wallet` over gRPC. The wallet's own defaults
only suit a wallet and a gateway on the same host: its gRPC server asks for no
credentials, does not use TLS, and serves every method, `transfer` and the other
methods that spend included. Anyone who can reach that port can spend the wallet's
funds. Keep the wallet's `grpc_address` on `127.0.0.1` when the gateway runs on the
same host, and lock the wallet down as below whenever the gateway reaches it across a
network (another host, another container, a shared Docker network) or other people
can run programs on the host.

The wallet settings below go in the `[wallet]` section of the wallet's config file.
Their names, and the `create-tls-certs` command, were checked against the
tari-project/tari source at release `v6.3.0` and on the `development` branch (commit
`21e28a8`) on 2026-12-11.

**`grpc_server_allow_methods` needs `minotari_console_wallet` v6.3.0 or later** (it
first appeared in the pre-release `v6.3.0-pre.6`). Credentials and TLS are older:
`v6.2.0` already has them. An earlier wallet does not know the allowlist: with
`grpc_server_allow_methods` in its config file it refuses to start, blaming "an
environment variable or -p override" for an unrecognized config field, and without
it it serves every method, `transfer` included. Do not delete the setting to get
such a wallet running; upgrade the wallet. If a later wallet refuses a setting,
compare with its `common/config/presets/d_console_wallet.toml` and
`base_layer/wallet/src/config.rs`; the method names the allowlist accepts are in
`base_layer/wallet/src/grpc_method.rs`.

### On the wallet

**Credentials.** Give the wallet a username and password, and give the gateway the
same pair:

```toml
[wallet]
grpc_authentication = { username = "taripay", password = "<at least 32 random characters>" }
```

The wallet also reads them from `TARI_WALLET__GRPC_AUTHENTICATION__USERNAME` and
`TARI_WALLET__GRPC_AUTHENTICATION__PASSWORD`, which keeps the password out of the
file; if it is in the file, make the file readable only by the wallet's user. The
username must not contain `:` and may be at most 256 bytes. The wallet accepts an
empty username, but the gateway needs a non-empty one. With credentials set, the
wallet answers any call without them with `Unauthenticated`.

**TLS.** Have the wallet make a certificate, then turn TLS on. With the wallet
stopped, run

```sh
minotari_console_wallet --auto-exit create-tls-certs
```

The command opens the wallet like any other wallet command (so it needs the wallet's
password), writes three files to the wallet's config directory (its `config_dir`, by
default `config/wallet` in the wallet's base directory), `wallet_ca.pem`, `server.pem`
and `server.key`, and exits. Run it as the wallet's own user, with the same
`--base-path`, `--network` and `-c`/`--config` options the wallet normally runs with
(as in its systemd unit or container command): the base directory is the base path
plus the network, so without them the command opens, or starts creating, a wallet
under `~/.tari/<network>/` instead, and the real wallet then fails to start with TLS
on because its own config directory has no `server.pem`. The command writes
`server.key` with the default file mode, readable by every user on the host under the
usual umask, so restrict it at once:

```sh
chmod 600 <config_dir>/server.key
```

Anyone who can read that key can pose as the wallet to the gateway (for example on
the wallet's port while the wallet is down), feeding it invented payments and
collecting its credentials. Then set

```toml
grpc_tls_enabled = true
```

and restart the wallet; it serves TLS with `server.pem` and `server.key` from that
directory. Copy only `wallet_ca.pem` to the gateway's host. `server.key` stays with the
wallet, and the gateway refuses a CA file that holds a private key. The command does
not keep the CA's own private key, so no other certificate can ever chain to
`wallet_ca.pem`: trusting it trusts this wallet's certificate and nothing else. (The
wallet warns, when it makes them, that self-signed certificates are risky. The risk is
a client that cannot tell such a certificate from an attacker's; the gateway accepts
only a certificate that chains to the CA file you give it, never one from the
system's CA store.) TLS proves the wallet to the gateway, not the gateway to the
wallet: the wallet asks clients for no certificate, so it is the credentials above
that keep others from using its port.

The certificate names only `localhost`, `127.0.0.1` and `0.0.0.0`. A gateway that
reaches the wallet by any other name, such as a Docker service name like `wallet` or
a LAN address, must check it against one of those:
`TARIPAY_WALLET_GRPC_TLS_SERVER_NAME=localhost`. The CA file is what proves the
wallet is the wallet, so this is safe. Alternatively, give the wallet a certificate of
your own (replace `server.pem` and `server.key`) that names the host the gateway
dials, and give the gateway its CA.

**Allowed methods.** The gateway needs eight methods, none of which can spend. List
exactly these:

```toml
grpc_server_allow_methods = [
    "get_complete_address",
    "get_payment_id_address",
    "get_completed_transactions",
    "get_state",
    "check_connectivity",
    "identify",
    "get_balance",
    "stream_transaction_events",
]
```

A config file the wallet created at v6.3.0 or later already has a
`grpc_server_allow_methods` list with every method in it: replace that list rather
than adding a second one. The wallet never rewrites a config file that exists, so one
created by an earlier version has no list after an upgrade, and a wallet whose config
has none serves every method: add the list. The gateway's startup check only confirms
that the eight methods it needs are allowed; it cannot tell whether the others are
refused, so read the list back yourself. Without
`transfer` and the other spending methods, someone who takes over the gateway's host,
or its place on the network, and with it the gateway's credentials, can read the
wallet's balance and payments through this port but cannot spend from it. The wallet
answers a method left out with `PermissionDenied`. The list applies to everything that
uses the wallet's gRPC port, so a tool that needs to spend over gRPC needs a wallet of
its own.

If the gateway runs on another host or container, the wallet must also listen where
the gateway can reach it, for example `grpc_address = "/ip4/0.0.0.0/tcp/18143"`. Then
limit who can reach that port (a firewall, a private network) and use all three of
the protections above.

### On the gateway

| Setting | What to set it to |
|---|---|
| `TARIPAY_WALLET_GRPC_USERNAME` / `wallet_grpc_username` (flag `-wallet-grpc-username`) | The wallet's `grpc_authentication` username. |
| `TARIPAY_WALLET_GRPC_PASSWORD` / `wallet_grpc_password` | The wallet's `grpc_authentication` password. Environment variable or config file only, never a flag. |
| `TARIPAY_WALLET_GRPC_TLS_CA_FILE` / `wallet_grpc_tls_ca_file` (flag `-wallet-grpc-tls-ca-file`) | The path of the copied `wallet_ca.pem` (or of your own CA's certificate). Setting it turns TLS on; at least TLS 1.2 is used. |
| `TARIPAY_WALLET_GRPC_TLS_SERVER_NAME` / `wallet_grpc_tls_server_name` (flag `-wallet-grpc-tls-server-name`) | Only needed when the wallet's certificate does not name the host in the wallet gRPC address: `localhost` for a certificate from `create-tls-certs`. |

The credentials go with every call, the event stream included, as HTTP Basic
credentials (`authorization: Basic …` metadata), the form the wallet expects. They
are sent whether or not TLS is on, because a wallet on loopback without TLS is the
common setup; over a network without TLS they can be read on the way, which the
gateway warns about at startup. It also warns about a wallet across a network with
no credentials set, even with TLS on.

At startup the gateway checks all of this (see
[Checks at startup](#checks-at-startup)): a refused credential or method, or a wallet
certificate it rejects, stops it. While it runs, every log line about a wallet call
the wallet refused says why and what to change: the credentials settings above for
`Unauthenticated`, or the method to add to `grpc_server_allow_methods` for
`PermissionDenied`. A failed TLS handshake is logged with the TLS settings to check.
A wallet that starts refusing the gateway while it runs (restarted with other
credentials or a shorter allowlist) does not stop it. The refusal is logged as soon as
a check meets it, even when that check was already failing because the wallet was
down, and from then on like any other failing check (see
[Invoice lifecycle and webhook events](#invoice-lifecycle-and-webhook-events));
`GET /health` answers `503` with `wallet_connected: false` while `check_connectivity`
is refused; and layer-1 invoices past their deadline are held open while the calls
expiry waits for (`get_state`, `get_completed_transactions`) are refused.

## Invoice API

| Endpoint | Auth | Purpose |
|---|---|---|
| `POST /invoice` | `Authorization: Bearer <API token>` | Create an invoice for an order, or get back the order's open invoice. |
| `POST /invoice/{id}/cancel` | `Authorization: Bearer <API token>` | Cancel the invoice of an order the customer has abandoned or changed, while no payment has been seen for it. A payment sent in the last few minutes may not be visible yet, and is then reported as `payment.late` on the cancelled invoice, so never cancel as a routine refresh (see [Retries and billing an order again](#retries-and-billing-an-order-again)). Cancelling an invoice that is already cancelled succeeds again, so the call is safe to repeat. |
| `GET /invoice/{id}` | none (the id is an unguessable UUID) | Read an invoice's status and amounts. |
| `GET /health` | none | `200` when the layer-1 wallet and the database are reachable, a layer-1 wallet check has counted for expiry in the last 40 minutes (counted from the gateway's first check after it starts if none has counted since, so for the first 40 minutes after a restart `wallet_checked` stays true even if no check has counted; the log reports a stuck wallet after 20; see [Expiry waits for the wallet](#invoice-lifecycle-and-webhook-events)) and (if Ootle invoices are enabled) the gateway has recently completed a poll of the Ootle wallet daemon and its polls have not stopped counting, or (if they are not) no Ootle invoice from a run that had them is still open (see [Ootle (layer 2) invoices](#ootle-layer-2-invoices)), otherwise `503`. The body says which: `wallet_connected`, `db_connected`, `wallet_checked`, `ootle_connected`. The wallet and database are checked at the same time, each with a 3-second limit; the layer-1 check and Ootle answers come from the gateway's own last checks, so the probe never waits on them. Requests that arrive while a check is running share it and get its answer, so concurrent requests ask the wallet once between them; nothing is cached, and a request after a check has finished runs a new one. A `503` for `wallet_checked` alone means the wallet answers but is not seeing new blocks (stuck, catching up, a network without blocks, or for a few minutes a slow network with two long gaps between blocks in a row), or its checks keep failing (see the log), and layer-1 invoices past their deadline are being held open. |

The API token is `TARIPAY_API_AUTH_TOKEN` (or `api_auth_token` in the config file); like
the other secrets it has no CLI flag. **If it is not set, both `POST` endpoints are disabled and
answer `503`**, so invoice creation is never left open.

### Creating an invoice

`POST /invoice` takes a body that is a single JSON object, at most 64 KiB in total.
Nothing but whitespace may follow the object. Fields the gateway does not know are
ignored.

| Field | Required | Meaning |
|---|---|---|
| `order_ref` | yes | The store's reference for the order, 1 to 255 bytes, without control characters (such as NUL, tab, CR, LF, ESC, DEL or U+0080 to U+009F) or bidirectional formatting characters (such as U+202E). |
| `amount_utari` | yes | The amount to bill, as a JSON integer from 1 to 9223372036854775807. On layer 1 it is in microtari (1 XTM is 1,000,000 microtari). On Ootle it is in the smallest unit of the configured resource. |
| `chain` | no | `"l1"` (the default) or `"ootle"` (see [Ootle invoices](#ootle-layer-2-invoices)). |

The response is the invoice (see [The invoice object](#the-invoice-object)): `201` for a
new invoice, `200` for the order's existing open invoice.

### Retries and billing an order again

While an order has an open invoice (`pending`, `seen` or `underpaid`), sending the same
request again is safe:

- the same `order_ref`, `amount_utari` and `chain` return that invoice with `200`, so a
  request whose response was lost can simply be sent again;
- the same `order_ref` with a different amount, or on a different chain, is
  `409 Conflict` with `"reason": "amount_or_chain"`. The body includes the open invoice,
  so the store can adopt it, show it, or cancel it with `POST /invoice/{id}/cancel`
  (possible only while no payment has been seen, and only if the customer has
  abandoned or changed the order: see the caveat below) before asking for a new one.
  That does not apply to a `pending` invoice past its `expires_at`, described next.

A `pending` invoice whose `expires_at` has passed is still open until the gateway marks
it `expired`, and a payment made on time may still confirm it: the gateway only expires
an invoice once it has checked the wallet since the deadline (see
[Expiry waits for the wallet](#invoice-lifecycle-and-webhook-events)), which normally
takes a few minutes and lasts as long as the wallet is down. Until then any request for
its order, whatever the amount and chain, is `409 Conflict` with that invoice and
`"reason": "overdue"`. It may close as `confirmed` (the on-time payment found, for
example once a wallet outage ends) as well as `expired`, so do not treat the `409` as
"retry until it succeeds": once the invoice closes for any reason, the same request
creates a new invoice, also for an order that has just been paid. It can still be
cancelled, but a payment made on time is then reported as `payment.late` on a
cancelled invoice, as it is for any `pending` invoice cancelled while a payment is on
its way (see below), so wait for it to close instead.

Once an order's invoice is closed (`confirmed`, `expired` or `cancelled`), the same
`order_ref` creates a brand-new invoice with a new address. The gateway does this on
purpose, so that an order number the store reuses later still works, but it means the
gateway cannot tell a retry from a request to bill the order a second time. **A retry is
only safe while the order's invoice is open.** Before asking for another invoice for an
order that already has one, the store must read the invoice it stored with
`GET /invoice/{id}`, and then:

- if that invoice is `seen`, `underpaid` or `confirmed`, it must not bill the order
  again: the customer has paid or is paying. Wait for the invoice's webhooks instead;
- if it is `expired` or `cancelled` but `amount_received_utari` or `amount_seen_utari` is
  above zero, a payment has arrived for it or is on its way, and the merchant has to
  settle that with the customer before billing again;
- if it is `expired` or `cancelled` with nothing received, it may request a new invoice;
- if it is still `pending` and its `expires_at` has not passed, keep using it: the same
  `POST /invoice` returns it. Cancel it only when the customer has abandoned or changed
  the order, never as a routine refresh (for example on a checkout reload, or to
  restart the timer). A payment sent in the last few minutes may not be visible yet: on
  layer 1 until it is mined and the wallet has scanned it, on Ootle for up to the wallet
  daemon's two-minute scan delay plus a poll interval. If such a payment arrives after
  a cancel, it is recorded on the cancelled invoice and reported as `payment.late`, and
  a replacement invoice would bill the customer a second time;
- if it is still `pending` but its `expires_at` has passed, a payment made on time may
  still confirm it. Do not bill the order again, and do not show the old invoice's
  address again, while it is open; `POST /invoice` for the order answers `409` until it
  closes. It may close as `confirmed` (`payment.confirmed`) rather than `expired`
  (`invoice.expired`): read it again once it has closed and apply the rules above. A
  payment made after `expires_at` (see *On time* under
  [Invoice lifecycle](#invoice-lifecycle-and-webhook-events)) does not pay
  the order: the gateway closes the invoice as `expired` and records the payment in the
  same step, so the expired invoice already shows it in `amount_seen_utari` (or
  `amount_received_utari`), and reports it with `payment.late` once it confirms.

### The invoice object

`POST /invoice`, `POST /invoice/{id}/cancel` and `GET /invoice/{id}` all return an
invoice in this form, and a `409` from either `POST` endpoint carries one under
`"invoice"`:

```json
{
  "id": "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11",
  "payment_id": "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11",
  "order_ref": "1042",
  "amount_utari": 25000000,
  "amount_received_utari": 0,
  "amount_seen_utari": 25000000,
  "address": "<address to pay>",
  "chain": "l1",
  "status": "seen",
  "created_at": "2026-12-11T10:00:00Z",
  "expires_at": "2026-12-11T10:30:00Z"
}
```

| Field | Meaning |
|---|---|
| `id` | The invoice's id, a UUID. Store it with the order: it is how the invoice is read and cancelled, and webhooks name it. |
| `payment_id` | The payment ID the address carries, which the gateway uses to match payments to the invoice. Currently the same value as `id`. |
| `order_ref` | The `order_ref` the invoice was created for. |
| `amount_utari` | The amount billed, in the unit described for `amount_utari` above. |
| `amount_received_utari` | Confirmed funds received so far, including any that arrived after the invoice closed. |
| `amount_seen_utari` | **Unconfirmed.** The total of payments the wallet has seen for this invoice that are not confirmed yet. It lets a checkout page say that a payment is on its way, and whether it is short, while it confirms. It can go down again (a payment the wallet rejects drops out of it), and a payment moves from it into `amount_received_utari` when it confirms. It also counts payments that arrive after the invoice closed, while they wait to confirm. **Never release goods because of it**: only the status `confirmed` means the invoice is paid. |
| `address` | Where the customer pays. On layer 1 it is the wallet's one-sided address with the payment ID embedded. On Ootle it is the merchant account's address with the payment ID as its destination tag. |
| `chain` | `l1` or `ootle`. |
| `status` | `pending`, `seen`, `underpaid`, `confirmed`, `expired` or `cancelled` (see [Invoice lifecycle](#invoice-lifecycle-and-webhook-events)). Invoices created by older versions of the gateway can also be `rejected`, which is closed. Only `confirmed` means paid in full. |
| `created_at` | When the invoice was created, in RFC 3339 format, in UTC, to the second. |
| `expires_at` | The deadline by which a payment must have been made, in the same format: on layer 1 it must be mined by then, and the gateway dates it by its block, however late it learns of it (see *On time* under [Invoice lifecycle](#invoice-lifecycle-and-webhook-events)). It is `TARIPAY_INVOICE_TTL_MINUTES` / `invoice_ttl_minutes` (default 30) minutes after `created_at`. |
| `confirmed_at` | When the invoice was confirmed, in the same format. The field is left out until then. |

Amounts are JSON integers and can be as large as 9223372036854775807, so read them as
64-bit integers.

### Status codes and errors

Every error from the invoice endpoints is a JSON object:

```json
{"error": "order_ref is required"}
```

- `error` is a message for people. Programs should act on the status code, not on the
  wording.
- `500` and `502` responses add `correlation_id`. Their message never includes internal
  detail; the gateway's log has the full error next to the same id.
- A `409` adds `invoice`, the invoice the request conflicts with, in the form above.
  A `409` from `POST /invoice` also adds `reason`: `overdue` when the order's invoice
  is `pending` and past its `expires_at` but not closed yet, `amount_or_chain` when its
  open invoice is for a different amount or on a different chain. Act on `reason`, so
  the store does not have to compare `expires_at` with its own clock.

| Status | `POST /invoice` | `POST /invoice/{id}/cancel` | `GET /invoice/{id}` |
|---|---|---|---|
| `200` | The order's open invoice for the same amount and chain, unchanged. | The invoice is now cancelled, or already was. | The invoice. |
| `201` | A new invoice. | | |
| `400` | The body is larger than 64 KiB, or is not a single JSON object (including anything but whitespace after the object); `order_ref` is missing, longer than 255 bytes, or contains a control or bidirectional formatting character; `amount_utari` is missing, 0 or too large; or `chain` is not `l1` or `ootle`, or names a chain this gateway has not enabled and the order has no open invoice (an order whose open invoice is on a chain switched off since still gets `200` or `409` with it). | The id is not a UUID. | The id is not a UUID. |
| `401` | The API token is missing or wrong. The body is `{"error":"unauthorized"}`. | The same. | |
| `404` | | No invoice has this id. | No invoice has this id. |
| `409` | The order already has an open invoice for a different amount or on a different chain (`reason` `amount_or_chain`), or its `pending` invoice is past its `expires_at` but not closed yet (`reason` `overdue`; it may still close as `confirmed` or `expired`). | A payment has been seen for the invoice (`seen` or `underpaid`), or it is closed in another way (`confirmed`, `expired`, or `rejected` on an invoice from an older version). | |
| `500` | The gateway's own database failed. | The same. | The same. |
| `502` | The wallet could not supply an address, so no invoice was created. On `ootle` this also means the gateway is not issuing Ootle invoices at the moment (see [Ootle invoices](#ootle-layer-2-invoices)), which can last until the operator acts (for example after the receiving account or resource was changed); `GET /health`'s `ootle_connected` tells that apart from a passing failure, and the store can offer layer 1 meanwhile. | | |
| `503` | No API token is configured, so the endpoint is disabled. | The same. | |

A `400`, `401` or `404` will happen again if the same request is sent unchanged. A `409`
from `POST /invoice` does not mean that the same request will succeed later: it names
the invoice the order already has. Read that invoice (the `invoice` in the body, or
`GET /invoice/{id}` later) and follow
[Retries and billing an order again](#retries-and-billing-an-order-again). A `pending`
invoice past its `expires_at` (`reason` `overdue`) can close as `confirmed` (an on-time
payment found late, for example after a wallet outage) as well as `expired`, and once
the invoice closes for any reason, `POST /invoice` for the order creates a new invoice.
So ask again only if the old invoice is `expired` or `cancelled` with
`amount_received_utari` and `amount_seen_utari` both `0`; if it is `seen`, `underpaid`
or `confirmed`, the order is paid or being paid. A `409` from the cancel endpoint lasts
as long as the invoice stays as it is: cancelling a `seen` invoice can succeed later if
the wallet rejects every payment seen for it, which returns it to `pending`.
After a `500` or `502`, try again later: a repeated `POST /invoice` returns any invoice
the failed attempt did create, and cancelling twice is harmless. A path or method the
gateway does not serve gets Go's plain-text `404` or `405` rather than JSON.

## Ootle (layer 2) invoices

The gateway can also take payments on the Tari Ootle network, from the merchant's own
`tari_ootle_walletd`. It is off unless `TARIPAY_OOTLE_WALLETD_URL` is set. The gateway
only ever reads from the Ootle wallet (the account's address and the outputs it has
received); it never asks it to sign or send.

An Ootle invoice's `address` is the merchant account's Ootle address with the invoice's
payment ID as its **destination tag**, the Ootle counterpart of a layer-1 integrated
address. A wallet paying that address with a stealth transfer carries the tag in the
transfer's encrypted memo, and the gateway matches received outputs to invoices by it.
No on-chain contract and no per-invoice transaction is involved, and the code is plain
Go (no cgo, no Tari SDK).

| Setting (env / config file) | Default | Meaning |
|---|---|---|
| `TARIPAY_OOTLE_WALLETD_URL` / `ootle_walletd_url` (flag `-ootle-walletd-url`) | none: Ootle off | The wallet daemon's JSON-RPC address, e.g. `http://127.0.0.1:5100`: an absolute `http://` or `https://` URL with a host and no `?` query, `#` or `@` after the host, or the gateway does not start. The daemon serves plain HTTP: an `http://` URL to an IP address other than loopback, or to a name with a dot in it, is logged as `INSECURE` (use the same host or Docker network, or a VPN or TLS proxy). Redirects are not followed. |
| `TARIPAY_OOTLE_WALLETD_API_KEY` / `ootle_walletd_api_key` | none | A wallet daemon API key, sent as a bearer token. Without one the gateway requests short-lived read-only tokens, which only works when the daemon runs with authentication `none`, and logs `INSECURE`: such a daemon gives anyone who can reach it any permission, spending included. The gateway also asks the daemon at every start whether it hands out tokens without credentials, and logs `INSECURE` if it does, key or not. |
| `TARIPAY_OOTLE_ACCOUNT` / `ootle_account` | the wallet's default account | Name of the account that receives payments. |
| `TARIPAY_OOTLE_RESOURCE_ADDRESS` / `ootle_resource_address` | native Tari | The one resource Ootle invoices are paid in. `amount_utari` is in that resource's smallest unit (microtari for native Tari). Written `resource_` and 64 hex digits; the prefix may be left out and the digits may be upper case, as the wallet daemon accepts, and the gateway uses the daemon's own form (`resource_` and lower-case hex). Anything else stops the gateway at startup. The owner of a resource other than native Tari can freeze payments in it after they were counted, and may be able to burn them, and its rules may let others do the same, so the gateway warns at startup (docs/DEPLOYMENT.md, "Wallet daemon indexer trust"). Such a payment stays counted, and is logged with `PAYMENT COUNTED BEFORE THIS CHECK` once the wallet lists it frozen or burnt. |
| `TARIPAY_OOTLE_POLL_SECONDS` / `ootle_poll_seconds` | `15` | How often received outputs are checked. |

Ootle invoices follow the same lifecycle and send the same webhooks as layer-1 ones
(webhooks carry `"chain"`), with these differences and limits:

- Ootle finalises a transaction when it commits, so an output the wallet reports on
  chain is `confirmed` at once; there is no confirmation depth.
- Only stealth transfers that carry the tag are matched. A payment sent to the
  merchant's address without the tag (or by a wallet that drops it) arrives in the
  wallet but is not attributed to any invoice. The tag travels in the output's memo. A
  payer's wallet that puts its own address in the memo (the daemon's
  `attach_sender_address`) carries the invoice's tag there too, and the payment is
  matched as usual; a transfer that sets an empty `destination_tag` drops it. Either
  way the payer chooses the tag, so it only says which invoice a payment is for, never
  that it may be counted.
- A payment only counts towards an invoice on its own chain.
- Only an output the merchant's account alone can spend counts: a **key-path**
  stealth output (`pay_to` a stealth public key, the wallet daemon's default for a
  transfer), not frozen, in the configured resource, that the wallet holds as the
  account's own (`Unspent`, `LockedForSpend` or `LockedUnconfirmed`). A payer can
  instead lock an output with a condition tree (`pay_to` `AccessRule`,
  `TemplateFunction` or `Conditions`, TIP-0006), alone or next to a key path; whoever
  the conditions name, for example the payer, can then spend it back after the store
  has shipped. A payer can also send an output whose spend key is their own: the
  wallet stores it as `Invalid`, and lists it as `Spent` once the payer has spent it
  back. So none of these ever pays an invoice: an output locked by conditions, a
  frozen one, one in another resource, one whose spend authorization the daemon does
  not report in a form the gateway knows (an older or newer daemon), one the wallet
  marks `Invalid`, one it lists as `Burnt` (the resource's issuer destroyed its
  value), and one the gateway first sees as `Spent`, as the wallet's list cannot show
  who spent it. It is recorded on the invoice as `rejected` and logged with
  `PAYMENT NOT COUNTED ... NEEDS MANUAL REVIEW`; settle with the customer outside the
  gateway, which has no way to accept it afterwards. An output first seen `Spent` is
  most often one the merchant's own wallet spent while the gateway was not watching:
  see "Ootle outputs first seen Spent" in [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md).
- An output is decided when the gateway first sees it, and the decision stands:
  - A refusal is never reversed. An output refused when first seen stays `rejected`
    even if it later passes every check (a frozen output unfrozen, or an `Invalid`
    one the wallet lists as `Unspent` again): a payer can make an output look clean
    after it was refused. It is logged for review instead, once per run of the
    gateway and again whenever the wallet lists it differently.
  - A payment counted is never taken back. The merchant spending an output the
    gateway counted is not reported. An output counted before that now fails a check
    in another way (frozen, burnt or invalidated after it was counted), or that a
    release before these checks counted while the wallet already listed it `Spent` or
    `Burnt`, stays counted and is logged with `PAYMENT COUNTED BEFORE THIS CHECK ...
    NEEDS MANUAL REVIEW`: its invoice may have been paid, and the order shipped,
    with it.
  - An output in a status this release does not know (a newer wallet daemon's) is
    recorded as `seen`, which does not pay the invoice, and logged with `OOTLE OUTPUT
    NOT COUNTED YET ... NEEDS MANUAL REVIEW`. It counts once the wallet lists it
    `Unspent` or `LockedForSpend` on chain, and is refused if the wallet lists it
    `Spent`, `Invalid` or `Burnt`.
  - An output first seen while its invoice is held for a wallet check, or kept open
    by the settle grace, is decided then too. A refusal is recorded at once, so it
    stands across a restart of the gateway like any other. An output that would
    count is only recorded once the invoice has been decided (it came after the
    invoice's `expires_at`, so it never pays the invoice: it is reported as
    `payment.late` or `payment.overpaid`). If the gateway restarts in between, it
    decides that output again from what the wallet then lists: one the merchant's
    wallet has spent meanwhile is then refused as first seen `Spent`, and no
    `payment.late` is sent for it.
- An output the gateway can never record is logged with `NEEDS MANUAL REVIEW` and
  skipped: it does not count towards its invoice, and it does not stop polls
  completing. In practice that is an output whose value, alone or added to what the
  invoice has already received, is more than 9223372036854775807 of the resource's
  smallest unit, which only a resource with many decimals allows. A database that is
  down or refusing writes is different: polls do not complete until it is back.
- The wallet daemon does not report when an output arrived, and it only finds new
  outputs with a scan it runs once a minute, so it can list an output a while after it
  was sent. The gateway allows two minutes for that:
  - An output first seen by a poll is dated two minutes before the start of the last
    poll that counted without it (a poll counts when it completes and started after
    the daemon had been answering for two minutes; see below), the earliest it can
    have been sent, so a payment made on time still counts as on time if the daemon
    had not scanned it yet or polls were failing. It is never dated before its
    invoice was created.
  - An unpaid Ootle invoice is only expired once a poll that started at least two
    minutes after its deadline has completed and counted.
  - After a poll in which the daemon did not answer (it may have been restarted, and
    a restarted daemon answers before it has finished scanning for what it missed),
    polls count again only once it has answered for two minutes. Until then invoices
    past their deadline stay open, and new outputs are dated as above from the last
    poll before it stopped answering. The log says when this starts and ends.
  - The same applies when the gateway starts, since the daemon may have started with
    it: for about two minutes no Ootle invoice is expired. The start of the last poll
    that counted is kept in the database, so across a restart of the gateway new
    outputs are dated from the last poll that counted before it went down, exactly
    as across an outage of the daemon. That start comes from the gateway's clock. One
    later than the start of the current poll means the clock has been set back since
    (a fast clock corrected while the gateway ran or across a restart): the gateway
    logs a `WARNING`, dates new outputs by the current poll instead, and stores the
    corrected start once a poll counts, so no output is dated after the poll that
    found it. A payment made while the clock was wrong may still be judged by it.

  This gives the payer the benefit of the doubt for the length of an outage, of the
  daemon or of the gateway, plus up to about two minutes. The two minutes and the
  benefit of the doubt are provisional policy choices. When no poll that counted has
  been kept, new outputs are dated from when the oldest Ootle invoice that is still
  open was created, the earliest a payment to any of them can have been made. That
  covers the first start after upgrading from a version that did not keep the start
  of the last poll (the upgrade stores that date) and a gateway that went down before
  any of its polls counted. Only when no Ootle invoice is open either (the first
  start with Ootle on) are outputs dated two minutes before the gateway's first
  poll.
- While polls are not completing (the daemon is down, its API key no longer works, or
  it now serves a different account), an Ootle invoice past its deadline stays open
  until a poll that started at least two minutes after the deadline completes and
  counts, as described above; this applies to each invoice from its own deadline.
  Separately, once the last complete poll finished more than three poll intervals plus
  one minute ago, and from startup until the first poll completes, the gateway stops
  issuing Ootle invoices (`POST /invoice` answers `502`) and `GET /health` reports
  `ootle_connected: false`. It does the same if polls have been completing but none
  has counted for that long plus two minutes, because the daemon keeps failing before
  it has answered for two minutes in a row: invoices past their deadline are held open
  all that time, and that should not look healthy.
- Changing the receiving account while Ootle invoices are open (a new
  `TARIPAY_OOTLE_ACCOUNT`, or a recreated daemon with another default account) is
  treated the same way, because payments to those invoices go to an account the
  gateway would no longer watch. This is checked before every poll, so it makes no
  difference whether the change happens while the gateway runs or while it is down.
  The gateway still starts, and layer-1 invoices carry on, but every Ootle poll fails
  with an error that names the account served, the invoices issued for another one
  and what to do: those invoices are held open rather than expired as unpaid, and no
  Ootle invoices are issued, until the daemon serves their account again. Their
  payments are then found and the invoices decided as usual, and once none is open
  the gateway moves to the new account without a restart. To move to another
  account, wait until no Ootle invoice is open before changing it.
- Changing `TARIPAY_OOTLE_RESOURCE_ADDRESS` while Ootle invoices are open is treated
  the same way, because polls list outputs in the configured resource only and would
  never see payments to invoices issued in the old one. Each Ootle invoice records the
  resource it is paid in (invoices issued before this was recorded are taken to be in
  the configured one). Set it back; the error names the old resource. Waiting does not
  help: while polls are refused, invoices in the old resource never close by
  themselves. To move to another resource, wait until no Ootle invoice is open before
  changing it.
- Switching Ootle off (unsetting `TARIPAY_OOTLE_WALLETD_URL`) while Ootle invoices are
  open does not expire them unchecked: nothing can show whether they were paid, so
  they are held open past their deadline. The gateway logs a `WARNING` at startup
  naming them, and `GET /health` answers `503` with `ootle_connected: false` until
  Ootle is configured again (their payments are then found and dated as above, and
  the invoices decided as usual). Once none is open, `ootle_connected` is left out
  again. To switch Ootle off, wait until no Ootle invoice is open.
- **In those three cases, restore the setting; do not cancel the invoices to clear
  the error.** Cancelling them (`POST /invoice/{id}/cancel`) would clear it too, but
  while nothing can see their payments a cancel always succeeds, even for a customer
  who has already paid. The store then reads a `cancelled` invoice with nothing
  received and may bill the order again, and the payment is only reported, as
  `payment.late` on the cancelled invoice, once the invoices can be checked again
  (never, if they cannot). Cancel one only if the old setting really cannot be
  restored (the old daemon or account is lost), and only after checking the Ootle
  wallet that invoice pays to (its `address`), in the resource it was issued in, for
  an output carrying its payment ID.
- Every poll lists all of the account's outputs in the resource, spent ones
  included; the daemon has no incremental query. Anyone who knows the address in an
  Ootle invoice can make that list longer with dust payments, so the gateway reads it
  as a stream and keeps only outputs that are new or changed since its last poll and
  whose payment ID belongs to one of its invoices: its memory does not grow with the
  list, and no size refuses it. Outputs tagged with payment IDs no invoice has (which
  anyone can make up) are looked up a thousand to a database query as the list is
  read, and only logged; the gateway does not record them, so after a restart they
  cost one query per thousand, not a database transaction each. A poll still fails
  if the daemon takes more than 60 seconds to send the list (see DEPLOYMENT.md,
  Known limits).

## Invoice lifecycle and webhook events

An invoice is `pending` until the wallet sees a payment, then `seen`, then `confirmed`
once confirmed payments cover the invoiced amount. Confirmed payments that do not
cover it leave the invoice `underpaid` until a top-up arrives. Status is derived from
the invoice's recorded transactions, so it does not move backwards (the one exception:
if the only payment seen is rejected by the wallet, the invoice returns to `pending`
and can be paid again).

- A layer-1 payment counts as **confirmed** once it has
  `TARIPAY_CONFIRMATION_DEPTH` / `-confirmation-depth` / `confirmation_depth`
  confirmations (default 10, minimum 1), the block holding the payment being the
  first. The gateway counts this itself from the payment's mined height and the
  wallet's chain height, so the wallet's own confirmation setting does not shorten
  it. Until then the payment is `seen`. Waiting payments are re-checked every 30
  seconds.
- A layer-1 payment whose outputs are **time-locked** (the payer set a maturity or
  script lock, so the merchant cannot spend them until a later block) stays `seen`
  until the wallet's chain height reaches that block, and only then counts. Ordinary
  payments carry no lock. Holding locked payments rather than counting them is a
  provisional policy choice.
- Besides following the wallet's live event stream, the gateway looks every open
  layer-1 invoice up in the wallet every two minutes and whenever the stream
  reconnects, and every 30 minutes (and on reconnect) looks again at invoices that
  closed, or whose deadline passed, in the last 24 hours (an invoice held open for the
  wallet, as described below, can close long after its deadline), so a payment whose
  event was missed, or could not be recorded because the database was briefly
  unavailable, is still found. These intervals are provisional. While the wallet's
  state cannot be read, a check stops at that first failed call instead of asking
  about every invoice. A failing check, like a failing Ootle poll, expiry sweep,
  webhook worker pass, connection to the wallet's event stream or `GET /health`
  dependency, is logged when it starts failing, when the failure changes and every 10
  minutes while it lasts (with a count of the repeats in between), and once more when
  it succeeds again; the 10 minutes is provisional. For `wallet_checked` and
  `ootle_connected`, whose messages say how long the failure has lasted, "changes"
  means the reason changes (for example from a stuck wallet to one catching up, or
  from polls failing to polls not counting), not just the time in the message. A pass
  that fails for several invoices or payments logs one line with how many and the
  first reason. Payments whose payment ID has the form the gateway issues for
  invoices but matches no invoice in its database (after a database restore, for
  example) are logged once per payment ID per run of the gateway, each named, up to
  20 on a line: on Ootle by the poll that meets them, on layer 1 only by a live
  wallet event received while the gateway and its database are up, since the
  periodic wallet checks only look up invoices the database has (see
  [What to watch](docs/DEPLOYMENT.md#what-to-watch) in the deployment guide).
- **On time** means the payment was *made* at or before the invoice's `expires_at`,
  as the gateway dates it, however late the gateway learns of it: on layer 1 by the
  block that holds it (so it must be mined by then), on Ootle from the last poll that
  counted without it (see [Ootle (layer 2) invoices](#ootle-layer-2-invoices)). It
  does not have to be confirmed by then. The database keeps that date in the
  `first_seen_at` column of `invoice_transactions`, despite the name. It is never
  earlier than the invoice's `created_at`, since no payment to an invoice can be made
  before the invoice exists: a date from before it (an Ootle output found after a
  restart, dated from a poll before the invoice was created; or a block whose
  timestamp, or a wallet whose clock, is behind the gateway's) is recorded as
  `created_at`. That never changes whether a payment is on time, because `created_at`
  is always before `expires_at`.
- An invoice not paid in full is closed as `expired` once `expires_at` passes. If an
  on-time payment is still waiting to confirm, it stays open for a further grace
  period (`TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES` / `payment_settle_grace_minutes`,
  default 60, `0` to disable). The grace period is for on-time payments only: a
  payment made after `expires_at` never counts towards the invoice, however soon it
  confirms. While the grace period keeps the invoice open, such a payment is not
  recorded on it unless the gateway refuses it (see below), and it does not show in
  `amount_seen_utari` or `amount_received_utari`; once the invoice has been decided
  it is recorded and reported, as `payment.late` if the invoice expires (in the
  same step, so `invoice.expired` already carries it) or as `payment.overpaid` if an
  on-time payment confirms it. A time-locked on-time payment (see above) keeps the
  invoice open for the grace period like any other unconfirmed one.
- **Expiry waits for the wallet.** An unpaid invoice is only expired once the gateway
  can tell that a payment made before its deadline would have been found. For Ootle
  that is a complete poll of the wallet daemon that counts and started at least two
  minutes after the deadline (the daemon's scan delay; see
  [Ootle (layer 2) invoices](#ootle-layer-2-invoices)). For layer 1 the wallet can
  answer every call while seeing nothing new (its base node may be stuck, or it may
  still be scanning blocks it missed), and it does not report the chain's tip, so the
  gateway judges it by how its scanned height moves between its checks (every two
  minutes). A layer-1 invoice is expired once (1) a check that started more than a
  minute after the deadline read the wallet's height, (2) a later check found the
  height had gone up, so the wallet was taking in new blocks after the deadline, and
  (3) a check that started at least a minute after that looked every open invoice up,
  all while the wallet was online, answered every lookup, and its height neither went
  down (a rescan or a reorganisation) nor climbed more than 10 blocks faster than one
  every two minutes (catching up). After the gateway starts, and after any check that
  failed one of those tests, the wallet must pass them for two minutes before its
  checks count again.

  In practice, with two-minute blocks an unpaid layer-1 invoice is expired about 6 to
  12 minutes after its deadline (median 7; slow blocks make it longer, about 1 in 100
  takes over 15 minutes); an Ootle invoice about 2 to 3 minutes after (the next poll
  to start two minutes past the deadline, then the expiry sweep, which runs every
  minute). After the gateway restarts, or once the layer-1 wallet is back to normal
  after an outage, a stall or a catch-up, layer-1 invoices already past their deadline
  are expired 6 to 13 minutes later (median 7 to 9). While the wallet is down,
  offline, stuck, catching up or unreachable, invoices past their deadline stay open
  however long that lasts, so a customer who paid on time is not reported late because
  the gateway could not see the payment. The log says when that starts and why (a
  height that has not moved for 20 minutes is reported as stuck), what held invoices
  are waiting for, and when expiry resumes; if no layer-1 check has counted for 40
  minutes (counting from the gateway's first check after a restart, if none has
  counted since; for example, a stuck base node, a wallet that will not catch up, or a
  network that makes no blocks), `GET /health` answers `503` with
  `wallet_checked: false`. A healthy chain's quiet spells can cause this too, for a
  few minutes until the next check counts: after a gap of over 20 minutes with no
  block, the block that ends it does not count, so a second long gap soon after (for
  example 24 minutes, then 18) fails the probe. On mainnet that is rare (about once in
  30 to 40 years, by simulation); on a test network averaging 4 to 6 minutes between
  blocks, expect it from about once a week to a couple of times a day. The gateway cannot tell a wallet catching up slower than
  about 10 blocks per check from one at the tip, nor a base node following a fork that
  still makes blocks from a healthy one.

  A payment is dated by the block that holds it, so one mined before the deadline is
  on time however late the wallet finds it; if the gateway cannot read that date when
  the payment's live event arrives after the invoice's `expires_at`, it waits for its
  next look at the wallet (within two minutes while the invoice is open) rather than
  dating the payment from the event, whether the invoice is held or kept open by the
  settle grace period. A payment made after the deadline
  does not close a held invoice either (nor one the settle grace period keeps open): it
  is recorded, and reported as late or as an overpayment, only once the invoice has
  been decided. If the invoice is then expired
  (or cancelled), the payment is recorded in the same step, so `invoice.expired`
  carries any confirmed amount and the closed invoice shows the payment in
  `amount_seen_utari` or `amount_received_utari` from the moment it closes. A
  payment the gateway refuses (a layer-1 transaction the wallet reports rejected,
  or an Ootle output it does not count) is recorded as `rejected` as soon as the
  gateway has a date for it, which neither pays the invoice nor keeps it open: at
  once for an Ootle output or a layer-1 transaction found by a wallet check; a
  layer-1 rejection reported by a live event waits for the next wallet check, within
  two minutes. The one-minute margin, the two-minute
  settle time, the 20-minute stuck limit, the 10-block catch-up allowance and the
  40-minute health limit are provisional. An invoice that is held keeps its status
  (usually `pending`; it can also be `seen` or `underpaid`) with an `expires_at` in the
  past, and a payment made on time may still confirm it: the store must not bill the
  order again until it has closed (for a `pending` one, `POST /invoice` for the order
  answers `409` until then; see
  [Retries and billing an order again](#retries-and-billing-an-order-again)).
- Money that arrives on a closed invoice never changes its status. It is still added
  to `amount_received_utari` and reported, so the merchant can decide what to do.

### Webhook payload

Every webhook is a JSON object with the same fields, whatever the event. A field that
does not apply to an event is still present, as an empty string or `0`.

| Field | Type | Meaning |
|---|---|---|
| `event` | string | What happened (see the table of events below). |
| `invoice_id` | string (UUID) | The invoice the event is about: the `id` that `POST /invoice` returned. |
| `order_ref` | string | The store's order reference the invoice was created with. |
| `payment_id` | string | The invoice's payment ID, the one carried in its `address`. |
| `status` | string | The invoice's status after the event: `pending`, `seen`, `underpaid`, `confirmed`, `expired` or `cancelled`. |
| `chain` | string | The network the invoice is paid on: `l1` or `ootle`. |
| `amount_utari` | integer | The invoiced amount, in microtari (for an Ootle invoice, the smallest unit of the accepted resource). |
| `amount_received_utari` | integer | Confirmed funds received for the invoice so far, in the same unit. `0` until a payment confirms. |
| `tx_id` | string | The transaction that caused the event. Empty for `invoice.expired` and `invoice.cancelled`. On a merged `payment.underpaid`, `payment.overpaid` or `payment.late` (see [Delivery](#delivery)), the most recent of the transactions it reports. |
| `confirmed_at` | string | When the invoice was confirmed (RFC 3339), on `payment.confirmed`. Empty on every other event. |
| `delivery_id` | string (UUID) | Identifies this webhook. It is the same on every retry of it. |
| `created_at` | string | When the event happened (RFC 3339, UTC), not when this attempt was sent. |

### Matching webhooks to orders

One order can have several invoices over time. Once an order's invoice is closed
(confirmed, expired or cancelled), `POST /invoice` with the same `order_ref` creates a
new one. A `pending` invoice past its `expires_at` is not closed: it stays the order's
invoice, and `POST /invoice` for the order answers `409` with it, until the gateway
closes it (as `expired`, or as `confirmed` if an on-time payment turns up). Webhooks about the earlier
invoice can still arrive after the new one exists: any webhook for it that was still
being retried (including its `payment.confirmed`, if the store's endpoint was down
when that was first sent), its `invoice.expired`, or a `payment.late` for money sent
to its address.

The store should keep the `id` that `POST /invoice` returned as the order's current
invoice and match every webhook by `invoice_id`, not by `order_ref` alone. What to do
with a webhook for one of the order's earlier invoices depends on whether it reports
money:

- **Money received: never drop it.** A `payment.confirmed` for an earlier invoice
  means the customer paid that invoice in full, even though a newer invoice exists:
  mark the order paid, or at least flag it to the merchant. A `payment.underpaid`,
  `payment.overpaid` or `payment.late` for an earlier invoice, or any other webhook
  for it whose `amount_received_utari` is above `0` (such as the `invoice.expired` of
  a part-paid invoice), means money arrived at that invoice's address: bring it to the
  merchant's attention. `amount_received_utari` is the running total for its invoice,
  so several webhooks can report the same money.
- **No money: leave the order alone.** A `payment.seen` or `payment.rejected` for an
  earlier invoice, or its `invoice.expired` or `invoice.cancelled` with
  `amount_received_utari` of `0`, must not change the order. An earlier invoice
  expiring says nothing about the current one, which may already be paid.

Before calling `POST /invoice` again for an order that already has an invoice (for
example when the customer reloads the checkout page), the store must read that invoice
with `GET /invoice/{id}` and follow
[Retries and billing an order again](#retries-and-billing-an-order-again): do not bill
the order again if it is `seen`, `underpaid` or `confirmed`, if it is `expired` or
`cancelled` with money received or seen, or if it is still `pending` past its
`expires_at`.

### Delivery

Webhooks are `POST`ed as JSON to the callback URL (`TARIPAY_WEBHOOK_CALLBACK_URL`, flag
`-webhook-callback-url`, or `webhook_callback_url` in the config file), signed with
`X-TariPay-Signature: sha256=<hex HMAC-SHA256 of the raw body>`. Verify the signature
before trusting anything in the body.

- **The callback URL must answer directly.** It must be an absolute `https://` (or
  `http://`) URL with a host and no `#` fragment or `@` after the host; the gateway
  refuses to start with anything else, with an error that never repeats the URL. A
  user name or password in it must have any `/`, `?`, `#`, `@` or `%` percent-encoded.
- **Use `https://`.** An `http://` callback URL to a host other than this machine
  (`localhost` or a loopback address) is accepted, for a store on a private network
  you trust, but logged with a `WARNING` at every start: each webhook, with its order
  reference and amounts and anything in the URL, crosses the network in clear. The
  signature stops forgery, not reading. If such a URL has a user name or password,
  the warning is `INSECURE`. Redirects are not
  followed: a `301`, `302`, `303`, `307` or `308` answer counts as a failed attempt, is
  retried, and shows in the admin UI with its status code. Following one would turn
  the signed `POST` into an empty `GET`, or send the signed body on to another
  address. Use the exact address the store's endpoint answers on, with the right
  scheme, host name (with or without `www.`, as the site uses) and trailing slash. A
  URL that only works today through a redirect fails until it is corrected.
- **Answer with a `2xx` status within 10 seconds**, including for events the store does
  not act on. Anything else is retried.
- **At least once.** Any other answer, a redirect, a timeout or a connection failure is
  retried with exponential backoff (30 seconds, doubling, capped at one hour) for up to
  24 hours from when the webhook was queued, and for at most 40 attempts: the gateway
  stops when a failed attempt would put the next retry 24 hours or more after the
  webhook was queued. A retry that fell due within those 24 hours is still made if the
  gateway only gets to it later (because it was busy with other webhooks, or not
  running). A webhook that has not had its first attempt by the end of those 24 hours
  (because it was held back behind an earlier one, see below, or the gateway was not
  running) still gets one attempt. These retry values are provisional.
- **Abandoned webhooks.** When the gateway gives up on a webhook it logs a warning that
  names the delivery, invoice and event, and lists it as *abandoned* on the admin UI's
  webhook page (`/admin/webhooks?status=abandoned`), where it can be retried by hand.
  The dashboard shows how many webhooks are abandoned, and the gateway logs that number
  again at every start. Every attempt is logged with its outcome.
- **De-duplicate on `delivery_id`.** It is the same for every retry of one webhook and
  is covered by the signature. A receiver should ignore a `delivery_id` it has already
  processed.
- **In order per invoice only.** A later webhook for an invoice is not sent while an
  earlier one for the same invoice is still being retried (until the gateway sends it
  or gives up on it, as above). Webhooks for different invoices, including different
  invoices for the same order, can arrive in any order.
- **Always to the URL configured now.** Every attempt, including retries of webhooks
  queued before the callback URL was changed, goes to the callback URL configured when
  the attempt is made. Only the scheme, host and port and a fingerprint of the URL a
  webhook was queued with are kept, for reference; the database never holds the URL
  itself.
  With no callback URL configured, nothing is queued or sent. Webhooks queued earlier
  are kept, unsent, and their 24 hours keep running; once a callback URL is configured
  again, each still gets the first attempt or the retry it was due, as above.
- **Further payments are merged while they wait.** `payment.underpaid` (a further
  partial payment), `payment.overpaid` and `payment.late` only report more money, with
  the invoice's running `amount_received_utari`. When one of them arrives while the
  invoice's latest webhook is the same event and has not been sent yet, that webhook
  is brought up to date (the latest `tx_id`, the new total and `created_at`, the same
  `delivery_id`) instead of a new one being queued. So a run of payments to one
  invoice can arrive as one webhook naming only the last transaction; the ledger and
  the admin UI list every one. Without this, anyone holding an invoice address could
  send it thousands of dust payments and queue a webhook for each ahead of every other
  customer's. A webhook already being sent is never changed: the next payment queues
  a new one.
- Webhooks are queued in the same database transaction as the invoice change they
  report, so one is never lost between the two; sending happens in the background.

### Events

| `event` | Meaning |
|---|---|
| `payment.seen` | First payment seen, not yet confirmed. |
| `payment.underpaid` | Confirmed funds received, less than invoiced. Sent again for further partial payments (merged while unsent, see [Delivery](#delivery)). |
| `payment.confirmed` | Invoice paid in full. |
| `payment.rejected` | The only payment seen was rejected; the invoice is `pending` again. |
| `payment.overpaid` | A further confirmed payment on an already-confirmed invoice. |
| `payment.late` | A confirmed payment on an expired (or cancelled) invoice. |
| `invoice.expired` | Invoice closed unpaid or part-paid. |
| `invoice.cancelled` | Invoice cancelled by the store before any payment was seen. |
