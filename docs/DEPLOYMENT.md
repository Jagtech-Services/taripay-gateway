# Deploying TariPay Gateway

This guide is for the person who runs TariPay Gateway for a store. It covers what you
are running, how to configure and start it with Docker Compose, how to put it on the
internet safely, and how to keep it healthy, backed up and up to date.

It assumes you know your way around a Linux server, Docker and a reverse proxy. It does
not assume you know this project.

Know the status of what you are deploying:

- No container image of the gateway has been published yet. The example builds the
  image from this repository.
- Where this guide says a payment, a wallet or an outage was **tested**, it was observed
  on the Esmeralda test network on 2026-12-11 and 2026-12-12, with builds of the
  gateway from shortly before the version this guide describes. The example Compose
  file was checked separately, with a wallet but without a network to sync from.
  Nothing was tested on mainnet. [What was tested](#what-was-tested) lists all of it
  in one place, and says which build each result comes from.
- Rehearse your own deployment on a test network before you take real payments.

Contents:

- [What you are running](#what-you-are-running)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Run it with Docker Compose](#run-it-with-docker-compose)
- [TLS, the reverse proxy and what to expose](#tls-the-reverse-proxy-and-what-to-expose)
- [Health checks and monitoring](#health-checks-and-monitoring)
- [Webhooks](#webhooks)
- [Database migrations and upgrades](#database-migrations-and-upgrades)
- [Backups](#backups)
- [Go-live checklist](#go-live-checklist)
- [Known limits](#known-limits)
- [What was tested](#what-was-tested)

## What you are running

TariPay Gateway takes Tari payments for one store. The store asks the gateway for an
invoice. The gateway hands back an address in the merchant's own wallet that is unique
to that invoice. When the payment arrives, the gateway tells the store with a signed
webhook.

The money goes straight into the merchant's wallet. The gateway never holds or moves
funds: it only reads from the wallets. One deployment serves one merchant: one gateway,
one database, and that merchant's own wallets.

| Piece | What it does | Who talks to it |
|---|---|---|
| **Gateway** | Creates invoices, watches the wallets for payments, records them, sends webhooks to the store, and serves a small admin UI. | The reverse proxy, and you |
| **PostgreSQL** | Holds the ledger (invoices and the payments recorded against them) and the queue of webhooks. | The gateway only |
| **Layer-1 wallet** (`minotari_console_wallet`) | Holds the merchant's layer-1 keys and funds. The gateway asks it for payment addresses and reads incoming payments over gRPC. Always required. | The gateway only |
| **Ootle wallet daemon** (`tari_ootle_walletd`) | Optional. Holds the merchant's Ootle (layer 2) keys and funds. The gateway reads the account's address and received payments over JSON-RPC. | The gateway only |
| **Reverse proxy** | Provides TLS for all public traffic and forwards only the invoice endpoints to the gateway. You supply it. | The internet |
| **The store** | Creates invoices through the gateway's API and receives its webhooks. For example a WooCommerce plugin. | The gateway, through the proxy |

```
  customer's browser           the store (for example WooCommerce)
          |                         |                  ^
          | GET /invoice/{id}       | POST /invoice    | signed webhooks
          | (HTTPS)                 | (HTTPS)          | (HTTPS)
          v                         v                  |
  +---------------------------------------+            |
  | reverse proxy: TLS, forwards only     |            |
  | /invoice and /invoice/*               |            |
  +-------------------+-------------------+            |
                      | plain HTTP, 127.0.0.1:8090     |
                      v                                |
              +---------------+                        |
              |    gateway    |------------------------+
              +---------------+
               |      |      |
     SQL 5432  |      |      |  JSON-RPC 5100 (optional)
               v      |      v
      +----------+    |    +---------------------+
      | Postgres |    |    | Ootle wallet daemon |---> Ootle network
      +----------+    |    +---------------------+
                      | gRPC 18143 (TLS, password, read-only methods)
                      v
              +----------------+
              | layer-1 wallet |---> Tari network
              +----------------+
```

Everything below the reverse proxy stays private.

A payment goes like this:

1. The store calls `POST /invoice` with an amount and its own order reference. The
   gateway asks the wallet for an address that carries the invoice's payment ID and
   returns the invoice.
2. The customer pays that address from their own wallet.
3. The gateway notices the payment, records it in Postgres and queues a webhook. On
   layer 1 the wallet reports payments as they happen, and the gateway also looks
   every open invoice up in the wallet every two minutes. On Ootle the gateway asks
   the wallet daemon every 15 seconds by default.
4. The store receives the webhooks. The checkout page can also read the invoice's
   status from `GET /invoice/{id}`.

The README describes the [invoice API](../README.md#invoice-api) and the
[invoice statuses and webhook events](../README.md#invoice-lifecycle-and-webhook-events).

## Prerequisites

- A Linux server with Docker Engine 28.0.1 or later and the Docker Compose plugin (the
  `docker compose` command). See
  [Why the Docker Engine version matters](#why-the-docker-engine-version-matters). The
  example file uses the long form of `env_file`, which needs Docker Compose 2.24 or
  later. It was checked with Docker Engine 29.6.1 and Docker Compose v5.3.0.
- A server used for nothing else. Any user or program on the server can reach the
  wallets' ports and read the secrets, so treat the whole server as part of the wallet.
- Git, to fetch this repository. Building the image downloads base images and Go
  modules, so the server needs internet access while it builds.
- A DNS name for the gateway (this guide uses `pay.example.com`), and a reverse proxy
  with a TLS certificate for that name.
- A store that can reach `https://pay.example.com`, and that has an HTTPS address where
  it receives webhooks. The gateway must be able to reach that address.
- Outbound internet access for the wallets, so they can reach the Tari networks.
- `minotari_console_wallet` 6.3.0 or later, the first version that can limit its gRPC
  port to the methods the gateway uses. See [Step 3](#step-3-the-layer-1-wallet).
- A clock kept in sync (NTP). Invoice expiry is decided by the clock.
- For each wallet: its seed words and its password, stored somewhere safe and offline.
- A second wallet with a small balance on the same network, to make test payments.

The gateway is one program and reads the same settings outside Docker, but this guide
only covers Docker Compose. The one difference that matters outside Docker is the
listening address: see [Keep the gateway's port private](#keep-the-gateways-port-private).

### Why the Docker Engine version matters

This guide keeps the wallets private by never publishing their ports. On an older
engine that is not enough. Docker's announcement of Docker Engine 28.0 says that
before 28.0, on Linux with iptables, another machine on the same local network could
reach a container's unpublished ports by routing to the container's address, if the
server forwarded such traffic (IP forwarding on, and a firewall `FORWARD` policy of
`ACCEPT`). Engine 28.0 drops that traffic, and Docker recommends 28.0.1 or later.
On an older engine the layer-1 wallet's gRPC port and Postgres could be reachable by
your neighbours on the network, even with every step of this guide followed. Only
their passwords, and the wallet's TLS from [Step 3](#step-3-the-layer-1-wallet),
would then stand in the way.

Check the version on the server. It must print 28.0.1 or later:

```sh
docker version --format '{{.Server.Version}}'
```

Do not switch this protection off: leave out the daemon option `ip-forward-no-drop`
and the network option `com.docker.network.bridge.gateway_mode_ipv4=nat-unprotected`.

## Configuration

### How settings are read

For each setting the gateway takes the first value it finds, in this order:

1. a command-line flag, for the settings that have one;
2. an environment variable;
3. a TOML config file;
4. the built-in default.

An environment variable set to an empty value counts as not set.

A config file is only read if you name one with `-config` or `TARIPAY_CONFIG_FILE`.
There is no default location. Strings are quoted and numbers are not:

```toml
network = "esmeralda"
wallet_grpc_address = "wallet:18143"
confirmation_depth = 10
```

With Docker Compose the simplest route is environment variables in a file named `.env`,
which is what the example uses. To use a config file instead you would also have to
mount it into the container.

### What the gateway checks when it starts

The README lists every check under
[Checks at startup](../README.md#checks-at-startup). What they mean for you:

- **A misspelled key in a config file stops the gateway.** The error names each
  unknown key and its line, for example
  `unknown setting(s) "confirmation_dept" (line 3): check the spelling against the configuration table in the README`.
- **A misspelled environment variable does not stop it.** A variable that starts with
  `TARIPAY_` but is not a setting is ignored, and logged once at startup:
  `gateway: WARNING: environment variable TARIPAY_CONFIRMATION_DEPT is not a setting this gateway recognises and is ignored; check its spelling`.
  Read the log after every change to `.env`.
- **The log shows every setting in use.** A line near the start, after any warnings
  about unknown variables, starts with
  `gateway: version <version>, configuration:` and lists each setting with the value
  the gateway took. Secrets appear only as `set` or `unset`, and the webhook and Ootle
  URLs only as their scheme, host and port and a fingerprint (`sha256:` and 8 hex
  digits). Compare it with what you meant to set; for a URL, compare the fingerprint
  with `printf %s "$URL" | sha256sum | cut -c1-8`.
- **Short secrets are logged as `INSECURE`.** The admin token, the API token, the
  webhook HMAC secret and the wallet gRPC password should each be at least 32
  characters. A shorter one is accepted, with a line such as
  `gateway: WARNING: INSECURE: TARIPAY_API_AUTH_TOKEN (api_auth_token) is shorter than 32 characters and can be guessed; ...`.
  The 32-character minimum is provisional.
- **Values out of range stop the gateway**: a value that is not a whole number, a
  confirmation depth, invoice lifetime or Ootle poll interval below 1, a negative
  grace period, a lifetime, grace period or poll interval longer than about 292
  years, or a network that is not one of those listed below.
- **Wallet connection settings that cannot work stop the gateway**, before it talks
  to the wallet. Then it checks the layer-1 wallet itself. See
  [Step 3](#step-3-the-layer-1-wallet).
- **A grace period too short for the confirmation depth is warned about**: see
  `TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES` below.
- **The webhook address is checked**: see [Webhooks](#webhooks).

### Every setting

A dash in the "Flag" column means the setting has no command-line flag. **Secret**
marks a value you must protect. Secrets have no flags, with one exception noted below,
so that they never appear in the server's process list.

Network, database and listener:

| Environment variable | Flag | Config-file key | Default | Required? |
|---|---|---|---|---|
| `TARIPAY_NETWORK` | `-network` | `network` | `mainnet` (provisional) | **Yes, on a test network.** One of `mainnet`, `esmeralda`, `nextnet`, `stagenet`, `igor` or `localnet`. Every wallet must be on it. See [The network](#the-network). |
| `TARIPAY_POSTGRES_DSN` **Secret** | - | `postgres_dsn` | none | **Yes.** The gateway exits at startup without it. It is a Postgres connection string and contains the database password. The example's compose file builds it from `POSTGRES_PASSWORD`. |
| `TARIPAY_HTTP_LISTEN_ADDR` | `-http-addr` | `http_listen_addr` | `127.0.0.1:8090` (loopback only). The Docker image sets `:8090` (every interface of its container), which overrides `http_listen_addr` in a config file. | No. Outside Docker, set it to a private address if the proxy is on another machine. See [Keep the gateway's port private](#keep-the-gateways-port-private). |
| `TARIPAY_CONFIG_FILE` | `-config` | not applicable | none | No. |

The layer-1 wallet's gRPC connection. The README explains each of these under
[Securing the wallet connection](../README.md#securing-the-wallet-connection), and
[Step 3](#step-3-the-layer-1-wallet) sets them up for the example:

| Environment variable | Flag | Config-file key | Default | Required? |
|---|---|---|---|---|
| `TARIPAY_WALLET_GRPC_ADDR` | `-wallet-grpc-addr` | `wallet_grpc_address` | `127.0.0.1:18143` | Set it unless the wallet listens on the gateway's own loopback address. In Docker the default points at the gateway's own container, so it must be set. |
| `TARIPAY_WALLET_GRPC_USERNAME` | `-wallet-grpc-username` | `wallet_grpc_username` | none: no credentials are sent | Yes, whenever the wallet is reached across a network, as in Docker. The username of the wallet's `grpc_authentication` setting. |
| `TARIPAY_WALLET_GRPC_PASSWORD` **Secret** | - | `wallet_grpc_password` | none | **Yes, when the username is set**, and the other way round: the gateway refuses to start with only one of the two. |
| `TARIPAY_WALLET_GRPC_TLS_CA_FILE` | `-wallet-grpc-tls-ca-file` | `wallet_grpc_tls_ca_file` | none: no TLS | Yes, whenever the wallet is reached across a network. The path of the wallet's CA certificate, `wallet_ca.pem`. Setting it turns TLS on. The example's compose file sets it and mounts the file. |
| `TARIPAY_WALLET_GRPC_TLS_SERVER_NAME` | `-wallet-grpc-tls-server-name` | `wallet_grpc_tls_server_name` | the host in `TARIPAY_WALLET_GRPC_ADDR` | `localhost` for a certificate made by the wallet's `create-tls-certs` command, which names only `localhost`, `127.0.0.1` and `0.0.0.0`. Only valid with a CA file. |

Access tokens and webhooks:

| Environment variable | Flag | Config-file key | Default | Required? |
|---|---|---|---|---|
| `TARIPAY_API_AUTH_TOKEN` **Secret** | - | `api_auth_token` | none | Needed to take payments. Without it `POST /invoice` and `POST /invoice/{id}/cancel` answer `503`. |
| `TARIPAY_WEBHOOK_CALLBACK_URL` | `-webhook-callback-url` | `webhook_callback_url` | none | Needed for webhooks. Without it none are sent. It must be an absolute `https://` (or `http://`) address with a host name, or the gateway refuses to start. |
| `TARIPAY_WEBHOOK_HMAC_SECRET` **Secret** | - | `webhook_hmac_secret` | none | **Yes, when the callback URL is set.** The gateway refuses to start with a callback URL and no secret. |
| `TARIPAY_ADMIN_AUTH_TOKEN` **Secret** | `-admin-auth-token` (do not use it) | `admin_auth_token` | none | No. Without it the admin UI does not exist and `/admin` answers `404`. |

The admin token is the one secret that also has a flag. Do not use the flag: a flag's
value is visible to every user of the server in the process list. Use the environment
variable or the config file.

Payment rules:

| Environment variable | Flag | Config-file key | Default | Required? |
|---|---|---|---|---|
| `TARIPAY_CONFIRMATION_DEPTH` | `-confirmation-depth` | `confirmation_depth` | `10` | No. Confirmations a layer-1 payment needs, the block holding it being the first. Minimum 1. |
| `TARIPAY_INVOICE_TTL_MINUTES` | `-invoice-ttl-minutes` | `invoice_ttl_minutes` | `30` | No. Minutes until a payment must have been made. See [When a payment is on time](#when-a-payment-is-on-time). Minimum 1. |
| `TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES` | - | `payment_settle_grace_minutes` | `60` | No. Extra minutes an invoice stays open while a payment made in time waits for confirmations. `0` turns it off. The gateway warns at startup when it is shorter than the confirmation depth times three minutes (Tari's two-minute target block time plus a provisional 50% allowance). |

Ootle (layer 2), all optional:

| Environment variable | Flag | Config-file key | Default | Required? |
|---|---|---|---|---|
| `TARIPAY_OOTLE_WALLETD_URL` | `-ootle-walletd-url` | `ootle_walletd_url` | none | No. Ootle invoices are off until it is set. |
| `TARIPAY_OOTLE_WALLETD_API_KEY` **Secret** | - | `ootle_walletd_api_key` | none | Needed unless the wallet daemon runs with authentication `none`. |
| `TARIPAY_OOTLE_ACCOUNT` | - | `ootle_account` | the wallet's default account | No. |
| `TARIPAY_OOTLE_RESOURCE_ADDRESS` | - | `ootle_resource_address` | native Tari, `resource_0101010101010101010101010101010101010101010101010101010101010101` | No. `resource_` and 64 hex digits (prefix optional, any case); anything else stops the gateway. Any resource but native Tari draws a startup warning: see [Wallet daemon indexer trust](#wallet-daemon-indexer-trust). |
| `TARIPAY_OOTLE_POLL_SECONDS` | - | `ootle_poll_seconds` | `15` | No. Minimum 1. |

Do not unset `TARIPAY_OOTLE_WALLETD_URL`, or change `TARIPAY_OOTLE_ACCOUNT` or
`TARIPAY_OOTLE_RESOURCE_ADDRESS`, while Ootle invoices are open. See
[Held invoices](#held-invoices).

Three more names you will meet:

- `TARIPAY_HEALTHCHECK_URL` is read by the container's health check program, not by the
  gateway. Its default is `http://127.0.0.1:8090/health`. See
  [Health checks and monitoring](#health-checks-and-monitoring).
- `-version` makes the gateway print its version and exit.
- `APP_VERSION` is a build argument of the image. It sets the version the gateway
  reports. Without it the version is `dev`.

Things to know about the values:

- The gateway reads its settings when it starts, so a change takes effect when it
  restarts. With Docker Compose, `docker compose up -d` does that after you edit
  `.env`.
- A new invoice lifetime only applies to invoices created afterwards. A new
  confirmation depth or grace period also applies to payments that are already
  waiting. A payment already counted as confirmed stays confirmed.
- The defaults for confirmation depth (10), invoice lifetime (30 minutes), grace period
  (60 minutes) and Ootle poll interval (15 seconds) were set by the project owner on
  2026-12-11. The `mainnet` default network and the 32-character secret minimum are
  provisional. Review all of them against your own risk before go-live.

### The network

`TARIPAY_NETWORK` names the Tari network every wallet must be on. The gateway checks
it in three places:

- **At startup, the layer-1 wallet.** The gateway asks the wallet for its address and
  logs `gateway: layer-1 wallet is on esmeralda`. If that is not the configured
  network, it refuses to start, with an error that contains
  `the layer-1 wallet is on esmeralda but this gateway is configured for mainnet`.
- **At every new layer-1 invoice.** If the wallet could not be reached at startup, the
  gateway logs a `WARNING` and starts anyway. It still checks every address the
  wallet hands out, and refuses to create an invoice with an address on another
  network: `POST /invoice` answers `502`, and the log names both networks.
- **The Ootle account.** At startup and before every poll, the gateway checks that the
  receiving account's address is on the configured network. At startup a mismatch
  stops the gateway.

The default is `mainnet`, and it is provisional: it makes a gateway that was not told
otherwise refuse a wallet left on a test network. A test deployment must set its
network, for example `TARIPAY_NETWORK=esmeralda` for the Esmeralda wallet image the
example names. The example `.env` sets `TARIPAY_NETWORK=mainnet` explicitly so that
you see it.

### When a payment is on time

An invoice's lifetime is the time until a payment must have been **made**. The gateway
dates each payment by when it was made, as far as it can tell, not by when it learnt of
it. The README gives the rules under
[Invoice lifecycle and webhook events](../README.md#invoice-lifecycle-and-webhook-events).

- **Layer 1.** A payment is dated by the block that holds it. A payment mined at or
  before the invoice's `expires_at` is on time, however late the wallet or the gateway
  finds it: after a wallet outage, a gateway restart or a slow scan. A payment sent
  shortly before the deadline but mined after it is late. Mainnet's target block time
  is two minutes, so a customer has to pay some minutes before the deadline. Tested on
  Esmeralda: payments were seen within about 40 seconds of being sent.
- **Ootle.** The wallet daemon does not say when a payment arrived, and it only finds
  new payments with a scan it runs once a minute. The gateway dates a new payment two
  minutes before the start of the last poll that counted without it, the earliest it
  can have been made. A poll counts when it completes and started after the daemon had
  been answering for two minutes, so a poll just after the daemon or the gateway
  starts, or just after an outage, does not move that date. So a payment is never late
  because the daemon or the gateway was down or slow. In exchange, a payment made a
  little after the deadline (up to about two minutes plus one poll interval), or at any
  time during an outage that began before the deadline, can also count as on time. The
  two minutes are provisional.

A late payment does not pay the invoice: the invoice is closed as `expired`, and the
payment is reported to the store as `payment.late`. The grace period does not help a
late payment. It only gives a payment made in time longer to reach its confirmations.
While it keeps an invoice open, a late payment is not recorded on the invoice at all,
however soon it confirms; it is recorded once the invoice closes, and reported as
`payment.late` (or as `payment.overpaid`, if a payment made in time confirms the
invoice). So a customer cannot keep the grace period open with a small payment made
in time (for example a time-locked one, which stays unconfirmed) and pay the rest late.

The other side of this rule: the gateway does not expire an unpaid invoice until it can
tell that no payment made in time is still to be found. An invoice can therefore stay
`pending` for some minutes past its `expires_at`, and for as long as a wallet is down.
See [Held invoices](#held-invoices).

### Secrets

| Secret | Who else holds it | What someone who steals it can do |
|---|---|---|
| `TARIPAY_API_AUTH_TOKEN` | The store | Create and cancel invoices. |
| `TARIPAY_WEBHOOK_HMAC_SECRET` | The store | Forge webhooks to the store, for example a false "payment confirmed". |
| `TARIPAY_ADMIN_AUTH_TOKEN` | Only you | See the wallet address and balances, every invoice and every webhook, and re-send webhooks. |
| `TARIPAY_WALLET_GRPC_PASSWORD` | The layer-1 wallet's config file | Use the wallet's gRPC port as the gateway does, if they can also reach it. With the eight-method allowlist from [Step 3](#step-3-the-layer-1-wallet), that is reading the wallet's address, balance and payments. Without the allowlist, it is spending the wallet's funds. |
| `TARIPAY_POSTGRES_DSN` (and `POSTGRES_PASSWORD` in the example) | Only you | Read and change the ledger. |
| `TARIPAY_OOTLE_WALLETD_API_KEY` | Only you | With the read-only key this guide describes: read the Ootle wallet's accounts and received payments. |

The wallets have their own secrets, which are not gateway settings and matter far more:
the wallet passwords and the seed words control the money. The layer-1 wallet's TLS
key, `server.key`, lets whoever holds it pose as the wallet to the gateway; it stays in
the wallet's volume.

Rules for all of them:

- Generate each one separately with `openssl rand -hex 32`. The result is 64 letters
  and digits, long enough for the `INSECURE` check, and needs no quoting in a file or
  a URL.
- Use new values for production. Do not reuse the ones from your test deployment.
- Keep them in files only you can read (`chmod 600`). Never commit them.
- Never pass a secret as a command-line argument, to the gateway or to any other
  program: the process list shows arguments to every user of the server. The commands
  in this guide read tokens from your files instead.
- Anyone who can run `docker` on the server can read every container's environment, so
  treat Docker access as access to all of these secrets.

A token that is not set never lets anyone in: the feature it protects is switched off
instead. To change a secret, edit `.env`, give the new value to the store if it shares
that secret, and apply it with `docker compose up -d`. To change the wallet gRPC
password, change it in the wallet's config file too (see
[Step 3](#step-3-the-layer-1-wallet)), and restart the wallet before the gateway.

## Run it with Docker Compose

The example lives in [`docker/compose.example.yml`](../docker/compose.example.yml) and
[`docker/gateway.env.example`](../docker/gateway.env.example). It runs Postgres and the
gateway, and shows the two wallets as commented-out services for you to adapt.

In the example, Postgres and each wallet sit on a Docker network of their own that they
share only with the gateway. Only the gateway publishes a port, and only on the
server's loopback address. Keep both properties when you adapt the file.

### Step 1: get the files

Keep your deployment in its own directory, with the repository checked out in a
subdirectory named `src`. This guide uses `/opt/taripay`:

```sh
sudo mkdir -p /opt/taripay
sudo chown "$USER" /opt/taripay
cd /opt/taripay
git clone https://github.com/Jagtech-Services/taripay-gateway.git src
cp src/docker/compose.example.yml compose.yml
cp src/docker/gateway.env.example .env
chmod 600 .env
```

Then open `compose.yml` in a text editor and change the gateway's build context from
`context: ..` to `context: ./src`.

Run every later command in this guide from `/opt/taripay`. Docker Compose reads
`compose.yml` and `.env` from the directory you run it in. The name `.env` starts with
a dot, so `ls` only lists it with `-a`.

Why the separate directory: the image is built from everything in the checkout. Your
`.env` and wallet files are kept outside it, so they never end up in the build or in
Docker's build cache, and Git never offers to commit them.

### Step 2: fill in `.env`

Every secret in the example file is empty on purpose. A secret you forget makes the
gateway refuse the work it protects, or refuse to start, instead of running with a
value everyone knows.

| Setting | What to put there |
|---|---|
| `TARIPAY_NETWORK` | The network you take payments on. The example file says `mainnet`. For a test deployment with the example's Esmeralda wallet image, `esmeralda`. See [The network](#the-network). |
| `POSTGRES_PASSWORD` | A new password of letters and digits only: `openssl rand -hex 24`. The Compose file builds `TARIPAY_POSTGRES_DSN` from it. |
| `TARIPAY_WALLET_GRPC_ADDR` | Leave it as `wallet:18143` if you use the wallet service from the example. |
| `TARIPAY_WALLET_GRPC_USERNAME` | Leave it as `taripay`, or choose another name without a `:`. The wallet gets the same one in [Step 3](#step-3-the-layer-1-wallet). |
| `TARIPAY_WALLET_GRPC_PASSWORD` | A new secret. The wallet gets the same one in Step 3. |
| `TARIPAY_WALLET_GRPC_TLS_SERVER_NAME` | Leave it as `localhost`. See Step 3. |
| `TARIPAY_API_AUTH_TOKEN` | A new secret. Give the same value to the store. |
| `TARIPAY_WEBHOOK_CALLBACK_URL` | The store's webhook address. See [Webhooks](#webhooks). |
| `TARIPAY_WEBHOOK_HMAC_SECRET` | A new secret. Give the same value to the store. |
| `TARIPAY_ADMIN_AUTH_TOKEN` | A new secret, if you want the admin UI. |

`TARIPAY_WALLET_GRPC_TLS_CA_FILE` is not in `.env`: the example's compose file sets it,
and mounts the file it names, `wallet_ca.pem`, from the deployment directory.

Write each line as `NAME=value`, without quotes and without spaces around the `=`. Do
not use the character `$` in a value: Docker Compose would read it as the start of a
variable name.

`POSTGRES_PASSWORD` is only used the first time the database volume is created.
Changing it later in `.env` does not change the password of the existing database user,
and the gateway will then fail to connect.

### Step 3: the layer-1 wallet

The gateway needs the merchant's layer-1 wallet: a `minotari_console_wallet` running as
a daemon with its gRPC service switched on. Layer 1 cannot be switched off: until this
wallet is online, `GET /health` reports the gateway as unavailable.

In `compose.yml`, uncomment the `wallet` service and the `wallet-data` volume. To
uncomment a line, delete the `# ` in front of its text and keep the spaces before it.
With a text editor, create `wallet.env` next to `compose.yml` with one line, and
protect it:

```
MINOTARI_WALLET_PASSWORD=<the wallet's password>
```

```sh
chmod 600 wallet.env
```

This is the setup that was tested:

| Item | Tested value |
|---|---|
| Image | `quay.io/tarilabs/minotari_console_wallet`, tag `v6.3.0-pre.8-esme` |
| Arguments | `--non-interactive-mode --grpc-enabled --grpc-address /ip4/0.0.0.0/tcp/18143` |
| Environment variables | `MINOTARI_WALLET_PASSWORD`, and `TARI_NETWORK` set to `esme` |
| Wallet data | under `/var/tari` (a named volume in the example). The image's start script reads the config file `/var/tari/config/config.toml` and keeps the wallet under `/var/tari/wallet`. |

Get these right:

- **The network.** The ending of the image tag names the network the wallet was built
  for: `-esme` is the Esmeralda test network. `TARI_NETWORK` has to agree with it, and
  so does `TARIPAY_NETWORK` in `.env` (`esmeralda`). According to the wallet's source
  code (Tari `v6.3.0-pre.8`), a value the build was not made for is ignored with a
  warning, so a test-network image cannot be pointed at mainnet with this variable.
  For production, use the Tari project's mainnet build of `minotari_console_wallet`,
  version 6.3.0 or later, and set `TARI_NETWORK: mainnet`. No mainnet image was tested
  for this guide.
- **Lock the gRPC port down** before the gateway uses the wallet, as described below.
  Out of the box the wallet's gRPC port asks for no credentials and serves every
  method, `transfer` included, so anything that can reach it can move the funds.
  Even locked down, never add a `ports:` entry to the wallet service, and attach
  nothing else to its Docker network. If the wallet runs on another machine, connect
  to it only over a private, encrypted link such as a VPN.
- **Use a wallet dedicated to the gateway**, and move received funds out of it
  regularly to a wallet that is not on this server. The gateway ignores the wallet's
  outgoing transactions. Once locked down, the wallet's gRPC port cannot spend, so
  whatever you use to move funds out must not rely on it.
- **Back up the seed words and the password before go-live.** If the wallet was created
  by the container's first start, you have not seen its seed words yet. See
  [Backups](#backups).
- **File ownership.** According to the wallet image's start script, the wallet runs as
  user ID 1000. A named volume works as it is. A host directory must be writable by
  that user.

#### Lock the wallet's gRPC port down

The gateway reaches the wallet across a Docker network, so give the wallet all three
protections the README describes under
[Securing the wallet connection](../README.md#securing-the-wallet-connection): a
username and password, TLS, and a list of the eight read-only methods the gateway
uses. The README explains each setting; this section only gives the commands for the
example's container. The method list needs `minotari_console_wallet` 6.3.0 or later
(the tested `v6.3.0-pre.8` image has it); the README says what an older wallet does
with it.

The image has no text editor, so you copy the wallet's config file out, edit it on the
server, and copy it back. Run these from `/opt/taripay`.

1. Start the wallet once, so that it creates the wallet and its config file, then
   copy the file out into a file only you can read:

   ```sh
   docker compose up -d wallet
   docker compose logs wallet        # wait for "gRPC mode started"
   install -m 600 /dev/null wallet-config.toml
   docker compose exec -T wallet cat /var/tari/config/config.toml > wallet-config.toml
   ```

2. Make the TLS certificate. The wallet must be stopped. This runs the wallet's
   `create-tls-certs` command once, in a container with the wallet's own volume,
   network and password, and exits:

   ```sh
   docker compose stop wallet
   docker compose run --rm --no-deps wallet --non-interactive-mode --auto-exit create-tls-certs
   ```

   It writes `wallet_ca.pem`, `server.pem` and `server.key` to the wallet's config
   directory, `/var/tari/wallet/<network>/config/wallet/`, where `<network>` is the
   name the wallet uses, such as `esmeralda`. The image's start script sets a umask
   that leaves all three readable only by the wallet's user.

3. Edit `wallet-config.toml` with a text editor. Make the changes in the `[wallet]`
   section, which starts at the line `[wallet]`. The file also has a `[base_node]`
   section with lines that look the same: leave those alone.

   - Replace the line `#grpc_authentication = { username = "admin", password = "xxxx" }`
     with the username and password from `.env`, and add `grpc_tls_enabled = true`
     under it:

     ```toml
     grpc_authentication = { username = "taripay", password = "<TARIPAY_WALLET_GRPC_PASSWORD>" }
     grpc_tls_enabled = true
     ```

   - Replace the whole `grpc_server_allow_methods = [ ... ]` list, from that line down
     to its closing `]`, with exactly these eight methods:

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

   A key may appear only once in a section, so change an existing line rather than
   adding a second one.

4. Copy the file back, restart the wallet so that it reads it, and copy the CA
   certificate out for the gateway. Replace `esmeralda` with the name the `ls` command
   prints:

   ```sh
   docker compose start wallet
   docker compose exec -T wallet sh -c 'cat > /var/tari/config/config.toml' < wallet-config.toml
   docker compose restart wallet
   docker compose exec -T wallet ls /var/tari/wallet
   docker compose exec -T wallet cat /var/tari/wallet/esmeralda/config/wallet/wallet_ca.pem > wallet_ca.pem
   chmod 644 wallet_ca.pem
   ```

   `wallet_ca.pem` is a certificate, not a key. It must be readable by the gateway,
   which runs as a non-root user. Never copy `server.key` out of the wallet.

5. Read the method list in `wallet-config.toml` once more. The gateway's startup check
   confirms that the eight methods it needs are allowed, but it cannot tell whether
   other methods are refused. Then delete `wallet-config.toml`, or keep it with your
   other secrets: it holds the wallet gRPC password.

The example's compose file then gives the gateway the CA certificate: it mounts
`wallet_ca.pem` from the deployment directory and sets
`TARIPAY_WALLET_GRPC_TLS_CA_FILE` to it. Docker refuses to create the gateway's
container while that file is missing. Because the certificate names only `localhost`,
`127.0.0.1` and `0.0.0.0`, and the gateway dials `wallet`, the example `.env` sets
`TARIPAY_WALLET_GRPC_TLS_SERVER_NAME=localhost`. That is safe: the CA file is what
proves the wallet is the wallet.

To change the wallet gRPC password later, repeat steps 1, 3 and 4 without
`create-tls-certs`, then change it in `.env` and run `docker compose up -d`.

These commands were rehearsed on 2026-12-12 with the example's compose file, the
image above and a new wallet with no internet access. With the settings above, the
wallet answered all eight of the gateway's methods, and the gateway started. The same
image and settings were
used, with a wallet on Esmeralda, in the tests listed under
[What was tested](#what-was-tested).

#### What the gateway checks at startup

Before it touches the database, the gateway checks its wallet settings, then calls the
wallet once with each of the eight methods (it holds the event stream open for up to
two seconds). The README lists the checks under
[Checks at startup](../README.md#checks-at-startup).

| What you see in `docker compose logs gateway` | What it means |
|---|---|
| `layer-1 wallet answered every gRPC method the gateway uses`, then `layer-1 wallet is on esmeralda` | All is well. |
| Exits with `the wallet refused the gateway's gRPC credentials ... and the gateway sent none` | The wallet asks for credentials and `TARIPAY_WALLET_GRPC_USERNAME` is not set. |
| Exits with `the wallet refused the gateway's gRPC credentials ... check that TARIPAY_WALLET_GRPC_USERNAME ...` | The username or password in `.env` does not match the wallet's `grpc_authentication`. |
| Exits with `layer-1 wallet refused gRPC methods the gateway needs ... add ...` | The wallet's `grpc_server_allow_methods` leaves out the methods it names. |
| Exits with `could not set up TLS with the wallet: check ...` | The gateway rejected the wallet's certificate: `wallet_ca.pem` is not the CA that issued it, or `TARIPAY_WALLET_GRPC_TLS_SERVER_NAME` is not a name it carries. |
| Exits with `holds a private key` | `wallet_ca.pem` is not the CA certificate. The gateway never takes a private key. |
| Exits with `cannot read it` | `wallet_ca.pem` cannot be read by the gateway's user: `chmod 644 wallet_ca.pem`. |
| Exits with `is set but ... is not: set both` | Only one of the username and the password is set. |
| Exits with `is on esmeralda but this gateway is configured for mainnet` | `TARIPAY_NETWORK` and the wallet disagree. See [The network](#the-network). |
| `WARNING: layer-1 wallet not reachable yet` | The wallet is not running, or not at `TARIPAY_WALLET_GRPC_ADDR`. The gateway starts anyway and checks again as it runs. |
| `WARNING` with `could not set up TLS with the wallet` | The TLS handshake failed for another reason, for example a wallet without `grpc_tls_enabled = true`. The gateway starts, but cannot use the wallet until this is fixed. |
| `WARNING` with `the wallet closed the connection without answering in gRPC` | The wallet serves TLS and the gateway does not use it: `TARIPAY_WALLET_GRPC_TLS_CA_FILE` is not set. The gateway starts, but cannot use the wallet until this is fixed. |
| `Error response from daemon: ... bind source path does not exist` from `docker compose up` | There is no `wallet_ca.pem` next to `compose.yml`. |

A wallet that is reachable but refuses the gateway, or whose certificate the gateway
rejects, stops it at startup because these are settings to fix, not outages to wait
out. If the wallet starts refusing the gateway later, for example after a restart with
other credentials, the gateway keeps running, logs the refusal with what to change,
answers `GET /health` with `503`, and holds layer-1 invoices past their deadline open
(see [Held invoices](#held-invoices)).

#### How confirmations work

The gateway decides for itself when a layer-1 payment is confirmed. It counts
confirmations from the block the payment was mined in and the chain height the wallet
has scanned to, the block holding the payment being the first. The wallet's own
confirmation setting does not shorten this. Tested: payments were seen within about 40
seconds of being sent, and were confirmed at exactly 10 confirmations, roughly 7 to 9
minutes later on Esmeralda. Mainnet's target block time is two minutes, so on mainnet
expect 10 confirmations to take about 20 minutes.

### Step 4: the Ootle wallet daemon (optional)

Skip this step if you only take layer-1 payments.

For Ootle payments the gateway reads from the merchant's own `tari_ootle_walletd`. The
README explains how an Ootle payment is matched to an invoice and how Ootle invoices
differ from layer-1 ones: see
[Ootle (layer 2) invoices](../README.md#ootle-layer-2-invoices).

In `compose.yml`, uncomment the `walletd` service and the `walletd-data` volume. With a
text editor, create `walletd.env` next to `compose.yml` with one line, and protect it:

```
OOTLE_WALLETD_KEYRING_PASSWORD=<the wallet's keyring password>
```

```sh
chmod 600 walletd.env
```

This is the setup that was tested:

| Item | Tested value |
|---|---|
| Image | `ghcr.io/tari-project/ootle-walletd`, tag `development`, which reported version 0.57.0. On 2026-12-11 the tested daemon ran the image with digest `sha256:8e73201e4a4d5e15e4d7aa1187ee9ec7f84021c543db93cbd24bea67ab7732a5`. |
| JSON-RPC port | 5100 |
| Wallet data | under `/data` (a named volume in the example) |
| Environment variables | `TARI_NETWORK`, `JRPC_LISTEN_ON`, `OOTLE_WALLETD_KEYRING_PASSWORD`, `OOTLE_WALLETD_AUTHENTICATION`, `OOTLE_WALLETD_ALLOWED_HOSTS` |

The `development` tag moves as that project changes. Once you have tested an image,
pin it by its digest (`ghcr.io/tari-project/ootle-walletd@sha256:...`) so that a
restart cannot silently change the wallet software.

Get these right:

- **The listening address.** The image's own documentation says the daemon listens on
  `127.0.0.1:5100` by default, which a gateway in another container cannot reach. The
  example sets `JRPC_LISTEN_ON` to `0.0.0.0:5100`. The example has no `ports:` entry
  for this service. Never publish this port on a public address.
- **Allowed host names.** When another container addresses the daemon by a host name,
  such as `walletd` in `http://walletd:5100`, that name must be listed in
  `OOTLE_WALLETD_ALLOWED_HOSTS`. If it is not, the daemon answers every request with
  `421`, and the gateway logs failed `ootle` calls (look for `HTTP 421`).
- **Authentication.** `OOTLE_WALLETD_AUTHENTICATION` is `webauthn` by default: a person
  signs in to the daemon with a passkey, and programs use API keys. The other value is
  `none`. With `none`, anything that can reach the port can spend the wallet. That
  includes every program on the server and every container on the daemon's network.
  The image's own documentation says never to combine `none` with a listening address
  other than loopback, which this layout needs. Keep `webauthn`. At every start the
  gateway asks the daemon for a token without credentials; if it gets one, it logs
  `gateway: INSECURE: the Ootle wallet daemon gave the gateway a token without any
  credentials`, with or without an API key of its own. Without an API key it also
  logs an `INSECURE` line from the configuration check.
- **Plain HTTP only.** The daemon serves plain HTTP, so the API key and everything
  the daemon answers cross the network in clear. Keep the daemon on the gateway's
  own host or Docker network, as here (`http://walletd:5100`). For a daemon on
  another machine, use a VPN or a TLS proxy in front of it (`https://`): an
  `http://` URL whose host is an IP address other than loopback, or a name with a
  dot in it, is logged as `INSECURE` at every start. The gateway never follows a
  redirect from the daemon.
- **Nothing else on the `ootle` network.** The gateway believes whatever answers
  at `walletd` on that network, over plain HTTP, and has no way to check it. Any
  other container attached to the network can therefore get between the two: by
  joining it under the name or alias `walletd`, or by intercepting traffic on the
  network (for example ARP spoofing, which Docker's default container capabilities
  allow). It can then read the gateway's API key, which reads the account and
  every payment it received, and, worse, answer in the daemon's place: a made-up
  `stealth_utxos.list` answer listing outputs tagged with invoices' payment IDs
  makes the gateway confirm invoices that were never paid, and the store ship
  their orders. Only the gateway and the daemon belong on the network, as in the
  example. After every change to the Compose file, check that these two are all
  it lists:
  `docker network inspect taripay_ootle --format '{{range .Containers}}{{.Name}} {{end}}'`
  (`taripay` is the project name the example sets). The gateway's `INSECURE` check
  cannot see this: a single-label host name such as `walletd` is taken to be a
  container on its own Docker network and is not warned about, whatever else is
  attached to that network.
- **The network.** Set `TARI_NETWORK` explicitly (`esmeralda` was tested; use `mainnet`
  for production). Do not rely on the daemon's default. It must be the network in
  `TARIPAY_NETWORK`: the gateway stops at startup if the receiving account's address
  is on another one, and checks it again before every poll.
- **The wallet and its password.** The image's own documentation says that the first
  start creates a new wallet with a new seed under `/data`, that losing this volume
  loses the wallet unless its seed words were backed up, and that the keyring password
  must be the same at every later start. See [Backups](#backups).
- **File ownership.** The same documentation says the daemon runs as user ID 1000. A
  named volume works as it is. A host directory must be owned by that user.

#### Give the gateway a read-only API key

The gateway only needs to read. Give it a wallet daemon API key with exactly these two
permissions:

```
stealth_utxos:read
accounts:read
```

Tested: with such a key the gateway read the account and its received payments and
confirmed a payment. A transfer attempted with the same key was refused, and an invalid
key was refused.

In the test the key was created with the daemon's JSON-RPC method
`auth.create_api_key`. The test daemon ran with authentication `none`, which this guide
tells you not to do in production; with `webauthn`, creating the key needs the passkey
sign-in described below. A request is sent with `POST` to the daemon's `/json_rpc` path
and looks like this. Its shape was checked against the daemon's source code on
2026-12-11:

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "auth.create_api_key",
  "params": {
    "name": "taripay-gateway",
    "permissions": ["stealth_utxos:read", "accounts:read"]
  }
}
```

- The daemon shows the key once, in the `api_key` field of the answer. Copy it straight
  into `TARIPAY_OOTLE_WALLETD_API_KEY` in `.env`. If you lose it, create a new one.
- The daemon's documentation says the request must come from an administrator who is
  signed in to the daemon with a passkey, and that an API key cannot create other
  keys. It also describes an **API Keys** page in the daemon's web interface that does
  the same. Signing in with a passkey was not part of this guide's testing: follow the
  "API Keys for AI Agents" guide in the Tari Ootle developer documentation.
- To sign in you need a private route from your browser to the daemon's port. The
  image's own documentation shows the port published on the server's loopback address
  (`127.0.0.1:5100:5100`), which you could reach through an SSH tunnel. That was not
  tested here either. Remove such an entry again once the key exists. Never publish
  the port on a public address, and never while authentication is `none`.
- If you give the key an expiry date, then from that date until you replace the key the
  gateway sees no Ootle payments, holds Ootle invoices past their deadline open, and
  issues no new Ootle invoices (see [Held invoices](#held-invoices)).
- To replace a key, create a new one, put it in `.env`, run `docker compose up -d`, and
  then revoke the old one in the daemon.

Without a key, the gateway asks the daemon for a read-only session by itself, once for
each kind of call, and reuses it until shortly before it expires. That only works when
the daemon's authentication is `none`. A daemon with `webauthn` refuses that request;
going by the daemon's source code, the gateway's log then shows
`walletd: accounts.get_default: anonymous auth: auth.request: daemon error 500: No webauthn finish login request present in request!`
(`accounts.get` when `TARIPAY_OOTLE_ACCOUNT` is set).

Then set these in `.env`:

```
TARIPAY_OOTLE_WALLETD_URL=http://walletd:5100
TARIPAY_OOTLE_WALLETD_API_KEY=<the key the daemon showed you>
```

#### Wallet daemon indexer trust

The wallet daemon learns about payments from an Ootle indexer. Its `indexer_trust`
setting says how far it believes what the indexer serves:

- `trust`, the default, takes the indexer at its word. A dishonest or compromised
  indexer can make the daemon list payments that were never made, and the gateway
  counts them. Use your own indexer, or one whose operator you trust.
- `verify` checks what the indexer serves against the network's validator sets. But
  when an output is frozen or unfrozen, the daemon takes the new version back
  without checking whose it is (not fixed in tari-ootle 0.57.0).
  Whoever can freeze an output can then make one the gateway must refuse, such as a
  payment whose spend key is the payer's own, look like an ordinary payment before
  the gateway sees it, and it is counted.

Native Tari, the default `TARIPAY_OOTLE_RESOURCE_ADDRESS`, has no owner, and nobody
can mint, burn, recall or freeze it (tari-ootle
`applications/tari_ootle_app_utilities/src/genesis_resources.rs`,
`get_stealth_tari_resource`), so the `verify` gap does not reach it. Another
resource's owner can freeze its outputs whatever its rules say, and can burn them if
it also holds the resource's secret view key; its rules may let others do the same.
Nobody can recall a payment: recall takes funds out of vaults only, and a payment is
a stealth output. A payment frozen or burnt after the gateway counted it stays
counted, although the order may have shipped. The gateway logs it with
`PAYMENT COUNTED BEFORE THIS CHECK` once the wallet lists it frozen or burnt (see
[What to watch](#what-to-watch)). A wallet daemon with `indexer_trust` `trust` can
list a frozen output as `Spent` first, and nothing is logged until it lists it
frozen: the merchant spending a counted payment is not reported, and the gateway
cannot tell that `Spent` output from one the merchant spent. The gateway logs a
startup warning when `TARIPAY_OOTLE_RESOURCE_ADDRESS` is not native Tari. Accept Ootle
payments only in a resource nobody can freeze or burn, or check each Ootle payment by
hand before you ship.

#### What payers and you should expect

- Tested: Ootle payments were confirmed 40 to 70 seconds after they were sent.
- Tested: a payer's transfer needed a fee of about 0.016 tXTM. A payer wallet with a
  lower fee limit had its payment rejected. Nothing reaches the merchant in that case,
  and the invoice simply stays unpaid. Tell payers to allow for the fee.
- A payment counts only if it is an ordinary stealth transfer the merchant's account
  alone can spend (the daemon's default). A payer can lock the output with conditions
  (`pay_to` other than a stealth public key), or send one whose spend key is their own
  (the wallet marks it `Invalid`), so that they could spend it back later. The gateway
  never counts such an output, nor a burnt one, nor one it first sees already spent:
  it records it as `rejected` and logs `PAYMENT NOT COUNTED`, and the refusal stands
  even if the output looks clean later. See the README for the details. This rule
  depends on the daemon reporting each output's `status`, `auth`, `is_burnt`,
  `is_frozen` and `is_on_chain`, as the tested version does. An answer that leaves
  any of them out fails the whole poll: Ootle invoices past their deadline are held
  open, none are issued, and `GET /health` reports `ootle_connected: false`, until the
  daemon is upgraded to a version that reports them.
- Move money out of the receiving account only while the gateway is running and
  `GET /health` reports `ootle_connected: true`. A transfer picks the outputs it spends
  by itself, so it can spend a payment the gateway has not counted yet: one that
  arrived while the gateway was stopped or not connected, or in the seconds since its
  last poll. The gateway then first sees that payment as spent, cannot tell that the
  merchant's own wallet spent it, and does not count it, so its invoice can expire
  unpaid although the money arrived. A restart of the gateway can do the same to a
  late payment, even after a transfer made while the gateway was running and
  connected: a payment that arrives after its invoice's `expires_at` while the
  invoice is still open (kept open by the settle grace, or held for a wallet check)
  is only recorded once the invoice has been decided (the log says it
  `is left for a later wallet check`). If the merchant's wallet spends it before then,
  and the gateway restarts after the spend but before the invoice has been decided,
  the restarted gateway first sees it spent and refuses it, and no `payment.late` is
  sent for it. After a transfer, look for such lines: see
  [Ootle outputs first seen Spent](#ootle-outputs-first-seen-spent).

### Step 5: start it and check

First let Compose check your files. The command prints nothing when they are in order:

```sh
docker compose config --quiet
```

Then build and start everything. `APP_VERSION` stamps the build with the commit you are
running:

```sh
APP_VERSION=$(git -C src rev-parse --short HEAD) docker compose up -d --build
docker compose ps
docker compose logs gateway
```

A healthy start logs lines like these, each with the date and time (UTC) in front, and
no line that contains `WARNING` or `INSECURE`. The first line is one long line,
wrapped here:

```
gateway: version <version>, configuration: config_file="" network=esmeralda
  wallet_grpc_address="wallet:18143" wallet_grpc_username="taripay"
  wallet_grpc_password=set wallet_grpc_tls_ca_file="/etc/taripay/wallet_ca.pem"
  wallet_grpc_tls_server_name="localhost" http_listen_addr=":8090" postgres_dsn=set
  confirmation_depth=10 invoice_ttl_minutes=30 payment_settle_grace_minutes=60
  webhook_callback_url="https://shop.example.com (sha256:<8 hex digits>)"
  webhook_hmac_secret=set admin_auth_token=set api_auth_token=set
  ootle_walletd_url="" ootle_walletd_api_key=unset ootle_account=""
  ootle_resource_address="resource_0101010101010101010101010101010101010101010101010101010101010101"
  ootle_poll_seconds=15
gateway: layer-1 wallet answered every gRPC method the gateway uses
gateway: layer-1 wallet is on esmeralda
gateway: layer-1 payments are confirmed at 10 confirmation(s)
gateway: ootle invoices disabled (TARIPAY_OOTLE_WALLETD_URL is not set)
gateway: version <version>, listening on :8090 (wallet grpc: wallet:18143)
gateway: listening on every network interface (TARIPAY_HTTP_LISTEN_ADDR :8090): only the reverse proxy should be able to reach this port. ...
gateway: eventwatcher: reconcile: checked 0 open layer-1 invoice(s) in the wallet
gateway: eventwatcher: opening the wallet's transaction event stream
```

With Ootle switched on, the fifth line is instead
`gateway: ootle invoices enabled: network ..., account ..., address ..., resource ...`.
A new wallet that has not scanned any blocks yet adds two lines. Neither is repeated
until the wallet has reported a height (and then lost it again):

```
eventwatcher: the layer-1 wallet reports no chain height yet; holding mined payments as seen until it does (logged once until the wallet reports a height)
eventwatcher: layer-1 wallet check incomplete: the wallet reports no chain height yet — unpaid layer-1 invoices past their deadline are held open until the wallet has been checked again
```

Until the wallet reports a height:

- each payment event it sends adds
  `eventwatcher: wallet reports no chain height yet (holding tx_id=... as seen)`;
- while payments are waiting for confirmations, the confirmation loop logs
  `gateway: confirmation loop: eventwatcher: wallet reports no chain height yet` when
  this starts and every 10 minutes;
- after 40 minutes, `GET /health` answers `503` with `"wallet_checked":false`.

To find all of these lines, search the log for `no chain height yet`.

Each `WARNING` says what is missing or wrong and what is switched off because of it:
an unrecognised `TARIPAY_` variable, a short secret, the webhook settings, the admin
token, the API token, a wallet that does not answer yet, or Ootle invoices that are
open while Ootle is not configured.

Then ask the gateway how it is:

```sh
curl -s http://127.0.0.1:8090/health
```

```json
{"status":"ok","wallet_connected":true,"db_connected":true,"wallet_checked":true,"version":"<version>"}
```

With Ootle switched on, the answer also has `"ootle_connected":true`. A new wallet
needs time to connect to the network. Until it reports itself online,
`wallet_connected` is `false`, the answer is `503`, and `docker compose ps` shows the
gateway as `unhealthy`. [The health endpoint](#the-health-endpoint) explains each
field.

Finally create a test invoice, pay it from your second wallet, and watch it. Amounts
are in microTari, so `1000000` is 1 XTM. This command reads the API token from `.env`
and hands it to `curl` on its standard input, so the token never appears on a command
line:

```sh
grep '^TARIPAY_API_AUTH_TOKEN=' .env | sed 's/^[^=]*=/Authorization: Bearer /' |
  curl -s -X POST http://127.0.0.1:8090/invoice -H @- \
    -H "Content-Type: application/json" \
    -d '{"order_ref": "deploy-test-1", "amount_utari": 1000000}'
```

Pay the `address` in the answer, then read `GET /invoice/<id>` until `status` is
`confirmed`. Add `"chain": "ootle"` to the request to test an Ootle invoice. Also let
one test invoice expire unpaid: it is closed as `expired` some minutes after its
`expires_at`, not at once (see [Held invoices](#held-invoices)).

If it does not work:

| What you see | What it means |
|---|---|
| Compose stops with `required variable POSTGRES_PASSWORD is missing a value` | `POSTGRES_PASSWORD` is empty in `.env`, or there is no `.env` next to `compose.yml`. |
| Compose stops with `env file` ... `wallet.env not found` or `walletd.env not found` | You uncommented the `wallet` or `walletd` service without creating its env file next to `compose.yml`. See [Step 3](#step-3-the-layer-1-wallet) or [Step 4](#step-4-the-ootle-wallet-daemon-optional). |
| Compose stops with `bind source path does not exist` | There is no `wallet_ca.pem` next to `compose.yml`. See [Step 3](#step-3-the-layer-1-wallet). |
| The gateway keeps restarting | It exits at startup. The last lines of `docker compose logs gateway` say why. |
| The gateway exits with `postgres DSN is required` | `TARIPAY_POSTGRES_DSN` is not set. It has no command-line flag: use the environment variable or the config file. |
| The gateway exits with `unknown setting(s)` | A key in the config file is misspelled. The error names it and its line. |
| The gateway exits with `unknown network` | `TARIPAY_NETWORK` is not one of the names in [The network](#the-network). |
| The gateway exits naming the wallet, its credentials, its methods, TLS or its network | See the table in [Step 3](#what-the-gateway-checks-at-startup). |
| The gateway exits with `db: connect` or `db: ping` | It cannot reach Postgres, or the password is wrong. |
| The gateway exits with `migrate:` | A database migration failed. See [How migrations run](#how-migrations-run). |
| The gateway exits with `webhook callback URL (TARIPAY_WEBHOOK_CALLBACK_URL)` followed by `must be an absolute URL`, `must include a host name` or `is not a valid URL` | The address is not an absolute `https://` or `http://` URL with a host name, or it contains a `#` or an `@` after the host. A user name or password in it must have any `/`, `?`, `#`, `@` or `%` percent-encoded (`%2F`, `%3F`, `%23`, `%40`, `%25`). The error never repeats the URL. |
| The gateway exits with `config: TARIPAY_OOTLE_WALLETD_URL` followed by one of those texts or `must not have a query` | The same, for the Ootle wallet daemon's address, which also must not have a `?` query (the gateway appends `/json_rpc` to it). |
| The gateway exits with `is configured but no webhook HMAC secret` | Set `TARIPAY_WEBHOOK_HMAC_SECRET`. |
| `GET /health` shows `"wallet_connected":false` | The wallet is not reachable at `TARIPAY_WALLET_GRPC_ADDR`, refuses the gateway, or is not online yet. The log says which: a wallet that answers but is not connected to its base node is logged as `gateway: health: wallet connectivity check: the wallet reports its connectivity status as Offline, not Online` (or `Connecting`, or `Degraded`). |
| `GET /health` shows `"wallet_checked":false` or `"ootle_connected":false` | See [The health endpoint](#the-health-endpoint). |
| `POST /invoice` answers `401` | The store sent the wrong API token. The gateway logs `gateway: invoice API: authentication failed` with the path and the caller's address. |
| `POST /invoice` answers `503` | `TARIPAY_API_AUTH_TOKEN` is not set. |
| An answer contains a `correlation_id` | The gateway could not do what was asked, most often because a wallet did not supply an address. Search the gateway's log for `correlation_id=<the id>` to see the real error. |
| `POST /invoice` with `"chain": "ootle"` answers `502` | The gateway is not issuing Ootle invoices at the moment; `GET /health` shows `"ootle_connected":false`. See [Held invoices](#held-invoices). |
| `POST /invoice` answers `400` and `chain "ootle" is not enabled` | `TARIPAY_OOTLE_WALLETD_URL` is not set. |
| `POST /invoice` answers `409` with `"reason": "overdue"` | The order's invoice is past its `expires_at` but not closed yet. Wait for it to close. See [Held invoices](#held-invoices). |
| The log shows `ootle` lines with `HTTP 421` | The daemon's `OOTLE_WALLETD_ALLOWED_HOSTS` does not list the host name in `TARIPAY_OOTLE_WALLETD_URL`. |
| The log shows `ootle` lines with `No webauthn finish login request present in request!` | `TARIPAY_OOTLE_WALLETD_API_KEY` is not set, and the daemon uses `webauthn`. |
| `/admin` answers `404` | `TARIPAY_ADMIN_AUTH_TOKEN` is not set. |

### Everyday commands

```sh
docker compose ps                # state and health of every container
docker compose logs -f gateway   # follow the gateway's log
docker compose up -d             # apply a change in .env or compose.yml
docker compose stop              # stop everything and keep all data
```

`docker compose up -d` replaces a container when its settings have changed.
`docker compose restart` does not read your changes.

Never run `docker compose down -v`. The `-v` deletes the data volumes: the database and
the wallets.

## TLS, the reverse proxy and what to expose

### All public traffic goes over TLS

The gateway speaks plain HTTP and has no TLS of its own. Put a TLS-terminating reverse
proxy in front of it, and send **all** public traffic through it: the invoice API as
well as anything else. This is not only about the admin UI:

- `POST /invoice` and `POST /invoice/{id}/cancel` carry the API token. Anyone who reads
  it can create and cancel invoices.
- The answer to `POST /invoice` and `GET /invoice/{id}` contains the address the
  customer pays. Someone who can change that answer on its way can have the customer
  pay them instead, and the gateway would see nothing.

So the store and the customers' browsers must reach the gateway only through
`https://`. The only plain-HTTP hop is from the proxy to the gateway, and that hop must
stay on the same server or on a private network.

### What to expose

| What | Who needs it | Expose it? |
|---|---|---|
| `POST /invoice` | The store's server | **Yes**, through the proxy, over TLS. It requires the API token. |
| `POST /invoice/{id}/cancel` | The store's server | **Yes**, through the proxy, over TLS. It requires the API token. |
| `GET /invoice/{id}` | The customer's checkout page, or the store | **Yes**, through the proxy, over TLS. It needs no token: the ID is a random UUID. |
| `GET /health` | You and your monitoring | **No.** It tells anyone the state of your wallet and database and the version you run. |
| `/admin` and everything under it | You | **No.** Reach it through an SSH tunnel or a VPN. See [Reaching the admin UI](#reaching-the-admin-ui). |
| The gateway's own port, `8090` | The proxy | **Never** directly. See the next section. |
| Wallet gRPC port `18143` | The gateway | **Never.** |
| Ootle JSON-RPC port `5100` | The gateway | **Never.** |
| Postgres port `5432` | The gateway | **Never.** |

### Keep the gateway's port private

The proxy only protects traffic that goes through it. If the gateway's own port can be
reached from the network, anyone can go around the proxy: tokens then travel in clear,
and `/admin` and `/health` are exposed despite the proxy's rules.

- **With Docker Compose**, the gateway listens on `:8090` inside its container, which is
  only reachable on the container's private Docker networks. Whether anything outside
  can reach it is decided by the `ports:` entry. The example publishes it on
  `127.0.0.1:8090` only, so that nothing reaches it except a reverse proxy on the same
  server. Keep it that way. A plain `8090:8090` would publish the port on every network
  interface, and ports published by Docker are usually not filtered by host firewall
  tools such as `ufw`. Leave `TARIPAY_HTTP_LISTEN_ADDR` at the image's `:8090` inside
  the container: Docker forwards a published port to the container's network address,
  not to its loopback address, so `127.0.0.1:8090` there would cut off the proxy too.
  The gateway logs `listening on every network interface` at every start in Docker;
  that is expected there.
- **If your proxy runs in a container**, remove the gateway's `ports:` entry altogether
  and attach the proxy to the gateway's `default` network, which Docker names
  `taripay_default`. Do not attach the proxy to the `db`, `l1` or `ootle` networks.
- **Without Docker**, the default `127.0.0.1:8090` listens on the loopback interface
  only, which suits a proxy on the same server. When the proxy runs on another
  machine, set `TARIPAY_HTTP_LISTEN_ADDR` to the server's address on a private
  network. Releases before this one defaulted to `:8090`, every network interface,
  public ones included: if you relied on that, set the address explicitly. A gateway
  listening on every interface logs `listening on every network interface` at
  startup.

Check it from a machine outside your network. This must fail to connect:

```sh
curl -m 5 http://<your server's public IP address>:8090/health
```

### A proxy configuration

The proxy should forward exactly two path patterns, `/invoice` and `/invoice/*`, and
refuse everything else. An nginx example (adapt it and test it; it is not part of what
was tested):

```nginx
# Requests per second per caller address, for the gateway's two locations. This
# line belongs in nginx's http context: a file in /etc/nginx/conf.d/ is read there.
# The rate is an example, not a tested figure (see below).
limit_req_zone $binary_remote_addr zone=taripay:10m rate=5r/s;

server {
    listen 443 ssl;
    server_name pay.example.com;

    ssl_certificate     /etc/letsencrypt/live/pay.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/pay.example.com/privkey.pem;

    # Over the limit: 429 Too Many Requests, not nginx's default 503.
    limit_req_status 429;

    # POST /invoice
    location = /invoice {
        limit_req zone=taripay burst=20 nodelay;
        proxy_pass http://127.0.0.1:8090;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $remote_addr;
    }

    # GET /invoice/{id} and POST /invoice/{id}/cancel
    location /invoice/ {
        limit_req zone=taripay burst=20 nodelay;
        proxy_pass http://127.0.0.1:8090;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $remote_addr;
    }

    # Everything else, including /admin and /health, is not served.
    location / {
        return 404;
    }
}

# Send anyone who tries plain HTTP to HTTPS.
server {
    listen 80;
    server_name pay.example.com;
    return 301 https://$host$request_uri;
}
```

Give the store the `https://` address. A store that is configured with `http://` would
send the API token in clear before it is redirected.

More to consider at the proxy:

- **Rate limiting.** The gateway has none; the example limits each caller address
  to 5 requests a second, with bursts of up to 20 more. Without a limit, anyone who
  can reach the proxy can try API tokens as fast as the gateway answers (a short
  token can then be guessed: use one of at least 32 random characters), and
  create invoices, each of which asks the wallet for an address. The figures are
  examples: every request from the store's server comes from one address, so size
  the limit above the store's own peak (orders placed, plus status checks if its
  checkout page polls through its server), and watch the proxy's log for `429`
  answers after a change.
- **The store's address.** If the store's server has a fixed IP address, also restrict
  the two `POST` endpoints to it.
- **Access logs.** The gateway does not log requests, only refused ones. Use the
  proxy's access log.
- **The caller's address.** Behind a proxy, the gateway sees every request coming from
  the proxy. It logs a refused request with its `X-Forwarded-For` header too, which the
  example sets to the caller's address. The gateway does not otherwise trust or use
  that header.
- **Checkout pages on another site.** The gateway sends no CORS headers. If a page on
  the store's own domain reads `GET /invoice/{id}` from the customer's browser, either
  add the `Access-Control-Allow-Origin` header for the store's site at the proxy, or
  have the store fetch the status from its server.

### Reaching the admin UI

The admin UI shows the wallet's address and balances, the most recent invoices and
webhook deliveries, and the number of abandoned webhooks. Its invoice page
(`/admin/invoices`) and webhook page (`/admin/webhooks`) list all of them, and the
webhook page lets you re-send a webhook (see
[Failed and abandoned webhooks](#failed-and-abandoned-webhooks)). It exists only when
`TARIPAY_ADMIN_AUTH_TOKEN` is set. Every refused sign-in is logged with
`admin: authentication failed`.

The browser sends the token with every request, so do not serve the admin UI through
the public proxy. The simplest safe way is an SSH tunnel to the server:

```sh
ssh -L 8090:127.0.0.1:8090 you@your-server
```

Then open `http://localhost:8090/admin`. When the browser asks you to sign in, type any
username and the admin token as the password. Scripts can send
`Authorization: Bearer <token>` instead.

## Health checks and monitoring

### The health endpoint

`GET /health` needs no token. It answers `200` with `"status":"ok"` when every check
passes, and `503` with `"status":"unavailable"` when any fails. The body names each
check and gives the gateway's `version`. The README describes it in its
[invoice API](../README.md#invoice-api) table.

| Field | `false` when |
|---|---|
| `wallet_connected` | The layer-1 wallet does not answer within 3 seconds, refuses the gateway, or does not report itself online. |
| `db_connected` | Postgres does not answer within 3 seconds. |
| `wallet_checked` | No layer-1 wallet check has counted for 40 minutes: the wallet answers but is not taking in new blocks (stuck, catching up, or on a network that makes none), or its checks keep failing. Any layer-1 invoice past its deadline is held (see [Held invoices](#held-invoices)), but the field does not depend on one being open. The 40 minutes count from the last check that counted, or from the gateway's first check after it started, so for the first 40 minutes after a restart this stays `true`. |
| `ootle_connected` | Present only while Ootle is on, or while Ootle invoices from a run that had it on are still open. `false` from startup until the first complete poll of the wallet daemon; once the last complete poll finished more than three poll intervals plus one minute ago (1 minute 45 seconds at the default 15 seconds); once polls complete but none has counted for that long plus two minutes (3 minutes 45 seconds), because the daemon keeps failing before it has answered for two minutes in a row; and while Ootle is switched off, or the daemon serves another account or resource than open Ootle invoices were issued for. |

The wallet and the database are asked at the same time, each with its own 3-second
limit. `wallet_checked` and `ootle_connected` come from the gateway's own recent
checks, so the probe never waits on them. A `503` for `wallet_checked` alone means the
wallet answers but its checks have not counted for 40 minutes, so any layer-1 invoice
past its deadline is held. It fails this way even when no invoice is open. On a test
network with long gaps between blocks this can also happen for a few minutes on a
healthy chain; the README gives the numbers under
[Invoice lifecycle and webhook events](../README.md#invoice-lifecycle-and-webhook-events).
The 3 seconds and the 40 minutes are provisional.

Requests that arrive while a check is running wait for that check and get its answer,
so however many monitors poll the endpoint, or however many requests reach it at once,
the gateway asks the wallet and the database at most once at a time. Nothing is kept
after a check finishes: the next request runs a new one, so an answer is never older
than the check it waited for. Because one check can answer several requests, it does
not stop when the request that started it gives up; the 3-second limits bound it
instead. A failure is logged once per check, not once per request that shared it.

`GET /health` does not check the store's webhook address or whether webhooks are being
delivered. Watch for abandoned webhooks instead: see
[Failed and abandoned webhooks](#failed-and-abandoned-webhooks).

### The container health check

The image has a built-in health check. Every 30 seconds Docker runs a small program
inside the container that requests `http://127.0.0.1:8090/health` and fails unless the
answer is `200`. Each try may take up to 5 seconds. After a 10-second start period,
three failures in a row mark the container `unhealthy`.

```sh
docker compose ps
```

- Docker Compose shows this state but does not restart a container because it is
  unhealthy. Alert on it instead.
- The gateway is `unhealthy` whenever any field of `GET /health` is `false`: while the
  layer-1 wallet is offline, including while a new wallet is still connecting, while
  Postgres is down, once no layer-1 wallet check has counted for 40 minutes (whether
  or not any invoice is open), and while Ootle polls are not completing.
- If you change the port in `TARIPAY_HTTP_LISTEN_ADDR`, set `TARIPAY_HEALTHCHECK_URL` to
  match, or the container is reported `unhealthy` although the gateway works.

### Held invoices

The gateway never expires an invoice that is not paid in full while it cannot yet tell
whether it was paid on time. It holds the invoice open instead. A held invoice keeps
its status, usually `pending` (it can also be `seen` or `underpaid`), with an
`expires_at` in the past:

- For a `pending` one, `POST /invoice` for its order answers `409` with
  `"reason": "overdue"` and the invoice, whatever the amount. For a `seen` or
  `underpaid` one it answers as for any open invoice: the invoice itself for the same
  amount and chain, `409` with `"reason": "amount_or_chain"` otherwise. Either way the
  store must not bill the order again until the invoice has closed. The README
  explains this under
  [Retries and billing an order again](../README.md#retries-and-billing-an-order-again).
- It closes as `confirmed` if a payment made on time turns up, for example once a
  wallet outage ends, and as `expired` once the gateway has checked and found none.

**How long an unpaid invoice takes to expire** while everything is healthy. The README
explains the rule under
[Invoice lifecycle and webhook events](../README.md#invoice-lifecycle-and-webhook-events);
all its timings are provisional.

- **Layer 1:** about 6 to 12 minutes after `expires_at` with two-minute blocks (median
  7; slow blocks make it longer, about 1 in 100 takes over 15 minutes). The gateway
  checks the wallet every two minutes. It expires an invoice once a check that started
  more than a minute after the deadline has read the wallet's scanned height, a later
  check has seen that height rise, and a check at least a minute after that has looked
  up every open invoice, all while the wallet was healthy. After the gateway starts,
  or the wallet recovers from an outage, a stall or a catch-up, the wallet has to stay
  healthy for two minutes first; invoices already past their deadline then expire 6 to
  13 minutes later (median 7 to 9). Tested on Esmeralda: 393 and 449 seconds after the
  deadline, and 574 seconds after the wallet came back from an outage.
- **Ootle:** about 2 to 3 minutes after `expires_at`, once a complete poll that started
  at least two minutes after the deadline has counted. For about two minutes after the
  gateway starts, or after the daemon comes back, polls do not count yet, so no Ootle
  invoice is expired.

**What holds invoices without limit.** Each of these holds every invoice of that chain
that is past its deadline, for as long as it lasts:

| Cause | What you see | What to do |
|---|---|---|
| The layer-1 wallet is down, unreachable or refuses the gateway | `"wallet_connected":false`; `layer-1 wallet check incomplete: could not read the wallet's state: ...` | Bring the wallet back, or restore the credentials and method list the log names. |
| The layer-1 wallet answers but is offline, stuck (its scanned height has not moved for 20 minutes), catching up or rescanning | `layer-1 wallet check incomplete` or `still incomplete, now because ...` with the reason; after 40 minutes `"wallet_checked":false` | Get the wallet back in step with the network: its connection to a base node, or time to catch up. |
| Postgres is down or refuses writes | `"db_connected":false`; checks and polls do not complete | Bring Postgres back. |
| The Ootle daemon is down, or its API key no longer works | `"ootle_connected":false`; `POST /invoice` for Ootle answers `502`; `ootle poll loop` errors | Bring the daemon back, or give the gateway a working key. |
| `TARIPAY_OOTLE_ACCOUNT` or `TARIPAY_OOTLE_RESOURCE_ADDRESS` was changed, or the daemon now serves another default account, while Ootle invoices are open | Every Ootle poll fails with an error that names the account or resource; `"ootle_connected":false`; no new Ootle invoices | Restore the old setting. Change it only once no Ootle invoice is open. |
| Ootle was switched off (`TARIPAY_OOTLE_WALLETD_URL` unset) while Ootle invoices are open | A `WARNING` at startup naming them; `"ootle_connected":false` | Set it again. Switch Ootle off only once no Ootle invoice is open. |

In every case, **restore what changed; do not cancel the held invoices to clear the
state.** While nothing can see their payments, a cancel always succeeds, even for a
customer who has paid. The store then sees a cancelled invoice with nothing received
and may bill the order again, and the payment is only reported later, as
`payment.late` on the cancelled invoice. The README says when cancelling one is
justified, under [Ootle (layer 2) invoices](../README.md#ootle-layer-2-invoices).

The log tells you what is held and why:

- `eventwatcher: expiry: holding 2 l1 invoice(s) open past their deadline until the wallet has been checked again (checked up to: ...; now: ...)`,
  when the number changes and every 10 minutes while it does not. `now:` says what the
  gateway is waiting for.
- `eventwatcher: layer-1 wallet check incomplete: <reason>` when layer-1 checks stop
  counting, `layer-1 wallet check still incomplete, now because <reason>` when the
  reason changes, and `layer-1 wallet checks are complete again; expiry of layer-1 invoices resumes`
  when they count again.
- `eventwatcher: poll ootle: the wallet daemon answers again, but may still be scanning for outputs it missed: ...`
  after an Ootle outage, and `the wallet daemon has answered for 2m0s; Ootle polls count`
  when Ootle polls count again.
- `eventwatcher: expiry: no invoices are held for a wallet check any more` once the
  last held invoice is decided.

### When a piece stops

- **The layer-1 wallet.** Nothing is detected while it is down or still catching up,
  invoices past their deadline are held, and `GET /health` answers `503`. When it is
  back, the gateway looks every open invoice up, and invoices that closed or passed
  their deadline in the last 24 hours, dates each payment by its block and decides the
  held invoices. Tested twice on Esmeralda, with the wallet stopped while a payment was
  mined and the invoices' deadline passing during the outage: each time the payment
  was recorded with its block's time (in the first test about 70 seconds after the
  wallet came back) and confirmed, no `payment.late` was sent, and the unpaid invoice
  expired only after the wallet came back.
- **The Ootle wallet daemon.** Ootle payments are not seen while it is down, and Ootle
  invoices past their deadline are held. About 1 minute 45 seconds after the last
  complete poll the gateway stops issuing Ootle invoices and `GET /health` answers
  `503`. When the daemon is back, new payments are dated from the last poll that
  counted before the outage. Tested on Esmeralda with a payment sent at the start of
  an outage that spanned the deadline: the payment was confirmed as on time once the
  daemon was back, and the unpaid invoice expired within about a minute and a half of
  that.
- **Postgres.** The gateway cannot create invoices (`500`) or record payments while it
  is down, `GET /health` answers `503`, and invoices past their deadline are held,
  because no check or poll completes. If Postgres is down when the gateway starts, the
  gateway exits and Docker restarts it. From reading the code: once Postgres is back,
  the next two-minute wallet check records any layer-1 payment the wallet reported in
  the meantime, and the next Ootle poll catches up. No restart is needed.
- **The store's webhook address.** Tested: while the receiver was down, deliveries were
  retried with growing intervals, and once it was back they arrived in order and with
  valid signatures. See [Failed and abandoned webhooks](#failed-and-abandoned-webhooks)
  for how long retries go on.
- **The gateway itself.** Tested: a gateway killed while a payment was waiting for
  confirmations confirmed it after the restart, and the store got exactly one
  `payment.seen` and one `payment.confirmed` for it. See [Upgrading](#upgrading) for
  what happens to payments that arrive while it is stopped.

### What to watch

There is no metrics endpoint. Monitor these instead:

- `GET /health`, requested from the server itself or through a route only your
  monitoring system can use. Alert on any `503`, and say which field was `false`.
- Abandoned webhooks: the admin dashboard shows their number, and
  `/admin/webhooks?status=abandoned` lists them. See
  [Failed and abandoned webhooks](#failed-and-abandoned-webhooks).
- The gateway's log. It writes plain text lines, each starting with the date and time
  in UTC, which you read with `docker compose logs gateway`.

The log does not repeat a failure on every try. A failing check (`gateway: wallet check`,
`gateway: closed-invoice look-back`, `gateway: confirmation loop`,
`gateway: ttl sweep loop`, `gateway: ootle poll loop`, `webhook: worker`, and the
`gateway: health: ...` checks) is logged when it starts failing, when the failure
changes, every 10 minutes while it lasts with a count of the repeats in between, and
once more with `succeeding again` when it recovers. A check that goes through many
invoices or payments in one pass (the expiry sweep, the confirmation loop) logs one
line for the pass, with how many failed and the first failure, not one per invoice.

The connection to the layer-1 wallet's event stream is logged the same way, under
`gateway: eventwatcher: transaction event stream`: the first failure, a failure with
another cause and a reminder every 10 minutes, each with the wait before the next
attempt (growing from 1 to 30 seconds while the wallet stays down). It is logged as
`succeeding again` once a new connection has stayed open for a minute, the time after
which the wait starts again from 1 second. The catch-up counts
(`reconcile: checked ...`) and `opening the wallet's transaction event stream` are
logged at startup, for the first attempt after a connection fails, and after every
connection that ends cleanly; not for the retries while the stream keeps failing.

Other lines that would repeat are logged once: `the layer-1 wallet reports no chain
height yet` until the wallet reports one, each payment ID that matches no invoice
(see `no invoice found for` below), and each payment first seen after the deadline of
an invoice held for a wallet check (`is left for a later wallet check`; logged again
only if its status, amount or date changes, or after a restart of the gateway). A
payment the gateway refuses is recorded as `rejected`, which pays nothing, as soon as
the gateway has a date for it, rather than left for later: at once for an Ootle output
or a layer-1 transaction a wallet check finds, while a layer-1 rejection reported by
a live event waits for the next wallet check, which dates it (logged as
`it is left for the next wallet check`). Refused requests to the admin UI and the
invoice API are logged at most about
once a second, with a count of the refusals in between. Most lines that are not
limited are tied to a single event rather than a timer: a failed webhook delivery
attempt (`webhook: ... attempt N failed`; each delivery's retries are spaced from 30
seconds up to an hour), a live wallet event the gateway could not record
(`apply transaction ... (not recorded: a later wallet check finds it ...)`; a later
wallet check finds it only if its payment ID is an open or recently closed
invoice's), and an error on an admin page (one per page request). Two rare layer-1
lines repeat on every wallet check that reads their transaction, for as long as the
condition lasts: `possible reorg` and `unrecognised wallet status`.

The 10 minutes, the one minute and the one second are provisional.

Log lines worth an alert:

| Text in the line | What it means |
|---|---|
| `WARNING` | At startup: a setting is missing, misspelled or suspicious (such as wallet gRPC traffic without TLS, or an `http://` webhook callback URL to another machine), a wallet does not answer yet, or Ootle invoices are open while Ootle is off. While running: an abandoned webhook, or a clock set back (Ootle). The rest of the line says what. |
| `INSECURE` | A secret is shorter than 32 characters; the wallet's gRPC password would be sent across a network without TLS, or a wallet across a network asks for no credentials; an `http://` webhook callback URL to another machine carries a user name or password; the Ootle wallet daemon hands out tokens without credentials, the gateway has no Ootle API key, or the daemon's URL is `http://` to another machine. Only at startup. |
| `layer-1 wallet check incomplete` or `expiry: holding` | Invoices past their deadline are held. See [Held invoices](#held-invoices). |
| `gateway: wallet check`, `closed-invoice look-back`, `confirmation loop`, `ttl sweep loop` or `ootle poll loop` followed by an error | A background check failed, usually because a wallet or the database did not answer. It tries again by itself. For the expiry sweep and the confirmation loop the line gives how many invoices or payments it could not handle and the first reason. |
| `webhook: worker` followed by an error | The webhook worker could not read its queue, usually because the database did not answer. It tries again by itself; webhooks wait in the queue meanwhile. |
| `health: wallet connectivity check`, `health: db ping`, `health: ootle` or `health: layer-1 wallet checks` | A `GET /health` check failed. The line gives the reason; for the wallet that includes a wallet that answers but reports itself `Offline`, `Connecting` or `Degraded` rather than `Online`. `succeeding again` follows only once the check passes, for the wallet once it reports itself `Online`. |
| `transaction event stream` followed by an error, or `stream ended cleanly` | The connection to the layer-1 wallet's event stream failed or was closed by the wallet. The gateway reconnects by itself (the line ends with the wait, `restarting in ...`), and the two-minute wallet check covers the gap. While it keeps failing, the line repeats every 10 minutes; `succeeding again` follows once a connection has stayed open for a minute. |
| `the wallet refused` | The layer-1 wallet refused the gateway's credentials or a method. The line says which setting to change. |
| `webhook: ... attempt N failed` | A webhook delivery failed; the line gives the reason and the next retry. |
| `webhook: WARNING: ABANDONED` or `abandoned webhook deliveries` | The gateway has stopped retrying a webhook the store has not received. |
| `authentication failed` | A request to the admin UI (`admin:`) or the invoice API (`gateway: invoice API:`) was refused. The line gives the path, the caller's address and its `X-Forwarded-For` header. |
| `skipping webhook` | Something happened to an invoice while no webhook address was set. That event is never sent. |
| `PAYMENT ON CLOSED INVOICE` | Money arrived for an invoice that was already paid, expired or cancelled. The store is told (`payment.overpaid` or `payment.late`); a person has to decide what to do with the money. |
| `WRONG CHAIN` | A payment on one network quoted the payment ID of an invoice on the other. It was not counted. |
| `possible reorg` | The wallet now reports a payment the gateway already confirmed as not confirmed. The gateway keeps it as confirmed. Check it by hand. |
| `NEEDS MANUAL REVIEW` | A payment could not be recorded and was skipped, or an invoice was closed without one of its transactions. Check it by hand. |
| `PAYMENT NOT COUNTED` | An Ootle output carries an invoice's payment ID but is not counted as a payment: the merchant's account cannot spend it alone (it is locked by a condition tree, so the payer may be able to spend it back; it is frozen; it is in another resource; or the daemon did not say how it may be spent), the wallet marked it `Invalid` (its spend key may be the payer's) or `Burnt`, or the gateway first saw it already `Spent` (see [Ootle outputs first seen Spent](#ootle-outputs-first-seen-spent); that includes a late payment the gateway had decided but not recorded yet, as it waited for the invoice to be decided, if the merchant's wallet spent it and the gateway then restarted before the invoice was decided: no `payment.late` is sent for it). It is recorded as `rejected` and does not pay the invoice. The refusal stands even if the output looks clean later: the line then says the gateway `refused when it first saw it`. Do not ship against it; settle with the customer. The gateway has no way to accept it afterwards. Logged once per output and state per run of the gateway. |
| `PAYMENT COUNTED BEFORE THIS CHECK` | An Ootle output the gateway counted as `confirmed` now fails one of the checks above in a way that is not the merchant spending it: it was frozen, burnt or invalidated after it was counted, or a release before these checks counted it although the wallet already listed it `Spent` or `Burnt`, or although the merchant's account could not spend it alone. The ledger never takes back a confirmed payment, so it stays counted and still pays its invoice; the order may have shipped against funds the merchant cannot rely on. Check the order and settle with the customer. Expect these after upgrading: see [Upgrading to a version that refuses spent, burnt and invalid Ootle outputs](#upgrading-to-a-version-that-refuses-spent-burnt-and-invalid-ootle-outputs). Logged once per output and state per run of the gateway, so after each restart. |
| `OOTLE OUTPUT NOT COUNTED YET` | An Ootle output carries an invoice's payment ID, but the wallet lists it in a status this release does not know, probably because the wallet daemon is newer than the gateway. It is recorded as `seen`, which does not pay the invoice. It counts once the wallet lists it as `Unspent` or `LockedForSpend` on chain, and is refused if the wallet lists it as `Spent`, `Invalid` or `Burnt`. If the line keeps coming back, the gateway needs an update for that daemon. Logged once per output and state per run of the gateway. |
| `no invoice found for` | The wallet holds payments whose payment ID has the form this gateway issues for invoices, but no invoice in this database has it (payments without such a payment ID are not logged here). Expect it after a database restore (payments to invoices created after the backup) or with a database other than the one that issued them. On Ootle, every poll goes through all of the wallet's outputs, so the first poll after a restore logs the payments to invoices the restore lost. On layer 1 the periodic wallet checks only look up the payment IDs of invoices in the database, so the line comes only from a live wallet event received while the gateway and its database are up: a payment that reached the wallet before the restart, while the gateway was stopped or while the database was down is not logged unless the wallet sends a new event for it. Each poll or live event that met such payment IDs for the first time since the gateway started logs how many, on which chain, and every one of them, each with a transaction ID (`tx_id`, layer 1) or output ID (`output`, Ootle) and amount. A line names at most 20 (a provisional limit); more take more lines, each marked with the ones it names, such as `(21-40 of 57)`. Each payment ID is logged once per run of the gateway (it remembers the last 10,000, a provisional limit), so a restart logs them again. One poll or wallet pass names at most 10,000 (the same provisional limit) and ends with a `WARNING: no invoice found for N more payment ID(s)` line counting the rest: that many is unlikely to come from a restore, and more likely someone sending the wallet dust tagged with made-up payment IDs, which pays no invoice. Check each against the store's orders; to check an order whose invoice is missing, look its payment ID up in the wallet. |
| `correlation_id` | An internal error. The same ID was returned to the caller. |

These lines are normal and need no alert:
`eventwatcher: reconcile: checked ... open layer-1 invoice(s) in the wallet` and
`opening the wallet's transaction event stream` (at startup and when the event stream
reconnects, except while it keeps failing), `closed-invoice look-back: checked ...`,
`ootle poll loop: checked ... new or changed output(s) against the ledger`,
`ttl sweep loop: expired ... invoice(s)`, `webhook: ... delivered on attempt ...`,
`succeeding again` and `expiry: no invoices are held for a wallet check any more`.

### Ootle outputs first seen Spent

The wallet daemon's list of received outputs says that an output is spent, not who
spent it. An output the gateway first sees already `Spent` may be one the merchant's
own wallet spent, or one the payer took back: the wallet stores an output whose spend
key is the payer's as `Invalid`, and lists it as `Spent` once the payer spends it. The
gateway cannot tell these apart, so it does not count the output. It records it as
`rejected` and logs a line that starts like this, wrapped here:

```
eventwatcher: poll ootle: PAYMENT NOT COUNTED: invoice <id> (order_ref="<ref>") has
an output <output> (value <value>, status Spent) carrying its payment ID that the
wallet lists as Spent, with no other problem, before the gateway saw it Unspent on
chain.
```

A genuine payment ends up like this when the merchant's wallet spends it before the
gateway has counted it:

- a transfer out of the receiving account while the gateway was stopped, while
  `GET /health` reported `ootle_connected: false`, or in the seconds between the
  payment arriving and the gateway's next poll (a transfer picks the outputs it
  spends by itself);
- a database restore: payments to invoices in the backup that the wallet has spent
  since the backup are first seen `Spent` by the restored gateway (see
  [Backups](#backups));
- a restart of the gateway while a late payment waited to be recorded: a payment
  that arrives after its invoice's `expires_at` while the invoice is still open (kept
  open by the settle grace, or held for a wallet check) is decided at once but only
  recorded once the invoice has been decided (the log says it
  `is left for a later wallet check`). If the merchant's wallet spends it before then,
  and the gateway restarts after the spend but before the invoice has been decided,
  the restarted gateway first sees it `Spent`, even if the transfer was made while
  the gateway was running and connected. No `payment.late` is sent for it.

The output does not pay its invoice, which can expire unpaid, and the store may then
ask the customer to pay again. For each such line:

1. Note the invoice, the `order_ref`, the output and its value.
2. Find out whether the merchant's wallet spent it: look through the receiving
   account's transactions, in the daemon's web interface or with its
   `transactions.list` method (which needs a key with `transactions:read`; the
   gateway's read-only key does not have it), for a transfer out made after the
   payment arrived that could have spent it.
3. If the merchant's wallet spent it, the customer paid: settle the order in the store
   by hand, and do not ask the customer to pay again.
4. If nothing the merchant did spent it, treat it as a payment the payer took back,
   and do not ship against it.

The gateway has no way to accept such an output afterwards. It stays `rejected` in the
ledger, its invoice does not count it, and the line is logged again after each restart
of the gateway. Moving money out of the receiving account only while the gateway is
running and connected avoids the first case (see
[What payers and you should expect](#what-payers-and-you-should-expect)), but not the
restart case. If a transfer may have spent a late payment left for a later wallet
check, wait until the gateway has recorded it (it then logs
`PAYMENT ON CLOSED INVOICE` with the same `tx_id`, the output) before you restart the
gateway, or check its invoice by hand after the restart.

## Webhooks

How the store must verify a webhook's signature, how deliveries are retried, and why
the store should ignore a `delivery_id` it has already handled are described in the
README: see [Delivery](../README.md#delivery) under
[Invoice lifecycle and webhook events](../README.md#invoice-lifecycle-and-webhook-events).
In short, each webhook carries `X-TariPay-Signature: sha256=<hex HMAC-SHA256 of the raw
body>`, keyed with `TARIPAY_WEBHOOK_HMAC_SECRET`, and the store must check it before it
trusts anything in the body. This guide does not repeat the rest.

What the operator needs to get right:

- **One address.** The gateway sends every webhook to the single address in
  `TARIPAY_WEBHOOK_CALLBACK_URL`. The gateway must be able to reach it.
- **A full address.** It must be an absolute `https://` (or `http://`) URL with a host
  name. Anything else, such as `shop.example.com/webhook`, stops the gateway at
  startup.
- **HTTPS.** Use an `https://` address. The signature stops forged webhooks, but it does
  not hide their content, which includes order references and amounts.
- **A valid certificate.** For an `https` address the gateway checks the store's
  certificate against public certificate authorities. It has no option to skip that
  check, so a self-signed certificate makes every delivery fail.
- **No redirects.** Use the exact, final address. The gateway does not follow
  redirects: a `3xx` answer counts as a failed attempt and is retried, and the log
  adds `the callback URL redirects; redirects are not followed`. Check with
  `curl -i -X POST <address>`: the answer must not be a `3xx`.
- **Answer quickly.** The store must answer with a `2xx` status within 10 seconds, or
  the attempt counts as failed and is retried.
- **Set it before go-live.** While no address is set, events are not queued, and they
  are not sent later. Webhooks queued before the address was removed are kept, unsent,
  and their 24 hours keep running.
- **Changing the address.** Every attempt goes to the address configured at the time of
  the attempt, including retries of webhooks queued earlier.
- **Changing the secret.** Change it at the store and in the gateway together. Every
  attempt, including a retry of an old webhook, is signed with the gateway's current
  secret.

Every attempt is logged with its outcome.

### Failed and abandoned webhooks

A delivery is marked `failed` after its first failed attempt. The gateway keeps
retrying it by itself, starting 30 seconds later and doubling the wait up to one hour,
until the next retry would fall 24 hours or more after the webhook was queued, or it
has been tried 40 times. With these intervals the 24 hours normally run out first. A
later webhook for the same invoice stays `pending` until the earlier one is delivered
or given up on, so webhooks for one invoice arrive in order. These retry values are
provisional.

When the gateway gives up, the webhook is **abandoned**: the store has not received it,
and nothing will send it unless you do. The gateway then:

- logs `webhook: WARNING: ABANDONED` with the delivery, the invoice, the event and the
  reason;
- logs `webhook: WARNING: abandoned webhook deliveries: <number>` at every start while
  any are left;
- shows the number on the admin dashboard, with a link to
  `/admin/webhooks?status=abandoned`.

The admin UI's webhook page, `/admin/webhooks`, lists every delivery, newest first, 50
to a page, and can show only those that are `pending`, `failed`, `abandoned` or
`delivered`. A **Retry** button next to each failed delivery, and next to a pending one
the gateway will not send by itself any more, sends it once more, at once, to the
address configured now. Fix the store's endpoint or the address first, then retry the
abandoned webhooks the store still needs.

Scripts can call the same address the button uses. This reads the admin token from
`.env` without putting it on a command line:

```sh
grep '^TARIPAY_ADMIN_AUTH_TOKEN=' .env | sed 's/^[^=]*=/Authorization: Bearer /' |
  curl -s -X POST -H @- http://127.0.0.1:8090/admin/webhooks/<delivery id>/retry
```

The answer is a piece of the page's HTML. It contains a line that says whether the
retry was delivered.

## Database migrations and upgrades

### How migrations run

There is no separate migration step. Every time the gateway starts, and before it
accepts any request, it applies the database changes it has not applied yet:

- The changes are SQL files built into the program, `0001` to `0010` at the time of
  writing. They run in order, each in its own transaction, and each is recorded in
  the `schema_migrations` table.
- On an empty database the first start creates everything.
- If a change fails, the gateway logs `migrate:` with the reason and exits. Nothing of
  that change is kept.
- The gateway only migrates forward. It has no command to undo a migration.
- An older gateway started against a database that a newer one has already changed
  does not notice: it starts without a warning. See [Going back](#going-back).
- Migrations take no lock. Run one gateway per database, and never start two against
  the same database at the same time.

Never point `TARIPAY_TEST_POSTGRES_DSN` at your production database. That variable is
only for the project's automated tests, which delete and recreate the gateway's tables.

### Upgrading

1. Read what changed between the commit you run and the one you want:

   ```sh
   git -C src fetch
   git -C src log --oneline HEAD..origin/main
   ```

2. Back up the database to a file of its own, named after the commit you run now, so
   that a scheduled backup cannot overwrite it. [Going back](#going-back) needs this
   file:

   ```sh
   docker compose exec -T postgres \
     pg_dump -U taripay -d taripay --format=custom \
     > taripay-before-upgrade-$(git -C src rev-parse --short HEAD).dump
   ```

3. Compare your files with the new examples, and carry over what you need **before**
   you start the new version. Settings can become required, as `TARIPAY_NETWORK` and
   the wallet settings did (see below):

   ```sh
   git -C src pull --ff-only
   diff -u src/docker/compose.example.yml compose.yml
   diff -u src/docker/gateway.env.example .env
   ```

   The last command prints your secrets, so run it where nobody can read along. The
   second can too, if you wrote a password or a DSN into `compose.yml` yourself.

4. Rebuild and start:

   ```sh
   APP_VERSION=$(git -C src rev-parse --short HEAD) docker compose up -d --build
   ```

5. Check the log for the `version` line, for `migrate:` errors and for `WARNING` and
   `INSECURE` lines, then check `GET /health` and the version it reports.

While the gateway is stopped, the store cannot create invoices. `POST /invoice` is safe
for the store to retry. Payments still arrive in the wallets, and the gateway catches
up when it starts:

- **Layer 1:** before it listens for new payments, it looks every open invoice up in
  the wallet, and every invoice that closed, or whose deadline passed, in the last 24
  hours. Payments are dated by their blocks, so one mined before its invoice's
  deadline while the gateway was stopped is on time. The look-back runs again every
  30 minutes. The 24 hours and the 30 minutes are provisional.
- **Ootle:** new payments are dated from the last poll that counted before the gateway
  stopped, which is kept in the database. Tested: with the gateway stopped, a payment
  was sent, and the gateway was started again three minutes after the invoice's
  deadline. The payment was confirmed as on time, with no `payment.late` and no
  `invoice.expired`.
- **Expiry** of invoices already past their deadline waits, after the start, for the
  wallet checks described under [Held invoices](#held-invoices): about 6 to 13
  minutes on layer 1, and about two minutes or more on Ootle.
- **Webhooks** waiting in the queue are sent after the restart. A retry that fell due
  while the gateway was stopped is still made, even if the webhook's 24 hours have run
  out by then. See
  [Failed and abandoned webhooks](#failed-and-abandoned-webhooks).

Upgrade the wallets separately, following their own projects' instructions, and back
them up first. Rehearse every upgrade on your test deployment.

### Upgrading to a version with migrations 0008 to 0010

Migrations `0008` to `0010` came with the expiry rules, wallet credentials and network
check described in this guide. If your database was created by an earlier version,
the first start of the new one applies them:

| Migration | What it changes | What that means for existing data |
|---|---|---|
| `0008_invoice_closed_at` | Adds `invoices.closed_at`, when an invoice was closed. | Invoices closed before the upgrade keep it empty. The closed-invoice look-back then goes by their `expires_at`. |
| `0009_ootle_poll_state` | Adds the table `ootle_poll_state`, one row with the start of the last Ootle poll that counted. | If Ootle invoices are open, the row is set to the creation time of the oldest of them. Ootle payments the new version finds before its first poll counts are dated from it, so they count as on time for every invoice that was open. |
| `0010_invoice_ootle_resource` | Adds `invoices.ootle_resource_address`, the resource each Ootle invoice is paid in. | Ootle invoices created before the upgrade keep it empty, which means the configured resource. Do not change `TARIPAY_OOTLE_RESOURCE_ADDRESS` in the same step. |

Before you start the new version:

- **Set `TARIPAY_NETWORK`** if you are not on mainnet. The default, `mainnet`, makes
  the new version refuse a test-network wallet.
- **Stop the old gateway** (`docker compose stop gateway`), then **lock the layer-1
  wallet down** as in [Step 3](#step-3-the-layer-1-wallet) and put `wallet_ca.pem`
  next to `compose.yml`: the new example's compose file does not start the gateway
  without it. In this order, because the old version cannot send credentials: a
  locked-down wallet refuses it, and it would go on expiring invoices it can no longer
  check.
- **Check the webhook address** is a full `https://` URL. The new version refuses to
  start with anything but an absolute `https://` or `http://` URL with a host name,
  and no longer follows redirects.
- **Check a config file**, if you use one, for misspelled keys, which now stop the
  gateway.
- **Tell the store** what changed in the invoice API, so that its plugin handles it.
  The README describes each change:
  - a `pending` invoice past its `expires_at` stays open until the gateway closes it,
    and `POST /invoice` for its order answers `409` with `"reason": "overdue"`, also
    for a request identical to the one that created it;
  - every `409` carries the invoice it conflicts with under `"invoice"`, and a `409`
    from `POST /invoice` also carries `"reason"` (`overdue` or `amount_or_chain`);
  - invoices have a new field, `amount_seen_utari`: unconfirmed payments seen so far;
  - the request body must be a single JSON object, with nothing after it but
    whitespace.

Tested on 2026-12-12 with a build from before the last fixes (see
[What was tested](#what-was-tested)): the three migrations were applied at startup to
a test database of 118 invoices on both chains, in every status, without errors, and
`GET /health` answered `200` with the new `wallet_checked` field. The seeding of
`ootle_poll_state` was added afterwards; it was checked on 2026-12-12 against a small
database with no wallet: the row held the creation time of the one open Ootle
invoice.

### Upgrading to a version that refuses spent, burnt and invalid Ootle outputs

Earlier versions counted an Ootle output the wallet listed as `Spent` or `Burnt` as a
payment, even the first time they saw it, and counted an output they had refused once
it looked clean (a frozen output once it was unfrozen). The README describes the
rules that replace this. A ledger row an earlier version confirmed stays confirmed,
so nothing that was paid becomes unpaid. Expect, after the upgrade:

- A `PAYMENT COUNTED BEFORE THIS CHECK` line, at the first poll and again after every
  restart, for each Ootle payment an earlier version counted although the wallet
  already listed it `Spent` or `Burnt`, and for each counted payment that now fails a
  check in another way. Each of them may have paid an order with money the merchant
  does not hold: check each order, and settle with the customer outside the gateway.
- No line for a payment an earlier version refused and later counted: its ledger row
  only shows the state it was counted in. To find these, search the logs of earlier
  versions for `PAYMENT NOT COUNTED` lines whose invoice was later paid.
- `PAYMENT NOT COUNTED` lines for new outputs that earlier versions would have counted:
  outputs the wallet marks `Burnt`, and outputs first seen `Spent` (see
  [Ootle outputs first seen Spent](#ootle-outputs-first-seen-spent)).

### Upgrading to a version that reads the wallet daemon through go-tari-grpc-lib

The gateway now talks to the Ootle wallet daemon through go-tari-grpc-lib's client
instead of one of its own. The database and the settings are unchanged, and an output
keeps the `tx_id` an earlier version recorded it under, so nothing is counted twice.
What changes:

- Errors from the wallet daemon calls start `walletd: <method>:` instead of
  `ootle: <method>:`, and the daemon's own errors read `daemon error <code>: <message>`
  instead of `wallet daemon error <code>: <message>`. Update any alert that matches the
  old texts. The texts the troubleshooting table quotes, such as `HTTP 421`, are
  still there.
- Answers are read strictly. A result that comes with an HTTP status outside 2xx is
  not trusted (the daemon sends every answer with 200, so something else wrote it; a
  result with another 2xx status, such as a proxy's `203`, is read like the daemon's
  own), an output that leaves out `status`, `auth`, `is_burnt`, `is_frozen` or
  `is_on_chain` fails the whole poll, and so does an account whose address does not
  pay the account's own component. Ootle is reported down until the daemon answers in
  full; the tested version does.
- An output the daemon flags `is_burnt` under another status, as rows written before
  it had a `Burnt` status are, is refused as burnt (`PAYMENT NOT COUNTED`).
- An output whose value does not fit in 64 bits is logged `can never be recorded and
  is skipped` with `NEEDS MANUAL REVIEW`, like one above the ledger's limit. Earlier
  versions failed every poll on it, which held Ootle down.
- Without an API key, the gateway asks the daemon for a token once for each kind of
  call and reuses it, instead of before every call. Each request opens a session the
  daemon keeps (at most 1024, after which it ends the one closest to expiry), so polling
  could end other sessions, such as your own sign-in.
- At startup, an answer to the credentials check that is neither a token nor the
  daemon's refusal, such as a proxy's error, is logged as
  `could not check whether the Ootle wallet daemon asks for credentials`. Earlier
  versions took it for a refusal and said nothing.

### Going back

If the newer version changed the database, the older program does not know the newer
layout, and it does not warn you. There are two ways back.

**Restore the backup from before the upgrade.** This is the clean way. Everything
recorded since that backup is gone from the ledger afterwards: see
[Backups](#backups) for what that means. The steps are below.

**Run the older version on the newer database.** Tested on 2026-12-12 with the version
on `main` at commit `29c75b7`, the last without migrations `0008` to `0010`, against a
database the newer version had migrated: it started without an error and ran, because
it only names the columns it knows. Do not stay there:

- It has none of the newer protections. It closes an unpaid invoice as `expired` as
  soon as its deadline passes, whether or not it could check the wallet: in the test
  it expired an invoice with the wallet down and queued its `invoice.expired`. A
  payment made on time and found later is then reported as `payment.late`.
- It cannot send wallet credentials or use TLS, so a locked-down wallet refuses every
  call it makes, and `GET /health` answers `503`. Do not open the wallet up again for
  it.
- It does not check the network, and it leaves `closed_at` empty on the invoices it
  closes.

If you did run the older version for a while, delete the stored Ootle poll start
before you upgrade again, so that the newer version does not date new Ootle payments
from a poll it counted before you went back:

```sh
docker compose exec -T postgres psql -U taripay -d taripay -c 'DELETE FROM ootle_poll_state'
```

From reading the code: without the row, the newer version dates them from the
creation time of the oldest open Ootle invoice, as on a first upgrade.

To restore the backup, follow these steps. Below, `<older commit>` is the commit you
ran before the upgrade. It is part of the backup's file name from step 2 of
[Upgrading](#upgrading).

1. See whether the newer version changed the database. This lists the migration files
   that differ between the two versions. If it prints nothing, skip to step 4:

   ```sh
   git -C src diff --name-only <older commit> HEAD -- internal/db/migrations
   ```

2. Stop the gateway, and keep a copy of the database as it is now, in case you want to
   return to it:

   ```sh
   docker compose stop gateway
   docker compose exec -T postgres \
     pg_dump -U taripay -d taripay --format=custom > taripay-before-going-back.dump
   ```

3. Replace the database with the backup from before the upgrade. The backup has to go
   into an empty database. Restored over the newer layout, it would leave the newer
   tables in place, and the next upgrade would then fail on them. Depending on those
   tables, the restore could even keep the newer data and mix it with the backup.
   These commands delete the database, create it again empty, and restore the backup
   into it:

   ```sh
   docker compose exec -T postgres psql -U taripay -d postgres -v ON_ERROR_STOP=1 \
     -c 'DROP DATABASE taripay' -c 'CREATE DATABASE taripay OWNER taripay'
   docker compose exec -T postgres \
     pg_restore -U taripay -d taripay --single-transaction \
     < taripay-before-upgrade-<older commit>.dump
   ```

   If the first command fails, nothing was deleted. The usual cause is another program
   still connected to the database. If the restore reports an error, do not start the
   gateway: the database is then empty, and the gateway would start a new, empty ledger
   in it. Find the cause and run both commands again.

4. Check out the older commit, put back the `compose.yml` and `.env` you used with it,
   and rebuild:

   ```sh
   git -C src checkout <older commit>
   APP_VERSION=$(git -C src rev-parse --short HEAD) docker compose up -d --build
   ```

`git checkout` leaves `src` on that commit rather than on a branch. Before you upgrade
again, run `git -C src checkout main`.

Each migration has a matching `.down.sql` file in `internal/db/migrations/`. The
gateway never runs them. Only the project's tests do.

## Backups

There are three separate things to back up. The database does not contain the money,
and the wallets do not contain the orders.

### 1. The wallets hold the money

For each wallet, keep **offline**:

- its **seed words**, which can rebuild the wallet anywhere, and
- its **password** (`MINOTARI_WALLET_PASSWORD`, `OOTLE_WALLETD_KEYRING_PASSWORD`),
  without which a copy of the wallet's files cannot be opened.

Make sure you hold both before the first real payment. A wallet that was created by its
container's first start has seed words you have not seen yet. How to display, save or
restore seed words is a function of each wallet and was not part of this guide's
testing. Follow the wallet's own documentation and try a restore on a test network.

You can also copy the wallets' data volumes (`wallet-data` and `walletd-data` in the
example), which saves a long resynchronisation. Stop the wallet's container while you
copy, so the copy is consistent. The Ootle image's own documentation says a file-by-file
copy must include `wallet.sqlite-wal` and `wallet.sqlite-shm` along with
`wallet.sqlite`. A copy of the volume is only as safe as the place you keep it: together
with the password it is the wallet.

### 2. Postgres holds the ledger and the webhook queue

The database holds every invoice, the payments recorded against each one, and every
webhook with its delivery state. It holds no keys, and of the webhook callback URL
only its scheme, host and port and a fingerprint. Without it the gateway no longer
knows which payment belongs to which order.

Releases before migration 0011 stored the whole callback URL on every webhook row,
and logged its path at startup. Migration 0011 replaces the stored URLs with a
fingerprint when the gateway is upgraded, but older backups and logs still hold
them. If the store's callback URL carries a credential (a key in the query or the
path, or a password), rotate it in the store after upgrading, and prefer a callback
URL that carries none: the HMAC signature already proves each webhook came from the
gateway.

Back it up at least daily, and before every upgrade:

```sh
docker compose exec -T postgres \
  pg_dump -U taripay -d taripay --format=custom > taripay-$(date +%F).dump
```

Copy the file off the server. To restore it, stop the gateway first:

```sh
docker compose stop gateway
docker compose exec -T postgres \
  pg_restore -U taripay -d taripay --clean --if-exists --single-transaction \
  < taripay-2026-12-12.dump
docker compose start gateway
```

`--single-transaction` makes the restore all or nothing. If anything goes wrong,
`pg_restore` prints the error and the database is left exactly as it was. Without it,
`pg_restore` carries on past errors and leaves a mixture.

This command is for a backup taken by the version of the gateway you are running now.
To restore a backup from before an upgrade, follow [Going back](#going-back) instead:
`--clean` only removes what is in the backup, so over a newer layout this command
either fails or leaves the newer tables behind.

On a new server, start only the database first with `docker compose up -d postgres`,
wait until `docker compose ps` shows it as `healthy`, restore into it with the
`pg_restore` command above, and then start the rest with `docker compose up -d`.

A restore takes the ledger back to the moment of the backup. From reading the code,
expect this afterwards:

- Invoices created after the backup are gone. Payments to them still arrive in the
  wallet, but the gateway cannot match them to an order. On Ootle its first poll logs
  `no invoice found for ... payment ID(s)`, naming each such payment ID once, up to 20
  on a line. On layer 1 only a payment whose wallet event arrives while the gateway
  runs is logged that way; payments made during the gap generally are not, and are
  found only by comparing the orders and the wallet's transactions by hand, as
  described below.
- For invoices that are in the backup, the gateway re-reads the wallets when it starts
  and records the payments it finds: on layer 1 for every open invoice and every
  invoice that closed, or whose deadline passed, in the last 24 hours; on Ootle at its
  first poll. Layer-1 payments are dated by their blocks. Ootle payments are dated from
  the last counted poll the backup holds, so they count as on time for invoices that
  were open in it.
- Except an Ootle payment that the merchant's wallet has spent since the backup: the
  restored gateway first sees it `Spent`, cannot tell who spent it, and does not count
  it. It logs `PAYMENT NOT COUNTED` for it, and its invoice can expire unpaid although
  the customer paid. Go through these lines before the store bills anyone again: see
  [Ootle outputs first seen Spent](#ootle-outputs-first-seen-spent).
- An invoice that was closed after the backup is open again, and is decided again
  under the rules in [Held invoices](#held-invoices). The store can receive a webhook
  for the same event a second time, with a new `delivery_id`.

So back up often, and after a restore compare the orders and the wallet's transactions
for the gap by hand.

Stay on PostgreSQL 17, the version the project's automated tests run against, unless
you plan a major-version upgrade of the database.

### 3. Your configuration

Keep a private copy of `compose.yml`, `.env`, `wallet.env` and `walletd.env`. Without
the API token and the webhook secret, a rebuilt gateway no longer matches what the
store has been given.

The layer-1 wallet's config file, with its gRPC password, and its TLS certificate and
key live in the `wallet-data` volume, so a copy of that volume keeps them. A wallet
rebuilt from its seed words has neither: repeat
[Lock the wallet's gRPC port down](#lock-the-wallets-grpc-port-down), which makes a new
certificate, and replace `wallet_ca.pem` next to `compose.yml`. Then restart the
gateway (`docker compose restart gateway`): it reads the certificate only when it
starts, so until then it rejects the new one, and `docker compose up -d` does not
restart it because the compose file has not changed.

## Go-live checklist

Wallets:

- [ ] The layer-1 wallet image is the build for the network you take payments on, at
      version 6.3.0 or later, `TARI_NETWORK` agrees with it, `TARIPAY_NETWORK` names
      the same network, and the wallet reports itself online.
- [ ] The layer-1 wallet is locked down as in [Step 3](#step-3-the-layer-1-wallet):
      `grpc_authentication` with a password of at least 32 characters,
      `grpc_tls_enabled = true`, and a `grpc_server_allow_methods` list that you have
      read back and that holds exactly the eight methods.
- [ ] `wallet_ca.pem` next to `compose.yml` is the wallet's CA certificate and nothing
      else, `server.key` has never left the wallet's volume, and `wallet-config.toml`
      is deleted or kept with your other secrets.
- [ ] If you take Ootle payments: the daemon is on the network in `TARIPAY_NETWORK`,
      the image is pinned by digest, its authentication is `webauthn`, and the gateway
      uses a read-only API key.
- [ ] Seed words and passwords of every wallet are stored offline, and you have tried a
      restore on a test network.
- [ ] No wallet port is published. `docker compose ps` shows a host port for the
      gateway only, on `127.0.0.1`.

Gateway:

- [ ] Every secret was generated for production with `openssl rand -hex 32` and is not
      shared with a test deployment.
- [ ] `.env`, `wallet.env` and `walletd.env` are readable only by you, sit outside the
      repository checkout, and are not committed anywhere.
- [ ] No secret is passed as a command-line flag, including `-admin-auth-token`.
- [ ] The startup log's configuration line shows the values you intended: the
      network, the confirmation depth, the invoice lifetime, the grace period, the
      webhook address, and `set` for every secret.
- [ ] The startup log shows `layer-1 wallet answered every gRPC method the gateway uses`,
      `layer-1 wallet is on <your network>`, `ootle invoices enabled: network <your network>, ...`
      if you take Ootle payments, and no line with `WARNING` or `INSECURE` (for Ootle,
      that means the daemon asks for credentials, the gateway has its read-only API
      key, and the daemon is on the gateway's host or Docker network or behind TLS).
- [ ] `GET /health` answers `200`, every field in it is `true`, and it reports the
      version you intended to deploy.
- [ ] You have reviewed the confirmation depth, the invoice lifetime and the grace
      period, and the provisional values listed under [Known limits](#known-limits).
      With the defaults a payment must be made within 30 minutes (on layer 1: mined),
      and a payment made in time has until 60 minutes after that deadline to reach 10
      confirmations.

Network:

- [ ] `docker version --format '{{.Server.Version}}'` prints 28.0.1 or later. See
      [Why the Docker Engine version matters](#why-the-docker-engine-version-matters).
- [ ] The reverse proxy has a valid certificate, forwards only `/invoice` and
      `/invoice/*`, sets `X-Forwarded-For`, and the store and the checkout pages use
      its `https://` address.
- [ ] From outside, `https://pay.example.com/admin` and
      `https://pay.example.com/health` answer `404`.
- [ ] From outside, port 8090 on the server's public address does not connect.
- [ ] Postgres and both wallet ports are not reachable from outside the server.

Store:

- [ ] The store has the API token and the webhook secret, verifies every webhook's
      signature, and ignores a `delivery_id` it has already handled.
- [ ] The webhook address is a full `https://` address and answers a `POST` directly
      with a `2xx`, without a redirect.
- [ ] The store handles a `pending` invoice past its `expires_at`: `POST /invoice` for
      its order answers `409` with `"reason": "overdue"`, and the store does not bill
      the order again until the invoice has closed.
- [ ] The store never releases goods on `amount_seen_utari`, only on the status
      `confirmed`.
- [ ] On each network you accept, a small real payment went all the way: invoice
      created, paid, `seen`, `confirmed`, and the webhooks show as delivered in the
      admin UI.
- [ ] You have also tried a payment that is too small and an invoice that expires
      unpaid, and the store handled both. You know how long the expiry took.

Operations:

- [ ] A database backup runs on a schedule, is copied off the server, and you have
      rehearsed a restore.
- [ ] Something alerts you when `GET /health` fails (and says which field), when a
      webhook is abandoned, and when the log lines listed under
      [What to watch](#what-to-watch) appear.
- [ ] The server's clock is synchronised.
- [ ] Whoever handles an outage knows that held invoices are expected while a wallet
      is down, that the fix is to restore what changed, and never to cancel held
      invoices to clear an error. See [Held invoices](#held-invoices).
- [ ] You have rehearsed an upgrade, and going back from one, on your test deployment.
- [ ] Someone is responsible for payments that arrive late, twice or in excess.
      Refunds are made by hand from the wallet.

## Known limits

Payments and accounting:

- Refunds, more than one currency, and more than one merchant per gateway are out of
  scope. One gateway serves one merchant.
- There is no tolerance for underpayment. An invoice is confirmed only when confirmed
  payments cover the full amount.
- A change in the chain after a payment was confirmed (a reorganisation) is logged but
  not handled. The payment stays confirmed in the ledger.
- Payments are only as visible as the wallet. While a wallet is down or behind, nothing
  is detected, and invoices past their deadline are held for as long as that lasts. The
  store cannot bill those orders again until the wallet is back.
- On layer 1 an invoice's deadline is for the payment to be mined, so a payment sent
  shortly before the deadline can be reported as `payment.late`. See
  [When a payment is on time](#when-a-payment-is-on-time).
- The layer-1 expiry check cannot tell a wallet catching up slower than about 10 blocks
  per check from one at the chain's tip, nor a base node following a fork that still
  makes blocks from a healthy one. The README describes this under
  [Invoice lifecycle and webhook events](../README.md#invoice-lifecycle-and-webhook-events).
- On a healthy chain, two long gaps between blocks in a row can turn `wallet_checked`
  `false` for a few minutes. The README puts this at about once in 30 to 40 years on
  mainnet, and from about once a week to a couple of times a day on a test network.
- A layer-1 payment to an invoice that closed more than 24 hours earlier is only
  noticed if it arrives while the gateway is connected to the wallet's event stream.
  The money is in the wallet either way.

Ootle:

- The wallet daemon's API returns the whole list of received payments with no paging,
  spent ones included, and the daemon builds all of it on every poll. That list only
  ever grows, and **anyone can grow it on purpose**: the account's address is in every
  Ootle invoice, and each dust payment to it (any tag or none) adds an entry for good.
  An attacker was estimated to need about 130 transactions to pass 64 MiB. The gateway
  reads the list as a stream and keeps only the outputs that are new or changed since
  its last poll and whose payment ID belongs to one of its invoices, so its memory
  does not grow with the list and no size refuses it. What remains is time: a poll
  fails if the daemon takes longer than 60 seconds to send the list, and then Ootle
  invoices are held as in
  [Held invoices](#held-invoices). If that happens, upgrade to a gateway or daemon
  with an incremental query; moving to a fresh receiving account is the last resort,
  only once no Ootle invoice is open (see the README), and the next invoice shows the
  new address too. After a gateway restart the first poll looks up the payment ID of
  every tagged output again, a thousand to a database query as the list is read;
  only outputs to the gateway's own invoices go through the ledger, so dust tagged
  with made-up payment IDs costs one query per thousand outputs, not a database
  transaction each (which, at some tens of thousands of them, used to make every
  poll after a restart run out of time until enough polls had worked through them).
- Only payments that carry the invoice's tag are matched, and the wallet daemon does
  not report when a payment arrived. The README lists these limits under
  [Ootle (layer 2) invoices](../README.md#ootle-layer-2-invoices).
- Because of that, a payment made a little after the deadline, or during an outage
  that began before it, can count as on time. The time the ledger records for a
  payment found after an outage or a restart is the earliest it can have been made,
  but never earlier than the invoice's creation.

Webhooks:

- Webhooks go to one address.
- Automatic retries stop when a webhook is 24 hours old or has been tried 40 times,
  also when the gateway itself was stopped for that long. An abandoned webhook needs a
  person.

Operations:

- There is no metrics endpoint.
- A layer-1 wallet is always required. A gateway for Ootle payments only would report
  itself as unavailable.
- The startup check confirms that the wallet allows the eight methods the gateway uses.
  It cannot tell whether the wallet refuses the others.
- The gateway has no TLS, no rate limiting, no CORS headers and no request log of its
  own (it logs only refused requests). The reverse proxy has to provide them.
- One gateway per database. Running several for load or failover is not supported.
- Migrations only go forward, and an older gateway does not detect a newer database.
- Several values are fixed in the program and cannot be configured: the webhook retry
  schedule; the 30-second re-check of payments waiting for confirmations; the
  60-second expiry sweep; the two-minute wallet check; the 30-minute, 24-hour look-back
  over closed invoices; the expiry rule's one-minute margin, two-minute recovery time,
  20-minute stuck limit and 10-block catch-up allowance; the 40-minute `wallet_checked`
  limit; Ootle's two-minute allowance for the daemon's scan; the 3-second health
  checks; the 10-minute repeat of failing checks in the log; the one-minute open
  connection after which a failing event stream counts as recovered; the 10,000
  payment IDs without an invoice remembered as already logged, the 10,000 of them
  one poll or wallet pass names, and the 20 named on one log line; the one-second
  limit on refused-request lines; and the 32-character secret minimum. The code marks all of
  them, and the `mainnet` default network, as provisional values that the project
  owner has not yet approved.

## What was tested

### Payments and outages on Esmeralda

Everything in this table was observed on the **Esmeralda test network on 2026-12-11 and
2026-12-12**. Up to 2026-12-11 the gateway was an earlier build. The results of
2026-12-12 come from three builds made during the work this guide describes:

- **A**, before the wallet credentials and the fixed expiry rules;
- **B**, build A with wallet credentials, TLS and the method check added;
- **C**, the expiry rules after their review, without the wallet credentials.

Fixes made after build C (among them the seeding of `ootle_poll_state` by migration
`0009`), and the wallet credentials combined with them, were not run on a live
network.

| Area | Result |
|---|---|
| Layer-1 wallet | `quay.io/tarilabs/minotari_console_wallet:v6.3.0-pre.8-esme`, started with `--non-interactive-mode --grpc-enabled --grpc-address /ip4/0.0.0.0/tcp/18143`, with `MINOTARI_WALLET_PASSWORD` and `TARI_NETWORK` set and its data under `/var/tari`. From build B on, locked down with `grpc_authentication`, the README's eight methods and TLS from `create-tls-certs`. |
| Layer-1 payment | Seen within about 40 seconds. Confirmed at exactly 10 confirmations, roughly 7 to 9 minutes after it was sent. |
| Wallet lock-down (B) | Without credentials, with a wrong password, with `get_balance` missing from the method list, with a CA from elsewhere, with a server name the certificate does not carry, and with a CA file holding a private key, the gateway refused to start, naming what to fix. Without TLS against a wallet serving TLS, it started with a warning. Locked down, a payment was seen and confirmed and both webhooks delivered. With the gateway's own valid credentials, `Transfer`, `CoinSplit` and `GetVersion` were refused with `PermissionDenied`; build A, which sends no credentials, got `Unauthenticated` on every call. |
| Layer-1 wallet outage across the deadline (A and C) | The wallet was stopped and a payment mined while it was down; the invoices' deadline passed during the outage. Nothing expired while it was down, and `GET /health` answered `503`. Afterwards the payment was recorded with its block's time, before the deadline, and confirmed, with no `payment.late`. The unpaid invoice expired after the wallet came back: 4 minutes 46 seconds after (A), 574 seconds after (C). With build C the log summarised the outage instead of repeating it, and said when expiry resumed. |
| Unpaid layer-1 invoice (C) | Expired 393 and 449 seconds after its deadline. |
| Overdue order (C) | `POST /invoice` for an order whose invoice was past `expires_at` but not closed answered `409` for a different amount and for the identical body, with the invoice. Once it expired, the same request got `201` and a new invoice. |
| Ootle daemon outage across the deadline (A) | A payment was sent as the daemon stopped. `ootle_connected` turned `false` about 1 minute 45 seconds after the last complete poll, and an Ootle invoice requested meanwhile got `502`. Nothing expired during the outage. Once the daemon was back, the payment was confirmed, dated before the deadline, with no `payment.late`; the unpaid invoice expired within about a minute and a half. |
| Ootle payment while the gateway was stopped (C) | The gateway was started again three minutes after the invoice's deadline. The payment was confirmed as on time, with no `payment.late` and no `invoice.expired`. Its recorded first-seen time was earlier than the invoice's creation (dated from the last poll that counted before the stop). The gateway now records such a payment as first seen when the invoice was created, which does not change whether it is on time; that change was tested with the unit tests only, not on Esmeralda. |
| Gateway killed (B) | Killed with `SIGKILL` while a payment was waiting for confirmations, and started 4.5 minutes later. The payment was confirmed at depth, and the store got exactly one `payment.seen` and one `payment.confirmed`. |
| Webhook receiver outage (B) | Deliveries were retried with backoff. The later webhook for the same invoice waited behind the earlier one. Once the receiver was back they arrived in order, with valid signatures. |
| Load (A) | 60 concurrent layer-1 invoices and 30 concurrent Ootle invoices: all created, the slowest in 20 milliseconds. 20 concurrent identical requests for one order: one `201` and 19 `200`, one invoice. 20 concurrent requests for one order with different amounts: one `201` and 19 `409`. 20 invoices paid in one transfer: all confirmed in about 7 minutes, with one `payment.seen` and one `payment.confirmed` each. |
| Upgrade (C) | Migrations `0008` to `0010` were applied at startup to a test database of 118 invoices without errors, and `GET /health` answered `200` with the new `wallet_checked` field. |
| Outages under a running gateway (2026-12-11) | Postgres, the layer-1 wallet and the Ootle wallet daemon were each stopped and restarted. The gateway recovered each time without a restart. |
| Ootle wallet daemon | `ghcr.io/tari-project/ootle-walletd:development`, reporting version 0.57.0, JSON-RPC on port 5100, data under `/data`, with authentication `none`. A host name missing from `OOTLE_WALLETD_ALLOWED_HOSTS` got `421` on every call. |
| Ootle API key | A key with `stealth_utxos:read` and `accounts:read` let the gateway read the account and its payments and confirm a payment. A transfer with that key was refused. An invalid key was refused. |
| Ootle payment timing | Confirmed 40 to 70 seconds after being sent. |
| Ootle payment cases (2026-12-11) | An exact payment. A part payment followed by a top-up. An overpayment. A payment with the sender's address attached. A payment to a cancelled invoice, reported as late. A payment that arrived while the gateway was stopped: picked up at startup, recorded once, one webhook. The merchant spending received funds: no effect on recorded totals, no extra webhooks. |
| Ootle payer fee | A transfer needed a fee of about 0.016 tXTM. A wallet with a lower fee limit had its payment rejected. |

### The example Compose file

On 2026-12-12 (UTC), on a single machine with Docker Engine 29.6.1 and Docker Compose
v5.3.0:

- `docker compose config` passes with only `POSTGRES_PASSWORD` set, and with both
  wallet services uncommented (with `wallet.env` and `walletd.env` present; without
  them it stops with `env file ... not found`). Without `POSTGRES_PASSWORD`, it stops
  with `required variable POSTGRES_PASSWORD is missing a value`.
- The commands in [Lock the wallet's gRPC port down](#lock-the-wallets-grpc-port-down)
  were rehearsed with the example file, the wallet service uncommented and the image
  it names, in a project of its own. An extra Compose file cut the wallet off from the
  internet, so it never synced, and replaced the gateway's image, which cannot be
  built without downloads, with the same gateway code built for Linux and run in a
  stock image as a non-root user with the example's `read_only`, `cap_drop` and
  `no-new-privileges` options. Every command worked as written. The gateway logged
  `layer-1 wallet answered every gRPC method the gateway uses` and
  `layer-1 wallet is on esmeralda`, applied its migrations to the empty database, and
  answered `GET /health` with `503`, `"wallet_connected":false` (the wallet had no
  network) and `"db_connected":true`.
- Without `wallet_ca.pem`, Docker refused to create a container with the example's
  mount (`bind source path does not exist`) and created nothing on the host. That
  machine was a Mac, whose Docker showed the container a host file of mode `600` as
  readable too, so the need for `chmod 644 wallet_ca.pem` on Linux was not tested.

Earlier the same day, with the previous version of the gateway and of the example file
(no wallet, no `wallet_ca.pem`), the image was built and the gateway ran as a non-root
user with those options. `POST /invoice` without the API token got `401`, and the admin
UI answered `401` without its token and `200` with it. The backup and restore commands
under [Backups](#backups) and the steps in [Going back](#going-back) worked, the
latter against a newer database simulated by hand. The commands in those sections have
not changed since.

Separately, on 2026-12-12, the version on `main` at commit `29c75b7` and the version
this guide describes were started in turn against one test database, with no wallet
reachable: the newer version applied migrations `0008` to `0010` and seeded
`ootle_poll_state`, the older one then ran on the migrated database as described under
[Going back](#going-back), and the newer one started again on it.

### Not tested

This guide states the following from reading this project's code, or from the wallet
projects' own documentation and source code as they were on 2026-12-11 (Tari at tag
`v6.3.0-pre.8`, Tari Ootle's `development` branch at commit `1413d2a`):

- Anything on mainnet. The 20-minute figure for 10 confirmations follows from mainnet's
  two-minute target block time, and the expiry timings from the README's analysis.
- The nginx example.
- The gateway image built from this version, and the example's wallet services syncing
  with a network.
- An Ootle wallet daemon with authentication `webauthn`: signing in to it to create the
  API key, and the gateway reading it with that key.
- Backing up and restoring a wallet's seed words.
- What happens to layer-1 payments that the wallet reports while Postgres is down, and
  to payments after an older database backup is restored.
- Deleting `ootle_poll_state` before upgrading again after going back.

What [Why the Docker Engine version matters](#why-the-docker-engine-version-matters)
says about engines older than 28.0 comes from Docker's own announcement of Docker
Engine 28.0, and was not tested here.
