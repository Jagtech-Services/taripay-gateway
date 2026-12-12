# taripay-gateway

Self-hosted Tari (XTM) payment gateway. Self-hosted-per-merchant, BTCPay-Server-style
architecture: this service wraps a merchant-operated `minotari_console_wallet`
(daemon-mode gRPC), issues per-order invoices, and fires signed webhooks to cart
plugins (WooCommerce first) on confirmed payment. No third-party custody.

See `AGENTS.md` for architecture/contribution conventions.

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
| HTTP listen address | `-http-addr` | `TARIPAY_HTTP_LISTEN_ADDR` | `http_listen_addr` | `:8090` |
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

The Postgres DSN, the webhook HMAC secret, the invoice API token and the Ootle API key
have no command-line flag on purpose: a flag's value can be read by any local user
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
  Secrets appear only as `set` or `unset`, and passwords and query values inside URLs
  are masked.
- **Weak secrets.** The admin token, the API token and the webhook HMAC secret should
  each be at least 32 random characters, for example the output of
  `openssl rand -hex 32`. A shorter one is accepted but logged with an `INSECURE`
  warning: a short HMAC secret can be recovered offline from a single captured
  webhook. Every request refused by the admin UI or the invoice API is also logged
  with its path and remote address, at most about one line per second, with a count
  of the refusals in between.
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

## Invoice API

| Endpoint | Auth | Purpose |
|---|---|---|
| `POST /invoice` | `Authorization: Bearer <API token>` | Create an invoice: `{"order_ref": "...", "amount_utari": 1000000}`. Add `"chain": "ootle"` for an Ootle invoice (see below); the default is `"l1"`. |
| `POST /invoice/{id}/cancel` | `Authorization: Bearer <API token>` | Cancel an invoice no payment has been seen for. `409` if it has a payment or is otherwise closed; safe to retry. |
| `GET /invoice/{id}` | none (the id is an unguessable UUID) | Read an invoice's status and amounts. |
| `GET /health` | none | Wallet and database reachability. |

The API token is `TARIPAY_API_AUTH_TOKEN` (or `api_auth_token` in the config file); like
the other secrets it has no CLI flag. **If it is not set, both `POST` endpoints are disabled and
answer `503`** — invoice creation is never left open.

`POST /invoice` is safe to retry. While an order has an open invoice:

- the same `order_ref` and `amount_utari` returns that invoice with `200` (a new
  invoice is `201`);
- the same `order_ref` with a different amount, or on a different chain, is `409 Conflict`.

Once an order's invoice is closed (confirmed, expired, cancelled), the same `order_ref`
creates a new invoice.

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
| `TARIPAY_OOTLE_WALLETD_URL` / `ootle_walletd_url` (flag `-ootle-walletd-url`) | none: Ootle off | The wallet daemon's JSON-RPC address, e.g. `http://127.0.0.1:5100`. |
| `TARIPAY_OOTLE_WALLETD_API_KEY` / `ootle_walletd_api_key` | none | A wallet daemon API key, sent as a bearer token. Without one the gateway requests short-lived read-only tokens, which only works when the daemon runs with authentication `none`. |
| `TARIPAY_OOTLE_ACCOUNT` / `ootle_account` | the wallet's default account | Name of the account that receives payments. |
| `TARIPAY_OOTLE_RESOURCE_ADDRESS` / `ootle_resource_address` | native Tari | The one resource Ootle invoices are paid in. `amount_utari` is in that resource's smallest unit (microtari for native Tari). |
| `TARIPAY_OOTLE_POLL_SECONDS` / `ootle_poll_seconds` | `15` | How often received outputs are checked. |

Ootle invoices follow the same lifecycle and send the same webhooks as layer-1 ones
(webhooks carry `"chain"`), with these differences and limits:

- Ootle finalises a transaction when it commits, so an output the wallet reports on
  chain is `confirmed` at once; there is no confirmation depth.
- Only stealth transfers that carry the tag are matched. A payment sent to the
  merchant's address without the tag (or by a wallet that drops it) arrives in the
  wallet but is not attributed to any invoice.
- A payment only counts towards an invoice on its own chain.
- The wallet daemon does not report when an output arrived, so a payment that lands
  while the gateway is down is dated from when the gateway next sees it, and can be
  reported as late if the invoice expired in between.
- Every poll lists all of the account's outputs in the resource; there is no
  incremental query.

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
- **On time** means the payment was first *seen* at or before the invoice's
  `expires_at`. It does not have to be confirmed by then.
- An invoice not paid in full is closed as `expired` once `expires_at` passes. If an
  on-time payment is still waiting to confirm, it stays open for a further grace
  period (`TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES` / `payment_settle_grace_minutes`,
  default 60, `0` to disable).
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
| `tx_id` | string | The transaction that caused the event. Empty for `invoice.expired` and `invoice.cancelled`. |
| `confirmed_at` | string | When the invoice was confirmed (RFC 3339), on `payment.confirmed`. Empty on every other event. |
| `delivery_id` | string (UUID) | Identifies this webhook. It is the same on every retry of it. |
| `created_at` | string | When the event happened (RFC 3339, UTC), not when this attempt was sent. |

### Matching webhooks to orders

One order can have several invoices over time. Once an order's invoice is closed
(confirmed, expired or cancelled), `POST /invoice` with the same `order_ref` creates a
new one, and an unpaid invoice that is already past its `expires_at` is replaced by a
new one even before the gateway has marked it `expired`. Webhooks about the earlier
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
example when the customer reloads the checkout page), the store can read that invoice
with `GET /invoice/{id}`. If it is `confirmed`, the order is paid and needs no new
invoice.

### Delivery

Webhooks are `POST`ed as JSON to the callback URL (`TARIPAY_WEBHOOK_CALLBACK_URL`, flag
`-webhook-callback-url`, or `webhook_callback_url` in the config file), signed with
`X-TariPay-Signature: sha256=<hex HMAC-SHA256 of the raw body>`. Verify the signature
before trusting anything in the body.

- **The callback URL must answer directly.** It must be an absolute `https://` (or
  `http://`) URL; the gateway refuses to start with anything else. Redirects are not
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
  the attempt is made; the URL a webhook was queued with is kept for reference only.
  With no callback URL configured, nothing is queued or sent. Webhooks queued earlier
  are kept, unsent, and their 24 hours keep running; once a callback URL is configured
  again, each still gets the first attempt or the retry it was due, as above.
- Webhooks are queued in the same database transaction as the invoice change they
  report, so one is never lost between the two; sending happens in the background.

### Events

| `event` | Meaning |
|---|---|
| `payment.seen` | First payment seen, not yet confirmed. |
| `payment.underpaid` | Confirmed funds received, less than invoiced. Sent again for each further partial payment. |
| `payment.confirmed` | Invoice paid in full. |
| `payment.rejected` | The only payment seen was rejected; the invoice is `pending` again. |
| `payment.overpaid` | A further confirmed payment on an already-confirmed invoice. |
| `payment.late` | A confirmed payment on an expired (or cancelled) invoice. |
| `invoice.expired` | Invoice closed unpaid or part-paid. |
| `invoice.cancelled` | Invoice cancelled by the store before any payment was seen. |
