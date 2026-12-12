# Security Policy

TariPay Gateway records payments and tells a merchant's store when an order has been
paid. A flaw in it can cost a merchant money, so please report security problems
privately and give the maintainers time to fix them before the details become public.

## Supported versions

No version of TariPay Gateway has been released yet. The repository has no version tags
and no published releases, so there is no supported release line.

| Version | Security fixes |
|---|---|
| The current `main` branch | Yes. Fixes are made here. |
| Released versions | None exist yet. |

This section will be updated when the first release is published.

## Reporting a vulnerability

Please do not describe a security problem in a public issue or pull request.

Report it privately through GitHub:

1. Open the repository's **Security** tab. GitHub may label it **Security and quality**.
   If you do not see the tab, look for it in the menu with three dots at the end of the
   row of tabs.
2. Click **Report a vulnerability**.
3. Fill in the form and click **Submit report**.

The direct link to the form is
<https://github.com/Jagtech-Services/taripay-gateway/security/advisories/new>.

Your report becomes a private security advisory that only you and the repository's
maintainers can see. GitHub adds you to it, and the discussion, the fix and the timing of
any public announcement are handled there. You need a GitHub account.

### If there is no "Report a vulnerability" button

The form is a GitHub feature called *private vulnerability reporting*. It exists only
after an owner or administrator of the repository has enabled it in the repository's
settings. If you cannot see the button, or the direct link above does not open a report
form, it has most likely not been enabled.

In either case, open an ordinary
[issue](https://github.com/Jagtech-Services/taripay-gateway/issues) that says only that
you have a security problem to report and asks for a private way to send it. Do not put
any detail of the problem in that issue.

Maintainers: the switch is in the repository's **Settings**, on the **Advanced Security**
page, next to **Private vulnerability reporting**. Turning it on is not enough by
itself. GitHub tells administrators about a new report only if they watch the
repository, either with **All Activity** or with **Custom** and **Security alerts**
selected, and have notifications turned on for it. Make sure that at least one
administrator watches the repository in one of those ways, or reports will arrive
without anyone being told.

### What happens next

The project has not published target response times yet. Maintainers reply in the
advisory itself. Please keep the details private until a fix is available, or until you
and the maintainers have agreed on a date for publishing them.

## What to include

A report is easiest to act on when it says:

- **What the problem is and what an attacker gains from it.** For example: mark an
  invoice as paid without paying, read another order's details, or act as the
  administrator.
- **Which part is affected**: the endpoint, the setting, or the file and function.
- **Which version you tested.** Give the output of `gateway -version` or the `version`
  field of `GET /health`. A build without a version stamp reports `dev`. If you built
  the gateway yourself, also give the commit you built from. If you run a container
  image that you pulled rather than built, also give the image's tag and digest: images
  this repository publishes are stamped with their release version, but an image built
  elsewhere may report `dev`.
  `docker image inspect --format '{{index .RepoDigests 0}}' IMAGE` prints the digest,
  and for an image built by this repository's workflow,
  `docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' IMAGE`
  prints the commit it was built from; give that too if it is set.
- **Which network is involved**: Tari layer 1, Ootle (layer 2) or both, and whether it
  was a test network.
- **How to reproduce it**, step by step: the requests you sent, the responses you got,
  and the settings that matter.
- **Relevant log lines.** When the invoice API fails because of a problem inside the
  gateway, its error response carries a `correlation_id`, and the gateway's log line for
  that failure carries the same one.
- **A suggested fix**, if you have one.
- **Whether you want to be credited**, and under what name.

Remove real secrets before you send anything: tokens, the webhook signing secret,
database passwords, and above all wallet seed words and keys.

Test against your own installation only, and use a Tari test network instead of real
funds. Do not test against a gateway that someone else runs.

## Scope

### In scope

The code in this repository:

- **The invoice API.** For example: creating or cancelling an invoice without the API
  token, or reading or changing data through an API request in a way the API is not
  meant to allow.
- **Payment tracking.** For example: getting an invoice marked as paid when the full
  amount has not arrived, getting one payment counted twice, or getting a payment
  credited to the wrong invoice.
- **Webhook signing and delivery.** For example: forging a webhook that passes signature
  verification without knowing the signing secret, or making the gateway send a webhook
  that misreports an invoice.
- **The admin UI.** For example: reaching it or using its actions without the admin
  token, or making an administrator's browser perform an admin action from another
  website.
- **Secrets and internal details.** For example: a token, the signing secret or the
  database connection string appearing in a log line or an HTTP response.
- **The build.** The Dockerfile and the GitHub Actions workflows in this repository.

### Out of scope

- **The Tari wallets and networks themselves**: `minotari_console_wallet`, the Ootle
  wallet daemon, the Tari base layer, the Ootle network, and their protocols and
  cryptography. Report those to the Tari project. Its repositories
  <https://github.com/tari-project/tari> and <https://github.com/tari-project/tari-ootle>
  each have their own `SECURITY.md`.
- **Libraries the gateway depends on**, such as
  [go-tari-lib](https://github.com/Jagtech-Services/go-tari-lib). Report a flaw in a
  library to that library's project. If the flaw is in the way the gateway uses the
  library, it is in scope here.
- **The store's own software**, including any shop plugin that talks to the gateway.
- **Mistakes in one installation's setup**, such as a wallet port left open to the
  internet, a guessable token, or an admin UI reached without TLS. Suggestions for safer
  defaults are welcome as ordinary issues.

### Things that work as designed

These are deliberate. A report that only restates one of them is not a vulnerability. A
way to abuse one of them is.

- `GET /invoice/{id}` needs no authentication. The invoice ID is a random UUID, and a
  checkout page has to be able to poll it. Anyone who has the ID can read that invoice.
- `GET /health` needs no authentication. It reports whether the wallet and the database
  can be reached, and the gateway's version.
- The API and the admin UI are each protected by one shared token. There are no user
  accounts, and there is no lock-out after failed attempts.
- The gateway serves plain HTTP. TLS is left to a reverse proxy in front of it.
- Without an admin token the admin UI is switched off and answers `404`. Without an API
  token, creating and cancelling invoices is switched off and answers `503`.

## What the operator is responsible for

The gateway is self-hosted, so an installation is only as safe as the way it is run. In
short:

- **Keep the wallet ports private.** The gateway connects to the layer-1 wallet's gRPC
  port (by default `127.0.0.1:18143`) without encryption and without a password, so the
  wallet has to accept such connections, and the same interface can be used to send the
  wallet's funds. The Ootle wallet daemon's JSON-RPC port needs the same care, above all
  when the daemon runs with authentication `none`. Bind both to localhost or to a private
  network that only the gateway can reach, and never expose them to the internet.
- **Keep the admin UI private, and use TLS.** The admin UI shows the wallet's address and
  balances and every invoice, and it can send webhooks again. It is served on the same
  port as the invoice API. A browser sends the admin token with every admin request,
  and the store sends the API token with every request that creates or cancels an
  invoice. Put a reverse proxy that provides TLS in front of the gateway and block the
  `/admin` paths there for everyone who should not reach them, or keep all traffic on a
  network you trust. Leaving `TARIPAY_ADMIN_AUTH_TOKEN` unset switches the admin UI off
  altogether.
- **Keep the gateway's own port closed to everyone else.** A proxy protects nothing if
  the gateway can be reached without going through it. By default the gateway listens
  on every network interface (`:8090`) and serves plain HTTP. Make sure that only the
  proxy, or only machines on a network you trust, can reach that port: set
  `TARIPAY_HTTP_LISTEN_ADDR` to a loopback or private address, such as `127.0.0.1:8090`,
  or block the port with a firewall. If the gateway runs in a container, leave the
  address inside the container as it is. Instead, publish the port on the host's
  loopback address only, for example `-p 127.0.0.1:8090:8090`, or do not publish it at
  all if the proxy runs in a container on the same Docker network. Ports that Docker
  publishes on every interface can bypass host firewalls such as `ufw`.
- **Protect the tokens and secrets.** Give each one its own long random value. Keep them
  in environment variables or in a config file that only the gateway's user can read,
  and never commit them. Avoid the `-admin-auth-token` command-line flag on a shared
  machine, because a flag's value is visible to other users in the process list. If a
  secret may have leaked, replace it and restart the gateway. The API token and the
  webhook signing secret are shared with the store, so change them there as well.

  | Secret | Setting | Someone who has it can |
  |---|---|---|
  | API token | `TARIPAY_API_AUTH_TOKEN` | Create and cancel invoices. |
  | Admin token | `TARIPAY_ADMIN_AUTH_TOKEN` | Use the admin UI. |
  | Webhook signing secret | `TARIPAY_WEBHOOK_HMAC_SECRET` | Forge webhooks that the store accepts as genuine, including `payment.confirmed`. |
  | Database connection string | `TARIPAY_POSTGRES_DSN` | Read and change the payment records. |
  | Ootle wallet daemon API key | `TARIPAY_OOTLE_WALLETD_API_KEY` | Call the Ootle wallet daemon as an authorised client. |

- **Verify webhooks in the store.** The store must check the `X-TariPay-Signature`
  header before it trusts a webhook, and should ignore a `delivery_id` it has already
  processed. Use an `https://` callback URL unless the store is on the same private
  network.
- **Look after the database and the wallet.** The database is the record of who paid
  what: keep it private and back it up. The gateway never holds the wallet's keys, so the
  wallet's seed words and backups are the operator's to protect.

See `README.md` for more about the tokens, the admin UI and webhooks.
