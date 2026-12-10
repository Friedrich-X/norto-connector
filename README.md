# Norto Connector

A small container in your network. It reads suppliers, sites, materials and sources from your ERP and sends them
encrypted to Norto.

- **Outbound only:** HTTPS (443) to `connect.norto.ai`. No open ports, no VPN, Norto never reaches into your network.
- **You decide what is read:** you list the views in `connector.yml`. Norto cannot send or change what is read.
  The connector only runs `SELECT` and refuses anything else at startup.
- **Read only:** a separate database login with read access to the views you release, nothing else.
- **Credentials stay with you** (only in `.env`, never logged, never sent).
- **End-to-end encrypted and signed** (HPKE per RFC 9180, Ed25519), on top of TLS 1.3. Norto signs every encryption
  key it hands out. Norto's public signing key is built into every release image, so the connector only accepts keys
  Norto signed, even at enrollment.
- **Open code, signed image:** every version is a tag in this repo, the image in GHCR is signed with cosign.

## Installation (about 10 minutes)

Requirement: a server with Docker (Linux, amd64 or arm64) that reaches the database and `connect.norto.ai:443`.

1. **Create views and a read-only login.** The views contain what you release to Norto, with any columns; Norto
   picks what it needs. The login may only read these views. No queries or field mapping needed on your side.
2. **Get the files** (from the latest [release](../../releases/latest)). If Norto already sent you a
   `connector.yml`, keep that one and skip the last line:
   ```bash
   mkdir norto-connector && cd norto-connector
   curl -LO https://github.com/Friedrich-X/norto-connector/releases/latest/download/compose.yml
   curl -L -o .env https://github.com/Friedrich-X/norto-connector/releases/latest/download/env.example
   curl -L -o connector.yml https://github.com/Friedrich-X/norto-connector/releases/latest/download/connector.dynamics-ax.yml
   ```
   In `connector.yml`, list your view names under `tables:` (for Odoo/Postgres use `connector.odoo.yml`). The SQL for
   the login is at the top of the file.
3. **Fill in `.env`:** database access and the **enrollment code** from Norto, Settings, Integrations
   (`NORTO_ENROLL_CODE`, valid for 1 hour). Put the password in single quotes if it contains `$` or `#`.
4. **Check without sending anything:**
   ```bash
   docker compose run --rm norto-connector check     # database and Norto reachable, required fields, row counts
   docker compose run --rm norto-connector preview --out - > preview.ndjson   # what would be sent
   ```
5. **Start:**
   ```bash
   docker compose up -d
   ```
   The connector enrolls with the code, reports its version and state to Norto and syncs: changes every 15 minutes,
   full sync daily at 03:00. You see the connector in Norto under Settings, Integrations. Clear the code in `.env`
   afterwards.

## Update

```bash
docker compose pull && docker compose up -d
```

`compose.yml` points to `:0`, i.e. every version 0.x (there is no `:1` tag before 1.0). Changes are listed in the
[releases](../../releases). Verify the signature:

```bash
cosign verify ghcr.io/friedrich-x/norto-connector:0 \
  --certificate-identity-regexp '^https://github.com/Friedrich-X/norto-connector/' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Operation

| Command (`docker compose exec norto-connector /norto-connector ...`) | What                                     |
| -------------------------------------------------------------------- | ---------------------------------------- |
| `status`                                                             | enrollment, last run, last error         |
| `once --full`                                                        | full sync now (waits for a running sync) |
| `check`                                                              | check source and required fields         |

- **Switch off:** `docker compose down`, after that no data flows. The connector can also be blocked in Norto.
- **Enroll again:** create a new code in Norto, put it in `.env`, `docker compose up -d`.
- **Logs:** JSON on stdout (`docker compose logs`), never row data, never credentials.
- **Sources:** `sqlserver` (Dynamics AX/NAV/BC, Sage, ...) and `postgres` (Odoo, custom systems). MySQL, Oracle, HANA
  and CSV will follow.

## Try it without your own ERP

`test/compose.yml` starts a sample ERP (Postgres), the connector (published image) and a fake Norto server that shows
everything decrypted. All three share a network without internet.

```bash
cd test && docker compose up -d --build
docker compose logs -f norto                      # what arrives at Norto, decrypted
docker compose logs erp | grep norto_read         # what the connector queries in the database
docker compose exec erp psql -U postgres erp      # change data, e.g. UPDATE lieferanten SET name = 'New' WHERE nr = '70012';
docker compose exec connector /norto-connector once   # sync now instead of waiting for the schedule
docker compose down -v                            # remove everything
```

The tables also contain IBAN, revenue and purchase prices. They never show up in a batch, because the login
`norto_read` may only read the three views.

## Development

```bash
go test ./...                          # needs Docker for the database tests (-short skips them)
go run ./cmd/norto-fake                # fake Norto server locally, prints an enrollment code
```

Release: push tag `v1.2.3`; GitHub Actions tests, builds for amd64 and arm64, signs and publishes.
