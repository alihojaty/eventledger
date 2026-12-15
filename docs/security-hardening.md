# Security Hardening: Critical Audit Fixes (C1–C5)

This document explains how to operate the fixes for the five critical audit findings. It covers secrets, dashboard login, NATS authentication and the ledger migrations.

## Secrets (C2)

`make secrets` creates every credential in `.secrets/` with 256 bits of randomness. Each file is mode `600` and the directory is mode `700`. `make deploy` runs it first and turns each file into the Docker secret `deposit_<name>`.

| File in `.secrets/` | Used by |
| --- | --- |
| `api_key` | Gateway (`X-API-Key`), dashboard proxy, loadgen |
| `postgres_password` | Postgres superuser, depositor, dashboard, postgres-exporter |
| `dashboard_admin_token` | Dashboard `POST /api/login` |
| `nats_publisher_password` / `nats_depositor_password` / `nats_dashboard_password` | Per-service NATS users |

The API key and Postgres password that used to be hardcoded in the `Makefile` are public: they remain in git history. `make secrets` refuses to continue while any secret file still holds one of them.

To rotate everything:

```bash
make undeploy
make rotate-secrets
```

An existing Postgres data volume keeps its old superuser password. After rotating, either run `ALTER USER postgres PASSWORD '...'` with the new value or remove the volume, which deletes all data.

Rotating does not remove the old values from git history. Purging them requires rewriting history (for example with `git filter-repo`) and force-pushing every remote. Do that only after rotation, as a deliberate decision.

## Dashboard login (C1)

- Loading the page (`GET /`) no longer grants a session.
- Mutating endpoints accept one of:
  - a session from `POST /api/login` with body `{"token": "<dashboard_admin_token>"}`;
  - the `X-API-Key` header.
- Sessions are random per login, `HttpOnly`, `SameSite=Strict`, and expire after 8 hours.
- Set `DASHBOARD_COOKIE_SECURE=true` when the dashboard is served over HTTPS.
- `POST /api/logout` revokes the session.
- Without `DASHBOARD_ADMIN_TOKEN(_FILE)`, login is disabled (fail closed). The dashboard refuses to start with a token shorter than 16 characters.
- A DLQ replay must reference an existing DLQ message (`dlq_sequence`).

`GET /api/stats` remains unauthenticated. This is audit finding M7 and is not covered here.

## NATS authentication and the simulated generator (C3)

- The Swarm stack's NATS server (`deploy/nats/nats-server.conf`) requires a username and password for every client. Each service gets only the subjects it needs.
- No user may publish or subscribe to `control.publisher`.
- Services read `NATS_USER` together with `NATS_PASSWORD_FILE` or `NATS_PASSWORD`. Setting only one of the two is a startup error.
- The overlay network is not attachable, and its traffic between Swarm nodes is IPsec-encrypted.
  - Docker does not change the options of an existing network. Run `make undeploy` before the first deploy with this version.
  - `make metrics-check` now runs inside the Prometheus task.
- The random deposit generator credits real balances. It exists only when `ALLOW_SIMULATED_DEPOSITS=true` (default `false`, and `false` in `stack.yml`). Only the local `docker-compose.yml` enables it.
- In dev Compose, Postgres, NATS and the dashboard bind to `127.0.0.1` only. Dev NATS still accepts anonymous clients.

## Ledger migrations (C4, C5)

- **`000002`** backfills deposits written by the legacy synchronous depositor as `is_settled = TRUE`, because those deposits were already credited. It also drops the column default.
  - A legacy writer still running during a rolling upgrade now fails with `NOT NULL` and NAKs. Its message is then redelivered to an upgraded replica instead of being credited twice.
- **`000003`** widens `balances.balance` and `ledger_settled_summary.settled_amount` to `NUMERIC(78, 18)`. Large deposits can no longer overflow a wallet and halt settlement for everyone.
  - The change is catalog-only, with no table rewrite.
  - It also drops the `is_settled` default on databases that already applied the original `000002`.
- A database that already ran the original `000002` on top of legacy data may already be double-credited. Check it against the source of truth:

```sql
WITH expected AS (
  SELECT user_id, currency, SUM(amount) AS amount
  FROM deposits WHERE is_settled GROUP BY user_id, currency
)
SELECT COALESCE(e.user_id, b.user_id) AS user_id, COALESCE(e.currency, b.currency) AS currency,
       COALESCE(e.amount, 0) AS expected, COALESCE(b.balance, 0) AS actual
FROM expected e FULL JOIN balances b USING (user_id, currency)
WHERE COALESCE(e.amount, 0) IS DISTINCT FROM COALESCE(b.balance, 0);
```
