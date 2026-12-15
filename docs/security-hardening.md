# Security and Reliability Hardening (Audit Findings: Critical, High and Medium)

This document explains how to operate the fixes for the critical (C) and high-severity (H) audit findings.

## First deploy with this version

```bash
make undeploy
make rotate-secrets
make images
make deploy
```

1. **`make undeploy`**: Docker does not change the options of an existing overlay network, and the network is now encrypted and not attachable.
2. **`make rotate-secrets`**: the old API key and Postgres password are public. This step also creates every new secret and the TLS bundle.
3. **`make images`** and **`make deploy`**: `make deploy` runs `make db-roles`, which creates the least-privilege database roles and hands objects of an existing volume over to `deposit_app`.

An existing Postgres volume keeps its old superuser password. Run `ALTER USER postgres PASSWORD '...'` with the new value (over the socket inside the container), or start from an empty volume.

## Secrets and certificates (C2, H1)

`make secrets` creates each credential in `.secrets/` with 256 bits of randomness (files mode `600`, directory `700`). It refuses to continue while a file still holds one of the previously hardcoded values.

| File in `.secrets/` | Used by |
| --- | --- |
| `api_key` | Gateway `X-API-Key`, dashboard proxy, loadgen |
| `dashboard_admin_token` | Dashboard `POST /api/login` |
| `postgres_password` | Postgres superuser (socket only, never over the network) |
| `pg_app_password`, `pg_dashboard_password`, `pg_exporter_password`, `pg_backup_password` | Database roles (see below) |
| `nats_publisher_password`, `nats_depositor_password`, `nats_dashboard_password` | Per-service NATS users |
| `grafana_admin_password` | Grafana user `admin` |

`make certs` (`go run ./pkg/cmd/certgen`) creates a private CA (ECDSA P-256) in `.secrets/tls/` with these leaf certificates:

| Leaf certificate | Use |
| --- | --- |
| `publisher` | gRPC server (serverAuth only) |
| `gateway-client` | gRPC client (clientAuth only) |
| `gateway-https` | Public HTTPS |
| `postgres` | Database server |

- `ca.key` never becomes a Docker secret.
- Set `GATEWAY_TLS_HOSTS=deposits.example.com` to add public names to the gateway certificate, or put a certificate from a public CA into the gateway secrets.
- Leaf certificates are valid for 2 years and the CA for 5 years. `make rotate-secrets` regenerates everything.

There is no longer any built-in or seed-derived CA. Earlier versions derived the CA key from a seed in this repository.

The old API key and password remain in git history. Purging them requires rewriting history (for example with `git filter-repo`) and force-pushing every remote. Do that only after rotation, as a deliberate decision.

## Public endpoints (C1, H2, H10)

| Port | Service | Protection |
| --- | --- | --- |
| 8081 | Gateway | HTTPS only; `X-API-Key`. Rate limit 7500 req/s, burst 3000, per key and replica. Failed authentications per client IP above 10/s (burst 20) get 429; valid keys are never blocked. |
| 8080 | Dashboard | Mutating endpoints need a session from `POST /api/login` (admin token) or `X-API-Key`. Sessions are `HttpOnly`, `SameSite=Strict` and last 8 hours. `GET /api/stats` is still unauthenticated (finding M7). |
| 3030 | Grafana | Login required (`admin` / `grafana_admin_password`). No anonymous access and no sign-up. |

- Prometheus and Alertmanager are no longer published; use Grafana. The lifecycle API (`/-/quit`, `/-/reload`) is disabled.
- `GATEWAY_TRUSTED_PROXIES` (IPs/CIDRs) must list any reverse proxy whose `X-Forwarded-For` should be trusted. By default none is trusted.
- Behind the Swarm ingress mesh every client appears with the ingress IP, so the per-IP failure throttle is effectively global. That is safe: valid keys still pass.
- Set `DASHBOARD_COOKIE_SECURE=true` once the dashboard is served over HTTPS.

## Internal transport (C3, H1, H6)

- **Gateway → publisher:** gRPC over mTLS 1.3. The publisher only accepts client certificates issued by the private CA.
- **NATS** (`deploy/nats/nats-server.conf`): every client authenticates, and each user may only use its own subjects. No user may touch `control.publisher`. The random deposit generator exists only with `ALLOW_SIMULATED_DEPOSITS=true` (local compose only).
- **Postgres:** TCP connections must use TLS (`pg_hba.conf` has only `hostssl` lines), and clients use `sslmode=verify-full` against the private CA.
- **Overlay network:** not attachable; traffic between Swarm nodes is IPsec-encrypted.

## Database roles (H6)

| Role | Rights |
| --- | --- |
| `deposit_app` | Owns the schema and runs migrations; used by the depositor. No superuser, create-database or create-role rights. |
| `deposit_dashboard` | Read-only. May call `settle_pending_deposits()`, which is `SECURITY DEFINER`. |
| `deposit_exporter` | `pg_monitor` plus `SELECT`; used by postgres-exporter. |
| `deposit_backup` | `pg_read_all_data`; used by postgres-backup. |

`deploy/postgres/10-init-roles.sh` runs automatically on a new volume and through `make db-roles` on existing ones. It is idempotent.

Service containers run as uid/gid 10001, and every stack service has CPU and memory limits. Tune them to your hardware before load tests.

## Idempotency (H3)

- **At the edge:** the publisher binds every `Idempotency-Key` to the fingerprint of its first payload in the NATS KV bucket `DEPOSIT_IDEMPOTENCY`. The bucket is shared by all replicas and survives restarts; `IDEMPOTENCY_KEY_TTL` defaults to 24h.
  - Reusing a key with a different payload returns **409** from any replica.
  - If the store is unavailable, requests fail closed (503/504).
- **In the ledger:** the depositor compares every duplicate `event_id` with the stored row. A different user, currency or amount is never credited and never acked as a plain duplicate. It goes to the DLQ as `IDEMPOTENCY_CONFLICT` and raises the `IdempotencyConflicts` alert.
  - This also catches reuse after the KV TTL and messages published around the gateway.

## Reconciliation and alerting (H4, H5)

The depositor recomputes every wallet from `SUM(deposits.amount) WHERE is_settled` each `RECONCILIATION_INTERVAL` (default 1m; one run cluster-wide). It compares the result with `balances` and `ledger_settled_summary` and stores it in `ledger_reconciliation_runs`. The dashboard, Grafana and the alerts all read this table.

```sql
SELECT checked_at, discrepancy_count, summary_drift_count, discrepancies
FROM ledger_reconciliation_runs ORDER BY id DESC LIMIT 5;
```

Alert rules are in `deploy/prometheus/rules/alert_rules.yml`; `make rules-check` validates them and runs their tests. Critical alerts:

- `LedgerDiscrepancy`
- `LedgerReconciliationStale` / `LedgerReconciliationMissing`
- `SettlementStalled`
- `GatewayHighErrorRate`
- `NoReadyPublisher`
- `DepositorDisconnectedFromNATS`

Alertmanager has no notification integration configured, because destinations are organization-specific. Add a webhook, Slack, PagerDuty or email receiver in `deploy/alertmanager/alertmanager.yml`, keeping credentials in Docker secrets.

## Durability (H7)

- **Streams:** retention is bounded by age (`DEPOSITS` 7 days, `DEPOSITS_DLQ` 30 days).
  - Total disk use is capped by JetStream's store limit; when it is reached, publishes fail instead of unconsumed deposits being deleted.
  - Byte caps (`MaxBytes`) are deliberately not used: JetStream reserves them up front and refuses to create the stream if free disk is smaller.
- **Backups:** `postgres-backup` runs `deploy/postgres/backup.sh` every 6 hours.
  - It runs as `deposit_backup` over `verify-full` TLS.
  - Each dump is checked with `pg_restore --list` before it is kept; retention is 7 days.
  - The container becomes unhealthy (and restarts) after 12 hours without a good backup.
  - `make backup-now` takes a backup immediately.
  - Restore:
    ```bash
    pg_restore --clean --if-exists --no-owner -d deposits_db <dump>
    ```

Still operator work (not solvable inside a single-node stack):

- Copy dumps off-host.
- Test restores regularly.
- Add WAL archiving / PITR, Postgres replication and a 3-node NATS cluster with stream replicas.

## Tests (H8, H9)

- Integration tests TRUNCATE tables and delete streams. They run only with `EVENTLEDGER_INTEGRATION=1` and an explicit `EVENTLEDGER_TEST_DATABASE_URL` (database name ending in `_test`) and `EVENTLEDGER_TEST_NATS_URL`.
- `make test` provides these against the compose stack's `deposits_test` database.
- CI enforces golangci-lint, govulncheck, the rule tests and the full test suite.
- CI builds all four images after `go work vendor`.

## Ledger migrations (C4, C5)

- **`000002`:** backfills legacy deposits as settled and drops the `is_settled` default. A legacy writer during a rolling upgrade fails instead of double-crediting.
- **`000003`:** widens the balance columns to `NUMERIC(78, 18)`.
- **`000004`:** makes settlement `SECURITY DEFINER`.
- **`000005`:** adds the independent reconciliation.

A database that ran the original `000002` on top of legacy data may already be double-credited. The first reconciliation run reports it as a discrepancy.

## Medium-severity fixes: operational notes

- **Read access needs credentials.** Dashboard `GET /api/stats` (balances, deposits, DLQ payloads) requires an admin session or `X-API-Key`; responses are cached for 1 s. Gateway `GET /stats` requires `X-API-Key`. `chaos.sh` and `verify_phase3.sh` read the key from `.secrets/api_key`.
- **Graceful shutdown:** the depositor drains consumers, then stops intake. Late messages are NAKed for immediate redelivery, and in-flight messages finish before NATS and Postgres close.
- **Poison rows:** a deposit the database rejects permanently (data or constraint error) no longer blocks its batch. It is dead-lettered as `PERSISTENCE_REJECTED`.
- **Transient failures:** retried with exponential backoff (5 s doubling up to 2 min), without data loss.
- **Settlement:** batches shrink automatically after timeouts (100k down to 1k rows) and grow back once the backlog is drained.
- **Health checks:** the depositor container healthcheck (`/healthz` on the metrics port) fails only when the settlement loop is stuck, never because of a NATS or Postgres outage. A publisher that received SIGTERM can no longer be marked ready again by a concurrent NATS status update.
- **Logs:** per-request and per-message success lines are `debug` and carry IDs only (no amounts or user IDs). Set `LOG_LEVEL=debug` temporarily for request tracing.
- **Dashboard UI:**
  - Third-party scripts are version-pinned with Subresource Integrity (the Tailwind Play CDN is version-pinned only), and the page sends a Content-Security-Policy.
  - "Recent deposits" are ordered by `processed_at`, using the BRIN index from migration `000006`.
- **Images:** pinned by digest where known (postgres, nats, prometheus, grafana, golang, alpine, registry). Record digests for nats-exporter, postgres-exporter and alertmanager when you pull them. The GitHub release job scans every image with Trivy before pushing.
- **Infrastructure chaos:** `CHAOS_INFRA=1 ./scripts/chaos.sh` also restarts NATS and Postgres under load. `verify_phase3.sh` now fails when settlement stalls, instead of running settlement itself.
