#!/bin/sh
# Periodic logical backups of the ledger database (audit finding H7).
#
# Runs in the postgres-backup service of deploy/stack.yml as the read-only role deposit_backup
# over verify-full TLS. Every dump is written to a .partial file, validated with
# `pg_restore --list` and only then renamed, so a listed .dump is always restorable. The
# timestamp of the last good backup is kept in LAST_SUCCESS (used by the healthcheck).
#
# These dumps live on the same host as the database. Copy them off-host (object storage,
# another data center) and test a restore regularly; see docs/security-hardening.md.
set -u

BACKUP_DIR="${BACKUP_DIR:-/var/lib/postgresql/backups}"
INTERVAL="${BACKUP_INTERVAL_SECONDS:-21600}"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-7}"

mkdir -p "$BACKUP_DIR"
PGPASSWORD="$(tr -d '\r\n' < "${PGPASSWORD_FILE:-/run/secrets/pg_backup_password}")"
export PGPASSWORD

while :; do
	ts="$(date -u +%Y%m%dT%H%M%SZ)"
	tmp="$BACKUP_DIR/deposits_db-$ts.dump.partial"
	final="$BACKUP_DIR/deposits_db-$ts.dump"

	if pg_dump --format=custom --no-owner --file="$tmp" && pg_restore --list "$tmp" >/dev/null; then
		mv "$tmp" "$final"
		date -u +%s > "$BACKUP_DIR/LAST_SUCCESS"
		echo "$(date -u +%FT%TZ) backup ok: $final ($(du -h "$final" | cut -f1))"
	else
		echo "$(date -u +%FT%TZ) backup FAILED" >&2
		rm -f "$tmp"
	fi

	# Retention: keep the last RETENTION_DAYS days of dumps.
	find "$BACKUP_DIR" -name 'deposits_db-*.dump' -mtime "+$RETENTION_DAYS" -exec rm -f {} +

	[ "${BACKUP_ONCE:-false}" = "true" ] && exit 0
	sleep "$INTERVAL"
done
