#!/bin/sh
# Least-privilege database roles for the deposit ledger (audit finding H6).
#
# Runs automatically on the first start of an empty data volume (/docker-entrypoint-initdb.d)
# and on existing volumes via `make db-roles` (also invoked by `make deploy`). It is idempotent:
# roles are created if missing, passwords are (re)set from the Docker secrets, and objects that
# are still owned by the superuser are handed over to deposit_app.
#
#   deposit_app        owns the schema, runs migrations and the depositor (no superuser rights)
#   deposit_dashboard  read-only, may call the SECURITY DEFINER settlement function
#   deposit_exporter   read-only + pg_monitor for postgres-exporter
#   deposit_backup     pg_read_all_data for logical backups
set -eu

DB="${POSTGRES_DB:-deposits_db}"
SECRETS_DIR="${SECRETS_DIR:-/run/secrets}"

read_secret() {
	tr -d '\r\n' < "$SECRETS_DIR/$1"
}

psql -v ON_ERROR_STOP=1 --no-psqlrc --quiet \
	--username "${POSTGRES_USER:-postgres}" --dbname "$DB" \
	-v db="$DB" \
	-v app_pw="$(read_secret pg_app_password)" \
	-v dashboard_pw="$(read_secret pg_dashboard_password)" \
	-v exporter_pw="$(read_secret pg_exporter_password)" \
	-v backup_pw="$(read_secret pg_backup_password)" <<'SQL'
SET client_min_messages = warning;

SELECT format('CREATE ROLE %I', r)
FROM unnest(ARRAY['deposit_app', 'deposit_dashboard', 'deposit_exporter', 'deposit_backup']) AS r
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) \gexec

SELECT format('ALTER ROLE deposit_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L', :'app_pw') \gexec
SELECT format('ALTER ROLE deposit_dashboard LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L', :'dashboard_pw') \gexec
SELECT format('ALTER ROLE deposit_exporter LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L', :'exporter_pw') \gexec
SELECT format('ALTER ROLE deposit_backup LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L', :'backup_pw') \gexec

GRANT pg_monitor TO deposit_exporter;
GRANT pg_read_all_data TO deposit_backup;

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'db') \gexec
SELECT format('GRANT CONNECT, TEMPORARY ON DATABASE %I TO deposit_app', :'db') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO deposit_dashboard, deposit_exporter, deposit_backup', :'db') \gexec

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO deposit_app;
GRANT USAGE ON SCHEMA public TO deposit_dashboard, deposit_exporter, deposit_backup;

-- Volumes created before these roles existed have every object owned by the superuser.
DO $$
DECLARE
	r record;
BEGIN
	FOR r IN
		SELECT c.relname, c.relkind
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		  AND c.relkind IN ('r', 'p', 'v', 'm', 'S')
		  AND pg_get_userbyid(c.relowner) <> 'deposit_app'
		  -- sequences owned by a table column move together with their table
		  AND NOT (c.relkind = 'S' AND EXISTS (
		      SELECT 1 FROM pg_depend d WHERE d.objid = c.oid AND d.deptype IN ('a', 'i')))
	LOOP
		EXECUTE format('ALTER %s public.%I OWNER TO deposit_app',
			CASE r.relkind WHEN 'S' THEN 'SEQUENCE' WHEN 'v' THEN 'VIEW'
			               WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END,
			r.relname);
	END LOOP;

	FOR r IN
		SELECT p.oid::regprocedure AS sig
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = 'public'
		  AND pg_get_userbyid(p.proowner) <> 'deposit_app'
	LOOP
		EXECUTE format('ALTER FUNCTION %s OWNER TO deposit_app', r.sig);
	END LOOP;
END
$$;

-- Read-only access for current and future tables created by deposit_app.
GRANT SELECT ON ALL TABLES IN SCHEMA public TO deposit_dashboard, deposit_exporter;
ALTER DEFAULT PRIVILEGES FOR ROLE deposit_app IN SCHEMA public
	GRANT SELECT ON TABLES TO deposit_dashboard, deposit_exporter;

-- Functions are not executable by PUBLIC; only the settlement function is granted explicitly.
ALTER DEFAULT PRIVILEGES FOR ROLE deposit_app IN SCHEMA public
	REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;

DO $$
BEGIN
	IF to_regprocedure('public.settle_pending_deposits(integer)') IS NOT NULL THEN
		REVOKE ALL ON FUNCTION public.settle_pending_deposits(integer) FROM PUBLIC;
		GRANT EXECUTE ON FUNCTION public.settle_pending_deposits(integer) TO deposit_dashboard;
	END IF;
END
$$;
SQL

echo "==> Least-privilege roles are configured for database $DB"
