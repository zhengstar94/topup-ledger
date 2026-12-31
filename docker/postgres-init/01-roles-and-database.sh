#!/bin/sh
# Creates the three database accounts and the application database on first start of the container.
#   ledger_migrator: owns the database and every business table, used only by Flyway.
#   ledger_app:      transaction runtime account, owns nothing; its table privileges are granted by the migrations.
#   ledger_recon_app: reconciliation runtime account, owns nothing; read-only on the ledger tables, the only
#                    runtime role allowed to write reconciliation and case tables (granted by the migrations).
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE ROLE ${LEDGER_DB_MIGRATOR_USER} LOGIN PASSWORD '${LEDGER_DB_MIGRATOR_PASSWORD}';
CREATE ROLE ${LEDGER_DB_APP_USER} LOGIN PASSWORD '${LEDGER_DB_APP_PASSWORD}';
CREATE ROLE ${LEDGER_DB_RECON_USER} LOGIN PASSWORD '${LEDGER_DB_RECON_PASSWORD}';
CREATE DATABASE topup_ledger OWNER ${LEDGER_DB_MIGRATOR_USER};
REVOKE ALL ON DATABASE topup_ledger FROM PUBLIC;
GRANT CONNECT ON DATABASE topup_ledger TO ${LEDGER_DB_APP_USER};
GRANT CONNECT ON DATABASE topup_ledger TO ${LEDGER_DB_RECON_USER};
SQL
