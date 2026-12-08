#!/usr/bin/env bash
# Export sample.bak tables + transaction_csv/excel as text CSVs for dq_seed_scratch.py (fallback when the
# shared bronze schema is not populated). Usage: extract_seed_csvs.sh <out_dir>
set -euo pipefail
OUT=${1:?out dir}; REPO=$(cd "$(dirname "$0")/../../.." && pwd); C=kestrel-dq-seed-$$
# Password travels via inherited env vars (`-e NAME`), never on a command line.
export MSSQL_SA_PASSWORD=${MSSQL_SA_PASSWORD:-Kestrel_Seed_$RANDOM$RANDOM!}; export SQLCMDPASSWORD=$MSSQL_SA_PASSWORD
mkdir -p "$OUT"
docker create --name "$C" -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD \
  -v "$REPO/data_sources:/data:ro" mcr.microsoft.com/mssql/server:2022-latest >/dev/null
trap 'docker rm -f "$C" >/dev/null 2>&1 || true' EXIT
docker start "$C" >/dev/null
SQL="docker exec -e SQLCMDPASSWORD $C /opt/mssql-tools18/bin/sqlcmd -b -C -S localhost -U sa -W"
for i in $(seq 60); do $SQL -Q "SELECT 1" >/dev/null 2>&1 && break; sleep 3; done
$SQL -Q "SELECT 1" >/dev/null || { docker logs --tail 20 "$C" >&2; exit 1; }
$SQL -Q "RESTORE DATABASE sample FROM DISK='/data/sample.bak' WITH MOVE 'sample' TO '/var/opt/mssql/data/sample.mdf', MOVE 'sample_log' TO '/var/opt/mssql/data/sample_log.ldf'" >/dev/null
for t in customer city state account branch transaction_db; do
  $SQL -d sample -h-1 -Q "SET NOCOUNT ON; SELECT STRING_AGG(name, ',') WITHIN GROUP (ORDER BY column_id) FROM sys.columns WHERE object_id=OBJECT_ID('$t')" > "$OUT/$t.csv"
  $SQL -d sample -h-1 -s, -Q "SET NOCOUNT ON; SELECT * FROM $t" >> "$OUT/$t.csv"
done
cp "$REPO/data_sources/transaction_csv.csv" "$OUT/transaction_csv.csv"
python3 -c "import pandas as pd,sys; pd.read_excel(sys.argv[1], dtype=str).to_csv(sys.argv[2], index=False)" \
  "$REPO/data_sources/transaction_excel.xlsx" "$OUT/transaction_excel.csv"
