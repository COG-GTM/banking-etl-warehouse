# Kestrel Bank — sp_BalancePerCustomer parity (SQL Server 2022 vs Databricks port)

- SQL Server: `SQL Server 2022 16.0.4315.2`, collation `SQL_Latin1_General_CP1_CI_AS`
- Port: `databricks/src/kestrel_etl/procs/balance_per_customer.py` at `b4908a2`
- Collation rank table matches SQL Server: **True**
- NVARCHAR -> VARCHAR best-fit table matches SQL Server: **True**
- LIKE / `=` fuzz: **5000 cases, 0 mismatches** (seed 4030; SQL Server true counts {'like_wrapped': 2456, 'like_bare': 375, 'equals': 262})

## Dataset `edge` — 54/54 parameters identical, report identical

Gold rows: {'DimBranch': 1, 'DimCustomer': 22, 'DimAccount': 28, 'FactTransaction': 16}

| @customer_name | SQL Server rows | Databricks rows | match |
|---|---|---|---|
| `Kestrel␠Tester` | 5 | 5 | yes |
| `kestrel␠tester` | 5 | 5 | yes |
| `KESTREL` | 18 | 18 | yes |
| `TESTER` | 9 | 9 | yes |
| `Tester␠` | 1 | 1 | yes |
| `tester␠␠` | 0 | 0 | yes |
| `Kestrel_Tester` | 7 | 7 | yes |
| `Kestrel[_]Tester` | 1 | 1 | yes |
| `Kestrel[%]Tester` | 1 | 1 | yes |
| `Kestrel%Tester` | 8 | 8 | yes |
| `Kestrel[1]` | 0 | 0 | yes |
| `[[]1]` | 1 | 1 | yes |
| `K[e-f]strel␠T` | 6 | 6 | yes |
| `K[e-e]strel␠T` | 5 | 5 | yes |
| `K[^e]strel` | 1 | 1 | yes |
| `K[f-a]strel` | 0 | 0 | yes |
| `Kestrel[` | 0 | 0 | yes |
| `[]` | 0 | 0 | yes |
| `[^]` | 21 | 21 | yes |
| `æsir` | 1 | 1 | yes |
| `ÆSIR` | 1 | 1 | yes |
| `\Ops` | 1 | 1 | yes |
| `o'k` | 1 | 1 | yes |
| `␠Kestrel␠Lead` | 1 | 1 | yes |
| `Kestrel␠Lead` | 1 | 1 | yes |
| `Wren` | 2 | 2 | yes |
| `WREN␠HOLLOWAY` | 2 | 2 | yes |
| `wren␠holloway␠` | 0 | 0 | yes |
| `ÿves` | 1 | 1 | yes |
| `Ÿves` | 1 | 1 | yes |
| `Kestrel-Ops` | 1 | 1 | yes |
| `[-]Ops` | 1 | 1 | yes |
| `[a-]Ops` | 1 | 1 | yes |
| `Kestrel^` | 1 | 1 | yes |
| `[^^]Ops` | 4 | 4 | yes |
| `_` | 21 | 21 | yes |
| `%` | 21 | 21 | yes |
| `` | 21 | 21 | yes |
| NULL | 0 | 0 | yes |
| `Wren%%%%%%%%…` (104 chars) | 2 | 2 | yes |
| `Wren%%%%%%%%…` (103 chars) | 0 | 0 | yes |
| `Kestrel     …` (108 chars) | 0 | 0 | yes |
| `zzz` | 0 | 0 | yes |
| `estrel␠T` | 5 | 5 | yes |
| `Kestrel␠Tester␠␠` | 0 | 0 | yes |
| `Kestrel
` | 1 | 1 | yes |
| `Kestrel\n` | 1 | 1 | yes |
| `Kestrel_Pipe` | 1 | 1 | yes |
| `\|Ops` | 2 | 2 | yes |
| `Ｋestrel␠Tester` | 5 | 5 | yes |
| `Kestrel😀` | 0 | 0 | yes |
| `Ŀestrel` | 0 | 0 | yes |
| `Ⓚestrel` | 0 | 0 | yes |
| `[Ｋ]estrel` | 18 | 18 | yes |

`rpt_balance_per_customer`: 16 `SELECT DISTINCT CustomerName` values (15 with rows), SQL Server 33 rows / Databricks 33 rows, checksum `9f8a0bc9323f7b01…` vs `9f8a0bc9323f7b01…`

## Dataset `oracle` — 24/24 parameters identical, report identical

Gold rows: {'DimBranch': 5, 'DimCustomer': 20, 'DimAccount': 21, 'FactTransaction': 22}

| @customer_name | SQL Server rows | Databricks rows | match |
|---|---|---|---|
| `Shelly` | 2 | 2 | yes |
| `shelly` | 2 | 2 | yes |
| `SHELLY␠JUWITA` | 2 | 2 | yes |
| `juwita` | 2 | 2 | yes |
| `Malik` | 2 | 2 | yes |
| `MALIKA` | 2 | 2 | yes |
| `malika␠c` | 1 | 1 | yes |
| `a` | 18 | 18 | yes |
| `A` | 18 | 18 | yes |
| `rio␠` | 2 | 2 | yes |
| `Rio␠W` | 1 | 1 | yes |
| `wijaya␠` | 0 | 0 | yes |
| `an` | 7 | 7 | yes |
| `[A-C]%` | 18 | 18 | yes |
| `_i_` | 17 | 17 | yes |
| `[^a-z]` | 18 | 18 | yes |
| `Ratna␠Sariasih` | 1 | 1 | yes |
| `ratna␠␠sariasih` | 0 | 0 | yes |
| `` | 18 | 18 | yes |
| NULL | 0 | 0 | yes |
| `nobody` | 0 | 0 | yes |
| `ＳＨＥＬＬＹ` | 2 | 2 | yes |
| `Ŝhelly` | 2 | 2 | yes |
| `Bōbi` | 1 | 1 | yes |

`rpt_balance_per_customer`: 20 `SELECT DISTINCT CustomerName` values (16 with rows), SQL Server 18 rows / Databricks 18 rows, checksum `70e9af2c2bddeb07…` vs `70e9af2c2bddeb07…`

Proc columns vs recon/oracle/output/sp_BalancePerCustomer.json: `31c881ac411bd31e…` vs `31c881ac411bd31e…`
