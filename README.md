
# SBA 7(a) loan charge-offs · ETL pipeline (Group 4)

ETL Group Project · Extraction, Transformation and Loading (P380) · CUNEF Universidad · Prof. Sara Ventas

**Group 4:** Jorge Carro · Ignacio de Churruca · Martín Monasterio · Pablo Montero

**Repository:** https://github.com/PabloMonteroRuiz/sba-etl-group4

Medallion pipeline (Bronze → Silver → Gold) on Databricks with Delta tables. It answers two business questions:
1. How do the charge-off rate and the charged-off amount vary by industry sector and loan type?
2. Is state unemployment at approval related to charge-off, and do loans approved in 2005–2008 behave differently from other cohorts?

Part 1 (this submission) covers Bronze, Silver and quality rules. Gold is delivered in Part 2.

## Pipeline

```mermaid
flowchart LR
  subgraph RAW["Volume raw · original files, unchanged"]
    direction TB
    S1["SBAnational.csv<br/>SBA 7(a) loans (Kaggle)"]
    S2["bls/industry-titles.csv<br/>BLS NAICS titles"]
    S3["fred/ · 51 files {ST}UR.csv<br/>FRED state unemployment"]
  end
  subgraph BRONZE["Bronze · all STRING + provenance columns"]
    direction TB
    B1[("loans_bronze<br/>899,164 rows")]
    B2[("naics_bronze<br/>2,678 rows")]
    B3[("unemployment_bronze<br/>31,110 rows")]
  end
  subgraph SILVER["Silver · typed, standardised, flagged"]
    direction TB
    T1[("loans_silver_staged<br/>899,164 rows")]
    T2[("naics_silver")]
    T3[("unemployment_silver")]
  end
  Q(["07_quality<br/>17 quality rules<br/>4 table checks"])
  subgraph FINAL["Silver · after quality rules"]
    direction TB
    L1[("loans_silver<br/>accepted loans")]
    L2[("loans_silver_quarantine<br/>blocked loans")]
    L3[("loans_silver_exceptions<br/>one row per warning")]
  end
  LOG[("ingestion_log<br/>one row per file per run")]
  GOLD["Gold · star schema<br/>(Part 2)"]
  S1 -->|01_bronze_loans| B1
  S2 -->|02_bronze_naics| B2
  S3 -->|03_bronze_unemployment| B3
  B1 -->|04_silver_loans| T1
  B2 -->|05_silver_naics| T2
  B3 -->|06_silver_unemployment| T3
  T1 --> Q
  T2 -.->|R-10 sector| Q
  T3 -.->|R-11 state + month| Q
  Q --> L1
  Q --> L2
  Q --> L3
  FINAL -.-> GOLD
  BRONZE -.->|committed / failed| LOG
```

## 1. Source manifest

| Source | File(s) in the volume | Link | Accessed | Usage terms | Rows | Grain |
|---|---|---|---|---|---|---|
| SBA 7(a) loans | `SBAnational.csv` | https://www.kaggle.com/datasets/mirbektoktogaraev/should-this-loan-be-approved-or-denied | 2026-11-24 | SBA data: U.S. Government Work (public domain); Kaggle copy: CC BY-SA 4.0 | 899,164 | One loan (`LoanNr_ChkDgt`) |
| NAICS industry titles (BLS) | `bls/industry-titles.csv` | https://www.bls.gov/cew/classifications/industry/industry-titles.csv | 2026-11-24 | U.S. Government Work (public domain) | 2,678 | One industry code |
| State unemployment rate (FRED / BLS LAUS) | `fred/{ST}UR.csv`, 51 files (50 states + DC) | https://fred.stlouisfed.org/graph/fredgraph.csv?id={ST}UR | 2026-11-24 | BLS data: U.S. Government Work (public domain) | 31,110 (610 months × 51) | One state and month |

The SHA-256 checksum of every file is stored in the `SOURCES` manifest in `00_config`. Each Bronze notebook checks it before reading, so a different file version is never loaded by mistake.

## 2. Requirements and permissions

- **Platform:** Databricks (developed on Free Edition, serverless compute) with Unity Catalog. Libraries: PySpark and the Python standard library (`hashlib`, `uuid`, `datetime`), all included in the runtime. Nothing to install.
- **Permissions:** `USE CATALOG` on the catalog, and on the schema `USE SCHEMA`, `CREATE TABLE`, `CREATE VOLUME`, `READ VOLUME` and `WRITE VOLUME`. If the schema does not exist, `CREATE SCHEMA` on the catalog is also needed. `00_config` creates the schema and volume if missing and, when run by the schema owner, grants `ALL PRIVILEGES` on the schema to `account users`. Other users get a message saying that permissions are managed by the owner.

## 3. Setup

1. In Databricks, create a Git folder from this repository (**Workspace → Create → Git folder**).
2. Run `00_config` once. It creates the schema `workspace.sba_etl` and the volume `raw`.
3. Upload the original files, unchanged, to the volume (**Catalog → workspace → sba_etl → raw → Upload**):
   ```
   /Volumes/workspace/sba_etl/raw/SBAnational.csv
   /Volumes/workspace/sba_etl/raw/bls/industry-titles.csv
   /Volumes/workspace/sba_etl/raw/fred/AKUR.csv … WYUR.csv   (51 files)
   ```

### What to configure
Everything is set in `00_config`. No other notebook contains paths or table names.

| Setting | Where | Default |
|---|---|---|
| Catalog, schema, volume | Widgets `catalog`, `schema`, `volume` | `workspace`, `sba_etl`, `raw` |
| File paths, checksums, expected rows | `SOURCES` manifest | see section 1 |
| Table names | Dictionary `T`, built as `<source>_<layer>` | e.g. `T["loans_bronze"]` → `workspace.sba_etl.loans_bronze` |

## 4. Execution order

Every notebook starts with `%run ./00_config`, so it does not need to be run separately after setup.

| Step | Notebook | Reads | Writes | Owner |
|---|---|---|---|---|
| 1 | `01_bronze_loans` | `SBAnational.csv` | `loans_bronze` | Pablo |
| 1 | `02_bronze_naics` | `bls/industry-titles.csv` | `naics_bronze` | Ignacio |
| 1 | `03_bronze_unemployment` | `fred/*.csv` | `unemployment_bronze` | Jorge |
| 2 | `04_silver_loans` | `loans_bronze` | `loans_silver_staged` | Pablo |
| 3 | `05_silver_naics` | `naics_bronze` (+ `loans_silver_staged` for the coverage check) | `naics_silver_staged`, `naics_silver` | Ignacio |
| 3 | `06_silver_unemployment` | `unemployment_bronze` (+ `loans_silver_staged` for the coverage check) | `unemployment_silver` | Jorge |
| 4 | `07_quality` | the three Silver tables | `loans_silver`, `loans_silver_quarantine`, `loans_silver_exceptions` | Martín |

Notebooks with the same step number are independent and can run in any order. `04_silver_loans` runs before `05` and `06` because both read `loans_silver_staged` to check how many loans match their table. `07_quality` runs last.

## 5. Repeating the run safely

- **Same files, same result.** Bronze and Silver tables are overwritten in a single Delta transaction. A rerun gives the same rows without duplicates, with a new run ID, new rows in `ingestion_log` and a new table version. Earlier versions remain available (`DESCRIBE HISTORY`).
- **Nothing is written on failure.** If a checksum does not match, or the lines in the file, the parsed rows and the expected rows differ, the notebook stops before writing. The previous table stays intact and the run is logged as `failed` in `ingestion_log`.
- **Silver checks its input.** Each Silver notebook runs only if its Bronze table comes from a single run logged as `committed`. Otherwise, rerun the Bronze notebook first.
- **Quality reruns from Silver.** `07_quality` always starts from `loans_silver_staged`, so it can be rerun without losing or duplicating loans.
- **New source files.** Put the new files in the volume and update their checksums and expected rows in the `SOURCES` manifest before running. The loading strategy for new data is described in the report.

## 6. Contribution record

| Member | Notebooks | Documentation | Reviews |
|---|---|---|---|
| Jorge Carro | `03_bronze_unemployment`, `06_silver_unemployment` | FRED sections of the report; period comparison | Reviewed PRs #10, #12 |
| Ignacio de Churruca | `02_bronze_naics`, `05_silver_naics` | Context, sources and initial assessment; data dictionary | |
| Martín Monasterio | `07_quality` | Quality rule catalogue; decisions D-1 and D-2; Preparation and quality decisions (report) | Reviewed PRs #1, #3–#7, #9, #11 |
| Pablo Montero | `00_config`, `01_bronze_loans`, `04_silver_loans` | ETL design and loading strategy; README | Reviewed PR #13 |

The full history of commits and pull requests is on GitHub.
