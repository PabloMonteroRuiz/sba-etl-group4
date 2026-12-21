# SBA 7(a) loan charge-offs · ETL pipeline (Group 4)

ETL Group Project · Extraction, Transformation and Loading (P380) · CUNEF Universidad · Prof. Sara Ventas

**Group 4:** Jorge Carro · Ignacio de Churruca · Martín Monasterio · Pablo Montero

**Repository:** https://github.com/PabloMonteroRuiz/sba-etl-group4

Medallion pipeline (Bronze → Silver → Gold) on Databricks with Delta tables. It answers two business questions:
1. How do the charge-off rate and the charged-off amount vary by industry sector and loan type?
2. Is state unemployment at approval related to charge-off, and do loans approved in 2005–2008 behave differently from other cohorts?

**Part 2 (this submission)** adds the Gold layer (star schema and answer tables), its independent validation, the `gold_pipeline` job and a demonstration of incremental loading with `MERGE`. Part 1 (Bronze, Silver and quality rules) is kept as submitted under the tag [`part1-submission`](https://github.com/PabloMonteroRuiz/sba-etl-group4/tree/part1-submission); section 7 lists what changed since then.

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
  subgraph GOLD["Gold · star schema (job gold_pipeline)"]
    direction TB
    D[("dim_sector · dim_loan_type<br/>dim_state · dim_date")]
    F1[("fact_loans<br/>899,164 rows")]
    F2[("fact_unemployment")]
    A1[("gold_q1_chargeoff_by_sector_type")]
    A2[("gold_q2_unemployment_cohort")]
  end
  V(["13_gold_validation<br/>68 independent checks"])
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
  BRONZE -.->|committed / failed| LOG
  L1 -->|08_gold_dims| D
  L1 -->|09_gold_fact_loans| F1
  T3 -->|10_gold_fact_unemployment| F2
  F1 -->|11_gold_answers_q1| A1
  F1 -->|12_gold_answers_q2| A2
  GOLD -.-> V
  FINAL -.->|recalculated from Silver| V
```

## 1. Source manifest

| Source | File(s) in the volume | Link | Accessed | Usage terms | Rows | Grain |
|---|---|---|---|---|---|---|
| SBA 7(a) loans | `SBAnational.csv` | https://www.kaggle.com/datasets/mirbektoktogaraev/should-this-loan-be-approved-or-denied | 2026-11-24 | SBA data: U.S. Government Work (public domain); Kaggle copy: CC BY-SA 4.0 | 899,164 | One loan (`LoanNr_ChkDgt`) |
| NAICS industry titles (BLS) | `bls/industry-titles.csv` | https://www.bls.gov/cew/classifications/industry/industry-titles.csv | 2026-11-24 | U.S. Government Work (public domain) | 2,678 | One industry code |
| State unemployment rate (FRED / BLS LAUS) | `fred/{ST}UR.csv`, 51 files (50 states + DC) | https://fred.stlouisfed.org/graph/fredgraph.csv?id={ST}UR | 2026-11-24 | BLS data: U.S. Government Work (public domain) | 31,110 (610 months × 51) | One state and month |

The SHA-256 checksum of every file is stored in the `SOURCES` manifest in `00_config`. Each Bronze notebook checks it before reading, so a different file version is never loaded by mistake. [`download_log.csv`](download_log.csv) records each downloaded file at download time: source, URL, access date, size in bytes, data rows and SHA-256 (54 files: 51 FRED series, the NAICS titles, `SBAnational.csv` and the Kaggle `archive.zip` it came in, which is listed but never loaded).

## 2. Requirements and permissions

- **Platform:** Databricks (developed on Free Edition, serverless compute) with Unity Catalog. Libraries: PySpark and the Python standard library (`hashlib`, `uuid`, `datetime`), all included in the runtime. Nothing to install.
- **Serverless compute:** the code does not use RDDs (`.rdd`) and divides with `try_divide`, because serverless compute does not support RDDs and stops on division by zero (ANSI mode).
- **Permissions:** `USE CATALOG` on the catalog, and on the schema `USE SCHEMA`, `CREATE TABLE`, `CREATE VOLUME`, `READ VOLUME` and `WRITE VOLUME`. If the schema does not exist, `CREATE SCHEMA` on the catalog is also needed. `00_config` creates the schema and volume if missing and, when run by the schema owner, grants `ALL PRIVILEGES` on the schema to `account users`. Other users get a message saying that permissions are managed by the owner. To overwrite a table created by another member, you need to own it or have `MANAGE` on it. Creating and running the job needs permission to create jobs in the workspace.

## 3. Setup

1. In Databricks, create a Git folder from this repository (**Workspace → Create → Git folder**).
2. Run `00_config` once. It creates the schema `workspace.sba_etl` and the volume `raw`.
3. Upload the original files, unchanged, to the volume (**Catalog → workspace → sba_etl → raw → Upload**):
   ```
   /Volumes/workspace/sba_etl/raw/SBAnational.csv
   /Volumes/workspace/sba_etl/raw/bls/industry-titles.csv
   /Volumes/workspace/sba_etl/raw/fred/AKUR.csv … WYUR.csv   (51 files)
   ```
4. Run Bronze and Silver (steps 1–4 of section 4), then the Gold job (section 5).

### What to configure
Everything is set in `00_config`. No other notebook contains paths or table names.

| Setting | Where | Default |
|---|---|---|
| Catalog, schema, volume | Widgets `catalog`, `schema`, `volume` | `workspace`, `sba_etl`, `raw` |
| File paths, checksums, expected rows | `SOURCES` manifest | see section 1 |
| Table names | Dictionary `T`, built as `<source>_<layer>` | e.g. `T["loans_bronze"]` → `workspace.sba_etl.loans_bronze` |
| Gold table names | `GOLD_TABLES`, added to `T` | e.g. `T["fact_loans"]` → `workspace.sba_etl.fact_loans` |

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
| 5 | `08_gold_dims` | `loans_silver`, `naics_silver`, `unemployment_silver` | `dim_sector` (26 rows), `dim_loan_type` (74), `dim_state` (52), `dim_date` (780) | Ignacio |
| 6 | `09_gold_fact_loans` | `loans_silver`, `unemployment_silver` | `fact_loans` (899,164 rows, one per loan) | Pablo |
| 6 | `10_gold_fact_unemployment` | `unemployment_silver` | `fact_unemployment` (one row per state and month) | Jorge |
| 7 | `11_gold_answers_q1` | `fact_loans`, `dim_sector`, `dim_loan_type` | `gold_q1_chargeoff_by_sector_type` | Ignacio |
| 7 | `12_gold_answers_q2` | `fact_loans`, `dim_date` | `gold_q2_unemployment_cohort` | Jorge |
| 8 | `13_gold_validation` | Silver tables and the 8 Gold tables | nothing (fails if a check fails) | Martín |
| — | `14_incremental_merge` | `fact_loans`, `loans_silver` | `fact_loans_merge_demo`, `fact_loans_change_batch_demo` | Pablo |

Notebooks with the same step number are independent and can run in any order. `04_silver_loans` runs before `05` and `06` because both read `loans_silver_staged` to check how many loans match their table. Steps 5–8 are the Gold job (section 5). `14_incremental_merge` is a demonstration: it is not part of the run, writes only its own demo tables and does not change `fact_loans`.

## 5. Gold job (`gold_pipeline`)

The Gold layer runs as one Databricks job with six notebook tasks. The job has two parameters, `catalog` (`workspace`) and `schema` (`sba_etl`), which Databricks passes to every task (the widgets of `00_config`).

| Task | Notebook | Depends on |
|---|---|---|
| `dims` | `08_gold_dims` | — |
| `fact_loans` | `09_gold_fact_loans` | `dims` |
| `fact_unemployment` | `10_gold_fact_unemployment` | `dims` |
| `answers_q1` | `11_gold_answers_q1` | `fact_loans` |
| `answers_q2` | `12_gold_answers_q2` | `fact_loans` |
| `validation` | `13_gold_validation` | `answers_q1`, `answers_q2`, `fact_unemployment` |

`answers_q1` and `answers_q2` also wait for `dims` through `fact_loans`, so `validation` runs after every other task. `validation` recalculates every Gold figure from Silver, without reading Gold, and compares it with the Gold tables (68 checks). If any check fails, the task fails, so the run ends as failed in the job history. Run Bronze and Silver first: the job reads the Silver tables and does not rebuild them.

## 6. Repeating the run safely

- **Same files, same result.** Bronze, Silver and Gold tables are overwritten in a single Delta transaction. A rerun gives the same rows without duplicates, with a new run ID, new rows in `ingestion_log` (Bronze) and a new table version. Earlier versions remain available (`DESCRIBE HISTORY`).
- **Nothing is written on failure.** If a checksum does not match, or the lines in the file, the parsed rows and the expected rows differ, the notebook stops before writing. Each Gold notebook also runs its checks before writing and stops if one fails. The previous table stays intact; Bronze failures are logged as `failed` in `ingestion_log`.
- **Silver checks its input.** Each Silver notebook runs only if its Bronze table comes from a single run logged as `committed`. Otherwise, rerun the Bronze notebook first.
- **Quality reruns from Silver.** `07_quality` always starts from `loans_silver_staged`, so it can be rerun without losing or duplicating loans.
- **Gold is repeatable.** Check V-14 of `13_gold_validation` compares the last two versions of each Gold table and finds the same data. Before the final run of `13_gold_validation`, run the Gold job twice in a row, so that every table has two versions to compare.
- **Rerun downstream.** If an upstream notebook is rerun, rerun the notebooks after it, so that every table matches its inputs.
- **The MERGE demonstration is isolated.** `14_incremental_merge` rebuilds its demo tables from `fact_loans` every time it runs. No other notebook reads them, so they are not in `GOLD_TABLES`.
- **New source files.** Put the new files in the volume and update their checksums and expected rows in the `SOURCES` manifest before running. The loading strategy for new data is described in the report (Section 2 and Appendix B).

## 7. Change log since Part 1

Part 1 as submitted: tag `part1-submission`. No Bronze, Silver or quality logic changed, so every Part 1 figure still holds.

| PR | Change | Author | Review |
|---|---|---|---|
| #18 | `00_config`: Gold table names (`GOLD_TABLES`) | Pablo | Martín |
| #19 | `09_gold_fact_loans`: fact table, one row per loan | Pablo | Martín |
| #20, #21 | `14_incremental_merge`: MERGE demonstration, and the fixes from its review | Pablo | Martín |
| #23 | `08_gold_dims`, `11_gold_answers_q1`; small change in `05_silver_naics` (prints a summary of its staged table) | Ignacio | merged without review |
| #24 | `08`, `11`: fixes for serverless compute (`.rdd` → `collect`, division by zero → `try_divide`) | Pablo | merged without review |
| #25 | `10_gold_fact_unemployment` | Jorge | merged by Martín |
| #26 | `12_gold_answers_q2` | Jorge | Martín |
| #27 | `13_gold_validation`; `07_quality` renames its second cell 19 to 19b; metadata of `01`, `03`, `06` | Martín | Pablo |
| #28 | README for Part 2 (Gold, job, change log, contributions) | Pablo | Martín |
| #29 | `13_gold_validation`: header names the job task `validation` | Martín | Pablo |
| #30 | `10`, `12`: Markdown cells without the literal `%md` line; `12`: Step 9, question 2 by fiscal year | Jorge | Ignacio |
| #31 | `01_bronze_loans`: step 4b recomputes every profiling count quoted in steps 3 and 4; step 3 corrected (33 names and 1 city with a backslash, `\r\n` line endings) | Pablo | Martín |
| #32 | `07_quality`: step 2b recomputes the expected failures of every rule from `loans_bronze` | Martín | Jorge |
| #33 | `download_log.csv`: size, data rows and SHA-256 of every source file | Jorge | Martín |

## 8. Contribution record

| Member | Part 1 notebooks | Part 2 notebooks | Documentation | Reviews |
|---|---|---|---|---|
| Jorge Carro | `03_bronze_unemployment`, `06_silver_unemployment` | `10_gold_fact_unemployment`, `12_gold_answers_q2` | FRED sections of the report; period comparison; question 2 results; `download_log.csv` | Reviewed PRs #10, #12; merged #32 |
| Ignacio de Churruca | `02_bronze_naics`, `05_silver_naics` | `08_gold_dims`, `11_gold_answers_q1` | Context, sources and initial assessment; data dictionary; Gold model; question 1 results | Merged #30 |
| Martín Monasterio | `07_quality` (step 2b added in Part 2) | `13_gold_validation`; job `gold_pipeline` | Quality rule catalogue; decisions D-1 and D-2; preparation and quality decisions; execution and validation | Reviewed PRs #1, #3–#7, #9, #11, #18–#21, #26, #28, #31; merged #25, #33 |
| Pablo Montero | `00_config`, `01_bronze_loans` (profiling step 4b added in Part 2), `04_silver_loans` | `09_gold_fact_loans`, `14_incremental_merge`; fixes to `08` and `11` | ETL design and loading strategy; technical decisions, risks and improvements; changes since Part 1; incremental load plan; Figures 1a and 1b; README | Reviewed PRs #13, #27, #29 |

The full history of commits and pull requests is on GitHub.
