# Enterprise Insurance ETL Pipeline (Microsoft Fabric | PySpark | Delta Lake)

An end-to-end, fault-tolerant **ETL (Extract, Transform, Load)** data pipeline built in **Microsoft Fabric** using **PySpark** and **Delta Lake**.

Designed around real-world **BFSI / Insurance** data challenges—handling messy multi-branch daily drops, enforcing strict business-rule validation, masking sensitive customer PII for compliance, isolating defective rows in a quarantine table without crashing the job, logging pipeline health metrics, and validating outputs with an **automated data quality gate**.

---

## Architecture

```text
Multi-Branch Raw CSVs (OneLake Files)
            │
            ▼
  [02_Insurance_ETL_Pipeline]
  • Extract all columns as strings (schema-safe read)
  • Standardize casing, trim whitespace, safe type-casting (try_cast)
  • Deduplicate Policy IDs (Window function)
  • Validate business rules & tag error_reason
  • Mask customer names & SHA-256 hash NRC IDs
            │
     ┌──────┴──────┐
     ▼             ▼
silver_policies   quarantine_policies
_clean (Delta)    (Delta - with error_reason)
     │             │
     └──────┬──────┘
            ▼
 [03_Gold_Summary_And_Audit_Log]
 • Aggregate Branch & Product KPIs
 • Calculate Claim Ratio %
 • Append pipeline run metrics & pass rate %
            │
     ┌──────┴──────┐
     ▼             ▼
gold_branch_daily  etl_pipeline_audit_log
_summary (Delta)   (Delta)
            │
            ▼
  [04_Data_Quality_Tests]
  • Schema, NULL & uniqueness checks
  • Non-negative financial bounds checks
  • PII masking & SHA-256 hash length checks
  • Audit-log row-count reconciliation
  • Fails pipeline loudly if any check fails
```

**Orchestration:** Automated via Microsoft Fabric Data Pipeline (`PL_Insurance_Daily_ETL`) with sequential `On Success` dependency chaining across all 3 stages:
`Run_Silver_and_Quarantine_ETL` → `Run_Gold_KPIs_and_Audit_Log` → `Run_Automated_DQ_Tests`

---

## Project Structure

```text
fabric-insurance-etl-pipeline/
├── notebooks/
│   ├── 01_Generate_Mock_Branch_Data.ipynb   # Creates 3 messy branch CSVs in OneLake
│   ├── 02_Insurance_ETL_Pipeline.ipynb        # Extract, Validate, Quarantine, PII Mask, Load
│   ├── 03_Gold_Summary_And_Audit_Log.ipynb    # Gold KPI aggregations & pipeline audit log
│   └── 04_Data_Quality_Tests.ipynb            # Automated post-load PySpark quality gate
├── screenshots/                               # Lakehouse tables, quarantine & pipeline run outputs
└── README.md
```

---

## Key Enterprise Features

1. **Fault-Tolerant Extraction:** Reads raw CSV files with `inferSchema=false` so corrupted text inside numeric/date columns never breaks ingestion.
2. **Data Quality & Quarantine Pattern:** Instead of dropping bad rows silently or crashing the pipeline, defective records are routed to `quarantine_policies` with explicit `error_reason` tags:
   - Missing `policy_id`
   - Duplicate `policy_id`
   - Missing `customer_name`
   - Negative or non-numeric `premium_amount` / `claim_amount`
   - Invalid `submission_date`
3. **PII Protection & Compliance:** Customer names are masked (`customer_name_masked`) and NRC IDs are irreversibly hashed using **SHA-256** (`nrc_id_hash`) before writing to the Silver layer.
4. **Operational Observability:** Every pipeline execution appends a row to `etl_pipeline_audit_log` tracking `total_rows_read`, `valid_rows_loaded`, `quarantined_rows`, `pass_rate_pct`, `status`, and `run_timestamp`.
5. **Automated Data Quality Gate (`04_Data_Quality_Tests.ipynb`):** A post-load validation notebook chained as the final step of `PL_Insurance_Daily_ETL` (`On Success`). It fails the pipeline loudly if any contract is violated:
   - **Schema & Uniqueness:** Verifies zero `NULL` and zero duplicate `policy_id` values in `silver_policies_clean`.
   - **Financial Bounds:** Ensures no negative `premium_amount` or `claim_amount` values pass through to Silver.
   - **PII Compliance:** Confirms `customer_name_masked` contains masking characters (`*`) and `nrc_id_hash` matches 64-character SHA-256 length.
   - **Row-Count Reconciliation:** Validates that `total_rows_read == valid_rows_loaded + quarantined_rows` against the latest `etl_pipeline_audit_log` entry.

---

## Sample Run Results

| Layer / Table | Description | Sample Output |
| :--- | :--- | :--- |
| `raw_branch_drops/*.csv` | Raw records across 3 simulated branches | **10 rows** |
| `silver_policies_clean` | Validated, standardized, deduplicated, PII-masked | **4 rows** |
| `quarantine_policies` | Invalid rows isolated with `error_reason` | **6 rows** |
| `gold_branch_daily_summary` | Branch & product KPIs (`total_premium`, `total_claims`, `claim_ratio_pct`) | **4 summary rows** |
| `etl_pipeline_audit_log` | Pipeline health log | `40.0%` pass rate, `SUCCESS` |
| `04_Data_Quality_Tests` | Automated post-load PySpark validation gate | **5 / 5 tests PASSED** |

### Sample Quarantine Output
| policy_id | branch_code | error_reason |
| :--- | :--- | :--- |
| `NULL` | BR-03 | Missing policy_id |
| `POL-1001` | BR-01 | Duplicate policy_id |
| `POL-1003` | BR-01 | Missing customer_name |
| `POL-2001` | BR-02 | Negative premium_amount |
| `POL-2002` | BR-02 | Invalid numeric claim_amount |
| `POL-2003` | BR-02 | Invalid submission_date |

---

## Pipeline Screenshots

![Orchestrated Pipeline Run](screenshots/01_pipeline_succeeded.png)
![ETL Extraction Output](screenshots/02_etl_extraction_output.png)
![Gold Summary and Audit Log](screenshots/03_gold_and_audit.png)
![Orchestrated Pipeline with Automated DQ Gate](screenshots/04_pipeline_with_dq_tests.png)

---

## Tech Stack
- **Cloud Platform:** Microsoft Fabric (OneLake, Lakehouse, Data Pipelines)
- **Processing Engine:** Apache Spark (PySpark)
- **Storage Format:** Delta Lake
- **Data Quality:** Automated PySpark Assertion Test Suite
- **Language:** Python / Spark SQL
- **Data Privacy:** SHA-256 Hashing & Field Masking

---

## How to Run
1. Create a Microsoft Fabric Lakehouse named `Insurance_ETL_LH`.
2. Import the four notebooks from `/notebooks` and attach them to `Insurance_ETL_LH`.
3. Run `01_Generate_Mock_Branch_Data` to generate the sample branch CSVs inside `Files/raw_branch_drops/`.
4. Create a Fabric Data Pipeline (`PL_Insurance_Daily_ETL`) chaining:
   `02_Insurance_ETL_Pipeline` → *(On Success)* → `03_Gold_Summary_And_Audit_Log` → *(On Success)* → `04_Data_Quality_Tests`
5. Run the pipeline and verify all 3 activities succeed.
