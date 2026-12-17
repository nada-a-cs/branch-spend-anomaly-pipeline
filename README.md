# Branch Operational Spend & Anomaly Pipeline

An end-to-end **Data Automation & Anomaly Detection** pipeline built with **Python**, **Pandas**, **NumPy**, and **SQLite**. The system processes sequential operational spend batches (`batch_01.csv`, `batch_02.csv`, `batch_03.csv`), standardizes and validates fields, blocks duplicate ingestion across runs, detects high-spend anomalies using category-level Interquartile Range (`IQR`) bounds, and maintains a full audit trail in SQLite.

## Key Capabilities
- **Automated Batch Ingestion & Archival:** Discovers `.csv` files in `data/incoming/`, processes them deterministically, logs execution metrics to `logs/pipeline.log`, and moves completed files to `data/processed/`.
- **Data Cleaning, Quality Gates & Idempotency:** Normalizes branch codes, categories, dates (`YYYY-MM-DD`), and numeric amounts (including comma-formatted numbers); isolates missing/invalid values, non-positive amounts, or duplicate `transaction_id` entries into `rejected_spend_records`.
- **Explainable Anomaly Detection:** Evaluates valid spend amounts against category-level `IQR` upper bounds (`Q3 + 1.5 * IQR`, with a `mean * 2.0` fallback when a category has fewer than 4 records) and stores `upper_bound` and `anomaly_reason` in `anomalies`.
- **SQLite Auditability:** Tracks every batch run (`rows_read`, `rows_clean`, `rows_rejected`, `anomalies_found`, `status`, `run_timestamp`) in `pipeline_runs` with transaction rollback on errors.

## Project Structure
```text
branch-spend-anomaly-pipeline/
├── data/
│   ├── incoming/              # Incoming batch CSV files awaiting processing
│   ├── processed/             # Processed CSV files moved after successful runs
│   └── sample/                # Seeded sample test batches
├── src/
│   ├── __init__.py            # Package initialization
│   ├── generator.py           # Synthetic multi-batch generator (errors, duplicates, anomalies)
│   ├── db.py                  # SQLite schema initialization and connection helpers
│   ├── clean_validate.py      # Field standardization, validation rules, and deduplication
│   ├── detect_anomalies.py    # Category-level IQR anomaly detection
│   └── pipeline.py            # Batch orchestration, SQLite persistence, logging, and archival
├── logs/
│   └── pipeline.log           # Execution and error log
├── output/
│   └── spend_pipeline.db      # Local SQLite database file (ignored in Git)
├── run_pipeline.py            # Single-command pipeline entry point
├── requirements.txt           # External Python dependencies
├── .gitignore                 # Git ignore rules
└── README.md                  # Project documentation
```

## SQLite Database Schema
- **`clean_spend_records`:** Validated, unique transactions (`transaction_id` primary key, `tx_date`, `branch_code`, `category`, `amount`, `batch_file`, `ingested_at`).
- **`rejected_spend_records`:** Isolated rows with missing/invalid fields, non-positive amounts, or duplicate `transaction_id` values along with`rejection_reason`.
- **`anomalies`:** Clean transactions exceeding the category upper threshold along with `upper_bound` and `anomaly_reason`.
- **`pipeline_runs`:** Execution audit log for each batch file processed (`rows_read`, `rows_clean`, `rows_rejected`, `anomalies_found`, `status`, `run_timestamp`).

## Setup & Execution

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Run the pipeline:**
   ```bash
   python run_pipeline.py
   ```
   Running the command again when `data/incoming/` is empty safely reports no new batches without duplicating records.
   