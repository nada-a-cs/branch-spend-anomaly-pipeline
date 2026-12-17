"""
End-to-end batch orchestrator for ingestion, validation, anomaly detection, and archival.
"""
from datetime import datetime, timezone
import logging
from pathlib import Path
import shutil
import sqlite3
import pandas as pd

from src.clean_validate import clean_and_validate_batch
from src.db import DEFAULT_DB_PATH, get_connection, init_db
from src.detect_anomalies import detect_spend_anomalies

BASE_DIR = Path(__file__).resolve().parent.parent
INCOMING_DIR = BASE_DIR / "data" / "incoming"
PROCESSED_DIR = BASE_DIR / "data" / "processed"
LOG_FILE = BASE_DIR / "logs" / "pipeline.log"

def _utc_now() -> str:
    """
    Return the current UTC timestamp in ISO-8601 seconds format.

    Args:
        None.

    Returns:
        Formatted UTC timestamp string.
    """
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def setup_logger(log_file: Path = LOG_FILE) -> logging.Logger:
    """
    Configure file and console logging for pipeline execution.

    Args:
        log_file: Path to the pipeline log file.

    Returns:
        Configured Logger instance.
    """
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("spend_pipeline")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(stream_handler)
    return logger

def _insert_clean(conn: sqlite3.Connection, clean_df: pd.DataFrame) -> None:
    """
    Insert validated spend records into clean_spend_records.

    Args:
        conn: Open SQLite database connection.
        clean_df: DataFrame of validated spend records.

    Returns:
        None.
    """
    if clean_df.empty:
        return
    conn.executemany(
        """
        INSERT INTO clean_spend_records (
            transaction_id, tx_date, branch_code, category, amount, batch_file, ingested_at
        ) VALUES (
            :transaction_id, :tx_date, :branch_code, :category, :amount, :batch_file, :ingested_at
        )
        """,
        clean_df.to_dict(orient="records"),
    )

def _insert_rejected(conn: sqlite3.Connection, rejected_df: pd.DataFrame) -> None:
    """
    Insert malformed or duplicate records into rejected_spend_records.

    Args:
        conn: Open SQLite database connection.
        rejected_df: DataFrame of rejected spend records.

    Returns:
        None.
    """
    if rejected_df.empty:
        return
    conn.executemany(
        """
        INSERT INTO rejected_spend_records (
            transaction_id, tx_date, branch_code, category, raw_amount,
            rejection_reason, batch_file, rejected_at
        ) VALUES (
            :transaction_id, :tx_date, :branch_code, :category, :raw_amount,
            :rejection_reason, :batch_file, :rejected_at
        )
        """,
        rejected_df.to_dict(orient="records"),
    )

def _insert_anomalies(conn: sqlite3.Connection, anomalies_df: pd.DataFrame) -> None:
    """
    Insert flagged high-spend anomalies into the anomalies table.

    Args:
        conn: Open SQLite database connection.
        anomalies_df: DataFrame of detected spend anomalies.

    Returns:
        None.
    """
    if anomalies_df.empty:
        return
    conn.executemany(
        """
        INSERT INTO anomalies (
            transaction_id, tx_date, branch_code, category, amount,
            upper_bound, anomaly_reason, batch_file, detected_at
        ) VALUES (
            :transaction_id, :tx_date, :branch_code, :category, :amount,
            :upper_bound, :anomaly_reason, :batch_file, :detected_at
        )
        """,
        anomalies_df.to_dict(orient="records"),
    )

def _log_run(  
    conn: sqlite3.Connection,
    batch_file: str,
    rows_read: int,
    rows_clean: int,
    rows_rejected: int,
    anomalies_found: int,
    status: str,
) -> None:
    """
    Record batch execution counts and status in pipeline_runs.

    Args:
        conn: Open SQLite database connection.
        batch_file: Processed batch file name.
        rows_read: Total rows read from the batch file.
        rows_clean: Count of valid rows accepted.
        rows_rejected: Count of invalid or duplicate rows isolated.
        anomalies_found: Count of flagged anomalies.
        status: Execution status string (e.g., SUCCESS or FAILED).

    Returns:
        None.
    """
    conn.execute(
        """
        INSERT INTO pipeline_runs (
            batch_file, rows_read, rows_clean, rows_rejected,
            anomalies_found, status, run_timestamp
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            batch_file,
            rows_read,
            rows_clean,
            rows_rejected,
            anomalies_found,
            status,
            _utc_now(),
        ),
    )

def run_pipeline(
    incoming_dir: Path = INCOMING_DIR,
    processed_dir: Path = PROCESSED_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    log_file: Path = LOG_FILE,
) -> None:
    """
    Process incoming CSV batches in order, persist results, and move processed files.

    Args:
        incoming_dir: Directory containing incoming CSV batch files.
        processed_dir: Directory where completed CSV batch files are moved.
        db_path: Path to the SQLite database file.
        log_file: Path to the pipeline log file.

    Returns:
        None.
    """
    logger = setup_logger(log_file)
    incoming_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)
    init_db(db_path)

    csv_files = sorted(incoming_dir.glob("*.csv"))
    if not csv_files:
        logger.info("No new CSV batches found in %s", incoming_dir)
        return

    with get_connection(db_path) as conn:
        for csv_path in csv_files:
            batch_name = csv_path.name
            try:
                df = pd.read_csv(csv_path)
                rows_read = len(df)

                clean_df, rejected_df = clean_and_validate_batch(df, batch_name, conn)
                anomalies_df = detect_spend_anomalies(clean_df, batch_name, conn)

                _insert_clean(conn, clean_df)
                _insert_rejected(conn, rejected_df)
                _insert_anomalies(conn, anomalies_df)
                _log_run(
                    conn=conn,
                    batch_file=batch_name,
                    rows_read=rows_read,
                    rows_clean=len(clean_df),
                    rows_rejected=len(rejected_df),
                    anomalies_found=len(anomalies_df),
                    status="SUCCESS",
                )
                conn.commit()

                dest_path = processed_dir / batch_name
                shutil.move(str(csv_path), str(dest_path))

                logger.info(
                    "Batch %s processed | read=%d clean=%d rejected=%d anomalies=%d -> moved to %s",
                    batch_name,
                    rows_read,
                    len(clean_df),
                    len(rejected_df),
                    len(anomalies_df),
                    dest_path.name,
                ) 
            except Exception as exc:
                conn.rollback()
                try:
                    _log_run(
                        conn=conn,
                        batch_file=batch_name,
                        rows_read=0,
                        rows_clean=0,
                        rows_rejected=0,
                        anomalies_found=0,
                        status="FAILED",
                    )
                    conn.commit()
                except Exception:
                    pass
                logger.error("Failed processing %s: %s", batch_name, exc)

if __name__ == "__main__":
    run_pipeline()