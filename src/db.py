"""
SQLite database initialization and connection management for spend pipeline tables.
"""

import sqlite3
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DB_PATH = BASE_DIR / "output" / "spend_pipeline.db"

def get_connection(db_path: Path = DEFAULT_DB_PATH) -> sqlite3.Connection:
    """
    Create a SQLite connection and ensure the parent output directory exists.
    
    Args:
        db_path: Path to the SQLite database file.

    Returns:
        An active SQLite connection with row access configured.   
    """
    
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    return conn

def init_db(db_path: Path = DEFAULT_DB_PATH) -> None:
    """
    Create clean records, rejected records, anomalies, and audit run tables.

    Args:
        db_path: Path to the SQLite database file.

    Returns:
        None.
    """

    schema_sql = """
    CREATE TABLE IF NOT EXISTS clean_spend_records (
        transaction_id TEXT PRIMARY KEY,
        tx_date TEXT NOT NULL,
        branch_code TEXT NOT NULL,
        category TEXT NOT NULL,
        amount REAL NOT NULL CHECK (amount > 0),
        batch_file TEXT NOT NULL,
        ingested_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS rejected_spend_records (
        rejection_id INTEGER PRIMARY KEY AUTOINCREMENT,
        transaction_id TEXT,
        tx_date TEXT,
        branch_code TEXT,
        category TEXT,
        raw_amount TEXT,
        rejection_reason TEXT NOT NULL,
        batch_file TEXT NOT NULL,
        rejected_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS anomalies (
        anomaly_id INTEGER PRIMARY KEY AUTOINCREMENT,
        transaction_id TEXT NOT NULL,
        tx_date TEXT NOT NULL,
        branch_code TEXT NOT NULL,
        category TEXT NOT NULL,
        amount REAL NOT NULL,
        upper_bound REAL NOT NULL,
        anomaly_reason TEXT NOT NULL,
        batch_file TEXT NOT NULL,
        detected_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS pipeline_runs (
        run_id INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_file TEXT NOT NULL,
        rows_read INTEGER NOT NULL,
        rows_clean INTEGER NOT NULL,
        rows_rejected INTEGER NOT NULL,
        anomalies_found INTEGER NOT NULL,
        status TEXT NOT NULL,
        run_timestamp TEXT NOT NULL
    );
    """

    with get_connection(db_path) as conn:
        conn.executescript(schema_sql)
        conn.commit()

if __name__ == "__main__" :
    init_db()
    print(f"Database initialized at: {DEFAULT_DB_PATH}")