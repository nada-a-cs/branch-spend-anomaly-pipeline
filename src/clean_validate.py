"""
Data standardization, quality checks, and idempotent deduplication for spend batches.
"""
from datetime import datetime, timezone
import sqlite3 
import pandas as pd 

def _utc_now() -> str:
    """
    Return the current UTC timestamp in ISO-8601 seconds format.
    
    Args:
        None.

    Returns:
        Formatted UTC timestamp string.
    """
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def _existing_ids(conn: sqlite3.Connection) -> set[str]:
    """
    Fetch previously seen transaction IDs from clean and rejected tables.

    Args:
        conn: Open SQLite database connection.

    Returns:
        Set of normalized transaction IDs seen previously.
    """
    existing: set[str] = set()
    for table in ("clean_spend_records", "rejected_spend_records"):
        rows = conn.execute(
            f"SELECT transaction_id FROM {table} WHERE transaction_id IS NOT NULL"
        ).fetchall()
        for row in rows:
            existing.add(str(row[0]).strip())
    return existing

def _parse_amount(raw_amt: object) -> tuple[str, float | None]:
    """
    Normalize raw amount text and parse a positive numeric value.

    Args:
        raw_amt: Raw amount value from the batch DataFrame.

    Returns:
        Tuple of raw text representation and parsed float amount or None.
    """
    if pd.isna(raw_amt):
        return "", None
    raw_str = str(raw_amt).strip()
    if not raw_str:
        return "", None
    cleaned_num_str = raw_str.replace(",", "")
    numeric_val = pd.to_numeric(cleaned_num_str, errors="coerce")
    if pd.isna(numeric_val):
        return raw_str, None
    return raw_str, float(numeric_val)

def _parse_date(tx_date_str: str) -> str | None:
    """
    Parse a date string into standardized YYYY-MM-DD format.

    Args:
        tx_date_str: Raw transaction date string.

    Returns:
        Formatted YYYY-MM-DD date string or None if invalid.
    """
    if not tx_date_str:
        return None
    parsed = pd.to_datetime(tx_date_str, errors="coerce")
    if pd.isna(parsed):
        parsed = pd.to_datetime(tx_date_str, errors="coerce", dayfirst=True)
    if pd.isna(parsed):
        return None
    return parsed.strftime("%Y-%m-%d")

def clean_and_validate_batch(
    df: pd.DataFrame,
    batch_file: str,
    conn: sqlite3.Connection,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Clean batch fields, isolate invalid or duplicate rows, and return valid records.

    Args:
        df: Raw batch DataFrame read from CSV.
        batch_file: Source CSV file name for audit tracking.
        conn: Open SQLite database connection.

    Returns:
        Tuple containing (clean_df, rejected_df).
    """
    seen_ids = _existing_ids(conn)
    clean_rows: list[dict] = []
    rejected_rows: list[dict] = []
    now_ts = _utc_now()

    for _, row in df.iterrows():
        raw_id = row.get("transaction_id")
        tx_id = "" if pd.isna(raw_id) else str(raw_id).strip()

        raw_date = row.get("tx_date")
        tx_date_raw_str = "" if pd.isna(raw_date) else str(raw_date).strip()

        raw_branch = row.get("branch_code")
        branch_code = "" if pd.isna(raw_branch) else str(raw_branch).strip().upper()

        raw_cat = row.get("category")
        category = "" if pd.isna(raw_cat) else str(raw_cat).strip().title()

        raw_amt_str, numeric_amt = _parse_amount(row.get("amount"))
        formatted_date = _parse_date(tx_date_raw_str)

        reasons: list[str] = []

        if not tx_id:
            reasons.append("missing_transaction_id")
        elif tx_id in seen_ids:
            reasons.append("duplicate_transaction_id")

        if formatted_date is None:
            reasons.append("invalid_or_missing_date")

        if not branch_code:
            reasons.append("missing_branch_code")

        if not category:
            reasons.append("missing_category")

        if numeric_amt is None:
            reasons.append("invalid_or_missing_amount")
        elif numeric_amt <= 0:
            reasons.append("non_positive_amount")

        if reasons:
            rejected_rows.append(
                {
                    "transaction_id": tx_id or None,
                    "tx_date": formatted_date or (tx_date_raw_str or None),
                    "branch_code": branch_code or None,
                    "category": category or None,
                    "raw_amount": raw_amt_str or None,
                    "rejection_reason": "; ".join(reasons),
                    "batch_file": batch_file,
                    "rejected_at": now_ts,
                }
            )
            if tx_id:
                seen_ids.add(tx_id)

        else:
            clean_rows.append(
                {
                    "transaction_id": tx_id,
                    "tx_date": formatted_date,
                    "branch_code": branch_code,
                    "category": category,
                    "amount": round(numeric_amt, 2),
                    "batch_file": batch_file,
                    "ingested_at": now_ts,
                }
            )
            seen_ids.add(tx_id)

    clean_df = pd.DataFrame(
        clean_rows,
        columns=[
            "transaction_id",
            "tx_date",
            "branch_code",
            "category",
            "amount",
            "batch_file",
            "ingested_at",
        ],
    )

    rejected_df = pd.DataFrame(
        rejected_rows,
        columns=[
            "transaction_id",
            "tx_date",
            "branch_code",
            "category",
            "raw_amount",
            "rejection_reason",
            "batch_file",
            "rejected_at",
        ],
    )
    return clean_df, rejected_df
