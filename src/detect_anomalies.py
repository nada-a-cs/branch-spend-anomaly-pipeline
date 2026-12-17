"""
Statistical anomaly detection using category-level IQR upper bounds.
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

def detect_spend_anomalies(
    clean_df: pd.DataFrame,
    batch_file: str,
    conn: sqlite3.Connection,
    iqr_multiplier: float = 1.5,
) -> pd.DataFrame:
    """
    Flag clean transactions exceeding category IQR upper bounds with audit context.
    
    Args:
        clean_df: DataFrame of validated spend records for the current batch.
        batch_file: Source CSV file name for audit tracking.
        conn: Open SQLite database connection.
        iqr_multiplier: Multiplier applied to IQR above Q3 to compute upper bound.

    Returns:
        DataFrame containing detected anomaly records and explanations.
    """
    columns = [
        "transaction_id",
        "tx_date",
        "branch_code",
        "category",
        "amount",
        "upper_bound",
        "anomaly_reason",
        "batch_file",
        "detected_at",
    ]
    if clean_df.empty:
        return pd.DataFrame(columns=columns)

    historical_df = pd.read_sql_query(
        "SELECT category, amount FROM clean_spend_records", conn
    )
    combined_df = pd.concat(
        [historical_df[["category", "amount"]], clean_df[["category", "amount"]]],
        ignore_index=True,
    )

    bounds_map: dict[str, float] = {}
    for category, group in combined_df.groupby("category"):
        amounts = group["amount"]
        if len(amounts) >= 4:
            q1 = float(amounts.quantile(0.25))
            q3 = float(amounts.quantile(0.75))
            iqr = q3 - q1
            upper = q3 + (iqr_multiplier * iqr)
        else:
            upper = float(amounts.mean() * 2.0)
        bounds_map[str(category)] = round(upper, 2)

    now_ts = _utc_now()
    anomalies_rows: list[dict] = []

    for _, row in clean_df.iterrows():
        cat = str(row["category"])
        amt = float(row["amount"])
        upper_bound = bounds_map.get(cat, amt)
        if amt > upper_bound and upper_bound > 0:
            ratio = round(amt / upper_bound, 2)
            anomalies_rows.append(
                {
                    "transaction_id": row["transaction_id"],
                    "tx_date": row["tx_date"],
                    "branch_code": row["branch_code"],
                    "category": cat,
                    "amount": amt,
                    "upper_bound": upper_bound,
                    "anomaly_reason": (
                        f"amount ({amt}) exceeded IQR upper bound ({upper_bound}) "
                        f"for category '{cat}' (ratio={ratio}x)"
                    ),
                    "batch_file": batch_file,
                    "detected_at": now_ts,
                }
            )

    return pd.DataFrame(anomalies_rows, columns=columns)
