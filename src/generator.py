"""
Synthetic multi-batch generator for testing spend validation, deduplication, and anomalies.
"""
from pathlib import Path 
import numpy as np 
import pandas as pd 

BASE_DIR = Path(__file__).resolve().parent.parent
SAMPLE_DIR = BASE_DIR / "data" / "sample"
INCOMING_DIR = BASE_DIR / "data" / "incoming"

def generate_batches( 
    sample_dir: Path = SAMPLE_DIR,
    incoming_dir: Path = INCOMING_DIR,
    seed: int = 42,
) -> None:
    """
    Generate sequential CSV batches with quality errors, duplicates, and spend anomalies.
    
    Args:
        sample_dir: Directory where sample batch CSVs are saved.
        incoming_dir: Directory where incoming batch CSVs are staged.
        seed: Random seed for reproducible synthetic amounts.

    Returns:
        None.
    """
    sample_dir.mkdir(parents=True, exist_ok=True)
    incoming_dir.mkdir(parents=True, exist_ok=True)

    rng = np.random.default_rng(seed)
    branches = ["BR-RUH", "BR-JED", "BR-DMM", "BR-MED"]
    category_ranges = {
        "Maintenance": (1500.0, 4500.0),
        "Logistics": (2000.0, 5500.0),
        "Supplies": (800.0, 2500.0),
        "Utilities": (1200.0, 3800.0),
    }
    categories = list(category_ranges.keys())

    # 1. batch_01.csv: baseline records, quality errors, and a clear anomaly
    rows_b1 = []
    dates_b1 = pd.date_range("2026-11-01", periods=10, freq="D").strftime("%Y-%m-%d").tolist()
    for i in range(1, 37):
        cat = categories[(i - 1) % len(categories)]
        low, high = category_ranges[cat]
        amt = round(float(rng.uniform(low, high)), 2)
        rows_b1.append(
            {
                "transaction_id": f"TXN-{10000 + i}",
                "tx_date": dates_b1[i % len(dates_b1)],
                "branch_code": branches[i % len(branches)],
                "category": cat,
                "amount": amt,
            }
        )

    rows_b1.append(
        {
            "transaction_id": "TXN-10090",
            "tx_date": "2026-11-04",
            "branch_code": "BR-RUH",
            "category": "Supplies",
            "amount": -350.0,
        }
    )
    rows_b1.append(
        {
            "transaction_id": "TXN-10091",
            "tx_date": "2026-11-05",
            "branch_code": " br-jed ",
            "category": " logistics ",
            "amount": None,
        }
    )
    
    rows_b1.append(
        {
            "transaction_id": "TXN-10092",
            "tx_date": "2026-11-07",
            "branch_code": "BR-DMM",
            "category": "Maintenance",
            "amount": 28500.0,
        }
    )

    df_b1 = pd.DataFrame(rows_b1)

    # 2. batch_02.csv: new records plus duplicate transaction IDs from batch_01
    rows_b2 = []
    dates_b2 = pd.date_range("2026-11-11", periods=10, freq="D").strftime("%Y-%m-%d").tolist()
    for i in range(37, 67):
        cat = categories[(i - 1) % len(categories)]
        low, high = category_ranges[cat]
        amt = round(float(rng.uniform(low, high)), 2)
        rows_b2.append(
            {
                "transaction_id": f"TXN-{10000 + i}",
                "tx_date": dates_b2[i % len(dates_b2)],
                "branch_code": branches[i % len(branches)],
                "category": cat,
                "amount": amt,
            }
        )

    rows_b2.append(rows_b1[0].copy())
    rows_b2.append(rows_b1[5].copy())
    df_b2 = pd.DataFrame(rows_b2)

    # 3. batch_03.csv: new records plus two high-spend anomalies
    rows_b3 = []
    dates_b3 = pd.date_range("2026-11-21", periods=10, freq="D").strftime("%Y-%m-%d").tolist()
    for i in range(67, 97):
        cat = categories[(i - 1) % len(categories)]
        low, high = category_ranges[cat]
        amt = round(float(rng.uniform(low, high)), 2)
        rows_b3.append(
            {
                "transaction_id": f"TXN-{10000 + i}",
                "tx_date": dates_b3[i % len(dates_b3)],
                "branch_code": branches[i % len(branches)],
                "category": cat,
                "amount": amt,
            }
        )

    rows_b3.append(
        {
            "transaction_id": "TXN-10098",
            "tx_date": "2026-11-24",
            "branch_code": "BR-MED",
            "category": "Logistics",
            "amount": 34000.0,
        }
    )
    rows_b3.append(
        {
            "transaction_id": "TXN-10099",
            "tx_date": "2026-11-27",
            "branch_code": "BR-RUH",
            "category": "Utilities",
            "amount": 24000.0,
        }
    )

    df_b3 = pd.DataFrame(rows_b3)

    batches = {
        "batch_01.csv": df_b1,
        "batch_02.csv": df_b2,
        "batch_03.csv": df_b3,
    }

    for filename, df in batches.items():
        df.to_csv(sample_dir / filename, index=False)
        df.to_csv(incoming_dir / filename, index=False)

if __name__ == "__main__":
    generate_batches()
    print(f"Generated sample and incoming batches in: {INCOMING_DIR}")
