"""
Entry point for running the branch operational spend automation pipeline.
"""

from pathlib import Path
from src.db import init_db
from src.generator import generate_batches
from src.pipeline import run_pipeline

BASE_DIR = Path(__file__).resolve().parent
INCOMING_DIR = BASE_DIR / "data" / "incoming"
PROCESSED_DIR = BASE_DIR / "data" / "processed"

def main() -> None:
    """
    Initialize SQLite schema, seed sample batches if needed, and run the pipeline.
    """
    init_db()
    has_batches = any(INCOMING_DIR.glob("*.csv")) or any(PROCESSED_DIR.glob("*.csv"))
    if not has_batches:
        generate_batches()
    run_pipeline()

if __name__ == "__main__":
    main()
