"""Run the ETL functions locally without starting Airflow.

This uses deterministic sample data so the project can be validated offline.
"""

from pathlib import Path
from dags.daily_crypto_price_etl import clean_market_data, summarize_csv, write_prices_to_csv

SAMPLE_DATA = [
    {
        "id": "bitcoin",
        "symbol": "btc",
        "name": "Bitcoin",
        "current_price": 68000,
        "market_cap": 1300000000000,
        "total_volume": 25000000000,
        "price_change_percentage_24h": 1.25,
    },
    {
        "id": "ethereum",
        "symbol": "eth",
        "name": "Ethereum",
        "current_price": 3500,
        "market_cap": 420000000000,
        "total_volume": 12000000000,
        "price_change_percentage_24h": -0.75,
    },
    {
        "id": "solana",
        "symbol": "sol",
        "name": "Solana",
        "current_price": 150,
        "market_cap": 70000000000,
        "total_volume": 3000000000,
        "price_change_percentage_24h": 2.1,
    },
]

if __name__ == "__main__":
    output_dir = Path(__file__).resolve().parent / "data"
    cleaned = clean_market_data(SAMPLE_DATA)
    csv_path = write_prices_to_csv(cleaned, str(output_dir))
    summary = summarize_csv(csv_path)
    print("Local ETL validation succeeded")
    print(summary)
