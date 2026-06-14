"""
Daily Crypto Price ETL DAG

Fetches cryptocurrency prices from CoinGecko every day, saves clean records to CSV,
and prints a small price summary in Airflow logs.

This file is intentionally written so the core Python functions can be tested without
starting Airflow. Airflow imports are isolated after the ETL functions.
"""

from __future__ import annotations

import csv
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

import requests

LOGGER = logging.getLogger(__name__)

COINGECKO_MARKETS_URL = "https://api.coingecko.com/api/v3/coins/markets"
DEFAULT_CRYPTO_IDS = ["bitcoin", "ethereum", "solana", "cardano", "dogecoin"]
CSV_FIELDS = [
    "extracted_at",
    "id",
    "symbol",
    "name",
    "current_price_usd",
    "market_cap_usd",
    "total_volume_usd",
    "price_change_percentage_24h",
]


class CryptoETLError(Exception):
    """Raised when the crypto ETL process cannot complete safely."""


def utc_timestamp_for_filename() -> str:
    """Return a UTC timestamp safe for filenames."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def fetch_market_data(
    ids: Optional[Iterable[str]] = None,
    vs_currency: str = "usd",
    max_retries: int = 3,
    timeout_seconds: int = 20,
    sleep_seconds: float = 1.0,
) -> List[Dict[str, Any]]:
    """
    Fetch market data from CoinGecko with basic retry handling.

    Retries are used for transient API/server conditions such as rate limiting and
    5xx responses. Non-retryable 4xx responses fail immediately.
    """
    selected_ids = list(ids or DEFAULT_CRYPTO_IDS)
    params = {
        "vs_currency": vs_currency,
        "ids": ",".join(selected_ids),
        "order": "market_cap_desc",
        "per_page": len(selected_ids),
        "page": 1,
        "sparkline": "false",
    }

    retryable_status_codes = {429, 500, 502, 503, 504}
    last_error: Optional[Exception] = None

    for attempt in range(1, max_retries + 1):
        try:
            LOGGER.info("Fetching crypto prices from CoinGecko. attempt=%s", attempt)
            response = requests.get(
                COINGECKO_MARKETS_URL,
                params=params,
                timeout=timeout_seconds,
            )

            if response.status_code in retryable_status_codes:
                raise CryptoETLError(
                    f"Retryable CoinGecko status code: {response.status_code}"
                )

            response.raise_for_status()
            payload = response.json()

            if not isinstance(payload, list):
                raise CryptoETLError("CoinGecko response was not a list of markets")

            LOGGER.info("Fetched %s records from CoinGecko", len(payload))
            return payload

        except (requests.RequestException, ValueError, CryptoETLError) as exc:
            last_error = exc
            LOGGER.warning("Fetch attempt failed. attempt=%s error=%s", attempt, exc)

            if attempt < max_retries:
                time.sleep(sleep_seconds * attempt)

    raise CryptoETLError(f"Unable to fetch CoinGecko data after retries: {last_error}")


def _to_float_or_none(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def clean_market_data(records: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Keep only records with required identifiers and valid numeric market fields.

    Invalid rows are skipped and logged instead of breaking the whole DAG run.
    """
    cleaned: List[Dict[str, Any]] = []
    extracted_at = datetime.now(timezone.utc).isoformat()

    for row in records:
        coin_id = str(row.get("id") or "").strip().lower()
        symbol = str(row.get("symbol") or "").strip().upper()
        name = str(row.get("name") or "").strip()

        current_price = _to_float_or_none(row.get("current_price"))
        market_cap = _to_float_or_none(row.get("market_cap"))
        total_volume = _to_float_or_none(row.get("total_volume"))
        price_change = _to_float_or_none(row.get("price_change_percentage_24h"))

        if not coin_id or not symbol or not name:
            LOGGER.warning("Skipping row because identifier fields are missing: %s", row)
            continue

        if current_price is None or current_price < 0:
            LOGGER.warning("Skipping %s because current_price is invalid", coin_id)
            continue

        if market_cap is None or market_cap < 0:
            LOGGER.warning("Skipping %s because market_cap is invalid", coin_id)
            continue

        if total_volume is None or total_volume < 0:
            LOGGER.warning("Skipping %s because total_volume is invalid", coin_id)
            continue

        cleaned.append(
            {
                "extracted_at": extracted_at,
                "id": coin_id,
                "symbol": symbol,
                "name": name,
                "current_price_usd": round(current_price, 8),
                "market_cap_usd": round(market_cap, 2),
                "total_volume_usd": round(total_volume, 2),
                "price_change_percentage_24h": None
                if price_change is None
                else round(price_change, 4),
            }
        )

    if not cleaned:
        raise CryptoETLError("No valid crypto rows remained after cleaning")

    LOGGER.info("Cleaned %s valid crypto records", len(cleaned))
    return cleaned


def write_prices_to_csv(records: List[Dict[str, Any]], output_dir: str) -> str:
    """Write cleaned crypto prices to a timestamped CSV file."""
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    csv_path = Path(output_dir) / f"crypto_prices_{utc_timestamp_for_filename()}.csv"

    with csv_path.open("w", newline="", encoding="utf-8") as file_obj:
        writer = csv.DictWriter(file_obj, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(records)

    LOGGER.info("Saved %s crypto rows to %s", len(records), csv_path)
    return str(csv_path)


def fetch_and_save_prices(output_dir: Optional[str] = None, **_: Any) -> Dict[str, Any]:
    """
    Airflow task callable: fetch prices, clean rows, and save them to CSV.
    """
    csv_dir = output_dir or os.getenv("CRYPTO_CSV_DIR", "/opt/airflow/data")
    raw_records = fetch_market_data()
    cleaned_records = clean_market_data(raw_records)
    csv_path = write_prices_to_csv(cleaned_records, csv_dir)
    return {"csv_path": csv_path, "row_count": len(cleaned_records)}


def summarize_csv(csv_path: str) -> Dict[str, Any]:
    """Read a saved CSV and calculate a compact summary."""
    with open(csv_path, "r", newline="", encoding="utf-8") as file_obj:
        rows = list(csv.DictReader(file_obj))

    if not rows:
        raise CryptoETLError(f"CSV file has no data rows: {csv_path}")

    total_market_cap = sum(float(row["market_cap_usd"]) for row in rows)
    average_price = sum(float(row["current_price_usd"]) for row in rows) / len(rows)
    top_by_market_cap = max(rows, key=lambda row: float(row["market_cap_usd"]))

    return {
        "csv_path": csv_path,
        "row_count": len(rows),
        "top_coin": top_by_market_cap["name"],
        "top_coin_symbol": top_by_market_cap["symbol"],
        "total_market_cap_usd": round(total_market_cap, 2),
        "average_price_usd": round(average_price, 8),
    }


def print_price_summary(**context: Any) -> Dict[str, Any]:
    """
    Airflow task callable: pull CSV path from XCom, print summary, and return it.
    """
    task_instance = context.get("ti") or context.get("task_instance")
    if task_instance is None:
        raise CryptoETLError("Airflow task instance was not provided")

    fetch_result = task_instance.xcom_pull(task_ids="fetch_and_save_prices")
    if not fetch_result or "csv_path" not in fetch_result:
        raise CryptoETLError("Missing csv_path from fetch task XCom")

    summary = summarize_csv(fetch_result["csv_path"])

    LOGGER.info("Crypto price summary: %s", summary)
    print("Daily Crypto Price Summary")
    print(f"CSV file: {summary['csv_path']}")
    print(f"Rows saved: {summary['row_count']}")
    print(
        f"Top coin by market cap: {summary['top_coin']} "
        f"({summary['top_coin_symbol']})"
    )
    print(f"Total market cap USD: {summary['total_market_cap_usd']:,.2f}")
    print(f"Average price USD: {summary['average_price_usd']:,.8f}")

    return summary


# Airflow DAG definition. Keep imports here so tests can import functions without
# requiring Airflow to be installed in lightweight local environments.
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except Exception:  # pragma: no cover - only used when Airflow is unavailable
    DAG = None
    PythonOperator = None


if DAG is not None and PythonOperator is not None:
    with DAG(
        dag_id="daily_crypto_price_etl",
        description="Fetch daily cryptocurrency prices, save them to CSV, and print a summary.",
        schedule="@daily",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["crypto", "etl", "csv", "coingecko"],
    ) as dag:
        fetch_task = PythonOperator(
            task_id="fetch_and_save_prices",
            python_callable=fetch_and_save_prices,
        )

        summary_task = PythonOperator(
            task_id="print_price_summary",
            python_callable=print_price_summary,
        )

        fetch_task >> summary_task
