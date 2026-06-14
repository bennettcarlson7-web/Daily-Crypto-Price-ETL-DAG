import csv
import importlib.util
from pathlib import Path

DAG_PATH = Path(__file__).resolve().parents[1] / "dags" / "daily_crypto_price_etl.py"
spec = importlib.util.spec_from_file_location("daily_crypto_price_etl", DAG_PATH)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def sample_records():
    return [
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
            "id": "broken",
            "symbol": "bad",
            "name": "Broken Coin",
            "current_price": -1,
            "market_cap": 10,
            "total_volume": 10,
            "price_change_percentage_24h": 0,
        },
    ]


def test_clean_market_data_rejects_invalid_rows():
    cleaned = module.clean_market_data(sample_records())
    assert len(cleaned) == 2
    assert cleaned[0]["symbol"] == "BTC"
    assert cleaned[1]["symbol"] == "ETH"


def test_write_prices_to_csv_creates_file(tmp_path):
    cleaned = module.clean_market_data(sample_records())
    csv_path = module.write_prices_to_csv(cleaned, str(tmp_path))
    assert Path(csv_path).exists()

    with open(csv_path, newline="", encoding="utf-8") as file_obj:
        rows = list(csv.DictReader(file_obj))

    assert len(rows) == 2
    assert rows[0]["id"] == "bitcoin"


def test_summarize_csv(tmp_path):
    cleaned = module.clean_market_data(sample_records())
    csv_path = module.write_prices_to_csv(cleaned, str(tmp_path))
    summary = module.summarize_csv(csv_path)

    assert summary["row_count"] == 2
    assert summary["top_coin"] == "Bitcoin"
    assert summary["total_market_cap_usd"] == 1720000000000.0
    assert summary["average_price_usd"] == 35750.0


def test_fetch_and_save_prices_with_mocked_fetch(monkeypatch, tmp_path):
    monkeypatch.setattr(module, "fetch_market_data", lambda: sample_records())
    result = module.fetch_and_save_prices(output_dir=str(tmp_path))

    assert result["row_count"] == 2
    assert Path(result["csv_path"]).exists()
