# Daily Crypto Price ETL DAG

This project creates an Apache Airflow DAG that fetches cryptocurrency market prices from CoinGecko every day, saves clean records to CSV, and prints a summary in the task logs.

## Architecture

```text
CoinGecko Public API
        |
        v
Airflow DAG: daily_crypto_price_etl
        |
        +-- fetch_and_save_prices
        |      - calls CoinGecko /coins/markets
        |      - validates and cleans records
        |      - writes CSV to ./data
        |
        v
print_price_summary
        - reads the generated CSV
        - prints row count, top coin, total market cap, and average price
```

## Project structure

```text
daily_crypto_price_etl_dag/
├── dags/
│   └── daily_crypto_price_etl.py
├── data/
│   └── .gitkeep
├── logs/
│   └── .gitkeep
├── plugins/
│   └── .gitkeep
├── tests/
│   └── test_dag_functions.py
├── docker-compose.yml
├── requirements.txt
├── run_local_test.py
└── README.md
```

## Step 1: Setup Airflow

Install Docker Desktop first, then run these commands from the project folder.

```bash
docker compose up airflow-init
```

Then start the Airflow webserver and scheduler:

```bash
docker compose up -d airflow-webserver airflow-scheduler
```

Open Airflow:

```text
http://localhost:8080
```

Login:

```text
Username: airflow
Password: airflow
```

## Step 2: Create DAG file

The DAG file is already created here:

```text
dags/daily_crypto_price_etl.py
```

The DAG ID is:

```text
daily_crypto_price_etl
```

Schedule:

```text
@daily
```

Main tasks:

```text
fetch_and_save_prices >> print_price_summary
```

The CSV files are saved in:

```text
data/crypto_prices_YYYYMMDDTHHMMSSZ.csv
```

## Step 3: Run the DAG

### Option A: Run from the Airflow UI

1. Open `http://localhost:8080`.
2. Find `daily_crypto_price_etl`.
3. Toggle the DAG on.
4. Click the play button.
5. Open task logs for `print_price_summary` to see the summary.

### Option B: Run from the command line

```bash
docker compose exec airflow-scheduler airflow dags trigger daily_crypto_price_etl
```

Check DAG runs:

```bash
docker compose exec airflow-scheduler airflow dags list-runs -d daily_crypto_price_etl
```

Check generated CSV files:

```bash
ls -lh data
```

## Local offline validation

Run the local deterministic test script without starting Airflow:

```bash
python run_local_test.py
```

Run Python tests:

```bash
python -m pytest tests -q
```

## Expected summary output

The Airflow task logs will include output similar to this:

```text
Daily Crypto Price Summary
CSV file: /opt/airflow/data/crypto_prices_20260614T120000Z.csv
Rows saved: 5
Top coin by market cap: Bitcoin (BTC)
Total market cap USD: 1,790,000,000,000.00
Average price USD: 14,560.00000000
```

## Stop the project

```bash
docker compose down
```

To remove the Airflow metadata database volume too:

```bash
docker compose down -v
```
