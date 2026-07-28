from __future__ import annotations

import requests
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from pendulum import datetime, now
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


COMPANIES_URL = "https://nepalipaisa.com/api/GetCompanies"
SHARE_PRICE_URL = "https://nepalipaisa.com/api/GetTodaySharePrice"

# nepalipaisa rejects non-browser clients (405/403) without these.
API_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://nepalipaisa.com/",
    "X-Requested-With": "XMLHttpRequest",
}

POSTGRES_CONN_ID = "postgres_dwh"
RAW_SCHEMA = "raw"
COMPANIES_TABLE = "companies"
SHARE_PRICE_TABLE = "share_prices"
SHARE_SUMMARY_TABLE = "share_summary"


@dag(
    dag_id="companies_ingestion",
    schedule="50 11 * * *",
    start_date=datetime(2025, 7, 11, tz="Asia/Kathmandu"),
    catchup=False,
    tags=["ingestion", "nepalipaisa"],
)
def companies_ingestion():
    @task
    def fetch_companies() -> list[dict]:
        resp = requests.post(
            COMPANIES_URL,
            json=[],
            timeout=60,
            headers=API_HEADERS,
        )
        resp.raise_for_status()
        payload = resp.json()

        companies = payload.get("result", [])
        if not companies:
            raise ValueError(f"GetCompanies returned no rows (message={payload.get('message')!r})")

        print(f"Fetched {len(companies)} companies from {COMPANIES_URL}")
        return companies

    @task
    def load_companies(companies: list[dict]) -> int:
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        hook.run(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA};")
        hook.run(
            f"""
            CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{COMPANIES_TABLE} (
                company_id   INTEGER,
                company_name TEXT,
                stock_symbol TEXT,
                sector_id    INTEGER,
                sector_name  TEXT,
                _loaded_at   TIMESTAMPTZ DEFAULT now()
            );
            """
        )
        hook.run(f"TRUNCATE TABLE {RAW_SCHEMA}.{COMPANIES_TABLE};")

        rows = [
            (
                c.get("companyId"),
                c.get("companyName"),
                c.get("stockSymbol"),
                c.get("sectorId"),
                c.get("sectorName"),
            )
            for c in companies
        ]
        hook.insert_rows(
            table=f"{RAW_SCHEMA}.{COMPANIES_TABLE}",
            rows=rows,
            target_fields=["company_id", "company_name", "stock_symbol", "sector_id", "sector_name"],
            commit_every=500,
        )

        print(f"Loaded {len(rows)} rows into {RAW_SCHEMA}.{COMPANIES_TABLE}")
        return len(rows)

  
    @task
    def fetch_share_prices(**context) -> dict:
        dag_run = context.get("dag_run")
        trade_date = (dag_run.conf or {}).get("trade_date") if dag_run else None
        trade_date = trade_date or context["ds"] 

        resp = requests.get(
            SHARE_PRICE_URL,
            params={"stockSymbol": "", "tradeDate": trade_date},
            timeout=60,
            headers=API_HEADERS,
        )
        resp.raise_for_status()
        result = resp.json().get("result") or {}

        stocks = result.get("stocks", [])
        summary = result.get("summary") or {}
        print(f"Fetched {len(stocks)} share-price rows + summary for requested tradeDate={trade_date}")
        # The summary has no date of its own; tag it with the actual trade date
        # from the stocks (falls back to the requested date when the market is closed).
        actual_trade_dates = sorted({s.get("tradeDate") for s in stocks if s.get("tradeDate")})
        summary_trade_date = actual_trade_dates[-1] if actual_trade_dates else trade_date

        return {"stocks": stocks, "summary": summary, "summary_trade_date": summary_trade_date}

    @task
    def load_share_prices(data: dict) -> int:
        stocks = data.get("stocks", [])
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        hook.run(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA};")
        hook.run(
            f"""
            CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{SHARE_PRICE_TABLE} (
                stock_symbol       TEXT,
                company_name       TEXT,
                no_of_transactions INTEGER,
                max_price          NUMERIC,
                min_price          NUMERIC,
                opening_price      NUMERIC,
                closing_price      NUMERIC,
                amount             NUMERIC,
                previous_closing   NUMERIC,
                difference_rs      NUMERIC,
                percent_change     NUMERIC,
                volume             BIGINT,
                ltv                NUMERIC,
                as_of_date         TIMESTAMP,
                as_of_date_string  TEXT,
                trade_date         DATE,
                data_type          TEXT,
                _loaded_at         TIMESTAMPTZ DEFAULT now()
            );
            """
        )

        if not stocks:
            print("No share-price rows returned (non-trading day?) — nothing to load.")
            return 0

        # Idempotent reload: clear any rows for the trade dates we're about to insert,
        # then insert. Lets the table accumulate history across days while staying re-runnable.
        trade_dates = sorted({s.get("tradeDate") for s in stocks if s.get("tradeDate")})
        for td in trade_dates:
            hook.run(
                f"DELETE FROM {RAW_SCHEMA}.{SHARE_PRICE_TABLE} WHERE trade_date = %s;",
                parameters=(td,),
            )

        rows = [
            (
                s.get("stockSymbol"),
                s.get("companyName"),
                s.get("noOfTransactions"),
                s.get("maxPrice"),
                s.get("minPrice"),
                s.get("openingPrice"),
                s.get("closingPrice"),
                s.get("amount"),
                s.get("previousClosing"),
                s.get("differenceRs"),
                s.get("percentChange"),
                s.get("volume"),
                s.get("ltv"),
                s.get("asOfDate"),
                s.get("asOfDateString"),
                s.get("tradeDate"),
                s.get("dataType"),
            )
            for s in stocks
        ]
        hook.insert_rows(
            table=f"{RAW_SCHEMA}.{SHARE_PRICE_TABLE}",
            rows=rows,
            target_fields=[
                "stock_symbol",
                "company_name",
                "no_of_transactions",
                "max_price",
                "min_price",
                "opening_price",
                "closing_price",
                "amount",
                "previous_closing",
                "difference_rs",
                "percent_change",
                "volume",
                "ltv",
                "as_of_date",
                "as_of_date_string",
                "trade_date",
                "data_type",
            ],
            commit_every=500,
        )

        print(f"Loaded {len(rows)} rows into {RAW_SCHEMA}.{SHARE_PRICE_TABLE} for trade dates {trade_dates}")
        return len(rows)

    @task
    def load_share_summary(data: dict) -> int:
        summary = data.get("summary") or {}
        trade_date = data.get("summary_trade_date")

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        hook.run(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA};")
        hook.run(
            f"""
            CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{SHARE_SUMMARY_TABLE} (
                trade_date   DATE,
                total_amount NUMERIC,
                total_shares BIGINT,
                total_txns   INTEGER,
                _loaded_at   TIMESTAMPTZ DEFAULT now()
            );
            """
        )

        if not summary or trade_date is None:
            print("No market summary returned (non-trading day?) — nothing to load.")
            return 0

        # Idempotent: one row per trade_date.
        hook.run(
            f"DELETE FROM {RAW_SCHEMA}.{SHARE_SUMMARY_TABLE} WHERE trade_date = %s;",
            parameters=(trade_date,),
        )
        hook.insert_rows(
            table=f"{RAW_SCHEMA}.{SHARE_SUMMARY_TABLE}",
            rows=[
                (
                    trade_date,
                    summary.get("totalAmount"),
                    summary.get("totalShares"),
                    summary.get("totalTxns"),
                )
            ],
            target_fields=["trade_date", "total_amount", "total_shares", "total_txns"],
        )

        print(f"Loaded market summary into {RAW_SCHEMA}.{SHARE_SUMMARY_TABLE} for trade_date {trade_date}")
        return 1

    companies = fetch_companies()
    load_companies(companies)

    share_data = fetch_share_prices()
    load_share_prices(share_data)
    summary_task = load_share_summary(share_data)

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_pipeline",
        trigger_dag_id="dbt_pipeline",
    )

    summary_task >> trigger_dbt


dag = companies_ingestion()
