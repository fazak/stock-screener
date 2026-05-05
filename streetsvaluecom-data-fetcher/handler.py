import json
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import StringIO
from zoneinfo import ZoneInfo

import boto3
import pandas as pd
import requests
from botocore.config import Config


S3_BUCKET_NAME = "fattah-data"
S3_PREFIX = "raw/streetsvaluecom"
SV_BASE_URL = "https://streetsvalue.com/data-api"
STATEMENT_MAP = {
    "income": "income_statement",
    "balance": "full_balance_sheet",
    "cashflow": "cash_flow_statement"
}
SV_HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json"
}

s3_client = boto3.client("s3", config=Config(retries={'max_attempts': 5}))


def write_to_s3(data: dict, ticker: str, statement_key: str, bucket_name: str = S3_BUCKET_NAME,
                key_prefix: str = S3_PREFIX) -> str:
    """Write data to S3 bucket."""
    ts = datetime.now(tz=ZoneInfo("UTC"))
    ts_str = ts.strftime("%Y-%m-%dT%H:%M:%S")
    key = f"{key_prefix}/year={ts.year}/month={ts.month}/day={ts.day}/ticker={ticker}/{statement_key}/"\
          f"{ticker}_{statement_key}_{ts_str}.json"

    s3_client.put_object(
        Bucket=bucket_name,
        Key=key,
        Body=json.dumps(data),
        ContentType="application/json"
    )

    key_latest_metadata = f"{key_prefix}/latest/ticker={ticker}/METADATA_{statement_key}.json"
    latest_metadata = {
        "ticker": ticker,
        "s3_path": f"s3://{bucket_name}/{key}",
        "last_modified": ts_str
    }

    s3_client.put_object(
        Bucket=bucket_name,
        Key=key_latest_metadata,
        Body=json.dumps(latest_metadata)
    )

    return key

def get_tickers_base() -> list[str]:
    """Get tickers in S&P500 index and with current ratio >= 1.5 from finviz.com."""
    base_url = "https://finviz.com/screener.ashx?v=111&f=fa_curratio_o1.5,idx_sp500&ft=4&t="
    headers = {
      "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/118.0.0.0 Safari/537.36",
      "Accept-Language": "en-US,en;q=0.9",
    }

    all_dfs = []
    start = 0

    while True:
        # Finviz paginates every 20 rows → ?r=21, 41, 61, ...
        url = f"{base_url}&r={start+1}"
        print(f"Fetching: {url}")
        resp = requests.get(url, headers=headers)

        try:
          tables = pd.read_html(StringIO(resp.text))
          df = tables[-2]  # main data table
        except ValueError:
          print("No more data or blocked.")
          break

        if df.empty:
          break

        all_dfs.append(df)
        start += 20
        time.sleep(1)

    # Combine all pages
    final_df = pd.concat(all_dfs, ignore_index=True)
    print(f"Fetched {len(final_df)} stocks.")
    print(final_df.info())

    final_df["Ticker"] = final_df["Ticker"].str.replace("-", ".")

    return final_df["Ticker"].tolist()


def fetch_statement(ticker: str, statement_key: str, period: str = "Q", limit: int = 120) -> dict | None:
    """Fetch financial statements from streetsvalue.com."""
    endpoint = STATEMENT_MAP[statement_key]
    url = f"{SV_BASE_URL}/{endpoint}/{ticker}"

    params = {
        "period": period,
        "limit": limit
    }

    try:
        res = requests.get(url, headers=SV_HEADERS, params=params, timeout=30)
        res.raise_for_status()
        return res.json()

    except Exception as e:
        print(f"[ERROR] {ticker}-{statement_key}: {e}")
        return None


def fetch_financials(ticker: str, period: str = "Q", limit: int = 120):
    """Driver function to process fetch and transform raw data."""
    for statement_key in STATEMENT_MAP.keys():
        raw_data = fetch_statement(ticker, statement_key, period, limit)

        if raw_data:
            write_to_s3(raw_data, ticker, statement_key)


def run_fetch(event, context):
    tickers = get_tickers_base()

    start = time.perf_counter()

    results = []

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = {
            executor.submit(fetch_financials, ticker, "Q", 120): ticker
            for ticker in tickers
        }

        for future in as_completed(futures):
            ticker = futures[future]
            try:
                result = future.result()
                results.append((ticker, result))
            except Exception as e:
                print(f"[ERROR] {ticker}: {e}")

    end = time.perf_counter()

    lapse = end - start
    print(results)
    print(f"Time taken: {lapse:.2f} seconds")


if __name__ == "__main__":
    run_fetch(None, None)
