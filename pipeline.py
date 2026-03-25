"""
pipeline.py — Multi-Source REST API Data Integration Pipeline
API Data Integration | Anuprita Dhamale

Pulls from 3 public REST APIs, validates JSON schema,
transforms payloads, loads into PostgreSQL.
"""

import os
import json
import time
import logging
import requests
import pandas as pd
from datetime import datetime
from typing import Optional
from sqlalchemy import create_engine, text

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

DB_URL = os.getenv("DATABASE_URL", "postgresql://localhost:5432/api_warehouse")


# ── Base API Client ────────────────────────────────────────────────────────────

class APIClient:
    """Base client with retry logic, rate limiting, and error handling."""

    def __init__(self, base_url: str, api_key: Optional[str] = None,
                 retries: int = 3, backoff: float = 1.5):
        self.base_url = base_url
        self.api_key  = api_key
        self.retries  = retries
        self.backoff  = backoff
        self.session  = requests.Session()
        if api_key:
            self.session.headers.update({"Authorization": f"Bearer {api_key}"})

    def get(self, endpoint: str, params: dict = None) -> dict:
        url = f"{self.base_url}{endpoint}"
        for attempt in range(1, self.retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=10)
                resp.raise_for_status()
                return resp.json()
            except requests.exceptions.HTTPError as e:
                if resp.status_code == 429:   # rate limited
                    wait = self.backoff ** attempt
                    logger.warning(f"Rate limited. Waiting {wait:.1f}s...")
                    time.sleep(wait)
                elif attempt == self.retries:
                    raise
                else:
                    logger.warning(f"HTTP {resp.status_code} on attempt {attempt}. Retrying...")
                    time.sleep(self.backoff)
            except requests.exceptions.RequestException as e:
                if attempt == self.retries:
                    raise
                logger.warning(f"Request error on attempt {attempt}: {e}")
                time.sleep(self.backoff)


# ── API Connectors ─────────────────────────────────────────────────────────────

class OpenWeatherConnector(APIClient):
    """Pulls current weather + 5-day forecast for a list of cities."""
    BASE = "https://api.openweathermap.org/data/2.5"

    def __init__(self):
        super().__init__(self.BASE, api_key=os.getenv("OPENWEATHER_API_KEY"))

    def fetch_cities(self, cities: list[str]) -> pd.DataFrame:
        records = []
        for city in cities:
            try:
                data = self.get("/weather", params={"q": city, "units": "metric",
                                                     "appid": self.api_key})
                records.append({
                    "city":          data["name"],
                    "country":       data["sys"]["country"],
                    "temp_c":        data["main"]["temp"],
                    "feels_like_c":  data["main"]["feels_like"],
                    "humidity_pct":  data["main"]["humidity"],
                    "wind_mps":      data["wind"]["speed"],
                    "condition":     data["weather"][0]["description"],
                    "fetched_at":    datetime.utcnow(),
                })
                logger.info(f"  Weather fetched: {city}")
            except Exception as e:
                logger.error(f"  Failed to fetch weather for {city}: {e}")
        return pd.DataFrame(records)


class AlphaVantageConnector(APIClient):
    """Pulls daily stock data for a list of tickers."""
    BASE = "https://www.alphavantage.co/query"

    def __init__(self):
        super().__init__(self.BASE, api_key=os.getenv("ALPHAVANTAGE_API_KEY"))

    def fetch_daily(self, symbols: list[str]) -> pd.DataFrame:
        frames = []
        for symbol in symbols:
            try:
                data = self.get("", params={
                    "function":   "TIME_SERIES_DAILY",
                    "symbol":     symbol,
                    "outputsize": "compact",
                    "apikey":     self.api_key
                })
                ts = data.get("Time Series (Daily)", {})
                rows = []
                for date, vals in list(ts.items())[:30]:   # last 30 days
                    rows.append({
                        "symbol":     symbol,
                        "date":       date,
                        "open":       float(vals["1. open"]),
                        "high":       float(vals["2. high"]),
                        "low":        float(vals["3. low"]),
                        "close":      float(vals["4. close"]),
                        "volume":     int(vals["5. volume"]),
                        "fetched_at": datetime.utcnow(),
                    })
                frames.append(pd.DataFrame(rows))
                logger.info(f"  Stock fetched: {symbol}")
                time.sleep(12)   # Alpha Vantage free tier: 5 req/min
            except Exception as e:
                logger.error(f"  Failed to fetch {symbol}: {e}")

        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


class RestCountriesConnector(APIClient):
    """Pulls country reference data from REST Countries (no key needed)."""
    BASE = "https://restcountries.com/v3.1"

    def __init__(self):
        super().__init__(self.BASE)

    def fetch_all(self) -> pd.DataFrame:
        data = self.get("/all")
        records = []
        for c in data:
            records.append({
                "country_code":   c.get("cca2", ""),
                "country_name":   c.get("name", {}).get("common", ""),
                "region":         c.get("region", ""),
                "subregion":      c.get("subregion", ""),
                "population":     c.get("population", 0),
                "area_km2":       c.get("area", 0),
                "capital":        (c.get("capital") or [""])[0],
                "currency_codes": ",".join((c.get("currencies") or {}).keys()),
                "languages":      ",".join((c.get("languages") or {}).values())[:200],
                "fetched_at":     datetime.utcnow(),
            })
        logger.info(f"  Countries fetched: {len(records)}")
        return pd.DataFrame(records)


# ── Schema Validation ─────────────────────────────────────────────────────────

REQUIRED_COLUMNS = {
    "weather":   ["city", "country", "temp_c", "humidity_pct", "fetched_at"],
    "stocks":    ["symbol", "date", "close", "volume", "fetched_at"],
    "countries": ["country_code", "country_name", "population", "fetched_at"],
}

def validate_schema(df: pd.DataFrame, dataset: str) -> pd.DataFrame:
    required = REQUIRED_COLUMNS[dataset]
    missing  = set(required) - set(df.columns)
    if missing:
        raise ValueError(f"Schema validation failed for '{dataset}': missing {missing}")
    null_pct = df[required].isnull().sum().sum() / (len(df) * len(required)) * 100
    if null_pct > 10:
        logger.warning(f"  High null rate in {dataset}: {null_pct:.1f}%")
    return df


# ── Loader ─────────────────────────────────────────────────────────────────────

def load_to_postgres(df: pd.DataFrame, table: str):
    engine = create_engine(DB_URL)
    df.to_sql(table, engine, if_exists="replace", index=False, method="multi")
    logger.info(f"✅ Loaded {len(df):,} rows → {table}")


# ── Pipeline Runner ───────────────────────────────────────────────────────────

def run_pipeline():
    logger.info("🚀 Starting API Data Integration Pipeline")

    # 1. Countries (no API key needed — good for demo)
    logger.info("\n[1/3] Fetching country reference data...")
    countries_df = RestCountriesConnector().fetch_all()
    countries_df = validate_schema(countries_df, "countries")
    load_to_postgres(countries_df, "dim_countries")

    # 2. Weather (requires free OpenWeatherMap key)
    cities = ["San Jose", "New York", "Chicago", "London", "Toronto"]
    logger.info(f"\n[2/3] Fetching weather for {cities}...")
    weather_df = OpenWeatherConnector().fetch_cities(cities)
    if not weather_df.empty:
        weather_df = validate_schema(weather_df, "weather")
        load_to_postgres(weather_df, "fact_weather_snapshots")

    # 3. Stocks (requires free Alpha Vantage key)
    symbols = ["MSFT", "GOOGL", "AMZN"]
    logger.info(f"\n[3/3] Fetching stock data for {symbols}...")
    stocks_df = AlphaVantageConnector().fetch_daily(symbols)
    if not stocks_df.empty:
        stocks_df = validate_schema(stocks_df, "stocks")
        load_to_postgres(stocks_df, "fact_daily_stocks")

    logger.info("\n✅ Pipeline complete.")


if __name__ == "__main__":
    run_pipeline()
