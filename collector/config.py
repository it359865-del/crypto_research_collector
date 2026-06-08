"""Configuration management for the collector."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml
from dotenv import load_dotenv

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent / "settings.yaml"

# Coins we research
RESEARCH_SYMBOLS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "HYPE")

# Binance spot tickers
BINANCE_SPOT_TICKERS: dict[str, str] = {
    "BTC": "BTCUSDT",
    "ETH": "ETHUSDT",
    "SOL": "SOLUSDT",
    "XRP": "XRPUSDT",
    "DOGE": "DOGEUSDT",
    "BNB": "BNBUSDT",
}

# Binance USDM futures tickers (for coins without spot USDT pairs)
BINANCE_FUTURES_TICKERS: dict[str, str] = {
    "HYPE": "HYPEUSDT",
}


@dataclass
class BinanceConfig:
    spot_base_url: str = "https://api.binance.com"
    futures_base_url: str = "https://fapi.binance.com"
    ws_spot_url: str = "wss://stream.binance.com:9443"
    ws_futures_url: str = "wss://fstream.binance.com:9443"
    symbols: dict[str, str] = field(default_factory=lambda: dict(BINANCE_SPOT_TICKERS))
    futures_symbols: dict[str, str] = field(default_factory=lambda: dict(BINANCE_FUTURES_TICKERS))


@dataclass
class PolymarketConfig:
    clob_base_url: str = "https://clob.polymarket.com"
    gamma_base_url: str = "https://gamma-api.polymarket.com"
    gamma_five_minute_tag_id: int = 102892
    gamma_discovery_limit: int = 100
    gamma_discovery_pages: int = 10
    request_timeout_seconds: float = 5.0


@dataclass
class SnapshotConfig:
    interval_seconds: float = 1.0
    market_rediscovery_seconds: float = 60.0


@dataclass
class VolatilityConfig:
    windows: list[int] = field(default_factory=lambda: [30, 60, 300])
    min_observations: int = 3


@dataclass
class JumpConfig:
    threshold_pct: float = 0.05


@dataclass
class CsvConfig:
    buffer_size: int = 100
    buffer_seconds: float = 10.0
    daily_rotation: bool = True


@dataclass
class DatabaseConfig:
    path: str = "data/markets.db"


@dataclass
class RunnerConfig:
    error_backoff_seconds: float = 5.0
    max_consecutive_errors: int = 10


@dataclass
class CollectorConfig:
    symbols: list[str] = field(default_factory=lambda: list(RESEARCH_SYMBOLS))
    binance: BinanceConfig = field(default_factory=BinanceConfig)
    polymarket: PolymarketConfig = field(default_factory=PolymarketConfig)
    snapshot: SnapshotConfig = field(default_factory=SnapshotConfig)
    volatility: VolatilityConfig = field(default_factory=VolatilityConfig)
    jump: JumpConfig = field(default_factory=JumpConfig)
    csv: CsvConfig = field(default_factory=CsvConfig)
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    runner: RunnerConfig = field(default_factory=RunnerConfig)
    data_dir: str = "./data"


def load_config(config_path: Optional[Path] = None) -> CollectorConfig:
    """Load configuration from YAML file with env overrides."""
    load_dotenv()

    config = CollectorConfig()

    path = config_path or DEFAULT_CONFIG_PATH
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            yaml_data: dict[str, Any] = yaml.safe_load(f) or {}

        if "symbols" in yaml_data:
            config.symbols = yaml_data["symbols"]

        if "binance" in yaml_data:
            b = yaml_data["binance"]
            config.binance = BinanceConfig(
                spot_base_url=b.get("spot_base_url", config.binance.spot_base_url),
                futures_base_url=b.get("futures_base_url", config.binance.futures_base_url),
                ws_spot_url=b.get("ws_spot_url", config.binance.ws_spot_url),
                ws_futures_url=b.get("ws_futures_url", config.binance.ws_futures_url),
                symbols=b.get("symbols", config.binance.symbols),
                futures_symbols=b.get("futures_symbols", config.binance.futures_symbols),
            )

        if "polymarket" in yaml_data:
            p = yaml_data["polymarket"]
            config.polymarket = PolymarketConfig(
                clob_base_url=p.get("clob_base_url", config.polymarket.clob_base_url),
                gamma_base_url=p.get("gamma_base_url", config.polymarket.gamma_base_url),
                gamma_five_minute_tag_id=p.get("gamma_five_minute_tag_id", config.polymarket.gamma_five_minute_tag_id),
                gamma_discovery_limit=p.get("gamma_discovery_limit", config.polymarket.gamma_discovery_limit),
                gamma_discovery_pages=p.get("gamma_discovery_pages", config.polymarket.gamma_discovery_pages),
                request_timeout_seconds=p.get("request_timeout_seconds", config.polymarket.request_timeout_seconds),
            )

        if "snapshot" in yaml_data:
            s = yaml_data["snapshot"]
            config.snapshot = SnapshotConfig(
                interval_seconds=s.get("interval_seconds", config.snapshot.interval_seconds),
                market_rediscovery_seconds=s.get("market_rediscovery_seconds", config.snapshot.market_rediscovery_seconds),
            )

        if "volatility" in yaml_data:
            v = yaml_data["volatility"]
            config.volatility = VolatilityConfig(
                windows=v.get("windows", config.volatility.windows),
                min_observations=v.get("min_observations", config.volatility.min_observations),
            )

        if "jump" in yaml_data:
            j = yaml_data["jump"]
            config.jump = JumpConfig(
                threshold_pct=j.get("threshold_pct", config.jump.threshold_pct),
            )

        if "csv" in yaml_data:
            c = yaml_data["csv"]
            config.csv = CsvConfig(
                buffer_size=c.get("buffer_size", config.csv.buffer_size),
                buffer_seconds=c.get("buffer_seconds", config.csv.buffer_seconds),
                daily_rotation=c.get("daily_rotation", config.csv.daily_rotation),
            )

        if "database" in yaml_data:
            d = yaml_data["database"]
            config.database = DatabaseConfig(
                path=d.get("path", config.database.path),
            )

        if "runner" in yaml_data:
            r = yaml_data["runner"]
            config.runner = RunnerConfig(
                error_backoff_seconds=r.get("error_backoff_seconds", config.runner.error_backoff_seconds),
                max_consecutive_errors=r.get("max_consecutive_errors", config.runner.max_consecutive_errors),
            )

    # Environment variable overrides
    data_dir = os.getenv("DATA_DIR")
    if data_dir:
        config.data_dir = data_dir
        config.database.path = os.path.join(data_dir, "markets.db")

    return config
