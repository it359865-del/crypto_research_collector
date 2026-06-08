"""Settlement tracker — records completed market results."""

from __future__ import annotations

import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import aiohttp

from collector.config import CollectorConfig
from collector.models import SettlementRecord

logger = logging.getLogger(__name__)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS settlements (
    market_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    strike_price REAL,
    settlement_price REAL,
    market_result TEXT NOT NULL,
    start_time TEXT,
    end_time TEXT,
    settled_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS discovered_markets (
    market_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    question TEXT,
    strike_price REAL,
    start_time TEXT,
    end_time TEXT,
    discovered_at TEXT NOT NULL
);
"""


class SettlementTracker:
    """Tracks market settlements and records final results.

    Uses SQLite for persistent state across restarts.
    Checks Polymarket crypto-price API for settlement data.
    """

    def __init__(self, config: CollectorConfig) -> None:
        self.config = config
        self.db_path = Path(config.database.path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self) -> None:
        """Initialize SQLite database."""
        conn = sqlite3.connect(str(self.db_path))
        conn.executescript(SCHEMA_SQL)
        conn.commit()
        conn.close()

    def _get_conn(self) -> sqlite3.Connection:
        """Get a SQLite connection (creates new one each time for thread safety)."""
        return sqlite3.connect(str(self.db_path))

    def is_settled(self, market_id: str) -> bool:
        """Check if a market has already been recorded as settled."""
        conn = self._get_conn()
        try:
            row = conn.execute(
                "SELECT 1 FROM settlements WHERE market_id = ?", (market_id,)
            ).fetchone()
            return row is not None
        finally:
            conn.close()

    def record_settlement(self, record: SettlementRecord) -> None:
        """Record a market settlement."""
        conn = self._get_conn()
        try:
            conn.execute(
                """INSERT OR REPLACE INTO settlements
                   (market_id, symbol, strike_price, settlement_price,
                    market_result, start_time, end_time, settled_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    record.market_id,
                    record.symbol,
                    record.strike_price,
                    record.settlement_price,
                    record.market_result,
                    record.start_time.isoformat() if record.start_time else None,
                    record.end_time.isoformat() if record.end_time else None,
                    record.settled_at.isoformat(),
                ),
            )
            conn.commit()
            logger.info(
                "Market settled: %s %s %s -> %s",
                record.symbol,
                record.market_id,
                record.strike_price,
                record.market_result,
            )
        finally:
            conn.close()

    def record_discovered(self, market_info: dict) -> None:
        """Record a newly discovered market."""
        conn = self._get_conn()
        try:
            conn.execute(
                """INSERT OR IGNORE INTO discovered_markets
                   (market_id, symbol, question, strike_price,
                    start_time, end_time, discovered_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    market_info.get("market_id", ""),
                    market_info.get("symbol", ""),
                    market_info.get("question", ""),
                    market_info.get("strike_price"),
                    market_info["start_time"].isoformat() if market_info.get("start_time") else None,
                    market_info["end_time"].isoformat() if market_info.get("end_time") else None,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            conn.commit()
        finally:
            conn.close()

    async def check_and_settle(
        self,
        market_info: dict,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> Optional[SettlementRecord]:
        """Check if a market has ended and record its settlement.

        Uses Polymarket crypto-price API to get closePrice.
        Only settles markets that ended at least 10 seconds ago
        (to allow settlement data to propagate).
        """
        market_id = market_info.get("market_id", "")
        if not market_id or self.is_settled(market_id):
            return None

        end_time = market_info.get("end_time")
        if end_time is None:
            return None

        # Normalize end_time to UTC-aware datetime
        if end_time.tzinfo:
            end_aware = end_time
        else:
            end_aware = end_time.replace(tzinfo=timezone.utc)

        now = datetime.now(timezone.utc)

        # Market hasn't ended yet
        if now < end_aware:
            return None

        # Market just ended — give it at least 10s for settlement to propagate
        if (now - end_aware).total_seconds() < 10:
            return None

        symbol = market_info.get("symbol", "")
        strike = market_info.get("strike_price")
        start_time = market_info.get("start_time")

        # Fetch close price from Polymarket crypto-price API
        close_price = None
        close_session = session or aiohttp.ClientSession()

        try:
            if close_session and symbol and start_time and end_time:
                close_price = await self._fetch_close_price(
                    close_session, symbol, start_time, end_time
                )
        except Exception as exc:
            logger.debug("Failed to fetch close price for %s: %s", market_id, exc)
        finally:
            if session is None and close_session:
                await close_session.close()

        # Determine result
        market_result = "UNKNOWN"
        if close_price is not None and strike is not None and strike != 0:
            market_result = "YES_WIN" if close_price > strike else "NO_WIN"

        record = SettlementRecord(
            symbol=symbol,
            market_id=market_id,
            strike_price=strike,
            settlement_price=close_price,
            market_result=market_result,
            start_time=start_time,
            end_time=end_aware,
        )
        self.record_settlement(record)
        return record

    async def _fetch_close_price(
        self,
        session: aiohttp.ClientSession,
        symbol: str,
        start_time: datetime,
        end_time: datetime,
    ) -> Optional[float]:
        """Fetch close/settlement price from Polymarket API."""
        url = "https://polymarket.com/api/crypto/crypto-price"
        start_str = start_time.isoformat().replace("+00:00", "Z")
        end_str = end_time.isoformat().replace("+00:00", "Z")

        params = {
            "symbol": symbol.upper(),
            "eventStartTime": start_str,
            "variant": "fiveminute",
            "endDate": end_str,
        }
        try:
            async with session.get(
                url,
                params=params,
                timeout=aiohttp.ClientTimeout(total=self.config.polymarket.request_timeout_seconds),
                headers={"Accept": "application/json"},
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if isinstance(data, dict):
                        close_price = data.get("closePrice")
                        if close_price is not None:
                            return float(close_price)
        except Exception:
            pass

        return None

    def close(self) -> None:
        """Close database connection."""
        if self._conn:
            self._conn.close()
            self._conn = None
