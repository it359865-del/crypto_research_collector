"""Auto-discover Polymarket 5-minute crypto markets via Gamma API."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from typing import Any, Optional

import aiohttp

from collector.config import CollectorConfig

logger = logging.getLogger(__name__)

SYMBOL_ALIASES: dict[str, tuple[str, ...]] = {
    "BTC": ("BTC", "BITCOIN"),
    "ETH": ("ETH", "ETHEREUM"),
    "SOL": ("SOL", "SOLANA"),
    "XRP": ("XRP", "RIPPLE"),
    "DOGE": ("DOGE", "DOGECOIN"),
    "HYPE": ("HYPE", "HYPERLIQUID"),
    "BNB": ("BNB", "BINANCE"),
}


def _extract_symbol(*texts: str) -> Optional[str]:
    """Extract coin symbol from text blobs."""
    blob = " ".join(texts).upper()
    for symbol, aliases in SYMBOL_ALIASES.items():
        for alias in aliases:
            if re.search(rf"(?<![A-Z0-9]){re.escape(alias)}(?![A-Z0-9])", blob):
                return symbol
    return None


def _is_five_minute_market(*texts: str) -> bool:
    """Check if a market is a 5-minute crypto market."""
    blob = " ".join(texts).lower()
    return bool(
        re.search(r"\b5\s*(?:m|min|minute|minutes)\b", blob)
        or "updown-5m" in blob
        or "5m" in blob
    )


def _extract_strike_price(*texts: str) -> Optional[float]:
    """Extract strike/target price from market text."""
    joined = " ".join(t for t in texts if t)
    patterns = [
        r"(?:above|below|price of|target(?: price)?|at)\s+\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
        r"\$\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
    ]
    for pattern in patterns:
        match = re.search(pattern, joined, re.IGNORECASE)
        if match:
            try:
                return float(match.group(1).replace(",", ""))
            except ValueError:
                continue
    return None


def _parse_datetime(value: Any) -> Optional[datetime]:
    """Parse datetime from various formats."""
    if not value:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        text = value.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(text)
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


def _loads_maybe_json(value: Any) -> Any:
    """Try to parse JSON string values."""
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("[") or text.startswith("{"):
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return value
    return value


def _extract_token_pair(market: dict[str, Any]) -> tuple[Optional[str], Optional[str]]:
    """Extract UP/DOWN token IDs from market data."""
    tokens = _loads_maybe_json(
        market.get("clobTokenIds")
        or market.get("clobTokenIDs")
        or market.get("clob_token_ids")
    )
    outcomes = _loads_maybe_json(market.get("outcomes"))
    if not isinstance(tokens, list) or len(tokens) < 2:
        return None, None
    if isinstance(outcomes, list) and len(outcomes) >= 2:
        mapping = {
            str(o).strip().lower(): str(tokens[i])
            for i, o in enumerate(outcomes[: len(tokens)])
        }
        up = mapping.get("up") or mapping.get("yes") or str(tokens[0])
        down = mapping.get("down") or mapping.get("no") or str(tokens[1])
        return up, down
    return str(tokens[0]), str(tokens[1])


async def _fetch_crypto_price(
    session: aiohttp.ClientSession,
    base_url: str,
    symbol: str,
    start_time: Optional[datetime],
    end_time: Optional[datetime],
    timeout: float = 5.0,
) -> Optional[float]:
    """Fetch strike/open price from Polymarket crypto-price API."""
    if not start_time or not end_time:
        return None

    url = f"{base_url.rstrip('/')}/api/crypto/crypto-price"
    # Format timestamps as ISO 8601 with Z suffix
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
            timeout=aiohttp.ClientTimeout(total=timeout),
            headers={"Accept": "application/json"},
        ) as resp:
            if resp.status == 200:
                data = await resp.json()
                if isinstance(data, dict):
                    price = data.get("openPrice")
                    if price is not None:
                        return float(price)
    except Exception as exc:
        logger.debug("crypto-price API failed for %s: %s", symbol, exc)

    return None


class MarketDiscovery:
    """Discover active Polymarket 5-minute crypto markets."""

    def __init__(self, config: CollectorConfig) -> None:
        self.config = config
        self.gamma_url = config.polymarket.gamma_base_url.rstrip("/")
        self.tag_id = config.polymarket.gamma_five_minute_tag_id
        self.limit = config.polymarket.gamma_discovery_limit
        self.pages = config.polymarket.gamma_discovery_pages
        self.timeout = config.polymarket.request_timeout_seconds
        self.target_symbols = set(config.symbols)

    async def discover(self) -> list[dict[str, Any]]:
        """
        Discover near-term 5-minute markets for research symbols.

        Only returns markets that are:
        - Currently active (started and not yet ended), OR
        - Starting within the next 10 minutes

        This filters out far-future markets where strike price is unknown.
        """
        events = await self._fetch_events()
        now = datetime.now(timezone.utc)
        markets: list[dict[str, Any]] = []

        async with aiohttp.ClientSession() as session:
            for event in events:
                event_markets = event.get("markets") or []
                if not isinstance(event_markets, list):
                    continue

                for market in event_markets:
                    if not isinstance(market, dict):
                        continue

                    info = await self._parse_market(
                        session, event, market
                    )
                    if not info:
                        continue

                    # Time-based filtering: only near-term markets
                    start_time = info.get("start_time")
                    end_time = info.get("end_time")

                    # If start_time missing, compute from end_time (5-min market = 300s before end)
                    if not start_time and end_time:
                        from datetime import timedelta
                        start_time = end_time - timedelta(seconds=300)
                        info["start_time"] = start_time

                    if start_time and end_time:
                        # Ensure timezone-aware
                        start_aware = (
                            start_time if start_time.tzinfo
                            else start_time.replace(tzinfo=timezone.utc)
                        )
                        end_aware = (
                            end_time if end_time.tzinfo
                            else end_time.replace(tzinfo=timezone.utc)
                        )

                        # Is currently active?
                        is_active = start_aware <= now < end_aware

                        # Is starting soon (within 10 minutes)?
                        starts_soon = (
                            now < start_aware
                            and (start_aware - now).total_seconds() <= 600
                        )

                        if not is_active and not starts_soon:
                            continue

                        # Try to get strike price from API for any market
                        # (Polymarket pre-publishes openPrice for scheduled markets)
                        if info.get("strike_price") is None:
                            strike = await _fetch_crypto_price(
                                session,
                                "https://polymarket.com",
                                info["symbol"],
                                start_time,
                                end_time,
                                self.timeout,
                            )
                            if strike:
                                info["strike_price"] = strike

                    markets.append(info)

        # Sort by end_time (earliest first), then symbol
        markets.sort(key=lambda m: (
            m.get("end_time") or datetime.max.replace(tzinfo=timezone.utc),
            m.get("symbol", ""),
        ))
        return markets

    async def _fetch_events(self) -> list[dict[str, Any]]:
        """Fetch events from Gamma API across multiple pages."""
        all_events: list[dict[str, Any]] = []
        seen_ids: set[str] = set()

        headers = {
            "User-Agent": "CryptoResearchCollector/1.0",
            "Accept": "application/json",
        }

        async with aiohttp.ClientSession(headers=headers) as session:
            for page in range(self.pages):
                offset = page * self.limit
                params = {
                    "active": "true",
                    "closed": "false",
                    "limit": str(self.limit),
                    "offset": str(offset),
                    "tag_id": str(self.tag_id),
                }
                try:
                    async with session.get(
                        f"{self.gamma_url}/events",
                        params=params,
                        timeout=aiohttp.ClientTimeout(total=self.timeout),
                    ) as resp:
                        if resp.status != 200:
                            logger.warning(
                                "Gamma API returned %d (page %d)", resp.status, page
                            )
                            break
                        data = await resp.json()
                except Exception as exc:
                    logger.error("Gamma API request failed (page %d): %s", page, exc)
                    break

                if not isinstance(data, list) or not data:
                    break

                for event in data:
                    eid = str(event.get("id"))
                    if eid not in seen_ids:
                        seen_ids.add(eid)
                        all_events.append(event)

        logger.info("Discovered %d events with 5-min tag", len(all_events))
        return all_events

    async def _parse_market(
        self,
        session: aiohttp.ClientSession,
        event: dict[str, Any],
        market: dict[str, Any],
    ) -> Optional[dict[str, Any]]:
        """Parse a single market from Gamma API response."""
        question = str(
            market.get("question")
            or market.get("title")
            or market.get("marketTitle")
            or event.get("title", "")
        )
        event_title = str(event.get("title", ""))
        slug_text = " ".join(
            str(v or "")
            for v in [event.get("slug"), market.get("slug")]
        )

        # Must be 5-minute market
        if not _is_five_minute_market(question, event_title, slug_text):
            return None

        # Must be one of our research symbols
        symbol = _extract_symbol(question, event_title, slug_text)
        if symbol not in self.target_symbols:
            return None

        # Extract token IDs
        up_token, down_token = _extract_token_pair(market)
        if not up_token or not down_token:
            logger.debug("Skipping %s market: missing token IDs", symbol)
            return None

        market_id = str(market.get("id", ""))
        if not market_id:
            return None

        # Parse times
        start_time = _parse_datetime(
            market.get("eventStartTime")
            or event.get("startTime")
            or event.get("startDate")
        )
        end_time = _parse_datetime(
            market.get("endDate")
            or market.get("endDateIso")
            or event.get("endDate")
        )

        # Extract strike price from question text
        description = str(market.get("description", ""))
        strike = _extract_strike_price(question, description)

        # NOTE: For currently-active markets, strike price will be
        # fetched from crypto-price API in the discover() method.
        # Future markets won't have a strike price until they start.

        # Extract resolution source (critical: tells us what oracle settles this market)
        resolution_source = (
            market.get("resolutionSource")
            or event.get("resolutionSource")
            or ""
        )

        return {
            "symbol": symbol,
            "market_id": market_id,
            "question": question,
            "condition_id": market.get("conditionId") or market.get("condition_id"),
            "token_id_up": up_token,
            "token_id_down": down_token,
            "strike_price": strike,
            "start_time": start_time,
            "end_time": end_time,
            "event_slug": event.get("slug"),
            "resolution_source": resolution_source,
            "accepting_orders": bool(
                market.get("acceptingOrders", market.get("accepting_orders", True))
            ),
        }
