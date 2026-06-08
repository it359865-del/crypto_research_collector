"""Polymarket CLOB orderbook client — fetches UP/DOWN token orderbooks."""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

import aiohttp

from collector.config import CollectorConfig
from collector.models import MarketOrderbook, OrderbookLevel, TokenOrderbook

logger = logging.getLogger(__name__)


class OrderbookClient:
    """Async client for Polymarket CLOB orderbook data."""

    def __init__(self, config: CollectorConfig) -> None:
        self.base_url = config.polymarket.clob_base_url.rstrip("/")
        self.timeout = config.polymarket.request_timeout_seconds

    async def fetch_orderbook(self, token_id: str) -> Optional[TokenOrderbook]:
        """Fetch the orderbook for a single token ID.

        Endpoint: GET /book?token_id=TOKEN_ID
        """
        url = f"{self.base_url}/book"
        params = {"token_id": token_id}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    url,
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=self.timeout),
                    headers={"Accept": "application/json"},
                ) as resp:
                    if resp.status != 200:
                        logger.debug(
                            "CLOB /book returned %d for token %s",
                            resp.status, token_id,
                        )
                        return None
                    data = await resp.json()
        except asyncio.TimeoutError:
            logger.debug("CLOB /book timeout for token %s", token_id)
            return None
        except Exception as exc:
            logger.debug("CLOB /book error for token %s: %s", token_id, exc)
            return None

        return self._parse_orderbook(token_id, data)

    async def fetch_market_orderbook(
        self,
        token_id_up: str,
        token_id_down: str,
        market_id: str,
        symbol: str,
    ) -> Optional[MarketOrderbook]:
        """Fetch combined orderbook for a market (UP + DOWN tokens)."""
        up_book = await self.fetch_orderbook(token_id_up)
        down_book = await self.fetch_orderbook(token_id_down)

        if up_book is None and down_book is None:
            return None

        if up_book is None:
            up_book = TokenOrderbook(token_id=token_id_up)
        if down_book is None:
            down_book = TokenOrderbook(token_id=token_id_down)

        return MarketOrderbook(
            market_id=market_id,
            symbol=symbol,
            up=up_book,
            down=down_book,
        )

    async def fetch_all_orderbooks(
        self,
        markets: list[dict],
    ) -> dict[str, MarketOrderbook]:
        """Fetch orderbooks for all active markets concurrently.

        Args:
            markets: List of market info dicts (from MarketDiscovery)

        Returns:
            Dict mapping market_id -> MarketOrderbook
        """
        tasks = []
        for m in markets:
            up_token = m.get("token_id_up")
            down_token = m.get("token_id_down")
            market_id = m.get("market_id", "")
            symbol = m.get("symbol", "")

            if up_token and down_token and market_id:
                tasks.append(
                    self.fetch_market_orderbook(
                        up_token, down_token, market_id, symbol
                    )
                )

        results = await asyncio.gather(*tasks, return_exceptions=True)

        orderbooks: dict[str, MarketOrderbook] = {}
        for result in results:
            if isinstance(result, MarketOrderbook):
                orderbooks[result.market_id] = result
            elif isinstance(result, Exception):
                logger.debug("Orderbook fetch exception: %s", result)

        return orderbooks

    @staticmethod
    def _parse_orderbook(
        token_id: str, data: dict
    ) -> TokenOrderbook:
        """Parse raw CLOB orderbook response into TokenOrderbook."""
        bids = []
        asks = []

        for bid_data in data.get("bids", []) or []:
            try:
                bids.append(
                    OrderbookLevel(
                        price=float(bid_data["price"]),
                        size=float(bid_data["size"]),
                    )
                )
            except (KeyError, ValueError, TypeError):
                continue

        for ask_data in data.get("asks", []) or []:
            try:
                asks.append(
                    OrderbookLevel(
                        price=float(ask_data["price"]),
                        size=float(ask_data["size"]),
                    )
                )
            except (KeyError, ValueError, TypeError):
                continue

        return TokenOrderbook(token_id=token_id, bids=bids, asks=asks)
