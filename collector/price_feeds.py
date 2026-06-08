"""Multi-source price feed: Binance WS + Chainlink RTDS + REST fallback + Hyperliquid.

Architecture:
  - Binance WebSocket: exchange prices (spot + futures)
  - Chainlink RTDS WebSocket: oracle prices from Polymarket's Chainlink feed
  - Binance REST poller: fallback for ALL symbols
  - Hyperliquid REST: additional fallback for HYPE only

Tracks: exchange price/bid/ask + oracle price (Chainlink), with per-source provenance.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import websockets
from websockets.exceptions import ConnectionClosed

from collector.config import CollectorConfig

logger = logging.getLogger(__name__)

# How often the REST fallback polls (seconds)
REST_POLL_INTERVAL = 5.0


class PriceFeed:
    """Multi-source real-time price feed.

    WebSocket is primary (low latency). REST poller is backup (reliability).
    Hyperliquid is an additional source for HYPE.
    """

    def __init__(self, config: CollectorConfig) -> None:
        self.config = config
        # Exchange prices (Binance)
        self._prices: dict[str, float] = {}
        self._bids: dict[str, float] = {}
        self._asks: dict[str, float] = {}
        self._sources: dict[str, str] = {}  # e.g. "binance_spot", "hyperliquid"
        self._timestamps: dict[str, datetime] = {}
        # Oracle prices (Chainlink RTDS)
        self._oracle_prices: dict[str, float] = {}
        self._oracle_timestamps: dict[str, datetime] = {}
        self._oracle_sources: dict[str, str] = {}
        self._lock = asyncio.Lock()
        self._running = False
        self._tasks: list[asyncio.Task] = []

    @property
    def symbols(self) -> list[str]:
        return self.config.symbols

    # ── Getters ──
    def get_price(self, symbol: str) -> Optional[float]:
        return self._prices.get(symbol.upper())

    def get_bid(self, symbol: str) -> Optional[float]:
        return self._bids.get(symbol.upper())

    def get_ask(self, symbol: str) -> Optional[float]:
        return self._asks.get(symbol.upper())

    def get_source(self, symbol: str) -> Optional[str]:
        """Get which data source provided the latest price."""
        return self._sources.get(symbol.upper())

    def get_timestamp(self, symbol: str) -> Optional[datetime]:
        return self._timestamps.get(symbol.upper())

    def get_all_prices(self) -> dict[str, Optional[float]]:
        return {s: self._prices.get(s) for s in self.symbols}

    def get_all_sources(self) -> dict[str, Optional[str]]:
        return {s: self._sources.get(s) for s in self.symbols}

    def get_all_bids_asks(self) -> tuple[dict[str, Optional[float]], dict[str, Optional[float]]]:
        bids = {s: self._bids.get(s) for s in self.symbols}
        asks = {s: self._asks.get(s) for s in self.symbols}
        return bids, asks

    # ── Oracle (Chainlink) getters ──
    def get_oracle_price(self, symbol: str) -> Optional[float]:
        """Get the latest Chainlink oracle price (Polymarket settlement reference)."""
        return self._oracle_prices.get(symbol.upper())

    def get_oracle_timestamp(self, symbol: str) -> Optional[datetime]:
        return self._oracle_timestamps.get(symbol.upper())

    def get_oracle_source(self, symbol: str) -> Optional[str]:
        return self._oracle_sources.get(symbol.upper())

    def get_all_oracle_prices(self) -> dict[str, Optional[float]]:
        return {s: self._oracle_prices.get(s) for s in self.symbols}

    def get_all_oracle_sources(self) -> dict[str, Optional[str]]:
        return {s: self._oracle_sources.get(s) for s in self.symbols}

    async def update_ticker(
        self, symbol: str, price: float,
        bid: Optional[float] = None, ask: Optional[float] = None,
        source: str = "unknown",
    ) -> None:
        """Thread-safe ticker update."""
        async with self._lock:
            self._prices[symbol] = price
            if bid is not None:
                self._bids[symbol] = bid
            if ask is not None:
                self._asks[symbol] = ask
            self._sources[symbol] = source
            self._timestamps[symbol] = datetime.now(timezone.utc)

    async def update_oracle(
        self, symbol: str, price: float, source: str = "chainlink_rtds",
        ts: Optional[datetime] = None,
    ) -> None:
        """Thread-safe oracle price update (from Chainlink RTDS)."""
        async with self._lock:
            self._oracle_prices[symbol] = price
            self._oracle_sources[symbol] = source
            self._oracle_timestamps[symbol] = ts or datetime.now(timezone.utc)

    # ── Lifecycle ──
    async def start(self) -> None:
        """Start all price feeds: WebSocket + REST fallback."""
        self._running = True

        # === Layer 1: Binance WebSocket (primary) ===
        spot_symbols = []
        futures_symbols = []

        for sym in self.symbols:
            bin_sym = self.config.binance.symbols.get(sym)
            if bin_sym:
                spot_symbols.append((sym, bin_sym.lower()))
            else:
                fut_sym = self.config.binance.futures_symbols.get(sym)
                if fut_sym:
                    futures_symbols.append((sym, fut_sym.lower()))

        if spot_symbols:
            self._tasks.append(asyncio.create_task(
                self._run_spot_stream(spot_symbols), name="binance-spot-ws",
            ))

        if futures_symbols:
            self._tasks.append(asyncio.create_task(
                self._run_futures_stream(futures_symbols), name="binance-futures-ws",
            ))

        # === Layer 2: REST fallback poller (always runs) ===
        self._tasks.append(asyncio.create_task(
            self._run_rest_fallback(), name="rest-fallback",
        ))

        # === Layer 3: Chainlink RTDS (oracle prices) ===
        self._tasks.append(asyncio.create_task(
            self._run_chainlink_rtds(), name="chainlink-rtds",
        ))

        # === Layer 4: Hyperliquid for HYPE ===
        if "HYPE" in self.symbols:
            self._tasks.append(asyncio.create_task(
                self._run_hyperliquid_poller(), name="hyperliquid-hype",
            ))

        logger.info(
            "Price feed: %d spot WS, %d futures WS, Chainlink RTDS, REST fallback, Hyperliquid=%s",
            len(spot_symbols), len(futures_symbols),
            "HYPE" in self.symbols,
        )

    async def stop(self) -> None:
        """Stop all feeds."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("Price feed stopped")

    # ═══════════════════════════════════════════════════
    # Layer 1: Binance WebSocket (spot)
    # ═══════════════════════════════════════════════════
    async def _run_spot_stream(self, symbols: list[tuple[str, str]]) -> None:
        streams = [f"{ticker}@ticker" for _, ticker in symbols]
        stream_path = "/stream?streams=" + "/".join(streams)
        url = self.config.binance.ws_spot_url + stream_path
        ticker_to_symbol = {ticker: sym for sym, ticker in symbols}

        while self._running:
            try:
                async with websockets.connect(url, ping_interval=30, open_timeout=10) as ws:
                    logger.info("Binance spot WS connected (%d symbols)", len(symbols))
                    async for message in ws:
                        try:
                            data = json.loads(message)
                            stream_data = data.get("data", data)
                            ticker = stream_data.get("s", "").lower()
                            price_str = stream_data.get("c")
                            bid_str = stream_data.get("b")
                            ask_str = stream_data.get("a")

                            if ticker in ticker_to_symbol and price_str:
                                await self.update_ticker(
                                    ticker_to_symbol[ticker],
                                    float(price_str),
                                    float(bid_str) if bid_str else None,
                                    float(ask_str) if ask_str else None,
                                    source="binance_spot",
                                )
                        except (json.JSONDecodeError, ValueError, KeyError):
                            continue
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Binance spot WS: %s — reconnecting in 3s", exc)
            if self._running:
                await asyncio.sleep(3)

    # ═══════════════════════════════════════════════════
    # Layer 1b: Binance WebSocket (futures, for HYPE)
    # ═══════════════════════════════════════════════════
    async def _run_futures_stream(self, symbols: list[tuple[str, str]]) -> None:
        for sym, ticker in symbols:
            self._tasks.append(asyncio.create_task(
                self._run_single_futures_stream(sym, ticker),
                name=f"futures-ws-{sym}",
            ))

    async def _run_single_futures_stream(self, symbol: str, ticker: str) -> None:
        url = f"{self.config.binance.ws_futures_url}/ws/{ticker}@ticker"
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=30, open_timeout=10) as ws:
                    logger.info("Binance futures WS connected for %s", symbol)
                    async for message in ws:
                        try:
                            data = json.loads(message)
                            price_str = data.get("c")
                            bid_str = data.get("b")
                            ask_str = data.get("a")
                            if price_str:
                                await self.update_ticker(
                                    symbol, float(price_str),
                                    float(bid_str) if bid_str else None,
                                    float(ask_str) if ask_str else None,
                                    source="binance_futures",
                                )
                        except (json.JSONDecodeError, ValueError):
                            continue
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Binance futures WS %s: %s — reconnecting in 5s", symbol, exc)
            if self._running:
                await asyncio.sleep(5)

    # ═══════════════════════════════════════════════════
    # Layer 2: REST fallback (all symbols)
    # ═══════════════════════════════════════════════════
    async def _run_rest_fallback(self) -> None:
        """Poll Binance REST API as backup. Only updates if WS hasn't updated recently."""
        await asyncio.sleep(2)  # Let WS connect first
        while self._running:
            try:
                await self._poll_binance_rest()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("REST fallback error: %s", exc)
            await asyncio.sleep(REST_POLL_INTERVAL)

    async def _poll_binance_rest(self) -> None:
        """Poll Binance REST tickers. Only fills gaps where WS is missing."""
        async with aiohttp.ClientSession() as session:
            # Spot tickers
            for sym in self.config.symbols:
                # Skip if we have a recent (< 10s) update
                ts = self._timestamps.get(sym)
                if ts and (datetime.now(timezone.utc) - ts).total_seconds() < 10:
                    continue

                ticker = self.config.binance.symbols.get(sym)
                if ticker:
                    price, bid, ask = await self._fetch_spot_ticker(session, ticker)
                    if price is not None:
                        await self.update_ticker(sym, price, bid, ask, source="binance_spot_rest")
                        continue

                # Futures ticker as fallback for symbols without spot
                fut_ticker = self.config.binance.futures_symbols.get(sym)
                if fut_ticker:
                    price, bid, ask = await self._fetch_futures_ticker(session, fut_ticker)
                    if price is not None:
                        await self.update_ticker(sym, price, bid, ask, source="binance_futures_rest")

    async def _fetch_spot_ticker(
        self, session: aiohttp.ClientSession, ticker: str
    ) -> tuple[Optional[float], Optional[float], Optional[float]]:
        """Fetch single spot ticker via REST."""
        url = f"{self.config.binance.spot_base_url}/api/v3/ticker/bookTicker"
        try:
            async with session.get(
                url, params={"symbol": ticker},
                timeout=aiohttp.ClientTimeout(total=3),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    bid = float(data["bidPrice"]) if data.get("bidPrice") else None
                    ask = float(data["askPrice"]) if data.get("askPrice") else None
                    price = (bid + ask) / 2.0 if bid and ask else None
                    return price, bid, ask
        except Exception:
            pass
        return None, None, None

    async def _fetch_futures_ticker(
        self, session: aiohttp.ClientSession, ticker: str
    ) -> tuple[Optional[float], Optional[float], Optional[float]]:
        """Fetch single futures ticker via REST."""
        url = f"{self.config.binance.futures_base_url}/fapi/v1/ticker/bookTicker"
        try:
            async with session.get(
                url, params={"symbol": ticker},
                timeout=aiohttp.ClientTimeout(total=3),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    bid = float(data["bidPrice"]) if data.get("bidPrice") else None
                    ask = float(data["askPrice"]) if data.get("askPrice") else None
                    price = (bid + ask) / 2.0 if bid and ask else None
                    return price, bid, ask
        except Exception:
            pass
        return None, None, None

    # ═══════════════════════════════════════════════════
    # Layer 3: Hyperliquid (HYPE native)
    # ═══════════════════════════════════════════════════
    async def _run_hyperliquid_poller(self) -> None:
        """Poll Hyperliquid API for HYPE price as additional data source."""
        await asyncio.sleep(1)
        while self._running:
            try:
                price = await self._fetch_hyperliquid_hype()
                if price is not None:
                    ts = self._timestamps.get("HYPE")
                    # Use Hyperliquid if we have no other source, or as fallback
                    if ts is None or (datetime.now(timezone.utc) - ts).total_seconds() > 15:
                        await self.update_ticker("HYPE", price, source="hyperliquid")
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Hyperliquid poller error: %s", exc)
            await asyncio.sleep(3)

    async def _fetch_hyperliquid_hype(self) -> Optional[float]:
        """Fetch HYPE mid price from Hyperliquid API."""
        url = "https://api.hyperliquid.xyz/info"
        payload = {"type": "allMids"}
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    url, json=payload,
                    timeout=aiohttp.ClientTimeout(total=3),
                    headers={"Content-Type": "application/json"},
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        hype_price = data.get("HYPE")
                        if hype_price:
                            return float(hype_price)
        except Exception:
            pass
        return None

    # ═══════════════════════════════════════════════════
    # Layer 3: Chainlink RTDS (Polymarket oracle prices)
    # ═══════════════════════════════════════════════════
    async def _run_chainlink_rtds(self) -> None:
        """Connect to Polymarket RTDS WebSocket for Chainlink Data Streams.

        RTDS sends:
        1. Empty-string confirmation for each subscription
        2. A snapshot (data array, no symbol field) for each subscribed stream
        3. Real-time updates (with symbol field) when prices change

        Strategy: subscribe one stream at a time, process its snapshot immediately,
        then move to the next. Re-subscribe all streams on reconnect.
        """
        RTDS_URL = "wss://ws-live-data.polymarket.com"
        symbol_to_stream = {s: f"{s.lower()}/usd" for s in self.symbols}
        stream_to_symbol = {v: k for k, v in symbol_to_stream.items()}

        while self._running:
            try:
                async with websockets.connect(RTDS_URL, ping_interval=30, open_timeout=15) as ws:
                    logger.info("Chainlink RTDS connected")

                    # Subscribe one at a time: subscribe → read snapshot → next
                    for sym in self.symbols:
                        stream = symbol_to_stream[sym]
                        sub_msg = json.dumps({
                            "action": "subscribe",
                            "subscriptions": [{
                                "topic": "crypto_prices_chainlink",
                                "type": "*",
                                "filters": json.dumps({"symbol": stream}),
                            }],
                        })
                        await ws.send(sub_msg)

                        # Read until we get a valid price for this symbol
                        try:
                            await self._read_chainlink_until_price(
                                ws, sym, stream, stream_to_symbol
                            )
                        except asyncio.TimeoutError:
                            logger.debug("Timeout waiting for Chainlink price for %s", sym)

                    logger.info(
                        "Chainlink RTDS: all %d symbols subscribed, listening for updates",
                        len(self.symbols),
                    )

                    # After all snapshots, listen for real-time updates
                    async for message in ws:
                        await self._handle_chainlink_message(message, stream_to_symbol)

            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Chainlink RTDS: %s — reconnecting in 5s", exc)
            if self._running:
                await asyncio.sleep(5)

    async def _read_chainlink_until_price(
        self, ws, sym: str, stream: str, stream_to_symbol: dict[str, str]
    ) -> None:
        """Read RTDS messages until we get a price for the given symbol."""
        deadline = asyncio.get_event_loop().time() + 10.0
        while asyncio.get_event_loop().time() < deadline:
            raw = await asyncio.wait_for(ws.recv(), timeout=10.0)
            if not raw or not raw.strip():
                continue  # subscription confirmation
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            payload = msg.get("payload") if isinstance(msg, dict) else None
            if not isinstance(payload, dict):
                continue

            # Format 1: Snapshot (data array, no symbol)
            data_array = payload.get("data")
            if isinstance(data_array, list) and data_array:
                # Take the LAST element as latest price
                latest = data_array[-1]
                if isinstance(latest, dict):
                    val = latest.get("value")
                    ts_ms = latest.get("timestamp")
                    if val is not None:
                        price = float(val)
                        ts = None
                        if ts_ms:
                            try:
                                ts = datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=timezone.utc)
                            except (ValueError, OSError):
                                pass
                        await self.update_oracle(sym, price, source="chainlink_rtds", ts=ts)
                        return  # Got the price

            # Format 2: Update (has symbol field)
            p_sym = payload.get("symbol", "")
            if p_sym == stream:
                price = self._parse_chainlink_price(payload)
                if price:
                    ts = self._parse_chainlink_ts(payload)
                    await self.update_oracle(sym, price, source="chainlink_rtds", ts=ts)
                    return

    @staticmethod
    def _parse_chainlink_price(payload: dict) -> Optional[float]:
        """Extract price from Chainlink RTDS payload."""
        full_val = payload.get("full_accuracy_value")
        if full_val:
            try:
                return float(full_val) / 1_000_000_000_000_000_000.0
            except (ValueError, OverflowError):
                pass
        val = payload.get("value")
        if val is not None:
            try:
                return float(val)
            except (ValueError, TypeError):
                pass
        return None

    @staticmethod
    def _parse_chainlink_ts(payload: dict) -> Optional[datetime]:
        """Extract timestamp from Chainlink RTDS payload."""
        ts_ms = payload.get("timestamp")
        if ts_ms:
            try:
                return datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=timezone.utc)
            except (ValueError, OSError):
                pass
        return None

    async def _handle_chainlink_message(
        self, raw: str, stream_to_symbol: dict[str, str]
    ) -> None:
        """Parse a Chainlink RTDS real-time update message."""
        if not raw or not raw.strip():
            return
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return

        if isinstance(msg.get("body"), dict) and msg.get("statusCode"):
            logger.debug("Chainlink RTDS error: %s", msg["body"].get("message", msg))
            return

        payload = msg.get("payload") if isinstance(msg, dict) else None
        if not isinstance(payload, dict):
            return

        # Skip snapshots (already handled during subscribe phase)
        if isinstance(payload.get("data"), list):
            return

        # Real-time update: must have symbol field
        stream = payload.get("symbol", "")
        sym = stream_to_symbol.get(stream)
        if not sym:
            return

        price = self._parse_chainlink_price(payload)
        if price and price > 0:
            ts = self._parse_chainlink_ts(payload)
            await self.update_oracle(sym, price, source="chainlink_rtds", ts=ts)

    # ═══════════════════════════════════════════════════
    # Initialization helper
    # ═══════════════════════════════════════════════════
    async def wait_for_prices(self, timeout: float = 30.0) -> bool:
        """Wait until we have prices for all symbols (any source)."""
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            missing = [s for s in self.symbols if self.get_price(s) is None]
            if not missing:
                return True
            # Log which symbols we're waiting for and why
            logger.debug("Waiting for prices: %s", missing)
            await asyncio.sleep(1)
        missing = [s for s in self.symbols if self.get_price(s) is None]
        if missing:
            logger.warning("Timeout waiting for prices: %s", missing)
        return len(missing) == 0
