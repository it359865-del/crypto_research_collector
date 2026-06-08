"""Snapshot engine — core 1-second loop orchestrating all components."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Optional

from collector.config import CollectorConfig
from collector.csv_manager import CsvManager
from collector.jump_detector import JumpDetector
from collector.market_discovery import MarketDiscovery
from collector.models import Snapshot
from collector.orderbook_client import OrderbookClient
from collector.price_feeds import PriceFeed
from collector.settlement_tracker import SettlementTracker
from collector.volatility_tracker import VolatilityTracker

logger = logging.getLogger(__name__)


class SnapshotEngine:
    """Core engine that generates 1-second market snapshots.

    Coordinates all subsystems:
    - Market discovery (periodic)
    - Price feed (continuous WebSocket)
    - Orderbook fetching (per-tick)
    - Volatility computation
    - Jump detection
    - Settlement tracking
    - CSV output
    """

    def __init__(self, config: CollectorConfig) -> None:
        self.config = config
        self.symbols = config.symbols

        # Components
        self.price_feed = PriceFeed(config)
        self.market_discovery = MarketDiscovery(config)
        self.orderbook_client = OrderbookClient(config)
        self.volatility_tracker = VolatilityTracker(config)
        self.jump_detector = JumpDetector(config)
        self.settlement_tracker = SettlementTracker(config)
        self.csv_manager = CsvManager(config)

        # State
        self._active_markets: dict[str, dict] = {}  # market_id -> market info
        self._last_discovery: float = 0.0
        self._running = False
        self._tick_count: int = 0
        self._error_count: int = 0
        self._last_stats_time: float = 0.0

    @property
    def active_market_count(self) -> int:
        return len(self._active_markets)

    async def start(self) -> None:
        """Start the snapshot engine."""
        logger.info("Starting snapshot engine...")

        # Start price feed (WebSocket connections)
        await self.price_feed.start()

        # Wait for initial prices
        logger.info("Waiting for initial prices...")
        got_prices = await self.price_feed.wait_for_prices(timeout=30.0)
        if not got_prices:
            logger.warning("Could not get prices for all symbols — continuing anyway")

        # Initial market discovery
        await self._discover_markets()

        self._running = True
        self._last_stats_time = time.monotonic()

        # Main loop
        try:
            await self._run_loop()
        except asyncio.CancelledError:
            logger.info("Snapshot engine cancelled")
        finally:
            await self._shutdown()

    async def stop(self) -> None:
        """Stop the snapshot engine gracefully."""
        logger.info("Stopping snapshot engine...")
        self._running = False

    async def _shutdown(self) -> None:
        """Graceful shutdown: flush data, close connections."""
        logger.info("Shutting down...")

        # Flush all buffered CSV data
        self.csv_manager.flush_all()

        # Stop price feed
        await self.price_feed.stop()

        # Close settlement tracker
        self.settlement_tracker.close()

        # Final stats
        counts = self.csv_manager.get_file_count()
        logger.info("Final snapshot counts per symbol: %s", counts)
        logger.info("Total ticks processed: %d", self._tick_count)
        logger.info("Shutdown complete")

    async def _run_loop(self) -> None:
        """Main 1-second tick loop."""
        interval = self.config.snapshot.interval_seconds
        rediscovery_interval = self.config.snapshot.market_rediscovery_seconds
        max_errors = self.config.runner.max_consecutive_errors

        logger.info(
            "Main loop started: interval=%.1fs, rediscovery=%.0fs",
            interval, rediscovery_interval,
        )

        while self._running:
            tick_start = time.monotonic()

            try:
                # Periodic market rediscovery
                now = time.monotonic()
                if now - self._last_discovery >= rediscovery_interval:
                    await self._discover_markets()
                    self._last_discovery = now

                # Process one tick
                await self._process_tick()

                self._tick_count += 1
                self._error_count = 0  # Reset error counter on success

            except Exception as exc:
                self._error_count += 1
                logger.error(
                    "Tick error (consecutive: %d/%d): %s",
                    self._error_count, max_errors, exc,
                    exc_info=self._error_count <= 3,
                )

                if self._error_count >= max_errors:
                    logger.critical(
                        "Too many consecutive errors (%d) — shutting down",
                        self._error_count,
                    )
                    self._running = False
                    break

                await asyncio.sleep(self.config.runner.error_backoff_seconds)
                continue

            # Stats every 60 seconds
            if now - self._last_stats_time >= 60:
                await self._log_stats()
                self._last_stats_time = now

            # Maintain tick rate
            elapsed = time.monotonic() - tick_start
            sleep_time = interval - elapsed
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)
            elif sleep_time < -0.5:
                logger.warning(
                    "Tick took %.2fs (%.2fs over budget)",
                    elapsed, -sleep_time,
                )

    async def _process_tick(self) -> None:
        """Process a single tick: fetch data, build snapshots, write output."""
        # Prune expired markets
        self._prune_markets()

        if not self._active_markets:
            logger.debug("No active markets — skipping tick")
            return

        # ── Read exchange prices WITH their native timestamps ──
        exchange_prices = self.price_feed.get_all_prices()
        exchange_bids, exchange_asks = self.price_feed.get_all_bids_asks()
        exchange_sources = self.price_feed.get_all_sources()
        # Record when we READ the price feed (not when Binance sent it —
        # the WS feed timestamps are tracked per-symbol)
        price_read_time = datetime.now(timezone.utc)

        # ── Oracle: Chainlink RTDS prices (real Polymarket settlement reference) ──
        oracle_prices = self.price_feed.get_all_oracle_prices()
        oracle_sources = self.price_feed.get_all_oracle_sources()

        # Fall back to exchange price if Chainlink hasn't arrived yet
        # (takes a few seconds after startup for RTDS to deliver first price)
        for sym in self.symbols:
            if oracle_prices.get(sym) is None:
                oracle_prices[sym] = exchange_prices.get(sym)
                oracle_sources[sym] = "binance_proxy"

        # ── Fetch orderbooks (mark time for latency tracking) ──
        ob_fetch_start = time.monotonic()
        markets_list = list(self._active_markets.values())
        orderbooks = await self.orderbook_client.fetch_all_orderbooks(markets_list)
        ob_fetch_end = time.monotonic()
        orderbook_fetch_ms = (ob_fetch_end - ob_fetch_start) * 1000.0

        # Build snapshots for each active market
        now = datetime.now(timezone.utc)
        snapshots: list[Snapshot] = []

        for market_info in markets_list:
            market_id = market_info.get("market_id", "")
            symbol = market_info.get("symbol", "")

            if not market_id or not symbol:
                continue

            # ── Time calculations ──
            start_time = market_info.get("start_time")
            end_time = market_info.get("end_time")

            seconds_to_end = 0.0
            seconds_since_start: Optional[float] = None
            market_status = "unknown"

            if end_time:
                if end_time.tzinfo:
                    seconds_to_end = (end_time - now).total_seconds()
                else:
                    seconds_to_end = (
                        end_time.replace(tzinfo=timezone.utc) - now
                    ).total_seconds()

            if start_time:
                if start_time.tzinfo:
                    seconds_since_start = (now - start_time).total_seconds()
                else:
                    seconds_since_start = (
                        now - start_time.replace(tzinfo=timezone.utc)
                    ).total_seconds()

            # Determine market status
            if start_time and end_time:
                if start_time.tzinfo:
                    start_aware = start_time
                else:
                    start_aware = start_time.replace(tzinfo=timezone.utc)
                if end_time.tzinfo:
                    end_aware = end_time
                else:
                    end_aware = end_time.replace(tzinfo=timezone.utc)

                if now < start_aware:
                    market_status = "upcoming"
                elif now < end_aware:
                    market_status = "active"
                else:
                    market_status = "ended"

            # Skip markets that ended more than 30 seconds ago
            if seconds_to_end < -30:
                continue

            # ── Price data ──
            exchange_price = exchange_prices.get(symbol)
            exchange_bid = exchange_bids.get(symbol)
            exchange_ask = exchange_asks.get(symbol)
            exchange_source = exchange_sources.get(symbol)
            oracle_price = oracle_prices.get(symbol)
            oracle_source = oracle_sources.get(symbol, "binance_proxy")
            strike_price = market_info.get("strike_price")
            resolution_source = market_info.get("resolution_source", "")

            # Compute exchange_spread_pct
            exchange_spread_pct = None
            if exchange_bid and exchange_ask and exchange_price and exchange_price > 0:
                exchange_spread_pct = (exchange_ask - exchange_bid) / exchange_price

            # ── Distance calculations ──
            distance_pct_exchange = None
            distance_pct_oracle = None
            oracle_exchange_diff = None

            if exchange_price is not None and strike_price is not None and strike_price != 0:
                distance_pct_exchange = (
                    (exchange_price - strike_price) / strike_price
                )

            if oracle_price is not None and strike_price is not None and strike_price != 0:
                distance_pct_oracle = (
                    (oracle_price - strike_price) / strike_price
                )

            # oracle_exchange_diff: how much Chainlink diverges from Binance
            if oracle_price is not None and exchange_price is not None:
                oracle_exchange_diff = oracle_price - exchange_price

            # ── Orderbook data ──
            ob = orderbooks.get(market_id)

            # ── Volatility update ──
            if exchange_price is not None:
                self.volatility_tracker.add_price(symbol, exchange_price, now)

            vol_metrics = self.volatility_tracker.get_all_metrics(symbol)

            # ── distance_sigma ──
            distance_sigma = None
            vol_300s = vol_metrics.get("volatility_300s")
            if distance_pct_exchange is not None and vol_300s is not None and vol_300s > 0:
                distance_sigma = distance_pct_exchange / vol_300s

            # ── Jump detection ──
            jump_indicator, jump_size, jump_direction = self.jump_detector.detect(
                symbol, exchange_price
            )

            # ── Data quality assessment ──
            has_price = exchange_price is not None
            has_orderbook = ob is not None and ob.yes_bid is not None
            price_age = None
            if has_price:
                price_ts = self.price_feed.get_timestamp(symbol)
                if price_ts:
                    price_age = (price_read_time - price_ts).total_seconds()

            if has_price and has_orderbook:
                data_quality = "complete"
            elif has_price and not has_orderbook:
                data_quality = "no_orderbook"
            elif not has_price and has_orderbook:
                data_quality = "no_price"
            elif price_age is not None and price_age > 15:
                data_quality = "stale_price"
            else:
                data_quality = "no_price"

            # ── Build snapshot ──
            snapshot = Snapshot(
                # Identifiers
                timestamp=now,
                symbol=symbol,
                market_id=market_id,
                token_id_up=market_info.get("token_id_up"),
                token_id_down=market_info.get("token_id_down"),
                resolution_source=resolution_source,
                # Time
                market_status=market_status,
                seconds_to_end=seconds_to_end,
                seconds_since_start=seconds_since_start,
                # Exchange prices
                strike_price=strike_price,
                exchange_price=exchange_price,
                exchange_bid=exchange_bid,
                exchange_ask=exchange_ask,
                exchange_spread_pct=exchange_spread_pct,
                exchange_source=exchange_source,
                price_timestamp=self.price_feed.get_timestamp(symbol),
                # Oracle (Chainlink RTDS or binance_proxy fallback)
                oracle_price=oracle_price,
                oracle_exchange_diff=oracle_exchange_diff,
                oracle_source=oracle_source,
                # Distance
                distance_pct_exchange=distance_pct_exchange,
                distance_pct_oracle=distance_pct_oracle,
                # UP (YES) orderbook
                yes_bid=ob.yes_bid if ob else None,
                yes_ask=ob.yes_ask if ob else None,
                yes_bid_size=ob.yes_bid_size if ob else None,
                yes_ask_size=ob.yes_ask_size if ob else None,
                market_probability=ob.market_probability if ob else None,
                microprice=ob.microprice if ob else None,
                spread=ob.spread if ob else None,
                top3_depth=ob.top3_depth if ob else None,
                top10_depth=ob.top10_depth if ob else None,
                order_imbalance=ob.order_imbalance if ob else None,
                # DOWN (NO) orderbook
                no_bid=ob.no_bid if ob else None,
                no_ask=ob.no_ask if ob else None,
                no_bid_size=ob.no_bid_size if ob else None,
                no_ask_size=ob.no_ask_size if ob else None,
                no_spread=ob.no_spread if ob else None,
                no_top3_depth=ob.no_top3_depth if ob else None,
                no_top10_depth=ob.no_top10_depth if ob else None,
                # Volatility (with sample counts)
                volatility_30s=vol_metrics.get("volatility_30s"),
                volatility_60s=vol_metrics.get("volatility_60s"),
                volatility_300s=vol_metrics.get("volatility_300s"),
                volatility_sample_count_30s=vol_metrics.get("sample_count_30s"),
                volatility_sample_count_60s=vol_metrics.get("sample_count_60s"),
                volatility_sample_count_300s=vol_metrics.get("sample_count_300s"),
                returns_30s=vol_metrics.get("returns_30s"),
                returns_60s=vol_metrics.get("returns_60s"),
                returns_300s=vol_metrics.get("returns_300s"),
                distance_sigma=distance_sigma,
                # Jump
                jump_indicator=jump_indicator,
                jump_size=jump_size,
                jump_direction=jump_direction,
                # Data quality
                data_quality=data_quality,
                orderbook_age_ms=orderbook_fetch_ms,
            )

            snapshots.append(snapshot)

            # Write to CSV
            try:
                self.csv_manager.write_snapshot(snapshot)
            except Exception as exc:
                logger.error("CSV write error for %s: %s", symbol, exc)

        # Force flush every tick for reliability
        if snapshots:
            self.csv_manager.flush_all()

        # Check for settled markets
        await self._check_settlements()

    async def _discover_markets(self) -> None:
        """Discover new markets and add them to active set."""
        try:
            markets = await self.market_discovery.discover()
        except Exception as exc:
            logger.error("Market discovery failed: %s", exc)
            return

        new_count = 0
        now = datetime.now(timezone.utc)

        for market_info in markets:
            market_id = market_info.get("market_id", "")
            if not market_id:
                continue

            # Skip already known markets
            if market_id in self._active_markets:
                continue

            # Skip already settled markets
            if self.settlement_tracker.is_settled(market_id):
                continue

            # Check if market is current or upcoming
            end_time = market_info.get("end_time")
            if end_time:
                if end_time.tzinfo:
                    if (end_time - now).total_seconds() < -60:
                        continue  # Ended more than 1 minute ago
                else:
                    if (end_time.replace(tzinfo=timezone.utc) - now).total_seconds() < -60:
                        continue

            # Record discovery
            try:
                self.settlement_tracker.record_discovered(market_info)
            except Exception:
                pass

            self._active_markets[market_id] = market_info
            new_count += 1

            strike_val = market_info.get("strike_price")
            strike_str = f"{strike_val:.2f}" if strike_val is not None else "?"
            logger.info(
                "New market: %s | %s | strike=%s | ends=%s",
                market_info.get("symbol"),
                market_id,
                strike_str,
                market_info.get("end_time", "?"),
            )

        if new_count > 0:
            logger.info("Discovered %d new markets (total active: %d)", new_count, len(self._active_markets))
        else:
            logger.debug("No new markets found (active: %d)", len(self._active_markets))

    def _prune_markets(self) -> None:
        """Remove markets that have expired long ago."""
        now = datetime.now(timezone.utc)
        to_remove = []

        for market_id, info in self._active_markets.items():
            end_time = info.get("end_time")
            if end_time:
                if end_time.tzinfo:
                    age = (now - end_time).total_seconds()
                else:
                    age = (now - end_time.replace(tzinfo=timezone.utc)).total_seconds()

                if age > 600:  # 10 minutes after end
                    to_remove.append(market_id)

        for market_id in to_remove:
            symbol = self._active_markets[market_id].get("symbol", "?")
            logger.info("Pruning expired market: %s | %s", symbol, market_id)
            del self._active_markets[market_id]

    async def _check_settlements(self) -> None:
        """Check ended markets for settlement data."""
        settlements = []
        for market_info in list(self._active_markets.values()):
            end_time = market_info.get("end_time")
            if end_time is None:
                continue

            now = datetime.now(timezone.utc)
            if end_time.tzinfo:
                age = (now - end_time).total_seconds()
            else:
                age = (now - end_time.replace(tzinfo=timezone.utc)).total_seconds()

            # Check if recently ended (within last 2 minutes)
            if 10 < age < 120:
                try:
                    record = await self.settlement_tracker.check_and_settle(market_info)
                    if record:
                        settlements.append(record)
                except Exception as exc:
                    logger.debug("Settlement check error for %s: %s", market_info.get("symbol"), exc)

        # Write settlements to markets.csv (grouped by symbol)
        if settlements:
            by_symbol: dict[str, list[dict]] = {}
            for s in settlements:
                by_symbol.setdefault(s.symbol, []).append({
                    "market_id": s.market_id,
                    "symbol": s.symbol,
                    "start_time": s.start_time.isoformat() if s.start_time else "",
                    "end_time": s.end_time.isoformat() if s.end_time else "",
                    "strike_price": s.strike_price,
                    "settlement_price": s.settlement_price,
                    "market_result": s.market_result,
                })

            for symbol, records in by_symbol.items():
                self.csv_manager.write_markets_csv(symbol, records)

    async def _log_stats(self) -> None:
        """Log periodic statistics."""
        prices = self.price_feed.get_all_prices()
        price_str = " | ".join(
            f"{s}={prices.get(s, 'N/A')}" for s in self.symbols
        )
        counts = self.csv_manager.get_file_count()
        total_snapshots = sum(counts.values())

        logger.info(
            "Stats: ticks=%d markets=%d snapshots=%d | Prices: %s",
            self._tick_count,
            len(self._active_markets),
            total_snapshots,
            price_str,
        )
