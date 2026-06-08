#!/usr/bin/env python3
"""Polymarket 5-Minute Crypto Research Collector — Entry Point.

Long-running 24/7 data collection daemon.

Usage:
    python main.py                    # Run with default settings.yaml
    python main.py --config path.yaml # Run with custom config
    python main.py --symbols BTC,ETH  # Override symbols
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from pathlib import Path

# Ensure project root is on path
PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))

from collector.config import CollectorConfig, load_config
from collector.snapshot_engine import SnapshotEngine

logger = logging.getLogger(__name__)


def setup_logging(level: str = "INFO") -> None:
    """Configure structured logging for 24/7 operation."""
    fmt = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(fmt)

    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    root.addHandler(handler)

    # Quiet noisy third-party loggers
    for name in ("aiohttp", "websockets", "urllib3"):
        logging.getLogger(name).setLevel(logging.WARNING)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Polymarket 5-Minute Crypto Research Collector",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Path to YAML config file (default: settings.yaml)",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Comma-separated list of symbols to track (overrides config)",
    )
    parser.add_argument(
        "--data-dir",
        type=str,
        default=None,
        help="Output data directory (overrides config)",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: INFO)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Discover markets and print them, then exit",
    )
    return parser.parse_args()


async def dry_run(config: CollectorConfig) -> None:
    """Discover markets and print summary, then exit."""
    from collector.market_discovery import MarketDiscovery

    discovery = MarketDiscovery(config)
    markets = await discovery.discover()

    print(f"\n{'='*80}")
    print(f"Discovered {len(markets)} active 5-minute markets")
    print(f"{'='*80}\n")

    by_symbol: dict[str, list] = {}
    for m in markets:
        by_symbol.setdefault(m["symbol"], []).append(m)

    for symbol in config.symbols:
        sym_markets = by_symbol.get(symbol, [])
        print(f"── {symbol} ({len(sym_markets)} markets) ──")
        for m in sym_markets:
            strike = m.get("strike_price", "N/A")
            end = m.get("end_time")
            end_str = end.isoformat() if end else "N/A"
            secs = "?"
            if end:
                from datetime import datetime, timezone
                now = datetime.now(timezone.utc) if end.tzinfo else datetime.now()
                secs = f"{max(0, (end - now).total_seconds()):.0f}s"
            print(f"  {m['market_id']} | strike={strike} | ends={end_str} ({secs})")
            print(f"    {m['question'][:100]}")
        print()


async def run_collector(config: CollectorConfig) -> None:
    """Run the main collector loop."""
    engine = SnapshotEngine(config)

    # Set up signal handlers for graceful shutdown
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    def signal_handler(sig):
        logger.info("Received signal %s — shutting down gracefully", sig.name)
        shutdown_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, signal_handler, sig)
        except NotImplementedError:
            # Windows fallback
            signal.signal(sig, lambda s, f: shutdown_event.set())

    # Run engine in background
    engine_task = asyncio.create_task(engine.start(), name="snapshot-engine")

    # Wait for shutdown signal
    await shutdown_event.wait()

    # Stop engine
    await engine.stop()
    engine_task.cancel()
    try:
        await engine_task
    except asyncio.CancelledError:
        pass

    logger.info("Collector stopped")


def main() -> None:
    args = parse_args()

    # Setup logging
    setup_logging(args.log_level)

    # Load config
    config = load_config(args.config)

    # CLI overrides
    if args.symbols:
        config.symbols = [s.strip().upper() for s in args.symbols.split(",")]
        logger.info("Symbols overridden: %s", config.symbols)

    if args.data_dir:
        config.data_dir = args.data_dir
        logger.info("Data dir overridden: %s", config.data_dir)

    # Print header
    logger.info("=" * 60)
    logger.info("Polymarket 5-Minute Crypto Research Collector v1.0.0")
    logger.info("Symbols: %s", ", ".join(config.symbols))
    logger.info("Data directory: %s", config.data_dir)
    logger.info("=" * 60)

    if args.dry_run:
        asyncio.run(dry_run(config))
        return

    # Run the collector
    try:
        asyncio.run(run_collector(config))
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as exc:
        logger.critical("Fatal error: %s", exc, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
