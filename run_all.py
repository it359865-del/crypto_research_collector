#!/usr/bin/env python3
"""Launch collector + web dashboard together.

Starts:
  1. Data collector (snapshot_engine) — connects Binance WS, Chainlink RTDS, CLOB
  2. Web dashboard — serves on port 9149

Usage:
  .venv/bin/python run_all.py
"""

import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

# Bypass system proxy for WebSocket connections
os.environ["no_proxy"] = "*"
os.environ["NO_PROXY"] = "*"

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))

from dotenv import load_dotenv
load_dotenv(PROJECT_ROOT / ".env")

from collector.config import load_config
from collector.snapshot_engine import SnapshotEngine
from web_server import create_app, WEB_PORT, WEB_USERNAME, WEB_PASSWORD, _WS_CLIENTS as ws_clients, _read_latest_snapshots
import json as _json
from aiohttp import web

logger = logging.getLogger("run_all")


async def main():
    # ── Setup logging ──
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )

    config = load_config()

    print("=" * 60)
    print("  Polymarket 5-Minute Crypto Research Collector")
    print(f"  Symbols: {', '.join(config.symbols)}")
    print(f"  Data dir: {config.data_dir}")
    print(f"  Web: http://0.0.0.0:{WEB_PORT}")
    print(f"  Auth: {WEB_USERNAME} / {'*' * len(WEB_PASSWORD)}")
    print("=" * 60)
    print()

    # ── Start collector ──
    engine = SnapshotEngine(config)
    collector_task = asyncio.create_task(engine.start(), name="collector")

    # Wait for initial prices and market discovery
    await asyncio.sleep(5)

    # ── Start web server ──
    web_app = create_app()
    runner = web.AppRunner(web_app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", WEB_PORT)
    await site.start()

    logger.info("✅ Web dashboard: http://0.0.0.0:%d", WEB_PORT)
    logger.info("✅ Data collector running — collecting snapshots every 1s")
    logger.info("✅ WebSocket real-time push active")
    logger.info("✅ Press Ctrl+C to stop")

    # ── Shutdown event (must be defined before broadcast loop) ──
    stop_event = asyncio.Event()

    # ── Periodic WebSocket broadcast (every 1 second) ──
    async def broadcast_loop():
        count = 0
        while not stop_event.is_set():
            try:
                snaps = _read_latest_snapshots()
                count += 1
                if count % 30 == 0:
                    logger.info("Broadcast loop: %d iterations, %d snapshots", count, len(snaps))
                if snaps:
                    # Broadcast to all connected WebSocket clients
                    clients = ws_clients.copy()
                    if clients:
                        slim = [{k: s.get(k) for k in (
                            "symbol","market_id","market_status","seconds_to_end","seconds_since_start",
                            "strike_price","exchange_price","exchange_bid","exchange_ask","exchange_source",
                            "oracle_price","oracle_exchange_diff","oracle_source",
                            "distance_pct_exchange","distance_pct_oracle",
                            "yes_bid","yes_ask","yes_bid_size","yes_ask_size","market_probability",
                            "spread","top3_depth","top10_depth","order_imbalance",
                            "no_bid","no_ask","volatility_300s","returns_30s","distance_sigma",
                            "jump_indicator","data_quality"
                        )} for s in snaps]
                        msg = _json.dumps({"type": "snapshots", "data": slim})
                        stale = set()
                        for w in clients:
                            try:
                                await w.send_str(msg)
                            except Exception:
                                stale.add(w)
                        for w in stale:
                            ws_clients.discard(w)
            except Exception as exc:
                logger.warning("Broadcast error: %s", exc)
            await asyncio.sleep(1)

    broadcast_task = asyncio.create_task(broadcast_loop(), name="ws-broadcast")

    # ── Wait for shutdown ──
    def shutdown():
        logger.info("Shutting down...")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, shutdown)
        except NotImplementedError:
            pass

    await stop_event.wait()

    # ── Cleanup ──
    logger.info("Stopping services...")
    broadcast_task.cancel()
    await engine.stop()
    collector_task.cancel()
    try:
        await collector_task
    except asyncio.CancelledError:
        pass
    try:
        await broadcast_task
    except asyncio.CancelledError:
        pass

    logger.info("Stopping web server...")
    await runner.cleanup()

    logger.info("Done")


if __name__ == "__main__":
    asyncio.run(main())
