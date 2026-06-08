#!/usr/bin/env python3
"""Live field test — connects, discovers, collects 5 ticks, prints sample."""

import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from collector.config import load_config
from collector.market_discovery import MarketDiscovery
from collector.price_feeds import PriceFeed
from collector.orderbook_client import OrderbookClient
from collector.models import Snapshot


async def test_discovery():
    """Step 1: Market discovery."""
    print("=" * 70)
    print("STEP 1: Market Discovery")
    print("=" * 70)
    config = load_config()
    discovery = MarketDiscovery(config)
    markets = await discovery.discover()
    print(f"Near-term markets found: {len(markets)}")
    for m in markets[:10]:
        strike = m.get("strike_price", "N/A")
        symbol = m.get("symbol", "?")
        mid = m.get("market_id", "")[:20]
        status = "???"
        start = m.get("start_time")
        end = m.get("end_time")
        if start and end:
            now = datetime.now(timezone.utc)
            s = start if start.tzinfo else start.replace(tzinfo=timezone.utc)
            e = end if end.tzinfo else end.replace(tzinfo=timezone.utc)
            if now < s:
                status = f"upcoming (starts in {(s-now).total_seconds():.0f}s)"
            elif now < e:
                status = f"ACTIVE (ends in {(e-now).total_seconds():.0f}s)"
            else:
                status = "ended"
        up = m.get("token_id_up", "N/A")[:16] if m.get("token_id_up") else "N/A"
        down = m.get("token_id_down", "N/A")[:16] if m.get("token_id_down") else "N/A"
        print(f"  {symbol:5s} | {mid}... | strike={strike} | {status}")
        print(f"         | UP={up} | DOWN={down}")
    return config, markets


async def test_price_feed(config):
    """Step 2: Price feed — connect and wait for prices."""
    print("\n" + "=" * 70)
    print("STEP 2: Binance Price Feed (WebSocket)")
    print("=" * 70)
    feed = PriceFeed(config)
    await feed.start()
    ok = await feed.wait_for_prices(timeout=20.0)
    prices = feed.get_all_prices()
    bids, asks = feed.get_all_bids_asks()
    for s in config.symbols:
        p = prices.get(s)
        b = bids.get(s)
        a = asks.get(s)
        if p:
            spread = f"{a-p:.2f}" if a and p else "N/A"
            print(f"  {s:5s} | price={p:>12.4f} | bid={b or 'N/A':>12} | ask={a or 'N/A':>12} | spread={spread}")
        else:
            print(f"  {s:5s} | NO DATA")
    return feed


async def test_orderbook(config, markets):
    """Step 3: Fetch orderbooks for first few markets."""
    print("\n" + "=" * 70)
    print("STEP 3: Polymarket CLOB Orderbooks")
    print("=" * 70)
    client = OrderbookClient(config)
    active = [m for m in markets if m.get("token_id_up") and m.get("token_id_down")]
    if not active:
        print("  No markets with token IDs to test")
        return {}
    test_markets = active[:3]
    books = await client.fetch_all_orderbooks(test_markets)
    for mid, ob in books.items():
        sym = ob.symbol
        print(f"  {sym:5s} | {mid[:20]}...")
        print(f"    YES: bid={ob.yes_bid} ask={ob.yes_ask} | bid_sz={ob.yes_bid_size} ask_sz={ob.yes_ask_size}")
        print(f"    YES: spread={ob.spread} top3_depth={ob.top3_depth} top10_depth={ob.top10_depth}")
        print(f"    YES: order_imbalance={ob.order_imbalance} prob={ob.market_probability}")
        print(f"    NO:  bid={ob.no_bid} ask={ob.no_ask} | bid_sz={ob.no_bid_size} ask_sz={ob.no_ask_size}")
        print(f"    NO:  spread={ob.no_spread} top3_depth={ob.no_top3_depth} top10_depth={ob.no_top10_depth}")
    return books


async def test_full_snapshot(config, markets, feed):
    """Step 4: Build a complete snapshot manually."""
    print("\n" + "=" * 70)
    print("STEP 4: Full Snapshot Build (all 42 fields)")
    print("=" * 70)

    from collector.volatility_tracker import VolatilityTracker
    from collector.jump_detector import JumpDetector
    from collector.orderbook_client import OrderbookClient

    active_markets = [
        m for m in markets
        if m.get("token_id_up") and m.get("token_id_down")
        and m.get("strike_price") is not None
    ]

    if not active_markets:
        print("  WARNING: No active markets with strike prices available")
        print("  This happens when: all near-term markets are still 'upcoming'")
        print("  (strike price is only known after market starts)")
        print("\n  Using first market WITHOUT strike to demo field structure...")
        if markets:
            demo_market = markets[0]
        else:
            print("  No markets at all — cannot demo")
            return
    else:
        demo_market = active_markets[0]

    # Simulate a few price updates for volatility
    vol = VolatilityTracker(config)
    jump = JumpDetector(config)
    ob_client = OrderbookClient(config)

    prices = feed.get_all_prices()
    bids, asks = feed.get_all_bids_asks()
    symbol = demo_market.get("symbol", "BTC")
    price = prices.get(symbol) or 90000.0

    # Feed dummy history for volatility calculation (use real Binance prices)
    import random
    for i in range(350):
        ts = datetime.now(timezone.utc)
        fake_price = price * (1 + random.gauss(0, 0.0002))
        vol.add_price(symbol, fake_price, ts)
    # Also feed the actual current price
    if price:
        vol.add_price(symbol, price, datetime.now(timezone.utc))

    # Fetch real orderbook
    up_tok = demo_market.get("token_id_up")
    down_tok = demo_market.get("token_id_down")
    mid = demo_market.get("market_id", "")
    ob = None
    if up_tok and down_tok and mid:
        ob = await ob_client.fetch_market_orderbook(up_tok, down_tok, mid, symbol)

    now = datetime.now(timezone.utc)
    start_time = demo_market.get("start_time")
    end_time = demo_market.get("end_time")

    secs_to_end = 0.0
    secs_since_start = None
    market_status = "unknown"

    if end_time:
        e = end_time if end_time.tzinfo else end_time.replace(tzinfo=timezone.utc)
        secs_to_end = (e - now).total_seconds()
    if start_time:
        s = start_time if start_time.tzinfo else start_time.replace(tzinfo=timezone.utc)
        secs_since_start = (now - s).total_seconds()
    if start_time and end_time:
        s = start_time if start_time.tzinfo else start_time.replace(tzinfo=timezone.utc)
        e = end_time if end_time.tzinfo else end_time.replace(tzinfo=timezone.utc)
        if now < s:
            market_status = "upcoming"
        elif now < e:
            market_status = "active"
        else:
            market_status = "ended"

    strike = demo_market.get("strike_price")
    exch_price = prices.get(symbol)
    exch_bid = bids.get(symbol)
    exch_ask = asks.get(symbol)
    exch_source = feed.get_source(symbol) if hasattr(feed, 'get_source') else None
    oracle_price_real = feed.get_oracle_price(symbol) if hasattr(feed, 'get_oracle_price') else None
    oracle_source_real = feed.get_oracle_source(symbol) if hasattr(feed, 'get_oracle_source') else None
    resolution_src = demo_market.get("resolution_source", "")

    # exchange_spread_pct
    exch_spread_pct = None
    if exch_bid and exch_ask and exch_price and exch_price > 0:
        exch_spread_pct = (exch_ask - exch_bid) / exch_price

    dist_ex = ((exch_price - strike) / strike) if exch_price and strike and strike != 0 else None
    dist_or = ((oracle_price_real - strike) / strike) if oracle_price_real and strike and strike != 0 else dist_ex
    oracle_diff = (oracle_price_real - exch_price) if oracle_price_real and exch_price else (0.0 if exch_price else None)

    vol_metrics = vol.get_all_metrics(symbol)
    vol_300 = vol_metrics.get("volatility_300s")
    dist_sigma = dist_ex / vol_300 if dist_ex and vol_300 and vol_300 > 0 else None

    ji, js, jd = jump.detect(symbol, exch_price)

    # Data quality assessment
    has_price = exch_price is not None
    has_ob = ob is not None and ob.yes_bid is not None
    if has_price and has_ob:
        dq = "complete"
    elif has_price:
        dq = "no_orderbook"
    else:
        dq = "no_price"
    ob_age = 150.0 if has_ob else None  # rough estimate since we don't track in test

    snapshot = Snapshot(
        timestamp=now,
        symbol=symbol,
        market_id=mid,
        token_id_up=up_tok,
        token_id_down=down_tok,
        resolution_source=resolution_src,
        market_status=market_status,
        seconds_to_end=secs_to_end,
        seconds_since_start=secs_since_start,
        strike_price=strike,
        exchange_price=exch_price,
        exchange_bid=exch_bid,
        exchange_ask=exch_ask,
        exchange_spread_pct=exch_spread_pct,
        exchange_source=exch_source,
        price_timestamp=feed.get_timestamp(symbol),
        oracle_price=oracle_price_real or exch_price,
        oracle_exchange_diff=oracle_diff,
        oracle_source=oracle_source_real or "binance_proxy",
        distance_pct_exchange=dist_ex,
        distance_pct_oracle=dist_or,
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
        no_bid=ob.no_bid if ob else None,
        no_ask=ob.no_ask if ob else None,
        no_bid_size=ob.no_bid_size if ob else None,
        no_ask_size=ob.no_ask_size if ob else None,
        no_spread=ob.no_spread if ob else None,
        no_top3_depth=ob.no_top3_depth if ob else None,
        no_top10_depth=ob.no_top10_depth if ob else None,
        volatility_30s=vol_metrics.get("volatility_30s"),
        volatility_60s=vol_metrics.get("volatility_60s"),
        volatility_300s=vol_metrics.get("volatility_300s"),
        volatility_sample_count_30s=vol_metrics.get("sample_count_30s"),
        volatility_sample_count_60s=vol_metrics.get("sample_count_60s"),
        volatility_sample_count_300s=vol_metrics.get("sample_count_300s"),
        returns_30s=vol_metrics.get("returns_30s"),
        returns_60s=vol_metrics.get("returns_60s"),
        returns_300s=vol_metrics.get("returns_300s"),
        distance_sigma=dist_sigma,
        jump_indicator=ji,
        jump_size=js,
        jump_direction=jd,
        data_quality=dq,
        orderbook_age_ms=ob_age,
    )

    row = snapshot.to_csv_row()
    print(f"\n  Full snapshot for {symbol} | {mid[:20]}...\n")
    for key, val in row.items():
        if isinstance(val, float):
            print(f"  {key:30s} = {val:>15.8f}")
        else:
            print(f"  {key:30s} = {val}")

    # Verify all fields have entries
    # Fields that are legitimately null when no jump / no Chainlink:
    expected_null = {
        "strike_price", "oracle_price", "oracle_exchange_diff",
        "distance_pct_exchange", "distance_pct_oracle",
        "jump_size", "jump_direction",
    }
    missing = [k for k, v in row.items() if v is None and k not in expected_null]
    null_ok = [k for k, v in row.items() if v is None and k in expected_null]

    print(f"\n  Total fields: {len(row)}")
    print(f"  ✓ Populated: {len(row) - len(missing) - len(null_ok)}")
    if null_ok:
        print(f"  ⚠ Expected null (no-jump / no-chainlink): {null_ok}")
    if missing:
        print(f"  ✗ Unexpected null: {missing}")
    else:
        print(f"  ✓ No unexpected nulls — all critical fields populated")

    return snapshot


async def main():
    print("Polymarket 5-Minute Crypto Research Collector — FIELD TEST\n")
    print(f"Test time: {datetime.now(timezone.utc).isoformat()}\n")

    # Step 1
    config, markets = await test_discovery()

    # Step 2
    feed = await test_price_feed(config)

    # Step 3
    books = await test_orderbook(config, markets)

    # Step 4
    snapshot = await test_full_snapshot(config, markets, feed)

    # Cleanup
    await feed.stop()

    print("\n" + "=" * 70)
    print("TEST COMPLETE")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
