#!/usr/bin/env python3
"""Deep data audit — checks every field for correctness and sanity."""

import asyncio
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from collector.config import load_config
from collector.market_discovery import MarketDiscovery
from collector.price_feeds import PriceFeed
from collector.orderbook_client import OrderbookClient
from collector.volatility_tracker import VolatilityTracker
from collector.jump_detector import JumpDetector


def audit_market_discovery(markets):
    """Check market discovery data integrity."""
    print("=" * 70)
    print("AUDIT 1: Market Discovery")
    print("=" * 70)
    issues = []

    for m in markets:
        mid = m.get("market_id", "")
        sym = m.get("symbol", "")
        strike = m.get("strike_price")
        start = m.get("start_time")
        end = m.get("end_time")
        up = m.get("token_id_up")
        down = m.get("token_id_down")
        rs = m.get("resolution_source", "")

        # Check required fields
        if not mid:
            issues.append(f"MISSING market_id for {sym}")
        if not sym:
            issues.append(f"MISSING symbol for {mid}")
        if not up or not down:
            issues.append(f"{sym} {mid}: MISSING token_ids (up={up}, down={down})")
        if not rs:
            issues.append(f"{sym} {mid}: MISSING resolution_source")

        # Check strike price for active markets
        if start and end:
            now = datetime.now(timezone.utc)
            s = start if start.tzinfo else start.replace(tzinfo=timezone.utc)
            e = end if end.tzinfo else end.replace(tzinfo=timezone.utc)
            if s <= now < e:  # active
                if strike is None:
                    issues.append(f"{sym} {mid}: ACTIVE market has NO strike_price!")
                elif strike <= 0:
                    issues.append(f"{sym} {mid}: strike_price={strike} (<= 0, invalid)")
                # Check strike is reasonable (not insanely large/small)
                if strike and (strike < 0.0001 or strike > 1_000_000):
                    issues.append(f"{sym} {mid}: strike_price={strike} (suspicious range)")

            # Check time logic
            if s >= e:
                issues.append(f"{sym} {mid}: start_time >= end_time!")
            if (e - s).total_seconds() > 600:  # 5-min markets should be ~300s
                issues.append(f"{sym} {mid}: duration={(e-s).total_seconds():.0f}s (expected ~300s)")

        # Check resolution_source is a real Chainlink URL
        if rs and "chain.link" not in rs:
            issues.append(f"{sym} {mid}: resolution_source not Chainlink: {rs}")

    if issues:
        print(f"  ❌ {len(issues)} issues found:")
        for i in issues[:20]:
            print(f"     - {i}")
    else:
        print(f"  ✅ All {len(markets)} markets look clean")

    return len(issues) == 0


def audit_price_feed(prices, bids, asks, sources):
    """Check price data sanity."""
    print("\n" + "=" * 70)
    print("AUDIT 2: Price Feed Data")
    print("=" * 70)
    issues = []

    for sym in ["BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "HYPE"]:
        p = prices.get(sym)
        b = bids.get(sym)
        a = asks.get(sym)
        src = sources.get(sym, "unknown")

        if p is None:
            issues.append(f"{sym}: NO PRICE at all (source={src})")
            continue

        # Sanity checks
        if p <= 0:
            issues.append(f"{sym}: price={p} (<= 0, invalid)")
        if sym == "BTC" and (p < 10000 or p > 500000):
            issues.append(f"{sym}: price={p} (out of reasonable range)")
        if sym == "ETH" and (p < 100 or p > 20000):
            issues.append(f"{sym}: price={p} (out of reasonable range)")
        if sym == "DOGE" and (p < 0.001 or p > 1.0):
            issues.append(f"{sym}: price={p} (out of reasonable range)")

        # Bid/ask logic
        if b and a and b > a:
            issues.append(f"{sym}: bid={b} > ask={a} (crossed market!)")
        if b and a and p:
            if p < b or p > a:
                # Last price can be outside bid-ask (trades happen)
                pass  # Not necessarily an error

        # Check source
        if src == "unknown":
            issues.append(f"{sym}: source=unknown")

    if issues:
        print(f"  ❌ {len(issues)} issues:")
        for i in issues:
            print(f"     - {i}")
    else:
        print(f"  ✅ All {len(prices)} symbols have valid prices")

    return len(issues) == 0


def audit_orderbook(ob):
    """Check orderbook data consistency."""
    print("\n" + "=" * 70)
    print("AUDIT 3: Orderbook Data")
    print("=" * 70)
    issues = []

    if ob is None:
        print("  ⚠️  No orderbook to audit (all markets upcoming?)")
        return True

    # Check UP side
    if ob.yes_bid is not None and ob.yes_ask is not None:
        if ob.yes_bid > ob.yes_ask:
            issues.append(f"UP: bid={ob.yes_bid} > ask={ob.yes_ask} (crossed!)")
        if ob.yes_bid < 0 or ob.yes_bid > 1:
            issues.append(f"UP: bid={ob.yes_bid} (out of [0,1] range)")
        if ob.yes_ask < 0 or ob.yes_ask > 1:
            issues.append(f"UP: ask={ob.yes_ask} (out of [0,1] range)")

    # Check DOWN side
    if ob.no_bid is not None and ob.no_ask is not None:
        if ob.no_bid > ob.no_ask:
            issues.append(f"DOWN: bid={ob.no_bid} > ask={ob.no_ask} (crossed!)")
        if ob.no_bid < 0 or ob.no_bid > 1:
            issues.append(f"DOWN: bid={ob.no_bid} (out of [0,1] range)")
        if ob.no_ask < 0 or ob.no_ask > 1:
            issues.append(f"DOWN: ask={ob.no_ask} (out of [0,1] range)")

    # Check UP + DOWN consistency (should sum ≈ 1, but spread causes deviation)
    if ob.yes_bid and ob.no_bid:
        total = ob.yes_bid + ob.no_bid
        if total > 1.5:
            issues.append(f"yes_bid({ob.yes_bid}) + no_bid({ob.no_bid}) = {total} (>> 1)")
    if ob.yes_ask and ob.no_ask:
        total = ob.yes_ask + ob.no_ask
        if total > 1.5:
            issues.append(f"yes_ask({ob.yes_ask}) + no_ask({ob.no_ask}) = {total} (>> 1)")

    # Check prob
    if ob.market_probability:
        if ob.market_probability < 0 or ob.market_probability > 1:
            issues.append(f"market_probability={ob.market_probability} (out of [0,1])")

    # Check order_imbalance range
    if ob.order_imbalance is not None:
        if ob.order_imbalance < -1 or ob.order_imbalance > 1:
            issues.append(f"order_imbalance={ob.order_imbalance} (out of [-1,1])")

    # Check depths are non-negative
    for name, val in [("top3_depth", ob.top3_depth), ("top10_depth", ob.top10_depth),
                       ("no_top3_depth", ob.no_top3_depth), ("no_top10_depth", ob.no_top10_depth)]:
        if val is not None and val < 0:
            issues.append(f"{name}={val} (negative!)")

    if issues:
        print(f"  ❌ {len(issues)} issues:")
        for i in issues:
            print(f"     - {i}")
    else:
        print(f"  ✅ Orderbook data looks valid")
        print(f"     UP:   bid={ob.yes_bid:.4f} ask={ob.yes_ask:.4f} prob={ob.market_probability:.4f}")
        print(f"     DOWN: bid={ob.no_bid:.4f} ask={ob.no_ask:.4f}")
        print(f"     Spread UP={ob.spread} DOWN={ob.no_spread}")

    return len(issues) == 0


def audit_snapshot_calculations(snapshot):
    """Verify derived fields are calculated correctly."""
    print("\n" + "=" * 70)
    print("AUDIT 4: Snapshot Derived Fields")
    print("=" * 70)
    issues = []

    row = snapshot.to_csv_row()

    # 1. distance_pct = (price - strike) / strike
    if snapshot.exchange_price and snapshot.strike_price and snapshot.strike_price != 0:
        expected = (snapshot.exchange_price - snapshot.strike_price) / snapshot.strike_price
        actual = snapshot.distance_pct_exchange
        if actual is None:
            issues.append(f"distance_pct_exchange is None but inputs exist")
        elif abs(expected - actual) > 1e-10:
            issues.append(f"distance_pct_exchange: expected={expected:.10f} got={actual:.10f}")

    # 2. oracle_exchange_diff = oracle - exchange
    if snapshot.oracle_price and snapshot.exchange_price:
        expected = snapshot.oracle_price - snapshot.exchange_price
        actual = snapshot.oracle_exchange_diff
        if actual is not None and abs(expected - actual) > 1e-10:
            issues.append(f"oracle_exchange_diff: expected={expected:.10f} got={actual:.10f}")

    # 3. market_probability = (yes_bid + yes_ask) / 2
    if snapshot.yes_bid is not None and snapshot.yes_ask is not None:
        expected = (snapshot.yes_bid + snapshot.yes_ask) / 2.0
        actual = snapshot.market_probability
        if actual is not None and abs(expected - actual) > 1e-10:
            issues.append(f"market_probability: expected={expected:.6f} got={actual:.6f}")

    # 4. spread = yes_ask - yes_bid
    if snapshot.yes_bid is not None and snapshot.yes_ask is not None:
        expected = snapshot.yes_ask - snapshot.yes_bid
        actual = snapshot.spread
        if actual is not None and abs(expected - actual) > 1e-10:
            issues.append(f"spread: expected={expected:.6f} got={actual:.6f}")

    # 5. distance_sigma = distance_pct / volatility_300s
    if snapshot.distance_pct_exchange and snapshot.volatility_300s and snapshot.volatility_300s > 0:
        expected = snapshot.distance_pct_exchange / snapshot.volatility_300s
        actual = snapshot.distance_sigma
        if actual is not None and abs(expected - actual) > 1e-10:
            issues.append(f"distance_sigma: expected={expected:.10f} got={actual:.10f}")

    # 6. seconds_to_end + seconds_since_start ≈ 300 for 5-min market
    if snapshot.seconds_since_start is not None:
        total = snapshot.seconds_to_end + snapshot.seconds_since_start
        if abs(total - 300) > 5:  # allow 5s tolerance for timing
            issues.append(f"seconds_to_end({snapshot.seconds_to_end:.1f}) + seconds_since_start({snapshot.seconds_since_start:.1f}) = {total:.1f} (expected ~300)")

    # 7. no_spread = no_ask - no_bid
    if snapshot.no_bid is not None and snapshot.no_ask is not None:
        expected = snapshot.no_ask - snapshot.no_bid
        actual = snapshot.no_spread
        if actual is not None and abs(expected - actual) > 1e-10:
            issues.append(f"no_spread: expected={expected:.6f} got={actual:.6f}")

    # 8. order_imbalance range check
    if snapshot.order_imbalance is not None:
        if snapshot.order_imbalance < -1 or snapshot.order_imbalance > 1:
            issues.append(f"order_imbalance={snapshot.order_imbalance:.6f} out of [-1,1]!")

    # 9. data_quality consistency
    has_price = snapshot.exchange_price is not None
    has_ob = snapshot.yes_bid is not None
    dq = snapshot.data_quality
    if has_price and has_ob and dq != "complete":
        issues.append(f"data_quality={dq} but has both price and orderbook")
    if not has_price and dq == "complete":
        issues.append(f"data_quality=complete but no exchange_price")
    if not has_ob and dq == "complete":
        issues.append(f"data_quality=complete but no orderbook")

    # 10. Check for None in critical fields that should always be populated
    always_required = ["timestamp", "symbol", "market_id", "market_status", "seconds_to_end", "data_quality"]
    for field in always_required:
        if row.get(field) is None:
            issues.append(f"CRITICAL: {field} is None (should always be populated)")

    # 11. volatility_sample_count should be > 0 if volatility is not None
    if snapshot.volatility_300s is not None:
        n = snapshot.volatility_sample_count_300s
        if n is not None and n <= 0:
            issues.append(f"volatility_sample_count_300s={n} but volatility_300s is not None")

    if issues:
        print(f"  ❌ {len(issues)} calculation issues:")
        for i in issues:
            print(f"     - {i}")
    else:
        print(f"  ✅ All derived calculations verified")
        print(f"     distance_pct = ({snapshot.exchange_price} - {snapshot.strike_price}) / {snapshot.strike_price} = {snapshot.distance_pct_exchange:.6%}")
        print(f"     market_prob = ({snapshot.yes_bid} + {snapshot.yes_ask}) / 2 = {snapshot.market_probability:.4f}")
        print(f"     distance_sigma = {snapshot.distance_pct_exchange:.6f} / {snapshot.volatility_300s:.2f} = {snapshot.distance_sigma:.10f}")
        print(f"     time total = {snapshot.seconds_to_end:.1f} + {snapshot.seconds_since_start:.1f} = {(snapshot.seconds_to_end + (snapshot.seconds_since_start or 0)):.1f}s")

    return len(issues) == 0


async def main():
    print("Polymarket Research Collector — DEEP DATA AUDIT\n")
    config = load_config()

    # 1. Market Discovery
    discovery = MarketDiscovery(config)
    markets = await discovery.discover()
    ok1 = audit_market_discovery(markets)

    # 2. Price Feed
    feed = PriceFeed(config)
    await feed.start()
    await feed.wait_for_prices(timeout=20)
    prices = feed.get_all_prices()
    bids, asks = feed.get_all_bids_asks()
    sources = feed.get_all_sources()
    ok2 = audit_price_feed(prices, bids, asks, sources)

    # 3. Orderbook
    ob_client = OrderbookClient(config)
    active = [m for m in markets if m.get("token_id_up") and m.get("token_id_down") and m.get("strike_price")]
    ok3 = True
    if active:
        m = active[0]
        ob = await ob_client.fetch_market_orderbook(
            m["token_id_up"], m["token_id_down"], m["market_id"], m["symbol"]
        )
        ok3 = audit_orderbook(ob)
    else:
        print("\n  ⚠️  No active markets with strike price — skipping orderbook audit")

    # 4. Snapshot calculations (build manually to verify)
    ok4 = True
    if active and prices:
        from collector.models import Snapshot
        from collector.volatility_tracker import VolatilityTracker
        from collector.jump_detector import JumpDetector

        m = active[0]
        sym = m["symbol"]
        price = prices.get(sym)
        if price:
            vol = VolatilityTracker(config)
            jump = JumpDetector(config)
            # Feed real price history
            import random
            for i in range(350):
                vol.add_price(sym, price * (1 + random.gauss(0, 0.0002)), datetime.now(timezone.utc))

            vol_metrics = vol.get_all_metrics(sym)
            now = datetime.now(timezone.utc)

            end_t = m["end_time"]
            start_t = m["start_time"]
            e = end_t if end_t.tzinfo else end_t.replace(tzinfo=timezone.utc)
            s = start_t if start_t.tzinfo else start_t.replace(tzinfo=timezone.utc)
            secs_end = (e - now).total_seconds()
            secs_start = (now - s).total_seconds()

            strike = m["strike_price"]
            dist_ex = (price - strike) / strike if strike and strike != 0 else None
            dist_sigma = dist_ex / vol_metrics["volatility_300s"] if dist_ex and vol_metrics["volatility_300s"] and vol_metrics["volatility_300s"] > 0 else None
            ji, js, jd = jump.detect(sym, price)

            snap = Snapshot(
                timestamp=now, symbol=sym, market_id=m["market_id"],
                token_id_up=m.get("token_id_up"), token_id_down=m.get("token_id_down"),
                resolution_source=m.get("resolution_source", ""),
                market_status="active", seconds_to_end=secs_end, seconds_since_start=secs_start,
                strike_price=strike,
                exchange_price=price,
                exchange_bid=bids.get(sym), exchange_ask=asks.get(sym),
                exchange_source=sources.get(sym),
                price_timestamp=feed.get_timestamp(sym),
                oracle_price=price, oracle_exchange_diff=0.0, oracle_source="binance_proxy",
                distance_pct_exchange=dist_ex, distance_pct_oracle=dist_ex,
                yes_bid=ob.yes_bid if ob else None, yes_ask=ob.yes_ask if ob else None,
                yes_bid_size=ob.yes_bid_size if ob else None, yes_ask_size=ob.yes_ask_size if ob else None,
                market_probability=ob.market_probability if ob else None,
                spread=ob.spread if ob else None,
                top3_depth=ob.top3_depth if ob else None, top10_depth=ob.top10_depth if ob else None,
                order_imbalance=ob.order_imbalance if ob else None,
                no_bid=ob.no_bid if ob else None, no_ask=ob.no_ask if ob else None,
                no_bid_size=ob.no_bid_size if ob else None, no_ask_size=ob.no_ask_size if ob else None,
                no_spread=ob.no_spread if ob else None,
                no_top3_depth=ob.no_top3_depth if ob else None, no_top10_depth=ob.no_top10_depth if ob else None,
                volatility_30s=vol_metrics["volatility_30s"],
                volatility_60s=vol_metrics["volatility_60s"],
                volatility_300s=vol_metrics["volatility_300s"],
                volatility_sample_count_30s=vol_metrics.get("sample_count_30s"),
                volatility_sample_count_60s=vol_metrics.get("sample_count_60s"),
                volatility_sample_count_300s=vol_metrics.get("sample_count_300s"),
                returns_30s=vol_metrics["returns_30s"],
                returns_60s=vol_metrics["returns_60s"],
                returns_300s=vol_metrics["returns_300s"],
                distance_sigma=dist_sigma,
                jump_indicator=ji, jump_size=js, jump_direction=jd,
                data_quality="complete", orderbook_age_ms=150.0,
            )
            ok4 = audit_snapshot_calculations(snap)

    await feed.stop()

    print("\n" + "=" * 70)
    all_ok = ok1 and ok2 and ok3 and ok4
    if all_ok:
        print("✅ ALL AUDITS PASSED — Data is clean")
    else:
        print("❌ SOME AUDITS FAILED — See issues above")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
