#!/usr/bin/env python3
"""Probability Map Builder — reads CSV snapshots and builds win-rate probability map.

Usage:
    python build_probability_map.py                      # Default data dir
    python build_probability_map.py --data-dir ./data    # Custom data dir
    python build_probability_map.py --output prob.csv    # Custom output

Output: probability_map.csv with columns:
    symbol, seconds_to_end, distance_pct_bucket, volatility_bucket,
    sample_count, win_rate
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

# Bucket definitions
DISTANCE_PCT_BUCKETS = [
    (-1.0, -0.005, "<= -0.50%"),
    (-0.005, -0.003, "-0.50% to -0.30%"),
    (-0.003, -0.002, "-0.30% to -0.20%"),
    (-0.002, -0.001, "-0.20% to -0.10%"),
    (-0.001, -0.0005, "-0.10% to -0.05%"),
    (-0.0005, 0.0005, "-0.05% to +0.05%"),
    (0.0005, 0.001, "+0.05% to +0.10%"),
    (0.001, 0.002, "+0.10% to +0.20%"),
    (0.002, 0.003, "+0.20% to +0.30%"),
    (0.003, 0.005, "+0.30% to +0.50%"),
    (0.005, 1.0, ">= +0.50%"),
]

SECONDS_TO_END_BUCKETS = [
    (300, 240, "300-240s"),
    (240, 180, "240-180s"),
    (180, 120, "180-120s"),
    (120, 90, "120-90s"),
    (90, 60, "90-60s"),
    (60, 30, "60-30s"),
    (30, 10, "30-10s"),
    (10, 0, "10-0s"),
]

VOLATILITY_BUCKETS = [
    (0, 0.5, "LOW_VOL"),
    (0.5, 1.0, "MED_VOL"),
    (1.0, 5.0, "HIGH_VOL"),
    (5.0, float("inf"), "EXTREME_VOL"),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build probability map from collected CSV snapshots",
    )
    parser.add_argument(
        "--data-dir",
        type=str,
        default="./data",
        help="Directory containing per-symbol CSV data (default: ./data)",
    )
    parser.add_argument(
        "--output",
        type=str,
        default="probability_map.csv",
        help="Output CSV path (default: probability_map.csv)",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Comma-separated symbols to include (default: all found)",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser.parse_args()


def bucket_value(
    value: float, buckets: list[tuple[float, float, str]]
) -> Optional[str]:
    """Assign a value to a bucket label."""
    for low, high, label in buckets:
        if low <= value < high:
            return label
    return None


def load_snapshots(data_dir: Path, symbols: Optional[list[str]] = None) -> pd.DataFrame:
    """Load all snapshot CSVs into a single DataFrame."""
    frames = []

    for symbol_dir in sorted(data_dir.iterdir()):
        if not symbol_dir.is_dir():
            continue

        symbol = symbol_dir.name
        if symbols and symbol not in symbols:
            continue

        csv_files = sorted(symbol_dir.glob("snapshots_*.csv"))
        if not csv_files:
            csv_files = sorted(symbol_dir.glob("snapshots.csv"))

        for csv_file in csv_files:
            try:
                df = pd.read_csv(csv_file)
                if "symbol" not in df.columns:
                    df["symbol"] = symbol
                frames.append(df)
                logger.info("Loaded %s: %d rows", csv_file, len(df))
            except Exception as exc:
                logger.warning("Failed to load %s: %s", csv_file, exc)

    if not frames:
        raise ValueError(f"No snapshot data found in {data_dir}")

    combined = pd.concat(frames, ignore_index=True)
    logger.info("Total snapshots loaded: %d", len(combined))
    return combined


def load_markets(data_dir: Path, symbols: Optional[list[str]] = None) -> pd.DataFrame:
    """Load all markets.csv files."""
    frames = []

    for symbol_dir in sorted(data_dir.iterdir()):
        if not symbol_dir.is_dir():
            continue

        symbol = symbol_dir.name
        if symbols and symbol not in symbols:
            continue

        markets_file = symbol_dir / "markets.csv"
        if not markets_file.exists():
            continue

        try:
            df = pd.read_csv(markets_file)
            frames.append(df)
            logger.info("Loaded %s: %d markets", markets_file, len(df))
        except Exception as exc:
            logger.warning("Failed to load %s: %s", markets_file, exc)

    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True)


def build_probability_map(
    snapshots: pd.DataFrame,
    markets: pd.DataFrame,
) -> pd.DataFrame:
    """Build probability map from snapshot and market data.

    For each (symbol, seconds_to_end bucket, distance_pct bucket, volatility bucket),
    calculate sample_count and win_rate.

    Win rate = percentage of snapshots where the market eventually resolved to YES.
    """
    if markets.empty:
        logger.warning("No market settlement data found — win rates will be missing")
        return _build_without_settlements(snapshots)

    # Merge market results onto snapshots
    # Each snapshot has a market_id; join with markets to get market_result
    snapshots = snapshots.merge(
        markets[["market_id", "market_result"]],
        on="market_id",
        how="left",
    )

    # Create YES_WIN indicator
    snapshots["yes_win"] = (snapshots["market_result"] == "YES_WIN").astype(int)
    snapshots["no_win"] = (snapshots["market_result"] == "NO_WIN").astype(int)
    snapshots["settled"] = snapshots["market_result"].notna()

    return _compute_buckets(snapshots)


def _build_without_settlements(snapshots: pd.DataFrame) -> pd.DataFrame:
    """Build map without settlement data (market_probability only)."""
    logger.info("Building probability map from market_probability only (no settlements)")

    snapshots = snapshots.copy()
    # Use market_probability as a proxy — it IS the market's implied probability
    # No win_rate without settlements; use avg_market_probability instead

    records = []

    for symbol in sorted(snapshots["symbol"].dropna().unique()):
        sym_data = snapshots[snapshots["symbol"] == symbol]

        for sec_low, sec_high, sec_label in SECONDS_TO_END_BUCKETS:
            sec_mask = (sym_data["seconds_to_end"] >= sec_low) & (
                sym_data["seconds_to_end"] < sec_high
            )
            sec_data = sym_data[sec_mask]

            if len(sec_data) == 0:
                continue

            for dist_low, dist_high, dist_label in DISTANCE_PCT_BUCKETS:
                if "distance_pct_exchange" not in sec_data.columns:
                    continue
                dist_mask = (
                    sec_data["distance_pct_exchange"] >= dist_low
                ) & (sec_data["distance_pct_exchange"] < dist_high)
                dist_data = sec_data[dist_mask]

                if len(dist_data) == 0:
                    continue

                for vol_low, vol_high, vol_label in VOLATILITY_BUCKETS:
                    if "volatility_300s" not in dist_data.columns:
                        continue
                    vol_data = dist_data[
                        (dist_data["volatility_300s"] >= vol_low)
                        & (dist_data["volatility_300s"] < vol_high)
                    ]

                    if len(vol_data) == 0:
                        continue

                    sample_count = len(vol_data)
                    avg_market_prob = vol_data["market_probability"].mean() if "market_probability" in vol_data.columns else None

                    records.append({
                        "symbol": symbol,
                        "seconds_to_end": sec_label,
                        "distance_pct_bucket": dist_label,
                        "volatility_bucket": vol_label,
                        "sample_count": sample_count,
                        "win_rate": None,  # No settlement data
                        "avg_market_probability": round(avg_market_prob, 4) if avg_market_prob is not None else None,
                    })

    return pd.DataFrame(records)


def _compute_buckets(snapshots: pd.DataFrame) -> pd.DataFrame:
    """Compute bucketed win-rate statistics."""
    records = []

    for symbol in sorted(snapshots["symbol"].dropna().unique()):
        sym_data = snapshots[snapshots["symbol"] == symbol]

        for sec_low, sec_high, sec_label in SECONDS_TO_END_BUCKETS:
            sec_mask = (sym_data["seconds_to_end"] >= sec_low) & (
                sym_data["seconds_to_end"] < sec_high
            )
            sec_data = sym_data[sec_mask]

            if len(sec_data) == 0:
                continue

            for dist_low, dist_high, dist_label in DISTANCE_PCT_BUCKETS:
                if "distance_pct_exchange" not in sec_data.columns:
                    continue
                dist_mask = (
                    sec_data["distance_pct_exchange"] >= dist_low
                ) & (sec_data["distance_pct_exchange"] < dist_high)
                dist_data = sec_data[dist_mask]

                if len(dist_data) == 0:
                    continue

                for vol_low, vol_high, vol_label in VOLATILITY_BUCKETS:
                    if "volatility_300s" not in dist_data.columns:
                        continue
                    vol_data = dist_data[
                        (dist_data["volatility_300s"] >= vol_low)
                        & (dist_data["volatility_300s"] < vol_high)
                    ]

                    if len(vol_data) == 0:
                        continue

                    sample_count = len(vol_data)

                    # Win rate from settled markets only
                    settled = vol_data[vol_data["settled"]]
                    if len(settled) > 0:
                        win_rate = settled["yes_win"].mean()
                    else:
                        win_rate = None

                    # Average market probability (from all snapshots)
                    avg_market_prob = vol_data["market_probability"].mean() if "market_probability" in vol_data.columns else None

                    records.append({
                        "symbol": symbol,
                        "seconds_to_end": sec_label,
                        "distance_pct_bucket": dist_label,
                        "volatility_bucket": vol_label,
                        "sample_count": sample_count,
                        "win_rate": round(win_rate, 4) if win_rate is not None else None,
                        "avg_market_probability": round(avg_market_prob, 4) if avg_market_prob is not None else None,
                    })

    return pd.DataFrame(records)


def export_probability_map(df: pd.DataFrame, output_path: str) -> None:
    """Export probability map to CSV."""
    if df.empty:
        logger.warning("No data to export — empty probability map")
        return

    # Sort for readability
    df = df.sort_values(
        ["symbol", "seconds_to_end", "distance_pct_bucket", "volatility_bucket"]
    )

    df.to_csv(output_path, index=False)
    logger.info("Probability map exported: %s (%d rows)", output_path, len(df))

    # Print summary
    print(f"\n{'='*80}")
    print(f"Probability Map Summary")
    print(f"{'='*80}")
    print(f"Rows: {len(df)}")
    print(f"Symbols: {sorted(df['symbol'].dropna().unique())}")
    print(f"Time buckets: {sorted(df['seconds_to_end'].dropna().unique())}")
    print(f"Distance buckets: {sorted(df['distance_pct_bucket'].dropna().unique())}")
    print(f"Total samples: {df['sample_count'].sum():,}")

    if "win_rate" in df.columns and df["win_rate"].notna().any():
        settled_rows = df[df["win_rate"].notna()]
        print(f"\nTop 10 Win Rate Entries (min 10 samples):")
        top = settled_rows[settled_rows["sample_count"] >= 10].nlargest(10, "win_rate")
        for _, row in top.iterrows():
            print(
                f"  {row['symbol']:5s} | {row['seconds_to_end']:10s} | "
                f"{row['distance_pct_bucket']:20s} | {row['volatility_bucket']:12s} | "
                f"n={int(row['sample_count']):5d} | win={row['win_rate']:.1%}"
            )

    print(f"\nOutput: {output_path}")
    print(f"{'='*80}\n")


def main() -> None:
    args = parse_args()

    # Setup logging
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()),
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    data_dir = Path(args.data_dir)
    if not data_dir.exists():
        logger.error("Data directory not found: %s", data_dir)
        sys.exit(1)

    symbols = None
    if args.symbols:
        symbols = [s.strip().upper() for s in args.symbols.split(",")]

    try:
        # Load data
        snapshots = load_snapshots(data_dir, symbols)
        markets = load_markets(data_dir, symbols)

        # Build probability map
        prob_map = build_probability_map(snapshots, markets)

        # Export
        export_probability_map(prob_map, args.output)

    except Exception as exc:
        logger.error("Failed to build probability map: %s", exc, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
