# Polymarket 5-Minute Crypto Research Collector

Long-running 24/7 data collection daemon for Polymarket 5-minute cryptocurrency markets.

## Supported Coins

BTC · ETH · SOL · XRP · DOGE · BNB · HYPE

## Quick Start

```bash
# Install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -e .

# Dry run — discover available markets
python main.py --dry-run

# Run the collector
python main.py

# Build probability map from collected data
python build_probability_map.py --data-dir ./data
```

## Configuration

Edit `settings.yaml` or create a copy:

```bash
python main.py --config my_settings.yaml
```

CLI overrides:

```bash
python main.py --symbols BTC,ETH --data-dir /mnt/data
```

## Output Structure

```
data/
├── BTC/
│   ├── snapshots_2026-06-08.csv   # All snapshots for BTC (daily rotation)
│   └── markets.csv                 # Completed market results
├── ETH/
│   ├── snapshots_2026-06-08.csv
│   └── markets.csv
├── ...
├── markets.db                      # SQLite state tracking
└── probability_map.csv             # Built by build_probability_map.py
```

## Snapshot Fields

| Field | Description |
|---|---|
| timestamp | ISO 8601 UTC |
| symbol | BTC/ETH/SOL/XRP/DOGE/BNB/HYPE |
| market_id | Polymarket market ID |
| seconds_to_end | Seconds until market close |
| strike_price | Opening/trigger price |
| exchange_price | Binance real-time price |
| oracle_price | Oracle reference price |
| oracle_exchange_diff | Oracle - Exchange |
| distance_pct_exchange | (price - strike) / strike |
| distance_pct_oracle | (oracle - strike) / strike |
| yes_bid / yes_ask | UP token orderbook |
| no_bid / no_ask | DOWN token orderbook |
| market_probability | (yes_bid + yes_ask) / 2 |
| spread | yes_ask - yes_bid |
| top3_depth / top10_depth | USDC depth |
| volatility_30s / 60s / 300s | Annualized volatility |
| returns_30s / 60s / 300s | Simple returns |
| distance_sigma | distance_pct / volatility_300s |
| jump_indicator | Boolean |
| jump_size / jump_direction | Jump metrics |

## Deployment (Linux VPS)

```bash
# Copy service file
sudo cp deploy/collector.service /etc/systemd/system/

# Edit user/paths as needed
sudo systemctl daemon-reload
sudo systemctl enable collector
sudo systemctl start collector
sudo systemctl status collector

# View logs
journalctl -u collector -f
```

## Probability Map

`build_probability_map.py` reads all collected data and produces:

```
symbol, seconds_to_end, distance_pct_bucket, volatility_bucket, sample_count, win_rate
BTC,    90-60s,         +0.10% to +0.20%,     LOW_VOL,           245,          0.73
ETH,    90-60s,         +0.10% to +0.20%,     LOW_VOL,           198,          0.71
...
```

This answers questions like:
- BTC at 90s remaining, distance_pct=+0.10% → historical win rate?
- SOL at 30s remaining, distance_pct=-0.10% → reversal rate?
