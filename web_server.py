#!/usr/bin/env python3
"""Web dashboard server — aiohttp + basic auth on port 9149.

Reads collected CSV data and serves it via REST API.
Frontend is a single-page Vue 3 + ECharts dashboard.
"""

from __future__ import annotations

import asyncio
import base64
import csv
import hashlib
import json
import logging
import os
import secrets
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import aiohttp
from aiohttp import web
from dotenv import load_dotenv

# ── Config ──
PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))
load_dotenv(PROJECT_ROOT / ".env")

DATA_DIR = Path(os.getenv("DATA_DIR", str(PROJECT_ROOT / "data")))
WEB_PORT = int(os.getenv("WEB_PORT", "9149"))
WEB_USERNAME = os.getenv("WEB_USERNAME", "zhan")
WEB_PASSWORD = os.getenv("WEB_PASSWORD", "qilai1314")

logger = logging.getLogger("web_server")

# ── Auth middleware ──
COOKIE_NAME = "crypto_collector_session"
_active_sessions: dict[str, float] = {}  # token → expiry


def check_basic_auth(request: web.Request) -> bool:
    """Validate Basic Auth header or session cookie."""
    # Check cookie first
    token = request.cookies.get(COOKIE_NAME)
    if token and token in _active_sessions:
        if _active_sessions[token] > asyncio.get_event_loop().time():
            return True
        _active_sessions.pop(token, None)

    # Check Authorization header
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Basic "):
        try:
            decoded = base64.b64decode(auth[6:]).decode("utf-8")
            username, password = decoded.split(":", 1)
            if username == WEB_USERNAME and password == WEB_PASSWORD:
                return True
        except Exception:
            pass

    return False


@web.middleware
async def auth_middleware(request: web.Request, handler) -> web.StreamResponse:
    """Middleware: require authentication for all routes except static/login."""
    path = request.path

    # Allow login/session endpoints and WebSocket (auth via query param)
    if path in ("/api/login", "/login", "/ws") or path.startswith("/static/"):
        return await handler(request)

    # Check auth
    if not check_basic_auth(request):
        if path.startswith("/api/"):
            return web.json_response({"error": "unauthorized"}, status=401)
        # For page requests, redirect to login
        raise web.HTTPFound("/login")

    return await handler(request)


# ── API Handlers ──
async def handle_login(request: web.Request) -> web.Response:
    """Login page / session creation."""
    if request.method == "POST":
        try:
            data = await request.json()
        except Exception:
            data = await request.post()
        username = data.get("username", "")
        password = data.get("password", "")

        if username == WEB_USERNAME and password == WEB_PASSWORD:
            token = secrets.token_hex(32)
            _active_sessions[token] = asyncio.get_event_loop().time() + 86400
            resp = web.json_response({"ok": True, "token": token})
            resp.set_cookie(COOKIE_NAME, token, max_age=86400, httponly=True)
            return resp
        return web.json_response({"ok": False, "error": "Invalid credentials"}, status=401)

    # GET → serve login page
    html = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Polymarket 数据看板 — 登录</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{background:#0a0e17;color:#e0e0e0;font-family:-apple-system,BlinkMacSystemFont,'PingFang SC','Microsoft YaHei',sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh}
.login-box{background:#141b24;border:1px solid #1e2d3d;border-radius:12px;padding:40px;width:380px;max-width:90vw}
h1{font-size:20px;margin-bottom:8px;color:#fff}
.sub{color:#6b7c93;font-size:13px;margin-bottom:28px}
input{width:100%;padding:12px 14px;margin-bottom:14px;border:1px solid #1e2d3d;border-radius:8px;background:#0d1117;color:#e0e0e0;font-size:15px;outline:none}
input:focus{border-color:#3b82f6}
button{width:100%;padding:12px;background:#3b82f6;color:#fff;border:none;border-radius:8px;font-size:15px;cursor:pointer;font-weight:600}
button:hover{background:#2563eb}
.error{color:#ef4444;font-size:13px;margin-bottom:12px;display:none}
</style>
</head>
<body>
<div class="login-box">
<h1>🔬 Polymarket 数据看板</h1>
<p class="sub">5分钟加密货币市场 — 实时研究数据</p>
<div class="error" id="error">用户名或密码错误</div>
<input type="text" id="username" placeholder="用户名" autofocus>
<input type="password" id="password" placeholder="密码">
<button onclick="login()">登 录</button>
</div>
<script>
async function login(){
 const u=document.getElementById('username').value;
 const p=document.getElementById('password').value;
 const r=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({username:u,password:p})});
 if(r.ok){window.location='/'}else{document.getElementById('error').style.display='block'}
}
document.getElementById('password').addEventListener('keydown',e=>{if(e.key==='Enter')login()});
</script>
</body>
</html>"""
    return web.Response(text=html, content_type="text/html")


async def handle_root(request: web.Request) -> web.Response:
    """Serve the main dashboard HTML."""
    return web.FileResponse(PROJECT_ROOT / "dashboard.html")


async def handle_api_snapshots_latest(request: web.Request) -> web.Response:
    """Get latest snapshot for each active market."""
    symbol_filter = request.query.get("symbol", "").upper()
    snapshots = _read_latest_snapshots(symbol_filter or None)
    return web.json_response(snapshots)


async def handle_api_snapshots_history(request: web.Request) -> web.Response:
    """Get recent snapshot history for charts."""
    symbol = request.query.get("symbol", "BTC").upper()
    seconds = int(request.query.get("seconds", "300"))
    limit = min(seconds, 600)  # max 10 minutes
    data = _read_snapshot_history(symbol, limit)
    return web.json_response(data)


async def handle_api_markets(request: web.Request) -> web.Response:
    """Get completed market results."""
    symbol = request.query.get("symbol", "").upper()
    markets = _read_markets(symbol or None)
    return web.json_response(markets)


async def handle_api_stats(request: web.Request) -> web.Response:
    """Get overview statistics."""
    stats = _compute_stats()
    return web.json_response(stats)


# ── Data readers ──
def _find_latest_csv(symbol_dir: Path) -> Optional[Path]:
    """Find the most recent snapshots CSV for a symbol."""
    csv_files = sorted(symbol_dir.glob("snapshots_*.csv"), reverse=True)
    if csv_files:
        return csv_files[0]
    # Fallback to non-rotated file
    fallback = symbol_dir / "snapshots.csv"
    return fallback if fallback.exists() else None


def _read_latest_snapshots(symbol: Optional[str] = None) -> list[dict]:
    """Read the most recent snapshot row for each market."""
    results = []
    symbols_to_check = (
        [symbol] if symbol
        else ["BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "HYPE"]
    )

    for sym in symbols_to_check:
        symbol_dir = DATA_DIR / sym
        if not symbol_dir.is_dir():
            continue

        csv_file = _find_latest_csv(symbol_dir)
        if not csv_file:
            continue

        try:
            with open(csv_file, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                rows = list(reader)

            if not rows:
                continue

            # Get unique markets — prefer active ones with strike prices
            recent = rows[-1000:]  # look at more rows
            seen_markets = set()
            # First pass: active markets with strike prices
            for row in reversed(recent):
                mid = row.get("market_id", "")
                status = row.get("market_status", "")
                strike = row.get("strike_price", "")
                if mid and mid not in seen_markets and status == "active" and strike and strike != "":
                    seen_markets.add(mid)
                    results.append(_clean_row(row))
            # Second pass: remaining markets (upcoming, ended, or missing strike)
            for row in reversed(recent):
                mid = row.get("market_id", "")
                if mid and mid not in seen_markets:
                    seen_markets.add(mid)
                    results.append(_clean_row(row))
                    if len(seen_markets) >= 30:
                        break
        except Exception as exc:
            logger.debug("Error reading %s: %s", csv_file, exc)

    return results


def _read_snapshot_history(symbol: str, limit: int) -> list[dict]:
    """Read recent snapshot history for a specific symbol."""
    symbol_dir = DATA_DIR / symbol
    if not symbol_dir.is_dir():
        return []

    csv_file = _find_latest_csv(symbol_dir)
    if not csv_file:
        return []

    results = []
    try:
        with open(csv_file, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            all_rows = list(reader)

        # Get the most recent market's data
        if all_rows:
            latest_market = all_rows[-1].get("market_id", "")
            for row in reversed(all_rows[-limit * 3:]):  # buffer for multi-market
                if row.get("market_id") == latest_market:
                    results.append(_clean_row(row))
                if len(results) >= limit:
                    break
            results.reverse()
    except Exception as exc:
        logger.debug("Error reading history %s: %s", csv_file, exc)

    return results


def _read_markets(symbol: Optional[str] = None) -> list[dict]:
    """Read completed market results."""
    results = []
    symbols_to_check = (
        [symbol] if symbol
        else ["BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "HYPE"]
    )

    for sym in symbols_to_check:
        markets_file = DATA_DIR / sym / "markets.csv"
        if not markets_file.exists():
            continue
        try:
            with open(markets_file, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    row["symbol"] = sym
                    results.append(row)
        except Exception:
            pass

    return results


def _compute_stats() -> dict:
    """Compute overview stats from collected data."""
    total_snapshots = 0
    total_markets = 0
    symbol_counts = {}

    for sym in ["BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "HYPE"]:
        symbol_dir = DATA_DIR / sym
        if not symbol_dir.is_dir():
            continue

        # Count snapshots
        for csv_file in symbol_dir.glob("snapshots_*.csv"):
            try:
                with open(csv_file, "r") as f:
                    count = sum(1 for _ in f) - 1  # minus header
                    total_snapshots += max(0, count)
            except Exception:
                pass

        # Count markets
        markets_file = symbol_dir / "markets.csv"
        if markets_file.exists():
            try:
                with open(markets_file, "r") as f:
                    count = sum(1 for _ in f) - 1
                    total_markets += max(0, count)
                    symbol_counts[sym] = max(0, count)
            except Exception:
                pass

    return {
        "total_snapshots": total_snapshots,
        "total_markets": total_markets,
        "symbol_markets": symbol_counts,
        "last_updated": datetime.now(timezone.utc).isoformat(),
    }


def _clean_row(row: dict) -> dict:
    """Clean and parse a CSV row for JSON output."""
    cleaned = {}
    for key, val in row.items():
        if val is None or val == "" or val == "None":
            cleaned[key] = None
        else:
            # Try to convert to number
            try:
                cleaned[key] = float(val)
            except (ValueError, TypeError):
                # Keep as string for booleans
                if val in ("True", "False"):
                    cleaned[key] = val == "True"
                else:
                    cleaned[key] = val
    return cleaned


# ── WebSocket broadcast ──
_BROADCAST_QUEUE: "asyncio.Queue[dict] | None" = None
_WS_CLIENTS: set[web.WebSocketResponse] = set()


def get_broadcast_queue() -> "asyncio.Queue":
    global _BROADCAST_QUEUE
    if _BROADCAST_QUEUE is None:
        import asyncio as _asyncio
        _BROADCAST_QUEUE = _asyncio.Queue(maxsize=500)
    return _BROADCAST_QUEUE


async def broadcast_snapshots(snapshots: list[dict]) -> None:
    """Push snapshots to all connected WebSocket clients."""
    clients = _WS_CLIENTS.copy()  # avoid mutation during iteration
    if not clients:
        return
    msg = json.dumps({"type": "snapshots", "data": snapshots})
    stale = set()
    for ws in clients:
        try:
            await ws.send_str(msg)
        except Exception:
            stale.add(ws)
    for ws in stale:
        _WS_CLIENTS.discard(ws)


async def handle_websocket(request: web.Request) -> web.WebSocketResponse:
    """WebSocket endpoint for real-time data push.

    Auth via token query param: ws://host:9149/ws?token=xxx
    """
    token = request.query.get("token", "")
    if token not in _active_sessions or _active_sessions.get(token, 0) < asyncio.get_event_loop().time():
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_str(json.dumps({"type": "error", "message": "unauthorized"}))
        await ws.close()
        return ws

    ws = web.WebSocketResponse()
    await ws.prepare(request)
    _WS_CLIENTS.add(ws)
    logger.info("WebSocket client connected (total: %d)", len(_WS_CLIENTS))

    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                if msg.data == "ping":
                    await ws.send_str(json.dumps({"type": "pong"}))
            elif msg.type in (web.WSMsgType.CLOSE, web.WSMsgType.ERROR):
                break
    finally:
        _WS_CLIENTS.discard(ws)
        logger.info("WebSocket client disconnected (total: %d)", len(_WS_CLIENTS))

    return ws


# ── App setup ──
def create_app() -> web.Application:
    app = web.Application(middlewares=[auth_middleware])

    # Auth routes (no auth required)
    app.router.add_get("/login", handle_login)
    app.router.add_post("/api/login", handle_login)

    # WebSocket (auth via token param, skip middleware)
    app.router.add_get("/ws", handle_websocket)

    # Main dashboard
    app.router.add_get("/", handle_root)

    # API routes
    app.router.add_get("/api/snapshots/latest", handle_api_snapshots_latest)
    app.router.add_get("/api/snapshots/history", handle_api_snapshots_history)
    app.router.add_get("/api/markets", handle_api_markets)
    app.router.add_get("/api/stats", handle_api_stats)

    return app


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    app = create_app()
    logger.info("Web dashboard starting on http://0.0.0.0:%d", WEB_PORT)
    logger.info("Auth: %s / %s", WEB_USERNAME, "*" * len(WEB_PASSWORD))
    web.run_app(app, host="0.0.0.0", port=WEB_PORT, print=lambda _: None)


if __name__ == "__main__":
    main()
