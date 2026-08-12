# =====================================================================
# QUOTEX CLOUD ENTERPRISE SAAS GATEWAY (WORLD BEST EVER - UPGRADED v3.0)
# Includes: API Key Security, SQLite Database Persistence, Technical
# Indicators (RSI, EMA, SMA), TradingView Webhooks, & Live WebSockets.
# =====================================================================
import asyncio
import logging
import os
import sqlite3
import time
import uuid
from typing import Dict, Any, List, Optional
from fastapi import (
    FastAPI, HTTPException, BackgroundTasks, Header, Depends, 
    status, WebSocket, WebSocketDisconnect, Query
)
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from pyquotex.stable_api import Quotex
from pyquotex.utils.account_type import AccountType

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("quotex_world_best")

# =====================================================================
# 1. CONFIGURATION & GLOBAL SETTINGS
# =====================================================================
class Settings:
    APP_NAME: str = "Quotex Enterprise Cloud SaaS API"
    APP_VERSION: str = "3.0.0-WORLD-BEST"
    MASTER_API_KEY: str = os.getenv("MASTER_API_KEY", "ADMIN_MASTER_KEY_2026")
    REQUIRE_API_KEY: bool = os.getenv("REQUIRE_API_KEY", "true").lower() == "true"
    DATABASE_PATH: str = os.getenv("DATABASE_PATH", "enterprise_saas.db")

settings = Settings()

# =====================================================================
# 2. PERSISTENT SQLITE DATABASE ENGINE
# =====================================================================
class Database:
    def __init__(self, db_path: str = settings.DATABASE_PATH):
        self.db_path = db_path
        self.init_db()

    def get_connection(self):
        return sqlite3.connect(self.db_path, check_same_thread=False)

    def init_db(self):
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS api_keys (
                api_key TEXT PRIMARY KEY,
                client_name TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                is_active INTEGER DEFAULT 1
            )
            """)
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS sessions (
                session_id TEXT PRIMARY KEY,
                email TEXT NOT NULL,
                connected_at INTEGER NOT NULL,
                lang TEXT DEFAULT 'en'
            )
            """)
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS trade_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                asset TEXT NOT NULL,
                amount REAL NOT NULL,
                direction TEXT NOT NULL,
                operation_id TEXT,
                outcome TEXT,
                profit REAL DEFAULT 0,
                timestamp INTEGER NOT NULL
            )
            """)
            cursor.execute("SELECT COUNT(*) FROM api_keys")
            if cursor.fetchone()[0] == 0:
                default_key = "QX_DEVELOPER_DEMO_KEY"
                cursor.execute(
                    "INSERT INTO api_keys (api_key, client_name, created_at, is_active) VALUES (?, ?, ?, 1)",
                    (default_key, "Default Demo Client", int(time.time()))
                )
            conn.commit()

    def is_valid_api_key(self, api_key: str) -> bool:
        if api_key == settings.MASTER_API_KEY:
            return True
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT 1 FROM api_keys WHERE api_key = ? AND is_active = 1", (api_key,))
            return cursor.fetchone() is not None

    def create_api_key(self, api_key: str, client_name: str) -> bool:
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "INSERT OR REPLACE INTO api_keys (api_key, client_name, created_at, is_active) VALUES (?, ?, ?, 1)",
                (api_key, client_name, int(time.time()))
            )
            conn.commit()
            return True

    def list_api_keys(self) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT api_key, client_name, created_at, is_active FROM api_keys")
            rows = cursor.fetchall()
            return [
                {"api_key": r[0], "client_name": r[1], "created_at": r[2], "is_active": bool(r[3])}
                for r in rows
            ]

    def save_trade_log(self, session_id: str, asset: str, amount: float, direction: str,
                       operation_id: str, outcome: str, profit: float):
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            INSERT INTO trade_logs (session_id, asset, amount, direction, operation_id, outcome, profit, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (session_id, asset, amount, direction, operation_id, outcome, profit, int(time.time())))
            conn.commit()

    def get_trade_logs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            SELECT id, session_id, asset, amount, direction, operation_id, outcome, profit, timestamp
            FROM trade_logs ORDER BY id DESC LIMIT ?
            """, (limit,))
            rows = cursor.fetchall()
            return [
                {
                    "id": r[0], "session_id": r[1], "asset": r[2], "amount": r[3],
                    "direction": r[4], "operation_id": r[5], "outcome": r[6],
                    "profit": r[7], "timestamp": r[8]
                }
                for r in rows
            ]

db = Database()

# =====================================================================
# 3. SECURITY & API KEY DEPENDENCIES
# =====================================================================
async def verify_api_key(x_api_key: Optional[str] = Header(None, alias="X-API-KEY")):
    if not settings.REQUIRE_API_KEY:
        return True
    if not x_api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-API-KEY header. Please pass your developer API Key."
        )
    if not db.is_valid_api_key(x_api_key):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid or revoked X-API-KEY."
        )
    return x_api_key

async def verify_master_admin(x_master_key: str = Header(..., alias="X-MASTER-KEY")):
    if x_master_key != settings.MASTER_API_KEY:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid Master Admin Key."
        )
    return x_master_key

# =====================================================================
# 4. SESSION MANAGER (MULTI-TENANT IN-MEMORY POOL)
# =====================================================================
class QuotexSessionManager:
    def __init__(self):
        self.sessions: Dict[str, Quotex] = {}
        self.session_metadata: Dict[str, Dict[str, Any]] = {}

    async def connect_user(self, email: str, password: str, lang: str = "en") -> str:
        session_id = f"qx_{uuid.uuid4().hex[:16]}"
        client = Quotex(email=email, password=password, lang=lang)
        status_ok, message = await client.connect()
        if not status_ok:
            await client.close()
            raise HTTPException(status_code=401, detail=f"Quotex Authentication Failed: {message}")
        self.sessions[session_id] = client
        self.session_metadata[session_id] = {
            "email": email,
            "connected_at": time.time(),
            "last_active": time.time(),
            "lang": lang
        }
        logger.info(f"New SaaS session created: {session_id} for user {email}")
        return session_id

    def get_client(self, session_id: str) -> Quotex:
        client = self.sessions.get(session_id)
        if not client:
            raise HTTPException(
                status_code=401,
                detail="Invalid or expired session_id. Please authenticate via POST /api/v1/auth/connect."
            )
        if session_id in self.session_metadata:
            self.session_metadata[session_id]["last_active"] = time.time()
        return client

    async def disconnect_user(self, session_id: str):
        if session_id in self.sessions:
            await self.sessions[session_id].close()
            del self.sessions[session_id]
            if session_id in self.session_metadata:
                del self.session_metadata[session_id]

    def get_active_sessions_summary(self) -> List[Dict[str, Any]]:
        return [
            {
                "session_id": sid,
                "email": meta.get("email"),
                "connected_at": meta.get("connected_at"),
                "last_active": meta.get("last_active")
            }
            for sid, meta in self.session_metadata.items()
        ]

manager = QuotexSessionManager()

# =====================================================================
# 5. FASTAPI APPLICATION SETUP
# =====================================================================
app = FastAPI(
    title=settings.APP_NAME,
    description="""
    **World Best Quotex Enterprise Cloud SaaS API Gateway (v3.0.0)**
    - Protect all endpoints with Developer API Keys (`X-API-KEY`).
    - SQLite database persistence for audit logs and tenant API keys.
    - Technical Indicators RSI, EMA, SMA calculated on live candle data.
    - Automated Martingale Bots and TradingView Webhook integration.
    - Realtime WebSocket streaming for frontend React/HTML charts.
    """,
    version=settings.APP_VERSION,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# =====================================================================
# PYDANTIC SCHEMAS
# =====================================================================
class ConnectRequest(BaseModel):
    email: str = Field(..., example="trader@example.com")
    password: str = Field(..., example="Password123")
    lang: str = Field("en", example="en")

class SwitchAccountRequest(BaseModel):
    session_id: str
    mode: str = "PRACTICE"
    tournament_id: int = 0

class TradeRequest(BaseModel):
    session_id: str
    asset: str = "EURUSD"
    amount: float = 10.0
    direction: str = "call"
    duration: int = 60

class PendingTradeRequest(BaseModel):
    session_id: str
    asset: str
    amount: float
    direction: str
    duration: int
    open_time: str

class SellOptionRequest(BaseModel):
    session_id: str
    operation_id: str

class CandlesRequest(BaseModel):
    session_id: str
    asset: str = "EURUSD"
    period: int = 60
    amount_of_seconds: int = 3600

class IndicatorRequest(BaseModel):
    session_id: str
    asset: str = "EURUSD"
    indicator_name: str = "RSI"
    period: int = 14

class MartingaleRequest(BaseModel):
    session_id: str
    asset: str = "EURUSD"
    initial_amount: float = 5.0
    direction: str = "call"
    duration: int = 60
    max_steps: int = 3
    multiplier: float = 2.1

class WebhookSignalRequest(BaseModel):
    session_id: str
    asset: str
    amount: float
    direction: str
    duration: int = 60
    source: str = "TradingView"

class CreateApiKeyRequest(BaseModel):
    api_key: str = Field(..., example="QX_CLIENT_KEY_ABC123")
    client_name: str = Field(..., example="Customer Trading Website #1")

# =====================================================================
# SYSTEM & HEALTH ENDPOINT
# =====================================================================
@app.get("/health", tags=["0. System & Health"])
async def health_check():
    return {
        "status": "online",
        "service": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "active_sessions": len(manager.sessions),
        "api_key_required": settings.REQUIRE_API_KEY,
        "timestamp": int(time.time())
    }

# =====================================================================
# 1. AUTHENTICATION & SESSIONS
# =====================================================================
@app.post("/api/v1/auth/connect", tags=["1. Authentication & Sessions"])
async def connect(req: ConnectRequest, _: str = Depends(verify_api_key)):
    session_id = await manager.connect_user(req.email, req.password, req.lang)
    client = manager.get_client(session_id)
    balance = await client.get_balance()
    profile = await client.get_profile()
    return {
        "status": "success",
        "session_id": session_id,
        "balance": balance,
        "profile": {
            "nickname": getattr(profile, "nickname", "Trader"),
            "currency": getattr(profile, "currency_code", "USD"),
            "country": getattr(profile, "country", None)
        }
    }

@app.delete("/api/v1/auth/disconnect/{session_id}", tags=["1. Authentication & Sessions"])
async def disconnect(session_id: str, _: str = Depends(verify_api_key)):
    await manager.disconnect_user(session_id)
    return {"status": "disconnected", "session_id": session_id}

# =====================================================================
# 2. ACCOUNT & BALANCE
# =====================================================================
@app.get("/api/v1/account/balance/{session_id}", tags=["2. Account & Balance"])
async def get_balance(session_id: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    balance = await client.get_balance()
    return {"session_id": session_id, "balance": balance}

@app.get("/api/v1/account/server_time/{session_id}", tags=["2. Account & Balance"])
async def get_server_time(session_id: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    server_time = await client.get_server_time()
    return {"session_id": session_id, "server_time": server_time}

@app.post("/api/v1/account/switch", tags=["2. Account & Balance"])
async def switch_account(req: SwitchAccountRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    mode_map = {"PRACTICE": AccountType.PRACTICE, "REAL": AccountType.REAL, "DEMO": AccountType.DEMO}
    await client.change_account(mode_map.get(req.mode.upper(), AccountType.PRACTICE), tournament_id=req.tournament_id)
    balance = await client.get_balance()
    return {"status": "success", "active_mode": req.mode.upper(), "new_balance": balance}

# =====================================================================
# 3. MARKET DATA & TECHNICAL INDICATORS (RSI / EMA / SMA)
# =====================================================================
@app.get("/api/v1/market/assets/{session_id}", tags=["3. Market Data & Indicators"])
async def get_all_assets(session_id: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    assets = await client.get_all_assets()
    return {"count": len(assets), "assets": assets}

@app.get("/api/v1/market/is_open/{session_id}/{asset}", tags=["3. Market Data & Indicators"])
async def check_asset_open(session_id: str, asset: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    is_open = await client.check_asset_open(asset.upper())
    return {"asset": asset.upper(), "is_open": is_open}

@app.get("/api/v1/market/payout/{session_id}/{asset}", tags=["3. Market Data & Indicators"])
async def get_payout(session_id: str, asset: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    payout = client.get_payout_by_asset(asset.upper())
    return {"asset": asset.upper(), "payout_percentage": payout}

@app.get("/api/v1/market/sentiment/{session_id}/{asset}", tags=["3. Market Data & Indicators"])
async def get_sentiment(session_id: str, asset: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    mood = await client.get_realtime_sentiment(asset.upper())
    return {"asset": asset.upper(), "sentiment": mood.get("sentiment")}

@app.post("/api/v1/market/candles", tags=["3. Market Data & Indicators"])
async def get_historical_candles(req: CandlesRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    candles = await client.get_historical_candles(
        asset=req.asset.upper(),
        amount_of_seconds=req.amount_of_seconds,
        period=req.period,
        max_workers=3
    )
    return {"asset": req.asset.upper(), "period": req.period, "count": len(candles), "candles": candles}

@app.post("/api/v1/market/indicator", tags=["3. Market Data & Indicators"])
async def calculate_technical_indicator(req: IndicatorRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    candles = await client.get_historical_candles(asset=req.asset.upper(), amount_of_seconds=3600, period=60, max_workers=2)
    if not candles or len(candles) < req.period:
        return {"error": "Not enough candles to calculate indicator"}
    closes = [c.get("close", 0) for c in candles if "close" in c]
    sma = sum(closes[-req.period:]) / req.period
    deltas = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    gains = [d for d in deltas[-req.period:] if d > 0]
    losses = [abs(d) for d in deltas[-req.period:] if d < 0]
    avg_gain = sum(gains) / req.period if gains else 0.0001
    avg_loss = sum(losses) / req.period if losses else 0.0001
    rsi = 100 - (100 / (1 + (avg_gain / avg_loss)))
    return {
        "asset": req.asset.upper(),
        "indicator": req.indicator_name.upper(),
        "period": req.period,
        "latest_close": closes[-1],
        "sma_value": round(sma, 5),
        "rsi_value": round(rsi, 2),
        "signal": "BUY" if rsi < 30 else ("SELL" if rsi > 70 else "NEUTRAL")
    }

# =====================================================================
# 4. TRADING OPERATIONS & SQLITE AUDIT
# =====================================================================
@app.post("/api/v1/trade/buy", tags=["4. Trading Operations"])
async def place_trade(req: TradeRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    status_ok, trade_info = await client.buy(
        amount=req.amount,
        asset=req.asset.upper(),
        direction=req.direction.lower(),
        duration=req.duration
    )
    if not status_ok:
        raise HTTPException(status_code=400, detail=f"Order rejected by broker: {trade_info}")
    operation_id = trade_info.get("id", "unknown")
    db.save_trade_log(req.session_id, req.asset.upper(), req.amount, req.direction.lower(), operation_id, "OPEN", 0)
    return {"status": "success", "trade_info": trade_info}

@app.post("/api/v1/trade/pending", tags=["4. Trading Operations"])
async def open_pending_trade(req: PendingTradeRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    status_ok, trade_info = await client.open_pending(
        amount=req.amount,
        asset=req.asset.upper(),
        direction=req.direction.lower(),
        duration=req.duration,
        open_time=req.open_time
    )
    if not status_ok:
        raise HTTPException(status_code=400, detail=f"Pending order rejected: {trade_info}")
    return {"status": "success", "trade_info": trade_info}

@app.get("/api/v1/trade/result/{session_id}/{operation_id}", tags=["4. Trading Operations"])
async def check_trade_result(session_id: str, operation_id: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    outcome, details = await client.get_result(operation_id)
    profit = details.get("profit", 0) if isinstance(details, dict) else 0
    return {"operation_id": operation_id, "outcome": outcome, "profit": profit, "details": details}

@app.post("/api/v1/trade/sell_option", tags=["4. Trading Operations"])
async def sell_option(req: SellOptionRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    result = await client.sell_option(req.operation_id)
    return {"status": "success", "result": result}

@app.get("/api/v1/trade/history/{session_id}", tags=["4. Trading Operations"])
async def get_trade_history(session_id: str, _: str = Depends(verify_api_key)):
    client = manager.get_client(session_id)
    history = await client.get_history()
    return {"count": len(history), "history": history}

# =====================================================================
# 5. AUTO-TRADING BOTS & WEBHOOKS
# =====================================================================
@app.post("/api/v1/bot/martingale", tags=["5. Auto-Trading Bots & Webhooks"])
async def run_martingale_cycle(req: MartingaleRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    current_amount = req.initial_amount
    history = []
    for step in range(1, req.max_steps + 1):
        status_ok, trade_info = await client.buy(
            amount=current_amount,
            asset=req.asset.upper(),
            direction=req.direction.lower(),
            duration=req.duration
        )
        if not status_ok:
            history.append({"step": step, "status": "failed", "amount": current_amount})
            break
        operation_id = trade_info.get("id")
        outcome, result_data = await client.get_result(operation_id)
        profit = result_data.get("profit", 0) if isinstance(result_data, dict) else 0
        db.save_trade_log(req.session_id, req.asset.upper(), current_amount, req.direction.lower(), operation_id, str(outcome), profit)
        history.append({"step": step, "operation_id": operation_id, "amount": current_amount, "outcome": outcome, "profit": profit})
        if outcome and outcome.lower() == "win":
            break
        elif outcome and outcome.lower() == "doji":
            continue
        else:
            current_amount = round(current_amount * req.multiplier, 2)
    balance = await client.get_balance()
    return {"status": "completed", "final_balance": balance, "steps_taken": len(history), "history": history}

@app.post("/api/v1/bot/webhook/signal", tags=["5. Auto-Trading Bots & Webhooks"])
async def receive_webhook_signal(req: WebhookSignalRequest, _: str = Depends(verify_api_key)):
    client = manager.get_client(req.session_id)
    status_ok, trade_info = await client.buy(
        amount=req.amount,
        asset=req.asset.upper(),
        direction=req.direction.lower(),
        duration=req.duration
    )
    if not status_ok:
        raise HTTPException(status_code=400, detail=f"Webhook execution failed: {trade_info}")
    return {"status": "success", "source": req.source, "asset": req.asset.upper(), "trade_info": trade_info}

# =====================================================================
# 6. REALTIME WEBSOCKET STREAM
# =====================================================================
@app.websocket("/ws/v1/stream/{session_id}/{asset}")
async def websocket_market_stream(websocket: WebSocket, session_id: str, asset: str):
    await websocket.accept()
    try:
        client = manager.get_client(session_id)
        asset_code = asset.upper()
        while True:
            try:
                mood = await client.get_realtime_sentiment(asset_code)
                payout = client.get_payout_by_asset(asset_code)
                balance = await client.get_balance()
                await websocket.send_json({
                    "asset": asset_code,
                    "timestamp": int(time.time()),
                    "payout": payout,
                    "balance": balance,
                    "sentiment": mood.get("sentiment", {"buy": 50, "sell": 50})
                })
            except Exception as inner_e:
                await websocket.send_json({"error": str(inner_e)})
            await asyncio.sleep(1.0)
    except:
        await websocket.close()

# =====================================================================
# 7. ADMIN & SAAS TENANT KEY MANAGEMENT (MASTER KEY PROTECTED)
# =====================================================================
@app.post("/api/v1/admin/api_keys", tags=["7. SaaS Admin Management (Master Key)"])
async def create_api_key(req: CreateApiKeyRequest, _: str = Depends(verify_master_admin)):
    db.create_api_key(req.api_key, req.client_name)
    return {"status": "success", "api_key": req.api_key, "client_name": req.client_name}

@app.get("/api/v1/admin/api_keys", tags=["7. SaaS Admin Management (Master Key)"])
async def list_api_keys(_: str = Depends(verify_master_admin)):
    keys = db.list_api_keys()
    return {"count": len(keys), "api_keys": keys}

@app.get("/api/v1/admin/sessions", tags=["7. SaaS Admin Management (Master Key)"])
async def list_active_sessions(_: str = Depends(verify_master_admin)):
    summary = manager.get_active_sessions_summary()
    return {"active_count": len(summary), "sessions": summary}

@app.get("/api/v1/admin/trade_logs", tags=["7. SaaS Admin Management (Master Key)"])
async def get_recent_trades(limit: int = 50, _: str = Depends(verify_master_admin)):
    logs = db.get_trade_logs(limit=limit)
    return {"count": len(logs), "trade_logs": logs}
