# pyright: reportMissingImports=false, reportMissingModuleSource=false, reportOptionalMemberAccess=false, reportGeneralTypeIssues=false
import importlib
import json
import lzma
import os
import statistics
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional

import pandas as pd  # type: ignore
from fastapi import FastAPI, Query  # type: ignore
from fastapi.middleware.cors import CORSMiddleware  # type: ignore
from fastapi.responses import FileResponse  # type: ignore
from pydantic import BaseModel  # type: ignore

from autotrade import router as autotrade_router  # type: ignore

mt5: Any = None
MT5_AVAILABLE: bool = False
try:
    mt5 = importlib.import_module("MetaTrader5")
    MT5_AVAILABLE = True
except ImportError:
    mt5 = None
    MT5_AVAILABLE = False

ai_lab_router: Any = None
AI_ROUTER_AVAILABLE: bool = False
try:
    from ai_analyzer import router as _ai_lab_router  # type: ignore
    ai_lab_router = _ai_lab_router
    AI_ROUTER_AVAILABLE = True
except Exception:
    ai_lab_router = None
    AI_ROUTER_AVAILABLE = False

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(autotrade_router)
if AI_ROUTER_AVAILABLE and ai_lab_router is not None:
    app.include_router(ai_lab_router)

@app.get("/")
def get_index():
    html_path = os.path.join(os.path.dirname(__file__), "index.html")
    return FileResponse(html_path)

TIMEFRAMES = {
    "M1": getattr(mt5, "TIMEFRAME_M1", 1),
    "M5": getattr(mt5, "TIMEFRAME_M5", 5),
    "M15": getattr(mt5, "TIMEFRAME_M15", 15),
    "M30": getattr(mt5, "TIMEFRAME_M30", 30),
    "H1": getattr(mt5, "TIMEFRAME_H1", 16385),
    "H4": getattr(mt5, "TIMEFRAME_H4", 16388),
    "D1": getattr(mt5, "TIMEFRAME_D1", 16408),
}

# ==============================================================================
# MODEL & PENYIMPANAN ORDER (INSTANT AUTO-TRADE & SCHEDULED ORDERS)
# ==============================================================================
class ScheduledOrderRequest(BaseModel):
    symbol: str = "XAUUSDc"
    target_time: str
    action: str
    lot: float
    sl_pips: float
    tp_pips: float
    note: str = "Time Sniper"

class InstantOrderRequest(BaseModel):
    symbol: str = "XAUUSDc"
    action: str
    lot: float = 0.01
    sl_pips: float = 35.0
    tp_pips: float = 70.0
    comment: str = "SITANGGANG_AUTO"


class Mt5InteractiveOrderRequest(BaseModel):
    symbol: str = "XAUUSDc"
    action: str
    order_type: str = "MARKET"  # "MARKET" or "LIMIT" (auto Limit/Stop)
    lot: float = 0.01
    entry_price: Optional[float] = None
    sl_price: Optional[float] = None
    tp_price: Optional[float] = None
    comment: str = "SITANGGANG_CHART"


class Mt5ModifyOrderRequest(BaseModel):
    ticket: int
    symbol: str = "XAUUSDc"
    is_pending: bool = False
    entry_price: Optional[float] = None
    sl_price: Optional[float] = None
    tp_price: Optional[float] = None


class Mt5CloseOrderRequest(BaseModel):
    ticket: int
    symbol: str = "XAUUSDc"
    is_pending: bool = False

SCHEDULED_ORDERS: List[Dict[str, Any]] = []
AUTO_TRADE_LOGS: List[Dict[str, Any]] = []

def execute_mt5_market_order(order_item: dict):
    """Mengeksekusi Market Order (BUY/SELL) ke MT5 dengan perhitungan SL & TP Pips."""
    if not MT5_AVAILABLE or not mt5.initialize():
        order_item["status"] = "FAILED"
        order_item["message"] = "MT5 tidak terhubung."
        return order_item

    symbol = order_item["symbol"]
    if not mt5.symbol_select(symbol, True):
        order_item["status"] = "FAILED"
        order_item["message"] = f"Simbol {symbol} tidak ditemukan."
        return order_item

    sym_info = mt5.symbol_info(symbol)
    tick = mt5.symbol_info_tick(symbol)
    if sym_info is None or tick is None:
        order_item["status"] = "FAILED"
        order_item["message"] = "Gagal membaca harga tick MT5."
        return order_item

    pip_size = 0.10 if sym_info.digits in (2, 3) else (sym_info.point * 10)

    action_type = order_item["action"].upper()
    lot = float(order_item["lot"])
    sl_pips = float(order_item["sl_pips"])
    tp_pips = float(order_item["tp_pips"])

    if action_type == "BUY":
        order_type = mt5.ORDER_TYPE_BUY
        price = tick.ask
        sl = round(price - (sl_pips * pip_size), sym_info.digits) if sl_pips > 0 else 0.0
        tp = round(price + (tp_pips * pip_size), sym_info.digits) if tp_pips > 0 else 0.0
    else:
        order_type = mt5.ORDER_TYPE_SELL
        price = tick.bid
        sl = round(price + (sl_pips * pip_size), sym_info.digits) if sl_pips > 0 else 0.0
        tp = round(price - (tp_pips * pip_size), sym_info.digits) if tp_pips > 0 else 0.0

    result = None
    for filling_mode in (mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_RETURN):
        request = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": symbol,
            "volume": lot,
            "type": order_type,
            "price": price,
            "sl": sl,
            "tp": tp,
            "deviation": 20,
            "magic": 241402,
            "comment": str(order_item.get("note", "AUTO"))[:28],
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": filling_mode,
        }
        result = mt5.order_send(request)
        if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
            order_item["status"] = "EXECUTED"
            order_item["exec_price"] = result.price
            order_item["sl_price"] = sl
            order_item["tp_price"] = tp
            order_item["message"] = f"Ticket #{result.order} | SL: {sl} | TP: {tp}"
            return order_item

    err_comment = result.comment if result is not None else "Unknown error"
    err_code = result.retcode if result is not None else -1
    order_item["status"] = "FAILED"
    order_item["message"] = f"Retcode {err_code}: {err_comment}"
    return order_item

def scheduler_worker():
    while True:
        now_str = datetime.now().strftime("%H:%M")
        for order_item in SCHEDULED_ORDERS:
            if order_item["status"] == "WAITING" and order_item["target_time"] == now_str:
                order_item["status"] = "PROCESSING"
                execute_mt5_market_order(order_item)
        time.sleep(1)

threading.Thread(target=scheduler_worker, daemon=True).start()

@app.post("/api/execute-order")
def execute_instant_order(req: InstantOrderRequest):
    order_obj = {
        "id": str(uuid.uuid4())[:8],
        "symbol": req.symbol,
        "target_time": datetime.now().strftime("%H:%M:%S"),
        "action": req.action.upper(),
        "lot": req.lot,
        "sl_pips": req.sl_pips,
        "tp_pips": req.tp_pips,
        "note": req.comment,
        "status": "PROCESSING",
        "exec_price": None,
        "message": ""
    }
    res = execute_mt5_market_order(order_obj)
    AUTO_TRADE_LOGS.insert(0, res)
    return {"status": res["status"], "order": res}

@app.get("/api/auto-trade-logs")
def get_auto_trade_logs():
    return AUTO_TRADE_LOGS[:50]


@app.get("/api/mt5/positions")
def get_mt5_positions(symbol: str = Query("XAUUSDc")):
    if not MT5_AVAILABLE or not mt5.initialize():
        return {"connected": False, "account": None, "positions": [], "orders": []}

    active_sym = resolve_mt5_gold_symbol(symbol)
    acc = mt5.account_info()
    account_dict = None
    if acc is not None:
        account_dict = {
            "balance": round(float(acc.balance), 2),
            "equity": round(float(acc.equity), 2),
            "profit": round(float(acc.profit), 2),
            "margin_free": round(float(acc.margin_free), 2),
            "currency": str(getattr(acc, "currency", "USD")),
            "login": int(acc.login),
            "server": str(getattr(acc, "server", "")),
        }

    raw_positions = mt5.positions_get(symbol=active_sym)
    if not raw_positions:
        all_pos = mt5.positions_get() or []
        raw_positions = [p for p in all_pos if ("XAU" in p.symbol.upper() or "GOLD" in p.symbol.upper())]

    positions_list = []
    for p in (raw_positions or []):
        action = "BUY" if p.type == mt5.POSITION_TYPE_BUY else "SELL"
        positions_list.append({
            "id": int(p.ticket),
            "ticket": int(p.ticket),
            "symbol": p.symbol,
            "action": action,
            "orderType": "MARKET",
            "pendingSubtype": None,
            "status": "OPEN",
            "lot": round(float(p.volume), 2),
            "entryPrice": round(float(p.price_open), 2),
            "slPrice": round(float(p.sl), 2) if float(p.sl) > 0 else None,
            "tpPrice": round(float(p.tp), 2) if float(p.tp) > 0 else None,
            "pnl": round(float(p.profit), 2),
            "note": str(p.comment or "MT5"),
            "filledAtTime": int(p.time),
            "createdAtTime": int(p.time),
            "exitTime": None,
            "exitPrice": None,
            "isMt5": True,
        })

    pending_type_map = {
        getattr(mt5, "ORDER_TYPE_BUY_LIMIT", 2): ("BUY", "BUY LIMIT"),
        getattr(mt5, "ORDER_TYPE_SELL_LIMIT", 3): ("SELL", "SELL LIMIT"),
        getattr(mt5, "ORDER_TYPE_BUY_STOP", 4): ("BUY", "BUY STOP"),
        getattr(mt5, "ORDER_TYPE_SELL_STOP", 5): ("SELL", "SELL STOP"),
    }
    raw_orders = mt5.orders_get(symbol=active_sym)
    if not raw_orders:
        all_ords = mt5.orders_get() or []
        raw_orders = [o for o in all_ords if ("XAU" in o.symbol.upper() or "GOLD" in o.symbol.upper())]

    orders_list = []
    for o in (raw_orders or []):
        mapped = pending_type_map.get(o.type)
        if not mapped:
            continue
        act, sub = mapped
        orders_list.append({
            "id": int(o.ticket),
            "ticket": int(o.ticket),
            "symbol": o.symbol,
            "action": act,
            "orderType": "LIMIT",
            "pendingSubtype": sub,
            "status": "PENDING",
            "lot": round(float(o.volume_current or o.volume_initial), 2),
            "entryPrice": round(float(o.price_open), 2),
            "slPrice": round(float(o.sl), 2) if float(o.sl) > 0 else None,
            "tpPrice": round(float(o.tp), 2) if float(o.tp) > 0 else None,
            "pnl": 0.0,
            "note": str(o.comment or sub),
            "createdAtTime": int(o.time_setup),
            "filledAtTime": None,
            "exitTime": None,
            "exitPrice": None,
            "isMt5": True,
        })

    return {
        "connected": True,
        "symbol": active_sym,
        "account": account_dict,
        "positions": positions_list,
        "orders": orders_list,
    }


@app.post("/api/mt5/order")
def create_mt5_interactive_order(req: Mt5InteractiveOrderRequest):
    if not MT5_AVAILABLE or not mt5.initialize():
        return {"status": "OFFLINE", "message": "MT5 tidak terhubung."}

    active_sym = resolve_mt5_gold_symbol(req.symbol)
    if not mt5.symbol_select(active_sym, True):
        return {"status": "FAILED", "message": f"Simbol {active_sym} tidak ditemukan di MT5."}

    sym_info = mt5.symbol_info(active_sym)
    tick = mt5.symbol_info_tick(active_sym)
    if sym_info is None or tick is None:
        return {"status": "FAILED", "message": "Gagal membaca harga tick MT5."}

    digits = int(sym_info.digits)
    action = req.action.upper()
    lot = max(0.01, round(float(req.lot), 2))
    sl = round(float(req.sl_price), digits) if (req.sl_price is not None and req.sl_price > 0) else 0.0
    tp = round(float(req.tp_price), digits) if (req.tp_price is not None and req.tp_price > 0) else 0.0
    comment = str(req.comment or "SITANGGANG_CHART")[:28]

    if req.order_type.upper() == "MARKET":
        order_type = mt5.ORDER_TYPE_BUY if action == "BUY" else mt5.ORDER_TYPE_SELL
        price = float(tick.ask if action == "BUY" else tick.bid)
        result = None
        for filling_mode in (mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_RETURN):
            request = {
                "action": mt5.TRADE_ACTION_DEAL,
                "symbol": active_sym,
                "volume": lot,
                "type": order_type,
                "price": price,
                "sl": sl,
                "tp": tp,
                "deviation": 20,
                "magic": 241402,
                "comment": comment,
                "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": filling_mode,
            }
            result = mt5.order_send(request)
            if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
                return {
                    "status": "EXECUTED",
                    "ticket": int(result.order),
                    "exec_price": round(float(result.price or price), 2),
                    "sl_price": sl if sl > 0 else None,
                    "tp_price": tp if tp > 0 else None,
                    "pending_subtype": None,
                    "symbol": active_sym,
                }
        err_code = result.retcode if result is not None else -1
        err_msg = result.comment if result is not None else "Unknown error"
        return {"status": "FAILED", "message": f"Retcode {err_code}: {err_msg}"}

    if req.entry_price is None or req.entry_price <= 0:
        return {"status": "FAILED", "message": "Harga entry pending order tidak valid."}

    entry = round(float(req.entry_price), digits)
    if action == "BUY":
        if entry <= tick.ask:
            pend_type, subtype_label = mt5.ORDER_TYPE_BUY_LIMIT, "BUY LIMIT"
        else:
            pend_type, subtype_label = mt5.ORDER_TYPE_BUY_STOP, "BUY STOP"
    else:
        if entry >= tick.bid:
            pend_type, subtype_label = mt5.ORDER_TYPE_SELL_LIMIT, "SELL LIMIT"
        else:
            pend_type, subtype_label = mt5.ORDER_TYPE_SELL_STOP, "SELL STOP"

    result = None
    placed_code = getattr(mt5, "TRADE_RETCODE_PLACED", 10008)
    for filling_mode in (mt5.ORDER_FILLING_RETURN, mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_IOC):
        request = {
            "action": mt5.TRADE_ACTION_PENDING,
            "symbol": active_sym,
            "volume": lot,
            "type": pend_type,
            "price": entry,
            "sl": sl,
            "tp": tp,
            "deviation": 20,
            "magic": 241402,
            "comment": comment,
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": filling_mode,
        }
        result = mt5.order_send(request)
        if result is not None and result.retcode in (mt5.TRADE_RETCODE_DONE, placed_code):
            return {
                "status": "EXECUTED",
                "ticket": int(result.order),
                "exec_price": round(float(entry), 2),
                "sl_price": sl if sl > 0 else None,
                "tp_price": tp if tp > 0 else None,
                "pending_subtype": subtype_label,
                "symbol": active_sym,
            }
    err_code = result.retcode if result is not None else -1
    err_msg = result.comment if result is not None else "Unknown error"
    return {"status": "FAILED", "message": f"Retcode {err_code}: {err_msg}"}


@app.post("/api/mt5/modify")
def modify_mt5_interactive_order(req: Mt5ModifyOrderRequest):
    if not MT5_AVAILABLE or not mt5.initialize():
        return {"status": "OFFLINE", "message": "MT5 tidak terhubung."}

    active_sym = resolve_mt5_gold_symbol(req.symbol)
    if req.is_pending:
        existing_orders = mt5.orders_get(ticket=req.ticket) or []
        ord_obj = existing_orders[0] if existing_orders else None
        ord_sym = ord_obj.symbol if ord_obj is not None else active_sym
        sym_info = mt5.symbol_info(ord_sym)
        digits = int(sym_info.digits) if sym_info is not None else 2
        price = round(float(req.entry_price), digits) if (req.entry_price is not None and req.entry_price > 0) else (float(ord_obj.price_open) if ord_obj is not None else 0.0)
        sl = round(float(req.sl_price), digits) if (req.sl_price is not None and req.sl_price > 0) else 0.0
        tp = round(float(req.tp_price), digits) if (req.tp_price is not None and req.tp_price > 0) else 0.0
        request = {
            "action": mt5.TRADE_ACTION_MODIFY,
            "order": int(req.ticket),
            "symbol": ord_sym,
            "price": price,
            "sl": sl,
            "tp": tp,
            "type_time": mt5.ORDER_TIME_GTC,
        }
    else:
        existing_pos = mt5.positions_get(ticket=req.ticket) or []
        pos_obj = existing_pos[0] if existing_pos else None
        pos_sym = pos_obj.symbol if pos_obj is not None else active_sym
        sym_info = mt5.symbol_info(pos_sym)
        digits = int(sym_info.digits) if sym_info is not None else 2
        sl = round(float(req.sl_price), digits) if (req.sl_price is not None and req.sl_price > 0) else 0.0
        tp = round(float(req.tp_price), digits) if (req.tp_price is not None and req.tp_price > 0) else 0.0
        request = {
            "action": mt5.TRADE_ACTION_SLTP,
            "position": int(req.ticket),
            "symbol": pos_sym,
            "sl": sl,
            "tp": tp,
        }

    result = mt5.order_send(request)
    placed_code = getattr(mt5, "TRADE_RETCODE_PLACED", 10008)
    no_changes = getattr(mt5, "TRADE_RETCODE_NO_CHANGES", 10025)
    if result is not None and result.retcode in (mt5.TRADE_RETCODE_DONE, placed_code, no_changes):
        return {
            "status": "MODIFIED",
            "ticket": int(req.ticket),
            "sl_price": sl if sl > 0 else None,
            "tp_price": tp if tp > 0 else None,
        }
    err_code = result.retcode if result is not None else -1
    err_msg = result.comment if result is not None else "Unknown error"
    return {"status": "FAILED", "message": f"Retcode {err_code}: {err_msg}"}


@app.post("/api/mt5/close")
def close_mt5_interactive_order(req: Mt5CloseOrderRequest):
    if not MT5_AVAILABLE or not mt5.initialize():
        return {"status": "OFFLINE", "message": "MT5 tidak terhubung."}

    if req.is_pending:
        request = {
            "action": mt5.TRADE_ACTION_REMOVE,
            "order": int(req.ticket),
        }
        result = mt5.order_send(request)
        if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
            return {"status": "CLOSED", "ticket": int(req.ticket)}
        err_code = result.retcode if result is not None else -1
        err_msg = result.comment if result is not None else "Unknown error"
        return {"status": "FAILED", "message": f"Retcode {err_code}: {err_msg}"}

    positions = mt5.positions_get(ticket=req.ticket)
    if not positions:
        return {"status": "FAILED", "message": "Posisi tidak ditemukan di MT5."}

    pos = positions[0]
    tick = mt5.symbol_info_tick(pos.symbol)
    if tick is None:
        return {"status": "FAILED", "message": "Gagal membaca harga tick penutupan MT5."}

    is_buy = pos.type == mt5.POSITION_TYPE_BUY
    close_type = mt5.ORDER_TYPE_SELL if is_buy else mt5.ORDER_TYPE_BUY
    close_price = float(tick.bid if is_buy else tick.ask)

    result = None
    for filling_mode in (mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_RETURN):
        request = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": pos.symbol,
            "volume": float(pos.volume),
            "type": close_type,
            "position": int(pos.ticket),
            "price": close_price,
            "deviation": 20,
            "magic": 241402,
            "comment": "SITANGGANG_CLOSE",
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": filling_mode,
        }
        result = mt5.order_send(request)
        if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
            return {
                "status": "CLOSED",
                "ticket": int(req.ticket),
                "exit_price": round(float(result.price or close_price), 2),
            }
    err_code = result.retcode if result is not None else -1
    err_msg = result.comment if result is not None else "Unknown error"
    return {"status": "FAILED", "message": f"Retcode {err_code}: {err_msg}"}

@app.get("/api/scheduled-orders")
def get_scheduled_orders():
    return SCHEDULED_ORDERS

@app.post("/api/scheduled-orders")
def create_scheduled_order(req: ScheduledOrderRequest):
    new_order = {
        "id": str(uuid.uuid4())[:8],
        "symbol": req.symbol,
        "target_time": req.target_time,
        "action": req.action.upper(),
        "lot": req.lot,
        "sl_pips": req.sl_pips,
        "tp_pips": req.tp_pips,
        "note": req.note,
        "status": "WAITING",
        "exec_price": None,
        "message": ""
    }
    SCHEDULED_ORDERS.insert(0, new_order)
    return {"status": "ok", "order": new_order}

@app.delete("/api/scheduled-orders/{order_id}")
def delete_scheduled_order(order_id: str):
    global SCHEDULED_ORDERS
    SCHEDULED_ORDERS = [o for o in SCHEDULED_ORDERS if o["id"] != order_id]
    return {"status": "deleted"}

@app.delete("/api/scheduled-orders")
def clear_scheduled_orders():
    global SCHEDULED_ORDERS
    SCHEDULED_ORDERS = []
    return {"status": "cleared"}

def fetch_yahoo_history(ticker: str, timeframe: str) -> list:
    tf_map = {
        "M1": ("1m", "7d"),
        "M5": ("5m", "60d"),
        "M15": ("15m", "60d"),
        "M30": ("30m", "60d"),
        "H1": ("1h", "730d"),
        "H4": ("1h", "730d"),
        "D1": ("1d", "5y"),
    }
    interval, rng = tf_map.get(timeframe, ("1h", "730d"))
    encoded_ticker = urllib.parse.quote(ticker)
    raw = None
    last_err = None
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        url = f"https://{host}/v8/finance/chart/{encoded_ticker}?interval={interval}&range={rng}"
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        )
        try:
            with urllib.request.urlopen(req, timeout=6) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            if raw:
                break
        except Exception as err:
            last_err = err
    if not raw:
        if last_err:
            raise last_err
        return []

    result = raw.get("chart", {}).get("result", [])
    if not result:
        return []

    res0 = result[0]
    timestamps = res0.get("timestamp", [])
    quote = res0.get("indicators", {}).get("quote", [{}])[0]
    opens = quote.get("open", [])
    highs = quote.get("high", [])
    lows = quote.get("low", [])
    closes = quote.get("close", [])

    candles = []
    seen_times = set()
    for i in range(len(timestamps)):
        t = timestamps[i]
        o = opens[i] if i < len(opens) else None
        h = highs[i] if i < len(highs) else None
        low_v = lows[i] if i < len(lows) else None
        c = closes[i] if i < len(closes) else None
        if t is None or o is None or h is None or low_v is None or c is None:
            continue
        o_f, h_f, l_f, c_f = float(o), float(h), float(low_v), float(c)
        if o_f <= 0 or h_f < l_f:
            continue
        t_int = int(t)
        if t_int in seen_times:
            continue
        seen_times.add(t_int)
        candles.append({
            "time": t_int,
            "open": round(o_f, 2),
            "high": round(h_f, 2),
            "low": round(l_f, 2),
            "close": round(c_f, 2)
        })

    candles.sort(key=lambda x: x["time"])

    if timeframe == "H4" and candles:
        candles = resample_ohlc_candles(candles, 14400)

    return candles


def resample_ohlc_candles(candles: list, tf_sec: int) -> list:
    """Resample ascending OHLC candles into tf_sec UTC buckets."""
    if not candles or tf_sec <= 60:
        return sorted(candles, key=lambda x: x["time"]) if candles else []
    buckets = {}
    for c in candles:
        b = (c["time"] // tf_sec) * tf_sec
        if b not in buckets:
            buckets[b] = {
                "time": b,
                "open": c["open"],
                "high": c["high"],
                "low": c["low"],
                "close": c["close"],
            }
        else:
            cur = buckets[b]
            cur["high"] = max(cur["high"], c["high"])
            cur["low"] = min(cur["low"], c["low"])
            cur["close"] = c["close"]
    return sorted(buckets.values(), key=lambda x: x["time"])


DUKASCOPY_CACHE_DIR = os.path.join(os.path.dirname(__file__), ".dukascopy_cache", "XAUUSD")
DUKASCOPY_CANDLE_FMT = ">IIIIIf"
DUKASCOPY_RECORD_SIZE = struct.calcsize(DUKASCOPY_CANDLE_FMT)  # 24 bytes
TF_TO_SECONDS = {
    "M1": 60,
    "M5": 300,
    "M15": 900,
    "M30": 1800,
    "H1": 3600,
    "H4": 14400,
    "D1": 86400,
}

CACHE_LOCK = threading.Lock()
RAW_BI5_MEM_CACHE: Dict[str, List[Dict[str, Any]]] = {}       # rel_path -> decoded candles (cacheable historical chunks)
RAW_BI5_RECENT_CACHE: Dict[str, Any] = {}    # rel_path -> (saved_ts, decoded candles) with 60s TTL
CHART_RESPONSE_CACHE: Dict[Any, Any] = {}    # (source, symbol, timeframe, before_ts) -> (saved_ts, bars_req, candles)
_DUKA_SERVER_UTC_CACHE: Dict[str, Any] = {"ts": 0.0, "dt": None}
_DUKA_LAST_DIAG: Dict[str, str] = {"summary": ""}


def _get_dukascopy_server_utc() -> datetime:
    """Sync authoritative UTC date from HTTP headers so skewed PC clocks never request future .bi5 files."""
    local_now = datetime.now(timezone.utc)
    now_sec = time.time()
    with CACHE_LOCK:
        cached_dt = _DUKA_SERVER_UTC_CACHE.get("dt")
        cached_ts = float(_DUKA_SERVER_UTC_CACHE.get("ts") or 0.0)
        if isinstance(cached_dt, datetime) and (now_sec - cached_ts) <= 600.0:
            return min(local_now, cached_dt + timedelta(seconds=(now_sec - cached_ts)))

    probe_urls = (
        "https://datafeed.dukascopy.com/datafeed/XAUUSD/",
        "https://www.dukascopy.com/",
        "https://query1.finance.yahoo.com/",
    )
    probe_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        "Accept": "*/*",
    }
    parsed_dt = None
    for probe_url in probe_urls:
        date_hdr = None
        for method in ("HEAD", "GET"):
            req = urllib.request.Request(probe_url, headers=probe_headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=4.0) as resp:
                    date_hdr = resp.headers.get("Date")
            except urllib.error.HTTPError as err:
                date_hdr = err.headers.get("Date") if err.headers else None
            except Exception:
                date_hdr = None
            if date_hdr:
                break
        if date_hdr:
            try:
                srv_dt = parsedate_to_datetime(date_hdr)
                if srv_dt.tzinfo is None:
                    srv_dt = srv_dt.replace(tzinfo=timezone.utc)
                else:
                    srv_dt = srv_dt.astimezone(timezone.utc)
                parsed_dt = srv_dt
                break
            except Exception:
                parsed_dt = None

    if parsed_dt is not None:
        with CACHE_LOCK:
            _DUKA_SERVER_UTC_CACHE["ts"] = time.time()
            _DUKA_SERVER_UTC_CACHE["dt"] = parsed_dt
        return min(local_now, parsed_dt)

    return local_now


def _record_duka_diag(diag: Optional[dict], key: str):
    if diag is None:
        return
    with CACHE_LOCK:
        statuses = diag.setdefault("statuses", {})
        statuses[key] = statuses.get(key, 0) + 1


def _download_dukascopy_bi5(rel_path: str, cacheable: bool, diag: Optional[dict] = None) -> bytes:
    """Download a Dukascopy XAUUSD .bi5 file via proxy/redirect-aware urllib with optional disk cache."""
    cache_path = os.path.join(DUKASCOPY_CACHE_DIR, rel_path.replace("/", os.sep))
    if cacheable and os.path.isfile(cache_path):
        try:
            with open(cache_path, "rb") as f:
                cached = f.read()
            if cached:
                _record_duka_diag(diag, "disk_hit")
                return cached
        except OSError:
            pass

    raw = b""
    req_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Accept-Encoding": "identity",
        "Referer": "https://www.dukascopy.com/",
    }
    hosts = (
        f"https://datafeed.dukascopy.com/datafeed/XAUUSD/{rel_path}",
        f"https://freeserv.dukascopy.com/datafeed/XAUUSD/{rel_path}",
    )

    for host_idx, url in enumerate(hosts):
        try_mirror = False
        for attempt in range(2):
            req = urllib.request.Request(url, headers=req_headers)
            try:
                with urllib.request.urlopen(req, timeout=8.0) as resp:
                    body = resp.read()
                    status = getattr(resp, "status", 200)
                    if status == 200 and body:
                        raw = body
                        _record_duka_diag(diag, "200")
                    elif status == 200:
                        _record_duka_diag(diag, "200_empty")
                    else:
                        _record_duka_diag(diag, str(status))
                break
            except urllib.error.HTTPError as err:
                _record_duka_diag(diag, f"http_{err.code}")
                if err.code == 404:
                    break
                if err.code in (403, 429):
                    try_mirror = (host_idx == 0)
                    break
                if err.code >= 500 and attempt == 0:
                    time.sleep(0.25)
                    continue
                try_mirror = (host_idx == 0)
                break
            except Exception as err:
                err_name = type(err).__name__
                _record_duka_diag(diag, f"err_{err_name}")
                if attempt == 0:
                    time.sleep(0.25)
                    continue
                try_mirror = (host_idx == 0)
        if raw or not try_mirror:
            break

    if raw and cacheable:
        try:
            os.makedirs(os.path.dirname(cache_path), exist_ok=True)
            tmp_path = f"{cache_path}.{uuid.uuid4().hex[:6]}.tmp"
            with open(tmp_path, "wb") as f:
                f.write(raw)
            os.replace(tmp_path, cache_path)
        except OSError:
            pass
    return raw


def _detect_bi5_layout(rows: list) -> tuple:
    """Detect OHLC field indices, price divider, and time unit from unpacked bi5 rows."""
    non_flat = [r for r in rows if max(r[1:5]) > min(r[1:5])]
    sample = non_flat[:200] if non_flat else rows[:200]

    # Identify High and Low price indices among p0..p3 (tuple indices 1..4)
    high_scores = [0, 0, 0, 0]
    low_scores = [0, 0, 0, 0]
    for r in sample:
        ps = r[1:5]
        mx, mn = max(ps), min(ps)
        for j in range(4):
            if ps[j] == mx:
                high_scores[j] += 1
            if ps[j] == mn:
                low_scores[j] += 1

    if sample and max(high_scores) > 0:
        high_idx = max(range(4), key=lambda j: high_scores[j])
        rem_for_low = [j for j in range(4) if j != high_idx]
        low_idx = max(rem_for_low, key=lambda j: low_scores[j])
        oc_pair = [j for j in range(4) if j not in (high_idx, low_idx)]
        a, b = oc_pair[0], oc_pair[1]
        if len(rows) >= 2:
            err_ab = sum(abs(rows[i][1 + b] - rows[i + 1][1 + a]) for i in range(min(150, len(rows) - 1)))
            err_ba = sum(abs(rows[i][1 + a] - rows[i + 1][1 + b]) for i in range(min(150, len(rows) - 1)))
            if err_ab <= err_ba:
                open_idx, close_idx = a, b
            else:
                open_idx, close_idx = b, a
        else:
            open_idx, close_idx = a, b
    else:
        # Standard Dukascopy candle order fallback: (open, close, low, high)
        open_idx, close_idx, low_idx, high_idx = 0, 1, 2, 3

    # Detect price divider using median raw price so XAUUSD falls in [100, 50000]
    raw_prices = [r[1 + close_idx] for r in rows[:200] if r[1 + close_idx] > 0]
    divider = 1000.0
    if raw_prices:
        med = statistics.median(raw_prices)
        for cand in (1000.0, 100.0, 10000.0, 100000.0, 1.0):
            scaled = med / cand
            if 100.0 <= scaled <= 50000.0:
                divider = cand
                break

    return open_idx, close_idx, low_idx, high_idx, divider


def decode_dukascopy_bi5_candles(raw_bytes: bytes, base_epoch_sec: int, max_expected_sec: int) -> list:
    """Decompress and decode a Dukascopy BID_candles_*.bi5 payload into OHLC candles."""
    if not raw_bytes:
        return []
    uncompressed = None
    try:
        uncompressed = lzma.decompress(raw_bytes)
    except (lzma.LZMAError, EOFError):
        try:
            uncompressed = lzma.decompress(raw_bytes, format=lzma.FORMAT_ALONE)
        except (lzma.LZMAError, EOFError):
            return []

    usable_len = (len(uncompressed) // DUKASCOPY_RECORD_SIZE) * DUKASCOPY_RECORD_SIZE
    if usable_len <= 0:
        return []

    rows = list(struct.iter_unpack(DUKASCOPY_CANDLE_FMT, memoryview(uncompressed)[:usable_len]))
    if not rows:
        return []

    open_idx, close_idx, low_idx, high_idx, divider = _detect_bi5_layout(rows)
    max_t_off = max(r[0] for r in rows)
    t_is_ms = max_t_off > max_expected_sec

    candles = []
    seen = set()
    for r in rows:
        t_off = r[0]
        sec_off = int(t_off // 1000) if t_is_ms else int(t_off)
        ts = base_epoch_sec + sec_off
        if ts in seen:
            continue

        o = round(r[1 + open_idx] / divider, 2)
        h = round(r[1 + high_idx] / divider, 2)
        low_v = round(r[1 + low_idx] / divider, 2)
        c = round(r[1 + close_idx] / divider, 2)
        vol = float(r[5])

        if o <= 0 or h < low_v:
            continue

        # Filter weekend closed flat bars (Saturday or Sunday before ~21:00 UTC)
        if vol <= 0 and o == h == low_v == c:
            dt_u = datetime.fromtimestamp(ts, tz=timezone.utc)
            wd = dt_u.weekday()
            if wd == 5 or (wd == 6 and dt_u.hour < 21):
                continue

        seen.add(ts)
        candles.append({
            "time": ts,
            "open": o,
            "high": h,
            "low": low_v,
            "close": c,
        })

    return candles


def fetch_dukascopy_xauusd(timeframe: str, bars: int = 5000, before_ts: Optional[int] = None) -> list:
    """Fetch institutional Swiss spot XAUUSD OHLC candles with server clock sync + RAM cache."""
    now_utc = _get_dukascopy_server_utc()
    if before_ts is not None:
        end_dt = min(now_utc, datetime.fromtimestamp(int(before_ts), tz=timezone.utc))
    else:
        end_dt = now_utc

    tf = timeframe.upper()
    diag: Dict[str, Any] = {"statuses": {}}

    def _run_jobs(job_list: list) -> list:
        results = []
        if not job_list:
            return results

        def _fetch_and_decode(job):
            rel_path, base_epoch, max_sec, cacheable, tag = job
            now_sec = time.time()
            with CACHE_LOCK:
                if cacheable and rel_path in RAW_BI5_MEM_CACHE:
                    _record_duka_diag(diag, "ram_hit")
                    return tag, RAW_BI5_MEM_CACHE[rel_path]
                if not cacheable and rel_path in RAW_BI5_RECENT_CACHE:
                    saved_ts, cached_bars = RAW_BI5_RECENT_CACHE[rel_path]
                    if now_sec - saved_ts <= 60.0:
                        _record_duka_diag(diag, "recent_hit")
                        return tag, cached_bars

            raw = _download_dukascopy_bi5(rel_path, cacheable, diag=diag)
            decoded = decode_dukascopy_bi5_candles(raw, base_epoch, max_sec) if raw else []

            if decoded:
                with CACHE_LOCK:
                    if cacheable:
                        if len(RAW_BI5_MEM_CACHE) >= 450:
                            RAW_BI5_MEM_CACHE.pop(next(iter(RAW_BI5_MEM_CACHE)), None)
                        RAW_BI5_MEM_CACHE[rel_path] = decoded
                    else:
                        if len(RAW_BI5_RECENT_CACHE) >= 60:
                            RAW_BI5_RECENT_CACHE.pop(next(iter(RAW_BI5_RECENT_CACHE)), None)
                        RAW_BI5_RECENT_CACHE[rel_path] = (time.time(), decoded)
            return tag, decoded

        workers = min(6, len(job_list))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_fetch_and_decode, j) for j in job_list]
            for fut in as_completed(futures):
                try:
                    tag, batch = fut.result()
                    if batch:
                        results.append((tag, batch))
                except Exception:
                    pass
        return results

    def _build_min1_jobs(anchor_utc: datetime, num_days: int, tag_prefix: str = "min") -> list:
        out = []
        anchor_day = datetime(anchor_utc.year, anchor_utc.month, anchor_utc.day, 0, 0, 0, tzinfo=timezone.utc)
        cutoff_cache = now_utc - timedelta(days=2)
        for d_off in range(num_days + 1):
            day_dt = anchor_day - timedelta(days=d_off)
            if day_dt > now_utc or day_dt.weekday() == 5:
                continue
            cacheable = day_dt < cutoff_cache
            rel_path = f"{day_dt.year}/{day_dt.month - 1:02d}/{day_dt.day:02d}/BID_candles_min_1.bi5"
            out.append((rel_path, int(day_dt.timestamp()), 86400, cacheable, tag_prefix))
        return out

    all_candles = []

    if tf == "D1":
        jobs = []
        start_year = max(2016, end_dt.year - (4 if before_ts is not None else 3))
        for yr in range(start_year, end_dt.year + 1):
            base_dt = datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
            cacheable = yr < now_utc.year
            tag = "cur_year" if yr == end_dt.year else "hist_year"
            jobs.append((f"{yr}/BID_candles_day_1.bi5", int(base_dt.timestamp()), 367 * 86400, cacheable, tag))

        cur_year_has_data = False
        for tag, batch in _run_jobs(jobs):
            all_candles.extend(batch)
            if tag == "cur_year":
                cur_year_has_data = True

        # Ongoing year's BID_candles_day_1.bi5 is often unpublished; synthesize from current year's hourly files
        if not cur_year_has_data:
            hr_jobs = []
            for m in range(1, end_dt.month + 1):
                base_dt = datetime(end_dt.year, m, 1, 0, 0, 0, tzinfo=timezone.utc)
                is_older_month = (end_dt.year < now_utc.year) or (end_dt.year == now_utc.year and m < now_utc.month)
                rel_path = f"{end_dt.year}/{m - 1:02d}/BID_candles_hour_1.bi5"
                hr_jobs.append((rel_path, int(base_dt.timestamp()), 32 * 86400, is_older_month, f"hr_{m}"))
            hr_raw = []
            cur_month_hr = False
            for tag, batch in _run_jobs(hr_jobs):
                hr_raw.extend(batch)
                if tag == f"hr_{end_dt.month}":
                    cur_month_hr = True
            if not cur_month_hr:
                for _, mb in _run_jobs(_build_min1_jobs(end_dt, 14, "cur_m1")):
                    hr_raw.extend(mb)
            if hr_raw:
                all_candles.extend(resample_ohlc_candles(hr_raw, 86400))

    elif tf in ("H1", "H4"):
        jobs = []
        months_back = 12 if before_ts is not None else 8
        cur_y, cur_m = end_dt.year, end_dt.month
        for idx in range(months_back):
            base_dt = datetime(cur_y, cur_m, 1, 0, 0, 0, tzinfo=timezone.utc)
            is_older_month = (cur_y < now_utc.year) or (cur_y == now_utc.year and cur_m < now_utc.month)
            rel_path = f"{cur_y}/{cur_m - 1:02d}/BID_candles_hour_1.bi5"
            tag = "newest_month" if idx == 0 else "older_month"
            jobs.append((rel_path, int(base_dt.timestamp()), 32 * 86400, is_older_month, tag))
            cur_m -= 1
            if cur_m == 0:
                cur_m = 12
                cur_y -= 1

        newest_month_has_data = False
        for tag, batch in _run_jobs(jobs):
            all_candles.extend(batch)
            if tag == "newest_month":
                newest_month_has_data = True

        # Ongoing month's BID_candles_hour_1.bi5 may not be published yet; fill last 14 days from M1
        if not newest_month_has_data:
            m1_tail = []
            for _, mb in _run_jobs(_build_min1_jobs(end_dt, 14, "tail_m1")):
                m1_tail.extend(mb)
            if m1_tail:
                all_candles.extend(resample_ohlc_candles(m1_tail, 3600))

    else:
        days_back = (14 if before_ts is not None else 7) if tf == "M1" else (60 if before_ts is not None else 28)
        jobs = _build_min1_jobs(end_dt, days_back, "m1")
        for _, batch in _run_jobs(jobs):
            all_candles.extend(batch)

        # Fallback probe 30 days back if pure 404 date lag occurred with no access block
        has_hard_block = any(
            k.startswith("http_403") or k.startswith("http_429") or k.startswith("err_")
            for k in diag["statuses"]
        )
        if not all_candles and before_ts is None and not has_hard_block:
            fallback_anchor = end_dt - timedelta(days=30)
            for _, batch in _run_jobs(_build_min1_jobs(fallback_anchor, 14, "m1_probe")):
                all_candles.extend(batch)

    dedup = {}
    before_limit = int(before_ts) if before_ts is not None else None
    for c in all_candles:
        if before_limit is not None and c["time"] >= before_limit:
            continue
        dedup[c["time"]] = c

    sorted_candles = sorted(dedup.values(), key=lambda x: x["time"])
    if tf in ("M5", "M15", "M30", "H4") and sorted_candles:
        sorted_candles = resample_ohlc_candles(sorted_candles, TF_TO_SECONDS[tf])

    final_candles = sorted_candles[-bars:]
    summary = f"anchor={end_dt.strftime('%Y-%m-%d')} bars={len(final_candles)} statuses={diag['statuses']}"
    _DUKA_LAST_DIAG["summary"] = summary
    print(f"[DUKASCOPY] tf={tf} {summary}")
    return final_candles


def fetch_okx_gold_history(timeframe: str, pages: int = 4, before_ts: Optional[int] = None) -> list:
    """Fetch XAUT-USDT gold spot history from OKX public API as fallback."""
    tf_map = {
        "M1": "1m",
        "M5": "5m",
        "M15": "15m",
        "M30": "30m",
        "H1": "1H",
        "H4": "4H",
        "D1": "1D",
    }
    bar = tf_map.get(timeframe.upper(), "1H")
    after_ms = int(before_ts) * 1000 if before_ts is not None else None
    all_rows = []

    for page_idx in range(max(1, min(pages, 10))):
        endpoint = "candles" if (page_idx == 0 and before_ts is None) else "history-candles"
        url = f"https://www.okx.com/api/v5/market/{endpoint}?instId=XAUT-USDT&bar={bar}&limit=300"
        if after_ms is not None:
            url += f"&after={after_ms}"
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
        )
        with urllib.request.urlopen(req, timeout=6) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        if not rows:
            break
        all_rows.extend(rows)
        oldest_ms = min(int(r[0]) for r in rows)
        if after_ms is not None and oldest_ms >= after_ms:
            break
        after_ms = oldest_ms
        if len(rows) < 200 and endpoint == "history-candles":
            break

    dedup = {}
    before_limit = int(before_ts) if before_ts is not None else None
    for r in all_rows:
        t_sec = int(int(r[0]) // 1000)
        if before_limit is not None and t_sec >= before_limit:
            continue
        o, h, low_v, c = round(float(r[1]), 2), round(float(r[2]), 2), round(float(r[3]), 2), round(float(r[4]), 2)
        if o <= 0 or h < low_v:
            continue
        dedup[t_sec] = {"time": t_sec, "open": o, "high": h, "low": low_v, "close": c}

    return sorted(dedup.values(), key=lambda x: x["time"])


def resolve_mt5_gold_symbol(requested: str) -> str:
    """Resolve active MT5 gold symbol automatically across common broker suffixes."""
    candidates = [requested, "XAUUSDc", "XAUUSD", "XAUUSDm", "XAUUSD.a", "XAUUSD.raw", "XAUUSDpro", "GOLD", "GOLD.s"]
    seen = set()
    for sym in candidates:
        if not sym or sym in seen:
            continue
        seen.add(sym)
        if mt5.symbol_select(sym, True) and mt5.symbol_info(sym) is not None:
            return sym
    return requested


def fetch_binance_multi_month(symbol: str, timeframe: str, pages: int = 3, before_ts: Optional[int] = None) -> list:
    tf_map = {
        "M1": "1m",
        "M5": "5m",
        "M15": "15m",
        "M30": "30m",
        "H1": "1h",
        "H4": "4h",
        "D1": "1d"
    }
    interval = tf_map.get(timeframe, "1h")
    all_candles = []
    end_time = (int(before_ts) * 1000 - 1) if before_ts is not None else None

    for _ in range(max(1, min(pages, 6))):
        url = f"https://api.binance.com/api/v3/klines?symbol={symbol}&interval={interval}&limit=1000"
        if end_time is not None:
            url += f"&endTime={end_time}"
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0"}
        )
        with urllib.request.urlopen(req, timeout=6) as resp:
            batch = json.loads(resp.read().decode("utf-8"))
        if not batch or not isinstance(batch, list):
            break
        all_candles = batch + all_candles
        earliest_open_ms = batch[0][0]
        end_time = earliest_open_ms - 1
        if len(batch) < 1000:
            break

    seen = set()
    formatted = []
    for k in all_candles:
        t_sec = int(k[0] // 1000)
        if t_sec in seen:
            continue
        seen.add(t_sec)
        formatted.append({
            "time": t_sec,
            "open": round(float(k[1]), 2),
            "high": round(float(k[2]), 2),
            "low": round(float(k[3]), 2),
            "close": round(float(k[4]), 2)
        })
    formatted.sort(key=lambda x: x["time"])
    return formatted


def _get_cached_chart_response(source: str, symbol: str, timeframe: str, bars: int, before_ts: Optional[int]):
    key = (source, symbol, timeframe, before_ts)
    ttl = 300.0 if before_ts is not None else (2.0 if source in ("mt5", "auto") else 120.0)
    now_sec = time.time()
    with CACHE_LOCK:
        entry = CHART_RESPONSE_CACHE.get(key)
        if entry and (now_sec - entry[0] <= ttl) and entry[1] >= bars:
            return entry[2][-bars:]
    return None


def _store_cached_chart_response(source: str, symbol: str, timeframe: str, bars: int, before_ts: Optional[int], data: list):
    if not data:
        return
    key = (source, symbol, timeframe, before_ts)
    with CACHE_LOCK:
        if len(CHART_RESPONSE_CACHE) >= 60:
            CHART_RESPONSE_CACHE.pop(next(iter(CHART_RESPONSE_CACHE)), None)
        CHART_RESPONSE_CACHE[key] = (time.time(), max(bars, len(data)), data)


@app.get("/api/chart-data")
def get_chart_data(
    symbol: str = Query("XAUUSDc", description="Symbol instrumen MT5"),
    timeframe: str = Query("H1", description="Timeframe: M1, M5, M15, M30, H1, H4, D1"),
    bars: int = Query(5000, description="Jumlah candle historis"),
    source: str = Query("auto", description="Sumber data: auto, mt5, dukascopy, okx, yahoo, binance"),
    before_ts: Optional[int] = Query(None, description="Ambil histori sebelum Unix timestamp ini"),
):
    bars = max(100, min(bars, 50000))

    cached = _get_cached_chart_response(source, symbol, timeframe, bars, before_ts)
    if cached is not None:
        return cached

    if source == "dukascopy":
        try:
            data = fetch_dukascopy_xauusd(timeframe, bars=bars, before_ts=before_ts)
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
            diag_info = _DUKA_LAST_DIAG.get("summary", "")
            return {"error": f"Data Dukascopy XAUUSD kosong ({diag_info})."}
        except Exception as e:
            return {"error": f"Gagal memuat Dukascopy XAUUSD: {str(e)}"}

    if source == "okx":
        try:
            pages = max(2, min(8 if before_ts is not None else 4, (bars + 299) // 300))
            data = fetch_okx_gold_history(timeframe, pages=pages, before_ts=before_ts)
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
            return {"error": "Data OKX XAUT-USDT kosong."}
        except Exception as e:
            return {"error": f"Gagal memuat OKX XAUT-USDT: {str(e)}"}

    if source == "yahoo":
        if timeframe == "H4":
            h1_cached = _get_cached_chart_response("yahoo", symbol, "H1", 20000, before_ts)
            if h1_cached:
                data = resample_ohlc_candles(h1_cached, 14400)
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
        yf_ticker = "GC=F" if "XAU" in symbol.upper() else symbol
        try:
            data = fetch_yahoo_history(yf_ticker, timeframe)
            if before_ts is not None:
                data = [c for c in data if c["time"] < before_ts]
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
        except Exception as e:
            return {"error": f"Gagal memuat Yahoo Finance: {str(e)}"}

    if source == "binance":
        bn_sym = "PAXGUSDT" if "XAU" in symbol.upper() else symbol
        pages = max(1, min(6 if before_ts is not None else 3, (bars + 999) // 1000))
        try:
            data = fetch_binance_multi_month(bn_sym, timeframe, pages=pages, before_ts=before_ts)
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
        except Exception as e:
            return {"error": f"Gagal memuat Binance History: {str(e)}"}

    if (source in ("mt5", "auto")) and MT5_AVAILABLE and mt5.initialize():
        active_sym = resolve_mt5_gold_symbol(symbol)
        mt5_tf = TIMEFRAMES.get(timeframe, mt5.TIMEFRAME_H1)

        rates = None
        if before_ts is not None:
            from_dt = datetime.fromtimestamp(int(before_ts), tz=timezone.utc)
            rates = mt5.copy_rates_from(active_sym, mt5_tf, from_dt, bars)
        else:
            rates = mt5.copy_rates_from_pos(active_sym, mt5_tf, 0, bars)
            if rates is None or len(rates) == 0:
                for fallback_count in (10000, 5000, 2500, 1000, 500):
                    rates = mt5.copy_rates_from_pos(active_sym, mt5_tf, 0, fallback_count)
                    if rates is not None and len(rates) > 0:
                        break

        if rates is not None and len(rates) > 0:
            df: Any = pd.DataFrame(rates)
            df['time'] = df['time'].astype(int)
            if before_ts is not None:
                df = df[df['time'] < int(before_ts)]
            if len(df) > 0:
                df['open'] = df['open'].astype(float).round(2)
                df['high'] = df['high'].astype(float).round(2)
                df['low'] = df['low'].astype(float).round(2)
                df['close'] = df['close'].astype(float).round(2)
                df = df.drop_duplicates(subset=['time']).sort_values('time')
                records = df[['time', 'open', 'high', 'low', 'close']].tail(bars).to_dict(orient='records')
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, records)
                return records

    if source == "auto":
        try:
            data = fetch_dukascopy_xauusd(timeframe, bars=bars, before_ts=before_ts)
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
        except Exception:
            pass
        try:
            yf_ticker = "GC=F" if "XAU" in symbol.upper() else symbol
            data = fetch_yahoo_history(yf_ticker, timeframe)
            if before_ts is not None:
                data = [c for c in data if c["time"] < before_ts]
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
        except Exception:
            pass
        try:
            data = fetch_okx_gold_history(timeframe, pages=4, before_ts=before_ts)
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
        except Exception:
            pass
        try:
            pages = max(1, min(3, (bars + 999) // 1000))
            data = fetch_binance_multi_month("PAXGUSDT", timeframe, pages=pages, before_ts=before_ts)
            if data:
                _store_cached_chart_response(source, symbol, timeframe, bars, before_ts, data)
                return data[-bars:]
        except Exception:
            pass

    return {"error": f"MT5 tidak terhubung dan gagal mengambil data {symbol}."}


if __name__ == "__main__":
    import uvicorn  # type: ignore
    print("Menjalankan server Trading Jurnal di http://127.0.0.1:8000 ...")
    uvicorn.run("server:app", host="127.0.0.1", port=8000, reload=True)
