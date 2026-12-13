# pyright: reportMissingImports=false, reportMissingModuleSource=false, reportOptionalMemberAccess=false, reportGeneralTypeIssues=false
import asyncio
import hashlib
import html as html_lib
import importlib
import json
import lzma
import os
import random
import re
import statistics
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd  # type: ignore
from fastapi import FastAPI, Query, Request  # type: ignore
from fastapi.middleware.cors import CORSMiddleware  # type: ignore
from fastapi.responses import FileResponse, StreamingResponse  # type: ignore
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

journal_router: Any = None
backtest_router: Any = None
JOURNAL_ROUTER_AVAILABLE: bool = False
try:
    from journal_db import router as _journal_router, backtest_router as _backtest_router  # type: ignore
    journal_router = _journal_router
    backtest_router = _backtest_router
    JOURNAL_ROUTER_AVAILABLE = True
except Exception:
    journal_router = None
    backtest_router = None
    JOURNAL_ROUTER_AVAILABLE = False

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
if JOURNAL_ROUTER_AVAILABLE and journal_router is not None:
    app.include_router(journal_router)
if JOURNAL_ROUTER_AVAILABLE and backtest_router is not None:
    app.include_router(backtest_router)

@app.get("/")
def get_index():
    html_path = os.path.join(os.path.dirname(__file__), "index.html")
    return FileResponse(html_path)


@app.get("/favicon.png")
@app.get("/favicon.ico")
def get_favicon():
    icon_path = os.path.join(os.path.dirname(__file__), "favicon.png")
    return FileResponse(icon_path, media_type="image/png")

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
    target_time: str                     # Jam Entry (HH:MM atau HH:MM:SS), cth: 08:29
    news_time: Optional[str] = None      # Jam News / Penentu BE (HH:MM atau HH:MM:SS), cth: 08:30
    action: str
    lot: float = 0.01
    total_layers: int = 1
    tp_layers: int = 1
    sl_pips: float = 0.0
    tp_pips: float = 60.0
    max_tp_pips: float = 900.0           # Max Target TP (pips) untuk Layer Tahan/Runner (0 = tanpa batas)
    be_trigger_pips: float = 15.0
    be_offset_pips: float = 2.0
    be_scope: str = "ALL"                # "ALL" | "RUNNERS_ONLY"
    news_capital: float = 100.0
    leverage: int = 1000                 # Leverage akun (default 1:1000)
    note: str = "News Sniper"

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

def _parse_hhmm_to_seconds(t_str: Optional[str]) -> Optional[int]:
    if not t_str:
        return None
    parts = str(t_str).strip().split(":")
    try:
        h = int(parts[0])
        m = int(parts[1]) if len(parts) > 1 else 0
        s = int(parts[2]) if len(parts) > 2 else 0
        if 0 <= h <= 23 and 0 <= m <= 59 and 0 <= s <= 59:
            return h * 3600 + m * 60 + s
    except Exception:
        return None
    return None


def _normalize_hms_str(t_str: Optional[str], fallback: str = "08:29:55") -> str:
    sec = _parse_hhmm_to_seconds(t_str)
    if sec is None:
        sec = _parse_hhmm_to_seconds(fallback) or 0
    sec = sec % 86400
    return f"{sec // 3600:02d}:{(sec % 3600) // 60:02d}:{sec % 60:02d}"


def _now_seconds_of_day() -> int:
    now = datetime.now()
    return now.hour * 3600 + now.minute * 60 + now.second


def _time_reached(target_str: Optional[str], grace_sec: int = 90) -> bool:
    t_sec = _parse_hhmm_to_seconds(target_str)
    if t_sec is None:
        return False
    cur = _now_seconds_of_day()
    diff = (cur - t_sec) % 86400
    return 0 <= diff <= grace_sec


def _time_at_or_after(target_str: Optional[str]) -> bool:
    t_sec = _parse_hhmm_to_seconds(target_str)
    if t_sec is None:
        return True
    cur = _now_seconds_of_day()
    diff = cur - t_sec
    # Handle same-day >= target_time (or midnight rollover within 2h)
    return diff >= 0 or diff < -79200


def _mt5_modify_position_sltp(ticket: int, symbol: str, sl: float, tp: float) -> bool:
    if not MT5_AVAILABLE or not mt5.initialize():
        return False
    req = {
        "action": mt5.TRADE_ACTION_SLTP,
        "position": int(ticket),
        "symbol": symbol,
        "sl": float(sl),
        "tp": float(tp),
    }
    res = mt5.order_send(req)
    if res is None:
        return False
    return res.retcode in (mt5.TRADE_RETCODE_DONE, getattr(mt5, "TRADE_RETCODE_NO_CHANGES", 10025))


def execute_mt5_news_multilayer(order_item: dict):
    """Mengeksekusi News Multi-Layer Order (Layer TP + Layer Runner tanpa TP) ke MT5."""
    if not MT5_AVAILABLE or not mt5.initialize():
        order_item["status"] = "FAILED"
        order_item["message"] = "MT5 tidak terhubung."
        return order_item

    symbol = resolve_mt5_gold_symbol(order_item.get("symbol", "XAUUSDc")) if "resolve_mt5_gold_symbol" in globals() else order_item.get("symbol", "XAUUSDc")
    order_item["resolved_symbol"] = symbol
    if not mt5.symbol_select(symbol, True):
        order_item["status"] = "FAILED"
        order_item["message"] = f"Simbol {symbol} tidak ditemukan."
        return order_item

    sym_info = mt5.symbol_info(symbol)
    if sym_info is None:
        order_item["status"] = "FAILED"
        order_item["message"] = "Gagal membaca info simbol MT5."
        return order_item

    pip_size = 0.10 if sym_info.digits in (2, 3) else (sym_info.point * 10)
    action_type = str(order_item.get("action", "BUY")).upper()
    lot = max(0.01, float(order_item.get("lot", 0.01)))
    total_layers = max(1, min(20, int(order_item.get("total_layers", 1) or 1)))
    tp_layers = max(0, min(total_layers, int(order_item.get("tp_layers", total_layers) if order_item.get("tp_layers") is not None else total_layers)))
    sl_pips = max(0.0, float(order_item.get("sl_pips", 0.0) or 0.0))
    tp_pips = max(0.0, float(order_item.get("tp_pips", 0.0) or 0.0))
    max_tp_pips = max(0.0, float(order_item.get("max_tp_pips", 900.0) if order_item.get("max_tp_pips") is not None else 900.0))
    be_trigger_pips = max(0.0, float(order_item.get("be_trigger_pips", 0.0) or 0.0))
    order_type = mt5.ORDER_TYPE_BUY if action_type == "BUY" else mt5.ORDER_TYPE_SELL

    opened_layers: List[Dict[str, Any]] = []
    last_err = ""

    for idx in range(1, total_layers + 1):
        tick = mt5.symbol_info_tick(symbol)
        if tick is None:
            last_err = "Gagal membaca tick harga."
            break
        is_tp_layer = idx <= tp_layers and tp_pips > 0
        role = "TP" if is_tp_layer else "RUNNER"
        layer_tp_pips = tp_pips if is_tp_layer else max_tp_pips
        price = tick.ask if action_type == "BUY" else tick.bid
        if action_type == "BUY":
            sl = round(price - (sl_pips * pip_size), sym_info.digits) if sl_pips > 0 else 0.0
            tp = round(price + (layer_tp_pips * pip_size), sym_info.digits) if layer_tp_pips > 0 else 0.0
        else:
            sl = round(price + (sl_pips * pip_size), sym_info.digits) if sl_pips > 0 else 0.0
            tp = round(price - (layer_tp_pips * pip_size), sym_info.digits) if layer_tp_pips > 0 else 0.0

        tag = f"NEWS_{role}_{idx}"
        note_clean = str(order_item.get("note", "NEWS"))[:14]
        comment_str = f"{tag}:{note_clean}"[:28]

        sent_ok = False
        for filling_mode in (mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_RETURN):
            req = {
                "action": mt5.TRADE_ACTION_DEAL,
                "symbol": symbol,
                "volume": lot,
                "type": order_type,
                "price": price,
                "sl": sl,
                "tp": tp,
                "deviation": 35,
                "magic": 241403,
                "comment": comment_str,
                "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": filling_mode,
            }
            res = mt5.order_send(req)
            if res is not None and res.retcode == mt5.TRADE_RETCODE_DONE:
                fill_price = float(res.price) if res.price and res.price > 0 else float(price)
                opened_layers.append({
                    "idx": idx,
                    "role": role,
                    "ticket": int(res.order),
                    "entry_price": round(fill_price, sym_info.digits),
                    "sl_price": sl,
                    "tp_price": tp,
                    "be_applied": False,
                })
                sent_ok = True
                break
            elif res is not None:
                last_err = f"Retcode {res.retcode}: {res.comment}"
        if not sent_ok and not last_err:
            last_err = "Order gagal terkirim."

    order_item["opened_layers"] = opened_layers
    order_item["opened_count"] = len(opened_layers)
    order_item["executed_at"] = datetime.now().strftime("%H:%M:%S")
    if len(opened_layers) == 0:
        order_item["status"] = "FAILED"
        order_item["message"] = last_err or "Semua layer gagal dieksekusi."
        return order_item

    avg_entry = sum(l["entry_price"] for l in opened_layers) / len(opened_layers)
    order_item["exec_price"] = round(avg_entry, sym_info.digits)
    tp_opened = sum(1 for l in opened_layers if l["role"] == "TP")
    run_opened = len(opened_layers) - tp_opened

    if be_trigger_pips > 0:
        order_item["status"] = "ARMED_BE"
        order_item["message"] = f"{len(opened_layers)}/{total_layers} layer aktif ({tp_opened} TP · {run_opened} Tahan) · Menunggu >= {order_item.get('news_time') or order_item['target_time']}"
    else:
        order_item["status"] = "EXECUTED"
        order_item["message"] = f"{len(opened_layers)}/{total_layers} layer tereksekusi @ {avg_entry:.2f}"
    return order_item


def evaluate_news_multilayer_be(order_item: dict, force_now: bool = False):
    """Setelah >= news_time, pantau arah positif; jika >= be_trigger_pips, pasang BE otomatis."""
    if not MT5_AVAILABLE or not mt5.initialize():
        return
    layers = order_item.get("opened_layers") or []
    if not layers:
        return
    if not force_now and not _time_at_or_after(order_item.get("news_time") or order_item.get("target_time")):
        return

    symbol = order_item.get("resolved_symbol") or order_item.get("symbol", "XAUUSDc")
    sym_info = mt5.symbol_info(symbol)
    tick = mt5.symbol_info_tick(symbol)
    if sym_info is None or tick is None:
        return

    pip_size = 0.10 if sym_info.digits in (2, 3) else (sym_info.point * 10)
    action_type = str(order_item.get("action", "BUY")).upper()
    cur_price = float(tick.bid if action_type == "BUY" else tick.ask)
    avg_entry = float(order_item.get("exec_price") or layers[0]["entry_price"])
    fav_pips = ((cur_price - avg_entry) / pip_size) if action_type == "BUY" else ((avg_entry - cur_price) / pip_size)
    order_item["live_pips"] = round(fav_pips, 1)

    # Check which tickets are still open on MT5
    open_pos_map: Dict[int, Any] = {}
    all_open = mt5.positions_get(symbol=symbol)
    if all_open:
        for p in all_open:
            open_pos_map[int(p.ticket)] = p

    still_open_layers = [l for l in layers if int(l["ticket"]) in open_pos_map]
    if len(still_open_layers) == 0:
        order_item["status"] = "COMPLETED"
        order_item["message"] = "Semua posisi news sudah tertutup."
        return

    be_trigger = max(0.0, float(order_item.get("be_trigger_pips", 15.0) or 0.0))
    if not force_now and fav_pips < be_trigger:
        # Lawan arah atau belum capai trigger BE -> biarkan (sesuai aturan modal khusus news)
        return

    be_offset = float(order_item.get("be_offset_pips", 2.0) or 0.0)
    be_scope = str(order_item.get("be_scope", "ALL")).upper()
    applied_cnt = 0
    target_cnt = 0

    for l in still_open_layers:
        if be_scope == "RUNNERS_ONLY" and l.get("role") != "RUNNER":
            continue
        target_cnt += 1
        if l.get("be_applied"):
            applied_cnt += 1
            continue
        pos = open_pos_map[int(l["ticket"])]
        entry_p = float(pos.price_open or l["entry_price"])
        be_sl = round(entry_p + (be_offset * pip_size), sym_info.digits) if action_type == "BUY" else round(entry_p - (be_offset * pip_size), sym_info.digits)
        # Ensure BE SL respects current price side (valid stop distance)
        if action_type == "BUY" and be_sl >= cur_price:
            be_sl = round(cur_price - (1.0 * pip_size), sym_info.digits)
        if action_type == "SELL" and be_sl <= cur_price:
            be_sl = round(cur_price + (1.0 * pip_size), sym_info.digits)
        keep_tp = float(pos.tp) if pos.tp else float(l.get("tp_price", 0.0))
        if _mt5_modify_position_sltp(int(l["ticket"]), symbol, be_sl, keep_tp):
            l["be_applied"] = True
            l["sl_price"] = be_sl
            applied_cnt += 1

    if target_cnt > 0 and applied_cnt >= target_cnt:
        order_item["status"] = "BE_ACTIVE"
        order_item["be_triggered_at"] = datetime.now().strftime("%H:%M:%S")
        order_item["be_trigger_price"] = round(cur_price, sym_info.digits)
        order_item["message"] = f"BE Aktif pada {applied_cnt}/{len(still_open_layers)} layer (+{be_offset:.0f}p) @ {cur_price:.2f}"


def scheduler_worker():
    while True:
        try:
            for order_item in list(SCHEDULED_ORDERS):
                st = order_item.get("status")
                if st == "WAITING" and _time_reached(order_item.get("target_time")):
                    order_item["status"] = "PROCESSING"
                    if int(order_item.get("total_layers", 1) or 1) > 1 or float(order_item.get("be_trigger_pips", 0) or 0) > 0:
                        execute_mt5_news_multilayer(order_item)
                    else:
                        execute_mt5_market_order(order_item)
                elif st == "ARMED_BE":
                    evaluate_news_multilayer_be(order_item, force_now=False)
        except Exception:
            pass
        time.sleep(0.2)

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


@app.get("/api/mt5/deal-result/{ticket}")
def get_mt5_closed_deal_result(ticket: int):
    """Ambil hasil penutupan aktual dari histori MT5 saat posisi tertutup (deteksi TP / SL / Manual)."""
    if not MT5_AVAILABLE or not mt5.initialize():
        return {"found": False, "connected": False}
    try:
        deals = mt5.history_deals_get(position=int(ticket))
        if not deals:
            now_dt = datetime.now()
            deals_all = mt5.history_deals_get(now_dt - timedelta(hours=6), now_dt + timedelta(minutes=5)) or []
            deals = [d for d in deals_all if int(getattr(d, "position_id", 0)) == int(ticket)]
        if not deals:
            return {"found": False, "connected": True}

        deal_entry_out = getattr(mt5, "DEAL_ENTRY_OUT", 1)
        deal_entry_out_by = getattr(mt5, "DEAL_ENTRY_OUT_BY", 3)
        out_deals = [d for d in deals if int(getattr(d, "entry", -1)) in (deal_entry_out, deal_entry_out_by)]
        if not out_deals:
            return {"found": False, "connected": True}

        in_deal = next((d for d in deals if int(getattr(d, "entry", -1)) == getattr(mt5, "DEAL_ENTRY_IN", 0)), None)
        last_out = out_deals[-1]
        total_profit = sum(float(getattr(d, "profit", 0.0)) + float(getattr(d, "swap", 0.0)) + float(getattr(d, "commission", 0.0)) for d in out_deals)
        total_vol = sum(float(getattr(d, "volume", 0.0)) for d in out_deals)
        reason_code = int(getattr(last_out, "reason", -1))
        reason_tp = getattr(mt5, "DEAL_REASON_TP", 4)
        reason_sl = getattr(mt5, "DEAL_REASON_SL", 3)
        if reason_code == reason_tp:
            close_reason = "TP"
        elif reason_code == reason_sl:
            close_reason = "SL"
        else:
            close_reason = "MANUAL"

        entry_p = round(float(getattr(in_deal, "price", 0.0)), 2) if in_deal else 0.0
        exit_p = round(float(getattr(last_out, "price", 0.0)), 2)
        sym = str(getattr(last_out, "symbol", "XAUUSD"))
        in_type = int(getattr(in_deal, "type", 0)) if in_deal else (0 if int(getattr(last_out, "type", 1)) == 1 else 1)
        direction = "BUY" if in_type == getattr(mt5, "DEAL_TYPE_BUY", 0) else "SELL"
        pips = 0.0
        if entry_p > 0 and exit_p > 0:
            pips = round(((exit_p - entry_p) if direction == "BUY" else (entry_p - exit_p)) * 10.0, 1)

        return {
            "found": True,
            "connected": True,
            "ticket": int(ticket),
            "symbol": sym,
            "direction": direction,
            "lot": round(total_vol, 2),
            "entry_price": entry_p,
            "exit_price": exit_p,
            "profit": round(total_profit, 2),
            "pips": pips,
            "close_reason": close_reason,
            "comment": str(getattr(last_out, "comment", "") or ""),
        }
    except Exception as e:
        return {"found": False, "connected": True, "error": str(e)}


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
    total_l = max(1, min(20, int(req.total_layers or 1)))
    tp_l = max(0, min(total_l, int(req.tp_layers if req.tp_layers is not None else total_l)))
    runner_l = total_l - tp_l
    target_t = _normalize_hms_str(req.target_time, "08:29:55")
    news_t = _normalize_hms_str((req.news_time or "").strip() or target_t, target_t)
    be_scope = "RUNNERS_ONLY" if str(req.be_scope or "ALL").upper() == "RUNNERS_ONLY" else "ALL"
    new_order = {
        "id": str(uuid.uuid4())[:8],
        "symbol": req.symbol,
        "target_time": target_t,
        "news_time": news_t,
        "action": req.action.upper(),
        "lot": max(0.01, float(req.lot)),
        "total_layers": total_l,
        "tp_layers": tp_l,
        "runner_layers": runner_l,
        "sl_pips": max(0.0, float(req.sl_pips or 0.0)),
        "tp_pips": max(0.0, float(req.tp_pips or 0.0)),
        "max_tp_pips": max(0.0, float(req.max_tp_pips if req.max_tp_pips is not None else 900.0)),
        "be_trigger_pips": max(0.0, float(req.be_trigger_pips or 0.0)),
        "be_offset_pips": float(req.be_offset_pips or 0.0),
        "be_scope": be_scope,
        "news_capital": max(1.0, float(req.news_capital or 100.0)),
        "leverage": max(10, int(req.leverage or 1000)),
        "note": req.note,
        "status": "WAITING",
        "exec_price": None,
        "opened_layers": [],
        "opened_count": 0,
        "live_pips": 0.0,
        "be_triggered_at": None,
        "message": ""
    }
    SCHEDULED_ORDERS.insert(0, new_order)
    return {"status": "ok", "order": new_order}


@app.post("/api/scheduled-orders/{order_id}/force-be")
def force_be_scheduled_order(order_id: str):
    for o in SCHEDULED_ORDERS:
        if o["id"] == order_id:
            evaluate_news_multilayer_be(o, force_now=True)
            return {"status": "ok", "order": o}
    return {"status": "not_found"}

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


def fetch_dukascopy_xauusd_window(timeframe: str, start_dt: datetime, end_dt: datetime, warmup_bars: int = 90) -> list:
    """Fast targeted Dukascopy XAUUSD fetch for ONLY the requested [start_dt - warmup .. end_dt] window."""
    now_utc = _get_dukascopy_server_utc()
    tf = timeframe.upper()
    tf_sec = TF_TO_SECONDS.get(tf, 3600)
    warmup_dt = start_dt - timedelta(seconds=tf_sec * (warmup_bars + 40))
    diag: Dict[str, Any] = {"statuses": {}}
    jobs = []

    if tf == "D1":
        for yr in range(max(2016, warmup_dt.year), min(now_utc.year, end_dt.year) + 1):
            base_dt = datetime(yr, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
            jobs.append((f"{yr}/BID_candles_day_1.bi5", int(base_dt.timestamp()), 367 * 86400, yr < now_utc.year))
    elif tf in ("H1", "H4"):
        cur_y, cur_m = warmup_dt.year, warmup_dt.month
        end_ym = (end_dt.year, end_dt.month)
        guard = 0
        while (cur_y, cur_m) <= end_ym and guard < 6:
            base_dt = datetime(cur_y, cur_m, 1, 0, 0, 0, tzinfo=timezone.utc)
            is_older = (cur_y < now_utc.year) or (cur_y == now_utc.year and cur_m < now_utc.month)
            jobs.append((f"{cur_y}/{cur_m - 1:02d}/BID_candles_hour_1.bi5", int(base_dt.timestamp()), 32 * 86400, is_older))
            cur_m += 1
            if cur_m > 12:
                cur_m = 1
                cur_y += 1
            guard += 1
    else:
        # M5 / M15 / M30: fetch daily M1 files only across window (capped to 36 trading days for speed)
        cur_day = datetime(warmup_dt.year, warmup_dt.month, warmup_dt.day, 0, 0, 0, tzinfo=timezone.utc)
        last_day = datetime(end_dt.year, end_dt.month, end_dt.day, 0, 0, 0, tzinfo=timezone.utc)
        if (last_day - cur_day).days > 40:
            cur_day = last_day - timedelta(days=40)
        cutoff = now_utc - timedelta(days=2)
        d_iter = cur_day
        while d_iter <= last_day and d_iter <= now_utc:
            if d_iter.weekday() != 5:
                rel = f"{d_iter.year}/{d_iter.month - 1:02d}/{d_iter.day:02d}/BID_candles_min_1.bi5"
                jobs.append((rel, int(d_iter.timestamp()), 86400, d_iter < cutoff))
            d_iter += timedelta(days=1)

    if not jobs:
        return []

    def _load_one(job):
        rel_path, base_epoch, max_sec, cacheable = job
        with CACHE_LOCK:
            if cacheable and rel_path in RAW_BI5_MEM_CACHE:
                return RAW_BI5_MEM_CACHE[rel_path]
        raw = _download_dukascopy_bi5(rel_path, cacheable, diag=diag)
        dec = decode_dukascopy_bi5_candles(raw, base_epoch, max_sec) if raw else []
        if dec and cacheable:
            with CACHE_LOCK:
                RAW_BI5_MEM_CACHE[rel_path] = dec
        return dec

    all_candles = []
    with ThreadPoolExecutor(max_workers=min(6, len(jobs))) as pool:
        for fut in as_completed([pool.submit(_load_one, j) for j in jobs]):
            try:
                batch = fut.result()
                if batch:
                    all_candles.extend(batch)
            except Exception:
                pass

    dedup = {}
    end_lim = int(end_dt.timestamp())
    for c in all_candles:
        if c["time"] <= end_lim:
            dedup[c["time"]] = c
    ordered = sorted(dedup.values(), key=lambda x: x["time"])
    if tf in ("M5", "M15", "M30", "H4") and ordered:
        ordered = resample_ohlc_candles(ordered, tf_sec)
    return ordered


@app.get("/api/practice/timeline")
def get_practice_timeline(
    mode: str = Query("month", description="month atau random"),
    year: int = Query(2025, description="Tahun historis (2018..sekarang)"),
    month: int = Query(1, description="Bulan historis (1..12)"),
    duration: str = Query("1m", description="1w (1 minggu), 1m (1 bulan), 3m (3 bulan)"),
    timeframe: str = Query("H1", description="M5, M15, M30, H1, H4, D1"),
    source: str = Query("dukascopy", description="Sumber utama: dukascopy atau mt5"),
):
    """Muat timeline historis XAUUSD tepat sesuai bulan/tahun atau random + ~90 candle pemanasan (tanpa potong manual)."""
    tf = timeframe.upper()
    if tf not in TF_TO_SECONDS:
        tf = "H1"
    dur = (duration or "1m").lower().strip()
    if dur not in ("1w", "1m", "3m"):
        dur = "1m"

    # Use local UTC capped to realistic latest published month; prefer MT5 clock if connected
    now_utc = datetime.now(timezone.utc)
    max_end = now_utc - timedelta(hours=2)
    month_names_id = ["Januari", "Februari", "Maret", "April", "Mei", "Juni", "Juli", "Agustus", "September", "Oktober", "November", "Desember"]

    def _add_months(y: int, m: int, add: int) -> Tuple[int, int]:
        tot = (y * 12 + (m - 1)) + add
        return tot // 12, (tot % 12) + 1

    if str(mode).lower().strip() == "random":
        # Pick random completed window between 2021-01 and min(2025-12, now_utc - 35 days)
        min_start = datetime(2021, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        span_days = 7 if dur == "1w" else (30 if dur == "1m" else 92)
        latest_cap = min(max_end - timedelta(days=span_days + 5), datetime(now_utc.year, now_utc.month, 1, tzinfo=timezone.utc) - timedelta(days=32))
        latest_start = max(min_start + timedelta(days=10), latest_cap)
        total_days = max(1, (latest_start - min_start).days)
        rand_off = random.randint(0, total_days)
        cand_dt = min_start + timedelta(days=rand_off)
        if dur == "1w":
            start_dt = datetime(cand_dt.year, cand_dt.month, cand_dt.day, 0, 0, 0, tzinfo=timezone.utc)
            end_dt = min(max_end, start_dt + timedelta(days=7))
            sel_y, sel_m = start_dt.year, start_dt.month
            dur_label = f"Random 1 Minggu · {start_dt.day:02d} {month_names_id[sel_m - 1]} {sel_y}"
        elif dur == "3m":
            sel_y, sel_m = cand_dt.year, cand_dt.month
            start_dt = datetime(sel_y, sel_m, 1, 0, 0, 0, tzinfo=timezone.utc)
            ey, em = _add_months(sel_y, sel_m, 3)
            end_dt = min(max_end, datetime(ey, em, 1, 0, 0, 0, tzinfo=timezone.utc))
            dur_label = f"Random 3 Bulan · {month_names_id[sel_m - 1]} {sel_y}"
        else:
            sel_y, sel_m = cand_dt.year, cand_dt.month
            start_dt = datetime(sel_y, sel_m, 1, 0, 0, 0, tzinfo=timezone.utc)
            ey, em = _add_months(sel_y, sel_m, 1)
            end_dt = min(max_end, datetime(ey, em, 1, 0, 0, 0, tzinfo=timezone.utc))
            dur_label = f"Random 1 Bulan · {month_names_id[sel_m - 1]} {sel_y}"
    else:
        sel_y = max(2017, min(now_utc.year, int(year or now_utc.year)))
        sel_m = max(1, min(12, int(month or 1)))
        start_dt = datetime(sel_y, sel_m, 1, 0, 0, 0, tzinfo=timezone.utc)
        if start_dt > max_end - timedelta(days=2):
            sel_y, sel_m = _add_months(now_utc.year, now_utc.month, -1)
            start_dt = datetime(sel_y, sel_m, 1, 0, 0, 0, tzinfo=timezone.utc)
        if dur == "1w":
            end_dt = min(max_end, start_dt + timedelta(days=7))
            dur_label = f"{month_names_id[sel_m - 1]} {sel_y} (Minggu 1)"
        elif dur == "3m":
            ey, em = _add_months(sel_y, sel_m, 3)
            end_dt = min(max_end, datetime(ey, em, 1, 0, 0, 0, tzinfo=timezone.utc))
            dur_label = f"{month_names_id[sel_m - 1]} {sel_y} (3 Bulan)"
        else:
            ey, em = _add_months(sel_y, sel_m, 1)
            end_dt = min(max_end, datetime(ey, em, 1, 0, 0, 0, tzinfo=timezone.utc))
            dur_label = f"{month_names_id[sel_m - 1]} {sel_y} (1 Bulan)"

    start_ts = int(start_dt.timestamp())
    end_ts = int(end_dt.timestamp())
    tf_sec = TF_TO_SECONDS.get(tf, 3600)
    warmup_bars = 90

    candles: list = []
    source_label = "DUKASCOPY XAUUSD SPOT"

    # 1. Fast local broker check via HFM MT5 (< 30ms when available for that window!)
    if MT5_AVAILABLE and mt5.initialize():
        try:
            active_sym = resolve_mt5_gold_symbol("XAUUSDc")
            mt5_tf = TIMEFRAMES.get(tf, mt5.TIMEFRAME_H1)
            warmup_dt = start_dt - timedelta(seconds=tf_sec * (warmup_bars + 40))
            rates = mt5.copy_rates_range(active_sym, mt5_tf, warmup_dt, end_dt)
            if rates is not None and len(rates) >= 40:
                candles = [
                    {
                        "time": int(r["time"]),
                        "open": round(float(r["open"]), 2),
                        "high": round(float(r["high"]), 2),
                        "low": round(float(r["low"]), 2),
                        "close": round(float(r["close"]), 2),
                    }
                    for r in rates
                ]
                source_label = f"MT5 {active_sym}"
        except Exception:
            candles = []

    # 2. Targeted fast Dukascopy window fetch (downloads ONLY 2-3 months instead of 12!)
    if not candles:
        try:
            candles = fetch_dukascopy_xauusd_window(tf, start_dt, end_dt, warmup_bars=warmup_bars)
            source_label = "DUKASCOPY XAUUSD SPOT"
        except Exception:
            candles = []

    if not candles:
        return {
            "status": "offline_fallback",
            "candles": [],
            "start_ts": start_ts,
            "end_ts": end_ts,
            "cut_index": 0,
            "year": sel_y,
            "month": sel_m,
            "duration": dur,
            "timeframe": tf,
            "label": dur_label,
            "source_label": "OFFLINE SIM XAUUSD",
        }

    # Slice cleanly: keep ~90 warmup candles before start_ts, and up to end_ts
    first_in_idx = 0
    for i, c in enumerate(candles):
        if c["time"] >= start_ts:
            first_in_idx = i
            break
    slice_from = max(0, first_in_idx - warmup_bars)
    trimmed = [c for c in candles[slice_from:] if c["time"] <= end_ts]
    if len(trimmed) < 30:
        trimmed = candles[-min(len(candles), 300):]

    cut_idx = 0
    for i, c in enumerate(trimmed):
        if c["time"] >= start_ts:
            cut_idx = i
            break
    if cut_idx < 15 and len(trimmed) > 40:
        cut_idx = min(len(trimmed) - 20, max(20, int(len(trimmed) * 0.2)))

    return {
        "status": "ok",
        "candles": trimmed,
        "start_ts": start_ts,
        "end_ts": end_ts,
        "cut_index": cut_idx,
        "total_bars": len(trimmed),
        "replay_bars": max(0, len(trimmed) - cut_idx - 1),
        "year": sel_y,
        "month": sel_m,
        "duration": dur,
        "timeframe": tf,
        "label": dur_label,
        "source_label": source_label,
    }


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


# ==============================================================================
# REAL-TIME ECONOMIC CALENDAR (FOREX FACTORY + ACTUALS) & LIVE GOLD SQUAWK ENGINE
# ==============================================================================
_NEWS_LOCK = threading.Lock()
_NEWS_STATE: Dict[str, Any] = {
    "version": 0,
    "cal_ts": 0.0,
    "hl_ts": 0.0,
    "calendar_source": "Forex Factory",
    "calendar": [],
    "headlines": [],
    "known_hl_ids": set(),
    "last_new_ids": [],
    "payload": None,
}
_NEWS_POLL_STARTED = False
_NEWS_HL_INTERVAL = 15.0        # Breaking wire refresh every 15s
_NEWS_CAL_INTERVAL = 45.0       # Calendar refresh every 45s
_NEWS_CAL_BURST_INTERVAL = 12.0 # Fast calendar/actual refresh around High USD release
_WIB_TZ = timezone(timedelta(hours=7))
_ID_DAYS = ["Sen", "Sel", "Rab", "Kam", "Jum", "Sab", "Min"]
_ID_MONTHS = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"]

_GOLD_KEYWORDS = (
    "gold", "xau", "fomc", "fed ", "federal reserve", "powell", "cpi", "ppi", "pce",
    "non-farm", "nonfarm", "nfp", "payroll", "unemployment", "jobless",
    "gdp", "retail sales", "ism ", "interest rate", "rate decision", "rate cut",
    "treasury", "yield", "inflation", "bullion", "dollar", "dxy", "actual"
)
_BULL_GOLD_RE = re.compile(
    r"\b(gold(?: prices?)? (?:rise|rises|rally|rallies|surge|surges|jump|jumps|gain|gains|climb|climbs|hit|hits|rebound|rebounds|advance|advances|edge higher|firm|firms|spike|spikes|soar|soars)|"
    r"xau(?:usd)? (?:rises|rallies|surges|gains|bullish|breaks higher)|"
    r"rate cut|cuts? rates?|dovish|safe[- ]haven|geopolitical|tariff|inflation cools|cooler inflation|"
    r"dollar(?: index)? (?:falls?|drops?|weakens?|slides?|eases?|slips?|dips?|retreats?)|"
    r"(?:treasury )?yields? (?:fall|falls|drop|drops|slip|slips|ease|eases|edge lower|decline|declines|retreat|retreats)|"
    r"central bank gold buying)\b",
    re.IGNORECASE,
)
_BEAR_GOLD_RE = re.compile(
    r"\b(gold(?: prices?)? (?:fall|falls|drop|drops|slide|slides|slip|slips|retreat|retreats|tumble|tumbles|decline|declines|edge lower|dip|dips|sink|sinks|ease|eases)|"
    r"xau(?:usd)? (?:falls|drops|slips|bearish|breaks lower)|"
    r"rate hike|hikes? rates?|hawkish|stronger dollar|hotter inflation|"
    r"dollar(?: index)? (?:rallies|rally|surges?|gains?|strengthens?|rises?|rebounds?|jumps?)|"
    r"(?:treasury )?yields? (?:rise|rises|surge|surges|jump|jumps|climb|climbs|advance|advances|spike|spikes)|"
    r"higher for longer)\b",
    re.IGNORECASE,
)
_BREAKING_WIRE_RE = re.compile(
    r"\b(breaking|actual|fomc|powell|cpi|nfp|payroll|rate decision|federal reserve|gold surges|gold plunges|flash)\b",
    re.IGNORECASE,
)
_ACTUAL_IN_TEXT_RE = re.compile(
    r"\bactual[:\s]+([+\-]?\d+(?:[.,]\d+)?\s*[%KMBT]?)",
    re.IGNORECASE,
)


def _format_wib_parts(ts_int: int) -> Dict[str, str]:
    dt = datetime.fromtimestamp(ts_int, tz=_WIB_TZ)
    return {
        "wib_time": dt.strftime("%H:%M"),
        "wib_date": dt.strftime("%Y-%m-%d"),
        "wib_label": f"{_ID_DAYS[dt.weekday()]}, {dt.day} {_ID_MONTHS[dt.month - 1]}",
    }


def _http_fetch_bytes(url: str, timeout: int = 6, extra_headers: Optional[Dict[str, str]] = None) -> bytes:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
        "Accept": "application/json, application/xml, text/xml, */*",
        "Cache-Control": "no-cache",
    }
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def _parse_ff_iso_ts(raw_date: str) -> Optional[int]:
    if not raw_date:
        return None
    s = str(raw_date).strip()
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def _norm_title_tokens(title: str) -> set:
    stop = {"us", "u", "s", "the", "of", "in", "on", "for", "and", "to", "m", "y", "q", "mom", "yoy", "qoq"}
    toks = set(re.findall(r"[a-z0-9]{2,}", (title or "").lower()))
    return {t for t in toks if t not in stop}


def _fetch_fxstreet_actuals_map() -> Dict[str, str]:
    """Best-effort fetch of live released Actual values from FXStreet public calendar API."""
    out: Dict[str, str] = {}
    try:
        now_utc = datetime.now(tz=timezone.utc)
        d_from = (now_utc - timedelta(days=2)).strftime("%Y-%m-%dT00:00:00Z")
        d_to = (now_utc + timedelta(days=2)).strftime("%Y-%m-%dT23:59:59Z")
        url = (
            f"https://calendar-api.fxstreet.com/en/api/v1/eventDates/{d_from}/{d_to}"
            "?volatilities=HIGH&volatilities=MEDIUM&countries=US&countries=EU&countries=UK&countries=JP"
        )
        raw = _http_fetch_bytes(
            url,
            timeout=5,
            extra_headers={"Origin": "https://www.fxstreet.com", "Referer": "https://www.fxstreet.com/"},
        )
        items = json.loads(raw.decode("utf-8", errors="ignore"))
        if not isinstance(items, list):
            return out
        for it in items:
            if not isinstance(it, dict):
                continue
            act = it.get("actual")
            if act is None or str(act).strip() == "":
                continue
            unit = str(it.get("unit") or "").strip()
            pot = str(it.get("potency") or "").strip()
            act_str = f"{act}{pot if pot and pot not in ('ZERO', 'NONE') else ''}{unit}".strip()
            ts = _parse_ff_iso_ts(str(it.get("dateUtc", "")))
            ccy = str(it.get("currencyCode", "")).strip().upper()
            name = str(it.get("name", "")).strip().lower()
            if ts and ccy and name:
                out[f"{ts // 600}|{ccy}|{name}"] = act_str
    except Exception:
        pass
    return out


def _fetch_forex_factory_calendar() -> Dict[str, Any]:
    """Fetch weekly economic calendar from Forex Factory public JSON mirror + live Actuals."""
    urls_this = [
        "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
        "https://cdn-nfs.faireconomy.media/ff_calendar_thisweek.json",
    ]
    urls_next = [
        "https://nfs.faireconomy.media/ff_calendar_nextweek.json",
        "https://cdn-nfs.faireconomy.media/ff_calendar_nextweek.json",
    ]

    raw_items: List[Dict[str, Any]] = []
    source_used = "Forex Factory"

    def _try_urls(url_list: List[str]) -> List[Dict[str, Any]]:
        for u in url_list:
            try:
                body = _http_fetch_bytes(u, timeout=6)
                parsed = json.loads(body.decode("utf-8", errors="ignore"))
                if isinstance(parsed, list) and len(parsed) > 0:
                    return parsed
            except Exception:
                continue
        return []

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_this = pool.submit(_try_urls, urls_this)
        f_fxs = pool.submit(_fetch_fxstreet_actuals_map)
        raw_items.extend(f_this.result())
        fxs_actuals = f_fxs.result()

    now_wib = datetime.now(tz=_WIB_TZ)
    if now_wib.weekday() >= 3 or len(raw_items) == 0:
        raw_items.extend(_try_urls(urls_next))

    seen = set()
    events: List[Dict[str, Any]] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        title = html_lib.unescape(str(item.get("title", "")).strip())
        country = str(item.get("country", "")).strip().upper()
        impact_raw = str(item.get("impact", "Low")).strip().capitalize()
        if impact_raw not in ("High", "Medium", "Low", "Holiday"):
            impact_raw = "Low"
        ts = _parse_ff_iso_ts(str(item.get("date", "")))
        if not title or ts is None:
            continue
        dedup_key = (ts, country, title.lower())
        if dedup_key in seen:
            continue
        seen.add(dedup_key)

        wib = _format_wib_parts(ts)
        title_low = title.lower()
        gold_rel = (country == "USD") or any(k in title_low for k in _GOLD_KEYWORDS)
        ev_hash = hashlib.md5(title_low.encode("utf-8")).hexdigest()[:8]
        actual_val = str(item.get("actual", "") or "").strip()

        # Enrich with FXStreet live actual if matched on timestamp bucket + currency + token overlap
        if not actual_val and fxs_actuals:
            ev_toks = _norm_title_tokens(title)
            bucket = ts // 600
            for k, val in fxs_actuals.items():
                parts = k.split("|", 2)
                if len(parts) != 3:
                    continue
                k_b, k_ccy, k_name = int(parts[0]), parts[1], parts[2]
                if k_ccy == country and abs(k_b - bucket) <= 2:
                    overlap = len(ev_toks & _norm_title_tokens(k_name))
                    if overlap >= 2 or (len(ev_toks) == 1 and overlap == 1):
                        actual_val = val
                        break

        events.append({
            "id": f"{ts}_{country}_{ev_hash}",
            "ts": ts,
            "country": country,
            "impact": impact_raw,
            "title": title,
            "actual": actual_val,
            "forecast": str(item.get("forecast", "") or "").strip(),
            "previous": str(item.get("previous", "") or "").strip(),
            "wib_time": wib["wib_time"],
            "wib_date": wib["wib_date"],
            "wib_label": wib["wib_label"],
            "gold_relevant": gold_rel,
        })

    events.sort(key=lambda e: (e["ts"], 0 if e["impact"] == "High" else (1 if e["impact"] == "Medium" else 2)))
    return {
        "source": source_used if events else "Offline",
        "events": events,
    }


def _enrich_calendar_actuals_from_headlines(events: List[Dict[str, Any]], headlines: List[Dict[str, Any]]) -> None:
    """Match breaking squawk headlines containing 'Actual ...' onto recent scheduled events."""
    if not events or not headlines:
        return
    for hl in headlines:
        m = _ACTUAL_IN_TEXT_RE.search(hl.get("title", ""))
        if not m:
            continue
        act_val = m.group(1).strip()
        hl_ts = int(hl.get("ts", 0))
        hl_toks = _norm_title_tokens(hl.get("title", ""))
        for ev in events:
            if ev.get("actual"):
                continue
            if abs(hl_ts - int(ev["ts"])) > 2700:
                continue
            ev_toks = _norm_title_tokens(ev["title"])
            if len(ev_toks & hl_toks) >= 2:
                ev["actual"] = act_val
                break


def _strip_html_tags(text: str) -> str:
    cleaned = re.sub(r"<[^>]+>", " ", text or "")
    cleaned = html_lib.unescape(cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def _detect_gold_bias(title: str) -> str:
    if _BULL_GOLD_RE.search(title):
        return "BULL"
    if _BEAR_GOLD_RE.search(title):
        return "BEAR"
    return "NETRAL"


def _fetch_single_rss(source_name: str, url: str) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    try:
        raw = _http_fetch_bytes(url, timeout=5)
        root = ET.fromstring(raw)
        items = root.findall(".//item")
        for node in items[:14]:
            title = _strip_html_tags(node.findtext("title", ""))
            link = (node.findtext("link", "") or "").strip()
            pub_raw = (node.findtext("pubDate", "") or "").strip()
            src_tag = _strip_html_tags(node.findtext("source", "")) or source_name
            if not title or len(title) < 8:
                continue
            # Clean FinancialJuice prefix if present
            if source_name == "FinancialJuice":
                title = re.sub(r"^FinancialJuice:\s*", "", title, flags=re.IGNORECASE).strip()
            # Clean trailing " - Source" from Google News titles
            if " - " in title and source_name == "Google News":
                parts = title.rsplit(" - ", 1)
                if len(parts[0]) > 15:
                    title = parts[0].strip()
                    if not src_tag or src_tag == "Google News":
                        src_tag = parts[1].strip()
            ts = int(time.time())
            if pub_raw:
                try:
                    dt = parsedate_to_datetime(pub_raw)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    ts = int(dt.timestamp())
                except Exception:
                    pass
            wib = _format_wib_parts(ts)
            norm = re.sub(r"[^a-z0-9]", "", title.lower())[:52]
            hid = hashlib.md5(norm.encode("utf-8")).hexdigest()[:10]
            out.append({
                "id": hid,
                "title": title,
                "link": link,
                "source": src_tag[:26],
                "ts": ts,
                "wib_time": wib["wib_time"],
                "wib_label": wib["wib_label"],
                "bias": _detect_gold_bias(title),
                "breaking": (source_name in ("FinancialJuice", "ForexLive")) or bool(_BREAKING_WIRE_RE.search(title)),
            })
    except Exception:
        pass
    return out


def _fetch_gold_headlines() -> List[Dict[str, Any]]:
    feeds = [
        ("FinancialJuice", "https://www.financialjuice.com/feed.ashx?xy=rss"),
        ("ForexLive", "https://www.forexlive.com/feed/news"),
        ("FXStreet", "https://www.fxstreet.com/rss/news"),
        ("Investing", "https://www.investing.com/rss/news_11.rss"),
        ("Investing FX", "https://www.investing.com/rss/news_1.rss"),
        ("Google News", "https://news.google.com/rss/search?q=XAUUSD+OR+%22gold+price%22+OR+%22Federal+Reserve%22+OR+FOMC+when:1d&hl=en-US&gl=US&ceid=US:en"),
    ]
    all_items: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(_fetch_single_rss, name, u) for name, u in feeds]
        for fut in as_completed(futs):
            try:
                all_items.extend(fut.result())
            except Exception:
                pass

    # Strictly sort by freshest timestamp first; deduplicate while favoring Gold/USD/Fed headlines
    seen = set()
    gold_first: List[Dict[str, Any]] = []
    others: List[Dict[str, Any]] = []
    now_int = int(time.time())
    all_items.sort(key=lambda x: min(x["ts"], now_int + 60), reverse=True)
    for item in all_items:
        norm = re.sub(r"[^a-z0-9]", "", item["title"].lower())[:48]
        if not norm or norm in seen:
            continue
        seen.add(norm)
        low = item["title"].lower()
        if any(k in low for k in _GOLD_KEYWORDS) or "usd" in low or "gold" in low:
            gold_first.append(item)
        else:
            others.append(item)
    merged = (gold_first[:22] + others[:8])
    merged.sort(key=lambda x: min(x["ts"], now_int + 60), reverse=True)
    return merged[:26]


def _is_high_usd_release_burst(events: List[Dict[str, Any]], now_int: int) -> bool:
    for ev in events:
        if ev.get("country") == "USD" and ev.get("impact") == "High":
            diff = int(ev["ts"]) - now_int
            if -600 <= diff <= 300:
                return True
    return False


def _refresh_news_snapshot(force_cal: bool = False, force_hl: bool = False) -> Dict[str, Any]:
    now_ts = time.time()
    now_int = int(now_ts)

    with _NEWS_LOCK:
        cur_cal = list(_NEWS_STATE["calendar"])
        cur_hl = list(_NEWS_STATE["headlines"])
        cal_age = now_ts - float(_NEWS_STATE["cal_ts"])
        hl_age = now_ts - float(_NEWS_STATE["hl_ts"])
        cur_src = _NEWS_STATE["calendar_source"]

    burst_mode = _is_high_usd_release_burst(cur_cal, now_int)
    cal_ttl = _NEWS_CAL_BURST_INTERVAL if burst_mode else _NEWS_CAL_INTERVAL
    need_cal = force_cal or (len(cur_cal) == 0 and cal_age >= 10.0) or (cal_age >= cal_ttl)
    need_hl = force_hl or (len(cur_hl) == 0 and hl_age >= 8.0) or (hl_age >= _NEWS_HL_INTERVAL)

    new_cal = None
    new_src = cur_src
    new_hl = None

    if need_cal and need_hl:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_cal = pool.submit(_fetch_forex_factory_calendar)
            f_hl = pool.submit(_fetch_gold_headlines)
            cal_res = f_cal.result()
            new_cal = cal_res.get("events", [])
            new_src = cal_res.get("source", cur_src)
            new_hl = f_hl.result()
    elif need_cal:
        cal_res = _fetch_forex_factory_calendar()
        new_cal = cal_res.get("events", [])
        new_src = cal_res.get("source", cur_src)
    elif need_hl:
        new_hl = _fetch_gold_headlines()

    with _NEWS_LOCK:
        prev_payload = _NEWS_STATE["payload"]
        prev_actuals = {e["id"]: e["actual"] for e in _NEWS_STATE["calendar"] if e.get("id") and e.get("actual")}
        events = new_cal if (new_cal is not None and len(new_cal) > 0) else _NEWS_STATE["calendar"]
        for ev in events:
            if not ev.get("actual") and ev.get("id") in prev_actuals:
                ev["actual"] = prev_actuals[ev["id"]]
        headlines = new_hl if (new_hl is not None and len(new_hl) > 0) else _NEWS_STATE["headlines"]
        if new_cal is not None:
            _NEWS_STATE["cal_ts"] = now_ts
            if len(new_cal) > 0:
                _NEWS_STATE["calendar"] = new_cal
                _NEWS_STATE["calendar_source"] = new_src
        if new_hl is not None:
            _NEWS_STATE["hl_ts"] = now_ts
            if len(new_hl) > 0:
                _NEWS_STATE["headlines"] = new_hl

        _enrich_calendar_actuals_from_headlines(events, headlines)

        known_ids = _NEWS_STATE["known_hl_ids"]
        fresh_ids = []
        if len(known_ids) > 0:
            for h in headlines:
                hid = h.get("id")
                if hid and hid not in known_ids:
                    fresh_ids.append(hid)
        for h in headlines:
            if h.get("id"):
                known_ids.add(h["id"])
        if len(known_ids) > 500:
            _NEWS_STATE["known_hl_ids"] = {h["id"] for h in headlines if h.get("id")}

        next_high_usd = None
        for ev in events:
            if ev["country"] == "USD" and ev["impact"] == "High" and ev["ts"] >= now_int - 600:
                next_high_usd = ev
                break

        changed = (
            prev_payload is None
            or len(fresh_ids) > 0
            or (new_cal is not None and len(new_cal) > 0)
            or (new_hl is not None and len(new_hl) > 0 and len(prev_payload.get("headlines", [])) == 0)
        )
        if changed:
            _NEWS_STATE["version"] = int(_NEWS_STATE["version"]) + 1
            _NEWS_STATE["last_new_ids"] = fresh_ids[:8]

        payload = {
            "ok": len(events) > 0 or len(headlines) > 0,
            "stale": False,
            "version": int(_NEWS_STATE["version"]),
            "server_ts": now_int,
            "updated_at": now_int,
            "release_burst": _is_high_usd_release_burst(events, now_int),
            "calendar_source": _NEWS_STATE["calendar_source"],
            "calendar": events,
            "headlines": headlines,
            "new_ids": list(_NEWS_STATE["last_new_ids"]),
            "next_high_usd": next_high_usd,
        }
        _NEWS_STATE["payload"] = payload
        return payload


def _news_background_poller() -> None:
    while True:
        try:
            _refresh_news_snapshot(force_cal=False, force_hl=False)
        except Exception:
            pass
        time.sleep(5.0)


def _ensure_news_poller_started() -> None:
    global _NEWS_POLL_STARTED
    with _NEWS_LOCK:
        if _NEWS_POLL_STARTED:
            return
        _NEWS_POLL_STARTED = True
    t = threading.Thread(target=_news_background_poller, name="news-live-poller", daemon=True)
    t.start()


@app.get("/api/news")
def get_market_news(force: bool = Query(default=False)):
    """Return live Forex Factory economic calendar + real-time Gold/USD breaking wire."""
    _ensure_news_poller_started()
    return _refresh_news_snapshot(force_cal=force, force_hl=force)


_SERVER_SHUTDOWN = threading.Event()


@app.on_event("shutdown")
def _on_server_shutdown():
    _SERVER_SHUTDOWN.set()


@app.get("/api/news/stream")
async def stream_market_news(request: Request):
    """Real-time Server-Sent Events (SSE) stream pushing breaking headlines & calendar actuals immediately."""
    _ensure_news_poller_started()

    async def event_generator():
        last_ver = -1
        last_hb = 0.0
        try:
            # Ensure initial snapshot is populated off the event loop
            snap = await asyncio.to_thread(_refresh_news_snapshot, False, False)
            if _SERVER_SHUTDOWN.is_set() or await request.is_disconnected():
                return
            last_ver = int(snap.get("version", 0))
            last_hb = time.time()
            yield f"event: snapshot\ndata: {json.dumps(snap, ensure_ascii=False)}\n\n"

            while not _SERVER_SHUTDOWN.is_set():
                await asyncio.sleep(0.5)
                if _SERVER_SHUTDOWN.is_set() or await request.is_disconnected():
                    break
                with _NEWS_LOCK:
                    cur_ver = int(_NEWS_STATE["version"])
                    cur_payload = _NEWS_STATE["payload"]
                now_t = time.time()
                if cur_payload is not None and cur_ver != last_ver:
                    last_ver = cur_ver
                    last_hb = now_t
                    push_obj = dict(cur_payload)
                    push_obj["server_ts"] = int(now_t)
                    yield f"event: update\ndata: {json.dumps(push_obj, ensure_ascii=False)}\n\n"
                elif now_t - last_hb >= 12.0:
                    last_hb = now_t
                    hb = {"server_ts": int(now_t), "version": last_ver}
                    yield f"event: heartbeat\ndata: {json.dumps(hb)}\n\n"
        except (asyncio.CancelledError, GeneratorExit):
            return

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


if __name__ == "__main__":
    import uvicorn  # type: ignore
    dev_reload = os.environ.get("DEV_RELOAD", "0") == "1"
    print("Menjalankan server Trading Jurnal di http://127.0.0.1:8000 ...")
    uvicorn.run(
        "server:app",
        host="127.0.0.1",
        port=8000,
        reload=dev_reload,
        timeout_graceful_shutdown=2,
    )
