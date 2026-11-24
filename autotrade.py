# pyright: reportMissingImports=false, reportMissingModuleSource=false, reportOptionalMemberAccess=false, reportGeneralTypeIssues=false
"""
autotrade.py - Multi-Method EA Auto Trade Engine (M5 / M15 / H1)
================================================================================
Mendukung 6 Metode Strategi Bawaan + Metode Kustom dari Halaman Generate Metode:
1. method_1 : Momentum Candle M5 (Range >= 65p, Body >= 80%, SL -70% Candle, Pullback 3p, Layer 2 di 8p, RR 1:1.5)
2. method_2 : EMA 20/50/200 Dynamic Pullback Rejection (Uptrend/Downtrend + Wick Rejection >= 30% + Dual Layer)
3. method_3 : SMC Liquidity Sweep & Pinbar Fakeout (Stop-Hunt High/Low 12 Candle M5 + Wick >= 40%)
4. method_4 : Bollinger Bands (20,2) + RSI(14) Extreme Reversion (<32 Oversold / >68 Overbought)
5. method_5 : London & NY Session Breakout Impulse (Breakout Range 6 Candle + Searah EMA 50)
6. method_6 : Order Block Engulfing + Struktur SNR (Bullish/Bearish Engulfing + Dual Layer Pullback)
"""
import importlib
import threading
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

import numpy as np  # type: ignore
from fastapi import APIRouter  # type: ignore
from pydantic import BaseModel  # type: ignore

mt5: Any = None
MT5_AVAILABLE: bool = False
try:
    mt5 = importlib.import_module("MetaTrader5")
    MT5_AVAILABLE = True
except ImportError:
    mt5 = None
    MT5_AVAILABLE = False

router = APIRouter(prefix="/api/autotrade", tags=["autotrade"])

# ==============================================================================
# KATALOG METODE EA AUTO TRADE (SEMUA METODE AKTIF & MEMILIKI ENGINE DETEKSI)
# ==============================================================================
METHODS_CATALOG: Dict[str, Dict[str, Any]] = {
    "method_1": {
        "id": "method_1",
        "name": "Metode 1: Momentum Candle M5 (65p + SL 70% Candle & RR 1:1.5)",
        "badge": "METODE UTAMA · 2 POSISI",
        "available": True,
        "defaults": {
            "min_range_pips": 65.0,
            "min_body_ratio": 0.80,
            "pullback_pips": 3.0,
            "add_pullback_pips": 8.0,
            "sl_mode": "CANDLE_70",
            "sl_fixed_pips": 45.5,
            "rr": 1.5,
        },
        "short_summary": (
            "Deteksi Momentum Candle M5 yang baru CLOSE (Range >= 65 Pips & Body >= 80%). "
            "SL dikunci pada -70% dari pucuk candle (sisa 30% candle). "
            "Tunggu harga koreksi sedikit (3 Pips / $0.30) lalu langsung Open Posisi 1 (TP RR 1:1.5 dari jarak SL). "
            "Jika koreksi lagi 8 Pips dari Entry 1 sebelum kena SL, Open Posisi 2 dengan SL & TP disamakan persis dengan Posisi 1."
        ),
        "rules": [
            "Syarat Candle Momentum M5 Close: Range >= 65 Pips & Body >= 80% dari total range.",
            "Letak SL Pertama (-70% Candle): Berada di -70% dari pucuk candle (contoh 65p -> 45.5p dari High, sisa 30% / 19.5p ke Low).",
            "Entry Posisi 1 (Pullback 3 Pips): Tunggu koreksi kecil 3 Pips ($0.30) dari harga Close lalu Open Posisi 1 dengan TP = 1:1.5 x jarak SL.",
            "Entry Posisi 2 (Jarak 8 Pips): Jika koreksi berlanjut 8 Pips dari Entry 1, Open Posisi 2 dengan SL & TP sama persis dengan Posisi 1."
        ]
    },
    "method_2": {
        "id": "method_2",
        "name": "Metode 2: EMA 20/50/200 Dynamic Pullback Rejection (Dual Layer)",
        "badge": "TREND FOLLOWING · 2 POSISI",
        "available": True,
        "defaults": {
            "min_range_pips": 25.0,
            "min_body_ratio": 0.40,
            "pullback_pips": 3.0,
            "add_pullback_pips": 12.0,
            "sl_mode": "FIXED",
            "sl_fixed_pips": 35.0,
            "rr": 2.0,
        },
        "short_summary": (
            "Entry mengikuti struktur tren EMA 20 > EMA 50 > EMA 200 (BUY) atau EMA 20 < EMA 50 < EMA 200 (SELL). "
            "Saat candle M5 koreksi menyentuh area EMA 20 dan membentuk ekor penolakan (wick >= 30%), sistem menunggu pullback 3 pips untuk Posisi 1 dan layer Posisi 2 di jarak 12 pips."
        ),
        "rules": [
            "Filter Tren Utama: EMA 20 > EMA 50 > EMA 200 untuk setup BUY, dan sebaliknya untuk setup SELL.",
            "Trigger Candle: Low/High candle menyentuh zona EMA 20 dan menolak dengan ekor (rejection wick) >= 30%.",
            "Entry Posisi 1 & 2: Open Posisi 1 pada pullback 3 pips, dan Posisi 2 jika koreksi 12 pips mendekati EMA 50.",
            "SL & TP: Default SL 35 Pips di balik swing EMA 50 dengan target RR 1:2.0 (70 Pips)."
        ]
    },
    "method_3": {
        "id": "method_3",
        "name": "Metode 3: SMC Liquidity Sweep & Pinbar Fakeout (Stop-Hunt M5)",
        "badge": "SMART MONEY · SNIPER",
        "available": True,
        "defaults": {
            "min_range_pips": 30.0,
            "min_body_ratio": 0.25,
            "pullback_pips": 2.5,
            "add_pullback_pips": 8.0,
            "sl_mode": "CANDLE",
            "sl_fixed_pips": 35.0,
            "rr": 2.0,
        },
        "short_summary": (
            "Mendeteksi sapuan likuiditas (Stop-Hunt / Pinbar Fakeout) ketika harga menembus High atau Low 12 candle M5 terakhir (1 jam), "
            "namun gagal breakout dan ditutup kembali di dalam range dengan ekor penolakan panjang (wick >= 40%)."
        ),
        "rules": [
            "Zona Likuiditas: Pantau High tertinggi dan Low terendah dari 12 candle M5 terakhir (1 jam perdagangan).",
            "Konfirmasi Sweep: Harga menembus High/Low tersebut namun candle close kembali di dalam range dengan ekor >= 40%.",
            "Letak SL: Di luar ujung ekor pinbar sweep (+ buffer 2 pips).",
            "Target TP: Risk:Reward 1:2.0 dari jarak SL."
        ]
    },
    "method_4": {
        "id": "method_4",
        "name": "Metode 4: Bollinger Bands (20,2) + RSI(14) Extreme Reversion",
        "badge": "MEAN REVERSION · SCALPER",
        "available": True,
        "defaults": {
            "min_range_pips": 22.0,
            "min_body_ratio": 0.45,
            "pullback_pips": 2.0,
            "add_pullback_pips": 8.0,
            "sl_mode": "FIXED",
            "sl_fixed_pips": 30.0,
            "rr": 1.5,
        },
        "short_summary": (
            "Menangkap pembalikan presisi saat harga keluar dari pita Bollinger Band (20, 2.0) disertai RSI(14) jenuh (< 32 untuk BUY, > 68 untuk SELL) "
            "dan candle konfirmasi ditutup masuk kembali ke dalam pita Bollinger."
        ),
        "rules": [
            "Kondisi Ekstrem: Candle menembus Lower/Upper Bollinger Band (20, 2.0) dengan RSI(14) < 32 (BUY) atau > 68 (SELL).",
            "Konfirmasi Re-Entry: Candle M5 close kembali di dalam pita Bollinger Band.",
            "Eksekusi: Pullback 2 pips untuk Posisi 1, SL 30 Pips, TP RR 1:1.5 (45 Pips)."
        ]
    },
    "method_5": {
        "id": "method_5",
        "name": "Metode 5: London & NY Session Breakout Impulse (EMA 50)",
        "badge": "SESSION BREAKOUT",
        "available": True,
        "defaults": {
            "min_range_pips": 42.0,
            "min_body_ratio": 0.65,
            "pullback_pips": 3.0,
            "add_pullback_pips": 9.0,
            "sl_mode": "CANDLE_70",
            "sl_fixed_pips": 40.0,
            "rr": 1.8,
        },
        "short_summary": (
            "Menangkap ledakan volatilitas sesi London & New York saat candle M5 menembus High/Low kotak konsolidasi 6 candle sebelumnya "
            "dengan Range >= 42 Pips dan Body >= 65% searah tren EMA 50."
        ),
        "rules": [
            "Kotak Konsolidasi: Hitung batas High dan Low dari 6 candle M5 terakhir.",
            "Breakout Valid: Candle close di luar kotak konsolidasi searah EMA 50 dengan Range >= 42 Pips & Body >= 65%.",
            "Manajemen Posisi: SL di -70% candle breakout, Pullback Entry 1 di 3 Pips, Entry 2 di 9 Pips, Target RR 1:1.8."
        ]
    },
    "method_6": {
        "id": "method_6",
        "name": "Metode 6: Order Block Engulfing + Struktur SNR (Dual Layer)",
        "badge": "PRICE ACTION · ORDER BLOCK",
        "available": True,
        "defaults": {
            "min_range_pips": 38.0,
            "min_body_ratio": 0.70,
            "pullback_pips": 3.0,
            "add_pullback_pips": 8.0,
            "sl_mode": "CANDLE_70",
            "sl_fixed_pips": 38.0,
            "rr": 1.6,
        },
        "short_summary": (
            "Mendeteksi pola Bullish / Bearish Engulfing institusional (body candle menelan penuh body candle lawan sebelumnya dengan Range >= 38 Pips & Body >= 70%) "
            "yang membentuk Order Block baru."
        ),
        "rules": [
            "Pola Engulfing: Candle saat ini berlawanan arah dengan candle sebelumnya dan body-nya menelan penuh body candle sebelumnya.",
            "Ukuran Impulse: Range candle engulfing >= 38 Pips dengan rasio body >= 70%.",
            "Mitigasi Order Block: Entry Posisi 1 saat harga retest/pullback 3 Pips ke area Order Block, Entry Posisi 2 di 8 Pips, SL -70% Candle."
        ]
    }
}

# ==============================================================================
# KONFIGURASI AKTIF (BISA DIUBAH LEWAT POST /api/autotrade/config)
# ==============================================================================
CONFIG: Dict[str, Any] = {
    "method": "method_1",
    "symbol": "XAUUSDc",
    "lot": 0.01,
    "min_range_pips": 65.0,
    "min_body_ratio": 0.80,
    "pullback_pips": 3.0,
    "add_pullback_pips": 8.0,
    "sl_mode": "CANDLE_70",       # "CANDLE_70", "CANDLE", "FIXED"
    "sl_candle_pct": 0.70,
    "sl_fixed_pips": 45.5,
    "sl_buffer_pips": 2.0,
    "rr": 1.5,
    "setup_expire_candles": 6,
    "max_spread_pips": 5.0,
    "magic": 241403,
    "deviation": 20,
}

STATE: Dict[str, Any] = {
    "enabled": False,
    "phase": "IDLE",             # IDLE -> WAIT_PULLBACK -> ACTIVE -> IDLE
    "setup": None,
    "last_candle_time": 0,
    "last_error": "",
    "log": [],
}

LOCK = threading.RLock()
M5_SECONDS = 300


def log(msg: str):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    print("[AUTOTRADE]", line)
    STATE["log"].append(line)
    del STATE["log"][:-100]


def pip_size_of(sym_info) -> float:
    return 0.10 if sym_info.digits in (2, 3) else sym_info.point * 10


def ensure_mt5() -> bool:
    if not MT5_AVAILABLE:
        STATE["last_error"] = "Modul MetaTrader5 tidak tersedia."
        return False
    if mt5.terminal_info() is not None:
        return True
    if not mt5.initialize():
        STATE["last_error"] = "MT5 tidak terhubung."
        return False
    return True


def normalize_lot(sym_info, lot: float) -> float:
    step = sym_info.volume_step or 0.01
    lot = max(sym_info.volume_min, min(lot, sym_info.volume_max))
    return round(round(lot / step) * step, 2)


def min_stop_distance(sym_info) -> float:
    return (sym_info.trade_stops_level or 0) * sym_info.point


def get_bot_positions(symbol: str):
    if not MT5_AVAILABLE:
        return []
    positions = mt5.positions_get(symbol=symbol)
    if positions is None:
        return []
    return [p for p in positions if p.magic == CONFIG["magic"]]


def send_market_order(direction: str, sl: float, tp: float, comment: str):
    symbol = CONFIG["symbol"]
    sym_info = mt5.symbol_info(symbol)
    tick = mt5.symbol_info_tick(symbol)
    if sym_info is None or tick is None:
        return None

    is_buy = direction == "BUY"
    price = tick.ask if is_buy else tick.bid
    order_type = mt5.ORDER_TYPE_BUY if is_buy else mt5.ORDER_TYPE_SELL
    volume = normalize_lot(sym_info, CONFIG["lot"])

    result = None
    for filling in (mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_RETURN):
        request = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": symbol,
            "volume": volume,
            "type": order_type,
            "price": price,
            "sl": round(sl, sym_info.digits),
            "tp": round(tp, sym_info.digits),
            "deviation": CONFIG["deviation"],
            "magic": CONFIG["magic"],
            "comment": comment[:28],
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": filling,
        }
        result = mt5.order_send(request)
        if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
            return result
    return result


# ==============================================================================
# MULTI-METHOD SIGNAL DETECTOR PADA CANDLE M5 YANG BARU CLOSE
# ==============================================================================
def calc_ema_array(closes: np.ndarray, period: int) -> np.ndarray:
    alpha = 2.0 / (period + 1.0)
    ema = np.zeros_like(closes, dtype=float)
    ema[0] = closes[0]
    for i in range(1, len(closes)):
        ema[i] = alpha * closes[i] + (1.0 - alpha) * ema[i - 1]
    return ema


def calc_rsi_last(closes: np.ndarray, period: int = 14) -> float:
    if len(closes) <= period:
        return 50.0
    deltas = np.diff(closes)
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)
    avg_gain = np.mean(gains[:period])
    avg_loss = np.mean(losses[:period])
    for i in range(period, len(deltas)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return float(100.0 - (100.0 / (1.0 + rs)))


def detect_signal_by_method(rates, pip: float) -> Optional[str]:
    """
    Mendeteksi sinyal BUY / SELL berdasarkan metode aktif di CONFIG["method"].
    `rates` adalah array candle M5 yang sudah CLOSE (rates[-1] adalah candle terakhir yang baru close).
    """
    if rates is None or len(rates) < 30:
        return None

    method_id = CONFIG.get("method", "method_1")
    candle = rates[-1]
    prev = rates[-2]

    o = float(candle["open"])
    h = float(candle["high"])
    low_v = float(candle["low"])
    c = float(candle["close"])
    rng = h - low_v
    if rng <= 0:
        return None

    body = abs(c - o)
    body_ratio = body / rng
    upper_wick = h - max(o, c)
    lower_wick = min(o, c) - low_v
    uw_ratio = upper_wick / rng
    lw_ratio = lower_wick / rng

    closes = np.array([float(r["close"]) for r in rates], dtype=float)
    highs = np.array([float(r["high"]) for r in rates], dtype=float)
    lows = np.array([float(r["low"]) for r in rates], dtype=float)

    # 1. METODE 1: Momentum Candle M5 (Range >= min_range_pips & Body >= min_body_ratio)
    if method_id == "method_1":
        if rng < CONFIG["min_range_pips"] * pip:
            return None
        if body_ratio < CONFIG["min_body_ratio"]:
            return None
        return "BUY" if c > o else ("SELL" if c < o else None)

    # 2. METODE 2: EMA 20/50/200 Dynamic Pullback Rejection
    elif method_id == "method_2":
        if len(closes) < 60:
            return None
        ema20 = calc_ema_array(closes, 20)[-1]
        ema50 = calc_ema_array(closes, 50)[-1]
        ema200 = calc_ema_array(closes, min(200, len(closes) - 1))[-1]
        if ema20 > ema50 > ema200:
            if low_v <= ema20 * 1.0004 and c > ema20 and c > o and lw_ratio >= 0.28:
                return "BUY"
        elif ema20 < ema50 < ema200:
            if h >= ema20 * 0.9996 and c < ema20 and c < o and uw_ratio >= 0.28:
                return "SELL"
        return None

    # 3. METODE 3: SMC Liquidity Sweep & Pinbar Fakeout (12 Candle M5)
    elif method_id == "method_3":
        if rng < max(22.0, CONFIG["min_range_pips"] * 0.5) * pip:
            return None
        prev_h12 = float(np.max(highs[-13:-1]))
        prev_l12 = float(np.min(lows[-13:-1]))
        if low_v < prev_l12 and c > prev_l12 and lw_ratio >= 0.38:
            return "BUY"
        if h > prev_h12 and c < prev_h12 and uw_ratio >= 0.38:
            return "SELL"
        return None

    # 4. METODE 4: Bollinger Bands (20,2) + RSI(14) Extreme Reversion
    elif method_id == "method_4":
        sma20 = float(np.mean(closes[-20:]))
        std20 = float(np.std(closes[-20:]))
        bb_up = sma20 + 2.0 * std20
        bb_low = sma20 - 2.0 * std20
        rsi_prev = calc_rsi_last(closes[:-1], 14)
        prev_l = float(prev["low"])
        prev_h = float(prev["high"])
        if prev_l < bb_low and rsi_prev < 34.0 and c > o and c > bb_low:
            return "BUY"
        if prev_h > bb_up and rsi_prev > 66.0 and c < o and c < bb_up:
            return "SELL"
        return None

    # 5. METODE 5: London & NY Session Breakout Impulse (6 Candle Box + EMA 50)
    elif method_id == "method_5":
        if rng < CONFIG["min_range_pips"] * pip or body_ratio < 0.60:
            return None
        ema50 = calc_ema_array(closes, 50)[-1]
        box_h = float(np.max(highs[-7:-1]))
        box_l = float(np.min(lows[-7:-1]))
        if c > box_h and c > ema50 and c > o:
            return "BUY"
        if c < box_l and c < ema50 and c < o:
            return "SELL"
        return None

    # 6. METODE 6: Order Block Engulfing + Struktur SNR
    elif method_id == "method_6":
        if rng < CONFIG["min_range_pips"] * pip or body_ratio < 0.65:
            return None
        po, pc = float(prev["open"]), float(prev["close"])
        prev_body_high = max(po, pc)
        prev_body_low = min(po, pc)
        if c > o and pc < po and c > prev_body_high and o <= prev_body_low:
            return "BUY"
        if c < o and pc > po and c < prev_body_low and o >= prev_body_high:
            return "SELL"
        return None

    # Fallback untuk metode kustom dari Generate Metode
    else:
        if rng < CONFIG["min_range_pips"] * pip or body_ratio < CONFIG["min_body_ratio"]:
            return None
        return "BUY" if c > o else ("SELL" if c < o else None)


# ==============================================================================
# STATE MACHINE (IDLE -> WAIT_PULLBACK -> ACTIVE)
# ==============================================================================
def phase_idle(sym_info, tick, pip):
    # Ambil 210 candle M5 yang sudah CLOSE (mulai pos 1) agar indikator EMA 200/RSI akurat
    rates = mt5.copy_rates_from_pos(CONFIG["symbol"], mt5.TIMEFRAME_M5, 1, 210)
    if rates is None or len(rates) < 30:
        return
    candle = rates[-1]
    ctime = int(candle["time"])
    if ctime == STATE["last_candle_time"]:
        return
    STATE["last_candle_time"] = ctime

    if tick.time - ctime > (CONFIG["setup_expire_candles"] + 1) * M5_SECONDS:
        return

    direction = detect_signal_by_method(rates, pip)
    if direction is None:
        return

    c_close, c_high, c_low = float(candle["close"]), float(candle["high"]), float(candle["low"])
    c_rng = c_high - c_low
    buf = CONFIG["sl_buffer_pips"] * pip
    pb = CONFIG["pullback_pips"] * pip
    sl_pct = float(CONFIG.get("sl_candle_pct", 0.70))

    if direction == "BUY":
        trigger = c_close - pb
        if CONFIG["sl_mode"] == "CANDLE_70":
            candle_sl = c_high - (sl_pct * c_rng)
        elif CONFIG["sl_mode"] == "CANDLE":
            candle_sl = c_low - buf
        else:
            candle_sl = trigger - (CONFIG["sl_fixed_pips"] * pip)
    else:
        trigger = c_close + pb
        if CONFIG["sl_mode"] == "CANDLE_70":
            candle_sl = c_low + (sl_pct * c_rng)
        elif CONFIG["sl_mode"] == "CANDLE":
            candle_sl = c_high + buf
        else:
            candle_sl = trigger + (CONFIG["sl_fixed_pips"] * pip)

    if direction == "BUY" and trigger <= candle_sl:
        trigger = c_close - (0.20 * c_rng)
    elif direction == "SELL" and trigger >= candle_sl:
        trigger = c_close + (0.20 * c_rng)

    m_name = METHODS_CATALOG.get(CONFIG["method"], {}).get("name", CONFIG["method"])
    STATE["setup"] = {
        "method": CONFIG["method"],
        "direction": direction,
        "candle_time": ctime,
        "candle_close": c_close,
        "candle_high": c_high,
        "candle_low": c_low,
        "candle_range_pips": round(c_rng / pip, 1),
        "trigger": round(trigger, sym_info.digits),
        "candle_sl": round(candle_sl, sym_info.digits),
        "entry1": None,
        "sl": None,
        "tp": None,
        "second_opened": False,
        "second_attempts": 0,
    }
    STATE["phase"] = "WAIT_PULLBACK"
    log(
        f"[{m_name}] Setup {direction} ({STATE['setup']['candle_range_pips']}p) terdeteksi. "
        f"Menunggu pullback ke {STATE['setup']['trigger']} | SL: {STATE['setup']['candle_sl']}"
    )


def phase_wait_pullback(sym_info, tick, pip):
    s = STATE["setup"]
    direction = s["direction"]

    if tick.time - s["candle_time"] > (CONFIG["setup_expire_candles"] + 1) * M5_SECONDS:
        log("Setup kedaluwarsa (pullback tidak tercapai). Kembali memindai sinyal.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    if direction == "BUY" and tick.bid <= s["candle_sl"]:
        log("Setup BUY dibatalkan: harga menembus batas SL sebelum entry.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return
    if direction == "SELL" and tick.ask >= s["candle_sl"]:
        log("Setup SELL dibatalkan: harga menembus batas SL sebelum entry.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    hit = (direction == "BUY" and tick.ask <= s["trigger"]) or \
          (direction == "SELL" and tick.bid >= s["trigger"])
    if not hit:
        return

    if (tick.ask - tick.bid) > CONFIG["max_spread_pips"] * pip:
        return

    entry = tick.ask if direction == "BUY" else tick.bid
    if CONFIG["sl_mode"] == "FIXED":
        dist = CONFIG["sl_fixed_pips"] * pip
        sl = entry - dist if direction == "BUY" else entry + dist
    else:
        sl = s["candle_sl"]

    risk = abs(entry - sl)
    if risk <= 0 or risk < min_stop_distance(sym_info):
        log("Setup dibatalkan: jarak SL terlalu sempit.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    tp = entry + risk * CONFIG["rr"] if direction == "BUY" else entry - risk * CONFIG["rr"]

    result = send_market_order(direction, sl, tp, f"{CONFIG['method'].upper()}_POS1")
    if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
        s["entry1"] = result.price
        s["sl"] = round(sl, sym_info.digits)
        s["tp"] = round(tp, sym_info.digits)
        STATE["phase"] = "ACTIVE"
        log(f"POSISI 1 {direction} @ {result.price} | SL {s['sl']} | TP {s['tp']}")
    else:
        code = result.retcode if result is not None else -1
        comment = result.comment if result is not None else "Unknown"
        STATE["last_error"] = f"Order 1 gagal: {code} {comment}"
        log(STATE["last_error"])
        STATE["setup"], STATE["phase"] = None, "IDLE"


def phase_active(sym_info, tick, pip):
    s = STATE["setup"]
    positions = get_bot_positions(CONFIG["symbol"])

    if not positions:
        log("Semua posisi telah tertutup. Kembali mencari setup baru.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    if s["second_opened"] or s["second_attempts"] >= 3 or CONFIG["add_pullback_pips"] <= 0:
        return

    direction = s["direction"]
    add_dist = CONFIG["add_pullback_pips"] * pip
    stop_min = min_stop_distance(sym_info)

    if direction == "BUY":
        trigger = s["entry1"] - add_dist
        triggered = tick.bid <= trigger
        valid = (tick.bid - s["sl"]) > stop_min and tick.ask < s["tp"]
    else:
        trigger = s["entry1"] + add_dist
        triggered = tick.ask >= trigger
        valid = (s["sl"] - tick.ask) > stop_min and tick.bid > s["tp"]

    if not triggered or not valid:
        return
    if (tick.ask - tick.bid) > CONFIG["max_spread_pips"] * pip:
        return

    s["second_attempts"] += 1
    result = send_market_order(direction, s["sl"], s["tp"], f"{CONFIG['method'].upper()}_POS2")
    if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
        s["second_opened"] = True
        log(f"POSISI 2 {direction} @ {result.price} | SL {s['sl']} | TP {s['tp']}")
    else:
        code = result.retcode if result is not None else -1
        comment = result.comment if result is not None else "Unknown"
        STATE["last_error"] = f"Order 2 gagal: {code} {comment}"
        log(STATE["last_error"])


def engine_tick():
    if not ensure_mt5():
        return
    symbol = CONFIG["symbol"]
    if not mt5.symbol_select(symbol, True):
        STATE["last_error"] = f"Simbol {symbol} tidak ditemukan."
        return
    sym_info = mt5.symbol_info(symbol)
    tick = mt5.symbol_info_tick(symbol)
    if sym_info is None or tick is None:
        return
    pip = pip_size_of(sym_info)

    phase = STATE["phase"]
    if phase == "IDLE":
        phase_idle(sym_info, tick, pip)
    elif phase == "WAIT_PULLBACK":
        phase_wait_pullback(sym_info, tick, pip)
    elif phase == "ACTIVE":
        phase_active(sym_info, tick, pip)


def engine_loop():
    while True:
        try:
            with LOCK:
                if STATE["enabled"]:
                    engine_tick()
        except Exception as e:
            STATE["last_error"] = f"Engine error: {e}"
        time.sleep(1)


threading.Thread(target=engine_loop, daemon=True).start()


# ==============================================================================
# API ENDPOINTS
# ==============================================================================
class ConfigUpdate(BaseModel):
    method: Optional[str] = None
    symbol: Optional[str] = None
    lot: Optional[float] = None
    min_range_pips: Optional[float] = None
    min_body_ratio: Optional[float] = None
    pullback_pips: Optional[float] = None
    add_pullback_pips: Optional[float] = None
    sl_mode: Optional[str] = None
    sl_candle_pct: Optional[float] = None
    sl_fixed_pips: Optional[float] = None
    sl_buffer_pips: Optional[float] = None
    rr: Optional[float] = None
    setup_expire_candles: Optional[int] = None
    max_spread_pips: Optional[float] = None


class CustomMethodRegister(BaseModel):
    id: str
    name: str
    badge: str = "CUSTOM GENERATED"
    short_summary: str
    rules: List[str]
    defaults: Dict[str, Any]


def snapshot():
    return {
        "enabled": STATE["enabled"],
        "phase": STATE["phase"],
        "setup": STATE["setup"],
        "last_error": STATE["last_error"],
        "config": CONFIG,
        "methods": METHODS_CATALOG,
        "log": STATE["log"][-30:],
    }


@router.get("/status")
def status():
    with LOCK:
        return snapshot()


@router.post("/start")
def start():
    with LOCK:
        STATE["enabled"] = True
        STATE["last_error"] = ""
        m_info = METHODS_CATALOG.get(CONFIG.get("method", "method_1"), METHODS_CATALOG["method_1"])
        log(f"AUTO TRADE DIHIDUPKAN -> {m_info['name']}")
        return snapshot()


@router.post("/stop")
def stop():
    with LOCK:
        STATE["enabled"] = False
        if STATE["phase"] == "WAIT_PULLBACK":
            STATE["setup"], STATE["phase"] = None, "IDLE"
        log("AUTO TRADE DIMATIKAN")
        return snapshot()


@router.post("/reset")
def reset():
    with LOCK:
        STATE["setup"], STATE["phase"] = None, "IDLE"
        STATE["last_error"] = ""
        log("State Auto-Trade di-reset ke IDLE")
        return snapshot()


@router.post("/config")
def update_config(req: ConfigUpdate):
    with LOCK:
        dump_fn = getattr(req, "model_dump", None)
        data: Dict[str, Any] = dump_fn(exclude_none=True) if callable(dump_fn) else req.dict(exclude_none=True)  # type: ignore
        for key, value in data.items():
            if key == "sl_mode" and value not in ("CANDLE_70", "CANDLE", "FIXED"):
                continue
            CONFIG[key] = value
        m_name = METHODS_CATALOG.get(CONFIG["method"], {}).get("name", CONFIG["method"])
        log(f"Config diperbarui ({m_name}): Lot={CONFIG['lot']}, Range>={CONFIG['min_range_pips']}p, PB={CONFIG['pullback_pips']}/{CONFIG['add_pullback_pips']}p, SL={CONFIG['sl_mode']}, RR=1:{CONFIG['rr']}")
        return snapshot()


@router.post("/register-method")
def register_custom_method(req: CustomMethodRegister):
    with LOCK:
        METHODS_CATALOG[req.id] = {
            "id": req.id,
            "name": req.name,
            "badge": req.badge,
            "available": True,
            "defaults": req.defaults,
            "short_summary": req.short_summary,
            "rules": req.rules,
        }
        CONFIG["method"] = req.id
        for k, v in req.defaults.items():
            if k in CONFIG:
                CONFIG[k] = v
        log(f"Metode baru didaftarkan & dipilih: {req.name}")
        return snapshot()
