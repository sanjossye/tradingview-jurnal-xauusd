"""
autotrade.py - Auto Trade Momentum Candle (M5) + Pullback Entry + Posisi Kedua
================================================================================
LOGIKA:
1. Deteksi momentum candle M5 yang baru CLOSE:
   - Range (high-low) >= MIN_RANGE_PIPS (default 80 pips)
   - Body >= 80% dari range (wick total <= 20%)
   - Bullish (close > open)  -> setup BUY
   - Bearish (close < open)  -> setup SELL
2. Tunggu pullback sedikit (BUY: harga turun, SELL: harga naik) dari close candle
   momentum. Setelah pullback tercapai -> OPEN posisi 1 (lot 0.01).
   SL = ujung candle momentum (atau fixed pips), TP = RR x jarak SL (default 1:2).
3. Selama posisi 1 belum kena TP/SL dan harga bergerak lagi melawan arah
   sejauh ADD_PULLBACK_PIPS dari entry 1 -> OPEN posisi 2 dengan
   SL = SL posisi 1 dan TP = TP posisi 1.
4. Setelah semua posisi tertutup, sistem kembali mencari momentum candle baru.

Bisa dihidupkan / dimatikan lewat API:
   POST /api/autotrade/start
   POST /api/autotrade/stop
   GET  /api/autotrade/status
   POST /api/autotrade/config
   POST /api/autotrade/reset
"""
import threading
import time
from datetime import datetime
from typing import Optional

import MetaTrader5 as mt5
from fastapi import APIRouter
from pydantic import BaseModel

router = APIRouter(prefix="/api/autotrade", tags=["autotrade"])

# ==============================================================================
# DAFTAR METODE EA (BISA DIKEMBANGKAN UNTUK METODE 2, 3, DST.)
# ==============================================================================
METHODS_CATALOG = {
    "method_1": {
        "id": "method_1",
        "name": "Metode 1: Momentum Candle M5 (SL 70% Candle & RR 1:1.5)",
        "badge": "AKTIF / READY",
        "available": True,
        "short_summary": (
            "Deteksi Momentum Candle M5 yang baru CLOSE (Range ≥ 65 Pips & Body ≥ 80%). "
            "SL dikunci pada -70% dari pucuk candle (sisa 30% candle). "
            "Jika Candle NAIK → tunggu turun sedikit saja (3 Pips / $0.30) lalu langsung Open BUY (TP RR 1:1.5 dari jarak SL). "
            "Jika turun sedikit lagi (8 Pips dari Entry 1) → Open BUY Posisi 2 dengan SL & TP disamakan dengan Posisi 1."
        ),
        "rules": [
            "1. Syarat Candle Momentum M5 Close: Range ≥ 65 Pips (contoh 65 pips) & Body ≥ 80%.",
            "2. Letak SL Pertama: berada di -70% dari atas/pucuk candle (untuk 65 pips = 45.5 pips dari High, menyisakan 30% / 19.5 pips ke Low).",
            "3. Entry Posisi 1 (Pullback Kecil 3 Pips): Tunggu koreksi/turun sedikit saja (3 Pips / $0.30) agar posisi tidak ketinggalan, lalu Open Posisi 1 dengan TP = 1 : 1.5 dari jarak SL.",
            "4. Entry Posisi 2 (Jarak 8 Pips): Jika harga turun sedikit lagi (8 Pips dari Entry 1, sebelum kena SL), Open Posisi 2 dengan SL & TP SAMA PERSIS dengan Posisi 1."
        ]
    },
    "method_2": {
        "id": "method_2",
        "name": "Metode 2: EMA 20/50/200 Pullback Rejection (Segera Hadir)",
        "badge": "SLOT PENGEMBANGAN",
        "available": True,
        "short_summary": (
            "Slot Metode 2 (Dalam Pengembangan): Entry mengikuti tren EMA 20/50/200 pada M5 saat harga koreksi menyentuh EMA 20 dengan ekor penolakan."
        ),
        "rules": [
            "1. Struktur EMA 20 > EMA 50 > EMA 200 (Uptrend) atau sebaliknya (Downtrend).",
            "2. Tunggu candle M5 koreksi menyentuh area EMA 20 dan menolak (wick ≥ 30%).",
            "3. Catatan: Saat ini masih menggunakan engine dasar Metode 1 & siap Anda kembangkan."
        ]
    },
    "method_3": {
        "id": "method_3",
        "name": "Metode 3: SMC Liquidity Sweep M5 (Segera Hadir)",
        "badge": "SLOT PENGEMBANGAN",
        "available": True,
        "short_summary": (
            "Slot Metode 3 (Dalam Pengembangan): Mendeteksi sapuan likuiditas (Stop-Hunt / Pinbar Fakeout) pada High/Low 1 jam terakhir di M5."
        ),
        "rules": [
            "1. Tunggu harga menembus High/Low 12 candle M5 terakhir namun gagal breakout.",
            "2. Candle close kembali di dalam range dengan ekor panjang (Pinbar).",
            "3. Catatan: Saat ini masih menggunakan engine dasar Metode 1 & siap Anda kembangkan."
        ]
    }
}

# ==============================================================================
# KONFIGURASI (bisa diubah lewat POST /api/autotrade/config)
# ==============================================================================
CONFIG = {
    "method": "method_1",         # Metode EA aktif ("method_1", "method_2", dst.)
    "symbol": "XAUUSDc",
    "lot": 0.01,
    "min_range_pips": 65.0,       # minimal range candle momentum (default 65 pips sesuai standar baru)
    "min_body_ratio": 0.80,       # body minimal 80% dari range candle
    "pullback_pips": 3.0,         # pullback kecil (3 pips / $0.30) dari close candle momentum agar mudah ter-entry
    "add_pullback_pips": 8.0,     # turun/naik sedikit lagi (8 pips / $0.80) dari entry 1 untuk membuka posisi kedua
    "sl_mode": "CANDLE_70",       # "CANDLE_70" = SL di 70% dari atas candle (sisa 30%), "CANDLE" = ujung candle, "FIXED" = pips tetap
    "sl_candle_pct": 0.70,        # 70% dari pucuk candle momentum (contoh 65 pips -> 45.5 pips dari High)
    "sl_fixed_pips": 45.5,        # dipakai jika sl_mode = "FIXED"
    "sl_buffer_pips": 2.0,        # dipakai jika sl_mode = "CANDLE" (ujung candle 100%)
    "rr": 1.5,                    # TP = 1 : 1.5 dari jarak SL (RR 1:1.5)
    "setup_expire_candles": 6,    # setup dibatalkan jika pullback tidak terjadi dalam N candle
    "max_spread_pips": 5.0,       # skip entry jika spread lebih besar dari ini
    "magic": 241403,
    "deviation": 20,
}

STATE = {
    "enabled": False,
    "phase": "IDLE",             # IDLE -> WAIT_PULLBACK -> ACTIVE -> IDLE
    "setup": None,
    "last_candle_time": 0,
    "last_error": "",
    "log": [],
}

LOCK = threading.RLock()
M5_SECONDS = 300


# ==============================================================================
# UTILITAS
# ==============================================================================
def log(msg: str):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    print("[AUTOTRADE]", line)
    STATE["log"].append(line)
    del STATE["log"][:-100]  # simpan 100 log terakhir


def pip_size_of(sym_info) -> float:
    """Konsisten dengan server.py: Gold (2/3 digit) 1 pip = 0.10."""
    return 0.10 if sym_info.digits in (2, 3) else sym_info.point * 10


def ensure_mt5() -> bool:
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
    positions = mt5.positions_get(symbol=symbol)
    if positions is None:
        return []
    return [p for p in positions if p.magic == CONFIG["magic"]]


def send_market_order(direction: str, sl: float, tp: float, comment: str):
    """Kirim market order. Mencoba filling mode FOK -> IOC -> RETURN."""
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
            "comment": comment,
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": filling,
        }
        result = mt5.order_send(request)
        if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
            return result
    return result


# ==============================================================================
# DETEKSI MOMENTUM CANDLE
# ==============================================================================
def detect_momentum(candle, pip: float) -> Optional[str]:
    o, h, l, c = float(candle["open"]), float(candle["high"]), float(candle["low"]), float(candle["close"])
    rng = h - l
    if rng <= 0:
        return None
    if rng < CONFIG["min_range_pips"] * pip:
        return None

    body = abs(c - o)
    if body / rng < CONFIG["min_body_ratio"]:
        return None

    if c > o:
        return "BUY"    # bullish: body 80%, wick atas <= 20%
    if c < o:
        return "SELL"   # bearish: body 80%, wick bawah <= 20%
    return None


# ==============================================================================
# STATE MACHINE
# ==============================================================================
def phase_idle(sym_info, tick, pip):
    # Ambil candle M5 terakhir yang sudah CLOSE (posisi 1, bukan candle berjalan)
    rates = mt5.copy_rates_from_pos(CONFIG["symbol"], mt5.TIMEFRAME_M5, 1, 1)
    if rates is None or len(rates) == 0:
        return
    candle = rates[0]
    ctime = int(candle["time"])
    if ctime == STATE["last_candle_time"]:
        return
    STATE["last_candle_time"] = ctime

    # Abaikan candle yang sudah terlalu lama
    if tick.time - ctime > (CONFIG["setup_expire_candles"] + 1) * M5_SECONDS:
        return

    direction = detect_momentum(candle, pip)
    if direction is None:
        return

    c_close, c_high, c_low = float(candle["close"]), float(candle["high"]), float(candle["low"])
    c_rng = c_high - c_low
    buf = CONFIG["sl_buffer_pips"] * pip
    pb = CONFIG["pullback_pips"] * pip
    sl_pct = float(CONFIG.get("sl_candle_pct", 0.70))

    if direction == "BUY":
        trigger = c_close - pb          # tunggu turun sedikit
        # Jika sl_mode == CANDLE_70: SL berada di -70% dari High candle (sisa 30% di atas Low)
        if CONFIG["sl_mode"] == "CANDLE_70":
            candle_sl = c_high - (sl_pct * c_rng)
        else:
            candle_sl = c_low - buf
    else:
        trigger = c_close + pb          # tunggu naik sedikit
        # Jika sl_mode == CANDLE_70: SL berada di +70% dari Low candle (sisa 30% di bawah High)
        if CONFIG["sl_mode"] == "CANDLE_70":
            candle_sl = c_low + (sl_pct * c_rng)
        else:
            candle_sl = c_high + buf

    # Pastikan trigger entry 1 tidak melampaui letak SL
    if direction == "BUY" and trigger <= candle_sl:
        trigger = c_close - (0.20 * c_rng)
    elif direction == "SELL" and trigger >= candle_sl:
        trigger = c_close + (0.20 * c_rng)

    STATE["setup"] = {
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
        f"Momentum {direction} ({STATE['setup']['candle_range_pips']}p) terdeteksi. "
        f"Menunggu pullback ke {STATE['setup']['trigger']} | SL 70%: {STATE['setup']['candle_sl']}"
    )


def phase_wait_pullback(sym_info, tick, pip):
    s = STATE["setup"]
    direction = s["direction"]

    # Setup kedaluwarsa
    if tick.time - s["candle_time"] > (CONFIG["setup_expire_candles"] + 1) * M5_SECONDS:
        log("Setup kedaluwarsa (pullback tidak terjadi). Kembali mencari momentum.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    # Setup invalid jika harga sudah menembus ujung candle momentum
    if direction == "BUY" and tick.bid <= s["candle_sl"]:
        log("Setup BUY batal: harga menembus low candle momentum.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return
    if direction == "SELL" and tick.ask >= s["candle_sl"]:
        log("Setup SELL batal: harga menembus high candle momentum.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    # Cek pullback tercapai
    hit = (direction == "BUY" and tick.ask <= s["trigger"]) or \
          (direction == "SELL" and tick.bid >= s["trigger"])
    if not hit:
        return

    # Filter spread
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
        log("Setup batal: jarak SL terlalu kecil.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    tp = entry + risk * CONFIG["rr"] if direction == "BUY" else entry - risk * CONFIG["rr"]

    result = send_market_order(direction, sl, tp, "MOM_POS1")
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

    # Semua posisi sudah tertutup (TP / SL) -> selesai
    if not positions:
        log("Semua posisi tertutup. Kembali mencari momentum candle baru.")
        STATE["setup"], STATE["phase"] = None, "IDLE"
        return

    if s["second_opened"] or s["second_attempts"] >= 3:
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
    # Posisi 2: SL = SL posisi 1, TP = TP posisi 1
    result = send_market_order(direction, s["sl"], s["tp"], "MOM_POS2")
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
        except Exception as e:  # jangan sampai thread mati
            STATE["last_error"] = f"Engine error: {e}"
            print("[AUTOTRADE] ERROR:", e)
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
    """Matikan auto trade. Setup yang belum entry dibatalkan.
    Posisi yang sudah terbuka tetap berjalan dengan SL/TP-nya di MT5."""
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
        log("State di-reset")
        return snapshot()


@router.post("/config")
def update_config(req: ConfigUpdate):
    with LOCK:
        for key, value in req.dict(exclude_none=True).items():
            if key == "sl_mode" and value not in ("CANDLE_70", "CANDLE", "FIXED"):
                continue
            if key == "method" and value not in METHODS_CATALOG:
                continue
            CONFIG[key] = value
        log(f"Config diperbarui: {req.dict(exclude_none=True)}")
        return snapshot()
