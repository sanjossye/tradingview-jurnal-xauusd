# pyright: reportMissingImports=false, reportMissingModuleSource=false, reportOptionalMemberAccess=false, reportGeneralTypeIssues=false
"""
ai_analyzer.py - AI Quant Market Analyzer & Backtester (1 Bulan Timeframe M5)
================================================================================
Mengambil data historis M5 selama 30 hari (~8.640 candle) dari MT5 (atau simulator),
melakukan backtest multi-metode dan multi-parameter secara komprehensif, lalu
menyusun resume strategi entry terbaik yang memiliki Winrate & Expectancy tertinggi.
"""
import importlib
from datetime import datetime
from typing import Any, Dict, List, Tuple

import numpy as np  # type: ignore
import pandas as pd  # type: ignore
from fastapi import APIRouter, Query  # type: ignore

mt5: Any = None
MT5_AVAILABLE: bool = False
try:
    mt5 = importlib.import_module("MetaTrader5")
    MT5_AVAILABLE = True
except ImportError:
    mt5 = None
    MT5_AVAILABLE = False

router = APIRouter(prefix="/api/ai-lab", tags=["ai-lab"])

# Cache hasil analisis terakhir agar cepat diakses kembali
LAST_ANALYSIS_CACHE: Dict[str, Any] = {}


def _resolve_mt5_symbol(symbol: str) -> str:
    """Resolve broker XAUUSD/GOLD suffix automatically when MT5 is connected."""
    candidates = [symbol, "XAUUSDc", "XAUUSD", "XAUUSDm", "XAUUSD.a", "XAUUSD.raw", "GOLD"]
    seen = set()
    for sym in candidates:
        if not sym or sym in seen:
            continue
        seen.add(sym)
        if mt5.symbol_select(sym, True) and mt5.symbol_info(sym) is not None:
            return sym
    return symbol


def get_pip_size(symbol: str) -> float:
    """Standar XAUUSD/XAUUSDc: 1 pip = $0.10."""
    if MT5_AVAILABLE and (mt5.terminal_info() is not None or mt5.initialize()):
        active_sym = _resolve_mt5_symbol(symbol)
        info = mt5.symbol_info(active_sym)
        if info is not None:
            return 0.10 if info.digits in (2, 3) else info.point * 10
    return 0.10


def fetch_m5_data_1month(symbol: str = "XAUUSDc", days: int = 30) -> Tuple[Any, str]:
    """
    Mengambil data M5 selama `days` hari terakhir dari MT5.
    1 hari perdagangan = 288 candle M5. 30 hari = ~8640 candle M5.
    Jika MT5 tidak aktif, menghasilkan data simulasi realistis XAUUSDc M5.
    """
    bars_needed = min(days * 288, 12000)
    source = "MT5_LIVE"

    rates = None
    if MT5_AVAILABLE and (mt5.terminal_info() is not None or mt5.initialize()):
        active_sym = _resolve_mt5_symbol(symbol)
        mt5.symbol_select(active_sym, True)
        rates = mt5.copy_rates_from_pos(active_sym, mt5.TIMEFRAME_M5, 0, bars_needed)

    if rates is not None and len(rates) > 200:
        df: Any = pd.DataFrame(rates)
        df["time"] = df["time"].astype(int)
        df["open"] = df["open"].astype(float)
        df["high"] = df["high"].astype(float)
        df["low"] = df["low"].astype(float)
        df["close"] = df["close"].astype(float)
        df = df.drop_duplicates(subset=["time"]).sort_values("time").reset_index(drop=True)
        return df, source

    # Fallback: Simulasi Data M5 Realistis (XAUUSDc) jika MT5 sedang tertutup
    source = "SIMULATION"
    n_bars = min(days * 240, 6000)
    now_ts = int(datetime.now().timestamp())
    start_ts = now_ts - (n_bars * 300)

    rng = np.random.default_rng(241403)
    times = np.arange(start_ts, start_ts + n_bars * 300, 300)
    opens: List[float] = []
    highs: List[float] = []
    lows: List[float] = []
    closes: List[float] = []

    cur = 2650.0
    trend = 0.0
    for i in range(n_bars):
        dt = datetime.fromtimestamp(int(times[i]))
        hour = dt.hour
        # Volatilitas lebih tinggi di sesi London (14-18 WIB) & NY (19-23 WIB)
        vol = 1.2 if (14 <= hour <= 23) else 0.55
        if rng.random() < 0.04:
            # Momentum spike
            vol *= 3.2
            trend = float(rng.choice([-1.0, 1.0])) * 0.35
        else:
            trend *= 0.85

        delta = float(rng.normal(trend, vol))
        o_px = cur
        c_px = round(o_px + delta, 2)
        w_up = abs(float(rng.normal(0, vol * 0.45)))
        w_dn = abs(float(rng.normal(0, vol * 0.45)))
        h_px = round(max(o_px, c_px) + w_up, 2)
        low_px = round(min(o_px, c_px) - w_dn, 2)

        opens.append(o_px)
        highs.append(h_px)
        lows.append(low_px)
        closes.append(c_px)
        cur = c_px

    df = pd.DataFrame({
        "time": times,
        "open": opens,
        "high": highs,
        "low": lows,
        "close": closes,
    })
    return df, source


# ==============================================================================
# INDIKATOR & FITUR TEKNIKAL M5 (VECTORIZED NUMPY/PANDAS)
# ==============================================================================
def enrich_indicators(df: Any, pip: float) -> Any:
    df = df.copy()
    open_arr = df["open"].values
    high_arr = df["high"].values
    low_arr = df["low"].values
    close_arr = df["close"].values

    rng = high_arr - low_arr
    body = np.abs(close_arr - open_arr)
    with np.errstate(divide="ignore", invalid="ignore"):
        body_ratio = np.where(rng > 0, body / rng, 0.0)
        upper_wick = high_arr - np.maximum(open_arr, close_arr)
        lower_wick = np.minimum(open_arr, close_arr) - low_arr
        uw_ratio = np.where(rng > 0, upper_wick / rng, 0.0)
        lw_ratio = np.where(rng > 0, lower_wick / rng, 0.0)

    df["range_pips"] = rng / pip
    df["body_pips"] = body / pip
    df["body_ratio"] = body_ratio
    df["uw_ratio"] = uw_ratio
    df["lw_ratio"] = lw_ratio
    df["is_bull"] = close_arr > open_arr
    df["is_bear"] = close_arr < open_arr

    # EMA 20, EMA 50, EMA 200
    df["ema20"] = df["close"].ewm(span=20, adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    df["ema200"] = df["close"].ewm(span=200, adjust=False).mean()

    # RSI 14
    delta = df["close"].diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    rs = gain / loss.replace(0, np.nan)
    df["rsi14"] = (100 - (100 / (1 + rs))).fillna(50.0)

    # Bollinger Bands (20, 2.0)
    sma20 = df["close"].rolling(20).mean()
    std20 = df["close"].rolling(20).std()
    df["bb_upper"] = (sma20 + 2.0 * std20).bfill()
    df["bb_lower"] = (sma20 - 2.0 * std20).bfill()
    df["bb_mid"] = sma20.bfill()

    # Rolling High / Low 12 candles (1 jam terakhir di M5) untuk Liquidity Sweep / Breakout
    df["prev_high_12"] = df["high"].shift(1).rolling(12).max().bfill()
    df["prev_low_12"] = df["low"].shift(1).rolling(12).min().bfill()

    # Waktu WIB (UTC+7 atau waktu server)
    dts: Any = pd.to_datetime(df["time"], unit="s")
    df["hour"] = dts.dt.hour
    df["weekday"] = dts.dt.day_name()
    df["date_str"] = dts.dt.strftime("%Y-%m-%d")

    return df


def classify_session(hour: int) -> str:
    if 6 <= hour < 14:
        return "Asia (06:00-14:00)"
    elif 14 <= hour < 19:
        return "London (14:00-19:00)"
    elif 19 <= hour <= 23:
        return "New York (19:00-24:00)"
    else:
        return "Late NY / Rollover (00:00-06:00)"


# ==============================================================================
# ENGINE SIMULASI TRADE GENERIK (MENDUKUNG SINGLE POSISI & DUAL POSISI / LAYER 2)
# ==============================================================================
def evaluate_signals(
    df: Any,
    signals: List[Dict[str, Any]],
    pip: float,
    max_hold_bars: int = 36
) -> Dict[str, Any]:
    """
    Mengevaluasi daftar sinyal trade pada data M5.
    Mendukung:
      - Posisi 1 (Entry Utama)
      - Posisi 2 (Layering / Averaging searah jika `add_pullback_pips` > 0 dan harga koreksi
        sebelum kena SL/TP, persis seperti logika Bot AutoTrade M5).
    """
    highs = df["high"].values
    lows = df["low"].values
    closes = df["close"].values
    times = df["time"].values
    hours = df["hour"].values
    n = len(df)

    wins = 0
    losses = 0
    buy_setups = 0
    sell_setups = 0
    pos1_opened = 0
    pos2_opened = 0
    total_positions_opened = 0
    total_pips = 0.0
    gross_profit = 0.0
    gross_loss = 0.0
    equity_curve = []
    session_stats = {
        "Asia (06:00-14:00)": {"w": 0, "l": 0},
        "London (14:00-19:00)": {"w": 0, "l": 0},
        "New York (19:00-24:00)": {"w": 0, "l": 0},
        "Late NY / Rollover (00:00-06:00)": {"w": 0, "l": 0},
    }
    hour_stats = {h: {"w": 0, "l": 0} for h in range(24)}
    sample_trades = []

    busy_until_idx = -1

    for sig in signals:
        idx = sig["idx"]
        if idx <= busy_until_idx or idx + 2 >= n:
            continue

        direction = sig["direction"]
        entry_mode = sig.get("entry_mode", "MARKET")
        sl_pips = sig["sl_pips"]
        tp_pips = sig["tp_pips"]
        add_pb_pips = float(sig.get("add_pullback_pips", 0.0) or 0.0)

        entry_idx = -1
        entry_price = 0.0

        if entry_mode == "PULLBACK":
            pb_dist = sig.get("pullback_pips", 10.0) * pip
            exp = sig.get("expire_bars", 6)
            c_close = closes[idx]
            trigger = c_close - pb_dist if direction == "BUY" else c_close + pb_dist
            inval = sig.get("inval_price", None)

            for j in range(idx + 1, min(idx + 1 + exp, n - 1)):
                if direction == "BUY":
                    if inval is not None and lows[j] <= inval:
                        break
                    if lows[j] <= trigger:
                        entry_idx = j
                        entry_price = trigger
                        break
                else:
                    if inval is not None and highs[j] >= inval:
                        break
                    if highs[j] >= trigger:
                        entry_idx = j
                        entry_price = trigger
                        break
        else:
            entry_idx = idx + 1
            entry_price = closes[idx]

        if entry_idx == -1 or entry_idx >= n - 1:
            continue

        # Hitung SL & TP dari entry_price (Posisi 1)
        if sig.get("sl_price") is not None and sig.get("sl_mode") in ("CANDLE", "CANDLE_70"):
            sl_price = sig["sl_price"]
            risk_dist = abs(entry_price - sl_price)
            if risk_dist < 5 * pip:
                risk_dist = sl_pips * pip
                sl_price = entry_price - risk_dist if direction == "BUY" else entry_price + risk_dist
            sl_pips_actual = risk_dist / pip
            tp_pips_actual = sl_pips_actual * sig["rr"]
            tp_price = entry_price + risk_dist * sig["rr"] if direction == "BUY" else entry_price - risk_dist * sig["rr"]
        else:
            sl_pips_actual = sl_pips
            tp_pips_actual = tp_pips
            sl_price = entry_price - sl_pips * pip if direction == "BUY" else entry_price + sl_pips * pip
            tp_price = entry_price + tp_pips * pip if direction == "BUY" else entry_price - tp_pips * pip

        # Trigger Posisi 2 (jika strategi mengaktifkan Layering / Posisi Kedua seperti Bot AutoTrade)
        pos2_trigger = None
        if add_pb_pips > 0:
            if direction == "BUY":
                cand_trig = entry_price - (add_pb_pips * pip)
                if cand_trig > sl_price + (3 * pip):
                    pos2_trigger = cand_trig
            else:
                cand_trig = entry_price + (add_pb_pips * pip)
                if cand_trig < sl_price - (3 * pip):
                    pos2_trigger = cand_trig

        # Cek hasil trade ke depan (Posisi 1 + opsional Posisi 2)
        outcome = None
        exit_idx = entry_idx
        second_active = False
        start_bar = entry_idx + 1 if entry_mode == "PULLBACK" else entry_idx

        for k in range(start_bar, min(start_bar + max_hold_bars, n)):
            exit_idx = k
            if direction == "BUY":
                hit_sl = lows[k] <= sl_price
                hit_tp = highs[k] >= tp_price
                if not second_active and pos2_trigger is not None and lows[k] <= pos2_trigger and not hit_sl:
                    second_active = True
                if hit_sl and hit_tp:
                    outcome = "LOSS"
                    break
                elif hit_sl:
                    outcome = "LOSS"
                    break
                elif hit_tp:
                    outcome = "WIN"
                    break
            else:
                hit_sl = highs[k] >= sl_price
                hit_tp = lows[k] <= tp_price
                if not second_active and pos2_trigger is not None and highs[k] >= pos2_trigger and not hit_sl:
                    second_active = True
                if hit_sl and hit_tp:
                    outcome = "LOSS"
                    break
                elif hit_sl:
                    outcome = "LOSS"
                    break
                elif hit_tp:
                    outcome = "WIN"
                    break

        if outcome is None:
            continue

        busy_until_idx = exit_idx
        hr = int(hours[entry_idx])
        sess = classify_session(hr)

        pos1_opened += 1
        if second_active:
            pos2_opened += 1
        positions_in_this_setup = 2 if second_active else 1
        total_positions_opened += positions_in_this_setup

        if direction == "BUY":
            buy_setups += 1
        else:
            sell_setups += 1

        # Hitung pips dari Posisi 1 + Posisi 2 (jika terbuka)
        if outcome == "WIN":
            wins += 1
            pips_pos1 = tp_pips_actual
            pips_pos2 = (abs(tp_price - pos2_trigger) / pip) if (second_active and pos2_trigger is not None) else 0.0
            trade_pips = pips_pos1 + pips_pos2
            total_pips += trade_pips
            gross_profit += trade_pips
            session_stats[sess]["w"] += 1
            hour_stats[hr]["w"] += 1
        else:
            losses += 1
            pips_pos1 = sl_pips_actual
            pips_pos2 = (abs(pos2_trigger - sl_price) / pip) if (second_active and pos2_trigger is not None) else 0.0
            trade_pips = pips_pos1 + pips_pos2
            total_pips -= trade_pips
            gross_loss += trade_pips
            session_stats[sess]["l"] += 1
            hour_stats[hr]["l"] += 1

        equity_curve.append(round(total_pips, 1))

        if len(sample_trades) < 12:
            sample_trades.append({
                "time": datetime.fromtimestamp(int(times[entry_idx])).strftime("%d/%m %H:%M"),
                "direction": direction,
                "positions_opened": positions_in_this_setup,
                "entry": round(entry_price, 2),
                "entry2": round(pos2_trigger, 2) if second_active and pos2_trigger else None,
                "sl": round(sl_price, 2),
                "tp": round(tp_price, 2),
                "result": outcome,
                "pips": round(trade_pips if outcome == "WIN" else -trade_pips, 1)
            })

    total = wins + losses
    winrate = round((wins / total) * 100, 1) if total > 0 else 0.0
    pf = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (9.99 if gross_profit > 0 else 0.0)
    expectancy = round(total_pips / total, 1) if total > 0 else 0.0

    # Cari sesi terbaik untuk metode ini
    best_sess = "-"
    best_sess_wr = 0.0
    for s_name, st in session_stats.items():
        s_tot = st["w"] + st["l"]
        if s_tot >= 3:
            s_wr = (st["w"] / s_tot) * 100
            if s_wr > best_sess_wr:
                best_sess_wr = s_wr
                best_sess = f"{s_name} ({s_wr:.0f}% WR)"

    # Jam emas (Golden Hours)
    golden_hours = []
    for h_val, st in hour_stats.items():
        h_tot = st["w"] + st["l"]
        if h_tot >= 2:
            h_wr = (st["w"] / h_tot) * 100
            golden_hours.append((h_val, h_wr, h_tot))
    golden_hours.sort(key=lambda x: (x[1], x[2]), reverse=True)
    top_hours_str = ", ".join([f"{hr_item:02d}:00 ({wr_item:.0f}%)" for hr_item, wr_item, _ in golden_hours[:3]]) if golden_hours else "14:00 - 21:00"

    return {
        "total_trades": total,
        "buy_setups": buy_setups,
        "sell_setups": sell_setups,
        "pos1_opened": pos1_opened,
        "pos2_opened": pos2_opened,
        "total_positions_opened": total_positions_opened,
        "max_concurrent_positions": 2 if pos2_opened > 0 else 1,
        "wins": wins,
        "losses": losses,
        "winrate": winrate,
        "net_pips": round(total_pips, 1),
        "profit_factor": pf,
        "expectancy_pips": expectancy,
        "best_session": best_sess,
        "golden_hours": top_hours_str,
        "session_breakdown": session_stats,
        "hour_breakdown": hour_stats,
        "sample_trades": sample_trades,
    }


# ==============================================================================
# 5 KELUARGA METODE TRADING M5 YANG DIUJI OLEH AI
# ==============================================================================
def run_all_m5_strategies(df: Any, pip: float, target_rr: float = 2.0) -> List[Dict[str, Any]]:
    results = []
    # Jika target_rr <= 0 (mode AUTO), uji variasi RR (1.2, 1.5, 2.0). Jika dipilih spesifik (misal 2.0 = RR 1:2), kunci di RR tersebut!
    rr_candidates = (round(target_rr, 2),) if target_rr > 0 else (1.2, 1.5, 2.0)

    range_pips = df["range_pips"].values
    body_ratio = df["body_ratio"].values
    uw_ratio = df["uw_ratio"].values
    lw_ratio = df["lw_ratio"].values
    is_bull = df["is_bull"].values
    is_bear = df["is_bear"].values
    c = df["close"].values
    h = df["high"].values
    low_vals = df["low"].values
    ema20 = df["ema20"].values
    ema50 = df["ema50"].values
    ema200 = df["ema200"].values
    rsi14 = df["rsi14"].values
    bb_up = df["bb_upper"].values
    bb_low = df["bb_lower"].values
    prev_h12 = df["prev_high_12"].values
    prev_l12 = df["prev_low_12"].values
    hours = df["hour"].values
    n = len(df)

    # --------------------------------------------------------------------------
    # METODE 1: Momentum Impulse + Pullback Entry (SL 70% Candle & RR 1:1.5 + Dual Posisi)
    # --------------------------------------------------------------------------
    best_m1 = None
    for min_rng in (55.0, 65.0, 75.0):
        for pb_pips in (2.0, 3.0, 5.0):
            for rr in rr_candidates:
                for sl_mode in ("CANDLE_70", "CANDLE", "FIXED"):
                    sl_fix = 45.5
                    add_pb = round(pb_pips * 2.5, 0)  # contoh pb 3p -> add_pb 8p
                    sigs = []
                    idxs = np.where((range_pips >= min_rng) & (body_ratio >= 0.78))[0]
                    for i in idxs:
                        if i < 50:
                            continue
                        dir_ = "BUY" if is_bull[i] else ("SELL" if is_bear[i] else None)
                        if not dir_:
                            continue
                        c_rng_val = h[i] - low_vals[i]
                        if sl_mode == "CANDLE_70":
                            c_sl = (h[i] - 0.70 * c_rng_val) if dir_ == "BUY" else (low_vals[i] + 0.70 * c_rng_val)
                        else:
                            c_sl = (low_vals[i] - 2 * pip) if dir_ == "BUY" else (h[i] + 2 * pip)
                        sigs.append({
                            "idx": int(i),
                            "direction": dir_,
                            "entry_mode": "PULLBACK",
                            "pullback_pips": pb_pips,
                            "add_pullback_pips": add_pb,
                            "expire_bars": 6,
                            "inval_price": c_sl,
                            "sl_mode": sl_mode,
                            "sl_price": c_sl,
                            "sl_pips": sl_fix,
                            "tp_pips": sl_fix * rr,
                            "rr": rr,
                        })
                    ev = evaluate_signals(df, sigs, pip)
                    if ev["total_trades"] >= 4:
                        score = ev["winrate"] * 1.45 + ev["profit_factor"] * 12 + min(ev["net_pips"] / 25, 30)
                        sl_desc = (
                            "SL di -70% dari Pucuk Candle (Sisa 30% Candle / ~45.5p utk 65p)"
                            if sl_mode == "CANDLE_70"
                            else ("Ujung High/Low Candle Momentum (100%)" if sl_mode == "CANDLE" else f"{sl_fix:.1f} Pips Tetap")
                        )
                        cand = {
                            "id": "momentum_pullback",
                            "name": "M5 Momentum 65p + SL 70% Candle (Dual Layer)",
                            "badge": "METODE 1 UTAMA (2 POSISI)",
                            "style": "Momentum 65p + SL 70%",
                            "rr_ratio": f"1:{rr:g}",
                            "position_rule": (
                                f"Maksimal 2 Posisi per Setup: Open Posisi 1 saat turun/koreksi sedikit ({pb_pips:.0f} pips). "
                                f"Jika turun lagi {add_pb:.0f} pips (sebelum kena SL -70% candle), Open Posisi 2 dengan SL & TP disamakan persis dengan Posisi 1 (risiko lebih kecil, profit lebih besar)."
                            ),
                            "score": round(score, 2),
                            "entry_rules": (
                                f"Tunggu candle M5 close dengan Range ≥ {min_rng:.0f} pips dan Body ≥ 80%. "
                                f"Letak SL pertama di -70% dari atas candle (sisa 30%). Tunggu turun sedikit ({pb_pips:.0f} pips) lalu Open Posisi 1 (RR 1:{rr:g}). Jika turun sedikit lagi ({add_pb:.0f} pips), Open Posisi 2 dengan SL & TP sama dengan Posisi 1."
                            ),
                            "sl_tp_rules": f"SL: {sl_desc} | TP: RR 1:{rr:g} dari jarak SL",
                            "autotrade_config": {
                                "min_range_pips": min_rng,
                                "pullback_pips": pb_pips,
                                "add_pullback_pips": add_pb,
                                "rr": rr,
                                "sl_mode": sl_mode,
                                "sl_fixed_pips": sl_fix,
                            },
                            **ev,
                        }
                        if best_m1 is None or cand["score"] > best_m1["score"]:
                            best_m1 = cand
    if best_m1:
        results.append(best_m1)

    # --------------------------------------------------------------------------
    # METODE 2: Trend EMA 20/50 Pullback Rejection (High Winrate Trend Following)
    # --------------------------------------------------------------------------
    best_m2 = None
    for sl_p in (30.0, 40.0):
        for rr in rr_candidates:
            sigs = []
            for i in range(200, n - 2):
                if ema20[i] > ema50[i] > ema200[i]:
                    if low_vals[i] <= ema20[i] * 1.0003 and c[i] > ema20[i] and is_bull[i] and lw_ratio[i] >= 0.30:
                        sigs.append({
                            "idx": i,
                            "direction": "BUY",
                            "entry_mode": "MARKET",
                            "add_pullback_pips": 18.0,
                            "sl_pips": sl_p,
                            "tp_pips": sl_p * rr,
                            "rr": rr,
                        })
                elif ema20[i] < ema50[i] < ema200[i]:
                    if h[i] >= ema20[i] * 0.9997 and c[i] < ema20[i] and is_bear[i] and uw_ratio[i] >= 0.30:
                        sigs.append({
                            "idx": i,
                            "direction": "SELL",
                            "entry_mode": "MARKET",
                            "add_pullback_pips": 18.0,
                            "sl_pips": sl_p,
                            "tp_pips": sl_p * rr,
                            "rr": rr,
                        })
            ev = evaluate_signals(df, sigs, pip)
            if ev["total_trades"] >= 4:
                score = ev["winrate"] * 1.5 + ev["profit_factor"] * 10 + min(ev["net_pips"] / 25, 25)
                cand = {
                    "id": "ema_trend_pullback",
                    "name": "EMA 20/50/200 Dynamic Pullback Rejection",
                    "badge": "HIGH WINRATE TREND",
                    "style": "Trend Following",
                    "rr_ratio": f"1:{rr:g}",
                    "position_rule": (
                        "Maksimal 2 Posisi per Setup: Open Posisi 1 saat candle rejection EMA 20 close. "
                        "Open Posisi 2 (Layer kedua) jika harga memberi diskon koreksi 18 pips mendekati EMA 50."
                    ),
                    "score": round(score, 2),
                    "entry_rules": (
                        "Pastikan struktur tren M5 searah (EMA 20 > EMA 50 > EMA 200 untuk BUY, sebaliknya untuk SELL). "
                        "Tunggu harga koreksi menyentuh area EMA 20 dan membentuk candle penolakan (wick ≥ 30% & close kembali searah tren)."
                    ),
                    "sl_tp_rules": f"SL: {sl_p:.0f} Pips di balik swing | TP: {sl_p*rr:.0f} Pips (RR 1:{rr:g})",
                    "autotrade_config": {
                        "min_range_pips": 55.0,
                        "pullback_pips": 10.0,
                        "add_pullback_pips": 18.0,
                        "rr": rr,
                        "sl_mode": "FIXED",
                        "sl_fixed_pips": sl_p,
                    },
                    **ev,
                }
                if best_m2 is None or cand["score"] > best_m2["score"]:
                    best_m2 = cand
    if best_m2:
        results.append(best_m2)

    # --------------------------------------------------------------------------
    # METODE 3: Liquidity Sweep / Stop-Hunt Reversal (SMC Pinbar M5 - Single Sniper)
    # --------------------------------------------------------------------------
    best_m3 = None
    for sl_p in (30.0, 42.0):
        for rr in rr_candidates:
            sigs = []
            for i in range(50, n - 2):
                if range_pips[i] < 25.0:
                    continue
                if low_vals[i] < prev_l12[i] and c[i] > prev_l12[i] and lw_ratio[i] >= 0.42:
                    sigs.append({
                        "idx": i,
                        "direction": "BUY",
                        "entry_mode": "MARKET",
                        "add_pullback_pips": 0.0,
                        "sl_pips": sl_p,
                        "tp_pips": sl_p * rr,
                        "rr": rr,
                    })
                elif h[i] > prev_h12[i] and c[i] < prev_h12[i] and uw_ratio[i] >= 0.42:
                    sigs.append({
                        "idx": i,
                        "direction": "SELL",
                        "entry_mode": "MARKET",
                        "add_pullback_pips": 0.0,
                        "sl_pips": sl_p,
                        "tp_pips": sl_p * rr,
                        "rr": rr,
                    })
            ev = evaluate_signals(df, sigs, pip)
            if ev["total_trades"] >= 4:
                score = ev["winrate"] * 1.45 + ev["profit_factor"] * 11 + min(ev["net_pips"] / 25, 25)
                cand = {
                    "id": "liquidity_sweep_smc",
                    "name": "SMC Liquidity Sweep & Pinbar Fakeout",
                    "badge": "SMART MONEY (1 POSISI)",
                    "style": "Stop-Hunt Reversal",
                    "rr_ratio": f"1:{rr:g}",
                    "position_rule": "1 Posisi (Single Shot Sniper) per Setup: Tidak melakukan averaging karena berlawanan dengan momentum sweep.",
                    "score": round(score, 2),
                    "entry_rules": (
                        "Tunggu harga menyapu (sweep/fakeout) High atau Low 1 jam terakhir (12 candle M5), "
                        "namun gagal breakout dan ditutup kembali di dalam range dengan ekor penolakan panjang (wick ≥ 42%). Entry seketika saat candle close."
                    ),
                    "sl_tp_rules": f"SL: {sl_p:.0f} Pips (di luar ujung ekor sweep) | TP: {sl_p*rr:.0f} Pips (RR 1:{rr:g})",
                    "autotrade_config": None,
                    **ev,
                }
                if best_m3 is None or cand["score"] > best_m3["score"]:
                    best_m3 = cand
    if best_m3:
        results.append(best_m3)

    # --------------------------------------------------------------------------
    # METODE 4: Bollinger Bands + RSI Extreme Mean Reversion Scalper
    # --------------------------------------------------------------------------
    best_m4 = None
    for sl_p in (30.0, 40.0):
        for rr in rr_candidates:
            sigs = []
            for i in range(50, n - 2):
                if low_vals[i - 1] < bb_low[i - 1] and rsi14[i - 1] < 32 and is_bull[i] and c[i] > bb_low[i]:
                    sigs.append({
                        "idx": i,
                        "direction": "BUY",
                        "entry_mode": "MARKET",
                        "add_pullback_pips": 0.0,
                        "sl_pips": sl_p,
                        "tp_pips": sl_p * rr,
                        "rr": rr,
                    })
                elif h[i - 1] > bb_up[i - 1] and rsi14[i - 1] > 68 and is_bear[i] and c[i] < bb_up[i]:
                    sigs.append({
                        "idx": i,
                        "direction": "SELL",
                        "entry_mode": "MARKET",
                        "add_pullback_pips": 0.0,
                        "sl_pips": sl_p,
                        "tp_pips": sl_p * rr,
                        "rr": rr,
                    })
            ev = evaluate_signals(df, sigs, pip)
            if ev["total_trades"] >= 4:
                score = ev["winrate"] * 1.45 + ev["profit_factor"] * 10 + min(ev["net_pips"] / 25, 25)
                cand = {
                    "id": "bb_rsi_scalper",
                    "name": "Bollinger Band + RSI Extreme Scalping",
                    "badge": "SCALPING (1 POSISI)",
                    "style": "Mean Reversion",
                    "rr_ratio": f"1:{rr:g}",
                    "position_rule": "1 Posisi (Single Entry) per Setup: Eksekusi cepat ketika candle masuk kembali ke dalam pita Bollinger Band.",
                    "score": round(score, 2),
                    "entry_rules": (
                        "Tunggu candle keluar dari Upper/Lower Bollinger Band (20,2) disertai RSI(14) ekstrem (<32 untuk BUY, >68 untuk SELL). "
                        "Entry ketika candle M5 berikutnya close masuk kembali ke dalam pita Bollinger Band."
                    ),
                    "sl_tp_rules": f"SL: {sl_p:.0f} Pips | TP: {sl_p*rr:.0f} Pips (RR 1:{rr:g})",
                    "autotrade_config": None,
                    **ev,
                }
                if best_m4 is None or cand["score"] > best_m4["score"]:
                    best_m4 = cand
    if best_m4:
        results.append(best_m4)

    # --------------------------------------------------------------------------
    # METODE 5: London & NY Session Open Volatility Breakout (Time Sniper)
    # --------------------------------------------------------------------------
    best_m5 = None
    for target_hr, sess_label in ((14, "London Open 14:00 WIB"), (15, "London Impulse 15:00 WIB"), (19, "NY Open 19:00 WIB"), (20, "NY Overlap 20:00 WIB")):
        for sl_p in (35.0, 45.0):
            for rr in rr_candidates:
                sigs = []
                for i in range(50, n - 2):
                    if hours[i] == target_hr and range_pips[i] >= 35.0 and body_ratio[i] >= 0.60:
                        if is_bull[i] and c[i] > ema50[i]:
                            sigs.append({
                                "idx": i,
                                "direction": "BUY",
                                "entry_mode": "MARKET",
                                "add_pullback_pips": 0.0,
                                "sl_pips": sl_p,
                                "tp_pips": sl_p * rr,
                                "rr": rr,
                            })
                        elif is_bear[i] and c[i] < ema50[i]:
                            sigs.append({
                                "idx": i,
                                "direction": "SELL",
                                "entry_mode": "MARKET",
                                "add_pullback_pips": 0.0,
                                "sl_pips": sl_p,
                                "tp_pips": sl_p * rr,
                                "rr": rr,
                            })
                ev = evaluate_signals(df, sigs, pip)
                if ev["total_trades"] >= 4:
                    score = ev["winrate"] * 1.4 + ev["profit_factor"] * 11 + min(ev["net_pips"] / 25, 25)
                    cand = {
                        "id": "session_open_breakout",
                        "name": f"Session Volatility Breakout ({sess_label})",
                        "badge": "JADWAL JAM SNIPER",
                        "style": "Session Breakout",
                        "rr_ratio": f"1:{rr:g}",
                        "position_rule": f"1 Posisi Terjadwal pada jam {target_hr:02d}:05 WIB (mengikuti arah breakout candle pertama).",
                        "score": round(score, 2),
                        "entry_rules": (
                            f"Fokus khusus pada jam pembukaan sesi ({sess_label}). Tunggu candle M5 pertama yang memiliki "
                            "Range ≥ 35 pips & Body ≥ 60% yang close searah posisi harga terhadap EMA 50."
                        ),
                        "sl_tp_rules": f"SL: {sl_p:.0f} Pips | TP: {sl_p*rr:.0f} Pips (RR 1:{rr:g})",
                        "schedule_preset": {
                            "target_time": f"{target_hr:02d}:05",
                            "sl_pips": sl_p,
                            "tp_pips": round(sl_p * rr, 0),
                            "note": f"AI {sess_label} (RR 1:{rr:g})",
                        },
                        "autotrade_config": None,
                        **ev,
                    }
                    if best_m5 is None or cand["score"] > best_m5["score"]:
                        best_m5 = cand
    if best_m5:
        results.append(best_m5)

    # Urutkan berdasarkan Winrate & Profitabilitas (Score tertinggi di atas)
    results.sort(key=lambda x: (x["winrate"], x["profit_factor"], x["net_pips"]), reverse=True)
    for idx, item in enumerate(results):
        item["rank"] = idx + 1

    return results


# ==============================================================================
# GENERATOR RESUME EKSEKUTIF AI (BAHASA INDONESIA)
# ==============================================================================
def build_ai_executive_resume(
    df: Any,
    pip: float,
    strategies: List[Dict[str, Any]],
    symbol: str,
    days: int,
    source: str
) -> Dict[str, Any]:
    start_dt = datetime.fromtimestamp(int(df["time"].iloc[0])).strftime("%d %b %Y")
    end_dt = datetime.fromtimestamp(int(df["time"].iloc[-1])).strftime("%d %b %Y")
    total_bars = len(df)

    # Statistik karakter pasar 1 bulan
    avg_range_pips = float(df["range_pips"].mean())
    p90_range_pips = float(np.percentile(df["range_pips"], 90))
    first_close = float(df["close"].iloc[0])
    last_close = float(df["close"].iloc[-1])
    month_change_pips = round((last_close - first_close) / pip, 1)

    if month_change_pips > 300:
        market_bias = "BULLISH KUAT (Uptrend Dominan)"
    elif month_change_pips < -300:
        market_bias = "BEARISH KUAT (Downtrend Dominan)"
    else:
        market_bias = "RANGING / TWO-WAY VOLATILE"

    # Volatilitas per sesi
    df["session"] = df["hour"].apply(classify_session)
    sess_vol = df.groupby("session")["range_pips"].mean().to_dict()
    most_volatile_session = max(sess_vol.items(), key=lambda x: x[1])[0] if sess_vol else "New York (19:00-24:00)"

    top1 = strategies[0] if strategies else None
    top2 = strategies[1] if len(strategies) > 1 else None

    if top1:
        headline = (
            f"Berdasarkan audit AI terhadap {total_bars:,} candle M5 ({start_dt} – {end_dt}), "
            f"metode paling efektif bulan ini adalah **{top1['name']}** dengan Winrate **{top1['winrate']}%** "
            f"pada rasio **RR {top1.get('rr_ratio', '1:2')}** (Total **{top1.get('total_positions_opened', top1['total_trades'])} posisi** dibuka dari "
            f"**{top1['total_trades']} setup**: {top1.get('pos1_opened', top1['total_trades'])} Posisi-1 & {top1.get('pos2_opened', 0)} Posisi-2/Layer, "
            f"Net Profit **+{top1['net_pips']} pips**)."
        )
        valid_entry_blueprint = [
            f"**1. Filter Waktu & Sesi Terbaik**: Fokuskan eksekusi pada **{top1['best_session']}**, khususnya pada jam emas **{top1['golden_hours']} WIB**. Hindari over-trading di luar jam tersebut.",
            f"**2. Trigger Entry Valid (TF M5)**: {top1['entry_rules']}",
            f"**3. Aturan Jumlah Posisi yang Di-Open**: {top1.get('position_rule', 'Maksimal 1-2 posisi per setup.')} Selama 1 bulan terakhir tercatat **{top1.get('buy_setups', 0)} Setup BUY** dan **{top1.get('sell_setups', 0)} Setup SELL**.",
            f"**4. Manajemen Risiko & Target RR ({top1.get('rr_ratio', '1:2')})**: Gunakan **{top1['sl_tp_rules']}**. Rata-rata range candle M5 bulan ini adalah {avg_range_pips:.1f} pips (Impulse 90th percentile = {p90_range_pips:.0f} pips), sehingga SL di bawah 25 pips rawan terkena noise.",
            f"**5. Kombinasi Metode Cadangan**: Jika pasar sedang tidak memberikan sinyal utama, kombinasikan dengan **{top2['name']}** (WR {top2['winrate']}%, RR {top2.get('rr_ratio', '1:2')}) untuk menangkap peluang kedua." if top2 else ""
        ]
        valid_entry_blueprint = [x for x in valid_entry_blueprint if x]
    else:
        headline = "Data candle belum cukup untuk menghasilkan kesimpulan statistik."
        valid_entry_blueprint = []

    return {
        "symbol": symbol,
        "timeframe": "M5",
        "days_analyzed": days,
        "data_source": source,
        "period_start": start_dt,
        "period_end": end_dt,
        "total_candles": total_bars,
        "market_profile": {
            "bias": market_bias,
            "net_change_pips": month_change_pips,
            "avg_candle_pips": round(avg_range_pips, 1),
            "impulse_threshold_pips": round(p90_range_pips, 1),
            "most_active_session": most_volatile_session,
        },
        "ai_headline": headline,
        "valid_entry_blueprint": valid_entry_blueprint,
        "strategies": strategies,
        "generated_at": datetime.now().strftime("%d %b %Y %H:%M:%S WIB"),
    }


# ==============================================================================
# ENDPOINTS API
# ==============================================================================
@router.get("/analyze-m5")
def analyze_market_m5(
    symbol: str = Query("XAUUSDc", description="Simbol instrumen MT5"),
    days: int = Query(30, ge=7, le=60, description="Jumlah hari ke belakang (default 30 hari / 1 bulan)"),
    rr: float = Query(2.0, description="Target Risk:Reward (contoh: 2.0 untuk RR 1:2, atau 0 untuk Auto-Optimal)")
):
    pip = get_pip_size(symbol)
    df, source = fetch_m5_data_1month(symbol=symbol, days=days)
    df = enrich_indicators(df, pip)
    strategies = run_all_m5_strategies(df, pip, target_rr=rr)

    # Bersihkan field internal besar sebelum dikirim ke JSON
    clean_strategies = []
    for st in strategies:
        st_copy = dict(st)
        st_copy.pop("hour_breakdown", None)
        clean_strategies.append(st_copy)

    report = build_ai_executive_resume(df, pip, clean_strategies, symbol, days, source)
    report["selected_rr"] = f"1:{rr:g}" if rr > 0 else "AUTO OPTIMAL"
    LAST_ANALYSIS_CACHE[symbol] = report
    return report
