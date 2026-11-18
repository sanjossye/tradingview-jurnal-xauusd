import MetaTrader5 as mt5
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel
import pandas as pd
import threading
import time
import uuid
from datetime import datetime
import os

# Modul Auto Trade (momentum candle M5)
from autotrade import router as autotrade_router
# Modul AI Quant Market Analyzer & Backtester (1 Bulan M5)
from ai_analyzer import router as ai_lab_router

app = FastAPI()

# Bypass CORS agar frontend bisa komunikasi dengan backend
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Daftarkan endpoint /api/autotrade/* dan /api/ai-lab/*
app.include_router(autotrade_router)
app.include_router(ai_lab_router)

@app.get("/")
def get_index():
    html_path = os.path.join(os.path.dirname(__file__), "index.html")
    return FileResponse(html_path)

# Dictionary Timeframes
TIMEFRAMES = {
    "M5": mt5.TIMEFRAME_M5,
    "M15": mt5.TIMEFRAME_M15,
    "H1": mt5.TIMEFRAME_H1
}

# ==============================================================================
# MODEL & PENYIMPANAN JADWAL ORDER (TIME-BASED AUTO ORDER)
# ==============================================================================
class ScheduledOrderRequest(BaseModel):
    symbol: str = "XAUUSDc"
    target_time: str  # Format "HH:MM" (contoh: "08:30")
    action: str       # "BUY" atau "SELL"
    lot: float        # contoh: 0.01
    sl_pips: float    # contoh: 30 (30 pips)
    tp_pips: float    # contoh: 60 (60 pips)
    note: str = "Time Sniper"

SCHEDULED_ORDERS = []

def execute_mt5_market_order(order_item: dict):
    """Mengeksekusi Market Order (BUY/SELL) ke MT5 dengan perhitungan SL & TP Pips."""
    if not mt5.initialize():
        order_item["status"] = "FAILED"
        order_item["message"] = "MT5 tidak terhubung."
        return

    symbol = order_item["symbol"]
    if not mt5.symbol_select(symbol, True):
        order_item["status"] = "FAILED"
        order_item["message"] = f"Simbol {symbol} tidak ditemukan."
        return

    sym_info = mt5.symbol_info(symbol)
    tick = mt5.symbol_info_tick(symbol)
    if sym_info is None or tick is None:
        order_item["status"] = "FAILED"
        order_item["message"] = "Gagal membaca harga tick MT5."
        return

    # Konversi Pips ke Harga (Standar XAUUSD/XAUUSDc: 1 Pip = $0.10, 10 Pips = $1.00)
    # Jika instrumen 2 atau 3 digit (Gold), 1 pip = 0.10. Selain itu 10 * point.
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

    # Mencoba mode filling yang didukung broker secara berurutan (FOK -> IOC -> RETURN)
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
            "comment": f"ULTRA_{order_item['target_time']}",
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": filling_mode,
        }
        result = mt5.order_send(request)
        if result is not None and result.retcode == mt5.TRADE_RETCODE_DONE:
            order_item["status"] = "EXECUTED"
            order_item["exec_price"] = result.price
            order_item["message"] = f"Ticket #{result.order} | SL: {sl} | TP: {tp}"
            return

    err_comment = result.comment if result is not None else "Unknown error"
    err_code = result.retcode if result is not None else -1
    order_item["status"] = "FAILED"
    order_item["message"] = f"Retcode {err_code}: {err_comment}"

def scheduler_worker():
    """Background thread yang memeriksa jam sistem setiap 1 detik untuk mengeksekusi jadwal order."""
    while True:
        now_str = datetime.now().strftime("%H:%M")
        for order_item in SCHEDULED_ORDERS:
            if order_item["status"] == "WAITING" and order_item["target_time"] == now_str:
                order_item["status"] = "PROCESSING"
                execute_mt5_market_order(order_item)
        time.sleep(1)

# Jalankan worker penjadwalan otomatis di background
threading.Thread(target=scheduler_worker, daemon=True).start()

# ==============================================================================
# ENDPOINTS API JADWAL ORDER
# ==============================================================================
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

# ==============================================================================
# ENDPOINT DATA CHART UTAMA
# ==============================================================================
@app.get("/api/chart-data")
def get_chart_data(
    symbol: str = Query("XAUUSDc", description="Symbol instrumen MT5"), 
    timeframe: str = Query("H1", description="Timeframe")
):
    # Pastikan MT5 terhubung
    if not mt5.initialize():
        return {"error": "MT5 tidak terhubung."}
    
    mt5_tf = TIMEFRAMES.get(timeframe, mt5.TIMEFRAME_H1)
    
    # Ambil 300 candle terakhir (Diperbanyak agar grafik lebih luas)
    rates = mt5.copy_rates_from_pos(symbol, mt5_tf, 0, 300)
    
    if rates is None or len(rates) == 0:
        return {"error": f"Gagal mengambil data {symbol}."}
        
    df = pd.DataFrame(rates)
    
    # Format data
    df['time'] = df['time'].astype(int)
    df['open'] = df['open'].astype(float)
    df['high'] = df['high'].astype(float)
    df['low'] = df['low'].astype(float)
    df['close'] = df['close'].astype(float)
    
    # Hilangkan duplikat dan pastikan terurut (syarat Lightweight Charts)
    df = df.drop_duplicates(subset=['time']).sort_values('time')
    
    chart_data = df[['time', 'open', 'high', 'low', 'close']].to_dict(orient='records')
    
    return chart_data

if __name__ == "__main__":
    import uvicorn
    print("Menjalankan server Trading Jurnal Neo Brutalism di http://127.0.0.1:8000 ...")
    uvicorn.run("server:app", host="127.0.0.1", port=8000, reload=True)