-- =============================================================================
-- Sitanggang Private Trading Journal & Backtest Lab — PostgreSQL 18 Schema (v3)
-- Otomatis dijalankan & dimigrasi oleh journal_db.py saat terhubung ke PostgreSQL 18.
-- =============================================================================

CREATE TABLE IF NOT EXISTS journal_owner (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    username TEXT UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    is_default_pass INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_sessions (
    token TEXT PRIMARY KEY,
    username TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    starting_capital DOUBLE PRECISION NOT NULL DEFAULT 1000,
    auto_journal_tp INTEGER NOT NULL DEFAULT 1,
    auto_journal_sl INTEGER NOT NULL DEFAULT 0,
    auto_path_id INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_paths (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    color TEXT NOT NULL DEFAULT '#6b73ea',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_entries (
    id SERIAL PRIMARY KEY,
    path_id INTEGER NOT NULL REFERENCES journal_paths(id) ON DELETE CASCADE,
    owner_username TEXT NOT NULL DEFAULT 'sitanggang',
    result TEXT NOT NULL CHECK (result IN ('WIN', 'LOSE', 'BE')),
    amount DOUBLE PRECISION NOT NULL DEFAULT 0,
    pips DOUBLE PRECISION NOT NULL DEFAULT 0,
    symbol TEXT NOT NULL DEFAULT 'XAUUSD',
    direction TEXT NOT NULL DEFAULT 'BUY',
    note TEXT NOT NULL DEFAULT '',
    image_path TEXT NOT NULL DEFAULT '',
    trade_date TEXT NOT NULL,
    created_at TEXT NOT NULL,
    lot DOUBLE PRECISION NOT NULL DEFAULT 0,
    entry_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    exit_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    tp_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    sl_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT 'MANUAL',
    mt5_ticket TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS backtest_sessions (
    id SERIAL PRIMARY KEY,
    owner_username TEXT NOT NULL DEFAULT 'sitanggang',
    session_name TEXT NOT NULL,
    method_name TEXT NOT NULL,
    starting_balance DOUBLE PRECISION NOT NULL DEFAULT 1000,
    current_balance DOUBLE PRECISION NOT NULL DEFAULT 1000,
    timeframe TEXT NOT NULL DEFAULT 'H1',
    timeline_mode TEXT NOT NULL DEFAULT 'MONTH',
    timeline_label TEXT NOT NULL DEFAULT '',
    start_ts BIGINT NOT NULL DEFAULT 0,
    end_ts BIGINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    notes TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS backtest_trades (
    id SERIAL PRIMARY KEY,
    session_id INTEGER NOT NULL REFERENCES backtest_sessions(id) ON DELETE CASCADE,
    action TEXT NOT NULL,
    lot DOUBLE PRECISION NOT NULL DEFAULT 0.1,
    entry_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    exit_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    sl_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    tp_price DOUBLE PRECISION NOT NULL DEFAULT 0,
    pips DOUBLE PRECISION NOT NULL DEFAULT 0,
    pnl DOUBLE PRECISION NOT NULL DEFAULT 0,
    result TEXT NOT NULL,
    close_reason TEXT NOT NULL DEFAULT 'CLOSED',
    entry_time TEXT NOT NULL DEFAULT '',
    exit_time TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_journal_entries_path_id ON journal_entries(path_id);
CREATE INDEX IF NOT EXISTS idx_journal_entries_result ON journal_entries(result);
CREATE INDEX IF NOT EXISTS idx_journal_entries_ticket ON journal_entries(mt5_ticket);
CREATE INDEX IF NOT EXISTS idx_backtest_trades_session_id ON backtest_trades(session_id);
