# pyright: reportMissingImports=false, reportMissingModuleSource=false, reportOptionalMemberAccess=false, reportGeneralTypeIssues=false
"""
Sitanggang Private Trading Journal Backend
- Supports local PostgreSQL 18 (auto-creates database & tables, visible in pgAdmin 4)
- Automatic zero-config SQLite fallback (journal_data.db) if PostgreSQL isn't configured yet
- Strictly single-owner authentication: ONLY account 'sitanggang'
- Local screenshot storage in journal_uploads/
"""
import base64
import hashlib
import hmac
import importlib
import os
import re
import secrets
import sqlite3
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Header, HTTPException, Query  # type: ignore
from fastapi.responses import FileResponse  # type: ignore
from pydantic import BaseModel  # type: ignore

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_PATH = os.path.join(BASE_DIR, ".env")
SQLITE_PATH = os.path.join(BASE_DIR, "journal_data.db")
UPLOAD_DIR = os.path.join(BASE_DIR, "journal_uploads")
os.makedirs(UPLOAD_DIR, exist_ok=True)

OWNER_USERNAME = "sitanggang"
WIB_TZ = timezone(timedelta(hours=7))

# Detect installed PostgreSQL Python driver (psycopg v3 or psycopg2)
_PG_DRIVER_NAME: Optional[str] = None
_PG_MOD: Any = None
for _cand in ("psycopg", "psycopg2"):
    try:
        _PG_MOD = importlib.import_module(_cand)
        _PG_DRIVER_NAME = _cand
        break
    except ImportError:
        continue

router = APIRouter(prefix="/api/journal", tags=["journal"])
backtest_router = APIRouter(prefix="/api/backtest", tags=["backtest"])


def _now_wib_str() -> str:
    return datetime.now(WIB_TZ).strftime("%Y-%m-%d %H:%M")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_env_file() -> Dict[str, str]:
    data: Dict[str, str] = {}
    if not os.path.isfile(ENV_PATH):
        return data
    try:
        with open(ENV_PATH, "r", encoding="utf-8") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k:
                    data[k] = v
    except Exception:
        pass
    return data


def _save_env_values(updates: Dict[str, str]) -> None:
    existing_lines: List[str] = []
    if os.path.isfile(ENV_PATH):
        try:
            with open(ENV_PATH, "r", encoding="utf-8") as f:
                existing_lines = f.read().splitlines()
        except Exception:
            existing_lines = []

    seen = set()
    new_lines: List[str] = []
    for line in existing_lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            new_lines.append(line)
            continue
        k = stripped.split("=", 1)[0].strip()
        if k in updates:
            val = str(updates[k]).replace("\r", "").replace("\n", "")
            new_lines.append(f"{k}={val}")
            seen.add(k)
        else:
            new_lines.append(line)

    for k, v in updates.items():
        if k not in seen:
            val = str(v).replace("\r", "").replace("\n", "")
            new_lines.append(f"{k}={val}")

    with open(ENV_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(new_lines) + "\n")


def _hash_password(password: str, salt_hex: Optional[str] = None) -> str:
    salt = salt_hex or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120000)
    return f"pbkdf2_sha256${salt}${dk.hex()}"


def _verify_password(password: str, stored_hash: str) -> bool:
    try:
        parts = stored_hash.split("$")
        if len(parts) != 3 or parts[0] != "pbkdf2_sha256":
            return False
        expected = _hash_password(password, parts[1])
        return hmac.compare_digest(expected, stored_hash)
    except Exception:
        return False


def _sanitize_pg_identifier(name: str, fallback: str = "sitanggang_jurnal") -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", (name or "").strip())
    if not cleaned or cleaned[0].isdigit():
        return fallback
    return cleaned[:60].lower()


def _save_data_url_image(data_url: Optional[str]) -> str:
    if not data_url:
        return ""
    raw = str(data_url).strip()
    m = re.match(r"^data:image/(png|jpeg|jpg|webp|gif);base64,(.+)$", raw, re.DOTALL | re.IGNORECASE)
    if not m:
        raise HTTPException(status_code=400, detail="Format gambar tidak valid (harus PNG/JPG/WebP).")
    ext = m.group(1).lower()
    if ext == "jpeg":
        ext = "jpg"
    try:
        img_bytes = base64.b64decode(m.group(2), validate=False)
    except Exception:
        raise HTTPException(status_code=400, detail="Data gambar base64 rusak.")
    if len(img_bytes) > 12 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="Ukuran gambar melebihi batas 12 MB.")
    if len(img_bytes) < 32:
        raise HTTPException(status_code=400, detail="Gambar kosong atau terlalu kecil.")

    stamp = datetime.now(WIB_TZ).strftime("%Y%m%d_%H%M%S")
    fname = f"jrn_{stamp}_{uuid.uuid4().hex[:8]}.{ext}"
    out_path = os.path.join(UPLOAD_DIR, fname)
    with open(out_path, "wb") as f:
        f.write(img_bytes)
    return fname


def _delete_image_file(fname: Optional[str]) -> None:
    if not fname:
        return
    clean = os.path.basename(str(fname).strip())
    if not clean or not re.match(r"^[a-zA-Z0-9_.-]+$", clean):
        return
    p = os.path.join(UPLOAD_DIR, clean)
    try:
        if os.path.isfile(p):
            os.remove(p)
    except Exception:
        pass


class JournalDBManager:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.engine: str = "sqlite"  # "postgres" or "sqlite"
        self.last_pg_error: str = ""
        self.pg_version: str = ""
        self.cfg: Dict[str, Any] = self._load_config()
        self._init_active_backend()

    def _load_config(self) -> Dict[str, Any]:
        env_file = _parse_env_file()

        def _get(key: str, default: str = "") -> str:
            if key in env_file and env_file[key] != "":
                return env_file[key]
            return os.environ.get(key, default)

        port_raw = _get("PGPORT", "5432")
        try:
            port_val = int(port_raw)
        except Exception:
            port_val = 5432

        return {
            "mode": (_get("JOURNAL_DB_MODE", "auto") or "auto").lower(),
            "host": _get("PGHOST", "localhost") or "localhost",
            "port": port_val,
            "database": _sanitize_pg_identifier(_get("PGDATABASE", "sitanggang_jurnal")),
            "user": _get("PGUSER", "postgres") or "postgres",
            "password": _get("PGPASSWORD", ""),
        }

    def _open_pg_conn(self, dbname: Optional[str] = None):
        if _PG_MOD is None:
            raise RuntimeError("Driver PostgreSQL Python belum terpasang (jalankan: pip install psycopg2-binary).")
        target_db = dbname or self.cfg["database"]
        kwargs: Dict[str, Any] = {
            "host": self.cfg["host"],
            "port": int(self.cfg["port"]),
            "dbname": target_db,
            "user": self.cfg["user"],
            "password": self.cfg["password"],
            "connect_timeout": 4,
        }
        return _PG_MOD.connect(**kwargs)

    def _ensure_postgres_database(self) -> None:
        target_db = _sanitize_pg_identifier(self.cfg["database"])
        self.cfg["database"] = target_db
        try:
            conn = self._open_pg_conn(target_db)
            conn.close()
            return
        except Exception as err:
            err_s = str(err).lower()
            # Only attempt CREATE DATABASE when target database doesn't exist
            if "does not exist" not in err_s and "3d000" not in err_s:
                raise

        maint_conn = self._open_pg_conn("postgres")
        try:
            maint_conn.autocommit = True
            cur = maint_conn.cursor()
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target_db,))
            exists = cur.fetchone()
            if not exists:
                cur.execute(f'CREATE DATABASE "{target_db}"')
            cur.close()
        finally:
            maint_conn.close()

    def _open_sqlite_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(SQLITE_PATH, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def _connect(self):
        if self.engine == "postgres":
            return self._open_pg_conn(self.cfg["database"])
        return self._open_sqlite_conn()

    def _sql(self, query: str) -> str:
        # Convert %s placeholders to ? for sqlite
        if self.engine == "sqlite":
            return query.replace("%s", "?")
        return query

    def _fetchall_dict(self, cur) -> List[Dict[str, Any]]:
        cols = [d[0] for d in (cur.description or [])]
        rows = cur.fetchall()
        out: List[Dict[str, Any]] = []
        for r in rows:
            if isinstance(r, sqlite3.Row):
                out.append(dict(r))
            else:
                out.append({cols[i]: r[i] for i in range(len(cols))})
        return out

    def _fetchone_dict(self, cur) -> Optional[Dict[str, Any]]:
        rows = self._fetchall_dict(cur)
        return rows[0] if rows else None

    def _ensure_schema(self) -> None:
        conn = self._connect()
        try:
            cur = conn.cursor()
            if self.engine == "postgres":
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_owner (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        username TEXT UNIQUE NOT NULL,
                        password_hash TEXT NOT NULL,
                        is_default_pass INTEGER NOT NULL DEFAULT 0,
                        updated_at TEXT NOT NULL
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_sessions (
                        token TEXT PRIMARY KEY,
                        username TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        expires_at TEXT NOT NULL
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_paths (
                        id SERIAL PRIMARY KEY,
                        name TEXT NOT NULL,
                        description TEXT NOT NULL DEFAULT '',
                        color TEXT NOT NULL DEFAULT '#6b73ea',
                        created_at TEXT NOT NULL
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_entries (
                        id SERIAL PRIMARY KEY,
                        path_id INTEGER NOT NULL REFERENCES journal_paths(id) ON DELETE CASCADE,
                        owner_username TEXT NOT NULL DEFAULT 'sitanggang',
                        result TEXT NOT NULL,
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
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_settings (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        starting_capital DOUBLE PRECISION NOT NULL DEFAULT 1000,
                        auto_journal_tp INTEGER NOT NULL DEFAULT 1,
                        auto_journal_sl INTEGER NOT NULL DEFAULT 0,
                        auto_path_id INTEGER NOT NULL DEFAULT 0,
                        updated_at TEXT NOT NULL
                    )
                """)
                # Safe online migration for existing PostgreSQL 18 tables
                for col_ddl in (
                    "lot DOUBLE PRECISION NOT NULL DEFAULT 0",
                    "entry_price DOUBLE PRECISION NOT NULL DEFAULT 0",
                    "exit_price DOUBLE PRECISION NOT NULL DEFAULT 0",
                    "tp_price DOUBLE PRECISION NOT NULL DEFAULT 0",
                    "sl_price DOUBLE PRECISION NOT NULL DEFAULT 0",
                    "source TEXT NOT NULL DEFAULT 'MANUAL'",
                    "mt5_ticket TEXT NOT NULL DEFAULT ''",
                ):
                    cur.execute(f"ALTER TABLE journal_entries ADD COLUMN IF NOT EXISTS {col_ddl}")
                cur.execute("""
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
                    )
                """)
                cur.execute("""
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
                    )
                """)
                cur.execute("SELECT version()")
                ver_row = cur.fetchone()
                if ver_row:
                    m = re.search(r"PostgreSQL\s+[\d.]+", str(ver_row[0]))
                    self.pg_version = m.group(0) if m else "PostgreSQL"
            else:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_owner (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        username TEXT UNIQUE NOT NULL,
                        password_hash TEXT NOT NULL,
                        is_default_pass INTEGER NOT NULL DEFAULT 0,
                        updated_at TEXT NOT NULL
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_sessions (
                        token TEXT PRIMARY KEY,
                        username TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        expires_at TEXT NOT NULL
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_paths (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        name TEXT NOT NULL,
                        description TEXT NOT NULL DEFAULT '',
                        color TEXT NOT NULL DEFAULT '#6b73ea',
                        created_at TEXT NOT NULL
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_entries (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        path_id INTEGER NOT NULL REFERENCES journal_paths(id) ON DELETE CASCADE,
                        owner_username TEXT NOT NULL DEFAULT 'sitanggang',
                        result TEXT NOT NULL,
                        amount REAL NOT NULL DEFAULT 0,
                        pips REAL NOT NULL DEFAULT 0,
                        symbol TEXT NOT NULL DEFAULT 'XAUUSD',
                        direction TEXT NOT NULL DEFAULT 'BUY',
                        note TEXT NOT NULL DEFAULT '',
                        image_path TEXT NOT NULL DEFAULT '',
                        trade_date TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        lot REAL NOT NULL DEFAULT 0,
                        entry_price REAL NOT NULL DEFAULT 0,
                        exit_price REAL NOT NULL DEFAULT 0,
                        tp_price REAL NOT NULL DEFAULT 0,
                        sl_price REAL NOT NULL DEFAULT 0,
                        source TEXT NOT NULL DEFAULT 'MANUAL',
                        mt5_ticket TEXT NOT NULL DEFAULT ''
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS journal_settings (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        starting_capital REAL NOT NULL DEFAULT 1000,
                        auto_journal_tp INTEGER NOT NULL DEFAULT 1,
                        auto_journal_sl INTEGER NOT NULL DEFAULT 0,
                        auto_path_id INTEGER NOT NULL DEFAULT 0,
                        updated_at TEXT NOT NULL
                    )
                """)
                cur.execute("PRAGMA table_info(journal_entries)")
                existing_cols = {str(r[1]) for r in cur.fetchall()}
                for cname, cddl in (
                    ("lot", "REAL NOT NULL DEFAULT 0"),
                    ("entry_price", "REAL NOT NULL DEFAULT 0"),
                    ("exit_price", "REAL NOT NULL DEFAULT 0"),
                    ("tp_price", "REAL NOT NULL DEFAULT 0"),
                    ("sl_price", "REAL NOT NULL DEFAULT 0"),
                    ("source", "TEXT NOT NULL DEFAULT 'MANUAL'"),
                    ("mt5_ticket", "TEXT NOT NULL DEFAULT ''"),
                ):
                    if cname not in existing_cols:
                        cur.execute(f"ALTER TABLE journal_entries ADD COLUMN {cname} {cddl}")
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS backtest_sessions (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        owner_username TEXT NOT NULL DEFAULT 'sitanggang',
                        session_name TEXT NOT NULL,
                        method_name TEXT NOT NULL,
                        starting_balance REAL NOT NULL DEFAULT 1000,
                        current_balance REAL NOT NULL DEFAULT 1000,
                        timeframe TEXT NOT NULL DEFAULT 'H1',
                        timeline_mode TEXT NOT NULL DEFAULT 'MONTH',
                        timeline_label TEXT NOT NULL DEFAULT '',
                        start_ts INTEGER NOT NULL DEFAULT 0,
                        end_ts INTEGER NOT NULL DEFAULT 0,
                        status TEXT NOT NULL DEFAULT 'ACTIVE',
                        notes TEXT NOT NULL DEFAULT '',
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS backtest_trades (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        session_id INTEGER NOT NULL REFERENCES backtest_sessions(id) ON DELETE CASCADE,
                        action TEXT NOT NULL,
                        lot REAL NOT NULL DEFAULT 0.1,
                        entry_price REAL NOT NULL DEFAULT 0,
                        exit_price REAL NOT NULL DEFAULT 0,
                        sl_price REAL NOT NULL DEFAULT 0,
                        tp_price REAL NOT NULL DEFAULT 0,
                        pips REAL NOT NULL DEFAULT 0,
                        pnl REAL NOT NULL DEFAULT 0,
                        result TEXT NOT NULL,
                        close_reason TEXT NOT NULL DEFAULT 'CLOSED',
                        entry_time TEXT NOT NULL DEFAULT '',
                        exit_time TEXT NOT NULL DEFAULT '',
                        note TEXT NOT NULL DEFAULT '',
                        created_at TEXT NOT NULL
                    )
                """)

            # Seed default settings row
            cur.execute(self._sql("SELECT id FROM journal_settings WHERE id = %s"), (1,))
            if cur.fetchone() is None:
                cur.execute(
                    self._sql("INSERT INTO journal_settings (id, starting_capital, auto_journal_tp, auto_journal_sl, auto_path_id, updated_at) VALUES (%s, %s, %s, %s, %s, %s)"),
                    (1, 1000.0, 1, 0, 0, _now_iso()),
                )

            # Seed default paths if empty
            cur.execute("SELECT COUNT(*) FROM journal_paths")
            cnt_row = cur.fetchone()
            cnt = int(cnt_row[0]) if cnt_row else 0
            if cnt == 0:
                now_iso = _now_iso()
                cur.execute(
                    self._sql("INSERT INTO journal_paths (name, description, color, created_at) VALUES (%s, %s, %s, %s)"),
                    ("Harian XAUUSD", "History trade harian utama Sitanggang", "#6b73ea", now_iso),
                )
                cur.execute(
                    self._sql("INSERT INTO journal_paths (name, description, color, created_at) VALUES (%s, %s, %s, %s)"),
                    ("News Sniper", "Eksekusi khusus rilis CPI / NFP / FOMC", "#e8a76c", now_iso),
                )
                cur.execute(
                    self._sql("INSERT INTO journal_paths (name, description, color, created_at) VALUES (%s, %s, %s, %s)"),
                    ("Auto Pasar (TP)", "Tercatat otomatis saat posisi Pasar menyentuh TP", "#10b981", now_iso),
                )
            conn.commit()
            cur.close()
        finally:
            conn.close()

    def _init_active_backend(self) -> None:
        with self.lock:
            mode = self.cfg.get("mode", "auto")
            self.last_pg_error = ""
            self.pg_version = ""

            if _PG_MOD is not None and (mode == "postgres" or (mode == "auto" and bool(self.cfg.get("password")))):
                # Only attempt PostgreSQL on boot when explicitly set to postgres or PGPASSWORD is configured
                try:
                    self._ensure_postgres_database()
                    self.engine = "postgres"
                    self._ensure_schema()
                    return
                except Exception as err:
                    self.last_pg_error = str(err).strip()
                    if mode == "postgres":
                        # Still fall back safely to sqlite so app never crashes, while reporting exact error
                        self.engine = "sqlite"
                        self._ensure_schema()
                        return
            elif mode == "postgres" and _PG_MOD is None:
                self.last_pg_error = "Driver psycopg2/psycopg belum terpasang. Jalankan: pip install psycopg2-binary"

            self.engine = "sqlite"
            self._ensure_schema()

    def get_sqlite_counts(self) -> Dict[str, int]:
        if not os.path.isfile(SQLITE_PATH):
            return {"paths": 0, "entries": 0}
        try:
            conn = self._open_sqlite_conn()
            try:
                c1 = conn.execute("SELECT COUNT(*) FROM journal_paths").fetchone()[0]
                c2 = conn.execute("SELECT COUNT(*) FROM journal_entries").fetchone()[0]
                return {"paths": int(c1), "entries": int(c2)}
            finally:
                conn.close()
        except Exception:
            return {"paths": 0, "entries": 0}

    def get_db_info(self) -> Dict[str, Any]:
        with self.lock:
            sq = self.get_sqlite_counts()
            return {
                "engine": self.engine,
                "engine_label": self.pg_version if self.engine == "postgres" else "SQLite Lokal",
                "connected_postgres": self.engine == "postgres",
                "driver_available": _PG_DRIVER_NAME is not None,
                "driver_name": _PG_DRIVER_NAME or "",
                "mode": self.cfg.get("mode", "auto"),
                "host": self.cfg.get("host", "localhost"),
                "port": int(self.cfg.get("port", 5432)),
                "database": self.cfg.get("database", "sitanggang_jurnal"),
                "user": self.cfg.get("user", "postgres"),
                "has_password": bool(self.cfg.get("password")),
                "error": self.last_pg_error,
                "sqlite_entries_count": sq["entries"],
                "sqlite_paths_count": sq["paths"],
            }

    def configure_db(
        self,
        mode: str,
        host: str,
        port: int,
        database: str,
        user: str,
        password: Optional[str],
        active_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        with self.lock:
            # Snapshot owner & active session from current backend before switching
            carry_owner = None
            carry_session = None
            if active_token:
                try:
                    c_old = self._connect()
                    cur_old = c_old.cursor()
                    cur_old.execute(self._sql("SELECT id, username, password_hash, is_default_pass, updated_at FROM journal_owner WHERE id = %s"), (1,))
                    carry_owner = self._fetchone_dict(cur_old)
                    cur_old.execute(self._sql("SELECT token, username, created_at, expires_at FROM journal_sessions WHERE token = %s"), (str(active_token).strip(),))
                    carry_session = self._fetchone_dict(cur_old)
                    cur_old.close()
                    c_old.close()
                except Exception:
                    carry_owner = None
                    carry_session = None

            mode_clean = mode.lower().strip() if mode else "auto"
            if mode_clean not in ("auto", "postgres", "sqlite"):
                mode_clean = "auto"
            db_clean = _sanitize_pg_identifier(database or "sitanggang_jurnal")
            new_pw = self.cfg.get("password", "") if (password is None or password == "__KEEP__") else str(password)

            self.cfg = {
                "mode": mode_clean,
                "host": (host or "localhost").strip(),
                "port": max(1, min(65535, int(port or 5432))),
                "database": db_clean,
                "user": (user or "postgres").strip(),
                "password": new_pw,
            }
            _save_env_values({
                "JOURNAL_DB_MODE": self.cfg["mode"],
                "PGHOST": self.cfg["host"],
                "PGPORT": str(self.cfg["port"]),
                "PGDATABASE": self.cfg["database"],
                "PGUSER": self.cfg["user"],
                "PGPASSWORD": self.cfg["password"],
            })
            self._init_active_backend()

            # Carry over Sitanggang owner & session into new backend if empty so user isn't logged out
            if carry_owner:
                try:
                    c_new = self._connect()
                    cur_new = c_new.cursor()
                    cur_new.execute(self._sql("SELECT id FROM journal_owner WHERE id = %s"), (1,))
                    if cur_new.fetchone() is None:
                        cur_new.execute(
                            self._sql("INSERT INTO journal_owner (id, username, password_hash, is_default_pass, updated_at) VALUES (%s, %s, %s, %s, %s)"),
                            (1, OWNER_USERNAME, carry_owner["password_hash"], int(carry_owner.get("is_default_pass", 0)), carry_owner["updated_at"]),
                        )
                    if carry_session:
                        cur_new.execute(self._sql("SELECT token FROM journal_sessions WHERE token = %s"), (carry_session["token"],))
                        if cur_new.fetchone() is None:
                            cur_new.execute(
                                self._sql("INSERT INTO journal_sessions (token, username, created_at, expires_at) VALUES (%s, %s, %s, %s)"),
                                (carry_session["token"], OWNER_USERNAME, carry_session["created_at"], carry_session["expires_at"]),
                            )
                    c_new.commit()
                    cur_new.close()
                    c_new.close()
                except Exception:
                    pass
            return self.get_db_info()

    def migrate_sqlite_to_postgres(self) -> Dict[str, Any]:
        with self.lock:
            if self.engine != "postgres":
                raise HTTPException(status_code=400, detail="Hubungkan PostgreSQL 18 terlebih dahulu sebelum migrasi.")
            if not os.path.isfile(SQLITE_PATH):
                return {"migrated_paths": 0, "migrated_entries": 0, "message": "Tidak ada file SQLite lokal untuk dimigrasi."}

            sq_conn = self._open_sqlite_conn()
            pg_conn = self._connect()
            migrated_paths = 0
            migrated_entries = 0
            try:
                sq_cur = sq_conn.cursor()
                pg_cur = pg_conn.cursor()

                # Copy owner account if PG doesn't have one yet
                pg_cur.execute("SELECT COUNT(*) FROM journal_owner")
                if int(pg_cur.fetchone()[0]) == 0:
                    sq_owner = sq_cur.execute("SELECT id, username, password_hash, is_default_pass, updated_at FROM journal_owner WHERE id = 1").fetchone()
                    if sq_owner:
                        pg_cur.execute(
                            "INSERT INTO journal_owner (id, username, password_hash, is_default_pass, updated_at) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                            (1, OWNER_USERNAME, sq_owner["password_hash"], int(sq_owner["is_default_pass"]), sq_owner["updated_at"]),
                        )

                # Map existing PG path names -> id
                pg_cur.execute("SELECT id, name FROM journal_paths")
                pg_paths_by_name = {str(r[1]).strip().lower(): int(r[0]) for r in pg_cur.fetchall()}

                sq_paths = sq_cur.execute("SELECT id, name, description, color, created_at FROM journal_paths ORDER BY id ASC").fetchall()
                id_map: Dict[int, int] = {}
                for p in sq_paths:
                    key = str(p["name"]).strip().lower()
                    if key in pg_paths_by_name:
                        id_map[int(p["id"])] = pg_paths_by_name[key]
                    else:
                        pg_cur.execute(
                            "INSERT INTO journal_paths (name, description, color, created_at) VALUES (%s, %s, %s, %s) RETURNING id",
                            (p["name"], p["description"], p["color"], p["created_at"]),
                        )
                        new_pid = int(pg_cur.fetchone()[0])
                        id_map[int(p["id"])] = new_pid
                        pg_paths_by_name[key] = new_pid
                        migrated_paths += 1

                # Avoid duplicating entries with same created_at + amount + result
                pg_cur.execute("SELECT created_at, result, amount, image_path FROM journal_entries")
                existing_sigs = {(str(r[0]), str(r[1]), round(float(r[2]), 2), str(r[3])) for r in pg_cur.fetchall()}

                sq_entries = sq_cur.execute("SELECT * FROM journal_entries ORDER BY id ASC").fetchall()
                for e in sq_entries:
                    sig = (str(e["created_at"]), str(e["result"]), round(float(e["amount"]), 2), str(e["image_path"]))
                    if sig in existing_sigs:
                        continue
                    target_pid = id_map.get(int(e["path_id"]))
                    if not target_pid:
                        continue
                    pg_cur.execute(
                        """INSERT INTO journal_entries
                           (path_id, owner_username, result, amount, pips, symbol, direction, note, image_path, trade_date, created_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (
                            target_pid,
                            OWNER_USERNAME,
                            e["result"],
                            float(e["amount"]),
                            float(e["pips"] or 0.0),
                            e["symbol"] or "XAUUSD",
                            e["direction"] or "BUY",
                            e["note"] or "",
                            e["image_path"] or "",
                            e["trade_date"],
                            e["created_at"],
                        ),
                    )
                    existing_sigs.add(sig)
                    migrated_entries += 1

                pg_conn.commit()
                pg_cur.close()
                return {
                    "migrated_paths": migrated_paths,
                    "migrated_entries": migrated_entries,
                    "message": f"Migrasi selesai: {migrated_paths} path baru & {migrated_entries} riwayat trade masuk ke PostgreSQL 18.",
                }
            finally:
                sq_conn.close()
                pg_conn.close()

    # ---------------------- AUTH (STRICTLY SITANGGANG ONLY) ----------------------
    def needs_owner_setup(self) -> bool:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT id FROM journal_owner WHERE id = %s"), (1,))
                row = cur.fetchone()
                cur.close()
                return row is None
            finally:
                conn.close()

    def setup_owner_password(self, username: str, password: str) -> str:
        if (username or "").strip().lower() != OWNER_USERNAME:
            raise HTTPException(status_code=403, detail="Jurnal ini eksklusif hanya untuk akun sitanggang.")
        pw = (password or "").strip()
        if len(pw) < 4:
            raise HTTPException(status_code=400, detail="Password minimal 4 karakter.")

        with self.lock:
            if not self.needs_owner_setup():
                raise HTTPException(status_code=400, detail="Akun sitanggang sudah aktif. Silakan langsung login.")
            pw_hash = _hash_password(pw)
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    self._sql("INSERT INTO journal_owner (id, username, password_hash, is_default_pass, updated_at) VALUES (%s, %s, %s, %s, %s)"),
                    (1, OWNER_USERNAME, pw_hash, 0, _now_iso()),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()
            return self._create_session()

    def login_owner(self, username: str, password: str) -> str:
        if (username or "").strip().lower() != OWNER_USERNAME:
            raise HTTPException(status_code=403, detail="Akses ditolak: hanya akun sitanggang yang diizinkan.")
        pw = (password or "").strip()
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT password_hash FROM journal_owner WHERE id = %s AND username = %s"), (1, OWNER_USERNAME))
                row = self._fetchone_dict(cur)
                cur.close()
            finally:
                conn.close()
            if not row:
                raise HTTPException(status_code=400, detail="Password sitanggang belum dibuat. Buat password terlebih dahulu.")
            if not _verify_password(pw, str(row["password_hash"])):
                raise HTTPException(status_code=401, detail="Password sitanggang salah.")
            return self._create_session()

    def _create_session(self) -> str:
        token = secrets.token_urlsafe(32)
        now = datetime.now(timezone.utc)
        exp = now + timedelta(days=30)
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    self._sql("INSERT INTO journal_sessions (token, username, created_at, expires_at) VALUES (%s, %s, %s, %s)"),
                    (token, OWNER_USERNAME, now.isoformat(), exp.isoformat()),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()
        return token

    def verify_session(self, token: Optional[str]) -> bool:
        if not token:
            return False
        t = str(token).strip()
        if not t:
            return False
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT username, expires_at FROM journal_sessions WHERE token = %s"), (t,))
                row = self._fetchone_dict(cur)
                cur.close()
            finally:
                conn.close()
            if not row or row.get("username") != OWNER_USERNAME:
                return False
            try:
                exp = datetime.fromisoformat(str(row["expires_at"]))
                if exp < datetime.now(timezone.utc):
                    self.logout_session(t)
                    return False
            except Exception:
                pass
            return True

    def logout_session(self, token: Optional[str]) -> None:
        if not token:
            return
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("DELETE FROM journal_sessions WHERE token = %s"), (str(token).strip(),))
                conn.commit()
                cur.close()
            finally:
                conn.close()

    def change_password(self, old_password: str, new_password: str) -> None:
        new_pw = (new_password or "").strip()
        if len(new_pw) < 4:
            raise HTTPException(status_code=400, detail="Password baru minimal 4 karakter.")
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT password_hash FROM journal_owner WHERE id = %s"), (1,))
                row = self._fetchone_dict(cur)
                if not row or not _verify_password((old_password or "").strip(), str(row["password_hash"])):
                    cur.close()
                    raise HTTPException(status_code=401, detail="Password lama tidak cocok.")
                new_hash = _hash_password(new_pw)
                cur.execute(
                    self._sql("UPDATE journal_owner SET password_hash = %s, is_default_pass = 0, updated_at = %s WHERE id = %s"),
                    (new_hash, _now_iso(), 1),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()

    # ---------------------- PATHS (HISTORY FOLDERS) ----------------------
    def list_paths(self) -> List[Dict[str, Any]]:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute("SELECT id, name, description, color, created_at FROM journal_paths ORDER BY id ASC")
                paths = self._fetchall_dict(cur)
                cur.execute("SELECT path_id, result, amount FROM journal_entries")
                entries = self._fetchall_dict(cur)
                cur.close()
            finally:
                conn.close()

            stats_map: Dict[int, Dict[str, Any]] = {}
            for e in entries:
                pid = int(e["path_id"])
                st = stats_map.setdefault(pid, {"total": 0, "wins": 0, "loses": 0, "bes": 0, "win_total": 0.0, "lose_total": 0.0, "net_pnl": 0.0})
                st["total"] += 1
                res = str(e["result"]).upper()
                amt = float(e["amount"] or 0.0)
                st["net_pnl"] += amt
                if res == "WIN":
                    st["wins"] += 1
                    st["win_total"] += abs(amt)
                elif res == "LOSE":
                    st["loses"] += 1
                    st["lose_total"] += abs(amt)
                else:
                    st["bes"] += 1

            out: List[Dict[str, Any]] = []
            for p in paths:
                pid = int(p["id"])
                st = stats_map.get(pid, {"total": 0, "wins": 0, "loses": 0, "bes": 0, "win_total": 0.0, "lose_total": 0.0, "net_pnl": 0.0})
                decided = st["wins"] + st["loses"]
                wr = round((st["wins"] / decided) * 100.0, 1) if decided > 0 else 0.0
                out.append({
                    **p,
                    "id": pid,
                    "total": st["total"],
                    "wins": st["wins"],
                    "loses": st["loses"],
                    "bes": st["bes"],
                    "win_total": round(st["win_total"], 2),
                    "lose_total": round(st["lose_total"], 2),
                    "net_pnl": round(st["net_pnl"], 2),
                    "win_rate": wr,
                })
            return out

    def create_path(self, name: str, description: str = "", color: str = "#6b73ea") -> Dict[str, Any]:
        clean_name = (name or "").strip()[:60]
        if not clean_name:
            raise HTTPException(status_code=400, detail="Nama path tidak boleh kosong.")
        clean_desc = (description or "").strip()[:180]
        clean_col = color if re.match(r"^#[0-9a-fA-F]{6}$", (color or "").strip()) else "#6b73ea"
        now_iso = _now_iso()

        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                if self.engine == "postgres":
                    cur.execute(
                        "INSERT INTO journal_paths (name, description, color, created_at) VALUES (%s, %s, %s, %s) RETURNING id",
                        (clean_name, clean_desc, clean_col, now_iso),
                    )
                    new_id = int(cur.fetchone()[0])
                else:
                    cur.execute(
                        "INSERT INTO journal_paths (name, description, color, created_at) VALUES (?, ?, ?, ?)",
                        (clean_name, clean_desc, clean_col, now_iso),
                    )
                    new_id = int(cur.lastrowid)
                conn.commit()
                cur.close()
            finally:
                conn.close()

        return {
            "id": new_id,
            "name": clean_name,
            "description": clean_desc,
            "color": clean_col,
            "created_at": now_iso,
            "total": 0,
            "wins": 0,
            "loses": 0,
            "bes": 0,
            "win_total": 0.0,
            "lose_total": 0.0,
            "net_pnl": 0.0,
            "win_rate": 0.0,
        }

    def delete_path(self, path_id: int) -> None:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT image_path FROM journal_entries WHERE path_id = %s"), (path_id,))
                imgs = [str(r[0]) for r in cur.fetchall() if r[0]]
                cur.execute(self._sql("DELETE FROM journal_paths WHERE id = %s"), (path_id,))
                conn.commit()
                cur.close()
            finally:
                conn.close()
            for f in imgs:
                _delete_image_file(f)

    # ---------------------- SETTINGS & AUTO-PATH ----------------------
    def get_settings(self) -> Dict[str, Any]:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT starting_capital, auto_journal_tp, auto_journal_sl, auto_path_id, updated_at FROM journal_settings WHERE id = %s"), (1,))
                row = self._fetchone_dict(cur)
                cur.close()
            finally:
                conn.close()
        if not row:
            return {"starting_capital": 1000.0, "auto_journal_tp": True, "auto_journal_sl": False, "auto_path_id": 0}
        return {
            "starting_capital": max(1.0, round(float(row.get("starting_capital") or 1000.0), 2)),
            "auto_journal_tp": bool(int(row.get("auto_journal_tp", 1))),
            "auto_journal_sl": bool(int(row.get("auto_journal_sl", 0))),
            "auto_path_id": int(row.get("auto_path_id") or 0),
        }

    def update_settings(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        cur_cfg = self.get_settings()
        cap = max(1.0, round(float(payload["starting_capital"]), 2)) if payload.get("starting_capital") is not None else cur_cfg["starting_capital"]
        auto_tp = 1 if (bool(payload["auto_journal_tp"]) if payload.get("auto_journal_tp") is not None else cur_cfg["auto_journal_tp"]) else 0
        auto_sl = 1 if (bool(payload["auto_journal_sl"]) if payload.get("auto_journal_sl") is not None else cur_cfg["auto_journal_sl"]) else 0
        auto_pid = max(0, int(payload["auto_path_id"])) if payload.get("auto_path_id") is not None else cur_cfg["auto_path_id"]
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    self._sql("UPDATE journal_settings SET starting_capital = %s, auto_journal_tp = %s, auto_journal_sl = %s, auto_path_id = %s, updated_at = %s WHERE id = %s"),
                    (cap, auto_tp, auto_sl, auto_pid, _now_iso(), 1),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()
        return self.get_settings()

    def ensure_auto_pasar_path(self) -> int:
        st = self.get_settings()
        if st["auto_path_id"] > 0:
            with self.lock:
                conn = self._connect()
                try:
                    cur = conn.cursor()
                    cur.execute(self._sql("SELECT id FROM journal_paths WHERE id = %s"), (st["auto_path_id"],))
                    r = cur.fetchone()
                    cur.close()
                    if r:
                        return int(r[0])
                finally:
                    conn.close()
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute("SELECT id, name FROM journal_paths ORDER BY id ASC")
                rows = cur.fetchall()
                for r in rows:
                    if str(r[1]).strip().lower() in ("auto pasar (tp)", "auto pasar", "auto tp"):
                        cur.close()
                        return int(r[0])
                cur.close()
            finally:
                conn.close()
        created = self.create_path("Auto Pasar (TP)", "Tercatat otomatis saat posisi Pasar menyentuh TP", "#10b981")
        return int(created["id"])

    # ---------------------- JOURNAL ENTRIES ----------------------
    def _normalize_entry_row(self, e: Dict[str, Any]) -> Dict[str, Any]:
        e["id"] = int(e["id"])
        e["path_id"] = int(e["path_id"])
        e["amount"] = round(float(e.get("amount") or 0.0), 2)
        e["pips"] = round(float(e.get("pips") or 0.0), 1)
        e["lot"] = round(float(e.get("lot") or 0.0), 2)
        e["entry_price"] = round(float(e.get("entry_price") or 0.0), 2)
        e["exit_price"] = round(float(e.get("exit_price") or 0.0), 2)
        e["tp_price"] = round(float(e.get("tp_price") or 0.0), 2)
        e["sl_price"] = round(float(e.get("sl_price") or 0.0), 2)
        e["source"] = str(e.get("source") or "MANUAL")
        e["mt5_ticket"] = str(e.get("mt5_ticket") or "")
        e["image_url"] = f"/api/journal/images/{e['image_path']}" if e.get("image_path") else ""
        return e

    def list_entries(self, path_id: Optional[int] = None, result_filter: str = "ALL") -> Dict[str, Any]:
        rf = (result_filter or "ALL").upper().strip()
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                base_q = """
                    SELECT e.id, e.path_id, p.name AS path_name, p.color AS path_color,
                           e.owner_username, e.result, e.amount, e.pips, e.symbol,
                           e.direction, e.note, e.image_path, e.trade_date, e.created_at,
                           e.lot, e.entry_price, e.exit_price, e.tp_price, e.sl_price,
                           e.source, e.mt5_ticket
                    FROM journal_entries e
                    LEFT JOIN journal_paths p ON p.id = e.path_id
                """
                conds: List[str] = []
                params: List[Any] = []
                if path_id is not None and path_id > 0:
                    conds.append("e.path_id = %s")
                    params.append(int(path_id))
                if rf in ("WIN", "LOSE", "BE"):
                    conds.append("e.result = %s")
                    params.append(rf)
                if conds:
                    base_q += " WHERE " + " AND ".join(conds)
                base_q += " ORDER BY e.id DESC"
                cur.execute(self._sql(base_q), tuple(params))
                entries = self._fetchall_dict(cur)
                cur.close()
            finally:
                conn.close()

        wins = 0
        loses = 0
        bes = 0
        win_total = 0.0
        lose_total = 0.0
        net_pnl = 0.0

        for e in entries:
            self._normalize_entry_row(e)
            res = str(e["result"]).upper()
            net_pnl += e["amount"]
            if res == "WIN":
                wins += 1
                win_total += abs(e["amount"])
            elif res == "LOSE":
                loses += 1
                lose_total += abs(e["amount"])
            else:
                bes += 1

        decided = wins + loses
        win_rate = round((wins / decided) * 100.0, 1) if decided > 0 else 0.0
        return {
            "entries": entries,
            "summary": {
                "total": len(entries),
                "wins": wins,
                "loses": loses,
                "bes": bes,
                "win_total": round(win_total, 2),
                "lose_total": round(lose_total, 2),
                "net_pnl": round(net_pnl, 2),
                "win_rate": win_rate,
            },
        }

    def create_entry(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        result = str(payload.get("result", "WIN")).upper().strip()
        if result not in ("WIN", "LOSE", "BE"):
            result = "WIN"
        raw_amt = abs(float(payload.get("amount", 0.0) or 0.0))
        signed_amt = raw_amt if result == "WIN" else (-raw_amt if result == "LOSE" else 0.0)
        raw_pips = abs(float(payload.get("pips", 0.0) or 0.0))
        signed_pips = raw_pips if result == "WIN" else (-raw_pips if result == "LOSE" else 0.0)
        lot = max(0.0, round(float(payload.get("lot", 0.0) or 0.0), 2))
        entry_price = max(0.0, round(float(payload.get("entry_price", 0.0) or 0.0), 2))
        exit_price = max(0.0, round(float(payload.get("exit_price", 0.0) or 0.0), 2))
        tp_price = max(0.0, round(float(payload.get("tp_price", 0.0) or 0.0), 2))
        sl_price = max(0.0, round(float(payload.get("sl_price", 0.0) or 0.0), 2))
        source = (str(payload.get("source", "MANUAL") or "MANUAL").strip().upper())[:30]
        mt5_ticket = str(payload.get("mt5_ticket", "") or "").strip()[:48]
        symbol = (str(payload.get("symbol", "XAUUSD")).strip() or "XAUUSD")[:20].upper()
        direction = "SELL" if str(payload.get("direction", "BUY")).upper().strip() == "SELL" else "BUY"
        note = str(payload.get("note", "") or "").strip()[:1000]
        trade_date = str(payload.get("trade_date", "") or "").strip() or _now_wib_str()
        created_at = _now_iso()

        # Deduplicate auto-captured MT5/Sim tickets so the same TP never logs twice
        if mt5_ticket:
            with self.lock:
                conn = self._connect()
                try:
                    cur = conn.cursor()
                    cur.execute(self._sql("SELECT id FROM journal_entries WHERE mt5_ticket = %s LIMIT 1"), (mt5_ticket,))
                    dup = cur.fetchone()
                    cur.close()
                    if dup:
                        return self.get_entry_by_id(int(dup[0]))
                finally:
                    conn.close()

        image_fname = _save_data_url_image(payload.get("image_data_url"))

        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                pid = int(payload.get("path_id") or 0)
                if pid <= 0:
                    if source.startswith("AUTO_"):
                        pid = self.ensure_auto_pasar_path()
                    else:
                        cur.execute("SELECT id FROM journal_paths ORDER BY id ASC LIMIT 1")
                        r = cur.fetchone()
                        if not r:
                            raise HTTPException(status_code=400, detail="Buat minimal 1 Path terlebih dahulu.")
                        pid = int(r[0])

                if self.engine == "postgres":
                    cur.execute(
                        """INSERT INTO journal_entries
                           (path_id, owner_username, result, amount, pips, symbol, direction, note, image_path, trade_date, created_at,
                            lot, entry_price, exit_price, tp_price, sl_price, source, mt5_ticket)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
                        (pid, OWNER_USERNAME, result, signed_amt, signed_pips, symbol, direction, note, image_fname, trade_date, created_at,
                         lot, entry_price, exit_price, tp_price, sl_price, source, mt5_ticket),
                    )
                    new_id = int(cur.fetchone()[0])
                else:
                    cur.execute(
                        """INSERT INTO journal_entries
                           (path_id, owner_username, result, amount, pips, symbol, direction, note, image_path, trade_date, created_at,
                            lot, entry_price, exit_price, tp_price, sl_price, source, mt5_ticket)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (pid, OWNER_USERNAME, result, signed_amt, signed_pips, symbol, direction, note, image_fname, trade_date, created_at,
                         lot, entry_price, exit_price, tp_price, sl_price, source, mt5_ticket),
                    )
                    new_id = int(cur.lastrowid)
                conn.commit()
                cur.close()
            except Exception:
                _delete_image_file(image_fname)
                raise
            finally:
                conn.close()

        return self.get_entry_by_id(new_id)

    def get_entry_by_id(self, entry_id: int) -> Dict[str, Any]:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    self._sql("""
                        SELECT e.id, e.path_id, p.name AS path_name, p.color AS path_color,
                               e.owner_username, e.result, e.amount, e.pips, e.symbol,
                               e.direction, e.note, e.image_path, e.trade_date, e.created_at,
                               e.lot, e.entry_price, e.exit_price, e.tp_price, e.sl_price,
                               e.source, e.mt5_ticket
                        FROM journal_entries e
                        LEFT JOIN journal_paths p ON p.id = e.path_id
                        WHERE e.id = %s
                    """),
                    (int(entry_id),),
                )
                row = self._fetchone_dict(cur)
                cur.close()
            finally:
                conn.close()
        if not row:
            raise HTTPException(status_code=404, detail="Riwayat jurnal tidak ditemukan.")
        return self._normalize_entry_row(row)

    def update_entry(self, entry_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        existing = self.get_entry_by_id(entry_id)
        result = str(payload.get("result", existing["result"])).upper().strip()
        if result not in ("WIN", "LOSE", "BE"):
            result = existing["result"]
        raw_amt = abs(float(payload["amount"])) if payload.get("amount") is not None else abs(float(existing["amount"]))
        signed_amt = raw_amt if result == "WIN" else (-raw_amt if result == "LOSE" else 0.0)
        raw_pips = abs(float(payload["pips"])) if payload.get("pips") is not None else abs(float(existing["pips"]))
        signed_pips = raw_pips if result == "WIN" else (-raw_pips if result == "LOSE" else 0.0)
        lot = max(0.0, round(float(payload["lot"]), 2)) if payload.get("lot") is not None else existing["lot"]
        entry_price = max(0.0, round(float(payload["entry_price"]), 2)) if payload.get("entry_price") is not None else existing["entry_price"]
        exit_price = max(0.0, round(float(payload["exit_price"]), 2)) if payload.get("exit_price") is not None else existing["exit_price"]
        tp_price = max(0.0, round(float(payload["tp_price"]), 2)) if payload.get("tp_price") is not None else existing["tp_price"]
        sl_price = max(0.0, round(float(payload["sl_price"]), 2)) if payload.get("sl_price") is not None else existing["sl_price"]
        pid = int(payload.get("path_id") or existing["path_id"])
        symbol = (str(payload.get("symbol", existing["symbol"])).strip() or "XAUUSD")[:20].upper()
        direction = "SELL" if str(payload.get("direction", existing["direction"])).upper().strip() == "SELL" else "BUY"
        note = str(payload["note"]).strip()[:1000] if payload.get("note") is not None else existing["note"]
        trade_date = (str(payload.get("trade_date", existing["trade_date"])).strip() or existing["trade_date"])

        old_img = existing.get("image_path") or ""
        new_img = old_img
        if payload.get("remove_image"):
            new_img = ""
        elif payload.get("image_data_url"):
            new_img = _save_data_url_image(payload.get("image_data_url"))

        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    self._sql("""
                        UPDATE journal_entries
                        SET path_id = %s, result = %s, amount = %s, pips = %s,
                            symbol = %s, direction = %s, note = %s, image_path = %s, trade_date = %s,
                            lot = %s, entry_price = %s, exit_price = %s, tp_price = %s, sl_price = %s
                        WHERE id = %s
                    """),
                    (pid, result, signed_amt, signed_pips, symbol, direction, note, new_img, trade_date,
                     lot, entry_price, exit_price, tp_price, sl_price, int(entry_id)),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()

        if old_img and old_img != new_img:
            _delete_image_file(old_img)
        return self.get_entry_by_id(entry_id)

    def delete_entry(self, entry_id: int) -> None:
        existing = self.get_entry_by_id(entry_id)
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("DELETE FROM journal_entries WHERE id = %s"), (int(entry_id),))
                conn.commit()
                cur.close()
            finally:
                conn.close()
        _delete_image_file(existing.get("image_path"))

    # ---------------------- GROWTH & MONTHLY RESUME ANALYTICS ----------------------
    def get_analytics(
        self,
        year: Optional[int] = None,
        month_key: Optional[str] = None,
        path_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        settings = self.get_settings()
        base_cap = max(1.0, float(settings["starting_capital"]))
        all_data = self.list_entries(path_id=path_id, result_filter="ALL")
        entries = list(reversed(all_data["entries"]))  # chronological ASC

        now_wib = datetime.now(WIB_TZ)
        cur_year = now_wib.year
        cur_month_key = now_wib.strftime("%Y-%m")
        sel_year = int(year) if year else cur_year
        sel_month = (month_key or "").strip() if (month_key and re.match(r"^\d{4}-\d{2}$", month_key.strip())) else cur_month_key

        month_names_id = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"]
        month_full_id = ["Januari", "Februari", "Maret", "April", "Mei", "Juni", "Juli", "Agustus", "September", "Oktober", "November", "Desember"]

        def _extract_ym(e: Dict[str, Any]) -> Tuple[int, int, str]:
            for src in (e.get("trade_date") or "", e.get("created_at") or ""):
                m = re.match(r"^(\d{4})-(\d{2})", str(src).strip())
                if m:
                    yy, mm = int(m.group(1)), int(m.group(2))
                    if 1 <= mm <= 12:
                        return yy, mm, f"{yy:04d}-{mm:02d}"
            return cur_year, now_wib.month, cur_month_key

        years_set = {cur_year, sel_year}
        months_set = {cur_month_key, sel_month}
        monthly_buckets: Dict[str, Dict[str, Any]] = {}
        yearly_buckets: Dict[int, Dict[str, Any]] = {}

        wins = loses = bes = 0
        win_total = lose_total = net_pnl = total_lot = 0.0
        best_trade = 0.0
        worst_trade = 0.0
        auto_cnt = manual_cnt = 0

        for e in entries:
            yy, mm, mk = _extract_ym(e)
            years_set.add(yy)
            months_set.add(mk)
            res = str(e["result"]).upper()
            amt = float(e["amount"] or 0.0)
            lot = float(e.get("lot") or 0.0)
            total_lot += lot
            net_pnl += amt
            if str(e.get("source") or "MANUAL").startswith("AUTO_"):
                auto_cnt += 1
            else:
                manual_cnt += 1

            if res == "WIN":
                wins += 1
                win_total += abs(amt)
                if amt > best_trade:
                    best_trade = amt
            elif res == "LOSE":
                loses += 1
                lose_total += abs(amt)
                if amt < worst_trade:
                    worst_trade = amt
            else:
                bes += 1

            for bucket_map, key in ((monthly_buckets, mk), (yearly_buckets, yy)):
                b = bucket_map.setdefault(key, {"trades": 0, "wins": 0, "loses": 0, "bes": 0, "win_total": 0.0, "lose_total": 0.0, "net_pnl": 0.0, "lot": 0.0})
                b["trades"] += 1
                b["net_pnl"] += amt
                b["lot"] += lot
                if res == "WIN":
                    b["wins"] += 1
                    b["win_total"] += abs(amt)
                elif res == "LOSE":
                    b["loses"] += 1
                    b["lose_total"] += abs(amt)
                else:
                    b["bes"] += 1

        decided = wins + loses
        wr = round((wins / decided) * 100.0, 1) if decided > 0 else 0.0
        pf = round(win_total / lose_total, 2) if lose_total > 0 else (9.99 if win_total > 0 else 0.0)

        # Monthly series for selected year (Jan..Des)
        monthly_series: List[Dict[str, Any]] = []
        cum_pnl_yr = 0.0
        for m_idx in range(1, 13):
            mk = f"{sel_year:04d}-{m_idx:02d}"
            b = monthly_buckets.get(mk, {"trades": 0, "wins": 0, "loses": 0, "bes": 0, "win_total": 0.0, "lose_total": 0.0, "net_pnl": 0.0, "lot": 0.0})
            cum_pnl_yr += b["net_pnl"]
            b_dec = b["wins"] + b["loses"]
            monthly_series.append({
                "month_key": mk,
                "label": month_names_id[m_idx - 1],
                "full_label": f"{month_full_id[m_idx - 1]} {sel_year}",
                "trades": b["trades"],
                "wins": b["wins"],
                "loses": b["loses"],
                "bes": b["bes"],
                "win_total": round(b["win_total"], 2),
                "lose_total": round(b["lose_total"], 2),
                "net_pnl": round(b["net_pnl"], 2),
                "growth_pct": round((b["net_pnl"] / base_cap) * 100.0, 2),
                "gross_win_pct": round((b["win_total"] / base_cap) * 100.0, 2),
                "gross_lose_pct": round((b["lose_total"] / base_cap) * 100.0, 2),
                "cum_pnl": round(cum_pnl_yr, 2),
                "cum_growth_pct": round((cum_pnl_yr / base_cap) * 100.0, 2),
                "win_rate": round((b["wins"] / b_dec) * 100.0, 1) if b_dec > 0 else 0.0,
            })

        # Yearly series
        yearly_series: List[Dict[str, Any]] = []
        cum_pnl_all = 0.0
        for yy in sorted(years_set):
            b = yearly_buckets.get(yy, {"trades": 0, "wins": 0, "loses": 0, "bes": 0, "win_total": 0.0, "lose_total": 0.0, "net_pnl": 0.0, "lot": 0.0})
            cum_pnl_all += b["net_pnl"]
            b_dec = b["wins"] + b["loses"]
            yearly_series.append({
                "year": yy,
                "label": str(yy),
                "trades": b["trades"],
                "wins": b["wins"],
                "loses": b["loses"],
                "bes": b["bes"],
                "win_total": round(b["win_total"], 2),
                "lose_total": round(b["lose_total"], 2),
                "net_pnl": round(b["net_pnl"], 2),
                "growth_pct": round((b["net_pnl"] / base_cap) * 100.0, 2),
                "gross_win_pct": round((b["win_total"] / base_cap) * 100.0, 2),
                "gross_lose_pct": round((b["lose_total"] / base_cap) * 100.0, 2),
                "cum_pnl": round(cum_pnl_all, 2),
                "cum_growth_pct": round((cum_pnl_all / base_cap) * 100.0, 2),
                "win_rate": round((b["wins"] / b_dec) * 100.0, 1) if b_dec > 0 else 0.0,
            })

        # Monthly Resume for sel_month
        m_entries = [e for e in entries if _extract_ym(e)[2] == sel_month]
        m_wins = m_loses = m_bes = m_auto_tp = 0
        m_win_tot = m_lose_tot = m_net = m_lot = 0.0
        m_win_pips_list: List[float] = []
        m_lose_pips_list: List[float] = []
        m_best = 0.0
        m_worst = 0.0
        dir_stats = {"BUY": {"trades": 0, "wins": 0, "net": 0.0}, "SELL": {"trades": 0, "wins": 0, "net": 0.0}}
        path_perf: Dict[str, Dict[str, Any]] = {}

        for e in m_entries:
            res = str(e["result"]).upper()
            amt = float(e["amount"] or 0.0)
            pips = abs(float(e.get("pips") or 0.0))
            d_key = "SELL" if str(e.get("direction", "BUY")).upper() == "SELL" else "BUY"
            m_net += amt
            m_lot += float(e.get("lot") or 0.0)
            if "TP" in str(e.get("source") or ""):
                m_auto_tp += 1

            dir_stats[d_key]["trades"] += 1
            dir_stats[d_key]["net"] += amt
            if res == "WIN":
                m_wins += 1
                m_win_tot += abs(amt)
                dir_stats[d_key]["wins"] += 1
                if pips > 0:
                    m_win_pips_list.append(pips)
                if amt > m_best:
                    m_best = amt
            elif res == "LOSE":
                m_loses += 1
                m_lose_tot += abs(amt)
                if pips > 0:
                    m_lose_pips_list.append(pips)
                if amt < m_worst:
                    m_worst = amt
            else:
                m_bes += 1

            pname = str(e.get("path_name") or "Umum")
            pp = path_perf.setdefault(pname, {"name": pname, "color": e.get("path_color") or "#6b73ea", "trades": 0, "wins": 0, "loses": 0, "net_pnl": 0.0})
            pp["trades"] += 1
            pp["net_pnl"] += amt
            if res == "WIN":
                pp["wins"] += 1
            elif res == "LOSE":
                pp["loses"] += 1

        m_dec = m_wins + m_loses
        m_wr = round((m_wins / m_dec) * 100.0, 1) if m_dec > 0 else 0.0
        m_pf = round(m_win_tot / m_lose_tot, 2) if m_lose_tot > 0 else (9.99 if m_win_tot > 0 else 0.0)
        m_growth_pct = round((m_net / base_cap) * 100.0, 2)
        m_win_pct = round((m_win_tot / base_cap) * 100.0, 2)
        m_lose_pct = round((m_lose_tot / base_cap) * 100.0, 2)
        sel_yy_i, sel_mm_i = int(sel_month[:4]), int(sel_month[5:7])
        sel_month_label = f"{month_full_id[sel_mm_i - 1]} {sel_yy_i}"

        top_paths = sorted(path_perf.values(), key=lambda x: x["net_pnl"], reverse=True)
        for pp in top_paths:
            pp["net_pnl"] = round(pp["net_pnl"], 2)
            pp["growth_pct"] = round((pp["net_pnl"] / base_cap) * 100.0, 2)

        if len(m_entries) == 0:
            grade = "BELUM ADA DATA"
            verdict_summary = f"Belum ada transaksi tercatat pada {sel_month_label}. Posisi TP dari Pasar akan masuk otomatis ke sini."
            advice = "Mulai eksekusi di Pasar dengan TP terpasang agar sistem otomatis merekam screenshot & pertumbuhan bulan ini."
        elif m_growth_pct >= 10.0 and m_wr >= 55.0:
            grade = "SANGAT BAIK"
            verdict_summary = f"Performa {sel_month_label} sangat kuat: pertumbuhan bersih +{m_growth_pct:.2f}% (+${m_net:.2f}) dari {len(m_entries)} trade dengan Win Rate {m_wr:.1f}% (Gross Win +{m_win_pct:.2f}% vs Lose -{m_lose_pct:.2f}%)."
            advice = "Pertahankan disiplin lot dan rasio RR. Fokus ulangi setup dari path terbaik bulan ini."
        elif m_growth_pct > 0:
            grade = "POSITIF"
            verdict_summary = f"Bulan {sel_month_label} ditutup positif +{m_growth_pct:.2f}% (+${m_net:.2f}). Gross profit +{m_win_pct:.2f}% berhasil menutupi total lose -{m_lose_pct:.2f}% dari {m_wins}W / {m_loses}L."
            advice = "Cek screenshot posisi LOSE untuk mengurangi entry kurang presisi agar net growth makin optimal."
        elif m_growth_pct == 0:
            grade = "IMPAS (BE)"
            verdict_summary = f"Performa {sel_month_label} berada di titik impas (0.00%). Total Win +{m_win_pct:.2f}% seimbang dengan Lose -{m_lose_pct:.2f}%."
            advice = "Evaluasi pemilihan sesi dan tahan winner lebih lama dengan Auto-BE."
        else:
            grade = "PERLU EVALUASI"
            verdict_summary = f"Pada {sel_month_label} tercatat drawdown bersih {m_growth_pct:.2f}% (-${abs(m_net):.2f}). Gross Win +{m_win_pct:.2f}% belum menutupi total Lose -{m_lose_pct:.2f}% ({m_wins}W / {m_loses}L)."
            advice = "Review ulang screenshot trade LOSE di tab Detail, perkecil lot sementara, dan hindari overtrading."

        return {
            "settings": settings,
            "selected_year": sel_year,
            "selected_month": sel_month,
            "available_years": sorted(years_set, reverse=True),
            "available_months": sorted(months_set, reverse=True),
            "overall": {
                "total": len(entries),
                "wins": wins,
                "loses": loses,
                "bes": bes,
                "win_total": round(win_total, 2),
                "lose_total": round(lose_total, 2),
                "net_pnl": round(net_pnl, 2),
                "win_rate": wr,
                "profit_factor": pf,
                "growth_pct": round((net_pnl / base_cap) * 100.0, 2),
                "gross_win_pct": round((win_total / base_cap) * 100.0, 2),
                "gross_lose_pct": round((lose_total / base_cap) * 100.0, 2),
                "avg_win": round(win_total / wins, 2) if wins > 0 else 0.0,
                "avg_lose": round(lose_total / loses, 2) if loses > 0 else 0.0,
                "best_trade": round(best_trade, 2),
                "worst_trade": round(worst_trade, 2),
                "total_lot": round(total_lot, 2),
                "auto_count": auto_cnt,
                "manual_count": manual_cnt,
            },
            "monthly_series": monthly_series,
            "yearly_series": yearly_series,
            "month_resume": {
                "month_key": sel_month,
                "month_label": sel_month_label,
                "total": len(m_entries),
                "wins": m_wins,
                "loses": m_loses,
                "bes": m_bes,
                "win_rate": m_wr,
                "profit_factor": m_pf,
                "win_total": round(m_win_tot, 2),
                "lose_total": round(m_lose_tot, 2),
                "net_pnl": round(m_net, 2),
                "growth_pct": m_growth_pct,
                "gross_win_pct": m_win_pct,
                "gross_lose_pct": m_lose_pct,
                "total_lot": round(m_lot, 2),
                "avg_win_pips": round(sum(m_win_pips_list) / len(m_win_pips_list), 1) if m_win_pips_list else 0.0,
                "avg_lose_pips": round(sum(m_lose_pips_list) / len(m_lose_pips_list), 1) if m_lose_pips_list else 0.0,
                "best_trade": round(m_best, 2),
                "worst_trade": round(m_worst, 2),
                "buy_stats": {
                    "trades": dir_stats["BUY"]["trades"],
                    "wins": dir_stats["BUY"]["wins"],
                    "net_pnl": round(dir_stats["BUY"]["net"], 2),
                    "win_rate": round((dir_stats["BUY"]["wins"] / dir_stats["BUY"]["trades"]) * 100.0, 1) if dir_stats["BUY"]["trades"] > 0 else 0.0,
                },
                "sell_stats": {
                    "trades": dir_stats["SELL"]["trades"],
                    "wins": dir_stats["SELL"]["wins"],
                    "net_pnl": round(dir_stats["SELL"]["net"], 2),
                    "win_rate": round((dir_stats["SELL"]["wins"] / dir_stats["SELL"]["trades"]) * 100.0, 1) if dir_stats["SELL"]["trades"] > 0 else 0.0,
                },
                "top_paths": top_paths,
                "auto_tp_count": m_auto_tp,
                "grade": grade,
                "verdict_summary": verdict_summary,
                "advice": advice,
            },
        }

    # ---------------------- BACKTEST SESSIONS & TRADES (LATIHAN DB) ----------------------
    def _compute_bt_summary(self, session_row: Dict[str, Any], trades: List[Dict[str, Any]]) -> Dict[str, Any]:
        start_bal = max(1.0, float(session_row.get("starting_balance") or 1000.0))
        wins = loses = bes = 0
        win_total = lose_total = net_pnl = 0.0
        best_t = worst_t = 0.0
        pips_sum = 0.0
        eq = start_bal
        peak = start_bal
        max_dd_pct = 0.0
        equity_curve = [{"idx": 0, "balance": round(start_bal, 2), "growth_pct": 0.0}]

        for idx, t in enumerate(trades, 1):
            pnl = float(t.get("pnl") or 0.0)
            pips = float(t.get("pips") or 0.0)
            res = str(t.get("result") or ("WIN" if pnl > 0 else ("LOSE" if pnl < 0 else "BE"))).upper()
            net_pnl += pnl
            pips_sum += pips
            eq += pnl
            if eq > peak:
                peak = eq
            dd = ((peak - eq) / peak) * 100.0 if peak > 0 else 0.0
            if dd > max_dd_pct:
                max_dd_pct = dd
            equity_curve.append({
                "idx": idx,
                "balance": round(eq, 2),
                "growth_pct": round(((eq - start_bal) / start_bal) * 100.0, 2),
            })
            if res == "WIN":
                wins += 1
                win_total += abs(pnl)
                if pnl > best_t:
                    best_t = pnl
            elif res == "LOSE":
                loses += 1
                lose_total += abs(pnl)
                if pnl < worst_t:
                    worst_t = pnl
            else:
                bes += 1

        decided = wins + loses
        wr = round((wins / decided) * 100.0, 1) if decided > 0 else 0.0
        pf = round(win_total / lose_total, 2) if lose_total > 0 else (9.99 if win_total > 0 else 0.0)
        growth_pct = round((net_pnl / start_bal) * 100.0, 2)
        return {
            "total_trades": len(trades),
            "wins": wins,
            "loses": loses,
            "bes": bes,
            "win_rate": wr,
            "win_total": round(win_total, 2),
            "lose_total": round(lose_total, 2),
            "net_pnl": round(net_pnl, 2),
            "growth_pct": growth_pct,
            "final_balance": round(start_bal + net_pnl, 2),
            "profit_factor": pf,
            "max_dd_pct": round(max_dd_pct, 2),
            "best_trade": round(best_t, 2),
            "worst_trade": round(worst_t, 2),
            "avg_pips": round(pips_sum / len(trades), 1) if trades else 0.0,
            "equity_curve": equity_curve,
        }

    def list_backtest_sessions(self) -> List[Dict[str, Any]]:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute("SELECT * FROM backtest_sessions ORDER BY id DESC")
                sessions = self._fetchall_dict(cur)
                cur.execute("SELECT * FROM backtest_trades ORDER BY id ASC")
                all_trades = self._fetchall_dict(cur)
                cur.close()
            finally:
                conn.close()

        by_sid: Dict[int, List[Dict[str, Any]]] = {}
        for t in all_trades:
            sid = int(t["session_id"])
            by_sid.setdefault(sid, []).append(t)

        out: List[Dict[str, Any]] = []
        for s in sessions:
            sid = int(s["id"])
            tr_list = by_sid.get(sid, [])
            summ = self._compute_bt_summary(s, tr_list)
            out.append({
                **s,
                "id": sid,
                "starting_balance": round(float(s["starting_balance"] or 1000.0), 2),
                "current_balance": summ["final_balance"],
                "summary": {k: v for k, v in summ.items() if k != "equity_curve"},
            })
        return out

    def get_backtest_session_detail(self, session_id: int) -> Dict[str, Any]:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT * FROM backtest_sessions WHERE id = %s"), (int(session_id),))
                sess = self._fetchone_dict(cur)
                if not sess:
                    cur.close()
                    raise HTTPException(status_code=404, detail="Sesi backtest tidak ditemukan.")
                cur.execute(self._sql("SELECT * FROM backtest_trades WHERE session_id = %s ORDER BY id ASC"), (int(session_id),))
                trades = self._fetchall_dict(cur)
                cur.close()
            finally:
                conn.close()

        for t in trades:
            t["id"] = int(t["id"])
            t["session_id"] = int(t["session_id"])
            t["lot"] = round(float(t.get("lot") or 0.0), 2)
            t["entry_price"] = round(float(t.get("entry_price") or 0.0), 2)
            t["exit_price"] = round(float(t.get("exit_price") or 0.0), 2)
            t["sl_price"] = round(float(t.get("sl_price") or 0.0), 2)
            t["tp_price"] = round(float(t.get("tp_price") or 0.0), 2)
            t["pips"] = round(float(t.get("pips") or 0.0), 1)
            t["pnl"] = round(float(t.get("pnl") or 0.0), 2)

        summ = self._compute_bt_summary(sess, trades)
        sess["id"] = int(sess["id"])
        sess["starting_balance"] = round(float(sess["starting_balance"] or 1000.0), 2)
        sess["current_balance"] = summ["final_balance"]
        return {"session": sess, "trades": trades, "summary": summ}

    def create_backtest_session(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        method_name = (str(payload.get("method_name") or "Price Action XAUUSD").strip() or "Price Action XAUUSD")[:80]
        timeline_label = (str(payload.get("timeline_label") or "Timeline Bebas").strip())[:80]
        session_name = (str(payload.get("session_name") or "").strip() or f"{method_name} · {timeline_label}")[:100]
        start_bal = max(10.0, round(float(payload.get("starting_balance") or 1000.0), 2))
        tf = (str(payload.get("timeframe") or "H1").strip().upper())[:10]
        tl_mode = (str(payload.get("timeline_mode") or "MONTH").strip().upper())[:20]
        start_ts = int(payload.get("start_ts") or 0)
        end_ts = int(payload.get("end_ts") or 0)
        notes = str(payload.get("notes") or "").strip()[:500]
        now_wib = _now_wib_str()

        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                if self.engine == "postgres":
                    cur.execute(
                        """INSERT INTO backtest_sessions
                           (owner_username, session_name, method_name, starting_balance, current_balance,
                            timeframe, timeline_mode, timeline_label, start_ts, end_ts, status, notes, created_at, updated_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
                        (OWNER_USERNAME, session_name, method_name, start_bal, start_bal,
                         tf, tl_mode, timeline_label, start_ts, end_ts, "ACTIVE", notes, now_wib, now_wib),
                    )
                    new_id = int(cur.fetchone()[0])
                else:
                    cur.execute(
                        """INSERT INTO backtest_sessions
                           (owner_username, session_name, method_name, starting_balance, current_balance,
                            timeframe, timeline_mode, timeline_label, start_ts, end_ts, status, notes, created_at, updated_at)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (OWNER_USERNAME, session_name, method_name, start_bal, start_bal,
                         tf, tl_mode, timeline_label, start_ts, end_ts, "ACTIVE", notes, now_wib, now_wib),
                    )
                    new_id = int(cur.lastrowid)
                conn.commit()
                cur.close()
            finally:
                conn.close()
        return self.get_backtest_session_detail(new_id)

    def add_backtest_trade(self, session_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        action = "SELL" if str(payload.get("action") or "BUY").upper().strip() == "SELL" else "BUY"
        lot = max(0.01, round(float(payload.get("lot") or 0.1), 2))
        entry_p = round(float(payload.get("entry_price") or 0.0), 2)
        exit_p = round(float(payload.get("exit_price") or 0.0), 2)
        sl_p = round(float(payload.get("sl_price") or 0.0), 2)
        tp_p = round(float(payload.get("tp_price") or 0.0), 2)
        pnl = round(float(payload.get("pnl") or 0.0), 2)
        pips = round(float(payload.get("pips") or 0.0), 1)
        if pips == 0.0 and entry_p > 0 and exit_p > 0:
            pips = round(((exit_p - entry_p) if action == "BUY" else (entry_p - exit_p)) * 10.0, 1)
        result = "WIN" if pnl > 0.01 else ("LOSE" if pnl < -0.01 else "BE")
        reason = (str(payload.get("close_reason") or "CLOSED").strip().upper())[:24]
        entry_t = str(payload.get("entry_time") or "")[:32]
        exit_t = str(payload.get("exit_time") or "")[:32]
        note = str(payload.get("note") or "").strip()[:300]
        now_wib = _now_wib_str()

        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("SELECT starting_balance FROM backtest_sessions WHERE id = %s"), (int(session_id),))
                if cur.fetchone() is None:
                    cur.close()
                    raise HTTPException(status_code=404, detail="Sesi backtest tidak ditemukan.")

                if self.engine == "postgres":
                    cur.execute(
                        """INSERT INTO backtest_trades
                           (session_id, action, lot, entry_price, exit_price, sl_price, tp_price,
                            pips, pnl, result, close_reason, entry_time, exit_time, note, created_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
                        (int(session_id), action, lot, entry_p, exit_p, sl_p, tp_p,
                         pips, pnl, result, reason, entry_t, exit_t, note, now_wib),
                    )
                    cur.fetchone()
                else:
                    cur.execute(
                        """INSERT INTO backtest_trades
                           (session_id, action, lot, entry_price, exit_price, sl_price, tp_price,
                            pips, pnl, result, close_reason, entry_time, exit_time, note, created_at)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (int(session_id), action, lot, entry_p, exit_p, sl_p, tp_p,
                         pips, pnl, result, reason, entry_t, exit_t, note, now_wib),
                    )
                cur.execute(
                    self._sql("UPDATE backtest_sessions SET current_balance = current_balance + %s, updated_at = %s WHERE id = %s"),
                    (pnl, now_wib, int(session_id)),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()
        return self.get_backtest_session_detail(session_id)

    def set_backtest_session_status(self, session_id: int, status: str) -> Dict[str, Any]:
        st = "FINISHED" if str(status).upper().strip() == "FINISHED" else "ACTIVE"
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    self._sql("UPDATE backtest_sessions SET status = %s, updated_at = %s WHERE id = %s"),
                    (st, _now_wib_str(), int(session_id)),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()
        return self.get_backtest_session_detail(session_id)

    def delete_backtest_session(self, session_id: int) -> None:
        with self.lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(self._sql("DELETE FROM backtest_sessions WHERE id = %s"), (int(session_id),))
                conn.commit()
                cur.close()
            finally:
                conn.close()


db_manager = JournalDBManager()


# ==============================================================================
# PYDANTIC MODELS & AUTH GUARD
# ==============================================================================
class JournalAuthRequest(BaseModel):
    username: str = OWNER_USERNAME
    password: str


class JournalChangePasswordRequest(BaseModel):
    old_password: str
    new_password: str


class JournalDBConfigRequest(BaseModel):
    mode: str = "postgres"
    host: str = "localhost"
    port: int = 5432
    database: str = "sitanggang_jurnal"
    user: str = "postgres"
    password: Optional[str] = "__KEEP__"


class JournalPathRequest(BaseModel):
    name: str
    description: str = ""
    color: str = "#6b73ea"


class JournalSettingsRequest(BaseModel):
    starting_capital: Optional[float] = None
    auto_journal_tp: Optional[bool] = None
    auto_journal_sl: Optional[bool] = None
    auto_path_id: Optional[int] = None


class JournalEntryCreateRequest(BaseModel):
    path_id: int = 0
    result: str = "WIN"
    amount: float = 0.0
    pips: float = 0.0
    lot: float = 0.0
    entry_price: float = 0.0
    exit_price: float = 0.0
    tp_price: float = 0.0
    sl_price: float = 0.0
    source: str = "MANUAL"
    mt5_ticket: str = ""
    symbol: str = "XAUUSD"
    direction: str = "BUY"
    note: str = ""
    trade_date: str = ""
    image_data_url: Optional[str] = None


class JournalEntryUpdateRequest(BaseModel):
    path_id: Optional[int] = None
    result: Optional[str] = None
    amount: Optional[float] = None
    pips: Optional[float] = None
    lot: Optional[float] = None
    entry_price: Optional[float] = None
    exit_price: Optional[float] = None
    tp_price: Optional[float] = None
    sl_price: Optional[float] = None
    symbol: Optional[str] = None
    direction: Optional[str] = None
    note: Optional[str] = None
    trade_date: Optional[str] = None
    image_data_url: Optional[str] = None
    remove_image: bool = False


def _require_owner(x_journal_token: Optional[str]) -> None:
    if not db_manager.verify_session(x_journal_token):
        raise HTTPException(status_code=401, detail="Sesi Sitanggang belum aktif. Silakan masuk terlebih dahulu.")


# ==============================================================================
# ROUTES
# ==============================================================================
@router.get("/status")
def journal_status(x_journal_token: Optional[str] = Header(default=None)):
    return {
        "owner": OWNER_USERNAME,
        "needs_setup": db_manager.needs_owner_setup(),
        "authenticated": db_manager.verify_session(x_journal_token),
        "db": db_manager.get_db_info(),
        "settings": db_manager.get_settings(),
    }


@router.get("/settings")
def journal_get_settings(x_journal_token: Optional[str] = Header(default=None)):
    _require_owner(x_journal_token)
    return {"settings": db_manager.get_settings()}


@router.post("/settings")
def journal_update_settings(
    req: JournalSettingsRequest,
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    st = db_manager.update_settings(req.model_dump() if hasattr(req, "model_dump") else req.dict())
    return {"status": "ok", "settings": st}


@router.get("/analytics")
def journal_analytics(
    year: Optional[int] = Query(default=None),
    month: Optional[str] = Query(default=None),
    path_id: Optional[int] = Query(default=None),
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    return db_manager.get_analytics(year=year, month_key=month, path_id=path_id)


@router.post("/auto-capture")
def journal_auto_capture(
    req: JournalEntryCreateRequest,
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    st = db_manager.get_settings()
    data = req.model_dump() if hasattr(req, "model_dump") else req.dict()
    src = str(data.get("source") or "AUTO_TP").upper()
    if "SL" in src and not st["auto_journal_sl"]:
        return {"status": "skipped", "reason": "auto_journal_sl_disabled"}
    if "TP" in src and not st["auto_journal_tp"]:
        return {"status": "skipped", "reason": "auto_journal_tp_disabled"}
    if not data.get("path_id"):
        data["path_id"] = db_manager.ensure_auto_pasar_path()
    entry = db_manager.create_entry(data)
    return {"status": "ok", "entry": entry}


@router.post("/auth/setup")
def journal_auth_setup(req: JournalAuthRequest):
    token = db_manager.setup_owner_password(req.username, req.password)
    return {"status": "ok", "username": OWNER_USERNAME, "token": token, "db": db_manager.get_db_info()}


@router.post("/auth/login")
def journal_auth_login(req: JournalAuthRequest):
    token = db_manager.login_owner(req.username, req.password)
    return {"status": "ok", "username": OWNER_USERNAME, "token": token, "db": db_manager.get_db_info()}


@router.post("/auth/logout")
def journal_auth_logout(x_journal_token: Optional[str] = Header(default=None)):
    db_manager.logout_session(x_journal_token)
    return {"status": "ok"}


@router.post("/auth/change-password")
def journal_change_password(
    req: JournalChangePasswordRequest,
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    db_manager.change_password(req.old_password, req.new_password)
    return {"status": "ok", "message": "Password Sitanggang berhasil diperbarui."}


@router.post("/db/config")
def journal_db_config(
    req: JournalDBConfigRequest,
    x_journal_token: Optional[str] = Header(default=None),
):
    # Allow DB configuration either when logged in OR before first setup (so owner can link PostgreSQL 18 first!)
    if not db_manager.needs_owner_setup():
        _require_owner(x_journal_token)
    info = db_manager.configure_db(req.mode, req.host, req.port, req.database, req.user, req.password, active_token=x_journal_token)
    return {
        "status": "ok" if (req.mode != "postgres" or info["connected_postgres"]) else "error",
        "db": info,
        "needs_setup": db_manager.needs_owner_setup(),
    }


@router.post("/db/migrate-to-postgres")
def journal_db_migrate(x_journal_token: Optional[str] = Header(default=None)):
    _require_owner(x_journal_token)
    res = db_manager.migrate_sqlite_to_postgres()
    return {"status": "ok", **res, "db": db_manager.get_db_info()}


@router.get("/paths")
def journal_list_paths(x_journal_token: Optional[str] = Header(default=None)):
    _require_owner(x_journal_token)
    return {"paths": db_manager.list_paths()}


@router.post("/paths")
def journal_create_path(
    req: JournalPathRequest,
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    p = db_manager.create_path(req.name, req.description, req.color)
    return {"status": "ok", "path": p}


@router.delete("/paths/{path_id}")
def journal_delete_path(path_id: int, x_journal_token: Optional[str] = Header(default=None)):
    _require_owner(x_journal_token)
    db_manager.delete_path(path_id)
    return {"status": "deleted"}


@router.get("/entries")
def journal_list_entries(
    path_id: Optional[int] = Query(default=None),
    result: str = Query(default="ALL"),
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    return db_manager.list_entries(path_id=path_id, result_filter=result)


@router.post("/entries")
def journal_create_entry(
    req: JournalEntryCreateRequest,
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    entry = db_manager.create_entry(req.model_dump() if hasattr(req, "model_dump") else req.dict())
    return {"status": "ok", "entry": entry}


@router.put("/entries/{entry_id}")
def journal_update_entry(
    entry_id: int,
    req: JournalEntryUpdateRequest,
    x_journal_token: Optional[str] = Header(default=None),
):
    _require_owner(x_journal_token)
    entry = db_manager.update_entry(entry_id, req.model_dump() if hasattr(req, "model_dump") else req.dict())
    return {"status": "ok", "entry": entry}


@router.delete("/entries/{entry_id}")
def journal_delete_entry(entry_id: int, x_journal_token: Optional[str] = Header(default=None)):
    _require_owner(x_journal_token)
    db_manager.delete_entry(entry_id)
    return {"status": "deleted"}


@router.get("/images/{filename}")
def journal_get_image(filename: str):
    clean = os.path.basename(filename or "")
    if not clean or not re.match(r"^[a-zA-Z0-9_.-]+$", clean):
        raise HTTPException(status_code=400, detail="Nama file gambar tidak valid.")
    fpath = os.path.join(UPLOAD_DIR, clean)
    if not os.path.isfile(fpath):
        raise HTTPException(status_code=404, detail="Gambar tidak ditemukan.")
    return FileResponse(fpath)


# ==============================================================================
# BACKTEST SESSIONS & TRADES ROUTES (/api/backtest/*)
# ==============================================================================
class BacktestSessionCreateRequest(BaseModel):
    session_name: str = ""
    method_name: str = "SMC Order Block"
    starting_balance: float = 1000.0
    timeframe: str = "H1"
    timeline_mode: str = "MONTH"
    timeline_label: str = ""
    start_ts: int = 0
    end_ts: int = 0
    notes: str = ""


class BacktestTradeCreateRequest(BaseModel):
    action: str = "BUY"
    lot: float = 0.1
    entry_price: float = 0.0
    exit_price: float = 0.0
    sl_price: float = 0.0
    tp_price: float = 0.0
    pips: float = 0.0
    pnl: float = 0.0
    close_reason: str = "CLOSED"
    entry_time: str = ""
    exit_time: str = ""
    note: str = ""


class BacktestStatusRequest(BaseModel):
    status: str = "FINISHED"


@backtest_router.get("/sessions")
def bt_list_sessions():
    return {"sessions": db_manager.list_backtest_sessions(), "db": db_manager.get_db_info()}


@backtest_router.post("/sessions")
def bt_create_session(req: BacktestSessionCreateRequest):
    detail = db_manager.create_backtest_session(req.model_dump() if hasattr(req, "model_dump") else req.dict())
    return {"status": "ok", **detail, "db": db_manager.get_db_info()}


@backtest_router.get("/sessions/{session_id}")
def bt_get_session(session_id: int):
    detail = db_manager.get_backtest_session_detail(session_id)
    return {"status": "ok", **detail, "db": db_manager.get_db_info()}


@backtest_router.post("/sessions/{session_id}/trades")
def bt_add_trade(session_id: int, req: BacktestTradeCreateRequest):
    detail = db_manager.add_backtest_trade(session_id, req.model_dump() if hasattr(req, "model_dump") else req.dict())
    return {"status": "ok", **detail}


@backtest_router.post("/sessions/{session_id}/status")
def bt_update_status(session_id: int, req: BacktestStatusRequest):
    detail = db_manager.set_backtest_session_status(session_id, req.status)
    return {"status": "ok", **detail}


@backtest_router.delete("/sessions/{session_id}")
def bt_delete_session(session_id: int):
    db_manager.delete_backtest_session(session_id)
    return {"status": "deleted"}
