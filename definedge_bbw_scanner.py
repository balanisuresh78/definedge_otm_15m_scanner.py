import os
import sys
import io
import json
import time
import zipfile
import smtplib
import pyotp
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import pytz
import numpy as np
import pandas as pd
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, time as dtime
from email.mime.text import MIMEText
from email.mime.image import MIMEImage
from email.mime.multipart import MIMEMultipart
from tabulate import tabulate

import matplotlib
matplotlib.use("Agg")  # Headless backend for GitHub Actions
import matplotlib.pyplot as plt

try:
    sys.stdout.reconfigure(line_buffering=True)
except Exception:
    pass

# ==============================================================================
# 1. CREDENTIALS & CONFIGURATION (USES YOUR EXISTING GITHUB SECRETS)
# ==============================================================================
DEFINEDGE_API_TOKEN = os.environ.get("DEFINEDGE_API_TOKEN", "").strip()
DEFINEDGE_API_SECRET = os.environ.get("DEFINEDGE_API_SECRET", "").strip()
DEFINEDGE_TOTP_SECRET = os.environ.get("DEFINEDGE_TOTP_SECRET", "").strip()

SENDER_EMAIL = (
    os.environ.get("SENDER_EMAIL")
    or os.environ.get("EMAIL_SENDER")
    or os.environ.get("EMAIL_USER")
    or "balanisuresh@gmail.com"
).strip()

RECEIVER_EMAIL = (
    os.environ.get("RECEIVER_EMAIL")
    or os.environ.get("EMAIL_RECEIVER")
    or SENDER_EMAIL
    or "balanisuresh@gmail.com"
).strip()

APP_PASSWORD = (
    os.environ.get("APP_PASSWORD")
    or os.environ.get("EMAIL_PASSWORD")
    or os.environ.get("GMAIL_APP_PASSWORD")
    or os.environ.get("EMAIL_PASS")
    or ""
).strip()

IST = pytz.timezone("Asia/Kolkata")
MEMORY_FILE = "bbw_scanner_memory.json"
PLOT_DIR = "bbw_plots"

# ==============================================================================
# 2. STRATEGY & TIMEFRAME CONFIGURATION (POST-DEC 7, 2026 TIMINGS)
#    NFO Futures: 09:15 - 15:45 IST (390m -> 13 full 30m bars / 3 full 130m bars)
#    NSE Spot:    09:15 - 15:30 IST continuous (CAS matching ends 15:45 IST)
# ==============================================================================
DATA_SEGMENT = os.environ.get("DATA_SEGMENT", "NFO").strip().upper()  # "NFO" or "NSE"
RAW_TF = os.environ.get("TIMEFRAME", "30m").strip().upper()
TIMEFRAME = {"30M": "30m", "130M": "130m", "DAILY": "DAILY", "1D": "DAILY"}.get(RAW_TF, "30m")

BB_PERIOD = 20
BB_STD_MULT = 2.0
LOOKBACK_LOW_SHORT = 50
LOOKBACK_LOW_LONG = 100
PRICE_LOW_LOOKBACK = 100                         # Current Close must be > lowest Low of prior 100 bars
MIN_BARS_FULL = BB_PERIOD + LOOKBACK_LOW_LONG    # 120 bars for full 100-bar BBW low + EMA(20)
MIN_BARS_REQUIRED = max(BB_PERIOD + LOOKBACK_LOW_SHORT, PRICE_LOW_LOOKBACK + 1)

PLOT_BARS_WINDOW = 120
MAX_INLINE_EMAIL_PLOTS = 6

FINAL_INTRADAY_CP = dtime(15, 45, 10) if DATA_SEGMENT == "NFO" else dtime(15, 30, 10)

TF_SETTINGS = {
    "30m": {
        "minutes": 30,
        "lookback_days": 30,
        "checkpoints": [
            dtime(9, 45, 10), dtime(10, 15, 10), dtime(10, 45, 10), dtime(11, 15, 10),
            dtime(11, 45, 10), dtime(12, 15, 10), dtime(12, 45, 10), dtime(13, 15, 10),
            dtime(13, 45, 10), dtime(14, 15, 10), dtime(14, 45, 10), dtime(15, 15, 10),
            FINAL_INTRADAY_CP,  # 15:45:10 for NFO (15:15-15:45) | 15:30:10 for NSE (15:15-15:30)
        ],
    },
    "130m": {
        "minutes": 130,
        "lookback_days": 85,   # ~58 trading days = ~174 bars of 130m
        "checkpoints": [
            dtime(11, 25, 10),  # Bar 1: 09:15 - 11:25
            dtime(13, 35, 10),  # Bar 2: 11:25 - 13:35
            FINAL_INTRADAY_CP,  # Bar 3: 13:35 - 15:45 (NFO) | 13:35 - 15:30 (NSE)
        ],
    },
    "DAILY": {
        "minutes": None,
        "lookback_days": 260,  # ~175 trading days -> full EMA(20) + 100-bar daily low
        "checkpoints": [
            dtime(15, 46, 10),  # Post 15:45 NFO close & NSE CAS matching
        ],
    },
}

SESSION_CACHE = {"key": "", "date": ""}

HTTP_SESSION = requests.Session()
adapter = HTTPAdapter(pool_connections=24, pool_maxsize=24, max_retries=Retry(total=2, backoff_factor=0.3))
HTTP_SESSION.mount("https://", adapter)
HTTP_SESSION.mount("http://", adapter)

# ==============================================================================
# 3. MEMORY & DEFINEDGE API HELPERS
# ==============================================================================
def load_memory():
    if os.path.exists(MEMORY_FILE):
        try:
            with open(MEMORY_FILE, "r") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
        except Exception as e:
            print(f"⚠️ Memory read warning: {e}", flush=True)
    return {}

def save_memory(mem):
    try:
        with open(MEMORY_FILE, "w") as f:
            json.dump(mem, f, indent=2)
    except Exception as e:
        print(f"⚠️ Memory write warning: {e}", flush=True)

def get_definedge_session_key(force_refresh=False):
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    if not force_refresh and SESSION_CACHE["key"] and SESSION_CACHE["date"] == today_str:
        return SESSION_CACHE["key"]

    for attempt in range(1, 4):
        try:
            r1 = HTTP_SESSION.get(
                f"https://signin.definedgesecurities.com/auth/realms/debroking/dsbpkc/login/{DEFINEDGE_API_TOKEN}",
                headers={"api_secret": DEFINEDGE_API_SECRET},
                timeout=15,
            )
            r1.raise_for_status()
            otp_token = r1.json().get("otp_token")
            totp_code = pyotp.TOTP(DEFINEDGE_TOTP_SECRET).now()
            r2 = HTTP_SESSION.post(
                "https://signin.definedgesecurities.com/auth/realms/debroking/dsbpkc/token",
                json={"otp_token": otp_token, "otp": totp_code},
                timeout=15,
            )
            r2.raise_for_status()
            session_key = r2.json().get("api_session_key")
            if session_key:
                SESSION_CACHE["key"] = session_key
                SESSION_CACHE["date"] = today_str
                print("🔑 Definedge session authenticated.", flush=True)
                return session_key
        except Exception as e:
            print(f"⚠️ Definedge login attempt {attempt}/3 failed: {e}", flush=True)
            time.sleep(3)
    raise RuntimeError("Could not authenticate with Definedge API.")

def load_definedge_fno_tokens():
    today = datetime.now(IST).date()
    resp = HTTP_SESSION.get("https://app.definedgesecurities.com/public/allmaster.zip", timeout=30)
    resp.raise_for_status()

    with zipfile.ZipFile(io.BytesIO(resp.content)) as z:
        csv_name = [n for n in z.namelist() if n.endswith(".csv")][0]
        with z.open(csv_name) as f:
            df = pd.read_csv(f, header=None, dtype=str, low_memory=False)

    nfo_fut = df[(df[0] == "NFO") & (df[4].str.strip() == "FUTSTK")].copy()
    nfo_fut[1] = nfo_fut[1].str.strip()
    nfo_fut[2] = nfo_fut[2].str.strip()
    nfo_fut[3] = nfo_fut[3].str.strip()

    for exp_col in [5, 8, 6, 7]:
        if exp_col in nfo_fut.columns:
            parsed = pd.to_datetime(nfo_fut[exp_col].str.strip().str.zfill(8), format="%d%m%Y", errors="coerce")
            if parsed.notna().sum() > 0:
                nfo_fut["expiry"] = parsed.dt.date
                break

    nfo_fut = nfo_fut[nfo_fut["expiry"].notna() & (nfo_fut["expiry"] >= today)]
    fut_near = nfo_fut.sort_values("expiry").groupby(2, as_index=False).first()
    fut_map = {row[2]: {"token": row[1], "trading_symbol": row[3]} for _, row in fut_near.iterrows()}

    nse_eq = df[
        (df[0] == "NSE")
        & (df[2].str.strip().isin(set(fut_map.keys())))
        & (df[4].str.strip() == "EQ")
    ].copy()
    eq_map = {row[2].strip(): {"token": row[1].strip(), "trading_symbol": row[3].strip()} for _, row in nse_eq.iterrows()}

    print(f"✅ Mapped {len(fut_map)} NFO Futures & {len(eq_map)} NSE Cash F&O stocks.", flush=True)
    return eq_map, fut_map

def fetch_definedge_1m_chunked(segment, token, start_dt, end_dt):
    """Fetches 1m bars in <=20-day chunks; keeps 09:15-15:44 for NFO and 09:15-15:29 for NSE."""
    parts = []
    cur = start_dt
    while cur < end_dt:
        nxt = min(cur + timedelta(days=20), end_dt)
        url = (
            f"https://data.definedgesecurities.com/sds/history/{segment}/{token}/minute/"
            f"{cur.strftime('%d%m%Y%H%M')}/{nxt.strftime('%d%m%Y%H%M')}"
        )
        for attempt in range(1, 3):
            session_key = get_definedge_session_key(force_refresh=(attempt > 1))
            try:
                resp = HTTP_SESSION.get(url, headers={"Authorization": session_key}, timeout=20)
                if resp.status_code == 401:
                    continue
                if resp.status_code == 200 and resp.text.strip():
                    df = pd.read_csv(
                        io.StringIO(resp.text.strip()),
                        header=None,
                        names=["datetime", "open", "high", "low", "close", "volume", "oi"],
                        dtype=str,
                    )
                    if not df.empty:
                        raw_dt = df["datetime"].astype(str).str.strip().str.zfill(12)
                        df["datetime"] = pd.to_datetime(raw_dt, format="%d%m%Y%H%M", errors="coerce")
                        df = df.dropna(subset=["datetime"])
                        df["datetime"] = df["datetime"].dt.tz_localize(IST)
                        df = df.set_index("datetime")
                        for col in ["open", "high", "low", "close", "volume"]:
                            df[col] = pd.to_numeric(df[col], errors="coerce")
                        df["volume"] = df["volume"].fillna(0)
                        parts.append(df[["open", "high", "low", "close", "volume"]].dropna())
                break
            except Exception:
                time.sleep(0.6)
        cur = nxt + timedelta(minutes=1)

    if not parts:
        return pd.DataFrame()
    full = pd.concat(parts).sort_index()
    last_min = "15:44" if segment == "NFO" else "15:29"
    return full[~full.index.duplicated(keep="last")].between_time("09:15", last_min)

def fetch_definedge_daily(segment, token, start_dt, end_dt, now_ist):
    """Fetches daily OHLCV bars and excludes incomplete live daily bars before 15:45 IST."""
    url = (
        f"https://data.definedgesecurities.com/sds/history/{segment}/{token}/day/"
        f"{start_dt.strftime('%d%m%Y0000')}/{end_dt.strftime('%d%m%Y1545')}"
    )
    for attempt in range(1, 3):
        session_key = get_definedge_session_key(force_refresh=(attempt > 1))
        try:
            resp = HTTP_SESSION.get(url, headers={"Authorization": session_key}, timeout=20)
            if resp.status_code == 401:
                continue
            if resp.status_code != 200 or not resp.text.strip():
                return pd.DataFrame()

            df = pd.read_csv(
                io.StringIO(resp.text.strip()),
                header=None,
                names=["datetime", "open", "high", "low", "close", "volume", "oi"],
                dtype=str,
            )
            if df.empty:
                return pd.DataFrame()

            raw_d = df["datetime"].astype(str).str.strip().str[:8]
            df["datetime"] = pd.to_datetime(raw_d, format="%d%m%Y", errors="coerce")
            df = df.dropna(subset=["datetime"]).set_index("datetime").sort_index()
            df.index = df.index.tz_localize(IST)

            for col in ["open", "high", "low", "close", "volume"]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df["volume"] = df["volume"].fillna(0)
            df = df[["open", "high", "low", "close", "volume"]].dropna()
            df = df[~df.index.duplicated(keep="last")]

            if now_ist.time() < dtime(15, 45):
                df = df[df.index.date < now_ist.date()]
            return df
        except Exception:
            time.sleep(0.6)
    return pd.DataFrame()

# ==============================================================================
# 4. RESAMPLING & BB(20, 2, EMA) WIDTH % EVALUATION (30m / 130m / DAILY)
# ==============================================================================
def resample_intraday_completed(df_1m, minutes, now_ist, segment):
    if df_1m.empty:
        return pd.DataFrame()
    chunks = []
    for _, group in df_1m.groupby(df_1m.index.date):
        bars = group.resample(
            f"{minutes}min",
            origin="start_day",
            offset="9h15min",
            label="left",
            closed="left",
        ).agg({
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum",
        }).dropna(subset=["open", "close"])
        chunks.append(bars)

    if not chunks:
        return pd.DataFrame()

    out = pd.concat(chunks).sort_index()
    today_date = now_ist.date()
    eod_h, eod_m = (15, 45) if segment == "NFO" else (15, 30)
    if (out.index.date == today_date).any():
        completed_mask = []
        for ts in out.index:
            eod = ts.replace(hour=eod_h, minute=eod_m, second=0, microsecond=0)
            close_dt = min(ts + timedelta(minutes=minutes), eod)
            completed_mask.append((ts.date() < today_date) or (now_ist >= close_dt))
        out = out[completed_mask]
    return out

def load_tf_bars(sym, eq_map, fut_map, start_dt, now_ist):
    """Loads completed OHLCV bars for TIMEFRAME, with automatic NSE fallback if NFO lacks 120 bars."""
    cfg = TF_SETTINGS[TIMEFRAME]
    primary_seg = DATA_SEGMENT
    primary_info = (fut_map if primary_seg == "NFO" else eq_map).get(sym)
    fallback_info = eq_map.get(sym) if primary_seg == "NFO" else None

    def _fetch_for(seg, info):
        if not info:
            return pd.DataFrame()
        if TIMEFRAME == "DAILY":
            return fetch_definedge_daily(seg, info["token"], start_dt, now_ist, now_ist)
        df_1m = fetch_definedge_1m_chunked(seg, info["token"], start_dt, now_ist)
        return resample_intraday_completed(df_1m, cfg["minutes"], now_ist, seg)

    df_tf = _fetch_for(primary_seg, primary_info)
    src_label = primary_seg

    if len(df_tf) < MIN_BARS_FULL and fallback_info is not None:
        df_fb = _fetch_for("NSE", fallback_info)
        if len(df_fb) > len(df_tf):
            df_tf = df_fb
            src_label = "NSE*"

    return df_tf, src_label

def evaluate_bbw(symbol, df_tf, src_label):
    if len(df_tf) < MIN_BARS_REQUIRED:
        return None

    close = df_tf["close"].astype(float)
    low = df_tf["low"].astype(float)

    # Price Condition: Current Close > Lowest Low of the preceding 100 bars
    price_low_100 = low.shift(1).rolling(window=PRICE_LOW_LOOKBACK, min_periods=PRICE_LOW_LOOKBACK).min()
    cur_close = float(close.iloc[-1])
    cur_price_low_100 = float(price_low_100.iloc[-1])
    if np.isnan(cur_price_low_100) or not (cur_close > cur_price_low_100):
        return None

    ema20 = close.ewm(span=BB_PERIOD, adjust=False).mean()
    std20 = close.rolling(window=BB_PERIOD, min_periods=BB_PERIOD).std(ddof=0)
    upper = ema20 + BB_STD_MULT * std20
    lower = ema20 - BB_STD_MULT * std20
    bbw_pct = ((upper - lower) / ema20.replace(0.0, np.nan)) * 100.0

    df_tf = df_tf.copy()
    df_tf["price_low_100"] = price_low_100
    df_tf["ema20"] = ema20
    df_tf["upper"] = upper
    df_tf["lower"] = lower
    df_tf["bbw_pct"] = bbw_pct
    df_tf["low_50"] = bbw_pct.rolling(window=LOOKBACK_LOW_SHORT, min_periods=LOOKBACK_LOW_SHORT).min()
    df_tf["low_100"] = bbw_pct.rolling(window=LOOKBACK_LOW_LONG, min_periods=LOOKBACK_LOW_LONG).min()

    cur_bbw = float(df_tf["bbw_pct"].iloc[-1])
    cur_l50 = float(df_tf["low_50"].iloc[-1])
    cur_l100 = float(df_tf["low_100"].iloc[-1]) if pd.notna(df_tf["low_100"].iloc[-1]) else np.nan

    if np.isnan(cur_bbw) or np.isnan(cur_l50):
        return None

    hit_50 = cur_bbw <= (cur_l50 + 1e-9)
    hit_100 = (not np.isnan(cur_l100)) and (cur_bbw <= (cur_l100 + 1e-9))

    if not (hit_50 or hit_100):
        return None

    prev_50_min = float(bbw_pct.iloc[-LOOKBACK_LOW_SHORT:-1].min())
    prev_100_min = float(bbw_pct.iloc[-LOOKBACK_LOW_LONG:-1].min()) if len(df_tf) >= MIN_BARS_FULL else np.nan
    cur_ema = float(ema20.iloc[-1])
    ema_bias = "Above EMA20" if cur_close >= cur_ema else "Below EMA20"
    pct_above_100l = ((cur_close - cur_price_low_100) / cur_price_low_100) * 100.0 if cur_price_low_100 > 0 else 0.0
    bar_label = (
        df_tf.index[-1].strftime("%Y-%m-%d")
        if TIMEFRAME == "DAILY"
        else df_tf.index[-1].strftime("%Y-%m-%d %H:%M")
    )

    return {
        "symbol": symbol,
        "src_label": src_label,
        "bar_iso": bar_label,
        "alert_tier": "100-BAR LOW" if hit_100 else "50-BAR LOW",
        "hit_100": hit_100,
        "hit_50": hit_50,
        "close": round(cur_close, 2),
        "price_low_100": round(cur_price_low_100, 2),
        "pct_above_100l": round(pct_above_100l, 2),
        "ema20": round(cur_ema, 2),
        "upper": round(float(upper.iloc[-1]), 2),
        "lower": round(float(lower.iloc[-1]), 2),
        "bbw_pct": round(cur_bbw, 3),
        "prev_50_min": round(prev_50_min, 3),
        "prev_100_min": round(prev_100_min, 3) if not np.isnan(prev_100_min) else None,
        "ema_bias": ema_bias,
        "df_plot": df_tf.tail(PLOT_BARS_WINDOW).copy(),
    }

# ==============================================================================
# 5. PLOT GENERATOR (PRICE + BB(20, 2, EMA) + 100B LOW & BBW % PANEL)
# ==============================================================================
def save_bbw_plot(hit_rec, out_dir=PLOT_DIR):
    os.makedirs(out_dir, exist_ok=True)
    df = hit_rec["df_plot"]
    x = np.arange(len(df))
    lbl_fmt = "%d-%b-%y" if TIMEFRAME == "DAILY" else "%d-%b %H:%M"
    labels = [ts.strftime(lbl_fmt) for ts in df.index]

    fig, (ax1, ax2) = plt.subplots(
        2, 1, figsize=(10.5, 6.0), sharex=True, gridspec_kw={"height_ratios": [1.35, 1.0]}
    )
    fig.patch.set_facecolor("white")

    ax1.plot(x, df["close"].values, color="#0f172a", lw=1.6, label=f"{TIMEFRAME} Close")
    ax1.plot(x, df["ema20"].values, color="#2563eb", lw=1.3, ls="--", label="EMA(20)")
    ax1.plot(x, df["upper"].values, color="#64748b", lw=1.0, alpha=0.8)
    ax1.plot(x, df["lower"].values, color="#64748b", lw=1.0, alpha=0.8)
    ax1.fill_between(x, df["lower"].values, df["upper"].values, color="#93c5fd", alpha=0.18, label="BB(20, 2 EMA)")
    if df["price_low_100"].notna().any():
        ax1.plot(x, df["price_low_100"].values, color="#15803d", lw=1.2, ls=":", label="100-Bar Lowest Low")
    ax1.set_title(
        f"{hit_rec['symbol']} ({hit_rec['src_label']} {TIMEFRAME}) — {hit_rec['alert_tier']} | "
        f"BBW%: {hit_rec['bbw_pct']:.2f}% | +{hit_rec['pct_above_100l']:.1f}% > 100B Low | Bar: {hit_rec['bar_iso']}",
        fontsize=10.5, fontweight="bold", color="#b91c1c" if hit_rec["hit_100"] else "#c2410c",
    )
    ax1.set_ylabel("Price")
    ax1.grid(True, alpha=0.25)
    ax1.legend(loc="upper left", fontsize=8.5, frameon=True)

    bbw_vals = df["bbw_pct"].values
    ax2.plot(x, bbw_vals, color="#0284c7", lw=1.7, label="BB Width % ((U-L)/EMA20)")
    ax2.plot(x, df["low_50"].values, color="#ea580c", lw=1.2, ls="--", label="50-Bar Low")
    if df["low_100"].notna().any():
        ax2.plot(x, df["low_100"].values, color="#dc2626", lw=1.3, ls=":", label="100-Bar Low")

    ax2.scatter([x[-1]], [bbw_vals[-1]], color="#dc2626" if hit_rec["hit_100"] else "#ea580c", s=65, zorder=5)
    ax2.annotate(
        f"{bbw_vals[-1]:.2f}%",
        xy=(x[-1], bbw_vals[-1]),
        xytext=(-38, 12),
        textcoords="offset points",
        fontsize=8.5,
        fontweight="bold",
        color="#b91c1c" if hit_rec["hit_100"] else "#c2410c",
        arrowprops=dict(arrowstyle="->", color="#64748b", lw=0.8),
    )
    ax2.set_ylabel("BB Width (%)")
    ax2.set_xlabel(f"{TIMEFRAME} Bars (IST)")
    ax2.grid(True, alpha=0.25)
    ax2.legend(loc="upper left", fontsize=8.5, frameon=True)

    tick_step = max(1, len(x) // 8)
    ticks = list(range(0, len(x), tick_step))
    if ticks[-1] != len(x) - 1:
        ticks.append(len(x) - 1)
    ax2.set_xticks(ticks)
    ax2.set_xticklabels([labels[i] for i in ticks], rotation=25, ha="right", fontsize=8)

    plt.tight_layout()
    safe_sym = hit_rec["symbol"].replace("&", "_").replace("/", "_")
    tag = "100L" if hit_rec["hit_100"] else "50L"
    bar_slug = hit_rec["bar_iso"].replace(" ", "_").replace(":", "")
    out_path = os.path.join(out_dir, f"{TIMEFRAME}_{tag}_{safe_sym}_{bar_slug}.png")
    fig.savefig(out_path, dpi=130)
    plt.close(fig)
    return out_path

# ==============================================================================
# 6. HTML EMAIL ALERT WITH INLINE PLOTS
# ==============================================================================
def send_bbw_email(hits, bar_label, total_scanned):
    now_str = datetime.now(IST).strftime("%d-%b %H:%M:%S")
    hits_100 = [h for h in hits if h["hit_100"]]
    hits_50_only = [h for h in hits if not h["hit_100"]]

    subject = (
        f"📉 {TIMEFRAME} BBW%(20,2 EMA) Squeeze [{DATA_SEGMENT}] | "
        f"100-Bar Low: {len(hits_100)} | 50-Bar Low: {len(hits_50_only)} - [{bar_label}] ({now_str})"
    )

    headers = ["Symbol", "Src", "Alert", "BBW %", "Prev 50L", "Prev 100L", "Close", "100B Low (+%)", "EMA(20)", "Bias", "Bar"]
    rows = [
        [
            h["symbol"],
            h["src_label"],
            h["alert_tier"],
            f"{h['bbw_pct']:.2f}%",
            f"{h['prev_50_min']:.2f}%",
            f"{h['prev_100_min']:.2f}%" if h["prev_100_min"] is not None else "-",
            f"{h['close']:.2f}",
            f"{h['price_low_100']:.2f} (+{h['pct_above_100l']:.1f}%)",
            f"{h['ema20']:.2f}",
            h["ema_bias"],
            h["bar_iso"],
        ]
        for h in hits
    ]

    plain_body = tabulate(rows, headers=headers, tablefmt="simple") if rows else f"No 50-bar or 100-bar BBW% lows above 100-bar price low on {TIMEFRAME}."
    print(f"\n📊 {subject}\n{plain_body}\n", flush=True)

    if not SENDER_EMAIL or not RECEIVER_EMAIL or not APP_PASSWORD:
        print("⚠️ Email credentials missing. Skipping email dispatch.", flush=True)
        return

    syms_100 = ", ".join(h["symbol"] for h in hits_100) or "None"
    syms_50 = ", ".join(h["symbol"] for h in hits_50_only) or "None"

    th_html = "".join(
        f'<th style="background:#1e293b;color:#fff;padding:8px 11px;border:1px solid #cbd5e1;text-align:left;white-space:nowrap;font-size:14px;">{c}</th>'
        for c in headers
    )
    tr_html = []
    for idx, r in enumerate(rows):
        is_100 = r[2] == "100-BAR LOW"
        bg = "#fef2f2" if is_100 else ("#fff7ed" if idx % 2 == 0 else "#ffffff")
        tds = "".join(
            f'<td style="padding:7px 11px;border:1px solid #cbd5e1;white-space:nowrap;font-size:14px;font-weight:{"700" if (i in (0,2,3)) else "400"};color:{"#b91c1c" if (i == 2 and is_100) else "#0f172a"};">{val}</td>'
            for i, val in enumerate(r)
        )
        tr_html.append(f'<tr style="background:{bg};">{tds}</tr>')

    table_html = (
        f'<div style="overflow-x:auto;margin:12px 0 18px 0;"><table style="border-collapse:collapse;font-family:Consolas,monospace;"><thead><tr>{th_html}</tr></thead><tbody>{"".join(tr_html)}</tbody></table></div>'
        if rows
        else f"<p style='color:#64748b;'>No stocks hit a 50-bar or 100-bar BBW% low with Close above 100-bar lowest low on {TIMEFRAME}.</p>"
    )

    inline_hits = hits[:MAX_INLINE_EMAIL_PLOTS]
    charts_html = ""
    if inline_hits:
        charts_html = f"<p><strong>📈 Top {len(inline_hits)} Tightest BBW% Squeeze Charts (All {len(hits)} PNGs uploaded to GitHub Actions Artifacts):</strong></p>"
        for i, h in enumerate(inline_hits):
            if h.get("plot_path") and os.path.exists(h["plot_path"]):
                charts_html += f'<div style="margin-bottom:14px;"><img src="cid:bbw_plot_{i}" style="max-width:100%;border:1px solid #cbd5e1;border-radius:4px;" /></div>'

    fallback_note = (
        "<p style='font-size:12px;color:#64748b;'>* <code>NSE*</code> indicates automatic continuous NSE Spot fallback because the single near-month NFO contract had fewer than 120 bars for the 100-bar lookback.</p>"
        if any(h["src_label"] == "NSE*" for h in hits)
        else ""
    )

    html_body = f"""
    <html>
    <body style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Arial,sans-serif;font-size:14px;color:#0f172a;">
      <p style="font-size:16px;margin:0 0 6px 0;"><strong>📉 {TIMEFRAME} Bollinger BandWidth % (20, 2 EMA) Compression Scanner ({DATA_SEGMENT})</strong></p>
      <p style="color:#475569;margin:0 0 12px 0;">
        <strong>Timeframe:</strong> {TIMEFRAME} &nbsp;|&nbsp;
        <strong>Filter:</strong> Close &gt; Prev 100-Bar Low &nbsp;|&nbsp;
        <strong>Bar:</strong> {bar_label} &nbsp;|&nbsp;
        <strong>Scanned:</strong> {total_scanned} &nbsp;|&nbsp;
        <strong>100-Bar Low:</strong> {len(hits_100)} &nbsp;|&nbsp;
        <strong>50-Bar Low Only:</strong> {len(hits_50_only)}
      </p>
      <p style="margin:0 0 4px 0;"><strong>🔥 100-BAR LOW ({len(hits_100)}):</strong></p>
      <pre style="background:#fef2f2;border:1px solid #fecaca;padding:8px;border-radius:4px;margin:0 0 10px 0;white-space:pre-wrap;">{syms_100}</pre>
      <p style="margin:0 0 4px 0;"><strong>🟠 50-BAR LOW ({len(hits_50_only)}):</strong></p>
      <pre style="background:#fff7ed;border:1px solid #fed7aa;padding:8px;border-radius:4px;margin:0 0 12px 0;white-space:pre-wrap;">{syms_50}</pre>
      {table_html}
      {fallback_note}
      {charts_html}
    </body>
    </html>
    """

    msg_root = MIMEMultipart("related")
    msg_root["From"] = SENDER_EMAIL
    msg_root["To"] = RECEIVER_EMAIL
    msg_root["Subject"] = subject

    msg_alt = MIMEMultipart("alternative")
    msg_alt.attach(MIMEText(plain_body, "plain"))
    msg_alt.attach(MIMEText(html_body, "html"))
    msg_root.attach(msg_alt)

    for i, h in enumerate(inline_hits):
        p = h.get("plot_path")
        if p and os.path.exists(p):
            with open(p, "rb") as img_f:
                img = MIMEImage(img_f.read(), _subtype="png")
                img.add_header("Content-ID", f"<bbw_plot_{i}>")
                img.add_header("Content-Disposition", "inline", filename=os.path.basename(p))
                msg_root.attach(img)

    for attempt in range(1, 4):
        try:
            with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30) as server:
                server.login(SENDER_EMAIL, APP_PASSWORD)
                server.send_message(msg_root)
            print(f"✅ Email sent to {RECEIVER_EMAIL} ({TIMEFRAME} | 100L: {len(hits_100)}, 50L: {len(hits_50_only)})!", flush=True)
            return
        except Exception as e:
            print(f"⚠️ Email attempt {attempt}/3 failed: {e}", flush=True)
            time.sleep(3)

# ==============================================================================
# 7. SCANNER EXECUTION & MULTI-TIMEFRAME CLOCK
# ==============================================================================
def get_expected_bar_label(now_ist):
    if TIMEFRAME == "DAILY":
        return now_ist.strftime("%Y-%m-%d") if now_ist.time() >= dtime(15, 45) else None

    mins = TF_SETTINGS[TIMEFRAME]["minutes"]
    session_close = dtime(15, 45) if DATA_SEGMENT == "NFO" else dtime(15, 30)
    session_total_mins = 390 if DATA_SEGMENT == "NFO" else 375

    first_close = (datetime.combine(now_ist.date(), dtime(9, 15)) + timedelta(minutes=mins)).time()
    if now_ist.time() < first_close:
        return None
    if now_ist.time() >= session_close:
        last_start_mins = (9 * 60 + 15) + ((session_total_mins - 1) // mins) * mins
        bar_start = now_ist.replace(hour=last_start_mins // 60, minute=last_start_mins % 60, second=0, microsecond=0)
    else:
        mins_since_open = (now_ist.hour * 60 + now_ist.minute) - (9 * 60 + 15)
        completed = mins_since_open // mins
        start_mins = (9 * 60 + 15) + (completed - 1) * mins
        bar_start = now_ist.replace(hour=start_mins // 60, minute=start_mins % 60, second=0, microsecond=0)
    return bar_start.strftime("%Y-%m-%d %H:%M")

def run_bbw_scanner(force_scan=False):
    now_ist = datetime.now(IST)
    memory = load_memory()
    mem_key = f"last_bar_{TIMEFRAME}_{DATA_SEGMENT}"
    expected_bar = get_expected_bar_label(now_ist)

    if not force_scan and expected_bar is not None:
        if memory.get(mem_key) == expected_bar:
            print(f"ℹ️ {TIMEFRAME} Bar [{expected_bar}] already scanned. Skipping.", flush=True)
            return

    get_definedge_session_key()
    eq_map, fut_map = load_definedge_fno_tokens()
    symbols = sorted((fut_map if DATA_SEGMENT == "NFO" else eq_map).keys())

    lookback_days = TF_SETTINGS[TIMEFRAME]["lookback_days"]
    start_dt = (now_ist - timedelta(days=lookback_days)).replace(hour=9, minute=15, second=0, microsecond=0)
    print(
        f"\n🔎 Scanning {len(symbols)} {DATA_SEGMENT} symbols on {TIMEFRAME} BBW%(20, 2 EMA) "
        f"[Close > 100B Low | Lookback: {lookback_days}d | Target: {expected_bar or 'LATEST'}]...",
        flush=True,
    )

    def _scan_one(sym):
        try:
            df_tf, src_lbl = load_tf_bars(sym, eq_map, fut_map, start_dt, now_ist)
            if df_tf.empty:
                return None
            return evaluate_bbw(sym, df_tf, src_lbl)
        except Exception as e:
            print(f"  ⚠️ Error on {sym}: {e}", flush=True)
            return None

    with ThreadPoolExecutor(max_workers=14) as executor:
        raw_hits = [r for r in executor.map(_scan_one, symbols) if r is not None]

    hits = sorted(raw_hits, key=lambda x: (not x["hit_100"], x["bbw_pct"]))
    for h in hits:
        h["plot_path"] = save_bbw_plot(h, out_dir=PLOT_DIR)

    bar_used = expected_bar or (hits[0]["bar_iso"] if hits else "LATEST")
    if expected_bar:
        memory[mem_key] = expected_bar
        save_memory(memory)

    n100 = sum(h["hit_100"] for h in hits)
    n50 = sum(not h["hit_100"] for h in hits)
    print(f"📌 Found {len(hits)} squeezes on {TIMEFRAME} (100L: {n100}, 50L only: {n50}).", flush=True)
    if hits or force_scan:
        send_bbw_email(hits, bar_used, len(symbols))

def heartbeat_sleep(target_dt):
    while True:
        rem = (target_dt - datetime.now(IST)).total_seconds()
        if rem <= 0:
            break
        time.sleep(min(30.0, rem))

def stay_awake_clock():
    now_ist = datetime.now(IST)
    session_mode = os.environ.get("SESSION_MODE", "AUTO").strip().upper()
    print(
        f"🕒 Starting {TIMEFRAME} BBW%(20,2 EMA) Scanner at {now_ist.strftime('%Y-%m-%d %H:%M:%S IST')} "
        f"(Mode: {session_mode} | Segment: {DATA_SEGMENT})",
        flush=True,
    )

    market_end = dtime(15, 48) if (DATA_SEGMENT == "NFO" or TIMEFRAME == "DAILY") else dtime(15, 32)
    is_weekday = now_ist.weekday() < 5
    in_market_window = is_weekday and (dtime(9, 0) <= now_ist.time() <= market_end)

    if session_mode == "SINGLE_RUN" or not in_market_window:
        print("⚡ Running immediate single-pass exploratory scan...", flush=True)
        run_bbw_scanner(force_scan=True)
        return

    checkpoints = TF_SETTINGS[TIMEFRAME]["checkpoints"]
    session_cutoff = dtime(12, 48) if (session_mode == "MORNING" and TIMEFRAME != "DAILY") else market_end

    if now_ist.time() >= checkpoints[0]:
        print("🚀 Running immediate startup pass...", flush=True)
        run_bbw_scanner(force_scan=True)

    while True:
        now_ist = datetime.now(IST)
        if now_ist.time() > session_cutoff:
            print(f"⏹️ Reached session cutoff ({session_cutoff}). Exiting cleanly.", flush=True)
            break

        today_date = now_ist.date()
        future_points = [
            IST.localize(datetime.combine(today_date, cp))
            for cp in checkpoints
            if cp > now_ist.time() and cp <= session_cutoff
        ]
        if not future_points:
            print(f"✅ All {TIMEFRAME} checkpoints for {session_mode} completed.", flush=True)
            break

        next_dt = future_points[0]
        sleep_mins = round((next_dt - now_ist).total_seconds() / 60.0, 1)
        print(f"💤 Sleeping {sleep_mins} min until next {TIMEFRAME} checkpoint: {next_dt.strftime('%H:%M:%S IST')}...", flush=True)
        heartbeat_sleep(next_dt)

        print(f"\n🔔 {TIMEFRAME} Checkpoint reached at {datetime.now(IST).strftime('%H:%M:%S IST')}. Running scan...", flush=True)
        run_bbw_scanner(force_scan=False)

if __name__ == "__main__":
    stay_awake_clock()
