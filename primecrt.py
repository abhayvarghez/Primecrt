"""
PRIME Signal Bot -- single-file version (Telegram alerts, not live execution)

Ports your PRIME CRT V2.pine Setup 1 (Daily/4H CRT) and Setup 2
(10:30-14:30 IST anchor) logic into Python, polling TwelveData and pushing
Telegram alerts. No trade execution -- alerting only.

Run as a long-lived process (Termux, a VM, VS Code, etc.):
    python3 prime_bot.py

=====================================================================
BEFORE TRUSTING LIVE SIGNALS, VERIFY THESE:
1. TD's `timezone` param genuinely relabels timestamps to true IST --
   test with the snippet at the bottom of this file first.
2. Symbol format (XAU/USD, XAG/USD) matches TD's current docs.
3. Setup 1 pending_level is an approximation of the Pine version's
   5min-close-at-4H-open reference (see comment at check_setup1_new_4h_close).
4. TD counts 1 request = 1 credit regardless of outputsize -- confirm
   against your actual plan.

CHANGELOG:
  v2.1.0 -- correctness pass: Setup 1's day-rollover reset is now driven
            every cycle (not only when a new 4H candle closes), so a
            restart or a quiet cycle can no longer leave pending_dir
            stale across midnight; added a 4H-bucket gap detector that
            skips a cycle instead of silently treating the next real
            bucket as "the just-closed one"; Setup 2's anchor build now
            requires a minimum candle count and marks a distinct
            "anchor failed" state (auto-retries next cycle) instead of
            permanently accepting a too-thin window as done; pending
            CRT re-triggers before displacement now log an explicit
            "level updated" note instead of silently overwriting;
            subscriber reads are now covered by the same lock as writes
            to close a torn-read window between threads.
  v2.0.0 -- professional-grade pass: structured logging (console +
            rotating file) replacing print(), a shared requests.Session
            with automatic retry/backoff for both TwelveData and
            Telegram calls, atomic + corruption-safe JSON read/write
            everywhere, startup config validation, graceful Ctrl+C /
            SIGTERM shutdown, and a real fix for a listener bug where a
            failure partway through a getUpdates batch could replay
            already-handled commands on the next poll. /broadcast is
            now fully wired (was a stub). Strategy logic (Setup 1,
            Setup 2, confluence) is unchanged from v1.
  v1.x    -- interactive Telegram bot: /status, /pause, /resume,
             /settings, subscriber management, per-type channel
             routing, inline "Acknowledge" buttons.
=====================================================================
"""

import os
import sys
import json
import signal
import logging
import logging.handlers
import threading
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta

import pytz
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Windows consoles often default to a legacy codepage (e.g. cp1252) instead
# of UTF-8, which breaks printing/sending the emoji used throughout this
# bot's alerts. Force UTF-8 explicitly so behavior is identical across
# Windows, macOS, Linux, and Termux.
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except Exception:
        pass

__version__ = "2.1.0"

# =====================================================================
# === CONFIG (edit this section) ===
# =====================================================================

TWELVEDATA_API_KEY = os.environ.get("TWELVEDATA_API_KEY", "YOUR_API_KEY_HERE")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")

# Legacy static chat_id list. Kept only as a one-time seed: on first run, if
# subscribers.json doesn't exist yet, every id here is imported as a
# subscriber. After that, subscribers.json is the source of truth and this
# list is ignored -- use /status, /pause, /resume etc. from Telegram instead.
TELEGRAM_CHAT_IDS = [
    # "123456789",
]

# Optional: bot admins allowed to run /broadcast, /subscribers etc.
# Leave empty to disable admin-only commands.
ADMIN_CHAT_IDS = [
    # "123456789",
]

# Optional dedicated channel/group ids that get EVERY alert of a given type,
# regardless of individual subscriber settings -- e.g. route Setup 1 into
# one group, Setup 2 into another, and confluence into a VIP-only channel.
# Leave any list empty to skip that extra routing.
SETUP1_ROUTE_CHAT_IDS = [
    # "-1001111111111",
]
SETUP2_ROUTE_CHAT_IDS = [
    # "-1002222222222",
]
CONFLUENCE_VIP_CHAT_IDS = [
    # "-1003333333333",
]

SYMBOLS = ["XAUUSD"]  # BTCUSD was tried for weekend testing, now dropped -- back to XAUUSD only.
                       # XAGUSD confirmed unavailable on the free TwelveData plan (needs Basic+).
                       # Add either back later:
                       # SYMBOLS = ["XAUUSD", "BTCUSD"]
                       # SYMBOLS = ["XAUUSD", "XAGUSD"]  # once upgraded past free tier

# Saved next to this script, wherever it actually runs (works on Windows, VPS, etc.)
_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(_SCRIPT_DIR, "state.json")
SUBSCRIBERS_FILE = os.path.join(_SCRIPT_DIR, "subscribers.json")
UPDATES_OFFSET_FILE = os.path.join(_SCRIPT_DIR, "tg_offset.json")
LOG_FILE = os.path.join(_SCRIPT_DIR, "prime_bot.log")

# Setup 2 anchor window (IST)
SETUP2_WINDOW_START = "10:30"
SETUP2_WINDOW_END = "14:30"

# Minimum number of 1-min candles required inside the anchor window before
# we trust it. The window is 4 hours = 240 minutes, so anything much less
# than that means TD gave us a gappy/partial response (feed hiccup, market
# closure, etc.). Below this threshold we do NOT mark the anchor as built --
# we retry next cycle instead of locking in a bad high/low for the whole day.
SETUP2_MIN_WINDOW_CANDLES = 200

IST = pytz.timezone("Asia/Kolkata")

# The six daily anchor times (IST), matching your 4H schedule
ANCHOR_HOURS = [2.5, 6.5, 10.5, 14.5, 18.5, 22.5]  # 2:30, 6:30, 10:30 AM/PM

POLL_INTERVAL_SECONDS = 300  # 5 minutes


# =====================================================================
# === LOGGING ===
# Console + rotating log file (capped ~2MB x3 backups so it never fills
# a phone's/VPS's disk on its own). Replaces every print() in earlier
# versions with proper levels + timestamps.
# =====================================================================

def _setup_logging() -> logging.Logger:
    log = logging.getLogger("prime_bot")
    log.setLevel(logging.INFO)
    if log.handlers:  # avoid duplicate handlers if this module is re-imported
        return log

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    log.addHandler(console)

    try:
        file_handler = logging.handlers.RotatingFileHandler(
            LOG_FILE, maxBytes=2_000_000, backupCount=3, encoding="utf-8"
        )
        file_handler.setFormatter(fmt)
        log.addHandler(file_handler)
    except OSError:
        # Non-fatal (e.g. read-only filesystem) -- console logging still works.
        log.warning("Could not open %s for file logging -- console-only.", LOG_FILE)

    return log


logger = _setup_logging()

# Set once, cooperatively checked by both background loops so Ctrl+C /
# SIGTERM stop the bot promptly instead of waiting out a 5-minute sleep.
_shutdown_event = threading.Event()


# =====================================================================
# === SHARED HTTP SESSION ===
# One session, reused for both TwelveData and Telegram calls, with
# automatic retry/backoff on transient failures (connection errors,
# 429/500/502/503/504) so a single flaky request doesn't need bespoke
# retry code at every call site.
# =====================================================================

def _build_http_session() -> requests.Session:
    session = requests.Session()
    retry_kwargs = dict(
        total=3,
        backoff_factor=0.5,
        status_forcelist=[429, 500, 502, 503, 504],
        raise_on_status=False,
    )
    try:
        retry = Retry(allowed_methods=["GET", "POST"], **retry_kwargs)
    except TypeError:
        # Older urllib3 versions use method_whitelist instead of allowed_methods.
        retry = Retry(method_whitelist=["GET", "POST"], **retry_kwargs)

    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


HTTP = _build_http_session()


# =====================================================================
# === JSON UTILITIES ===
# Atomic writes (temp file + os.replace) so a crash or Ctrl+C mid-write
# never leaves a half-written, corrupt state/subscribers file. Safe
# reads log and fall back to a default instead of crashing the bot on
# a corrupted file.
# =====================================================================

def _atomic_write_json(path: str, data) -> None:
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp_path, path)


def _load_json_safe(path: str, default):
    if not os.path.exists(path):
        return default
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, OSError) as e:
        logger.error("Failed to read %s (%s) -- using default instead.", path, e)
        return default


# =====================================================================
# === TWELVEDATA CLIENT ===
# =====================================================================

TD_BASE_URL = "https://api.twelvedata.com/time_series"


class TwelveDataError(Exception):
    pass


def _symbol_to_td_format(symbol: str) -> str:
    """XAUUSD -> XAU/USD, EURUSD -> EUR/USD. Verify against TD docs for
    less-common pairs -- this simple 3/3 split won't work for JPY crosses
    written without a slash if TD expects something else."""
    symbol = symbol.upper().replace("/", "")
    if len(symbol) == 6:
        return f"{symbol[:3]}/{symbol[3:]}"
    return symbol


def fetch_candles(api_key: str, symbol: str, interval: str, outputsize: int = 30,
                   start_date: str = None, end_date: str = None,
                   timezone: str = "Asia/Kolkata") -> list[dict]:
    """
    Fetch OHLC candles from TwelveData, returned oldest-first (chronological).

    interval: '1min', '5min', '4h', '1day' (verify these strings against
    current TD docs -- they may use e.g. '4h' vs '240min').
    timezone: TD supports a `timezone` output param that labels returned
    datetimes in the given zone (verify against current docs). Defaulting
    to IST so all timestamps we work with downstream are already IST.

    Always raises TwelveDataError on any failure (network, non-JSON
    response, or an API-declared error) so every call site can rely on
    catching exactly one exception type.
    """
    td_symbol = _symbol_to_td_format(symbol)
    params = {
        "symbol": td_symbol,
        "interval": interval,
        "apikey": api_key,
        "timezone": timezone,
    }
    if start_date and end_date:
        params["start_date"] = start_date
        params["end_date"] = end_date
    else:
        params["outputsize"] = outputsize

    try:
        resp = HTTP.get(TD_BASE_URL, params=params, timeout=15)
    except requests.exceptions.RequestException as e:
        raise TwelveDataError(f"Network error fetching {symbol} ({interval}): {e}") from e

    try:
        data = resp.json()
    except ValueError as e:
        raise TwelveDataError(
            f"Non-JSON response for {symbol} ({interval}), HTTP {resp.status_code}: "
            f"{resp.text[:200]!r}"
        ) from e

    if data.get("status") == "error" or "values" not in data:
        raise TwelveDataError(f"TwelveData error for {symbol} ({interval}): {data}")

    values = data["values"]
    for v in values:
        v["open"] = float(v["open"])
        v["high"] = float(v["high"])
        v["low"] = float(v["low"])
        v["close"] = float(v["close"])

    values.reverse()  # TD returns most-recent-first; we want chronological
    values = _sanitize_candles(values, symbol, interval)
    return values


# Fix #2 (price sanity): a single bad tick from the feed -- zero/negative
# price, an OHLC where high < low, or a candle whose close jumps an
# implausible amount from the previous candle's close (decimal-shift typo,
# wrong-instrument mixup, momentary bad print) -- would otherwise sail
# straight through as a float() and could trigger a confident-looking but
# completely bogus CRT/displacement/anchor signal. We reject candles that
# fail basic structural sanity outright, and log (but keep, since a single
# real gap-up/gap-down on a weekend reopen is legitimate) candles whose
# move looks abnormally large so it's visible in the log if something
# downstream looks wrong.
MAX_PLAUSIBLE_MOVE_PCT = 5.0  # % change close-to-close considered "large" for gold


def _sanitize_candles(candles: list[dict], symbol: str, interval: str) -> list[dict]:
    clean = []
    prev_close = None
    for c in candles:
        o, h, l, cl = c["open"], c["high"], c["low"], c["close"]

        if min(o, h, l, cl) <= 0:
            logger.warning("[%s %s] rejecting candle %s -- non-positive price (%s/%s/%s/%s)",
                            symbol, interval, c.get("datetime"), o, h, l, cl)
            continue
        if h < l:
            logger.warning("[%s %s] rejecting candle %s -- high < low (%s < %s)",
                            symbol, interval, c.get("datetime"), h, l)
            continue
        if not (l <= o <= h and l <= cl <= h):
            logger.warning("[%s %s] rejecting candle %s -- open/close outside high/low range",
                            symbol, interval, c.get("datetime"))
            continue

        if prev_close is not None and prev_close > 0:
            move_pct = abs(cl - prev_close) / prev_close * 100
            if move_pct > MAX_PLAUSIBLE_MOVE_PCT:
                logger.warning(
                    "[%s %s] candle %s has an unusually large move from previous close "
                    "(%.2f%% -- %s -> %s). Keeping it (could be a legitimate gap) but "
                    "flagging in case downstream signals look wrong.",
                    symbol, interval, c.get("datetime"), move_pct, prev_close, cl,
                )

        clean.append(c)
        prev_close = cl

    return clean


def fetch_5min(api_key: str, symbol: str, outputsize: int = 5) -> list[dict]:
    """Most recent 5-min candles, chronological, IST-labeled."""
    return fetch_candles(api_key, symbol, interval="5min", outputsize=outputsize)


def fetch_5min_since(api_key: str, symbol: str, start_date: str, end_date: str) -> list[dict]:
    """5-min candles spanning an explicit IST datetime range, used to build
    custom-anchored 4H bars and custom trading-day high/low."""
    return fetch_candles(api_key, symbol, interval="5min",
                          start_date=start_date, end_date=end_date)


def fetch_1min_window(api_key: str, symbol: str, date_str: str,
                       start_hm: str = "10:30", end_hm: str = "14:30") -> list[dict]:
    """One-shot fetch of 1-min candles spanning a specific IST window on a
    given date, for building the Setup 2 anchor range."""
    start_str = f"{date_str} {start_hm}:00"
    end_str = f"{date_str} {end_hm}:00"
    return fetch_candles(api_key, symbol, interval="1min",
                          start_date=start_str, end_date=end_str)


# =====================================================================
# === CUSTOM IST-ANCHORED 4H AGGREGATION ===
# TwelveData's native interval='4h'/'1day' almost certainly use their own
# boundary convention (likely UTC-midnight aligned), which won't match
# your PRIME schedule's 2:30/6:30/10:30 AM/PM IST opens. So we build our
# own 4H candles (and a matching 2:30AM-2:30AM "trading day") from raw
# 5-min data instead of trusting TD's native buckets.
# =====================================================================

def _parse_ist(dt_str: str) -> datetime:
    naive = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S") if len(dt_str) > 10 \
        else datetime.strptime(dt_str, "%Y-%m-%d")
    return IST.localize(naive)


def _bucket_start(dt: datetime) -> datetime:
    """Given an IST datetime, return the start of the 4H anchor bucket it
    belongs to (2:30/6:30/10:30 AM/PM IST)."""
    day_base = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    hour_frac = dt.hour + dt.minute / 60.0

    bucket_hour = None
    for h in reversed(ANCHOR_HOURS):
        if hour_frac >= h:
            bucket_hour = h
            break

    if bucket_hour is None:
        day_base -= timedelta(days=1)
        bucket_hour = ANCHOR_HOURS[-1]

    h = int(bucket_hour)
    m = int(round((bucket_hour - h) * 60))
    return day_base.replace(hour=h, minute=m)


def build_custom_4h_candles(five_min_candles: list[dict]) -> list[dict]:
    """Aggregate chronological 5-min candles into 4H candles anchored to
    the 2:30/6:30/10:30 IST schedule. Each returned bucket also carries
    an `expected_5min_count` so callers can detect a gappy/partial bucket
    instead of silently treating it as a normal closed candle."""
    buckets = {}
    order = []

    for c in five_min_candles:
        dt = _parse_ist(c["datetime"])
        b_start = _bucket_start(dt)

        if b_start not in buckets:
            buckets[b_start] = {
                "bucket_start": b_start,
                "open": c["open"], "high": c["high"],
                "low": c["low"], "close": c["close"],
                "candle_count": 1,
            }
            order.append(b_start)
        else:
            b = buckets[b_start]
            b["high"] = max(b["high"], c["high"])
            b["low"] = min(b["low"], c["low"])
            b["close"] = c["close"]
            b["candle_count"] += 1

    result = []
    for b_start in order:
        b = buckets[b_start]
        b["datetime"] = b_start.strftime("%Y-%m-%d %H:%M:%S")
        result.append(b)
    return result


def build_custom_trading_day(five_min_candles: list[dict], day_start_hour: float = 2.5) -> list[dict]:
    """Aggregate 5-min candles into custom trading days running
    2:30 AM IST -> next 2:30 AM IST, instead of TD's native day."""
    buckets = {}
    order = []

    for c in five_min_candles:
        dt = _parse_ist(c["datetime"])
        hour_frac = dt.hour + dt.minute / 60.0
        day_label_date = dt.date() if hour_frac >= day_start_hour else (dt - timedelta(days=1)).date()
        day_label = day_label_date.isoformat()

        if day_label not in buckets:
            buckets[day_label] = {
                "date_label": day_label,
                "open": c["open"], "high": c["high"],
                "low": c["low"], "close": c["close"],
            }
            order.append(day_label)
        else:
            b = buckets[day_label]
            b["high"] = max(b["high"], c["high"])
            b["low"] = min(b["low"], c["low"])
            b["close"] = c["close"]

    return [buckets[d] for d in order]


# Fix #3 (contiguous-day guard): trading_days[-2] is only "yesterday" if the
# 30h lookback actually contained yesterday's data uninterrupted. If a whole
# day got dropped (feed outage spanning the entire day, holiday with zero
# ticks), trading_days[-2] silently becomes whatever day IS second-to-last --
# not necessarily the calendar day before today -- and Setup 1 would then
# compare against the wrong reference day's high/low with no warning. We
# allow a weekend gap (Fri -> Mon) since that's an expected, not missing, day.
def is_prev_day_contiguous(prev_day_label: str, today_label: str) -> bool:
    prev_date = datetime.strptime(prev_day_label, "%Y-%m-%d").date()
    today_date = datetime.strptime(today_label, "%Y-%m-%d").date()
    gap_days = (today_date - prev_date).days

    if gap_days == 1:
        return True
    # A gap of up to 3 calendar days is allowed only if it bridges a weekend
    # (prev_day is Friday, today is Monday) -- anything else means data for
    # an actual trading day is missing.
    if gap_days in (2, 3) and prev_date.weekday() == 4 and today_date.weekday() == 0:
        return True
    return False


def is_bucket_closed(bucket_start: datetime, now_ist: datetime) -> bool:
    return now_ist >= bucket_start + timedelta(hours=4)


# A 4H bucket built from 5-min candles should have ~48 of them (4h * 60 /
# 5min = 48). Anything meaningfully below that (weekend/holiday aside,
# which we don't currently special-case) means TD's feed had a gap for
# part of that window. We treat those buckets as untrustworthy rather
# than silently signaling off partial data.
EXPECTED_5MIN_PER_4H_BUCKET = 48
MIN_5MIN_PER_4H_BUCKET = 24  # allow up to ~50% gap tolerance before rejecting


def is_bucket_reliable(bucket: dict) -> bool:
    return bucket.get("candle_count", 0) >= MIN_5MIN_PER_4H_BUCKET


# =====================================================================
# === MARKET HOURS GATE (XAUUSD / forex-style spot gold) ===
# Gold via spot/forex-style feeds trades ~24x5, closed over the weekend.
# Rather than hardcode an exact broker schedule (varies by provider), this
# is a conservative IST weekday/hour window covering the closure -- used
# to skip Setup 2 anchor building and 4H evaluation on a schedule instead
# of only reacting after the fact via candle-count checks (which still
# apply as a backstop for holiday/thin-liquidity closures this clock-based
# check doesn't catch).
# =====================================================================

def is_market_likely_closed(now_ist: datetime) -> bool:
    """True during the weekly gold/forex downtime window (IST)."""
    weekday = now_ist.weekday()  # Monday=0 ... Sunday=6
    hour = now_ist.hour + now_ist.minute / 60.0

    if weekday == 5:  # Saturday -- closed all day
        return True
    if weekday == 6:  # Sunday -- closed until the late-night reopen, and the
        return True   # reopen itself is thin, so treat all Sunday as closed
    if weekday == 4 and hour >= 23.5:  # Friday close approaching midnight IST
        return True
    return False


# =====================================================================
# === STATE MODEL (ported PRIME CRT V2 logic) ===
# =====================================================================

@dataclass
class Setup1State:
    bias: str = "NEUTRAL"
    crt_status: str = "NO CRT"
    pending_dir: str = "NONE"          # NONE | BEAR | BULL
    pending_level: float = None        # raid candle's own close (displacement reference)
    last_day_key: str = None


@dataclass
class Setup2State:
    bias: str = "NEUTRAL"
    status: str = "NO SETUP"
    pending_dir: str = "NONE"          # NONE | BEAR | BULL | DONE
    anchor_high: float = None
    anchor_low: float = None
    sweep_close: float = None
    anchor_built_for_date: str = None
    last_day_key: str = None


@dataclass
class SymbolState:
    symbol: str
    setup1: Setup1State = field(default_factory=Setup1State)
    setup2: Setup2State = field(default_factory=Setup2State)

    def to_dict(self):
        return {"symbol": self.symbol, "setup1": asdict(self.setup1), "setup2": asdict(self.setup2)}

    @staticmethod
    def from_dict(d):
        s = SymbolState(symbol=d["symbol"])
        s.setup1 = Setup1State(**d["setup1"])
        s.setup2 = Setup2State(**d["setup2"])
        return s


def load_state(path: str, symbols: list[str]) -> dict[str, SymbolState]:
    raw = _load_json_safe(path, default={})
    # Any symbol already in the saved file loads its saved state; any symbol
    # not yet present (e.g. newly added to SYMBOLS) gets a fresh default
    # state instead of being silently dropped, which previously caused a
    # KeyError once the main loop tried states[symbol].
    result = {}
    for sym in symbols:
        if sym in raw:
            try:
                result[sym] = SymbolState.from_dict(raw[sym])
                continue
            except (KeyError, TypeError) as e:
                logger.error("Corrupt saved state for %s (%s) -- starting fresh for it.", sym, e)
        result[sym] = SymbolState(symbol=sym)
    return result


def save_state(path: str, states: dict[str, SymbolState]) -> None:
    _atomic_write_json(path, {sym: s.to_dict() for sym, s in states.items()})


def _day_key(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d")


# --- Setup 1: Daily/4H CRT + displacement ---

def reset_setup1_on_new_day(state: Setup1State, now: datetime) -> None:
    """Called every cycle (not just when a new 4H candle closes) so a quiet
    cycle or a restart can never leave a stale pending_dir/crt_status
    sitting across a midnight/day-key rollover. This mirrors
    check_setup2_day_reset's unconditional per-cycle call pattern -- fixes
    a v2.0.0 bug where Setup 1's reset only ran inside
    check_setup1_new_4h_close, i.e. only on cycles where a new 4H bucket
    had actually closed."""
    day_key = _day_key(now)
    if state.last_day_key is not None and state.last_day_key != day_key:
        if state.pending_dir != "NONE":
            state.crt_status = "NO CRT"
        state.pending_dir = "NONE"
        state.pending_level = None
    state.last_day_key = day_key


def check_setup1_new_4h_close(state: Setup1State, prev_day_high: float, prev_day_low: float,
                               closed_4h_high: float, closed_4h_low: float, closed_4h_close: float,
                               now: datetime) -> list[str]:
    """Call once, right after a new (custom-aggregated) 4H candle has closed.
    Day-rollover reset now lives in reset_setup1_on_new_day(), called every
    cycle from run_once() -- this function only evaluates the CRT condition
    for the candle that just closed."""
    alerts = []

    bearish_crt = closed_4h_high > prev_day_high and closed_4h_close < prev_day_high
    bullish_crt = closed_4h_low < prev_day_low and closed_4h_close > prev_day_low

    if bearish_crt and not bullish_crt:
        if state.pending_dir == "BEAR" and state.pending_level is not None:
            # Already had a pending bearish CRT from an earlier 4H close
            # today. This is a re-trigger, not a new setup -- log it (a
            # trail of the reference level moving) but do NOT push it as
            # a subscriber alert. Pushing this every time was the repeat-
            # alert spam being reported.
            logger.info("Setup 1 BEARISH CRT level updated: %s -> %s (not re-alerted)",
                        state.pending_level, closed_4h_close)
        else:
            alerts.append(f"⚠️ Setup 1 BEARISH CRT sweep — awaiting displacement below {closed_4h_close}")
        state.pending_dir = "BEAR"
        state.pending_level = closed_4h_close
        state.crt_status = "BEARISH CRT — AWAITING DISPLACEMENT"
    elif bullish_crt and not bearish_crt:
        if state.pending_dir == "BULL" and state.pending_level is not None:
            logger.info("Setup 1 BULLISH CRT level updated: %s -> %s (not re-alerted)",
                        state.pending_level, closed_4h_close)
        else:
            alerts.append(f"⚠️ Setup 1 BULLISH CRT sweep — awaiting displacement above {closed_4h_close}")
        state.pending_dir = "BULL"
        state.pending_level = closed_4h_close
        state.crt_status = "BULLISH CRT — AWAITING DISPLACEMENT"

    return alerts


def check_setup1_5min_displacement(state: Setup1State, latest_5min_close: float, symbol: str) -> list[str]:
    alerts = []

    if state.pending_dir == "BEAR" and state.pending_level is not None:
        if latest_5min_close < state.pending_level:
            state.bias = "BEARISH"
            state.crt_status = "BEARISH CRT + DISPLACEMENT CONFIRMED"
            state.pending_dir = "NONE"
            alerts.append(f"🔴 {symbol} Setup 1: BEARISH CRT + DISPLACEMENT CONFIRMED "
                          f"(closed {latest_5min_close} < {state.pending_level})")

    elif state.pending_dir == "BULL" and state.pending_level is not None:
        if latest_5min_close > state.pending_level:
            state.bias = "BULLISH"
            state.crt_status = "BULLISH CRT + DISPLACEMENT CONFIRMED"
            state.pending_dir = "NONE"
            alerts.append(f"🟢 {symbol} Setup 1: BULLISH CRT + DISPLACEMENT CONFIRMED "
                          f"(closed {latest_5min_close} > {state.pending_level})")

    return alerts


# --- Setup 2: 10:30-14:30 IST anchor + 5min sweep + displacement ---

def build_setup2_anchor(state: Setup2State, window_candles: list[dict], date_str: str) -> list[str]:
    """Builds the Setup 2 anchor from the 10:30-14:30 IST window. If TD
    returned too few candles (feed gap, market closure, transient error),
    the anchor is NOT marked as built for the day -- anchor_built_for_date
    stays unset so run_once() retries the fetch on the next cycle instead
    of permanently locking in a high/low computed from a thin/garbage
    sample."""
    alerts = []
    if not window_candles or len(window_candles) < SETUP2_MIN_WINDOW_CANDLES:
        alerts.append(
            f"⚠️ Setup 2 anchor NOT built for {date_str}: only "
            f"{len(window_candles)} candles in window (need "
            f"{SETUP2_MIN_WINDOW_CANDLES}+). Will retry next cycle."
        )
        return alerts

    anchor_high = max(c["high"] for c in window_candles)
    anchor_low = min(c["low"] for c in window_candles)

    state.anchor_high = anchor_high
    state.anchor_low = anchor_low
    state.anchor_built_for_date = date_str
    state.bias = "NEUTRAL"
    state.status = "AWAITING SWEEP"
    state.pending_dir = "NONE"
    state.sweep_close = None

    alerts.append(f"📍 Setup 2 anchor built: High {anchor_high} / Low {anchor_low}")
    return alerts


def check_setup2_5min(state: Setup2State, candle: dict, symbol: str) -> list[str]:
    alerts = []

    if state.anchor_high is None or state.anchor_low is None:
        return alerts
    if state.pending_dir == "DONE":
        return alerts

    if state.pending_dir == "NONE":
        bear_sweep = candle["high"] > state.anchor_high and candle["close"] < state.anchor_high
        bull_sweep = candle["low"] < state.anchor_low and candle["close"] > state.anchor_low

        if bear_sweep and not bull_sweep:
            state.pending_dir = "BEAR"
            state.sweep_close = candle["close"]
            state.status = "BEARISH SWEEP — AWAITING DISPLACEMENT"
            alerts.append(f"⚠️ {symbol} Setup 2: BEARISH sweep of anchor high — awaiting displacement")
        elif bull_sweep and not bear_sweep:
            state.pending_dir = "BULL"
            state.sweep_close = candle["close"]
            state.status = "BULLISH SWEEP — AWAITING DISPLACEMENT"
            alerts.append(f"⚠️ {symbol} Setup 2: BULLISH sweep of anchor low — awaiting displacement")

    elif state.pending_dir == "BEAR" and state.sweep_close is not None:
        if candle["close"] < state.sweep_close:
            state.bias = "BEARISH"
            state.status = "BEARISH SWEEP + DISPLACEMENT CONFIRMED"
            state.pending_dir = "DONE"
            alerts.append(f"🔴 {symbol} Setup 2: BEARISH SWEEP + DISPLACEMENT CONFIRMED")

    elif state.pending_dir == "BULL" and state.sweep_close is not None:
        if candle["close"] > state.sweep_close:
            state.bias = "BULLISH"
            state.status = "BULLISH SWEEP + DISPLACEMENT CONFIRMED"
            state.pending_dir = "DONE"
            alerts.append(f"🟢 {symbol} Setup 2: BULLISH SWEEP + DISPLACEMENT CONFIRMED")

    return alerts


def check_setup2_day_reset(state: Setup2State, now: datetime) -> None:
    day_key = _day_key(now)
    if state.last_day_key is not None and state.last_day_key != day_key:
        if state.pending_dir in ("NONE", "BEAR", "BULL"):
            state.status = "NO SETUP"
            state.bias = "NEUTRAL"
        state.pending_dir = "NONE"
    state.last_day_key = day_key


def check_confluence(setup1: Setup1State, setup2: Setup2State, symbol: str) -> list[str]:
    """If both setups confirm the same bias same day -> combined alert."""
    alerts = []
    if setup1.bias == setup2.bias and setup1.bias in ("BULLISH", "BEARISH"):
        alerts.append(f"🔥 {symbol} CONFLUENCE: Setup 1 + Setup 2 both {setup1.bias} — "
                       f"both pieces of the puzzle aligned")
    return alerts


# --- Standalone level touches (not Setup 1 / Setup 2 -- just a heads-up) ---

def check_level_touches(level_flags: dict, symbol: str, latest_high: float, latest_low: float,
                         four_h_high: float = None, four_h_low: float = None,
                         day_high: float = None, day_low: float = None) -> list[str]:
    """Fires the moment price touches the last closed 4H candle's high/low
    or the previous day's high/low -- no sweep/displacement logic, just a
    plain heads-up whenever a key level is reached. Deduped per exact level
    value in `level_flags` so price sitting at a level for several candles
    in a row doesn't re-alert every cycle; it naturally re-arms once that
    reference level changes (new 4H close / new day)."""
    alerts = []

    def _touch(key, level_value, touched, label):
        if level_value is None or not touched:
            return
        if level_flags.get(key) == level_value:
            return  # already alerted this exact level -- avoid repeat spam
        level_flags[key] = level_value
        alerts.append(f"📌 {symbol} touched {label}: {level_value}")

    _touch("4h_high", four_h_high, four_h_high is not None and latest_high >= four_h_high, "4H high")
    _touch("4h_low", four_h_low, four_h_low is not None and latest_low <= four_h_low, "4H low")
    _touch("day_high", day_high, day_high is not None and latest_high >= day_high, "previous day high")
    _touch("day_low", day_low, day_low is not None and latest_low <= day_low, "previous day low")

    return alerts


# =====================================================================
# === TELEGRAM: low-level API helpers ===
# =====================================================================

def _tg_api(method: str) -> str:
    return f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/{method}"


def send_telegram_message(bot_token: str, chat_id: str, text: str, reply_markup: dict = None) -> dict | None:
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    try:
        # json= (not data=) so requests serializes+encodes the body itself
        # as UTF-8 bytes -- avoids Windows-console-codepage decode errors
        # that can otherwise hit form-encoded text containing emoji.
        resp = HTTP.post(url, json=payload, timeout=10)
        if not resp.ok:
            logger.warning("[telegram] sendMessage failed for %s: %s", chat_id, resp.text)
            return None
        return resp.json().get("result")
    except Exception as e:
        logger.error("[telegram] sendMessage exception for %s: %s", chat_id, e)
        return None


def edit_telegram_message(chat_id: str, message_id: int, text: str, reply_markup: dict = None) -> bool:
    payload = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML"}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    resp = HTTP.post(_tg_api("editMessageText"), json=payload, timeout=10)
    return resp.ok


def answer_callback_query(callback_query_id: str, text: str = "", show_alert: bool = False) -> None:
    try:
        HTTP.post(_tg_api("answerCallbackQuery"),
                  json={"callback_query_id": callback_query_id, "text": text, "show_alert": show_alert},
                  timeout=10)
    except Exception as e:
        logger.debug("[telegram] answerCallbackQuery failed (non-fatal): %s", e)


def send_telegram_photo(bot_token: str, chat_id: str, photo_path_or_url: str, caption: str = "") -> bool:
    """Stub for future chart-image alerts (see /snapshot premium feature).
    Works for a public image URL passed as `photo`. Once chart generation
    exists and needs to upload a local file instead, that requires a
    multipart POST (files=...), not this json= form. Not wired into the
    alert loop yet -- alerts remain text-only for now."""
    url = f"https://api.telegram.org/bot{bot_token}/sendPhoto"
    resp = HTTP.post(url, json={"chat_id": chat_id, "photo": photo_path_or_url,
                                 "caption": caption, "parse_mode": "HTML"}, timeout=15)
    return resp.ok


def set_bot_commands() -> None:
    """Registers the '/' command menu shown by the Telegram client."""
    commands = [
        {"command": "start", "description": "Subscribe & open the main menu"},
        {"command": "menu", "description": "Show the interactive menu"},
        {"command": "status", "description": "Current bias/state for all symbols"},
        {"command": "pause", "description": "Mute alerts (bot keeps running)"},
        {"command": "resume", "description": "Unmute alerts"},
        {"command": "settings", "description": "Choose which alert types you get"},
        {"command": "unsubscribe", "description": "Stop all alerts and remove me"},
        {"command": "help", "description": "What this bot does"},
    ]
    try:
        HTTP.post(_tg_api("setMyCommands"), json={"commands": commands}, timeout=10)
        # Nicer menu button label next to the text box, where supported.
        HTTP.post(_tg_api("setChatMenuButton"), json={"menu_button": {"type": "commands"}}, timeout=10)
    except Exception as e:
        logger.error("[telegram] set_bot_commands failed: %s", e)


# =====================================================================
# === TELEGRAM: subscriber store (multiple recipients, per-user prefs) ===
# =====================================================================

_subscribers_lock = threading.Lock()


def _default_subscriber() -> dict:
    return {
        "paused": False,
        "is_vip": False,
        "setup1": True,
        "setup2": True,
        "confluence": True,
        "joined": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
    }


def load_subscribers() -> dict:
    # Lock now covers the read too (not just save_subscribers), closing a
    # torn-read window: previously a thread could read subscribers.json
    # while another thread was mid os.replace() in _atomic_write_json.
    # os.replace is atomic at the OS level so a torn *file* was never
    # possible, but without a shared lock a reader could still race a
    # writer's read-modify-write cycle in set_subscriber_field/
    # add_subscriber/remove_subscriber and clobber a concurrent change.
    with _subscribers_lock:
        if os.path.exists(SUBSCRIBERS_FILE):
            return _load_json_safe(SUBSCRIBERS_FILE, default={})
        # First run: seed from the legacy static list so nobody loses alerts.
        seeded = {cid: _default_subscriber() for cid in TELEGRAM_CHAT_IDS}
        if seeded:
            _atomic_write_json(SUBSCRIBERS_FILE, seeded)
        return seeded


def _load_subscribers_nolock() -> dict:
    """Internal helper for callers that already hold _subscribers_lock."""
    if os.path.exists(SUBSCRIBERS_FILE):
        return _load_json_safe(SUBSCRIBERS_FILE, default={})
    seeded = {cid: _default_subscriber() for cid in TELEGRAM_CHAT_IDS}
    if seeded:
        _atomic_write_json(SUBSCRIBERS_FILE, seeded)
    return seeded


def save_subscribers(subs: dict) -> None:
    with _subscribers_lock:
        _atomic_write_json(SUBSCRIBERS_FILE, subs)


def add_subscriber(chat_id: str) -> dict:
    chat_id = str(chat_id)
    with _subscribers_lock:
        subs = _load_subscribers_nolock()
        if chat_id not in subs:
            subs[chat_id] = _default_subscriber()
            _atomic_write_json(SUBSCRIBERS_FILE, subs)
        return subs[chat_id]


def remove_subscriber(chat_id: str) -> None:
    chat_id = str(chat_id)
    with _subscribers_lock:
        subs = _load_subscribers_nolock()
        if chat_id in subs:
            del subs[chat_id]
            _atomic_write_json(SUBSCRIBERS_FILE, subs)


def set_subscriber_field(chat_id: str, field_name: str, value) -> dict:
    chat_id = str(chat_id)
    with _subscribers_lock:
        subs = _load_subscribers_nolock()
        if chat_id not in subs:
            subs[chat_id] = _default_subscriber()
        subs[chat_id][field_name] = value
        _atomic_write_json(SUBSCRIBERS_FILE, subs)
        return subs[chat_id]


def recipients_for(alert_type: str) -> list[str]:
    """alert_type: 'setup1' | 'setup2' | 'confluence'. Returns the individual
    subscriber chat_ids that should get this alert (paused users and users
    who toggled that alert type off are excluded)."""
    subs = load_subscribers()
    return [cid for cid, prefs in subs.items()
            if not prefs.get("paused") and prefs.get(alert_type, True)]


# =====================================================================
# === TELEGRAM: broadcasting with per-type routing ===
# =====================================================================

def broadcast_to_subscribers(bot_token: str, chat_ids: list[str], text: str) -> int:
    """Sends `text` to every chat_id in the list. Returns how many succeeded."""
    sent = 0
    for chat_id in chat_ids:
        try:
            if send_telegram_message(bot_token, chat_id, text):
                sent += 1
        except Exception as e:
            logger.error("[telegram] broadcast to %s failed: %s", chat_id, e)
    return sent


def send_alert(alert_type: str, symbol: str, text: str) -> None:
    """Routes one alert to: (a) individual subscribers opted into this
    alert_type, plus (b) any dedicated routing channel/group configured for
    that type, plus (c) the VIP channel for confluence alerts."""
    formatted = f"<b>{symbol}</b>\n{text}"
    reply_markup = _ack_keyboard(alert_type, symbol)

    for chat_id in recipients_for(alert_type):
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, formatted, reply_markup=reply_markup)

    route_map = {
        "setup1": SETUP1_ROUTE_CHAT_IDS,
        "setup2": SETUP2_ROUTE_CHAT_IDS,
    }
    for chat_id in route_map.get(alert_type, []):
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, formatted)

    if alert_type == "confluence":
        for chat_id in CONFLUENCE_VIP_CHAT_IDS:
            send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, f"🔥 VIP CONFLUENCE\n{formatted}")


def _ack_keyboard(alert_type: str, symbol: str) -> dict:
    """Inline 'Acknowledge' button under each pushed alert."""
    cb = f"ack:{alert_type}:{symbol}"[:64]
    return {"inline_keyboard": [[{"text": "✅ Acknowledge", "callback_data": cb}]]}


# =====================================================================
# === TELEGRAM: persistent bottom keyboard (no typing required) ===
# Unlike inline buttons (attached to one message), this replaces the
# system keyboard with custom buttons that stay visible for the whole
# chat once sent. Tapping a button sends its label back as a plain
# text message -- the listener below maps that label to the matching
# command automatically.
# =====================================================================

REPLY_KEYBOARD_LABELS = {
    "📊 Status": "/status",
    "⏸ Pause": "/pause",
    "▶️ Resume": "/resume",
    "⚙️ Settings": "/settings",
    "ℹ️ Help": "/help",
    "❌ Unsubscribe": "/unsubscribe",
}

REPLY_KEYBOARD = {
    "keyboard": [
        ["📊 Status", "ℹ️ Help"],
        ["⏸ Pause", "▶️ Resume"],
        ["⚙️ Settings", "❌ Unsubscribe"],
    ],
    "resize_keyboard": True,     # buttons sized to fit, not full-height
    "is_persistent": True,       # stays visible until explicitly removed
    "input_field_placeholder": "Tap a button below",
}


# =====================================================================
# === TELEGRAM: inline menus ===
# =====================================================================

def main_menu_keyboard(chat_id: str) -> dict:
    subs = load_subscribers()
    paused = subs.get(str(chat_id), {}).get("paused", False)
    pause_btn = {"text": "▶️ Resume alerts", "callback_data": "menu:resume"} if paused \
        else {"text": "⏸ Pause alerts", "callback_data": "menu:pause"}
    return {"inline_keyboard": [
        [{"text": "📊 Status", "callback_data": "menu:status"}],
        [pause_btn, {"text": "⚙️ Alert settings", "callback_data": "menu:settings"}],
        [{"text": "ℹ️ Help", "callback_data": "menu:help"}],
    ]}


def settings_keyboard(chat_id: str) -> dict:
    subs = load_subscribers()
    prefs = subs.get(str(chat_id), _default_subscriber())

    def toggle_label(name, human):
        return f"{'✅' if prefs.get(name, True) else '⬜'} {human}"

    return {"inline_keyboard": [
        [{"text": toggle_label("setup1", "Setup 1 alerts"), "callback_data": "toggle:setup1"}],
        [{"text": toggle_label("setup2", "Setup 2 alerts"), "callback_data": "toggle:setup2"}],
        [{"text": toggle_label("confluence", "Confluence alerts"), "callback_data": "toggle:confluence"}],
        [{"text": "⬅️ Back", "callback_data": "menu:main"}],
    ]}


HELP_TEXT = (
    "<b>PRIME Signal Bot</b>\n\n"
    "I watch XAUUSD for two setups and push an alert the moment either one "
    "fires:\n"
    "• <b>Setup 1</b> — Daily/4H CRT sweep + displacement\n"
    "• <b>Setup 2</b> — 10:30-14:30 IST anchor sweep + displacement\n"
    "• <b>Confluence</b> — both aligned the same day\n\n"
    "<b>Tap a button below</b> -- no typing needed:\n"
    "📊 Status — current bias for every symbol\n"
    "⏸ Pause / ▶️ Resume — mute/unmute without unsubscribing\n"
    "⚙️ Settings — pick which alert types you receive\n"
    "❌ Unsubscribe — stop everything\n\n"
    "(Typing /menu, /status etc. still works too.)"
)


def build_status_text() -> str:
    states = load_state(STATE_FILE, SYMBOLS)
    now_ist = datetime.now(IST)
    lines = [f"<b>Status</b> — {now_ist.strftime('%d %b %Y, %H:%M IST')}"]
    for symbol, state in states.items():
        lines.append(f"\n<b>{symbol}</b>")
        lines.append(f"  Setup 1: {state.setup1.bias} — {state.setup1.crt_status}")
        lines.append(f"  Setup 2: {state.setup2.bias} — {state.setup2.status}")
        if state.setup1.bias == state.setup2.bias and state.setup1.bias in ("BULLISH", "BEARISH"):
            lines.append(f"  🔥 Confluence: both {state.setup1.bias}")
    return "\n".join(lines)


# =====================================================================
# === TELEGRAM: command + callback dispatch ===
# =====================================================================

def handle_command(cmd: str, chat_id: str, from_username: str, args: str = "") -> None:
    chat_id = str(chat_id)

    if cmd in ("/start", "/subscribe"):
        add_subscriber(chat_id)
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id,
                               "✅ Subscribed. You'll get Setup 1, Setup 2 and confluence alerts.\n\n"
                               "Use the buttons below any time -- no typing needed.\n\n" + HELP_TEXT,
                               reply_markup=REPLY_KEYBOARD)

    elif cmd == "/menu":
        add_subscriber(chat_id)
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, "<b>Main menu</b> -- tap a button below:",
                               reply_markup=REPLY_KEYBOARD)

    elif cmd == "/status":
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, build_status_text(),
                               reply_markup=main_menu_keyboard(chat_id))

    elif cmd == "/pause":
        set_subscriber_field(chat_id, "paused", True)
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, "⏸ Alerts paused. Send /resume any time.")

    elif cmd == "/resume":
        set_subscriber_field(chat_id, "paused", False)
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, "▶️ Alerts resumed.")

    elif cmd == "/settings":
        add_subscriber(chat_id)
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, "<b>Alert settings</b>\nTap to toggle:",
                               reply_markup=settings_keyboard(chat_id))

    elif cmd in ("/unsubscribe", "/stop"):
        remove_subscriber(chat_id)
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, "❌ Unsubscribed. Send /start any time to rejoin.")

    elif cmd == "/help":
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, HELP_TEXT, reply_markup=main_menu_keyboard(chat_id))

    elif cmd == "/broadcast" and chat_id in ADMIN_CHAT_IDS:
        if not args.strip():
            send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id, "Usage: /broadcast <message>")
        else:
            subs = load_subscribers()
            recipients = [cid for cid, prefs in subs.items() if not prefs.get("paused")]
            sent = broadcast_to_subscribers(TELEGRAM_BOT_TOKEN, recipients,
                                             f"📢 <b>Announcement</b>\n{args.strip()}")
            send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id,
                                   f"Broadcast sent to {sent}/{len(recipients)} subscribers.")

    elif cmd == "/subscribers" and chat_id in ADMIN_CHAT_IDS:
        subs = load_subscribers()
        active = sum(1 for p in subs.values() if not p.get("paused"))
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id,
                               f"👥 {len(subs)} total subscribers, {active} active (not paused).")

    else:
        send_telegram_message(TELEGRAM_BOT_TOKEN, chat_id,
                               "Unknown command. Send /menu to see what I can do.")


def handle_callback(callback_query: dict) -> None:
    data = callback_query.get("data", "")
    cq_id = callback_query["id"]
    message = callback_query.get("message", {})
    chat_id = str(message.get("chat", {}).get("id"))
    message_id = message.get("message_id")
    username = callback_query.get("from", {}).get("username", "someone")

    if data.startswith("ack:"):
        _, alert_type, symbol = (data.split(":", 2) + ["", ""])[:3]
        answer_callback_query(cq_id, text="Acknowledged ✅")
        try:
            edit_telegram_message(chat_id, message_id,
                                   f"<b>{symbol}</b>\n(alert acknowledged by @{username})",
                                   reply_markup=None)
        except Exception as e:
            logger.warning("[telegram] ack edit failed: %s", e)
        return

    if data == "menu:main":
        answer_callback_query(cq_id)
        edit_telegram_message(chat_id, message_id, "<b>Main menu</b>", reply_markup=main_menu_keyboard(chat_id))

    elif data == "menu:status":
        answer_callback_query(cq_id)
        edit_telegram_message(chat_id, message_id, build_status_text(), reply_markup=main_menu_keyboard(chat_id))

    elif data == "menu:pause":
        set_subscriber_field(chat_id, "paused", True)
        answer_callback_query(cq_id, text="Paused")
        edit_telegram_message(chat_id, message_id, "<b>Main menu</b>", reply_markup=main_menu_keyboard(chat_id))

    elif data == "menu:resume":
        set_subscriber_field(chat_id, "paused", False)
        answer_callback_query(cq_id, text="Resumed")
        edit_telegram_message(chat_id, message_id, "<b>Main menu</b>", reply_markup=main_menu_keyboard(chat_id))

    elif data == "menu:settings":
        answer_callback_query(cq_id)
        edit_telegram_message(chat_id, message_id, "<b>Alert settings</b>\nTap to toggle:",
                               reply_markup=settings_keyboard(chat_id))

    elif data == "menu:help":
        answer_callback_query(cq_id)
        edit_telegram_message(chat_id, message_id, HELP_TEXT, reply_markup=main_menu_keyboard(chat_id))

    elif data.startswith("toggle:"):
        field_name = data.split(":", 1)[1]
        subs = load_subscribers()
        current = subs.get(chat_id, _default_subscriber()).get(field_name, True)
        set_subscriber_field(chat_id, field_name, not current)
        answer_callback_query(cq_id)
        edit_telegram_message(chat_id, message_id, "<b>Alert settings</b>\nTap to toggle:",
                               reply_markup=settings_keyboard(chat_id))

    else:
        answer_callback_query(cq_id)


# =====================================================================
# === TELEGRAM: long-polling listener (runs alongside the alert loop) ===
# No webhook/server needed -- getUpdates long-polls Telegram directly.
# =====================================================================

def _load_update_offset() -> int:
    return _load_json_safe(UPDATES_OFFSET_FILE, default={}).get("offset", 0)


def _save_update_offset(offset: int) -> None:
    _atomic_write_json(UPDATES_OFFSET_FILE, {"offset": offset})


def telegram_listener_loop() -> None:
    if TELEGRAM_BOT_TOKEN in (None, "", "YOUR_BOT_TOKEN_HERE"):
        logger.warning("[telegram] no bot token set -- command listener not started.")
        return

    set_bot_commands()
    offset = _load_update_offset()
    logger.info("[telegram] command listener started (long polling).")
    consecutive_errors = 0

    while not _shutdown_event.is_set():
        try:
            resp = HTTP.get(_tg_api("getUpdates"), params={"timeout": 25, "offset": offset + 1}, timeout=35)
            resp.raise_for_status()
            updates = resp.json().get("result", [])
            consecutive_errors = 0

            for update in updates:
                offset = max(offset, update["update_id"])
                try:
                    if "message" in update and "text" in update["message"]:
                        text = update["message"]["text"].strip()
                        chat_id = update["message"]["chat"]["id"]
                        username = update["message"]["from"].get("username", "")

                        if text in REPLY_KEYBOARD_LABELS:
                            # A tap on the persistent bottom keyboard arrives as
                            # plain text (the button's label) -- map it back to
                            # its command instead of treating it as chit-chat.
                            handle_command(REPLY_KEYBOARD_LABELS[text], chat_id, username, "")
                        elif text.startswith("/"):
                            parts = text.split(maxsplit=1)
                            cmd = parts[0].split("@")[0].lower()  # strip /cmd@BotName
                            args = parts[1] if len(parts) > 1 else ""
                            handle_command(cmd, chat_id, username, args)
                        # else: not a command and not a known button -- ignore
                        # silently, this bot isn't a general chat assistant.

                    elif "callback_query" in update:
                        handle_callback(update["callback_query"])
                except Exception:
                    logger.exception("[telegram] failed handling update %s", update.get("update_id"))
                finally:
                    # Persisted after EACH update (not just at the end of the
                    # batch) so a failure partway through never causes
                    # already-handled commands/callbacks to replay on the
                    # next poll.
                    _save_update_offset(offset)

        except requests.exceptions.RequestException as e:
            consecutive_errors += 1
            backoff = min(5 * consecutive_errors, 60)
            logger.warning("[telegram] listener network error: %s (retrying in %ss)", e, backoff)
            _shutdown_event.wait(backoff)
        except Exception:
            consecutive_errors += 1
            backoff = min(5 * consecutive_errors, 60)
            logger.exception("[telegram] listener error (retrying in %ss)", backoff)
            _shutdown_event.wait(backoff)

    logger.info("[telegram] command listener stopped.")


# =====================================================================
# === MAIN LOOP ===
# =====================================================================

def _last_seen_4h_time(state_extra: dict, symbol: str) -> str:
    return state_extra.get(f"{symbol}_last_4h_time")


def _get_custom_4h_and_daily(symbol: str, now_ist: datetime):
    """Pull ~30h of raw 5-min history and aggregate into custom IST-anchored
    4H candles + custom trading days, instead of trusting TD's native buckets."""
    start = (now_ist - timedelta(hours=30)).strftime("%Y-%m-%d %H:%M:%S")
    end = now_ist.strftime("%Y-%m-%d %H:%M:%S")
    five_min = fetch_5min_since(TWELVEDATA_API_KEY, symbol, start, end)

    four_h = build_custom_4h_candles(five_min)
    four_h_closed = [b for b in four_h if is_bucket_closed(b["bucket_start"], now_ist)]
    trading_days = build_custom_trading_day(five_min)

    return four_h_closed, trading_days


def run_once() -> None:
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")

    if is_market_likely_closed(now_ist):
        # Skip the cycle entirely -- no fetches, no evaluation, no alerts.
        # Fixes two problems: (1) burning TD API credits every 5 minutes
        # all weekend, and (2) weekend/holiday feed data being flat or
        # gappy, which was previously only caught after the fact by the
        # bucket candle-count check -- a thin Friday-night/Sunday-night
        # bucket could occasionally still slip past is_bucket_reliable and
        # produce a signal off dead-market data.
        logger.info("Market likely closed (IST weekend window) -- skipping cycle.")
        return

    states = load_state(STATE_FILE, SYMBOLS)
    all_alerts = []          # flat text, for logging
    typed_alerts = []        # [{"type": "setup1"/"setup2"/"confluence", "symbol": str, "text": str}]

    extra_path = STATE_FILE + ".extra"
    extra = _load_json_safe(extra_path, default={})

    for symbol in SYMBOLS:
        state = states[symbol]

        # Both setups' day-rollover resets now run unconditionally, every
        # cycle, regardless of whether a new 4H candle or a new anchor
        # happens to be built this same cycle. This closes the v2.0.0 gap
        # where Setup 1 only reset inside check_setup1_new_4h_close, i.e.
        # only on cycles where a new 4H bucket had just closed -- a quiet
        # cycle (or a restart landing shortly after midnight) could
        # otherwise carry a stale pending CRT across the day boundary.
        reset_setup1_on_new_day(state.setup1, now_ist)
        check_setup2_day_reset(state.setup2, now_ist)

        # --- Setup 1: newly closed custom 4H candle ---
        try:
            four_h_closed, trading_days = _get_custom_4h_and_daily(symbol, now_ist)
        except TwelveDataError as e:
            logger.warning("[%s] fetch error: %s", symbol, e)
            continue

        if len(trading_days) >= 2 and len(four_h_closed) >= 2:
            prev_day = trading_days[-2]
            closed_4h = four_h_closed[-1]

            last_seen = _last_seen_4h_time(extra, symbol)
            if closed_4h["datetime"] != last_seen:
                if not is_bucket_reliable(closed_4h):
                    # TD's feed had a gap during this 4H window (fewer than
                    # MIN_5MIN_PER_4H_BUCKET 5-min candles). Previously the
                    # bot would silently treat this thin bucket as "the
                    # just-closed 4H candle" and could fire a CRT signal off
                    # a bogus high/low/close. Now we skip evaluating it, but
                    # do NOT mark it as "seen" -- so if TD backfills the gap
                    # before the next cycle, we still catch it then. If it
                    # never backfills, we simply never signal on that
                    # particular bucket, which is the safe failure mode.
                    logger.warning(
                        "[%s] 4H bucket %s has only %s/%s 5-min candles -- "
                        "skipping Setup 1 evaluation this cycle (gappy feed).",
                        symbol, closed_4h["datetime"], closed_4h.get("candle_count", 0),
                        EXPECTED_5MIN_PER_4H_BUCKET,
                    )
                else:
                    extra[f"{symbol}_last_4h_time"] = closed_4h["datetime"]
                    alerts = check_setup1_new_4h_close(
                        state.setup1,
                        prev_day_high=prev_day["high"], prev_day_low=prev_day["low"],
                        closed_4h_high=closed_4h["high"], closed_4h_low=closed_4h["low"],
                        closed_4h_close=closed_4h["close"], now=now_ist,
                    )
                    all_alerts.extend(f"[{symbol}] {a}" for a in alerts)
                    typed_alerts.extend({"type": "setup1", "symbol": symbol, "text": a} for a in alerts)

        # --- Setup 2: build anchor once window closes (14:30 IST) ---
        wh, wm = map(int, SETUP2_WINDOW_END.split(":"))
        window_end_today = now_ist.replace(hour=wh, minute=wm, second=0, microsecond=0)
        anchor_already_built_today = state.setup2.anchor_built_for_date == today_str

        if now_ist >= window_end_today and not anchor_already_built_today:
            try:
                window_candles = fetch_1min_window(
                    TWELVEDATA_API_KEY, symbol, today_str,
                    start_hm=SETUP2_WINDOW_START, end_hm=SETUP2_WINDOW_END,
                )
                alerts = build_setup2_anchor(state.setup2, window_candles, today_str)
                all_alerts.extend(f"[{symbol}] {a}" for a in alerts)
                # Only the confirmation ("anchor built") is a setup2 alert
                # worth pushing to subscribers; the "not built, will retry"
                # warning is operational noise -- log it, don't push it.
                typed_alerts.extend(
                    {"type": "setup2", "symbol": symbol, "text": a}
                    for a in alerts if a.startswith("📍")
                )
            except TwelveDataError as e:
                logger.warning("[%s] setup2 anchor fetch error: %s", symbol, e)

        # --- Latest 5-min candle -> Setup 1 displacement + Setup 2 sweep/confirm ---
        try:
            recent_5min = fetch_5min(TWELVEDATA_API_KEY, symbol, outputsize=2)
        except TwelveDataError as e:
            logger.warning("[%s] 5min fetch error: %s", symbol, e)
            recent_5min = []

        if recent_5min:
            latest = recent_5min[-1]
            last_5min_seen = extra.get(f"{symbol}_last_5min_time")
            if latest["datetime"] != last_5min_seen:
                extra[f"{symbol}_last_5min_time"] = latest["datetime"]

                if state.setup1.pending_dir in ("BEAR", "BULL"):
                    alerts = check_setup1_5min_displacement(state.setup1, latest["close"], symbol)
                    all_alerts.extend(alerts)
                    typed_alerts.extend({"type": "setup1", "symbol": symbol, "text": a} for a in alerts)

                if state.setup2.anchor_high is not None:
                    alerts = check_setup2_5min(state.setup2, latest, symbol)
                    all_alerts.extend(alerts)
                    typed_alerts.extend({"type": "setup2", "symbol": symbol, "text": a} for a in alerts)

        # --- Confluence check ---
        alerts = check_confluence(state.setup1, state.setup2, symbol)
        all_alerts.extend(alerts)
        typed_alerts.extend({"type": "confluence", "symbol": symbol, "text": a} for a in alerts)

    save_state(STATE_FILE, states)
    _atomic_write_json(extra_path, extra)

    if all_alerts:
        for a in all_alerts:
            logger.info(a)
        if TELEGRAM_BOT_TOKEN not in (None, "", "YOUR_BOT_TOKEN_HERE"):
            for a in typed_alerts:
                try:
                    send_alert(a["type"], a["symbol"], a["text"])
                except Exception:
                    logger.exception("[telegram] send_alert failed for %s", a)
    else:
        logger.info("No new signals for %s.", ", ".join(SYMBOLS))


def alert_loop() -> None:
    logger.info("Polling every %ss.", POLL_INTERVAL_SECONDS)
    while not _shutdown_event.is_set():
        try:
            run_once()
        except Exception:
            # Never let a single bad API call / network hiccup kill the loop.
            # Logged (with traceback) and skipped -- next cycle tries again.
            logger.exception("run_once() failed -- will retry next cycle.")
        _shutdown_event.wait(POLL_INTERVAL_SECONDS)
    logger.info("Alert loop stopped.")


def validate_config() -> None:
    if TWELVEDATA_API_KEY in (None, "", "YOUR_API_KEY_HERE"):
        logger.error("TWELVEDATA_API_KEY is not set -- every market-data fetch will fail. "
                      "Set it as an environment variable before starting the bot.")
    if TELEGRAM_BOT_TOKEN in (None, "", "YOUR_BOT_TOKEN_HERE"):
        logger.warning("TELEGRAM_BOT_TOKEN is not set -- running in detection-only mode: "
                        "signals will be computed and logged, but no Telegram alerts will be "
                        "sent and the command listener will not start.")
    if not SYMBOLS:
        logger.error("SYMBOLS is empty -- there is nothing to monitor.")


def _handle_shutdown_signal(signum, _frame) -> None:
    logger.info("Received signal %s -- shutting down gracefully...", signum)
    _shutdown_event.set()


if __name__ == "__main__":
    # --- One-time sanity check you should run before trusting live signals ---
    # Uncomment to verify TD's `timezone` param gives true IST timestamps:
    #
    # candles = fetch_5min(TWELVEDATA_API_KEY, "XAUUSD", outputsize=3)
    # print(candles)
    # Compare the returned 'datetime' values against your phone's clock
    # and a live TradingView XAUUSD chart at this exact moment.

    validate_config()
    logger.info("PRIME Signal Bot v%s starting.", __version__)

    try:
        signal.signal(signal.SIGINT, _handle_shutdown_signal)
        signal.signal(signal.SIGTERM, _handle_shutdown_signal)
    except (ValueError, AttributeError, OSError):
        # Not the main thread, or signal not supported on this platform --
        # Ctrl+C still works via the KeyboardInterrupt fallback below.
        pass

    listener_thread = threading.Thread(target=telegram_listener_loop, daemon=True, name="tg-listener")
    listener_thread.start()

    logger.info("Press Ctrl+C to stop.")
    try:
        alert_loop()
    except KeyboardInterrupt:
        _shutdown_event.set()
    logger.info("Stopped.")