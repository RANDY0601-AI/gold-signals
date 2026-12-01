#!/usr/bin/env python3
"""
Gold Breakout 15M - cloud signal bot.
Python port of the trading logic of "Gold Breakout 15M Strategy [WillyAlgoTrader]".

Every run it downloads recent 15-minute gold candles, replays the strategy over
them and sends any NEW signal to Telegram. Built to run on GitHub Actions,
triggered every few minutes by cron-job.org, so nothing runs on your laptop.

Usage
  python signals.py            normal run: send new signals to Telegram
  python signals.py --replay   print every signal found in the downloaded history (sends nothing)
  python signals.py --status   also send a status message to Telegram
"""
from __future__ import annotations

import json
import math
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

# ══════════════════════════════════════════════════════════
# SETTINGS  (same meaning as the TradingView inputs)
# ══════════════════════════════════════════════════════════
BROKER_TIME_MODE = "ny+7"     # "fixed" = BROKER_TIMEZONE all year | "ny+7" = New York + 7h (GMT+2 winter / GMT+3 summer)
BROKER_TIMEZONE  = "GMT+3"    # used in "fixed" mode: "GMT+3", "GMT+2", "UTC", "Europe/Moscow", ...
RANGE_START_HOUR = 0          # range builds from this hour (broker time)
RANGE_END_HOUR   = 7          # range fixed + trading starts at this hour
CLOSE_HOUR       = 20         # open position is force-closed at this hour

SL_MODE        = "pct"        # "pct" = % of entry | "range" = opposite range boundary
SL_PCT         = 1.0          # stop distance in % of entry ("pct" mode)
SIZE_MODE      = "risk"       # "risk" = % of equity at risk | "fixed" = FIXED_QTY_OZ
ACCOUNT_EQUITY = 10000.0      # your account size, used only to suggest a position size
RISK_PCT       = 1.0          # risk per trade, % of equity
FIXED_QTY_OZ   = 1.0          # size in "fixed" mode (ounces)
MAX_LEVERAGE   = 10.0         # size cap: notional / equity
QTY_STEP_OZ    = 1.0          # size rounded DOWN to this step (1 oz = 0.01 lot)
OZ_PER_LOT     = 100.0

SEND_RANGE_ALERT  = True      # message when the range is fixed, with both breakout levels
MAX_EVENT_AGE_MIN = 120       # never send signals older than this (e.g. after the bot was down)

YAHOO_SYMBOL      = "GC=F"    # used when no Twelve Data key is set (gold futures, free, no key)
TWELVEDATA_SYMBOL = "XAU/USD" # used when the TWELVEDATA_API_KEY secret is set (spot gold, like your broker)

TF         = timedelta(minutes=15)
STATE_FILE = Path(__file__).with_name("state.json")
NY_TZ      = ZoneInfo("America/New_York") if BROKER_TIME_MODE == "ny+7" else None


# ══════════════════════════════════════════════════════════
# TIME HELPERS
# ══════════════════════════════════════════════════════════
def parse_tz(name: str):
    s = name.strip()
    m = re.fullmatch(r"(?:GMT|UTC)\s*([+-])\s*(\d{1,2})(?::?(\d{2}))?", s, re.I)
    if m:  # Pine convention: "GMT+3" = UTC+3
        sign = 1 if m.group(1) == "+" else -1
        return timezone(sign * timedelta(hours=int(m.group(2)), minutes=int(m.group(3) or 0)))
    if s.upper() in ("UTC", "GMT"):
        return timezone.utc
    return ZoneInfo(s)


BROKER_TZ = parse_tz(BROKER_TIMEZONE)
TZ_LABEL  = "NY+7h" if BROKER_TIME_MODE == "ny+7" else BROKER_TIMEZONE


def broker_clock(t: datetime) -> datetime:
    """Broker server wall-clock time (naive datetime) for a UTC instant."""
    if BROKER_TIME_MODE == "ny+7":
        return t.astimezone(NY_TZ).replace(tzinfo=None) + timedelta(hours=7)
    return t.astimezone(BROKER_TZ).replace(tzinfo=None)


def round_tick(x: float) -> float:
    return round(x, 2)


def fmt(x: float) -> str:
    return f"{x:,.2f}"


# ══════════════════════════════════════════════════════════
# DATA
# ══════════════════════════════════════════════════════════
@dataclass
class Bar:
    t: datetime  # bar OPEN time, UTC
    o: float
    h: float
    l: float
    c: float


def normalize(bars: list[Bar]) -> list[Bar]:
    """Snap to 15-minute boundaries, merge duplicates, sort."""
    merged: dict[datetime, Bar] = {}
    for b in sorted(bars, key=lambda x: x.t):
        if any(math.isnan(v) for v in (b.o, b.h, b.l, b.c)):
            continue
        t = b.t.replace(second=0, microsecond=0)
        t -= timedelta(minutes=t.minute % 15)
        if t in merged:
            m = merged[t]
            m.h, m.l, m.c = max(m.h, b.h), min(m.l, b.l), b.c
        else:
            merged[t] = Bar(t, b.o, b.h, b.l, b.c)
    return [merged[k] for k in sorted(merged)]


def fetch_yahoo() -> list[Bar]:
    import yfinance as yf

    last_err = None
    for attempt in range(3):
        try:
            df = yf.Ticker(YAHOO_SYMBOL).history(period="5d", interval="15m", prepost=True, auto_adjust=False)
            if not df.empty:
                break
        except Exception as e:  # network / rate limit
            last_err = e
        time.sleep(5 * (attempt + 1))
    else:
        raise RuntimeError(f"Yahoo returned no data for {YAHOO_SYMBOL}: {last_err}")
    return [
        Bar(ts.to_pydatetime().astimezone(timezone.utc), float(r["Open"]), float(r["High"]), float(r["Low"]), float(r["Close"]))
        for ts, r in df.iterrows()
    ]


def fetch_twelvedata(key: str) -> list[Bar]:
    r = requests.get(
        "https://api.twelvedata.com/time_series",
        params={"symbol": TWELVEDATA_SYMBOL, "interval": "15min", "outputsize": 600, "timezone": "UTC", "apikey": key},
        timeout=30,
    )
    j = r.json()
    if j.get("status") != "ok":
        raise RuntimeError(f"Twelve Data error: {j.get('message', r.text[:200])}")
    return [
        Bar(datetime.strptime(v["datetime"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc),
            float(v["open"]), float(v["high"]), float(v["low"]), float(v["close"]))
        for v in j["values"]
    ]


def load_bars() -> tuple[list[Bar], str]:
    key = os.getenv("TWELVEDATA_API_KEY", "").strip()
    if key:
        return normalize(fetch_twelvedata(key)), f"Twelve Data {TWELVEDATA_SYMBOL} (spot)"
    return normalize(fetch_yahoo()), f"Yahoo {YAHOO_SYMBOL} (gold futures)"


# ══════════════════════════════════════════════════════════
# STRATEGY (bar-by-bar replay, mirrors the Pine broker emulator)
# ══════════════════════════════════════════════════════════
@dataclass
class Event:
    id: str
    kind: str        # range / entry / exit
    time: datetime   # UTC
    text: str


def plan_qty(entry: float, sl: float) -> float:
    risk = abs(entry - sl)
    if risk <= 0:
        return 0.0
    raw = FIXED_QTY_OZ if SIZE_MODE == "fixed" else ACCOUNT_EQUITY * RISK_PCT / 100.0 / risk
    cap = ACCOUNT_EQUITY * MAX_LEVERAGE / entry
    q = max(min(raw, cap), 0.0)
    return math.floor(q / QTY_STEP_OZ + 1e-9) * QTY_STEP_OZ if QTY_STEP_OZ > 0 else q


def size_str(q: float) -> str:
    return f"{q:g} oz ({q / OZ_PER_LOT:.2f} lots)"


class Strategy:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.events: list[Event] = []
        self.day = None
        self.first_day = None
        self.hi = self.lo = None
        self.traded_day = None
        self.pending: dict[str, dict] = {}   # "long"/"short" -> {level, sl, qty}; active from the next bar
        self.pending_close = False           # time exit at next bar open
        self.pos: dict | None = None
        self.opened_this_bar = False
        self.range_sent_day = None

    # ── one bar ───────────────────────────────────────
    def step(self, b: Bar, closed: bool):
        self._fills(b)
        if closed:
            self._on_close(b)

    # ── intrabar fills of orders placed at the previous close ──
    def _fills(self, b: Bar):
        self.opened_this_bar = False
        if self.pending_close:
            self.pending_close = False
            if self.pos:
                self.pos = None  # already announced at the previous close
        # Pine broker emulator: open -> nearer extreme -> other extreme -> close
        path = [b.o, b.h, b.l, b.c] if abs(b.h - b.o) < abs(b.l - b.o) else [b.o, b.l, b.h, b.c]
        self._check(b, b.o, b.o)  # gaps at the open
        for a, z in zip(path, path[1:]):
            self._check(b, a, z)

    def _check(self, b: Bar, a: float, z: float):
        gap = a == z
        if self.pos is None:
            L, S = self.pending.get("long"), self.pending.get("short")
            if L and ((gap and a >= L["level"]) or (z > a and a < L["level"] <= z)):
                self._enter(b, "long", a if gap else L["level"], L)
            elif S and ((gap and a <= S["level"]) or (z < a and z <= S["level"] < a)):
                self._enter(b, "short", a if gap else S["level"], S)
        if self.pos:
            sl, long_ = self.pos["sl"], self.pos["side"] == "long"
            if long_ and ((gap and a <= sl) or (z < a and z <= sl < a)):
                self._exit(b, a if gap else sl, "stop-loss hit")
            elif not long_ and ((gap and a >= sl) or (z > a and a < sl <= z)):
                self._exit(b, a if gap else sl, "stop-loss hit")

    def _enter(self, b: Bar, side: str, price: float, order: dict):
        self.pending = {}  # OCA: first fill cancels the other
        day = broker_clock(b.t).date()
        self.traded_day = day
        long_ = side == "long"
        final_sl = order["sl"]
        if SL_MODE == "pct":  # re-set from the actual fill price at bar close
            final_sl = round_tick(price * (1 - SL_PCT / 100) if long_ else price * (1 + SL_PCT / 100))
        self.pos = {"side": side, "entry": price, "sl": order["sl"], "final_sl": final_sl,
                    "qty": order["qty"], "day": day}
        self.opened_this_bar = True
        risk = abs(price - final_sl) * order["qty"]
        head = "🟢 BUY GOLD (long)" if long_ else "🔴 SELL GOLD (short)"
        text = (f"{head} · range breakout\n"
                f"{self.symbol} · 15m · {broker_clock(b.t):%a %d %b %H:%M} ({TZ_LABEL})\n"
                f"Entry: {fmt(price)}\n"
                f"Stop-loss: {fmt(final_sl)} ({abs(price - final_sl) / price * 100:.2f}%)\n"
                f"Size: {size_str(order['qty'])} · risk ≈ {fmt(risk)} USD\n"
                f"Range: {fmt(self.lo)} – {fmt(self.hi)}\n"
                f"No take-profit. Close by {CLOSE_HOUR:02d}:00 if the stop isn't hit.")
        self.events.append(Event(f"{day}:entry", "entry", b.t, text))

    def _exit(self, b: Bar, price: float, reason: str, when: datetime | None = None):
        p = self.pos
        self.pos = None
        self._exit_event(p, price, reason, when or b.t, closed=True)

    def _exit_event(self, p: dict, price: float, reason: str, when: datetime, closed: bool):
        long_ = p["side"] == "long"
        pnl = (price - p["entry"]) * (1 if long_ else -1)
        risk = abs(p["entry"] - p["final_sl"])
        r = pnl / risk if risk > 0 else 0.0
        icon = "✅" if pnl >= 0 else "❌"
        head = f"⚪ EXIT {'LONG' if long_ else 'SHORT'} · {reason}" if closed else \
               f"⏰ CLOSE {'LONG' if long_ else 'SHORT'} NOW · {CLOSE_HOUR:02d}:00 time exit"
        text = (f"{head}\n"
                f"{self.symbol} · {broker_clock(when):%a %d %b %H:%M} ({TZ_LABEL})\n"
                f"{'Exit' if closed else 'Price now'}: {fmt(price)} · Entry: {fmt(p['entry'])}\n"
                f"{icon} Result: {pnl:+,.2f} per oz ({r:+.2f}R) ≈ {pnl * p['qty']:+,.2f} USD")
        self.events.append(Event(f"{p['day']}:exit", "exit", when, text))

    # ── bar close logic (orders for the next bar) ─────
    def _on_close(self, b: Bar):
        bt = broker_clock(b.t)
        day, hour = bt.date(), bt.hour
        next_hour = broker_clock(b.t + TF).hour
        if self.first_day is None:
            self.first_day = day  # first loaded day is skipped: its range may be incomplete
        if day != self.day:
            self.day, self.hi, self.lo = day, None, None
        if RANGE_START_HOUR <= hour < RANGE_END_HOUR:
            self.hi = b.h if self.hi is None else max(self.hi, b.h)
            self.lo = b.l if self.lo is None else min(self.lo, b.l)
        if self.pos and self.opened_this_bar:
            self.pos["sl"] = self.pos["final_sl"]

        range_ready = self.hi is not None and self.hi > self.lo
        next_in_window = RANGE_END_HOUR <= next_hour < CLOSE_HOUR
        setup = (range_ready and next_in_window and self.pos is None
                 and self.traded_day != day and day != self.first_day)

        if setup:
            sl_long = round_tick(self.hi * (1 - SL_PCT / 100)) if SL_MODE == "pct" else self.lo
            sl_short = round_tick(self.lo * (1 + SL_PCT / 100)) if SL_MODE == "pct" else self.hi
            q_long, q_short = plan_qty(self.hi, sl_long), plan_qty(self.lo, sl_short)
            self.pending = {}
            if q_long > 0 and self.hi - sl_long > 0:
                self.pending["long"] = {"level": self.hi, "sl": sl_long, "qty": q_long}
            if q_short > 0 and sl_short - self.lo > 0:
                self.pending["short"] = {"level": self.lo, "sl": sl_short, "qty": q_short}
            if SEND_RANGE_ALERT and self.range_sent_day != day:
                self.range_sent_day = day
                w = self.hi - self.lo
                text = (f"📦 GOLD RANGE SET · {bt:%a %d %b}\n"
                        f"Range {RANGE_START_HOUR:02d}:00–{RANGE_END_HOUR:02d}:00 ({TZ_LABEL}): "
                        f"{fmt(self.lo)} – {fmt(self.hi)} (width {fmt(w)}, {w / self.lo * 100:.2f}%)\n"
                        f"▲ Buy stop {fmt(self.hi)} · SL {fmt(sl_long)} · {size_str(q_long)}\n"
                        f"▼ Sell stop {fmt(self.lo)} · SL {fmt(sl_short)} · {size_str(q_short)}\n"
                        f"First breakout wins, one trade per day, until {CLOSE_HOUR:02d}:00.\n"
                        f"({self.symbol})")
                self.events.append(Event(f"{day}:range", "range", b.t + TF, text))
        elif self.pos is None:
            self.pending = {}

        if self.pos and (next_hour >= CLOSE_HOUR or next_hour < RANGE_END_HOUR):
            self.pending_close = True
            self._exit_event(self.pos, b.c, "time", b.t + TF, closed=False)

    # ── status ────────────────────────────────────────
    def status(self, bars: list[Bar], source: str, header: str) -> str:
        last = bars[-1]
        lines = [header,
                 f"Data: {source}",
                 f"Broker time: {TZ_LABEL} · range {RANGE_START_HOUR:02d}:00–{RANGE_END_HOUR:02d}:00 · close {CLOSE_HOUR:02d}:00",
                 f"Last candle: {broker_clock(last.t):%a %d %b %H:%M} · price {fmt(last.c)}"]
        if self.hi is not None:
            lines.append(f"Range {self.day:%d %b}: {fmt(self.lo)} – {fmt(self.hi)}")
        if self.pos:
            p = self.pos
            lines.append(f"Position: {p['side'].upper()} from {fmt(p['entry'])} · SL {fmt(p['sl'])}")
        elif self.pending:
            parts = [f"buy stop {fmt(o['level'])}" if k == "long" else f"sell stop {fmt(o['level'])}"
                     for k, o in self.pending.items()]
            lines.append("Waiting for breakout: " + " / ".join(parts))
        elif self.traded_day == self.day:
            lines.append("Done for today (one trade per day)")
        else:
            lines.append("No orders active right now (outside the trading window)")
        return "\n".join(lines)


# ══════════════════════════════════════════════════════════
# TELEGRAM + STATE
# ══════════════════════════════════════════════════════════
def telegram(text: str):
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat:
        raise RuntimeError("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set")
    for attempt in range(3):
        r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                          json={"chat_id": chat, "text": text, "disable_web_page_preview": True}, timeout=20)
        if r.ok:
            return
        time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"Telegram error {r.status_code}: {r.text[:300]}")


def load_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_state(state: dict):
    text = json.dumps(state, indent=2) + "\n"
    if not STATE_FILE.exists() or STATE_FILE.read_text(encoding="utf-8") != text:
        STATE_FILE.write_text(text, encoding="utf-8")


# ══════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════
def main() -> int:
    if not (RANGE_START_HOUR < RANGE_END_HOUR < CLOSE_HOUR):
        print("Hours must satisfy RANGE_START_HOUR < RANGE_END_HOUR < CLOSE_HOUR")
        return 1
    replay = "--replay" in sys.argv
    want_status = "--status" in sys.argv or os.getenv("SEND_STATUS", "").lower() == "true"

    bars, source = load_bars()
    if not bars:
        print("No candles received")
        return 1
    symbol = "XAUUSD" if source.startswith("Twelve") else "Gold futures GC"
    now = datetime.now(timezone.utc)
    strat = Strategy(symbol)
    for b in bars:
        closed = b.t + TF <= now
        strat.step(b, closed)
        if not closed:
            break  # only the newest candle can still be forming

    print(f"{len(bars)} candles from {source}, last {bars[-1].t:%Y-%m-%d %H:%M} UTC")
    if replay:
        for e in strat.events:
            print(f"\n[{e.time:%Y-%m-%d %H:%M} UTC] {e.id}\n{e.text}")
        print("\n" + strat.status(bars, source, "STATUS"))
        return 0

    state = load_state()
    first_run = not state.get("initialized")
    sent = set(state.get("sent", []))
    new = [e for e in strat.events if e.id not in sent]
    if first_run:
        # Check Telegram works before marking the bot as set up; old history is never replayed
        telegram(strat.status(bars, source, "✅ Gold Breakout bot connected. Signals will appear here."))
        save_state({"initialized": True, "sent": sorted(sent | {e.id for e in new})[-200:]})
        return 0
    try:
        for e in new:
            if now - e.time <= timedelta(minutes=MAX_EVENT_AGE_MIN):
                telegram(e.text)
                print(f"Sent {e.id}")
            else:
                print(f"Skipped old signal {e.id}")
            sent.add(e.id)  # only after a successful send, so failures retry next run
        if want_status:
            telegram(strat.status(bars, source, "ℹ️ Gold Breakout bot status"))
        if not new:
            print("No new signals")
    finally:
        save_state({"initialized": True, "sent": sorted(sent)[-200:]})
    return 0


if __name__ == "__main__":
    sys.exit(main())
#!/usr/bin/env python3
"""
Gold Breakout 15M - cloud signal bot.
Python port of the trading logic of "Gold Breakout 15M Strategy [WillyAlgoTrader]".

Every run it downloads recent 15-minute gold candles, replays the strategy over
them and sends any NEW signal to Telegram. Built to run on GitHub Actions,
triggered every few minutes by cron-job.org, so nothing runs on your laptop.

Usage
  python signals.py            normal run: send new signals to Telegram
  python signals.py --replay   print every signal found in the downloaded history (sends nothing)
  python signals.py --status   also send a status message to Telegram
"""
from __future__ import annotations

import json
import math
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

# ══════════════════════════════════════════════════════════
# SETTINGS  (same meaning as the TradingView inputs)
# ══════════════════════════════════════════════════════════
BROKER_TIME_MODE = "fixed"    # "fixed" = BROKER_TIMEZONE all year | "ny+7" = New York + 7h (GMT+2 winter / GMT+3 summer)
BROKER_TIMEZONE  = "GMT+3"    # used in "fixed" mode: "GMT+3", "GMT+2", "UTC", "Europe/Moscow", ...
RANGE_START_HOUR = 0          # range builds from this hour (broker time)
RANGE_END_HOUR   = 7          # range fixed + trading starts at this hour
CLOSE_HOUR       = 20         # open position is force-closed at this hour

SL_MODE        = "pct"        # "pct" = % of entry | "range" = opposite range boundary
SL_PCT         = 1.0          # stop distance in % of entry ("pct" mode)
SIZE_MODE      = "risk"       # "risk" = % of equity at risk | "fixed" = FIXED_QTY_OZ
ACCOUNT_EQUITY = 10000.0      # your account size, used only to suggest a position size
RISK_PCT       = 1.0          # risk per trade, % of equity
FIXED_QTY_OZ   = 1.0          # size in "fixed" mode (ounces)
MAX_LEVERAGE   = 10.0         # size cap: notional / equity
QTY_STEP_OZ    = 1.0          # size rounded DOWN to this step (1 oz = 0.01 lot)
OZ_PER_LOT     = 100.0

SEND_RANGE_ALERT  = True      # message when the range is fixed, with both breakout levels
MAX_EVENT_AGE_MIN = 120       # never send signals older than this (e.g. after the bot was down)

YAHOO_SYMBOL      = "GC=F"    # used when no Twelve Data key is set (gold futures, free, no key)
TWELVEDATA_SYMBOL = "XAU/USD" # used when the TWELVEDATA_API_KEY secret is set (spot gold, like your broker)

TF         = timedelta(minutes=15)
STATE_FILE = Path(__file__).with_name("state.json")
NY_TZ      = ZoneInfo("America/New_York") if BROKER_TIME_MODE == "ny+7" else None


# ══════════════════════════════════════════════════════════
# TIME HELPERS
# ══════════════════════════════════════════════════════════
def parse_tz(name: str):
    s = name.strip()
    m = re.fullmatch(r"(?:GMT|UTC)\s*([+-])\s*(\d{1,2})(?::?(\d{2}))?", s, re.I)
    if m:  # Pine convention: "GMT+3" = UTC+3
        sign = 1 if m.group(1) == "+" else -1
        return timezone(sign * timedelta(hours=int(m.group(2)), minutes=int(m.group(3) or 0)))
    if s.upper() in ("UTC", "GMT"):
        return timezone.utc
    return ZoneInfo(s)


BROKER_TZ = parse_tz(BROKER_TIMEZONE)
TZ_LABEL  = "NY+7h" if BROKER_TIME_MODE == "ny+7" else BROKER_TIMEZONE


def broker_clock(t: datetime) -> datetime:
    """Broker server wall-clock time (naive datetime) for a UTC instant."""
    if BROKER_TIME_MODE == "ny+7":
        return t.astimezone(NY_TZ).replace(tzinfo=None) + timedelta(hours=7)
    return t.astimezone(BROKER_TZ).replace(tzinfo=None)


def round_tick(x: float) -> float:
    return round(x, 2)


def fmt(x: float) -> str:
    return f"{x:,.2f}"


# ══════════════════════════════════════════════════════════
# DATA
# ══════════════════════════════════════════════════════════
@dataclass
class Bar:
    t: datetime  # bar OPEN time, UTC
    o: float
    h: float
    l: float
    c: float


def normalize(bars: list[Bar]) -> list[Bar]:
    """Snap to 15-minute boundaries, merge duplicates, sort."""
    merged: dict[datetime, Bar] = {}
    for b in sorted(bars, key=lambda x: x.t):
        if any(math.isnan(v) for v in (b.o, b.h, b.l, b.c)):
            continue
        t = b.t.replace(second=0, microsecond=0)
        t -= timedelta(minutes=t.minute % 15)
        if t in merged:
            m = merged[t]
            m.h, m.l, m.c = max(m.h, b.h), min(m.l, b.l), b.c
        else:
            merged[t] = Bar(t, b.o, b.h, b.l, b.c)
    return [merged[k] for k in sorted(merged)]


def fetch_yahoo() -> list[Bar]:
    import yfinance as yf

    last_err = None
    for attempt in range(3):
        try:
            df = yf.Ticker(YAHOO_SYMBOL).history(period="5d", interval="15m", prepost=True, auto_adjust=False)
            if not df.empty:
                break
        except Exception as e:  # network / rate limit
            last_err = e
        time.sleep(5 * (attempt + 1))
    else:
        raise RuntimeError(f"Yahoo returned no data for {YAHOO_SYMBOL}: {last_err}")
    return [
        Bar(ts.to_pydatetime().astimezone(timezone.utc), float(r["Open"]), float(r["High"]), float(r["Low"]), float(r["Close"]))
        for ts, r in df.iterrows()
    ]


def fetch_twelvedata(key: str) -> list[Bar]:
    r = requests.get(
        "https://api.twelvedata.com/time_series",
        params={"symbol": TWELVEDATA_SYMBOL, "interval": "15min", "outputsize": 600, "timezone": "UTC", "apikey": key},
        timeout=30,
    )
    j = r.json()
    if j.get("status") != "ok":
        raise RuntimeError(f"Twelve Data error: {j.get('message', r.text[:200])}")
    return [
        Bar(datetime.strptime(v["datetime"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc),
            float(v["open"]), float(v["high"]), float(v["low"]), float(v["close"]))
        for v in j["values"]
    ]


def load_bars() -> tuple[list[Bar], str]:
    key = os.getenv("TWELVEDATA_API_KEY", "").strip()
    if key:
        return normalize(fetch_twelvedata(key)), f"Twelve Data {TWELVEDATA_SYMBOL} (spot)"
    return normalize(fetch_yahoo()), f"Yahoo {YAHOO_SYMBOL} (gold futures)"


# ══════════════════════════════════════════════════════════
# STRATEGY (bar-by-bar replay, mirrors the Pine broker emulator)
# ══════════════════════════════════════════════════════════
@dataclass
class Event:
    id: str
    kind: str        # range / entry / exit
    time: datetime   # UTC
    text: str


def plan_qty(entry: float, sl: float) -> float:
    risk = abs(entry - sl)
    if risk <= 0:
        return 0.0
    raw = FIXED_QTY_OZ if SIZE_MODE == "fixed" else ACCOUNT_EQUITY * RISK_PCT / 100.0 / risk
    cap = ACCOUNT_EQUITY * MAX_LEVERAGE / entry
    q = max(min(raw, cap), 0.0)
    return math.floor(q / QTY_STEP_OZ + 1e-9) * QTY_STEP_OZ if QTY_STEP_OZ > 0 else q


def size_str(q: float) -> str:
    return f"{q:g} oz ({q / OZ_PER_LOT:.2f} lots)"


class Strategy:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.events: list[Event] = []
        self.day = None
        self.first_day = None
        self.hi = self.lo = None
        self.traded_day = None
        self.pending: dict[str, dict] = {}   # "long"/"short" -> {level, sl, qty}; active from the next bar
        self.pending_close = False           # time exit at next bar open
        self.pos: dict | None = None
        self.opened_this_bar = False
        self.range_sent_day = None

    # ── one bar ───────────────────────────────────────
    def step(self, b: Bar, closed: bool):
        self._fills(b)
        if closed:
            self._on_close(b)

    # ── intrabar fills of orders placed at the previous close ──
    def _fills(self, b: Bar):
        self.opened_this_bar = False
        if self.pending_close:
            self.pending_close = False
            if self.pos:
                self.pos = None  # already announced at the previous close
        # Pine broker emulator: open -> nearer extreme -> other extreme -> close
        path = [b.o, b.h, b.l, b.c] if abs(b.h - b.o) < abs(b.l - b.o) else [b.o, b.l, b.h, b.c]
        self._check(b, b.o, b.o)  # gaps at the open
        for a, z in zip(path, path[1:]):
            self._check(b, a, z)

    def _check(self, b: Bar, a: float, z: float):
        gap = a == z
        if self.pos is None:
            L, S = self.pending.get("long"), self.pending.get("short")
            if L and ((gap and a >= L["level"]) or (z > a and a < L["level"] <= z)):
                self._enter(b, "long", a if gap else L["level"], L)
            elif S and ((gap and a <= S["level"]) or (z < a and z <= S["level"] < a)):
                self._enter(b, "short", a if gap else S["level"], S)
        if self.pos:
            sl, long_ = self.pos["sl"], self.pos["side"] == "long"
            if long_ and ((gap and a <= sl) or (z < a and z <= sl < a)):
                self._exit(b, a if gap else sl, "stop-loss hit")
            elif not long_ and ((gap and a >= sl) or (z > a and a < sl <= z)):
                self._exit(b, a if gap else sl, "stop-loss hit")

    def _enter(self, b: Bar, side: str, price: float, order: dict):
        self.pending = {}  # OCA: first fill cancels the other
        day = broker_clock(b.t).date()
        self.traded_day = day
        long_ = side == "long"
        final_sl = order["sl"]
        if SL_MODE == "pct":  # re-set from the actual fill price at bar close
            final_sl = round_tick(price * (1 - SL_PCT / 100) if long_ else price * (1 + SL_PCT / 100))
        self.pos = {"side": side, "entry": price, "sl": order["sl"], "final_sl": final_sl,
                    "qty": order["qty"], "day": day}
        self.opened_this_bar = True
        risk = abs(price - final_sl) * order["qty"]
        head = "🟢 BUY GOLD (long)" if long_ else "🔴 SELL GOLD (short)"
        text = (f"{head} · range breakout\n"
                f"{self.symbol} · 15m · {broker_clock(b.t):%a %d %b %H:%M} ({TZ_LABEL})\n"
                f"Entry: {fmt(price)}\n"
                f"Stop-loss: {fmt(final_sl)} ({abs(price - final_sl) / price * 100:.2f}%)\n"
                f"Size: {size_str(order['qty'])} · risk ≈ {fmt(risk)} USD\n"
                f"Range: {fmt(self.lo)} – {fmt(self.hi)}\n"
                f"No take-profit. Close by {CLOSE_HOUR:02d}:00 if the stop isn't hit.")
        self.events.append(Event(f"{day}:entry", "entry", b.t, text))

    def _exit(self, b: Bar, price: float, reason: str, when: datetime | None = None):
        p = self.pos
        self.pos = None
        self._exit_event(p, price, reason, when or b.t, closed=True)

    def _exit_event(self, p: dict, price: float, reason: str, when: datetime, closed: bool):
        long_ = p["side"] == "long"
        pnl = (price - p["entry"]) * (1 if long_ else -1)
        risk = abs(p["entry"] - p["final_sl"])
        r = pnl / risk if risk > 0 else 0.0
        icon = "✅" if pnl >= 0 else "❌"
        head = f"⚪ EXIT {'LONG' if long_ else 'SHORT'} · {reason}" if closed else \
               f"⏰ CLOSE {'LONG' if long_ else 'SHORT'} NOW · {CLOSE_HOUR:02d}:00 time exit"
        text = (f"{head}\n"
                f"{self.symbol} · {broker_clock(when):%a %d %b %H:%M} ({TZ_LABEL})\n"
                f"{'Exit' if closed else 'Price now'}: {fmt(price)} · Entry: {fmt(p['entry'])}\n"
                f"{icon} Result: {pnl:+,.2f} per oz ({r:+.2f}R) ≈ {pnl * p['qty']:+,.2f} USD")
        self.events.append(Event(f"{p['day']}:exit", "exit", when, text))

    # ── bar close logic (orders for the next bar) ─────
    def _on_close(self, b: Bar):
        bt = broker_clock(b.t)
        day, hour = bt.date(), bt.hour
        next_hour = broker_clock(b.t + TF).hour
        if self.first_day is None:
            self.first_day = day  # first loaded day is skipped: its range may be incomplete
        if day != self.day:
            self.day, self.hi, self.lo = day, None, None
        if RANGE_START_HOUR <= hour < RANGE_END_HOUR:
            self.hi = b.h if self.hi is None else max(self.hi, b.h)
            self.lo = b.l if self.lo is None else min(self.lo, b.l)
        if self.pos and self.opened_this_bar:
            self.pos["sl"] = self.pos["final_sl"]

        range_ready = self.hi is not None and self.hi > self.lo
        next_in_window = RANGE_END_HOUR <= next_hour < CLOSE_HOUR
        setup = (range_ready and next_in_window and self.pos is None
                 and self.traded_day != day and day != self.first_day)

        if setup:
            sl_long = round_tick(self.hi * (1 - SL_PCT / 100)) if SL_MODE == "pct" else self.lo
            sl_short = round_tick(self.lo * (1 + SL_PCT / 100)) if SL_MODE == "pct" else self.hi
            q_long, q_short = plan_qty(self.hi, sl_long), plan_qty(self.lo, sl_short)
            self.pending = {}
            if q_long > 0 and self.hi - sl_long > 0:
                self.pending["long"] = {"level": self.hi, "sl": sl_long, "qty": q_long}
            if q_short > 0 and sl_short - self.lo > 0:
                self.pending["short"] = {"level": self.lo, "sl": sl_short, "qty": q_short}
            if SEND_RANGE_ALERT and self.range_sent_day != day:
                self.range_sent_day = day
                w = self.hi - self.lo
                text = (f"📦 GOLD RANGE SET · {bt:%a %d %b}\n"
                        f"Range {RANGE_START_HOUR:02d}:00–{RANGE_END_HOUR:02d}:00 ({TZ_LABEL}): "
                        f"{fmt(self.lo)} – {fmt(self.hi)} (width {fmt(w)}, {w / self.lo * 100:.2f}%)\n"
                        f"▲ Buy stop {fmt(self.hi)} · SL {fmt(sl_long)} · {size_str(q_long)}\n"
                        f"▼ Sell stop {fmt(self.lo)} · SL {fmt(sl_short)} · {size_str(q_short)}\n"
                        f"First breakout wins, one trade per day, until {CLOSE_HOUR:02d}:00.\n"
                        f"({self.symbol})")
                self.events.append(Event(f"{day}:range", "range", b.t + TF, text))
        elif self.pos is None:
            self.pending = {}

        if self.pos and (next_hour >= CLOSE_HOUR or next_hour < RANGE_END_HOUR):
            self.pending_close = True
            self._exit_event(self.pos, b.c, "time", b.t + TF, closed=False)

    # ── status ────────────────────────────────────────
    def status(self, bars: list[Bar], source: str, header: str) -> str:
        last = bars[-1]
        lines = [header,
                 f"Data: {source}",
                 f"Broker time: {TZ_LABEL} · range {RANGE_START_HOUR:02d}:00–{RANGE_END_HOUR:02d}:00 · close {CLOSE_HOUR:02d}:00",
                 f"Last candle: {broker_clock(last.t):%a %d %b %H:%M} · price {fmt(last.c)}"]
        if self.hi is not None:
            lines.append(f"Range {self.day:%d %b}: {fmt(self.lo)} – {fmt(self.hi)}")
        if self.pos:
            p = self.pos
            lines.append(f"Position: {p['side'].upper()} from {fmt(p['entry'])} · SL {fmt(p['sl'])}")
        elif self.pending:
            parts = [f"buy stop {fmt(o['level'])}" if k == "long" else f"sell stop {fmt(o['level'])}"
                     for k, o in self.pending.items()]
            lines.append("Waiting for breakout: " + " / ".join(parts))
        elif self.traded_day == self.day:
            lines.append("Done for today (one trade per day)")
        else:
            lines.append("No orders active right now (outside the trading window)")
        return "\n".join(lines)


# ══════════════════════════════════════════════════════════
# TELEGRAM + STATE
# ══════════════════════════════════════════════════════════
def telegram(text: str):
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat:
        raise RuntimeError("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set")
    for attempt in range(3):
        r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                          json={"chat_id": chat, "text": text, "disable_web_page_preview": True}, timeout=20)
        if r.ok:
            return
        time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"Telegram error {r.status_code}: {r.text[:300]}")


def load_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_state(state: dict):
    text = json.dumps(state, indent=2) + "\n"
    if not STATE_FILE.exists() or STATE_FILE.read_text(encoding="utf-8") != text:
        STATE_FILE.write_text(text, encoding="utf-8")


# ══════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════
def main() -> int:
    if not (RANGE_START_HOUR < RANGE_END_HOUR < CLOSE_HOUR):
        print("Hours must satisfy RANGE_START_HOUR < RANGE_END_HOUR < CLOSE_HOUR")
        return 1
    replay = "--replay" in sys.argv
    want_status = "--status" in sys.argv or os.getenv("SEND_STATUS", "").lower() == "true"

    bars, source = load_bars()
    if not bars:
        print("No candles received")
        return 1
    symbol = "XAUUSD" if source.startswith("Twelve") else "Gold futures GC"
    now = datetime.now(timezone.utc)
    strat = Strategy(symbol)
    for b in bars:
        closed = b.t + TF <= now
        strat.step(b, closed)
        if not closed:
            break  # only the newest candle can still be forming

    print(f"{len(bars)} candles from {source}, last {bars[-1].t:%Y-%m-%d %H:%M} UTC")
    if replay:
        for e in strat.events:
            print(f"\n[{e.time:%Y-%m-%d %H:%M} UTC] {e.id}\n{e.text}")
        print("\n" + strat.status(bars, source, "STATUS"))
        return 0

    state = load_state()
    first_run = not state.get("initialized")
    sent = set(state.get("sent", []))
    new = [e for e in strat.events if e.id not in sent]
    if first_run:
        # Check Telegram works before marking the bot as set up; old history is never replayed
        telegram(strat.status(bars, source, "✅ Gold Breakout bot connected. Signals will appear here."))
        save_state({"initialized": True, "sent": sorted(sent | {e.id for e in new})[-200:]})
        return 0
    try:
        for e in new:
            if now - e.time <= timedelta(minutes=MAX_EVENT_AGE_MIN):
                telegram(e.text)
                print(f"Sent {e.id}")
            else:
                print(f"Skipped old signal {e.id}")
            sent.add(e.id)  # only after a successful send, so failures retry next run
        if want_status:
            telegram(strat.status(bars, source, "ℹ️ Gold Breakout bot status"))
        if not new:
            print("No new signals")
    finally:
        save_state({"initialized": True, "sent": sorted(sent)[-200:]})
    return 0


if __name__ == "__main__":
    sys.exit(main())
