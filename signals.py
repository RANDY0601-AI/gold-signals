#!/usr/bin/env python3
"""
Breakout 15M - cloud signal bot (gold, BTC and Deriv synthetic indices).
Python port of the trading logic of "Gold Breakout 15M Strategy [WillyAlgoTrader]".

Every run it downloads recent 15-minute candles for each instrument, replays the
strategy over them and sends any NEW signal to Telegram. Built to run on GitHub
Actions, triggered every few minutes by cron-job.org, so nothing runs on your laptop.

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
RANGE_START_HOUR = 0          # range builds from this hour (broker time)
RANGE_END_HOUR   = 7          # range fixed + trading starts at this hour
CLOSE_HOUR       = 20         # open position is force-closed at this hour

SL_MODE        = "pct"        # "pct" = % of entry | "range" = opposite range boundary
SL_PCT         = 1.0          # stop distance in % of entry ("pct" mode); an instrument can override it with "sl_pct"
SIZE_MODE      = "risk"       # "risk" = % of equity at risk | "fixed" = FIXED_QTY_LOTS
ACCOUNT_EQUITY = 10000.0      # your account size, used only to suggest a position size
RISK_PCT       = 1.0          # risk per trade, % of equity
FIXED_QTY_LOTS = 0.01         # size in "fixed" mode (lots)
MAX_LEVERAGE   = 10.0         # size cap: notional / equity

SEND_RANGE_ALERT  = True      # message when the range is fixed, with both breakout levels
MAX_EVENT_AGE_MIN = 120       # never send signals older than this (e.g. after the bot was down)

# ── Instruments ─────────────────────────────────
# time:  "ny+7" = New York + 7h (GMT+2 winter / GMT+3 summer) | any fixed zone: "UTC", "GMT+3", "Europe/London"
#        Must match the server clock of the broker you trade it on (Deriv MT5 = UTC).
# lot:   units in 1 lot (contract size)   step: suggested size rounded DOWN to this many lots
# tp_r:  optional take-profit in R (multiples of the stop distance); leave it out for no take-profit
#        Gold uses 3R: in a 1-year backtest it raised profit 13% with the same trades and drawdown.
# Remove a line to stop watching that instrument.
INSTRUMENTS = [
    {"key": "XAU",  "name": "Gold",                     "source": "yahoo", "symbol": "GC=F",      "time": "ny+7", "decimals": 2, "lot": 100, "step": 0.01, "tp_r": 3.0},
    {"key": "BTC",  "name": "BTC/USD",                  "source": "deriv", "symbol": "cryBTCUSD", "time": "UTC",  "decimals": 2, "lot": 1,   "step": 0.01},
    {"key": "JD10", "name": "Jump 10 Index",            "source": "deriv", "symbol": "JD10",      "time": "UTC",  "decimals": 2, "lot": 1,   "step": 0.01},
    {"key": "V15S", "name": "Volatility 15 (1s) Index", "source": "deriv", "symbol": "1HZ15V",    "time": "UTC",  "decimals": 3, "lot": 1,   "step": 0.01},
    {"key": "STEP", "name": "Step Index 100",           "source": "deriv", "symbol": "stpRNG",    "time": "UTC",  "decimals": 1, "lot": 1,   "step": 0.01},
    # Left out for now: 1% stop too tight for them in backtests (stopped out ~15 of 20 trades)
    # {"key": "JD75", "name": "Jump 75 Index",            "source": "deriv", "symbol": "JD75",      "time": "UTC",  "decimals": 2, "lot": 1,   "step": 0.01},
    # {"key": "V75S", "name": "Volatility 75 (1s) Index", "source": "deriv", "symbol": "1HZ75V",    "time": "UTC",  "decimals": 2, "lot": 1,   "step": 0.01},
]

TWELVEDATA_SYMBOL = "XAU/USD"  # gold switches to spot XAU/USD when the TWELVEDATA_API_KEY secret is set
DERIV_WS = "wss://api.derivws.com/trading/v1/options/ws/public"  # Deriv public market data, no login

TF         = timedelta(minutes=15)
STATE_FILE = Path(__file__).with_name("state.json")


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


def make_clock(time_setting: str):
    """Returns a function: UTC instant -> broker server wall-clock time (naive datetime)."""
    if time_setting.lower() == "ny+7":
        ny = ZoneInfo("America/New_York")
        return lambda t: t.astimezone(ny).replace(tzinfo=None) + timedelta(hours=7)
    tz = parse_tz(time_setting)
    return lambda t: t.astimezone(tz).replace(tzinfo=None)


def tz_label(time_setting: str) -> str:
    return "NY+7h" if time_setting.lower() == "ny+7" else time_setting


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


def fetch_yahoo(symbol: str) -> list[Bar]:
    import yfinance as yf

    last_err = None
    for attempt in range(3):
        try:
            df = yf.Ticker(symbol).history(period="5d", interval="15m", prepost=True, auto_adjust=False)
            if not df.empty:
                break
        except Exception as e:  # network / rate limit
            last_err = e
        time.sleep(5 * (attempt + 1))
    else:
        raise RuntimeError(f"Yahoo returned no data for {symbol}: {last_err}")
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


def fetch_deriv(symbols: list[str]) -> dict[str, list[Bar]]:
    """15-minute candles (about 7 days) for several Deriv symbols over one websocket connection."""
    import websocket

    out: dict[str, list[Bar]] = {}
    for attempt in range(3):
        missing = [s for s in symbols if s not in out]
        if not missing:
            break
        try:
            ws = websocket.create_connection(DERIV_WS, timeout=60)
            try:
                for sym in missing:
                    ws.send(json.dumps({"ticks_history": sym, "style": "candles", "granularity": 900,
                                        "count": 700, "end": "latest"}))
                    j = json.loads(ws.recv())
                    if "error" in j:
                        print(f"Deriv error for {sym}: {j['error'].get('message')}")
                        continue
                    out[sym] = [Bar(datetime.fromtimestamp(c["epoch"], timezone.utc), float(c["open"]),
                                    float(c["high"]), float(c["low"]), float(c["close"])) for c in j.get("candles", [])]
            finally:
                ws.close()
        except Exception as e:  # dropped connection / timeout: retry what is missing
            print(f"Deriv connection problem (attempt {attempt + 1}): {e}")
            time.sleep(5 * (attempt + 1))
    return out


def load_all() -> dict[str, tuple[list[Bar], str]]:
    """key -> (bars, source description). Instruments whose data failed are left out."""
    data: dict[str, tuple[list[Bar], str]] = {}
    td_key = os.getenv("TWELVEDATA_API_KEY", "").strip()
    deriv_syms = [i["symbol"] for i in INSTRUMENTS if i["source"] == "deriv"]
    deriv = fetch_deriv(deriv_syms) if deriv_syms else {}
    for inst in INSTRUMENTS:
        try:
            if inst["source"] == "deriv":
                bars, src = deriv.get(inst["symbol"], []), f"Deriv {inst['symbol']}"
            elif inst["key"] == "XAU" and td_key:
                bars, src = fetch_twelvedata(td_key), f"Twelve Data {TWELVEDATA_SYMBOL} (spot)"
            else:
                bars, src = fetch_yahoo(inst["symbol"]), f"Yahoo {inst['symbol']}"
            bars = normalize(bars)
            if bars:
                data[inst["key"]] = (bars, src)
            else:
                print(f"No candles for {inst['name']}")
        except Exception as e:
            print(f"Data error for {inst['name']}: {e}")
    return data


# ══════════════════════════════════════════════════════════
# STRATEGY (bar-by-bar replay, mirrors the Pine broker emulator)
# ══════════════════════════════════════════════════════════
@dataclass
class Event:
    id: str
    kind: str        # range / entry / exit
    time: datetime   # UTC
    text: str


class Strategy:
    def __init__(self, inst: dict):
        self.inst = inst
        self.key, self.name = inst["key"], inst["name"]
        self.clock = make_clock(inst["time"])
        self.tz = tz_label(inst["time"])
        self.dec = inst["decimals"]
        self.sl_pct = inst.get("sl_pct", SL_PCT)
        self.tp_r = inst.get("tp_r")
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
        self.last: Bar | None = None

    # ── helpers ───────────────────────────────────────
    def rt(self, x: float) -> float:
        return round(x, self.dec)

    def f(self, x: float) -> str:
        return f"{x:,.{self.dec}f}"

    def plan_qty(self, entry: float, sl: float) -> float:
        """Suggested size in lots."""
        risk = abs(entry - sl)
        if risk <= 0:
            return 0.0
        lot = self.inst["lot"]
        raw = FIXED_QTY_LOTS if SIZE_MODE == "fixed" else ACCOUNT_EQUITY * RISK_PCT / 100.0 / (risk * lot)
        cap = ACCOUNT_EQUITY * MAX_LEVERAGE / (entry * lot)
        q = max(min(raw, cap), 0.0)
        step = self.inst["step"]
        return math.floor(q / step + 1e-9) * step if step > 0 else q

    def size_str(self, lots: float) -> str:
        return f"{lots:.2f} lots"

    def money(self, price_move: float, lots: float) -> float:
        return price_move * lots * self.inst["lot"]

    # ── one bar ───────────────────────────────────────
    def step(self, b: Bar, closed: bool):
        self.last = b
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
            sl, tp, long_ = self.pos["sl"], self.pos["tp"], self.pos["side"] == "long"
            if long_ and ((gap and a <= sl) or (z < a and z <= sl < a)):
                self._exit(b, a if gap else sl, "stop-loss hit")
            elif not long_ and ((gap and a >= sl) or (z > a and a < sl <= z)):
                self._exit(b, a if gap else sl, "stop-loss hit")
            elif tp is not None and long_ and ((gap and a >= tp) or (z > a and a < tp <= z)):
                self._exit(b, a if gap else tp, f"take-profit hit ({self.tp_r:g}R)")
            elif tp is not None and not long_ and ((gap and a <= tp) or (z < a and z <= tp < a)):
                self._exit(b, a if gap else tp, f"take-profit hit ({self.tp_r:g}R)")

    def _enter(self, b: Bar, side: str, price: float, order: dict):
        self.pending = {}  # OCA: first fill cancels the other
        day = self.clock(b.t).date()
        self.traded_day = day
        long_ = side == "long"
        final_sl = order["sl"]
        if SL_MODE == "pct":  # re-set from the actual fill price at bar close
            final_sl = self.rt(price * (1 - self.sl_pct / 100) if long_ else price * (1 + self.sl_pct / 100))
        tp = None
        if self.tp_r:  # target measured from the actual fill, like the stop
            tp = self.rt(price + (1 if long_ else -1) * self.tp_r * abs(price - final_sl))
        self.pos = {"side": side, "entry": price, "sl": order["sl"], "final_sl": final_sl, "tp": tp,
                    "qty": order["qty"], "day": day}
        self.opened_this_bar = True
        risk = self.money(abs(price - final_sl), order["qty"])
        head = f"🟢 BUY {self.name} (long)" if long_ else f"🔴 SELL {self.name} (short)"
        target = (f"Take-profit: {self.f(tp)} ({self.tp_r:g}R). Otherwise close by {CLOSE_HOUR:02d}:00." if tp is not None
                  else f"No take-profit. Close by {CLOSE_HOUR:02d}:00 if the stop isn't hit.")
        text = (f"{head} · range breakout\n"
                f"15m · {self.clock(b.t):%a %d %b %H:%M} ({self.tz})\n"
                f"Entry: {self.f(price)}\n"
                f"Stop-loss: {self.f(final_sl)} ({abs(price - final_sl) / price * 100:.2f}%)\n"
                f"Size: {self.size_str(order['qty'])} · risk ≈ {risk:,.2f} USD\n"
                f"Range: {self.f(self.lo)} – {self.f(self.hi)}\n"
                f"{target}")
        self.events.append(Event(f"{self.key}:{day}:entry", "entry", b.t, text))

    def _exit(self, b: Bar, price: float, reason: str):
        p = self.pos
        self.pos = None
        self._exit_event(p, price, reason, b.t, closed=True)

    def _exit_event(self, p: dict, price: float, reason: str, when: datetime, closed: bool):
        long_ = p["side"] == "long"
        pnl = (price - p["entry"]) * (1 if long_ else -1)
        risk = abs(p["entry"] - p["final_sl"])
        r = pnl / risk if risk > 0 else 0.0
        icon = "✅" if pnl >= 0 else "❌"
        side = "LONG" if long_ else "SHORT"
        head = (f"⚪ EXIT {side} {self.name} · {reason}" if closed else
                f"⏰ CLOSE {side} {self.name} NOW · {CLOSE_HOUR:02d}:00 time exit")
        text = (f"{head}\n"
                f"{self.clock(when):%a %d %b %H:%M} ({self.tz})\n"
                f"{'Exit' if closed else 'Price now'}: {self.f(price)} · Entry: {self.f(p['entry'])}\n"
                f"{icon} Result: {pnl:+,.{self.dec}f} points ({r:+.2f}R) ≈ {self.money(pnl, p['qty']):+,.2f} USD")
        self.events.append(Event(f"{self.key}:{p['day']}:exit", "exit", when, text))

    # ── bar close logic (orders for the next bar) ─────
    def _on_close(self, b: Bar):
        bt = self.clock(b.t)
        day, hour = bt.date(), bt.hour
        next_hour = self.clock(b.t + TF).hour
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
            pct = self.sl_pct / 100
            sl_long = self.rt(self.hi * (1 - pct)) if SL_MODE == "pct" else self.lo
            sl_short = self.rt(self.lo * (1 + pct)) if SL_MODE == "pct" else self.hi
            q_long, q_short = self.plan_qty(self.hi, sl_long), self.plan_qty(self.lo, sl_short)
            self.pending = {}
            if q_long > 0 and self.hi - sl_long > 0:
                self.pending["long"] = {"level": self.hi, "sl": sl_long, "qty": q_long}
            if q_short > 0 and sl_short - self.lo > 0:
                self.pending["short"] = {"level": self.lo, "sl": sl_short, "qty": q_short}
            if SEND_RANGE_ALERT and self.range_sent_day != day:
                self.range_sent_day = day
                w = self.hi - self.lo
                tp_l = tp_s = ""
                if self.tp_r:
                    tp_l = f" · TP {self.f(self.rt(self.hi + self.tp_r * (self.hi - sl_long)))}"
                    tp_s = f" · TP {self.f(self.rt(self.lo - self.tp_r * (sl_short - self.lo)))}"
                text = (f"📦 {self.name} RANGE SET · {bt:%a %d %b}\n"
                        f"Range {RANGE_START_HOUR:02d}:00–{RANGE_END_HOUR:02d}:00 ({self.tz}): "
                        f"{self.f(self.lo)} – {self.f(self.hi)} (width {self.f(w)}, {w / self.lo * 100:.2f}%)\n"
                        f"▲ Buy stop {self.f(self.hi)} · SL {self.f(sl_long)}{tp_l} · {self.size_str(q_long)}\n"
                        f"▼ Sell stop {self.f(self.lo)} · SL {self.f(sl_short)}{tp_s} · {self.size_str(q_short)}\n"
                        f"First breakout wins, one trade per day, until {CLOSE_HOUR:02d}:00.")
                self.events.append(Event(f"{self.key}:{day}:range", "range", b.t + TF, text))
        elif self.pos is None:
            self.pending = {}

        if self.pos and (next_hour >= CLOSE_HOUR or next_hour < RANGE_END_HOUR):
            self.pending_close = True
            self._exit_event(self.pos, b.c, "time", b.t + TF, closed=False)

    # ── status ────────────────────────────────────────
    def status_line(self, source: str) -> str:
        last = self.last
        head = f"• {self.name}: {self.f(last.c)} at {self.clock(last.t):%a %H:%M} ({self.tz}) · {source}"
        if self.pos:
            p = self.pos
            state = f"{p['side'].upper()} from {self.f(p['entry'])} · SL {self.f(p['sl'])}"
            if p.get("tp") is not None:
                state += f" · TP {self.f(p['tp'])}"
        elif self.pending:
            state = "waiting: " + " / ".join(
                f"buy stop {self.f(o['level'])}" if k == "long" else f"sell stop {self.f(o['level'])}"
                for k, o in self.pending.items())
        elif self.traded_day == self.day:
            state = "done for today"
        elif self.hi is not None and self.day == self.clock(last.t).date():
            state = f"building range {self.f(self.lo)} – {self.f(self.hi)}"
        else:
            state = "outside trading window"
        return f"{head}\n   {state}"


def status_text(header: str, strats: dict[str, Strategy], data: dict, failed: list[str]) -> str:
    lines = [header, f"Range {RANGE_START_HOUR:02d}:00–{RANGE_END_HOUR:02d}:00 · close {CLOSE_HOUR:02d}:00 (broker time)"]
    for key, st in strats.items():
        lines.append(st.status_line(data[key][1]))
    if failed:
        lines.append("⚠️ No data this run: " + ", ".join(failed))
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


def trim_sent(sent: set[str], keep: int = 600) -> list[str]:
    """Keep the newest ids (ordered by their date part, not by instrument name)."""
    def date_of(i: str) -> str:
        parts = i.split(":")
        return parts[1] if len(parts) >= 3 else parts[0]
    return sorted(sent, key=lambda i: (date_of(i), i))[-keep:]


# ══════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════
def main() -> int:
    if not (RANGE_START_HOUR < RANGE_END_HOUR < CLOSE_HOUR):
        print("Hours must satisfy RANGE_START_HOUR < RANGE_END_HOUR < CLOSE_HOUR")
        return 1
    replay = "--replay" in sys.argv
    want_status = "--status" in sys.argv or os.getenv("SEND_STATUS", "").lower() == "true"

    data = load_all()
    failed = [i["name"] for i in INSTRUMENTS if i["key"] not in data]
    if not data:
        print("No candles received for any instrument")
        return 1

    now = datetime.now(timezone.utc)
    strats: dict[str, Strategy] = {}
    for inst in INSTRUMENTS:
        if inst["key"] not in data:
            continue
        bars, source = data[inst["key"]]
        st = Strategy(inst)
        for b in bars:
            closed = b.t + TF <= now
            st.step(b, closed)
            if not closed:
                break  # only the newest candle can still be forming
        strats[inst["key"]] = st
        print(f"{inst['name']}: {len(bars)} candles from {source}, last {bars[-1].t:%Y-%m-%d %H:%M} UTC")

    if replay:
        for st in strats.values():
            for e in st.events:
                print(f"\n[{e.time:%Y-%m-%d %H:%M} UTC] {e.id}\n{e.text}")
        print("\n" + status_text("STATUS", strats, data, failed))
        return 0

    state = load_state()
    sent = set(state.get("sent", []))
    known = set(state.get("instruments", []))
    first_run = not state.get("initialized")

    # Instruments seen for the first time: remember their past signals without sending them
    new_insts = [k for k in strats if k not in known]
    new_ids = {e.id for k in new_insts for e in strats[k].events}

    if first_run:
        # Check Telegram works before marking the bot as set up; old history is never replayed
        telegram(status_text("✅ Breakout bot connected. Signals will appear here.", strats, data, failed))
        save_state({"initialized": True, "instruments": sorted(known | set(new_insts)),
                    "sent": trim_sent(sent | new_ids)})
        return 0
    try:
        if new_insts:
            names = ", ".join(strats[k].name for k in new_insts)
            telegram(status_text(f"➕ Now watching: {names}", strats, data, failed))
            sent |= new_ids
            known |= set(new_insts)
        for st in strats.values():
            if st.key not in known:
                continue
            for e in st.events:
                if e.id in sent:
                    continue
                if now - e.time <= timedelta(minutes=MAX_EVENT_AGE_MIN):
                    telegram(e.text)
                    print(f"Sent {e.id}")
                else:
                    print(f"Skipped old signal {e.id}")
                sent.add(e.id)  # only after a successful send, so failures retry next run
        if want_status:
            telegram(status_text("ℹ️ Breakout bot status", strats, data, failed))
    finally:
        save_state({"initialized": True, "instruments": sorted(known), "sent": trim_sent(sent)})
    if failed:
        print("No data this run for: " + ", ".join(failed))
    return 0


if __name__ == "__main__":
    sys.exit(main())
