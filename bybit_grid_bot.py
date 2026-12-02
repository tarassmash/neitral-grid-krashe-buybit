#!/usr/bin/env python3
"""
Bybit: сканер волатильности + авто нейтральная сетка (USDT perpetual, one-way mode).

Что делает:
  1. Сканирует все USDT-перпетуалы Bybit, ищет пары с большим размахом за последнюю минуту
     и без тренда (низкий Efficiency Ratio).
  2. Берёт лучшую пару, считает границы и уровни сетки.
  3. Ставит лимитки: Buy ниже цены, Sell выше, один уровень у цены пустой.
  4. Каждую секунду проверяет исполнения: Buy на уровне i исполнен -> Sell на i+1,
     Sell на уровне i исполнен -> Buy на i-1. Сетка сразу обновляется.
  5. Цена ушла за край сетки -> сетка той же ширины перестраивается вокруг цены (идёт за ценой).
     Позиция не растёт больше маржи × плечо.
  6. Закрывает сетку, если: достигнут --tp-usdt, убыток больше --max-loss %% маржи,
     прошло --max-minutes, или (по желанию) тренд ER > --exit-er.
     Закрытие ТОЛЬКО лимитками с догоном: мейкер у лучшей цены, перестановка каждые
     --chase-sec, затем быстрая лимитка через спред. Маркет-ордеров нет.
  7. Пауза для этой пары и поиск следующей.

Установка:
  pip install pybit

Ключи (создай API key на Bybit только с правом Contract/Derivatives trade, БЕЗ вывода,
лучше с привязкой к IP). Положи в файл .env рядом со скриптом:
  BYBIT_API_KEY=xxxx
  BYBIT_API_SECRET=yyyy

Запуск:
  python bybit_grid_bot.py --dry            # только показать, что бы поставил (ключи не нужны)
  python bybit_grid_bot.py                  # РЕАЛЬНЫЙ счёт (по умолчанию)
  python bybit_grid_bot.py --testnet        # учебный счёт, ключи от testnet.bybit.com

Режим позиций One-Way и Hedge определяется сам.
Ctrl+C / остановка сервиса: бот снимет ордера и закроет позицию лимитками (до --term-timeout сек).
"""

import argparse
import json
import logging
import os
import shlex
import signal
import sys
import threading
import time
from decimal import ROUND_DOWN, ROUND_HALF_UP, ROUND_UP, Decimal

from concurrent.futures import ThreadPoolExecutor

from pybit.unified_trading import HTTP

import status_web as web

BRAIN = None

log = logging.getLogger("grid")
CAT = "linear"


# ---------------------------------------------------------------- utils

def load_env(path=".env"):
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), path)
    if not os.path.exists(p):
        return
    for line in open(p, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def D(x):
    return Decimal(str(x))


def round_step(x, step, mode=ROUND_DOWN):
    x, step = D(x), D(step)
    # quantize — чтобы в API уходило "10", а не "1E+1"
    return ((x / step).to_integral_value(rounding=mode) * step).quantize(step)


def api(fn, *args, retries=3, **kw):
    """Вызов pybit с повтором при сетевых ошибках / rate limit."""
    for i in range(retries):
        try:
            return fn(*args, **kw)
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            # ошибки "ничего не изменилось" — не ошибки
            if "110043" in msg or "leverage not modified" in msg.lower():
                return None
            if i == retries - 1:
                raise
            log.warning("API ошибка (%s), повтор…", msg[:160])
            time.sleep(1.5 * (i + 1))


# ---------------------------------------------------------------- market data

def load_instruments(s):
    out, cursor = {}, None
    while True:
        kw = {"category": CAT, "limit": 1000}
        if cursor:
            kw["cursor"] = cursor
        r = api(s.get_instruments_info, **kw)["result"]
        for x in r["list"]:
            if x.get("quoteCoin") != "USDT" or x.get("status") != "Trading":
                continue
            if x.get("contractType") != "LinearPerpetual":
                continue
            lot = x["lotSizeFilter"]
            out[x["symbol"]] = {
                "tick": D(x["priceFilter"]["tickSize"]),
                "qty_step": D(lot["qtyStep"]),
                "min_qty": D(lot["minOrderQty"]),
                "min_notional": D(lot.get("minNotionalValue") or "5"),
                "max_lev": float(x["leverageFilter"]["maxLeverage"]),
            }
        cursor = r.get("nextPageCursor")
        if not cursor:
            break
    return out


def analyze(kl, a):
    """kl — свечи Bybit от старой к новой: [start, open, high, low, close, volume, turnover]."""
    if len(kl) < 5:
        return None
    o = [float(k[1]) for k in kl]
    h = [float(k[2]) for k in kl]
    l = [float(k[3]) for k in kl]
    c = [float(k[4]) for k in kl]
    tv = [float(k[6]) for k in kl]
    n = len(kl)
    vol1m = (max(h[-2:]) - min(l[-2:])) / o[-2] * 100
    atr = sum((h[i] - l[i]) / o[i] * 100 for i in range(n)) / n
    path = sum(abs(c[i] - c[i - 1]) for i in range(1, n))
    er = abs(c[-1] - c[0]) / path if path > 0 else 1.0
    price = c[-1]
    lower = min(l) * (1 - a.pad / 100)
    upper = max(h) * (1 + a.pad / 100)
    width = (upper - lower) / price * 100
    step_pct = max(a.fee * 2 * 3, atr / 2)
    grids = max(2, min(a.max_levels, int(width / step_pct)))
    return {
        "price": price, "vol1m": vol1m, "atr": atr, "er": er, "turnover": sum(tv),
        "score": vol1m * (1 - er), "lower": lower, "upper": upper, "grids": grids,
        "step_pct": width / grids,
    }


def klines(s, sym, n):
    r = api(s.get_kline, category=CAT, symbol=sym, interval="1", limit=n)
    return list(reversed(r["result"]["list"]))


def swing_stats(kl, th):
    """Зигзаг по 1m свечам (от старой к новой): сколько полных движений вверх/вниз не меньше th %%.
    Возвращает (число движений, средняя амплитуда %%, диапазон за окно %%, трендовость ER) или None."""
    if len(kl) < 10:
        return None
    h = [float(k[2]) for k in kl]
    l = [float(k[3]) for k in kl]
    c = [float(k[4]) for k in kl]
    k = th / 100
    legs, d, hi, lo = [], 0, c[0], c[0]
    for i in range(1, len(kl)):
        if d == 0:
            if h[i] >= c[0] * (1 + k):
                d, hi, lo = 1, h[i], c[0]
            elif l[i] <= c[0] * (1 - k):
                d, lo, hi = -1, l[i], c[0]
        elif d == 1:
            if h[i] > hi:
                hi = h[i]
            elif l[i] <= hi * (1 - k):
                legs.append((hi - lo) / lo * 100)
                d, lo = -1, l[i]
        else:
            if l[i] < lo:
                lo = l[i]
            elif h[i] >= lo * (1 + k):
                legs.append((hi - lo) / lo * 100)
                d, hi = 1, h[i]
    path = sum(abs(c[i] - c[i - 1]) for i in range(1, len(c)))
    er = abs(c[-1] - c[0]) / path if path > 0 else 1.0
    rng = (max(h) - min(l)) / min(l) * 100
    return len(legs), (sum(legs) / len(legs) if legs else 0.0), rng, er


def run_scan(market, inst, th, min_turnover=5e6):
    """Самые «качающиеся» USDT-перпетуалы за последние 30 минут: больше всего ходов вверх-вниз."""
    web.SCAN.update(running=True, error="")
    try:
        tick = api(market.get_tickers, category=CAT)["result"]["list"]
        syms = [(t["symbol"], float(t.get("turnover24h") or 0)) for t in tick
                if t["symbol"] in inst and float(t.get("turnover24h") or 0) >= min_turnover]

        def one(item):
            sym, tv = item
            try:
                st = swing_stats(klines(market, sym, 31), th)
            except Exception:  # noqa: BLE001
                return None
            if not st or st[0] == 0:
                return None
            n, avg, rng, er = st
            return {"symbol": sym, "swings": n, "avg": avg, "range": rng, "er": er, "turnover": tv,
                    "score": n * avg * (1 - min(er, 0.8))}

        with ThreadPoolExecutor(max_workers=4) as ex:
            rows = [r for r in ex.map(one, syms) if r]
        rows.sort(key=lambda r: (r["score"], r["swings"]), reverse=True)
        web.SCAN.update(rows=rows[:25], time=time.time(), checked=len(syms), th=th)
        log.info("Скан 30 хв: %d монет, %d з рухами ≥ %g%%, топ: %s", len(syms), len(rows), th,
                 ", ".join(r["symbol"] for r in rows[:5]))
    except Exception as e:  # noqa: BLE001
        log.error("Скан не вдався: %s", e)
        web.SCAN.update(error=str(e)[:200])
    finally:
        web.SCAN["running"] = False


def positions(s, sym):
    """Все открытые ноги позиции: [(сторона, размер, positionIdx)]. В Hedge их может быть две."""
    r = api(s.get_positions, category=CAT, symbol=sym)
    out = []
    for p in r["result"]["list"]:
        size = D(p.get("size") or 0)
        if size > 0:
            out.append((p["side"], size, int(p.get("positionIdx") or 0)))
    return out


def position(s, sym):
    """Первая открытая нога (сторона, размер, positionIdx) или (None, 0, 0)."""
    legs = positions(s, sym)
    return legs[0] if legs else (None, D(0), 0)


def is_hedge(s, sym):
    """Режим позиций монеты: в Hedge Bybit отдаёт две записи с positionIdx 1 и 2."""
    r = api(s.get_positions, category=CAT, symbol=sym)
    return any(int(p.get("positionIdx") or 0) in (1, 2) for p in r["result"]["list"])


def chase_flat(s, sym, ins, a, timeout):
    """Закрыть позицию ТОЛЬКО лимитками с догоном (без маркета).

    Сначала мейкер-лимитка у лучшей цены (PostOnly), через --chase-sec снимаем и
    переставляем к новой цене. После --chase-tries попыток — быстрая лимитка через спред
    (IOC, цена ограничена --chase-slip тиками). Повтор, пока позиция не станет 0.
    """
    tick = ins["tick"]
    t_end = time.time() + timeout
    tries = 0
    while time.time() < t_end:
        side, size, idx = position(s, sym)
        if size <= 0:
            return True
        close_side = "Sell" if side == "Buy" else "Buy"
        ob = api(s.get_orderbook, category=CAT, symbol=sym, limit=1)["result"]
        bid, ask = D(ob["b"][0][0]), D(ob["a"][0][0])
        if tries < a.chase_tries:
            if close_side == "Sell":
                px = ask - tick if ask - tick > bid else ask
            else:
                px = bid + tick if bid + tick < ask else bid
            tif = "PostOnly"
        else:
            px = bid - tick * a.chase_slip if close_side == "Sell" else ask + tick * a.chase_slip
            tif = "IOC"
        try:        # закриваємо тільки в плюс: не гірше середньої ціни входу ноги + запас на комісію
            for pp in api(s.get_positions, category=CAT, symbol=sym)["result"]["list"]:
                if int(pp.get("positionIdx") or 0) == idx and D(pp.get("size") or 0) > 0 and float(pp.get("avgPrice") or 0) > 0:
                    avg = D(pp["avgPrice"])
                    if close_side == "Sell":
                        px = max(px, (avg * D("1.0008") / tick).to_integral_value(rounding="ROUND_UP") * tick)
                    else:
                        px = min(px, (avg * D("0.9992") / tick).to_integral_value(rounding="ROUND_DOWN") * tick)
        except Exception:  # noqa: BLE001
            pass
        tries += 1
        try:
            r = api(s.place_order, category=CAT, symbol=sym, side=close_side, orderType="Limit",
                    qty=str(size), price=str(px), timeInForce=tif, reduceOnly=True, positionIdx=idx)
            oid = r["result"]["orderId"]
        except Exception as e:  # noqa: BLE001
            log.warning("%s: лимитка закрытия не встала (%s), повтор", sym, str(e)[:120])
            time.sleep(0.5)
            continue
        log.info("%s: закрываю %s %s лимиткой %s @ %s (попытка %d)", sym, close_side, size, tif, px, tries)
        if tif == "PostOnly":
            time.sleep(a.chase_sec)
            try:
                s.cancel_order(category=CAT, symbol=sym, orderId=oid)
            except Exception:  # noqa: BLE001
                pass  # уже исполнена или отклонена
        else:
            time.sleep(0.3)
    return position(s, sym)[1] <= 0


class Grid:
    """Нейтральная сетка, которая идёт за ценой. Только лимитные ордера."""

    def __init__(self, s, a, cand, ins):
        self.s, self.a, self.ins = s, a, ins
        self.sym = cand["symbol"]
        self.n = cand["grids"]
        self.tick = ins["tick"]
        price = D(cand["price"])
        self.lev = min(a.leverage, ins["max_lev"])
        # настройки сетки: от нейросети (cfg) или обычные из BOT_ARGS
        cfg = cand.get("cfg") or {}
        self.cfg = cfg
        self.geo = bool(cfg.get("geo", 0))                 # геометрическая: равный шаг в %
        self.lotk = float(cfg.get("lotk", a.lotk))         # рост лота на каждый уровень от цены
        self.shift_steps = float(cfg.get("shift", a.shift_steps))
        self.hold = float(cfg.get("hold", a.max_minutes))
        self.budget = a.budget * float(cand.get("size", 1.0))
        if cfg.get("stop") is not None:                    # стоп в % от объёма позиции
            self.stop_usdt = self.budget * self.lev * float(cfg["stop"]) / 100
        else:
            self.stop_usdt = self.budget * a.max_loss / 100 if a.max_loss > 0 else None
        # тейк-профит сетки от нейросети (% от объёма); иначе — --tp-usdt
        self.tp_usdt = (self.budget * self.lev * float(cfg["tp"]) / 100 if cfg.get("tp")
                        else (a.tp_usdt if a.tp_usdt > 0 else None))
        if not cfg.get("tp") and getattr(a, "tp_pct", 0) > 0:      # швидкий тейк: % від маржі сітки
            self.tp_usdt = self.budget * a.tp_pct / 100
        lo, hi = float(cand["lower"]), float(cand["upper"])
        if getattr(a, "fixed_step", 0) > 0:
            # фиксированная сетка: 2 ордера Buy ниже и 2 Sell выше цены, шаг fixed_step %, дальний лот в 2 раза больше ближнего
            self.n, self.geo, self.lotk, cfg = 4, False, 2.0, {}
            k = a.fixed_step / 100
            lo, hi = float(price) * (1 - 2 * k), float(price) * (1 + 2 * k)
        wm = float(cfg.get("wmult", 1.0))
        if wm != 1.0:
            mid = (lo + hi) / 2
            lo, hi = max(mid - (mid - lo) * wm, mid * 0.5), mid + (hi - mid) * wm
        # объём всей сетки = маржа × плечо; максимум позиции в одну сторону — столько же
        self.total = D(self.budget) * D(self.lev) / price
        self.qty = round_step(self.total / D(self.n), ins["qty_step"])     # средний лот (для показа)
        def qmin(n, k):
            w = [k ** abs(i - n // 2) for i in range(n + 1) if i != n // 2]
            return round_step(self.total * D(min(w) / sum(w)), ins["qty_step"])
        small = lambda q: q < ins["min_qty"] or q * price < ins["min_notional"]  # noqa: E731
        # лоты растут от цены (--lotk): если ближний лот выходит меньше минимума биржи — меньше уровней
        while self.lotk > 1 and small(qmin(self.n, self.lotk)) and self.n > 6:
            self.n -= 1
        q_min = qmin(self.n, self.lotk)
        if small(q_min):
            raise ValueError(f"{self.sym}: маржи мало для {self.n} уровней "
                             f"(лот {q_min} < min {ins['min_qty']} или < {ins['min_notional']}$)")
        self.max_pos = float(self.total)
        self.set_levels(lo, hi)
        self.lvl_qty = {}   # уровень -> лот
        self.want_qty = {}  # уровень -> лот встречного ордера (= исполненный объём)
        self.want = {}      # уровень -> (сторона, positionIdx): что должно стоять
        self.live = {}      # orderId -> (уровень, сторона, positionIdx, лот)
        self.hedge = False  # режим Hedge: лонг через positionIdx=1, шорт через 2
        self.long, self.lavg = 0.0, 0.0
        self.short, self.savg = 0.0, 0.0
        self.realized = 0.0
        self.fills = 0
        self.shifts = 0
        self.t0 = time.time()
        self.out_since = None
        self.price = float(price)
        self.er_checked = 0.0
        self.closing = ""
        self.nn = cand.get("nn")
        self.notional = float(self.total) * float(price)
        self.nn_checked = time.time()
        self.nn_bad = 0                 # сколько минут подряд сеть ждёт минус дальше
        self.nn_live = None             # последняя переоценка сетки нейросетью
        self.resets = 0                 # сколько раз позиция закрыта в плюс на откате
        self.trail_peak = 0.0           # пик прибыли позиции (% объёма), когда трейлинг включён

    # --- уровни
    def set_levels(self, lo, hi):
        if self.geo:
            r = (D(hi) / D(lo)) ** (D(1) / D(self.n))
            self.levels = [round_step(D(lo) * r ** i, self.tick, ROUND_HALF_UP) for i in range(self.n + 1)]
        else:
            step = (D(hi) - D(lo)) / D(self.n)
            self.levels = [round_step(D(lo) + i * step, self.tick, ROUND_HALF_UP) for i in range(self.n + 1)]
        self.lower, self.upper = float(self.levels[0]), float(self.levels[-1])
        self.step_price = float(self.levels[-1] - self.levels[0]) / self.n

    def layout(self, price):
        """Buy ниже цены, Sell выше, уровень у цены пустой.
        Hedge: ближайшие к цене уровни сначала закрывают уже открытую ногу
        (Buy закрывает шорт, Sell закрывает лонг), остальные открывают новую."""
        empty = min(range(self.n + 1), key=lambda i: abs(float(self.levels[i]) - price))
        self.want = {}
        self.want_qty = {}
        # лоты: растут в lotk раз на каждый уровень от цены (1.0 = все равные)
        wts = {i: self.lotk ** abs(i - empty) for i in range(self.n + 1) if i != empty}
        tot = sum(wts.values())
        self.lvl_qty = {i: max(self.ins["min_qty"], round_step(self.total * D(w / tot), self.ins["qty_step"]))
                        for i, w in wts.items()}
        rem_short = self.short if self.hedge else 0.0
        rem_long = self.long if self.hedge else 0.0
        for i in range(empty - 1, -1, -1):          # вниз от цены
            if not self.hedge:
                self.want[i] = ("Buy", 0)
            elif rem_short > 1e-12:
                self.want[i] = ("Buy", 2)
                rem_short -= float(self.lvl_qty[i])
            else:
                self.want[i] = ("Buy", 1)
        for i in range(empty + 1, self.n + 1):      # вверх от цены
            if not self.hedge:
                self.want[i] = ("Sell", 0)
            elif rem_long > 1e-12:
                self.want[i] = ("Sell", 1)
                rem_long -= float(self.lvl_qty[i])
            else:
                self.want[i] = ("Sell", 2)

    @staticmethod
    def closes(side, idx):
        """Ордер закрывает ногу в Hedge: Sell по лонгу (1) или Buy по шорту (2)."""
        return (side == "Sell" and idx == 1) or (side == "Buy" and idx == 2)

    @property
    def net(self):
        return self.long - self.short

    # --- учёт позиции и прибыли
    def book(self, side, idx, px, qty):
        """Учёт исполнения. One-Way: одна нетто-позиция; Hedge: лонг и шорт отдельно."""
        self.realized -= self.a.fee / 100 * px * qty
        if idx == 1 or (idx == 0 and side == "Buy" and self.short == 0) or (idx == 0 and side == "Sell" and self.long > 0):
            leg = "long"
        else:
            leg = "short"
        opening = (side == "Buy") == (leg == "long")
        if leg == "long":
            if opening:
                self.lavg = (self.lavg * self.long + px * qty) / (self.long + qty)
                self.long += qty
            else:
                c = min(qty, self.long)
                self.realized += (px - self.lavg) * c
                self.long -= c
                rest = qty - c
                if self.long <= 1e-12:
                    self.long, self.lavg = 0.0, 0.0
                if rest > 1e-12 and idx == 0:          # One-Way: переворот в шорт
                    self.short, self.savg = rest, px
        else:
            if opening:
                self.savg = (self.savg * self.short + px * qty) / (self.short + qty)
                self.short += qty
            else:
                c = min(qty, self.short)
                self.realized += (self.savg - px) * c
                self.short -= c
                rest = qty - c
                if self.short <= 1e-12:
                    self.short, self.savg = 0.0, 0.0
                if rest > 1e-12 and idx == 0:          # One-Way: переворот в лонг
                    self.long, self.lavg = rest, px

    def pnl(self):
        return self.realized + (self.price - self.lavg) * self.long + (self.savg - self.price) * self.short

    def publish(self):
        web.set_grid(self.sym, {
            "symbol": self.sym, "lower": self.lower, "upper": self.upper, "levels": self.n,
            "step_pct": self.step_price / ((self.lower + self.upper) / 2) * 100, "qty": str(self.qty),
            "open_orders": len(self.live), "fills": self.fills, "profit": self.pnl(),
            "net": (f"L {self.long:g} / S {self.short:g}" if self.hedge else self.net), "shifts": self.shifts, "started": self.t0, "closing": self.closing,
            "budget": self.budget})

    # --- ордера
    def order_qty(self, i):
        return self.want_qty.get(i) or self.lvl_qty.get(i) or self.qty

    def can_place(self, side, idx, q):
        """Не даём позиции вырасти больше маржи × плечо, даже если сетка ушла за ценой."""
        q = float(q)
        if self.hedge:
            if self.closes(side, idx):
                return True
            same = sum(float(qq) for _, sd, ix, qq in self.live.values() if sd == side and ix == idx)
            cur = self.long if idx == 1 else self.short
            return cur + same + q <= self.max_pos * 1.0001
        same = sum(float(qq) for _, sd, _ix, qq in self.live.values() if sd == side)
        proj = (self.net if side == "Buy" else -self.net) + same + q
        return proj <= self.max_pos * 1.0001

    def place(self, i, side, idx):
        if self.a.dry:
            return
        kw = {}
        q = self.order_qty(i)
        if self.closes(side, idx):
            kw["reduceOnly"] = True
            # позиция на бирже обновляется с задержкой после исполнения: ждём, пока нога появится,
            # и не ставим закрывающий лот больше её размера (иначе 110017 и ордер превращался в открытие шорта)
            leg = 0.0
            for _ in range(4):
                leg = sum(float(sz) for _sd, sz, ix in positions(self.s, self.sym) if ix == idx)
                if leg > 0:
                    break
                time.sleep(0.7)
            if leg <= 0:
                self.want[i] = (side, 2 if side == "Sell" else 1)   # закрывать нечего — уровень на открытие
                return
            q = min(D(q), round_step(D(leg), self.ins["qty_step"]))
            if q < self.ins["min_qty"]:
                return
        try:
            r = api(self.s.place_order, category=CAT, symbol=self.sym, side=side, orderType="Limit",
                    qty=str(q), price=str(self.levels[i]),
                    timeInForce="PostOnly" if getattr(self.a, "postonly", False) else "GTC", positionIdx=idx, **kw)
            self.live[r["result"]["orderId"]] = (i, side, idx, q)
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            if self.closes(side, idx) and ("110017" in msg or "reduce" in msg.lower()):
                # закрывать нечего (нога уже 0) — уровень переводим на открытие
                self.want[i] = (side, 2 if side == "Sell" else 1)
                return
            log.error("%s: не удалось поставить %s @ %s: %s", self.sym, side, self.levels[i], msg)

    def refill(self):
        """Поставить всё, чего не хватает в сетке (после исполнения, сдвига, снятия)."""
        placed = {v[0] for v in self.live.values()}
        # ближние к цене уровни — первыми: если упёрлись в лимит позиции, ждут дальние, а не ближние
        order = sorted(self.want.items(), key=lambda kv: abs(float(self.levels[kv[0]]) - self.price))
        for i, (side, idx) in order:
            if i not in placed and self.can_place(side, idx, self.order_qty(i)):
                self.place(i, side, idx)

    def order_info(self, oid):
        r = api(self.s.get_order_history, category=CAT, symbol=self.sym, orderId=oid)
        lst = r["result"]["list"]
        return lst[0] if lst else None

    def on_done(self, oid, info):
        """Ордер сетки ушёл из открытых: исполнен -> встречный на соседний уровень."""
        i, side, idx, _q = self.live.pop(oid)
        st = info["orderStatus"]
        done = float(info.get("cumExecQty") or 0)
        if done > 0:
            self.book(side, idx, float(info.get("avgPrice") or self.levels[i]), done)
        if st == "Filled":
            self.fills += 1
            # уровень освобождается, только если там всё ещё ждал этот ордер: если за ту же секунду
            # исполнился соседний и уже поставил сюда встречный, его не трогаем
            if self.want.get(i) == (side, idx):
                self.want.pop(i, None)
                self.want_qty.pop(i, None)
            # встречная лимитка на соседний уровень, по той же ноге (positionIdx), тем же объёмом
            filled = round_step(done, self.ins["qty_step"]) if done > 0 else self.order_qty(i)
            if side == "Buy" and i + 1 <= self.n:
                self.want[i + 1] = ("Sell", idx)
                self.want_qty[i + 1] = filled
            elif side == "Sell" and i - 1 >= 0:
                self.want[i - 1] = ("Buy", idx)
                self.want_qty[i - 1] = filled
            pos = f"L {self.long:g} / S {self.short:g}" if self.hedge else f"{self.net:g}"
            log.info("%s: исполнен %s @ %s | позиция %s | PnL≈%.3f$",
                     self.sym, side, self.levels[i], pos, self.pnl())

    def sync(self):
        r = api(self.s.get_open_orders, category=CAT, symbol=self.sym, limit=50)
        open_ids = {o["orderId"] for o in r["result"]["list"]}
        for oid in [x for x in self.live if x not in open_ids]:
            info = self.order_info(oid)
            if info is not None:
                self.on_done(oid, info)
        self.refill()
        self.publish()

    def cancel_grid(self):
        api(self.s.cancel_all_orders, category=CAT, symbol=self.sym)
        for oid in list(self.live):
            info = None
            try:
                info = self.order_info(oid)
            except Exception:  # noqa: BLE001
                pass
            if info:
                self.on_done(oid, info)
            else:
                self.live.pop(oid, None)

    def last_price(self):
        t = api(self.s.get_tickers, category=CAT, symbol=self.sym)["result"]["list"][0]
        self.price = float(t["lastPrice"])
        return self.price

    def follow(self, price):
        """Цена ушла за край сетки -> перестроить сетку той же ширины вокруг цены."""
        if getattr(self.a, "fixed_step", 0) > 0:
            # фиксированная сетка: всегда 2 Buy ниже и 2 Sell выше цены — перецентровка, когда цена ушла
            # от центра больше чем на пол-шага
            k = self.a.fixed_step / 100
            center = float(self.levels[2])
            if abs(price - center) / center < k * 0.5 or time.time() - getattr(self, "recentered", 0) < 5:
                return
            self.recentered = time.time()
            self.cancel_grid()
            self.set_levels(price * (1 - 2 * k), price * (1 + 2 * k))
            self.layout(price)
            self.shifts += 1
            log.info("%s: перецентровка 2+2 (%d): %s … %s", self.sym, self.shifts, self.lower, self.upper)
            self.refill()
            return
        edge = self.step_price * self.shift_steps
        if self.lower - edge <= price <= self.upper + edge:
            self.out_since = None
            return
        if self.out_since is None:
            self.out_since = time.time()
        if time.time() - self.out_since < self.a.shift_sec:
            return
        half = (self.upper - self.lower) / 2
        self.cancel_grid()
        self.set_levels(price - half, price + half)
        self.layout(price)
        self.shifts += 1
        self.out_since = None
        log.info("%s: сетка пошла за ценой (сдвиг %d): %s … %s", self.sym, self.shifts, self.lower, self.upper)
        self.refill()

    # --- запуск / выход
    def start(self, price):
        if not self.a.dry:
            self.hedge = is_hedge(self.s, self.sym)
            log.info("%s: режим позиций %s", self.sym, "Hedge" if self.hedge else "One-Way")
        self.layout(price)
        log.info("СЕТКА %s: %s … %s, уровней %d, шаг %.3f%%, лот ~%s, маржа %.2f$, плечо %sx%s",
                 self.sym, self.lower, self.upper, self.n, self.step_price / price * 100, self.qty, self.budget, self.lev, "")
        if self.a.dry:
            for i, (side, idx) in sorted(self.want.items()):
                log.info("  [dry] %s %s @ %s", side, self.order_qty(i), self.levels[i])
            return
        api(self.s.set_leverage, category=CAT, symbol=self.sym,
            buyLeverage=str(self.lev), sellLeverage=str(self.lev))
        api(self.s.cancel_all_orders, category=CAT, symbol=self.sym)
        self.refill()
        log.info("%s: поставлено %d ордеров", self.sym, len(self.live))
        self.publish()

    def pos_take(self, price):
        """Трейлинг-тейк позиции: когда набранная позиция в плюсе ≥ --pos-tp %% объёма, включается трейлинг;
        как только прибыль откатилась от пика на --trail-pull %%, позицию закрываем мейкер-лимитками
        и ставим сетку заново вокруг цены."""
        a = self.a
        if a.pos_tp <= 0 or self.closing:
            return
        held = self.long + self.short
        lvl = float(self.total) / max(self.n, 1)
        if held < a.pos_tp_levels * lvl:
            self.trail_peak = 0.0
            return
        upnl = (price - self.lavg) * self.long + (self.savg - price) * self.short
        avg = (self.lavg * self.long + self.savg * self.short) / held
        pct = upnl / (held * avg) * 100
        if pct >= a.pos_tp:
            self.trail_peak = max(self.trail_peak, pct)
        if self.trail_peak <= 0 or pct > self.trail_peak - a.trail_pull:
            return
        self.trail_peak = 0.0
        log.info("%s: ТРЕЙЛИНГ — позиция %g в плюсе %+.3f$ (пик откатился), фиксирую и ставлю сетку заново",
                 self.sym, held, upnl)
        self.cancel_grid()
        if not a.dry and not chase_flat(self.s, self.sym, self.ins, a, a.close_timeout):
            log.warning("%s: позиция закрылась не до конца — продолжаю сеткой", self.sym)
        legs = positions(self.s, self.sym) if not a.dry else []
        self.book("Sell" if self.long else "Buy", 1 if self.long and self.hedge else (2 if self.hedge else 0),
                  price, held - sum(float(q) for _sd, q, _i in legs))
        half = (self.upper - self.lower) / 2
        self.set_levels(price - half, price + half)
        self.layout(price)
        self.resets += 1
        log.info("%s: сетка заново: %s … %s, PnL сетки≈%.3f$", self.sym, self.lower, self.upper, self.pnl())
        self.refill()

    def check_exit(self, price):
        if (time.time() - self.t0) / 60 >= self.hold:
            return "истекло время"
        pnl = self.pnl()
        if self.tp_usdt and pnl >= self.tp_usdt:
            return f"тейк-профит {pnl:.2f}$"
        if False and self.a.exit_er > 0 and time.time() - self.er_checked > 30:
            self.er_checked = time.time()
            m = analyze(klines(self.s, self.sym, self.a.window + 1), self.a)
            if m and m["er"] > self.a.exit_er:
                return f"тренд (ER={m['er']:.2f})"
        return None

    def close(self, reason, timeout=None):
        """Снять сетку и закрыть позицию лимитками с догоном. True, если позиция закрыта."""
        if not self.closing:
            log.info("%s: ЗАКРЫТИЕ — %s", self.sym, reason)
        self.closing = reason
        self.publish()
        if self.a.dry:
            return True
        self.cancel_grid()
        ok = chase_flat(self.s, self.sym, self.ins, self.a, timeout or self.a.close_timeout)
        if not ok:
            log.error("%s: позиция ещё не закрыта, продолжаю догон лимитками", self.sym)
            return False
        log.info("%s: закрыто. Исполнений %d, сдвигов %d, PnL≈%.3f$", self.sym, self.fills, self.shifts, self.pnl())
        if not self.a.dry:
            day_pnl(self.pnl())
        if BRAIN and self.nn and self.notional > 0:
            pnl = self.pnl() - self.a.fee / 100 * abs(self.net) * self.price
            BRAIN.add_real(self.nn["feats"], pnl / self.notional * 100, self.nn.get("pred"), self.sym)
            log.info("%s: результат записан в обучение нейросети (%+.3f%% от объёма)", self.sym, pnl / self.notional * 100)
        with web.LOCK:
            web.STATUS["history"].append({"time": time.strftime("%d.%m %H:%M UTC", time.gmtime()), "symbol": self.sym,
                                          "fills": self.fills, "profit": self.pnl(), "reason": reason})
            web.STATUS["history"] = web.STATUS["history"][-100:]
            web.STATUS["grids"].pop(self.sym, None)
        return True

    def has_position(self):
        """Есть ли уже позиция или ордера на этой монете (например, от другого бота на счёте)."""
        if positions(self.s, self.sym):
            return True
        o = api(self.s.get_open_orders, category=CAT, symbol=self.sym, limit=1)
        return bool(o["result"]["list"])


# ---------------------------------------------------------------- main

def normalize_args(text, parser):
    """BOT_ARGS из переменной Railway: понимает 'budget 15', '—budget 15', 'budget=15', 'tp-usdt 1'."""
    known = {o.lstrip("-") for act in parser._actions for o in act.option_strings}
    text = text.replace("—", "--").replace("–", "--").replace("−", "-")
    out = []
    for tok in shlex.split(text):
        name, eq, val = tok.lstrip("-").partition("=")
        name = name.replace("_", "-").lower()
        if name in known:
            out.append("--" + name)
            if eq:
                out.append(val)
        else:
            out.append(tok.replace(",", "."))   # 15,5 -> 15.5
    return out


def check_access(s, a):
    """Проверка, что Bybit доступен с этого сервера и ключи рабочие. Возвращает текст ошибки или ''."""
    try:
        s.get_server_time()
    except Exception as e:  # noqa: BLE001
        return ("Bybit недоступен с этого сервера: %s\n"
                "Скорее всего IP облака заблокирован Bybit (403). Задай переменную HTTPS_PROXY "
                "(http:// или socks5:// прокси в разрешённой стране) или смени регион Railway." % e)
    if a.dry:
        return ""
    try:
        bal = balance(s)
        log.info("Ключи OK, баланс USDT: %s", bal)
    except Exception as e:  # noqa: BLE001
        return "Ключи не работают: %s (проверь ключ, права Contract trade, привязку IP, testnet/mainnet)" % e
    return ""


def balance(s):
    r = s.get_wallet_balance(accountType="UNIFIED", coin="USDT")
    coins = r["result"]["list"][0]["coin"]
    bal = float(next((c.get("walletBalance") for c in coins if c["coin"] == "USDT"), 0) or 0)
    web.update(balance=bal)
    return bal


def available(s):
    """Свободный баланс счёта (USDT), который ещё можно занять под маржу — с учётом других ботов на счёте."""
    r = s.get_wallet_balance(accountType="UNIFIED", coin="USDT")
    acc = r["result"]["list"][0]
    v = acc.get("totalAvailableBalance")
    if v in (None, ""):
        coins = acc.get("coin") or []
        c = next((c for c in coins if c["coin"] == "USDT"), {})
        v = c.get("availableToWithdraw") or c.get("walletBalance") or 0
    return float(v or 0)


DAY_FILE = os.path.join(os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "/data"), "day_pnl.json")


def day_pnl(add=None):
    """PnL закрытых сеток за текущие сутки UTC (хранится на диске — переживает перезапуск)."""
    today = time.strftime("%Y-%m-%d", time.gmtime())
    try:
        with open(DAY_FILE) as f:
            d = json.load(f)
    except Exception:  # noqa: BLE001
        d = {}
    if d.get("date") != today:
        d = {"date": today, "pnl": 0.0, "n": 0}
    if add is not None:
        d["pnl"] = float(d["pnl"]) + float(add)
        d["n"] = int(d.get("n", 0)) + 1
        try:
            os.makedirs(os.path.dirname(DAY_FILE), exist_ok=True)
            with open(DAY_FILE, "w") as f:
                json.dump(d, f)
        except Exception as e:  # noqa: BLE001
            log.warning("PnL за сутки не сохранился: %s", e)
    web.update(day_pnl=d["pnl"])
    return d["pnl"]


def pause_wait(sec):
    """Ждать sec секунд, но выйти сразу, если нажали «Стоп»."""
    end = time.time() + sec
    while time.time() < end and not web.CONTROL["paused"]:
        time.sleep(1)


def wait_forever(msg):
    """Фатальная ошибка: не выходим (иначе пропадёт страница), показываем её и ждём."""
    log.error(msg)
    web.update(error=msg, state="остановлен — нужна правка настроек")
    while True:
        time.sleep(3600)


def params_ns(base):
    """Параметры из страницы поверх настроек по умолчанию."""
    ns = argparse.Namespace(**vars(base))
    pr = web.PARAMS
    ns.max_levels = int(pr["levels"])
    ns.pos_tp = float(pr["pos_tp"])
    ns.trail_pull = float(pr["trail_pull"])
    ns.max_loss = 0.0                    # стопа немає: закриваємо тільки в плюс
    ns.tp_pct = float(pr["tp_pct"])
    ns.lotk = float(pr["lotk"])
    ns.deposit_pct = float(pr["deposit_pct"])
    ns.leverage = float(pr["leverage"])          # плече з сторінки (1–100)
    ns.width_pct = float(pr["width_pct"])
    ns.postonly = False
    if int(pr.get("ultra", 0)):
        # УЛЬТРА: вузька сітка, швидкий тейк, ордери тільки PostOnly (мейкер ~0.02%, без тейкера), без трейлінгу
        ns.max_levels, ns.width_pct, ns.lotk = 4, 0.8, 1.0
        ns.tp_pct, ns.pos_tp = 1.5, 0.0
        ns.postonly = True
        ns.fee = 0.02
        if int(pr["ultra"]) == 2:
            # ТУРБО (як у Щукіні): 2 рівні, крок 0.3% — мікро-тейк ~+0.26% після комісії, миттєве перевиставлення
            ns.max_levels, ns.width_pct, ns.tp_pct = 2, 0.3, 0.8
    ns.budget = 1.0                      # маржа сетки задаётся ниже через size (в $)
    return ns


def main():
    p = argparse.ArgumentParser(description="Bybit: ручная сетка с трейлингом")
    p.add_argument("--testnet", action="store_true", help="учебный счёт (по умолчанию реальный)")
    p.add_argument("--dry", action="store_true", help="без ордеров, только показать план")
    p.add_argument("--max-minutes", type=float, default=1e9, help="макс. жизнь сетки, мин (по умолчанию без лимита)")
    p.add_argument("--pos-tp-levels", type=float, default=2, help="трейлинг: позиция не меньше N уровней")
    p.add_argument("--poll", type=float, default=1, help="опрос ордеров, сек")
    p.add_argument("--shift-steps", type=float, default=1.5, help="сдвиг, когда цена дальше края на N шагов")
    p.add_argument("--shift-sec", type=float, default=90)
    p.add_argument("--chase-sec", type=float, default=1.5, help="сколько ждать мейкер-лимитку перед перестановкой")
    p.add_argument("--chase-tries", type=int, default=10**9, help="мейкер-попыток, потом быстрая лимитка через спред")
    p.add_argument("--chase-slip", type=int, default=5, help="быстрая лимитка: макс. тиков за лучшей ценой")
    p.add_argument("--close-timeout", type=float, default=120, help="сек на одну серию догона")
    p.add_argument("--fee", type=float, default=0.055, help="комиссия, %%")
    p.add_argument("--pad", type=float, default=0.3)
    p.add_argument("--window", type=int, default=15)
    p.add_argument("--exit-er", type=float, default=0)
    p.add_argument("--tp-usdt", type=float, default=0)
    p.add_argument("--term-timeout", type=float, default=25, help="сек на догон при остановке сервиса")
    p.add_argument("--keep-on-exit", action="store_true", help="Ctrl+C не закрывает сетку")
    argv = sys.argv[1:] or normalize_args(os.getenv("BOT_ARGS", ""), p)
    base, unknown = p.parse_known_args(argv)
    base.leverage = float(web.PARAMS["leverage"])
    base.fixed_step = 0
    base.nn = base.ai = False

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S",
                        stream=sys.stdout, force=True)
    load_env()
    web.start()
    if unknown:
        log.warning("BOT_ARGS: не понял и пропускаю: %s", " ".join(unknown))
    if os.getenv("BYBIT_ENV", "").lower() == "testnet":
        base.testnet = True
    live = not base.testnet
    web.update(mode=("РЕАЛЬНЫЙ СЧЁТ" if live else "TESTNET") + (" · dry-run" if base.dry else ""),
               leverage=base.leverage, state="проверка доступа")

    key, sec = os.getenv("BYBIT_API_KEY"), os.getenv("BYBIT_API_SECRET")
    if not base.dry and not (key and sec):
        wait_forever("Нет ключей: добавь в Railway → Variables переменные BYBIT_API_KEY и BYBIT_API_SECRET")

    def _term(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, _term)

    s = HTTP(testnet=not live, api_key=key, api_secret=sec)
    log.info("Режим: %s%s | плечо %sx (задаётся на странице) | ручное управление", "РЕАЛЬНЫЙ СЧЁТ" if live else "TESTNET",
             " (dry-run)" if base.dry else "", base.leverage)
    err = check_access(s, base)
    if err:
        wait_forever(err)
    inst = load_instruments(s)
    log.info("Инструментов: %d", len(inst))

    market = HTTP(testnet=False)         # публичные свечи, ключи не нужны

    def _scan():
        if not web.SCAN["running"]:
            threading.Thread(target=run_scan, args=(market, inst, float(web.PARAMS["swing_pct"])), daemon=True).start()
    web.SCAN_FN = _scan

    run_turbo(s, inst, market, base)


# ---------------------------------------------------------------- ТУРБО: пари лімиток, закриття ТІЛЬКИ в плюс

OFF_PCT = 0.03        # вхідна лімітка стоїть на 0.03% глибше найкращої ціни
DRIFT_PCT = 0.06      # вхідну лімітку перевиставляємо, якщо ціна пішла від неї далі ніж на 0.06%
TOP_N = 10


def _cancel(s, sym, oid):
    try:
        s.cancel_order(category=CAT, symbol=sym, orderId=oid)
    except Exception:  # noqa: BLE001
        pass


def _place(s, sym, side, qty, px, idx, reduce):
    try:
        kw = {"reduceOnly": True} if reduce else {}
        r = s.place_order(category=CAT, symbol=sym, side=side, orderType="Limit", qty=str(qty), price=str(px),
                          timeInForce="PostOnly", positionIdx=idx, **kw)
        return r["result"]["orderId"]
    except Exception as e:  # noqa: BLE001
        log.info("%s: %s %s @ %s не встала (%s)", sym, side, qty, px, str(e)[:100])
        return None


def fetch_state(s):
    tk = {x["symbol"]: x for x in api(s.get_tickers, category=CAT)["result"]["list"]}
    pos = {}
    for p in api(s.get_positions, category=CAT, settleCoin="USDT", limit=200)["result"]["list"]:
        size = D(p.get("size") or 0)
        if size > 0:
            pos[(p["symbol"], int(p.get("positionIdx") or 0))] = (size, D(p.get("avgPrice") or 0), float(p.get("unrealisedPnl") or 0))
    orders, cursor = {}, None
    while True:
        kw = {"category": CAT, "settleCoin": "USDT", "limit": 50}
        if cursor:
            kw["cursor"] = cursor
        r = api(s.get_open_orders, **kw)["result"]
        for o in r["list"]:
            orders.setdefault((o["symbol"], int(o.get("positionIdx") or 0)), []).append(o)
        cursor = r.get("nextPageCursor")
        if not cursor:
            break
    return tk, pos, orders


def manage_leg(s, sym, idx, ins, tk, pos, orders, margin, lev, take, entries):
    """Одна нога (1 = лонг, 2 = шорт). Є позиція -> одна закриваюча лімітка від ЦІНИ ВХОДУ +take (завжди в плюс).
    Позиції нема -> одна вхідна PostOnly-лімітка біля ринку (йде за ціною, поки позиції немає)."""
    tick = ins["tick"]
    bid, ask = D(tk["bid1Price"]), D(tk["ask1Price"])
    legs = orders.get((sym, idx), [])
    exits = [o for o in legs if o.get("reduceOnly")]
    ents = [o for o in legs if not o.get("reduceOnly")]
    long_ = idx == 1
    if (sym, idx) in pos:
        size, avg, _u = pos[(sym, idx)]
        for o in ents:                                   # позицію не нарощуємо
            _cancel(s, sym, o["orderId"])
        base_px = (round_step(avg * (1 + D(take) / 100), tick, ROUND_UP) if long_
                   else round_step(avg * (1 - D(take) / 100), tick, ROUND_DOWN))
        px = max(base_px, ask) if long_ else min(base_px, bid)
        for o in exits:
            ok_px = D(o["price"])
            ok_qty = D(o.get("leavesQty") or o["qty"]) == size
            good = ok_px >= base_px if long_ else ok_px <= base_px
            near = ok_px <= px * D("1.001") if long_ else ok_px >= px * D("0.999")
            if ok_qty and good and near and len(exits) == 1:
                return
        for o in exits:
            _cancel(s, sym, o["orderId"])
        _place(s, sym, "Sell" if long_ else "Buy", size, px, idx, True)
        return
    for o in exits:
        _cancel(s, sym, o["orderId"])
    if not entries:
        for o in ents:
            _cancel(s, sym, o["orderId"])
        return
    off = D(OFF_PCT) / 100
    if long_:
        px = min(round_step(bid * (1 - off), tick, ROUND_DOWN), bid - tick)
    else:
        px = max(round_step(ask * (1 + off), tick, ROUND_UP), ask + tick)
    if len(ents) == 1 and abs(D(ents[0]["price"]) - px) / px * 100 <= DRIFT_PCT:
        return
    for o in ents:
        _cancel(s, sym, o["orderId"])
    qty = round_step(D(margin) * D(lev) / 2 / px, ins["qty_step"])
    if qty < ins["min_qty"] or qty * px < ins["min_notional"] * D("1.05"):
        raise ValueError(f"{sym}: лот {qty} замалий (мін. {ins['min_qty']} / {ins['min_notional']}$) — збільш плече або вибери іншу монету")
    _place(s, sym, "Buy" if long_ else "Sell", qty, px, idx, False)


def closed_pnl_today(s):
    import calendar
    start = calendar.timegm(time.strptime(time.strftime("%Y-%m-%d", time.gmtime()), "%Y-%m-%d")) * 1000
    total, cursor = 0.0, None
    for _ in range(10):
        kw = {"category": CAT, "startTime": start, "limit": 100}
        if cursor:
            kw["cursor"] = cursor
        r = api(s.get_closed_pnl, **kw)["result"]
        total += sum(float(x.get("closedPnl") or 0) for x in r["list"])
        cursor = r.get("nextPageCursor")
        if not cursor:
            break
    return total


def run_turbo(s, inst, market, base):
    syms, margin, t0 = [], 0.0, time.time()
    fills, was_pos, bad = {}, set(), set()
    last_day = 0.0
    web.update(state="на паузі — натисни «СТАРТ»")
    try:
        while True:
            paused = web.CONTROL["paused"]
            if paused and not syms:
                time.sleep(1)
                continue
            if not paused and not syms:
                web.update(state="шукаю топ-10 найрухливіших монет…", error="")
                try:
                    run_scan(market, inst, 0.3)
                    cands = [r["symbol"] for r in web.SCAN["rows"]][:TOP_N]
                    _tk, pos, _o = fetch_state(s)
                    held = sorted({k[0] for k in pos})
                    free = available(s)
                except Exception as e:  # noqa: BLE001
                    log.error("Старт не вдався: %s", e)
                    web.CONTROL.update(paused=True, msg="Старт не вдався: " + str(e)[:150])
                    continue
                if not cands and not held:
                    web.CONTROL.update(paused=True, msg="Не знайшов рухливих монет — спробуй ще раз")
                    continue
                syms = list(dict.fromkeys(cands + held))
                margin = free * float(web.PARAMS["deposit_pct"]) / 100 / max(len(cands), 1)
                lev = float(web.PARAMS["leverage"])
                ready = []
                for sym in syms:
                    try:
                        if not is_hedge(s, sym):
                            api(s.switch_position_mode, category=CAT, symbol=sym, mode=3)
                        api(s.set_leverage, category=CAT, symbol=sym, buyLeverage=str(min(lev, inst[sym]["max_lev"])),
                            sellLeverage=str(min(lev, inst[sym]["max_lev"])))
                        ready.append(sym)
                    except Exception as e:  # noqa: BLE001
                        log.warning("%s: пропускаю (%s)", sym, str(e)[:120])
                syms = ready
                bad.clear()
                t0 = time.time()
                log.info("ТУРБО старт: %d монет, маржа %.2f$ на монету, плече %sx, тейк %s%%: %s", len(syms), margin, lev,
                         web.PARAMS["take_pct"], ", ".join(syms))
                web.update(state="ТУРБО працює: " + ", ".join(syms), budget=round(margin, 2), leverage=lev)
                web.CONTROL["msg"] = "Запущено"
            lev = float(web.PARAMS["leverage"])
            take = float(web.PARAMS["take_pct"])
            try:
                tk, pos, orders = fetch_state(s)
            except Exception as e:  # noqa: BLE001
                log.error("Стан не отримано: %s", e)
                time.sleep(3)
                continue
            for sym in list(syms):
                if sym in bad or sym not in tk:
                    continue
                try:
                    for idx in (1, 2):
                        manage_leg(s, sym, idx, inst[sym], tk[sym], pos, orders, margin,
                                   min(lev, inst[sym]["max_lev"]), take, not paused)
                except ValueError as e:
                    log.warning("%s", e)
                    bad.add(sym)
                except Exception as e:  # noqa: BLE001
                    log.error("%s: помилка циклу: %s", sym, e)
                L = pos.get((sym, 1)); S = pos.get((sym, 2))
                for idx, leg in ((1, L), (2, S)):
                    if leg is None and (sym, idx) in was_pos:
                        was_pos.discard((sym, idx))
                        fills[sym] = fills.get(sym, 0) + 1
                    elif leg is not None:
                        was_pos.add((sym, idx))
                web.set_grid(sym, {
                    "symbol": sym, "lower": float(tk[sym]["bid1Price"]), "upper": float(tk[sym]["ask1Price"]),
                    "levels": 2, "step_pct": take, "qty": "", "open_orders": len(orders.get((sym, 1), [])) + len(orders.get((sym, 2), [])),
                    "fills": fills.get(sym, 0), "profit": sum(x[2] for x in (L, S) if x),
                    "net": f"L {L[0] if L else 0} / S {S[0] if S else 0}", "shifts": 0, "started": t0,
                    "closing": None, "budget": round(margin, 2)})
            if time.time() - last_day > 30:
                last_day = time.time()
                try:
                    web.update(day_pnl=closed_pnl_today(s))
                    balance(s)
                except Exception:  # noqa: BLE001
                    pass
            if paused:
                # стоп: вхідні ордери зняті; закриваючі ліміти з тейком лишаються на біржі, поки не виконаються
                with web.LOCK:
                    web.STATUS["grids"].clear()
                held = sorted({k[0] for k in pos})
                web.CONTROL["msg"] = ("Зупинено. На біржі лишились тейки по: " + ", ".join(held)) if held else "Зупинено, позицій немає"
                web.update(state="на паузі")
                log.info("СТОП: вхідні ордери зняті, відкриті позиції: %s", ", ".join(held) or "немає")
                syms = []
                continue
            time.sleep(3)
    except KeyboardInterrupt:
        log.info("Зупинка сервісу: знімаю вхідні ордери (тейки лишаються на біржі)")
        try:
            _tk, _pos, orders = fetch_state(s)
            for (sym, _i), lst in orders.items():
                for o in lst:
                    if sym in syms and not o.get("reduceOnly"):
                        _cancel(s, sym, o["orderId"])
        except Exception as e:  # noqa: BLE001
            log.error("Не зняв вхідні ордери: %s", e)


if __name__ == "__main__":
    main()
