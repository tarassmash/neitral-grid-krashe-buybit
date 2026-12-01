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
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal

from pybit.unified_trading import HTTP

import status_web as web

BRAIN = None   # в этом боте нейросети нет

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


def scan(s, inst, a):
    tick = api(s.get_tickers, category=CAT)["result"]["list"]
    syms = [t["symbol"] for t in tick
            if t["symbol"] in inst and float(t.get("turnover24h") or 0) >= a.min_vol]

    def one(sym):
        try:
            kl = klines(s, sym, a.window + 1)
            m = analyze(kl, a)
        except Exception:  # noqa: BLE001
            return None
        if m:
            m["symbol"] = sym
        return m

    with ThreadPoolExecutor(max_workers=6) as ex:
        res = [r for r in ex.map(one, syms) if r]
    # когда нейросеть решает, сканер пропускает больше монет — выбирает и отсеивает уже она
    relax = bool(BRAIN and a.nn and BRAIN.active)
    max_er = a.nn_scan_max_er if relax else a.max_er
    min_1m = a.min_1m * a.nn_scan_relax if relax else a.min_1m
    res = [r for r in res if r["er"] <= max_er and r["turnover"] >= a.min_vol_win and r["vol1m"] >= min_1m
           and r["atr"] >= a.min_atr]
    res.sort(key=lambda r: r["score"], reverse=True)
    res = apply_brain(res, a)
    log.info("Скан: %d пар по объёму, %d прошли фильтры", len(syms), len(res))
    web.update(scan={"time": time.time(), "checked": len(syms), "passed": len(res),
                     "top": [{**{k: r[k] for k in ("symbol", "vol1m", "atr", "er", "score")},
                              "pred": r["nn"]["pred"], "levels": r["grids"]} for r in res[:10]]})
    for r in res[:5]:
        log.info("  %-14s 1m=%.2f%% ATR=%.2f%% ER=%.2f score=%.2f",
                 r["symbol"], r["vol1m"], r["atr"], r["er"], r["score"])
    return res


def apply_brain(res, a):
    """Нейросеть оценивает каждую монету и все комбинации настроек сетки (шаг, ширина, геометрия, лот,
    сдвиг, стоп, время) и предлагает маржу. Активна (прошла проверку) — бот ставит её настройки и пропускает
    монеты с ожидаемым минусом. Не активна — бот торгует обычными настройками, а сеть учится и пишет оценки."""
    if not BRAIN:
        return res
    out, decided = [], []
    BRAIN.focus = [c["symbol"] for c in res]      # монеты сканера — учится на них в первую очередь
    use = a.nn and BRAIN.active
    only_ai = getattr(a, "ai", False)
    for c in res:
        r = BRAIN.evaluate(c)
        if not r:
            continue
        cfg, levels, pred, feats = r["best"]
        dcfg, dlevels, dpred, dfeats = r["default"]
        if use:
            take = pred is not None and pred > a.nn_min_edge
            c["cfg"], c["grids"], c["size"] = cfg, levels, r["size"]
            c["nn"] = {"pred": pred, "feats": feats, "levels": levels, "cfg": cfg}
            c["nn_fallback"] = {"pred": dpred, "feats": dfeats, "levels": dlevels, "cfg": dcfg}
        else:
            take = not only_ai          # «только AI»: пока сеть не решает — сеток нет
            c["nn"] = {"pred": dpred, "feats": dfeats, "levels": dlevels, "cfg": None}
        decided.append({"symbol": c["symbol"], "pred": pred, "pred_default": dpred if dpred is not None else 0.0,
                        "levels": levels, "cfg": cfg, "feats": feats, "take": take, "size": r["size"]})
        if take:
            out.append(c)
    if use:
        out.sort(key=lambda c: c["nn"]["pred"], reverse=True)
    decided.sort(key=lambda x: x["pred"] if x["pred"] is not None else -99, reverse=True)
    BRAIN.preds = [{"symbol": d["symbol"], "pred": d["pred"], "pred_default": d["pred_default"], "levels": d["levels"],
                    "cfg": nn.cfg_short(d["cfg"]), "size": d["size"], "take": d["take"]} for d in decided]
    try:
        BRAIN.log_decisions(decided, use)
    except Exception as e:  # noqa: BLE001
        log.warning("Нейросеть: объяснение не получилось: %s", e)
    return out


# ---------------------------------------------------------------- grid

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


def brain_watch(s, a, grid):
    """Раз в минуту нейросеть переоценивает работающую сетку по текущему рынку.
    Если она решает и N минут подряд ждёт дальше минус — сетка закрывается досрочно (лимитками с догоном)."""
    BRAIN.watch = grid.sym                        # учится и на этой монете
    try:
        kl = klines(s, grid.sym, a.window + 1)
        r = BRAIN.reassess(kl, grid.cfg)
    except Exception as e:  # noqa: BLE001
        log.warning("Нейросеть: переоценка %s: %s", grid.sym, e)
        return None
    if not r:
        return None
    grid.nn_live = r
    if not (a.nn and BRAIN.active):
        grid.nn_bad = 0
        return None
    grid.nn_bad = grid.nn_bad + 1 if r["best"] < -a.nn_exit_edge else 0
    age = (time.time() - grid.t0) / 60
    if grid.nn_bad >= a.nn_exit_confirm and age >= a.nn_exit_min_age:
        BRAIN.think("decide", f"{grid.sym}: закрываю сетку досрочно",
                    [f"{a.nn_exit_confirm} мин подряд жду дальше минус: даже лучшие настройки дают {r['best']:+.3f}% объёма, "
                     f"текущие — {r['current']:+.3f}%",
                     f"Сетка живёт {age:.0f} мин, сейчас PnL≈{grid.pnl():+.2f}$ — выхожу, пока не стало хуже",
                     "Почему: " + "; ".join(f"{nn.FEATURE_RU[k]} = {v:.3g} {'тянет вверх' if d > 0 else 'тянет вниз'} {d:+.3f}%"
                                           for k, d, v in r["why"])])
        return f"нейросеть: дальше жду минус ({r['best']:+.3f}%)"
    return None


def cfg_text(cfg, levels, budget, a):
    """Настройки сетки от нейросети — коротко, для лога и страницы."""
    return (f"{'геометрическая' if cfg.get('geo') else 'обычная'}, {levels} ур., ширина ×{cfg.get('wmult', 1):g}, "
            f"лот {'равный' if cfg.get('lotk', 1) == 1 else '×%g от цены' % cfg['lotk']}, "
            f"сдвиг через {cfg.get('shift', a.shift_steps):g} шаг., стоп {cfg.get('stop', a.max_loss / a.leverage):g}% объёма, "
            f"тейк {('%g%% объёма' % cfg['tp']) if cfg.get('tp') else 'нет'}, "
            f"держу {cfg.get('hold', a.max_minutes):g} мин, маржа {budget:.2f}$")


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
        web.update(grid={
            "symbol": self.sym, "lower": self.lower, "upper": self.upper, "levels": self.n,
            "step_pct": self.step_price / ((self.lower + self.upper) / 2) * 100, "qty": str(self.qty),
            "open_orders": len(self.live), "fills": self.fills, "profit": self.pnl(),
            "net": (f"L {self.long:g} / S {self.short:g}" if self.hedge else self.net), "shifts": self.shifts, "started": self.t0, "closing": self.closing,
            "budget": self.budget, "cfg": cfg_text(self.cfg, self.n, self.budget, self.a) if self.cfg else "",
            "nn_live": ({"best": self.nn_live["best"], "current": self.nn_live["current"], "bad": self.nn_bad}
                        if self.nn_live else None)})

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
        if self.closes(side, idx):
            kw["reduceOnly"] = True
        q = self.order_qty(i)
        try:
            r = api(self.s.place_order, category=CAT, symbol=self.sym, side=side, orderType="Limit",
                    qty=str(q), price=str(self.levels[i]), timeInForce="GTC", positionIdx=idx, **kw)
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
                 self.sym, self.lower, self.upper, self.n, self.step_price / price * 100, self.qty, self.budget, self.lev,
                 (" | " + cfg_text(self.cfg, self.n, self.budget, self.a)) if self.cfg else "")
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
        if self.stop_usdt and pnl <= -self.stop_usdt:
            return f"стоп по убытку {pnl:.2f}$"
        if self.a.exit_er > 0 and time.time() - self.er_checked > 30:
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
            web.STATUS["grid"] = None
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


def cap_size(s, a, c):
    """Лимит маржи: не больше --ai-max-bal-pct %% свободного баланса. Уменьшает c["size"].
    DEPOSIT_PCT > 0: маржа сетки = ровно X %% свободного баланса (вместо --budget)."""
    if a.deposit_pct > 0 and not a.dry:
        try:
            free = available(s)
        except Exception as e:  # noqa: BLE001
            log.warning("Свободный баланс не получен (%s) — сетку пока не ставлю", e)
            return {**c, "size": 0.0}
        margin = free * a.deposit_pct / 100
        log.info("%s: маржа %.2f$ (%g%% свободных %.2f$)", c["symbol"], margin, a.deposit_pct, free)
        web.update(budget=round(margin, 2))
        return {**c, "size": margin / a.budget}
    if a.ai_max_bal_pct <= 0 or a.dry:
        return c
    try:
        free = available(s)
    except Exception as e:  # noqa: BLE001
        log.warning("Свободный баланс не получен (%s) — лимит маржи не проверен", e)
        return c
    lim = free * a.ai_max_bal_pct / 100
    want = a.budget * float(c.get("size", 1.0))
    if want > lim:
        log.info("%s: маржа %.2f$ > лимита %.2f$ (%g%% свободных %.2f$) — уменьшаю",
                 c["symbol"], want, lim, a.ai_max_bal_pct, free)
        c = {**c, "size": max(0.0, lim / a.budget)}
    return c


def entry_max_vol(a):
    return a.nn_regime_vol if a.entry_max_vol is None else a.entry_max_vol


def market_too_hot(a):
    """Волатильность рынка (медиана по монетам, 15 мин к прошлому часу), если она выше порога, иначе 0.
    Режим считает нейросеть раз в минуту; устаревшему (старше 5 мин) или ещё не посчитанному не верим."""
    lim = entry_max_vol(a)
    if lim <= 0 or BRAIN is None:
        return 0
    r, t = getattr(BRAIN, "regime", None), getattr(BRAIN, "regime_t", 0)
    if not r or time.time() * 1000 - t > 5 * 60_000:
        return 0
    vr = r.get("vol_ratio") or 0
    return vr if vr >= lim else 0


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


def main():
    p = argparse.ArgumentParser(description="Bybit volatility scanner + neutral grid bot")
    p.add_argument("--testnet", action="store_true", help="учебный счёт (по умолчанию реальный)")
    p.add_argument("--live", action="store_true", help="оставлено для совместимости: реальный счёт и так по умолчанию")
    p.add_argument("--dry", action="store_true", help="без ордеров, только показать план")
    p.add_argument("--budget", type=float, default=50, help="маржа на одну сетку, USDT")
    p.add_argument("--leverage", type=float, default=3)
    p.add_argument("--max-levels", type=int, default=8, help="макс. уровней сетки (≤40)")
    p.add_argument("--max-loss", type=float, default=25, help="стоп: убыток в %% от маржи (0 = выкл)")
    p.add_argument("--tp-usdt", type=float, default=0, help="закрыть при прибыли ≥ X$ (0 = выкл)")
    p.add_argument("--lotk", type=float, default=1.15,
                   help="лот растёт в X раз на каждый уровень от цены: дальние покупки/продажи крупнее (1 = равные)")
    p.add_argument("--pos-tp", type=float, default=0.5,
                   help="трейлинг включается, когда набранная позиция в плюсе на X%% от объёма (0 = выкл)")
    p.add_argument("--trail-pull", type=float, default=0.25,
                   help="трейлинг: закрыть позицию, когда прибыль откатилась от пика на X %% объёма")
    p.add_argument("--pos-tp-levels", type=float, default=2,
                   help="…если позиция не меньше N уровней (меньшую закрывают обычные встречные ордера)")
    p.add_argument("--max-minutes", type=float, default=60, help="макс. жизнь сетки, мин")
    p.add_argument("--exit-er", type=float, default=0, help="закрыть, если ER выше (тренд); 0 = выкл")
    p.add_argument("--poll", type=float, default=1, help="опрос ордеров, сек")
    # сетка идёт за ценой
    p.add_argument("--shift-steps", type=float, default=1, help="сдвиг, когда цена дальше края на N шагов")
    p.add_argument("--shift-sec", type=float, default=0, help="сколько сек цена должна быть за краем до сдвига")
    # закрытие только лимитками с догоном
    p.add_argument("--chase-sec", type=float, default=1.5, help="сколько ждать мейкер-лимитку перед перестановкой")
    p.add_argument("--chase-tries", type=int, default=5, help="мейкер-попыток, потом быстрая лимитка через спред")
    p.add_argument("--chase-slip", type=int, default=5, help="быстрая лимитка: макс. тиков за лучшей ценой")
    p.add_argument("--close-timeout", type=float, default=120, help="сек на одну серию догона")
    p.add_argument("--cooldown", type=float, default=30, help="пауза для пары после закрытия, мин")
    # сканер
    p.add_argument("--window", type=int, default=15, help="окно, 1m свечей")
    p.add_argument("--min-vol", type=float, default=10e6, help="мин. оборот 24ч, USDT")
    p.add_argument("--min-vol-win", type=float, default=300e3, help="мин. оборот за окно, USDT")
    p.add_argument("--min-1m", type=float, default=0.5, help="мин. размах за минуту, %%")
    p.add_argument("--max-er", type=float, default=0.5)
    p.add_argument("--min-atr", type=float, default=0, help="мин. средний размах 1m свечи за окно, %% (0 = выкл)")
    p.add_argument("--fee", type=float, default=0.055, help="комиссия, %% (taker Bybit 0.055)")
    p.add_argument("--pad", type=float, default=0.3, help="запас к границам, %%")
    p.add_argument("--keep-on-exit", action="store_true", help="Ctrl+C не закрывает сетку")
    p.add_argument("--term-timeout", type=float, default=25, help="сек на догон при остановке сервиса")
    # нейросеть
    p.add_argument("--no-nn", dest="nn", action="store_false", help="не давать нейросети принимать решения (учится всё равно)")
    p.add_argument("--ai", action="store_true", default=os.getenv("AI_CONTROL", "") == "1",
                   help="только нейросеть: сетки открывает только она, без обычных настроек (перекрывает --no-nn); "
                        "то же — переменная AI_CONTROL=1")
    p.add_argument("--nn-ensemble", type=int, default=3, help="сколько сетей в ансамбле (1 = одна, как раньше)")
    p.add_argument("--nn-risk", type=float, default=1.0,
                   help="осторожность выбора: прогноз минус X × разброс между сетями (0 = просто среднее)")
    p.add_argument("--ai-max-bal-pct", type=float, default=40,
                   help="лимит: маржа одной сетки не больше X %% свободного баланса счёта (0 = выкл)")
    p.add_argument("--ai-day-loss", type=float, default=10,
                   help="лимит: убыток закрытых сеток за сутки (UTC) ≥ X$ — новые сетки до конца суток не открываю (0 = выкл)")
    p.add_argument("--nn-min-edge", type=float, default=0.02, help="брать сетку, если прогноз выше X %% от объёма")
    p.add_argument("--nn-symbols", type=int, default=40, help="монет для учёбы (сначала из сканера, потом ликвидные)")
    p.add_argument("--nn-window-hours", type=float, default=4, help="память: только последние N часов рынка")
    p.add_argument("--nn-stride", type=int, default=1, help="новый момент рынка каждые N минут")
    p.add_argument("--nn-half-life-min", type=float, default=60, help="через сколько минут вес примера вдвое меньше")
    p.add_argument("--nn-full-every", type=float, default=30, help="полное переобучение раз в N минут")
    p.add_argument("--nn-online-epochs", type=int, default=2, help="проходов при дообучении каждую минуту")
    p.add_argument("--nn-online-lr", type=float, default=1e-3)
    p.add_argument("--nn-eval-min", type=float, default=60, help="онлайн-проверка за последние N минут")
    p.add_argument("--nn-eval-min-n", type=int, default=20, help="минимум сделок в онлайн-проверке для решения")
    p.add_argument("--nn-max-hold", type=int, default=90, help="самая долгая сетка, которую может выбрать сеть, мин")
    p.add_argument("--nn-scan-relax", type=float, default=0.5,
                   help="когда сеть решает: мин. размах за минуту = --min-1m × X (сеть сама отсеет лишнее)")
    p.add_argument("--nn-scan-max-er", type=float, default=0.9, help="когда сеть решает: макс. трендовость для скана")
    p.add_argument("--nn-exit-edge", type=float, default=0.05,
                   help="сеть закрывает работающую сетку, если дальше ждёт минус больше X %% объёма")
    p.add_argument("--nn-exit-confirm", type=int, default=3, help="…столько минут подряд")
    p.add_argument("--nn-exit-min-age", type=float, default=5, help="…и сетка живёт не меньше N минут")
    p.add_argument("--nn-regime-vol", type=float, default=1.7,
                   help="смена рынка: волатильность за 15 мин к прошлому часу больше ×X (или меньше 1/X)")
    p.add_argument("--entry-max-vol", type=float, default=None,
                   help="не открывать новую сетку, пока волатильность рынка (15 мин к часу) ≥ ×X; "
                        "по умолчанию = --nn-regime-vol, 0 — выключить")
    p.add_argument("--nn-regime-er", type=float, default=0.3, help="смена рынка: трендовость за 30 мин изменилась на X")
    p.add_argument("--nn-regime-confirm", type=int, default=3, help="сигнал смены рынка должен держаться N минут")
    p.add_argument("--nn-regime-min-n", type=int, default=20, help="итогов в новом режиме, чтобы сеть снова решала")
    p.add_argument("--nn-regime-max", type=float, default=120, help="максимум минут паузы после смены рынка")
    p.add_argument("--nn-regime-boost", type=float, default=3, help="вес примеров нового режима")
    p.add_argument("--nn-summary-min", type=float, default=10, help="сводка «учусь на ходу» в мыслях раз в N минут")
    p.add_argument("--nn-epochs", type=int, default=60, help="проходов при полном переобучении (с ранней остановкой)")
    p.add_argument("--nn-max-samples", type=int, default=150000)
    p.add_argument("--nn-configs", type=int, default=3, help="случайных комбинаций настроек на каждое учебное окно")
    p.add_argument("--nn-size-min", type=float, default=0.25, help="маржа от нейросети: не меньше X × --budget")
    p.add_argument("--nn-size-max", type=float, default=2.0, help="маржа от нейросети: не больше X × --budget")
    p.add_argument("--nn-size-ref", type=float, default=0.1, help="прогноз (%% объёма), при котором маржа = --budget")
    p.add_argument("--nn-path", default=os.getenv("NN_PATH") or ("/data/nn" if os.path.isdir("/data") else "data/nn"))
    # На Railway параметры удобно задавать переменной BOT_ARGS, например:
    #   BOT_ARGS=--budget 30 --leverage 3 --tp-usdt 1
    argv = sys.argv[1:] or normalize_args(os.getenv("BOT_ARGS", ""), p)
    a, unknown = p.parse_known_args(argv)
    a.max_levels = max(2, min(40, a.max_levels))
    a.ai = a.nn = False       # нейросети в этом боте нет
    # DEPOSIT_PCT=90: монеты берёт сканер (нейросеть только учится), маржа сетки — X % свободного баланса
    a.deposit_pct = min(95.0, max(0.0, float(os.getenv("DEPOSIT_PCT") or 90)))
    if a.deposit_pct > 0:
        a.ai = a.nn = False
    # FIXED_STEP_PCT=1 (по умолчанию): плечо 3x, по 2 лимитки с каждой стороны, между ними 1%; 0 — выключить
    if os.getenv("AI_DAY_LOSS") not in (None, ""):      # AI_DAY_LOSS=0 — снять дневной лимит убытка
        a.ai_day_loss = float(os.getenv("AI_DAY_LOSS"))
    a.fixed_step = max(0.0, float(os.getenv("FIXED_STEP_PCT") or 0))
    a.leverage = 3.0          # плечо всегда 3x

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S",
                        stream=sys.stdout, force=True)
    load_env()
    web.start()
    if unknown:
        log.warning("BOT_ARGS: не понял и пропускаю: %s", " ".join(unknown))

    if os.getenv("BYBIT_ENV", "").lower() == "testnet":
        a.testnet = True
    live = not a.testnet
    web.update(mode=("РЕАЛЬНЫЙ СЧЁТ" if live else "TESTNET") + (" · dry-run" if a.dry else ""),
               budget=a.budget, leverage=a.leverage, state="проверка доступа")

    key, sec = os.getenv("BYBIT_API_KEY"), os.getenv("BYBIT_API_SECRET")
    if not a.dry and not (key and sec):
        wait_forever("Нет ключей: добавь в Railway → Variables переменные BYBIT_API_KEY и BYBIT_API_SECRET")

    # Railway при редеплое/остановке шлёт SIGTERM -> закрываем сетку как по Ctrl+C
    def _term(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, _term)

    s = HTTP(testnet=not live, api_key=key, api_secret=sec)
    log.info("Режим: %s%s | маржа на сетку %s$, плечо %sx", "РЕАЛЬНЫЙ СЧЁТ" if live else "TESTNET",
             " (dry-run)" if a.dry else "", a.budget, a.leverage)
    log.info("Нейросеть: решения %s%s | ансамбль %d сетей, осторожность %g | лимиты: маржа ≤ %g%% свободного баланса, "
             "убыток за сутки ≤ %g$", "ВКЛ" if a.nn else "выкл", " (AI_CONTROL)" if a.ai else "",
             a.nn_ensemble, a.nn_risk, a.ai_max_bal_pct, a.ai_day_loss)
    web.update(ai_limits=("только нейросеть (AI_CONTROL)" if a.ai else "нейросеть" if a.nn else "сканер, обычные настройки")
               + (f" · маржа {a.deposit_pct:g}% свободного" if a.deposit_pct > 0
                  else f" · маржа ≤ {a.ai_max_bal_pct:g}% свободного")
               + f" · стоп-день −{a.ai_day_loss:g}$")
    day_pnl()
    err = check_access(s, a)
    if err:
        wait_forever(err)
    inst = load_instruments(s)
    log.info("Инструментов: %d", len(inst))

    last_bal = time.time()

    cooldown = {}
    grid = None
    hot_logged = False
    day_logged = False
    try:
        while True:
            if web.CONTROL["paused"]:
                web.update(state="на паузе — нажми «Старт» на странице")
                if web.CONTROL["msg"].startswith("Остановка"):
                    web.CONTROL["msg"] = "Бот на паузе, ордера сняты, позиция закрыта"
                time.sleep(1)
                continue
            manual = web.CONTROL["symbol"]
            if manual and manual not in inst:
                log.error("Монеты %s нет среди USDT-фьючерсов Bybit — возвращаю сканер", manual)
                web.set_symbol("")
                web.CONTROL["msg"] = f"Монеты {manual} нет на Bybit (USDT-перп)"
                manual = ""
            if not manual and a.ai_day_loss > 0 and day_pnl() <= -a.ai_day_loss:
                web.update(state="лимит убытка за сутки (%.2f$ ≤ −%g$) — новые сетки с 00:00 UTC" % (day_pnl(), a.ai_day_loss))
                if not day_logged:
                    log.warning("Лимит: убыток за сутки %.2f$ ≥ %g$ — новые сетки не открываю до 00:00 UTC",
                                -day_pnl(), a.ai_day_loss)
                    day_logged = True
                pause_wait(60)
                continue
            day_logged = False
            if not manual:
                hot = market_too_hot(a)
                if hot:
                    if not hot_logged:
                        log.info("Рынок горячий: волатильность ×%.2f ≥ ×%.2f — новую сетку не открываю, жду",
                                 hot, entry_max_vol(a))
                        hot_logged = True
                    web.update(state="рынок горячий (волат. ×%.2f) — жду, сетку не открываю" % hot)
                    pause_wait(60)
                    continue
                if hot_logged:
                    log.info("Рынок успокоился — снова ищу монету")
                    hot_logged = False
            web.update(state=("ставлю сетку на " + manual) if manual else "сканирую рынок", error="")
            try:
                if manual:
                    m = analyze(klines(s, manual, a.window + 1), a)
                    if not m:
                        raise RuntimeError(f"нет свечей по {manual}")
                    m["symbol"] = manual
                    cands = [m]
                else:
                    cands = scan(s, inst, a)
            except Exception as e:  # noqa: BLE001
                log.error("Ошибка скана: %s", e)
                web.update(error="Ошибка скана: %s" % e)
                time.sleep(30)
                continue
            if web.CONTROL["paused"]:
                continue
            now = time.time()
            if not manual:
                cands = [c for c in cands if cooldown.get(c["symbol"], 0) < now]
            grid = None
            for c in cands:
                c = cap_size(s, a, c)
                try:
                    try:
                        g = Grid(s, a, c, inst[c["symbol"]])
                    except ValueError as e:
                        if not c.get("nn_fallback") or a.ai:
                            raise
                        # настройки сети не влезают в минимальный лот биржи — обычные настройки
                        log.info("%s; беру обычные настройки", e)
                        fb = c["nn_fallback"]
                        c = {**c, "cfg": None, "size": min(1.0, float(c.get("size", 1.0))) if a.ai_max_bal_pct > 0 else 1.0,
                             "grids": fb["levels"],
                             "nn": {"pred": fb["pred"], "feats": fb["feats"], "levels": fb["levels"], "cfg": None}}
                        g = Grid(s, a, c, inst[c["symbol"]])
                    if not a.dry and g.has_position():
                        log.info("%s: уже есть позиция или ордера, пропускаю", c["symbol"])
                        continue
                    grid = g
                    break
                except ValueError as e:
                    log.info("%s", e)
            if not grid:
                if a.ai and not (BRAIN and BRAIN.active) and not manual:
                    web.update(state="только AI: нейросеть ещё не прошла проверку — сетки не открываю, жду")
                else:
                    log.info("Подходящих пар нет, жду 60 сек")
                    web.update(state="подходящих монет нет, жду")
                pause_wait(60)
                continue

            web.update(state="ставлю сетку " + grid.sym)
            grid.start(next(c["price"] for c in cands if c["symbol"] == grid.sym))
            web.update(state="сетка работает: " + grid.sym)
            if a.dry:
                cooldown[grid.sym] = now + a.cooldown * 60
                grid = None
                pause_wait(60)
                continue

            while True:
                time.sleep(a.poll)
                reason = "стоп со страницы" if web.CONTROL["paused"] else grid.closing
                ms = web.CONTROL["symbol"]
                if not reason and ms and ms != grid.sym:
                    reason = f"выбрана монета {ms}"
                if not reason:
                    try:
                        grid.sync()
                        price = grid.last_price()
                        grid.follow(price)
                        grid.pos_take(price)
                        reason = grid.check_exit(price)
                        if not reason and BRAIN and time.time() - grid.nn_checked >= 60:
                            grid.nn_checked = time.time()
                            reason = brain_watch(s, a, grid)
                        if time.time() - last_bal > 60:
                            last_bal = time.time()
                            balance(s)
                    except Exception as e:  # noqa: BLE001
                        log.error("Ошибка цикла: %s", e)
                        continue
                if reason:
                    try:
                        if grid.close(reason):
                            break
                    except Exception as e:  # noqa: BLE001
                        log.error("Ошибка закрытия: %s — повтор", e)
            cooldown[grid.sym] = time.time() + a.cooldown * 60
            grid = None
    except KeyboardInterrupt:
        log.info("Остановка…")
        if grid and not a.keep_on_exit and not a.dry:
            web.update(state="перезапуск: закрываю позицию лимитками")
            grid.close("перезапуск/остановка сервиса", timeout=a.term_timeout)


if __name__ == "__main__":
    main()
