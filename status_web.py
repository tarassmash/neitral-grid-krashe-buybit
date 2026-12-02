"""Страница состояния бота: Railway даёт сервису ссылку, по ней видно, что бот делает.

/            — страница (обновляется сама каждые 5 сек)
/api/status  — то же в JSON
"""

import collections
import hmac
import json
import logging
import os
import threading
import time
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs

STATUS = {
    "started": time.time(),
    "mode": "запуск…",
    "budget": None,
    "leverage": None,
    "balance": None,
    "state": "запуск",
    "error": "",
    "scan": {"time": None, "checked": 0, "passed": 0, "top": []},
    "grids": {},
    "history": [],
}
LOGS = collections.deque(maxlen=400)
LOCK = threading.Lock()

# Управление со страницы. paused=True: бот закрывает текущую сетку и не открывает новые.
CONTROL = {"paused": os.getenv("START_PAUSED", "") == "1", "msg": "", "symbol": "", "top": 0}
SYMBOL_FILE = os.path.join(os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "/data"), "manual_symbol.txt")
try:
    with open(SYMBOL_FILE, encoding="utf-8") as _f:
        CONTROL["symbol"] = _f.read().strip().upper()
except OSError:
    pass


def set_symbol(sym):
    """Монета, выбранная на странице ('' = сканер сам выбирает). Сохраняется на диск."""
    CONTROL["symbol"] = sym
    try:
        with open(SYMBOL_FILE, "w", encoding="utf-8") as f:
            f.write(sym)
    except OSError:
        pass
CONTROL_KEY = os.getenv("CONTROL_KEY", "")
BRAIN = None
SCAN = {"running": False, "time": None, "rows": [], "checked": 0, "th": None, "error": ""}
SCAN_FN = None   # задаёт bybit_grid_bot.main(): запускает скан в фоне

# Параметры сетки, которые задаёшь руками на странице (хранятся на диске).
PARAM_FILE = os.path.join(os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "/data"), "params.json")
# имя: (по умолчанию, минимум, максимум, подпись)
PARAM_SPEC = {
    "ultra": (0, 0, 2, "Режим: 0 звичайний, 1 УЛЬТРА, 2 ТУРБО (мікро-тейки)"),
    "leverage": (3, 1, 100, "Плече (1–100)"),
    "deposit_pct": (90.0, 1.0, 95.0, "Маржа, % вільного балансу"),
    "levels": (6, 2, 20, "Рівнів сітки"),
    "width_pct": (6.0, 0.5, 50.0, "Ширина діапазону, %"),
    "pos_tp": (0.5, 0.0, 20.0, "Трейлінг вмикається при плюсі, %"),
    "trail_pull": (0.25, 0.05, 20.0, "Відкат від піку, %"),
    "tp_pct": (4.0, 0.0, 100.0, "Швидкий тейк, % маржі (0 = вимк.)"),
    "max_loss": (0.0, 0.0, 100.0, "Стоп, % маржі (0 = без стопа)"),
    "lotk": (1.15, 1.0, 3.0, "Ріст лота до країв (1 = рівні)"),
    "swing_pct": (0.4, 0.1, 5.0, "Скан: мін. розмах руху, %"),
}
PARAMS = {k: v[0] for k, v in PARAM_SPEC.items()}
try:
    with open(PARAM_FILE, encoding="utf-8") as _f:
        for _k, _v in json.load(_f).items():
            if _k in PARAMS:
                PARAMS[_k] = _v
except (OSError, ValueError):
    pass


def set_params(form):
    """Прочитать параметры из формы (с проверкой границ) и сохранить на диск."""
    for k, (dflt, lo, hi, _t) in PARAM_SPEC.items():
        raw = (form.get(k) or [""])[0].replace(",", ".").strip()
        if not raw:
            continue
        try:
            v = float(raw)
        except ValueError:
            continue
        v = min(hi, max(lo, v))
        PARAMS[k] = int(round(v)) if k in ("levels", "leverage", "ultra") else v
    try:
        os.makedirs(os.path.dirname(PARAM_FILE), exist_ok=True)
        with open(PARAM_FILE, "w", encoding="utf-8") as f:
            json.dump(PARAMS, f)
    except OSError:
        pass


def set_grid(sym, d):
    with LOCK:
        STATUS["grids"][sym] = d


def update(**kw):
    with LOCK:
        STATUS.update(kw)


class RingHandler(logging.Handler):
    def emit(self, record):
        try:
            LOGS.append(time.strftime("%H:%M:%S", time.gmtime(record.created)) + " UTC  " + record.getMessage())
        except Exception:  # noqa: BLE001
            pass


def snapshot():
    with LOCK:
        data = json.loads(json.dumps(STATUS, default=str))
    data["paused"] = CONTROL["paused"]
    data["control_msg"] = CONTROL["msg"]
    data["manual_symbol"] = CONTROL["symbol"]
    data["uptime_min"] = round((time.time() - STATUS["started"]) / 60, 1)
    data["logs"] = list(LOGS)[-200:]
    data["params"] = dict(PARAMS)
    data["swingscan"] = dict(SCAN)
    return data


def _fmt(v, nd=4):
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:.{nd}g}" if abs(v) < 1 else f"{v:,.{min(nd, 4)}f}".rstrip("0").rstrip(".")
    return escape(str(v))


def render():
    s = snapshot()
    parts = []
    for g in (s.get("grids") or {}).values():
        parts.append(f"""
        <h2 style="margin-top:12px">{escape(g['symbol'])}</h2><div class="kv">
          <div><span>Діапазон</span><b>{_fmt(g['lower'])} … {_fmt(g['upper'])}</b></div>
          <div><span>Рівнів</span><b>{g['levels']}</b></div>
          <div><span>Крок</span><b>{g['step_pct']:.3f}%</b></div>
          <div><span>Маржа</span><b>{_fmt(g.get('budget'))} $</b></div>
          <div><span>Ордерів відкрито</span><b>{g.get('open_orders', '—')}</b></div>
          <div><span>Виконань</span><b>{g.get('fills', 0)}</b></div>
          <div><span>PnL сітки ≈</span><b class="{'pos' if g.get('profit', 0) >= 0 else 'neg'}">{g.get('profit', 0):.3f} $</b></div>
          <div><span>Позиція</span><b>{_fmt(g.get('net', 0))}</b></div>
          <div><span>Працює</span><b>{(time.time() - g['started']) / 60:.0f} хв</b></div>
          {f'<div><span>Закриваю лімітками</span><b class="neg">{escape(g["closing"])}</b></div>' if g.get('closing') else ''}
        </div>""")
    grid_html = "".join(parts) or '<p class="muted">Сіток немає. Впиши монету й натисни «Старт» або «Старт топ-5».</p>'

    hist = "".join(
        f"<tr><td>{escape(h['time'])}</td><td>{escape(h['symbol'])}</td><td>{h['fills']}</td>"
        f"<td class=\"{'pos' if h['profit'] >= 0 else 'neg'}\">{h['profit']:.3f} $</td><td>{escape(h['reason'])}</td></tr>"
        for h in reversed(s["history"][-20:])
    ) or '<tr><td colspan="5" class="muted">Закрытых сеток пока нет</td></tr>'

    sc = s.get("swingscan") or {}
    scan_rows = "".join(
        f"<tr style=\"cursor:pointer\" onclick=\"document.querySelector('input[name=symbol]').value='{escape(r['symbol'])}'\">"
        f"<td><b>{escape(r['symbol'])}</b></td><td>{r['swings']}</td><td>{r['avg']:.2f}%</td><td>{r['range']:.2f}%</td>"
        f"<td>{r['er']:.2f}</td><td>{r['turnover'] / 1e6:.0f}M</td></tr>" for r in sc.get("rows", [])
    ) or '<tr><td colspan="6" class="muted">Натисни «Знайти волатильні (30 хв)»</td></tr>'
    scan_h = (" · йде скан…" if sc.get("running") else
              (f" · {time.strftime('%H:%M:%S UTC', time.gmtime(sc['time']))}, перевірено {sc.get('checked', 0)}, поріг {sc.get('th')}%"
               if sc.get("time") else "")) + (f" · помилка: {escape(sc['error'])}" if sc.get("error") else "")
    today = float(s.get("day_pnl") or 0) + sum(float(g.get("profit") or 0) for g in (s.get("grids") or {}).values())
    err = f'<div class="err">{escape(s["error"])}</div>' if s["error"] else ""
    logs = escape("\n".join(reversed(s["logs"])))
    live = "РЕАЛЬНЫЙ" in str(s["mode"])
    paused = s["paused"]
    key_input = ('<input name="key" type="password" placeholder="ключ управления" autocomplete="current-password">'
                 if CONTROL_KEY else "")
    msg = f'<span class="cmsg">{escape(s["control_msg"])}</span>' if s["control_msg"] else ""
    pv = s.get("params") or PARAMS
    fields = "".join(
        f'<label class="pf"><span>{escape(t)}</span><input data-p name="{k}" value="{pv.get(k, d)}" inputmode="decimal" '
        f'autocomplete="off"></label>' for k, (d, _lo, _hi, t) in PARAM_SPEC.items())
    controls = f"""
<form class="ctrl" method="post">{key_input}
  <button formaction="/api/start" class="start" {'disabled' if not paused else ''}>Старт</button>
  <button formaction="/api/start5" class="start" {'disabled' if not paused else ''}>Старт топ-5</button>
  <button formaction="/api/start10" class="start" {'disabled' if not paused else ''}>Старт топ-10</button>
  <button formaction="/api/stop" class="stop" {'disabled' if paused else ''}>Стоп</button>
  <span class="cstate {'off' if paused else 'on'}">{'На паузі' if paused else 'Сітка працює'}</span>{msg}
</form>
<form class="ctrl pform" method="post" style="margin-top:10px">{'<input type="hidden" name="key">' if CONTROL_KEY else ''}
  <label class="pf"><span>Монета</span><input data-p name="symbol" placeholder="напр. AKE" value="{escape(s.get('manual_symbol') or '')}" autocomplete="off"></label>
  {fields}
  <button formaction="/api/params" class="start">Зберегти</button>
  <button formaction="/api/scan" class="start">Знайти волатильні (30 хв)</button>
</form>
<p class="muted small">Повністю ручний режим: монету й параметри задаєш сам. «Старт» ставить одну сітку на вибрану монету навколо поточної ціни.
Автопошуку монет немає. «Стоп» знімає ордери й закриває позицію лімітками. Після стопу по збитку бот теж лишається на паузі.
Зміни параметрів застосовуються до наступного «Старту». Трейлінг: позиція в плюсі ≥ порога, відкат від піку → позиція закривається лімітками, сітка ставиться знову.</p>"""

    return f"""<!doctype html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Vol Grid Bot</title>
<style>
:root{{--bg:#0e1412;--panel:#151d1a;--fg:#e2eae6;--muted:#8a9a93;--line:#24302b;--acc:#34c79c;--pos:#3fcf8e;--neg:#ef6b62;--warn:#e5a83b}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 system-ui,sans-serif;padding:16px}}
.daybadge{{position:fixed;top:10px;right:10px;z-index:50;background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:6px 12px;text-align:right;box-shadow:0 2px 10px #0008}}.daybadge small{{display:block;color:var(--muted);font-size:10px}}.daybadge b{{font-size:20px}}.daybadge.pos b{{color:var(--pos)}}.daybadge.neg b{{color:var(--neg)}}
.pform{{display:flex;flex-wrap:wrap;gap:8px;align-items:flex-end}}.pf{{display:flex;flex-direction:column;font-size:11px;color:var(--muted);gap:3px}}.pf input{{width:110px}}
.wrap{{max-width:1000px;margin:0 auto;display:grid;gap:14px}}
h1{{margin:0;font-size:20px}}h2{{margin:0 0 10px;font-size:13px;letter-spacing:.06em;text-transform:uppercase;color:var(--muted)}}
.top{{display:flex;flex-wrap:wrap;gap:8px 16px;align-items:center;justify-content:space-between}}
.pill{{padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700;background:{'#4a1d1a' if live else '#1d3a2f'};color:{'var(--neg)' if live else 'var(--acc)'}}}
.panel{{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:14px;min-width:0}}
.kv{{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px}}
.kv div{{display:grid;gap:2px}}.kv span{{font-size:12px;color:var(--muted)}}.kv b{{font:600 15px ui-monospace,Menlo,monospace}}
table{{width:100%;border-collapse:collapse;font:13px ui-monospace,Menlo,monospace}}
td,th{{padding:6px 8px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}}
td:first-child,th:first-child{{text-align:left}}th{{font:600 11px system-ui;color:var(--muted);text-transform:uppercase}}
.scroll{{overflow-x:auto}}.muted{{color:var(--muted)}}.pos{{color:var(--pos)}}.neg{{color:var(--neg)}}
.err{{background:#3a1715;color:#ffb4ad;border-radius:8px;padding:10px 12px;font-family:ui-monospace,monospace;white-space:pre-wrap}}
.ctrl{{display:flex;flex-wrap:wrap;gap:10px;align-items:center}}
.ctrl input{{font:14px ui-monospace,monospace;padding:8px 10px;border-radius:6px;border:1px solid var(--line);background:var(--bg);color:var(--fg);min-width:0;width:180px}}
.ctrl button{{font:700 14px system-ui;padding:9px 22px;border-radius:6px;border:0;cursor:pointer}}
.ctrl button:disabled{{opacity:.35;cursor:default}}
.start{{background:var(--acc);color:#06231a}}.stop{{background:var(--neg);color:#2a0705}}
.cstate{{font-weight:700}}.cstate.on{{color:var(--pos)}}.cstate.off{{color:var(--warn)}}
.cmsg{{color:var(--muted);font-size:13px}}
.topr{{display:flex;align-items:center;gap:8px}}
.live{{font:600 12px system-ui;padding:4px 10px;border-radius:999px;border:1px solid var(--line);background:transparent;
  color:var(--pos);cursor:pointer}}.live.off{{color:var(--warn)}}
.charts{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,420px),1fr));gap:14px}}
.chart{{width:100%;height:auto;display:block}}.chart .grid{{stroke:var(--line);stroke-width:1}}
.chart .zero{{stroke:var(--muted);stroke-width:1;stroke-dasharray:4 3}}.chart .ax{{fill:var(--muted);font:11px ui-monospace,monospace}}
.legend{{display:flex;flex-wrap:wrap;gap:12px;margin-top:6px;font-size:12px;color:var(--muted)}}
.lg i{{display:inline-block;width:10px;height:3px;border-radius:2px;margin-right:6px;vertical-align:middle}}
.nnpill{{font-size:11px;padding:2px 8px;border-radius:999px;margin-left:6px;letter-spacing:.04em}}
.nnpill.on{{background:#1d3a2f;color:var(--pos)}}.nnpill.off{{background:#3a2f17;color:var(--warn)}}
.thoughts{{max-height:560px;overflow-y:auto;display:grid;gap:10px}}
.th{{border-left:3px solid var(--line);padding:4px 0 4px 10px}}
.th-h{{display:flex;flex-wrap:wrap;align-items:baseline;gap:6px 10px}}.th-h b{{font-weight:600}}
.th-t{{color:var(--muted);font:11px ui-monospace,monospace;margin-left:auto}}
.th ul,.plan{{margin:6px 0 0;padding-left:18px;color:#c9d6d0;font-size:13px;line-height:1.5}}
.tag{{font:700 10px system-ui;letter-spacing:.06em;padding:2px 6px;border-radius:4px;background:#1f2a26;color:var(--muted)}}
.k-data{{background:#17283a;color:#7cb7f0}}.k-train{{background:#2a2140;color:#b9a2f5}}.k-decide{{background:#1d3a2f;color:var(--pos)}}
.k-result{{background:#3a3417;color:#f0d36a}}.k-plan{{background:#1f2a26;color:#a8c2b8}}.k-warn{{background:#3a2017;color:var(--warn)}}
.imp{{display:grid;grid-template-columns:minmax(0,190px) 1fr;gap:10px;align-items:center;font-size:12px;margin:5px 0;color:#c9d6d0}}
.cfgcell{{font-size:12px;white-space:normal;min-width:220px;text-align:left}}
.bar{{height:6px;background:var(--line);border-radius:3px;overflow:hidden}}.bar i{{display:block;height:100%;background:var(--acc)}}.small{{font-size:12px;margin:8px 0 0}}
pre{{margin:0;max-height:420px;overflow:auto;font:12px/1.5 ui-monospace,Menlo,monospace;color:#c9d6d0;white-space:pre-wrap}}
</style></head><body><div class="wrap">
<div class="top"><h1>Vol Grid Bot</h1><div class="topr"><button type="button" class="live" id="live-btn">Обновление: вкл</button><span class="pill">{escape(str(s['mode']))}</span></div></div>
{err}
<div class="panel">{controls}</div>
<div class="panel"><div class="kv">
  <div><span>Состояние</span><b>{escape(str(s['state']))}</b></div>
  <div><span>Баланс USDT</span><b>{_fmt(s['balance'])}</b></div>
  <div><span>Маржа / плечо</span><b>{_fmt(s['budget'])} $ × {_fmt(s['leverage'])}</b></div>
  <div><span>Работает</span><b>{s['uptime_min']} мин</b></div>
  <div><span>PnL за сутки (UTC)</span><b>{_fmt(s.get('day_pnl'), 2)} $</b></div>
</div></div>
<div class="panel"><h2>Поточні сітки</h2>{grid_html}</div>
<div class="panel"><h2>Найбільше рухів вгору-вниз за 30 хв{scan_h}</h2>
<div class="scroll"><table><tr><th>Монета</th><th>Рухів</th><th>Сер. амплітуда</th><th>Діапазон 30хв</th><th>Тренд (ER)</th><th>Оборот 24г</th></tr>{scan_rows}</table></div>
<p class="muted small">Рух = повний хід вгору або вниз не менше порога. Чим більше рухів і менший тренд (ER), тим краще для сітки. Натисни на монету — вона підставиться в поле.</p></div>
<div class="panel"><h2>Закрытые сетки</h2>
<div class="scroll"><table><tr><th>Время</th><th>Монета</th><th>Исполн.</th><th>Прибыль ≈</th><th>Причина</th></tr>{hist}</table></div></div>
<div class="panel"><h2>Лог (новое сверху)</h2><pre>{logs}</pre></div>
<p class="muted">Страница обновляется каждые 5 сек. Прибыль — оценка бота; точные цифры в истории Bybit.</p>
<div class="daybadge {'pos' if today >= 0 else 'neg'}"><small>Сьогодні (UTC)</small><b>{'+' if today >= 0 else '−'}{abs(today):.2f} $</b></div>
</div>
<script>
// Обновление без перезагрузки: раз в 5 сек подменяем содержимое на месте и оставляем на экране то,
// что сейчас читаешь (прокрутка страницы, лога и мыслей не прыгает). Пока выделен текст — не обновляем.
let paused = false;
const keyIn = () => document.querySelector('input[name=key]:not([type=hidden])');
const pIns = () => [...document.querySelectorAll('input[data-p]')];
try {{ const k = keyIn(); if (k) k.value = localStorage.getItem('ctrlKey') || ''; }} catch (e) {{}}
document.addEventListener('submit', e => {{
  const k = keyIn();
  if (k) document.querySelectorAll('input[name=key][type=hidden]').forEach(h => {{ h.value = k.value; }});
  try {{ if (k) localStorage.setItem('ctrlKey', k.value); }} catch (er) {{}}
}});
function paintBtn() {{
  const b = document.getElementById('live-btn');
  if (b) {{ b.textContent = paused ? 'Обновление: пауза' : 'Обновление: вкл'; b.classList.toggle('off', paused); }}
}}
document.addEventListener('click', e => {{
  if (e.target && e.target.id === 'live-btn') {{ paused = !paused; paintBtn(); if (!paused) refresh(); }}
}});
const SCROLLS = '.thoughts, pre, .scroll';
// что сейчас вверху видимой области: строка лога или запись мыслей (+ сдвиг внутри неё)
function anchorOf(el) {{
  if (el.tagName === 'PRE') {{
    const lines = el.textContent.split('\\n'), lh = el.scrollHeight / Math.max(lines.length, 1);
    const i = Math.floor(el.scrollTop / lh);
    return {{ pre: true, text: lines[i], off: el.scrollTop - i * lh }};
  }}
  const r = el.getBoundingClientRect();
  const k = [...el.children].find(c => c.getBoundingClientRect().bottom > r.top + 1);
  return k ? {{ text: k.textContent.slice(0, 300), off: k.getBoundingClientRect().top - r.top }} : null;
}}
// новое добавляется сверху: возвращаем на экран ту же строку / ту же запись, что читал
function restore(el, o) {{
  el.scrollLeft = o.left;
  if (!(o.top > 0 || o.hover) || !o.a) return;
  if (o.a.pre) {{
    const lines = el.textContent.split('\\n'), lh = el.scrollHeight / Math.max(lines.length, 1);
    const i = lines.indexOf(o.a.text);
    el.scrollTop = i >= 0 ? i * lh + o.a.off : o.top;
    return;
  }}
  el.scrollTop = o.top;
  const k = [...el.children].find(c => c.textContent.slice(0, 300) === o.a.text);
  if (k) el.scrollTop += k.getBoundingClientRect().top - el.getBoundingClientRect().top - o.a.off;
}}
async function refresh() {{
  if (paused || document.hidden) return;
  const sel = window.getSelection && window.getSelection();
  if (sel && sel.toString()) return;
  const k = keyIn();
  if (document.activeElement && document.activeElement.tagName === 'INPUT') return;
  let html;
  try {{ html = await (await fetch(location.pathname, {{ cache: 'no-store' }})).text(); }} catch (e) {{ return; }}
  const nxt = new DOMParser().parseFromString(html, 'text/html').querySelector('.wrap');
  const cur = document.querySelector('.wrap');
  if (!nxt || !cur || paused) return;
  const old = [...cur.querySelectorAll(SCROLLS)].map(el => ({{ top: el.scrollTop, left: el.scrollLeft,
    hover: el.matches(':hover'), a: anchorOf(el) }}));
  const pkey = p => (p.querySelector('h2, h1') || {{}}).textContent || p.className;
  const panels = [...cur.children];
  const ap = panels.find(p => p.getBoundingClientRect().bottom > 0);
  const aKey = ap ? pkey(ap) : null, aTop = ap ? ap.getBoundingClientRect().top : 0, aIdx = panels.indexOf(ap);
  const keyVal = k ? k.value : '';
  const dirty = {{}};
  pIns().forEach(i => {{ if (i.value !== i.defaultValue) dirty[i.name] = i.value; }});
  cur.innerHTML = nxt.innerHTML;
  const k2 = keyIn();
  if (k2) k2.value = keyVal;
  pIns().forEach(i => {{ if (i.name in dirty) i.value = dirty[i.name]; }});
  [...cur.querySelectorAll(SCROLLS)].forEach((el, i) => {{ if (old[i]) restore(el, old[i]); }});
  if (ap) {{
    const np = [...cur.children].find(p => pkey(p) === aKey) || cur.children[aIdx];
    if (np) window.scrollBy(0, np.getBoundingClientRect().top - aTop);
  }}
  paintBtn();
}}
setInterval(refresh, 5000);
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        if self.path.startswith("/api/status"):
            body, ctype = json.dumps(snapshot(), ensure_ascii=False, default=str).encode(), "application/json"
        elif self.path in ("/", "/index.html"):
            body, ctype = render().encode(), "text/html; charset=utf-8"
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # noqa: N802
        n = int(self.headers.get("Content-Length") or 0)
        form = parse_qs(self.rfile.read(min(n, 4096)).decode("utf-8", "ignore"))
        key = (form.get("key") or [""])[0]
        if CONTROL_KEY and not hmac.compare_digest(key, CONTROL_KEY):
            CONTROL["msg"] = "Неверный ключ управления"
        elif self.path.startswith("/api/stop"):
            if not CONTROL["paused"]:
                CONTROL["paused"] = True
                CONTROL["msg"] = "Остановка: снимаю ордера и закрываю позицию…"
                logging.getLogger("grid").info("СТОП со страницы")
        elif self.path.startswith("/api/params"):
            raw = (form.get("symbol") or [""])[0]
            sym = "".join(ch for ch in raw.upper() if ch.isalnum())
            if sym and not sym.endswith("USDT"):
                sym += "USDT"
            if sym != CONTROL["symbol"]:
                set_symbol(sym)
            set_params(form)
            CONTROL["msg"] = "Збережено: " + (sym or "монету не вибрано")
            logging.getLogger("grid").info("Параметри зі сторінки: %s %s", sym or "—", PARAMS)
        elif self.path.startswith("/api/scan"):
            if SCAN_FN and not SCAN["running"]:
                set_params(form)
                SCAN_FN()
                CONTROL["msg"] = "Шукаю монети з найбільшою кількістю рухів за 30 хв…"
        elif self.path.startswith("/api/start"):
            if CONTROL["paused"]:
                CONTROL["top"] = 10 if self.path.startswith("/api/start10") else 5 if self.path.startswith("/api/start5") else 0
                set_params(form)
                CONTROL["paused"] = False
                CONTROL["msg"] = "Запущен"
                logging.getLogger("grid").info("СТАРТ со страницы")
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(303)
        self.send_header("Location", "/")
        self.end_headers()

    def log_message(self, *_):
        pass


def start():
    """Запустить страницу в фоне. Railway передаёт порт в переменной PORT."""
    logging.getLogger("grid").addHandler(RingHandler())
    port = int(os.getenv("PORT") or 8080)
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    logging.getLogger("grid").info("Страница состояния на порту %d", port)
