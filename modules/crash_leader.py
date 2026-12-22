"""
股災逆勢族群監控：大盤恐慌時，找出逆勢放量、並在同一細產業集結的股票。

  1. 大盤：加權指數跌幅 > 1.5% 或跌破 20 日均線（不成立就不掃個股）
  2. 抗跌：（漲幅 > 2% 或 超額報酬 > 3.5%）且 現價 > 20 日均線
  3. 量能：當日量 > 過去 20 日均量 × 1.5，且成交金額 ≥ 5,000 萬
  4. 族群：同一細產業／概念 ≥ 3 檔 → 高優先級警報

盤中（09:30–13:25 每 5 分鐘）：現價當收盤，成交量線性外推成全日量；金額用「已成交」不外推。
  同一族群每日只警報一次。
收盤（13:37）：用實際收盤與成交量發總結。
均線都含當日（前 19 日收盤 + 現價）；20 日均量不含當日。
"""
from __future__ import annotations

import json
import logging
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, time as dtime

import pandas as pd

logger = logging.getLogger(__name__)

INDEX_DROP_PCT = 1.5
STOCK_GAIN_PCT = 2.0
EXCESS_RETURN_PCT = 3.5
VOLUME_MULT = 1.5
MIN_AMOUNT = 50_000_000
MIN_GROUP_HITS = 3
SNAPSHOT_BATCH = 500          # Shioaji 單次 snapshots 上限
_TOTAL_TRADING_MINUTES = 270
_EVENT = {False: "crash_leader_alert", True: "crash_leader_close"}


@dataclass
class Market:
    price: float
    change_pct: float
    ma20: float | None        # 歷史資料不足或過期時為 None

    @property
    def is_panic(self) -> bool:
        return self.change_pct < -INDEX_DROP_PCT or (
            self.ma20 is not None and self.price < self.ma20)


@dataclass
class Baseline:
    close_sum19: float
    vol_avg20: float          # 股
    prev_close: float


# ── 純函式 ──────────────────────────────────────────────────────────────

def build_baselines(price_data: dict[str, pd.DataFrame], today: date
                    ) -> tuple[dict[str, Baseline], date | None]:
    """回傳 (各股基準, 快取最新交易日)。資料落後多數股票者剔除，避免用錯均線。"""
    hist = {}
    for sid, df in price_data.items():
        df = df[df["date"].dt.date < today].dropna(subset=["close", "Trading_Volume"])
        if len(df) >= 20:
            hist[sid] = df.tail(20)
    if not hist:
        return {}, None
    latest = Counter(d["date"].iloc[-1].date() for d in hist.values()).most_common(1)[0][0]
    return {
        sid: Baseline(float(d["close"].iloc[-19:].sum()),
                      float(d["Trading_Volume"].mean()),
                      float(d["close"].iloc[-1]))
        for sid, d in hist.items() if d["date"].iloc[-1].date() == latest
    }, latest


def volume_scale(now: datetime, is_close: bool) -> float:
    if is_close:
        return 1.0
    elapsed = (now - now.replace(hour=9, minute=0, second=0, microsecond=0)).total_seconds() / 60
    return _TOTAL_TRADING_MINUTES / min(max(elapsed, 5), _TOTAL_TRADING_MINUTES)


def check_stock(snap: dict, base: Baseline, market: Market, scale: float) -> dict | None:
    price = float(snap.get("last_price") or 0)
    lots = float(snap.get("total_volume") or 0)
    if price <= 0 or lots <= 0 or base.vol_avg20 <= 0:
        return None
    # 參考價已處理除權息；缺值才退回前日收盤
    ref = float(snap.get("reference_price") or base.prev_close)
    gain = (price - ref) / ref * 100
    excess = gain - market.change_pct
    if not (gain > STOCK_GAIN_PCT or excess > EXCESS_RETURN_PCT):
        return None
    if price <= (base.close_sum19 + price) / 20:
        return None
    vol_ratio = lots * 1000 * scale / base.vol_avg20
    if vol_ratio <= VOLUME_MULT:
        return None
    amount = float(snap.get("total_amount") or price * lots * 1000)
    if amount < MIN_AMOUNT:
        return None
    return {"stock_id": str(snap["stock_id"]), "stock_name": snap.get("stock_name") or "",
            "price": price, "gain_pct": round(gain, 2), "excess_pct": round(excess, 2),
            "vol_ratio": round(vol_ratio, 2), "amount": amount}


def group_hits(hits: list[dict], tags: dict[str, set[str]]) -> list[dict]:
    """依標籤分組，回傳達 MIN_GROUP_HITS 的族群；成員完全相同的標籤合併成一組。"""
    sizes = Counter(t for ts in tags.values() for t in ts)
    by_tag: dict[str, list[dict]] = {}
    for h in hits:
        for t in tags.get(h["stock_id"], ()):
            by_tag.setdefault(t, []).append(h)
    merged: dict[frozenset, dict] = {}
    for tag in sorted(by_tag, key=lambda t: (sizes[t], t)):
        members = by_tag[tag]
        if len(members) < MIN_GROUP_HITS:
            continue
        g = merged.setdefault(frozenset(m["stock_id"] for m in members), {
            "tags": [], "size": sizes[tag],
            "stocks": sorted(members, key=lambda m: -m["gain_pct"])})
        g["tags"].append(tag)
    # 觸發比例高的族群在前：3/8 比 3/120 更有意義
    return sorted(merged.values(), key=lambda g: (-len(g["stocks"]) / g["size"], -len(g["stocks"])))


def format_message(market: Market, groups: list[dict], hits: list[dict], *,
                   now: datetime, is_close: bool, notes: list[str]) -> str:
    title = "收盤總結" if is_close else "盤中警報"
    head = f"🚨🚨 股災逆勢族群 {title}" if groups else f"📋 股災逆勢股 {title}（尚無族群集結）"
    if market.ma20 is None:
        ma = "20日線資料不足"
    else:
        ma = f"{'跌破' if market.price < market.ma20 else '高於'}20日線 {market.ma20:,.0f}"
    lines = [f"{head}（{now:%H:%M}）",
             f"大盤 {market.price:,.0f}（{market.change_pct:+.2f}%），{ma}",
             f"全市場符合 {len(hits)} 檔", ""]

    def row(h):
        return (f"  {h['stock_id']} {h['stock_name']} {h['price']:g}（{h['gain_pct']:+.1f}%）"
                f" 超額{h['excess_pct']:+.1f}% 量{h['vol_ratio']:.1f}x {h['amount'] / 1e8:.1f}億")

    for g in groups[:8]:
        label = " / ".join(g["tags"][:3])
        lines.append(f"🔥 [{label}] {len(g['stocks'])} 檔（族群共 {g['size']} 檔）")
        lines += [row(h) for h in g["stocks"][:6]]
        if len(g["stocks"]) > 6:
            lines.append(f"  …另 {len(g['stocks']) - 6} 檔")
        lines.append("")
    if len(groups) > 8:
        lines += [f"…另 {len(groups) - 8} 個族群", ""]
    if not groups:
        lines += [row(h) for h in sorted(hits, key=lambda h: -h["excess_pct"])[:10]] + [""]
    lines += [f"⚠ {n}" for n in notes]
    if not is_close:
        lines.append("⚠ 量比為預估全日量，早盤容易偏高；未收盤，留意開高走低")
    lines.append("📊 報價來源：Shioaji")
    return "\n".join(lines)


# ── 資料載入 ────────────────────────────────────────────────────────────

_day_cache: dict[str, tuple[date, object]] = {}
_alerted_mem: set[tuple[date, str]] = set()


def _load_index_history(today: date) -> pd.DataFrame:
    """TAIEX 日K（當日成功抓一次即快取）；FinMind 失敗退回本機快取。"""
    hit = _day_cache.get("index")
    if hit and hit[0] == today:
        return hit[1]
    from data.finmind_client import get_daily_price
    from db.price_cache import load_prices, save_prices
    try:
        df = get_daily_price("TAIEX", days=60)
        if not df.empty:
            save_prices("TAIEX", df)
            _day_cache["index"] = (today, df)
            return df
    except Exception as exc:
        logger.warning("TAIEX 日K更新失敗，改用本機快取：%s", exc)
    return load_prices("TAIEX", lookback_days=40)


def _load_market(adapter, today: date) -> Market | None:
    snap = adapter.get_taiex_snapshot()
    if not snap:
        return None
    price, ma20 = snap["last_price"], None
    df = _load_index_history(today)
    if not df.empty:
        df = df[df["date"].dt.date < today].dropna(subset=["close"])
    # 超過 12 天沒更新（長假上限）視為過期，不拿來算均線
    if len(df) >= 19 and (today - df["date"].iloc[-1].date()).days <= 12:
        ma20 = (float(df["close"].iloc[-19:].sum()) + price) / 20
    change = snap.get("change_rate")
    if change is None:
        if df.empty:
            return None
        prev = float(df["close"].iloc[-1])
        change = (price - prev) / prev * 100
    return Market(price, float(change), ma20)


def _load_universe(today: date) -> tuple[pd.DataFrame, dict[str, Baseline], date | None]:
    hit = _day_cache.get("universe")
    if hit and hit[0] == today:
        return hit[1]
    from data.finmind_client import get_stock_list
    from db.price_cache import load_prices_multi
    info = get_stock_list()
    # 普通股：4 位數且非 0 開頭（排除 ETF）
    info = info[info["stock_id"].astype(str).str.fullmatch(r"[1-9]\d{3}")]
    prices = load_prices_multi(info["stock_id"].astype(str).tolist(),
                               start_date=(today - timedelta(days=60)).isoformat())
    baselines, latest = build_baselines(prices, today)
    result = (info, baselines, latest)
    index_df = _load_index_history(today)
    index_days = [d.date() for d in index_df["date"] if d.date() < today] if not index_df.empty else []
    # 日K落後大盤時不快取，下一輪再讀（背景抓取可能正在補）
    if latest and (not index_days or latest >= index_days[-1]):
        _day_cache["universe"] = (today, result)
    return result


def _load_tags(info: pd.DataFrame) -> tuple[dict[str, set[str]], bool]:
    """回傳 (標籤, 是否有細產業)。無細產業資料時退回官方大分類。"""
    from db.sub_industry import load_concept_tags, load_sub_industry_tags
    universe = set(info["stock_id"].astype(str))
    fine = load_sub_industry_tags()
    base = fine or {str(r.stock_id): {f"大分類｜{r.industry_category}"}
                    for r in info.itertuples() if r.industry_category}
    tags = {sid: set(ts) for sid, ts in base.items() if sid in universe}
    for sid, ts in load_concept_tags().items():
        if sid in universe:
            tags.setdefault(sid, set()).update(ts)
    return tags, bool(fine)


def _sent_today(event_type: str, today: date) -> list[dict]:
    from db.event_log import query_events
    out = []
    for e in query_events(event_type=event_type, date_from=today.isoformat()):
        try:
            out.append(json.loads(e["payload_json"] or "{}"))
        except ValueError:
            out.append({})
    return out


# ── 入口 ────────────────────────────────────────────────────────────────

def run_crash_leader_check(*, is_close: bool = False, now: datetime | None = None) -> int:
    """執行一輪檢查，回傳是否推播（0/1）。"""
    from broker.shioaji_adapter import get_adapter
    from db.event_log import log_event
    from notifications.telegram_notify import send_stock_alert

    now = now or datetime.now()
    today = now.date()
    if not is_close and not dtime(9, 30) <= now.time() < dtime(13, 26):
        return 0
    event = _EVENT[is_close]
    sent = _sent_today(event, today)
    if is_close and sent:
        return 0

    adapter = get_adapter()
    if not adapter.is_logged_in():
        adapter.login()
    market = _load_market(adapter, today)
    if market is None:
        logger.warning("股災逆勢族群：取不到加權指數，本輪略過")
        if is_close:
            log_event("crash_leader_skipped", module="crash_leader", severity="warning",
                      summary="股災逆勢族群：取不到加權指數，收盤總結略過")
            send_stock_alert("⚠ 股災逆勢族群收盤總結略過：取不到加權指數報價（不代表無標的）")
        return 0
    if not market.is_panic:
        return 0

    info, baselines, latest = _load_universe(today)
    sids = sorted(baselines)
    snaps: dict[str, dict] = {}
    for i in range(0, len(sids), SNAPSHOT_BATCH):
        snaps.update(adapter.get_snapshots(sids[i:i + SNAPSHOT_BATCH]))

    scale = volume_scale(now, is_close)
    hits = [h for sid, s in snaps.items()
            if sid in baselines and (h := check_stock(s, baselines[sid], market, scale))]
    tags, has_fine = _load_tags(info)
    groups = group_hits(hits, tags)

    notes = []
    if not has_fine:
        notes.append("無細產業資料（需 FinMind backer/sponsor），暫用官方大分類，族群訊號較粗")
    incomplete = len(snaps) < len(info) * 0.8
    if incomplete:
        notes.append(f"資料不完整：僅檢查 {len(snaps)}/{len(info)} 檔")
    if latest and "index" in _day_cache:
        idx_days = [d.date() for d in _day_cache["index"][1]["date"] if d.date() < today]
        if idx_days and latest < idx_days[-1]:
            notes.append(f"個股日K只到 {latest}，均線與均量可能失準")

    if is_close:
        if not hits and not incomplete:
            return 0
        report = groups
    else:
        done = {t for p in sent for t in p.get("tags", [])}
        done |= {t for d, t in _alerted_mem if d == today}
        # 同組任一標籤已報過就不重報
        report = [g for g in groups if not done & set(g["tags"])]
        if not report:
            return 0

    ok = send_stock_alert(format_message(market, report, hits, now=now,
                                         is_close=is_close, notes=notes))
    reported = [t for g in report for t in g["tags"]]
    if ok and not is_close:
        _alerted_mem.update((today, t) for t in reported)
    log_event(
        event if ok else f"{event}_failed", module="crash_leader",
        severity="warning" if ok else "error",
        summary=f"股災逆勢族群{'收盤' if is_close else '盤中'}：{len(report)} 族群 / {len(hits)} 檔"
                f"（大盤 {market.change_pct:+.2f}%，{'成功' if ok else '失敗'}）",
        payload={"tags": reported, "index": market.price, "index_pct": market.change_pct,
                 "index_ma20": market.ma20, "checked": len(snaps), "hits": hits,
                 "groups": [{"tags": g["tags"], "size": g["size"],
                             "stocks": [s["stock_id"] for s in g["stocks"]]} for g in report]})
    return 1 if ok else 0
