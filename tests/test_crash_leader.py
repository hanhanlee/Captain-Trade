"""股災逆勢族群：條件邊界、分組、去重與端到端流程。"""
from datetime import date, datetime

import pandas as pd
import pytest

from modules import crash_leader as cl

TODAY = date(2026, 12, 22)
NOW = datetime(2026, 12, 22, 11, 15)          # 已過 135 分 → 外推 2 倍
PANIC = cl.Market(38000, -2.0, 38500)
BASE = cl.Baseline(close_sum19=1900, vol_avg20=1_000_000, prev_close=100)


def snap(sid="1101", price=103.0, lots=1000, ref=100.0, **kw):
    return {"stock_id": sid, "stock_name": "X", "last_price": price,
            "reference_price": ref, "total_volume": lots, **kw}


@pytest.mark.parametrize("pct,ma20,expected", [
    (-1.6, 30000, True), (-1.5, 30000, False), (0.5, 39000, True),
    (0.5, 30000, False), (-1.6, None, True), (-1.0, None, False)])
def test_market_filter(pct, ma20, expected):
    assert cl.Market(38000, pct, ma20).is_panic is expected


def test_stock_conditions():
    assert cl.check_stock(snap(), BASE, PANIC, 2.0)
    # 只漲 1.6%，但超額 3.6% → 通過；超額恰 3.5% → 不通過
    assert cl.check_stock(snap(price=101.6), BASE, PANIC, 2.0)
    assert cl.check_stock(snap(price=101.5), BASE, PANIC, 2.0) is None
    # 低於 20 日均線
    high = cl.Baseline(2200, 1_000_000, 100)
    assert cl.check_stock(snap(), high, PANIC, 2.0) is None
    # 量比恰 1.5 倍不通過
    assert cl.check_stock(snap(lots=750), BASE, PANIC, 2.0) is None
    # 金額用已成交，不外推
    assert cl.check_stock(snap(total_amount=49_999_999), BASE, PANIC, 2.0) is None
    # 停牌 / 無成交
    assert cl.check_stock(snap(price=0), BASE, PANIC, 2.0) is None


def test_volume_scale():
    assert cl.volume_scale(NOW, False) == 2.0
    assert cl.volume_scale(NOW, True) == 1.0


def history(last="2026-12-21", close=100.0):
    d = pd.bdate_range(end=last, periods=25)
    return pd.DataFrame({"date": d, "close": close, "Trading_Volume": 1_000_000.0})


def test_baselines_exclude_today_and_stale():
    with_today = history("2026-12-22")
    with_today.loc[24, ["close", "Trading_Volume"]] = [999, 9e9]
    out, latest = cl.build_baselines(
        {"1": history(), "2": with_today, "3": history("2026-12-10")}, TODAY)
    assert latest == date(2026, 12, 21) and set(out) == {"1", "2"}
    assert out["2"].close_sum19 == 1900 and out["2"].vol_avg20 == 1_000_000


def test_grouping_threshold_merge_and_order():
    hits = [{"stock_id": str(i), "gain_pct": i} for i in range(1, 6)]
    tags = {"1": {"A", "B", "大"}, "2": {"A", "B", "大"}, "3": {"A", "B", "大"},
            "4": {"C", "大"}, "5": {"C", "大"}, "6": {"大"}, "7": {"大"}}
    g = cl.group_hits(hits, tags)
    assert [x["tags"] for x in g] == [["A", "B"], ["大"]]      # C 只有 2 檔
    assert g[0]["size"] == 3 and len(g[1]["stocks"]) == 5


@pytest.fixture
def env(monkeypatch):
    ids = ["1101", "1102", "1103", "1104"]
    state = {"sent": [], "events": [], "index_pct": -2.0, "ok": True}

    class Adapter:
        def is_logged_in(self): return True
        def get_taiex_snapshot(self):
            return state["index_pct"] is not None and {
                "last_price": 38000.0, "change_rate": state["index_pct"]} or None
        def get_snapshots(self, sids):
            state["scanned"] = True
            return {s: snap(s) for s in sids}

    import broker.shioaji_adapter as sa
    import data.finmind_client as fc
    import db.event_log as ev
    import db.price_cache as pc
    import db.sub_industry as si
    import notifications.telegram_notify as tg
    monkeypatch.setattr(sa, "get_adapter", lambda: Adapter())
    monkeypatch.setattr(fc, "get_daily_price", lambda *a, **k: history(close=37000.0))
    monkeypatch.setattr(fc, "get_stock_list", lambda: pd.DataFrame(
        {"stock_id": ids + ["0050"], "stock_name": "X", "industry_category": "水泥"}))
    monkeypatch.setattr(pc, "save_prices", lambda *a, **k: 0)
    monkeypatch.setattr(pc, "load_prices_multi", lambda s, **k: {i: history() for i in s})
    monkeypatch.setattr(si, "load_sub_industry_tags", lambda: {i: {"水泥｜熟料"} for i in ids})
    monkeypatch.setattr(si, "load_concept_tags", lambda: {})
    monkeypatch.setattr(ev, "log_event", lambda t, **k: state["events"].append((t, k)))
    monkeypatch.setattr(ev, "query_events", lambda **k: [])
    monkeypatch.setattr(tg, "send_stock_alert",
                        lambda m: (state["sent"].append(m), state["ok"])[1])
    cl._day_cache.clear(); cl._alerted_mem.clear()
    yield state
    cl._day_cache.clear(); cl._alerted_mem.clear()


def test_intraday_alerts_once_then_close_summary(env):
    assert cl.run_crash_leader_check(now=NOW) == 1
    assert "🚨🚨" in env["sent"][0] and "水泥｜熟料" in env["sent"][0]
    assert cl.run_crash_leader_check(now=NOW) == 0            # 同族群不重報
    # 收盤不外推：1000 張 = 1.0x → 無命中，不發
    assert cl.run_crash_leader_check(is_close=True, now=NOW.replace(hour=13, minute=37)) == 0


def test_failed_send_is_retried(env):
    env["ok"] = False
    assert cl.run_crash_leader_check(now=NOW) == 0
    env["ok"] = True
    assert cl.run_crash_leader_check(now=NOW) == 1


def test_calm_market_skips_stock_scan(env):
    env["index_pct"] = 0.3
    assert cl.run_crash_leader_check(now=NOW) == 0
    assert "scanned" not in env and not env["sent"]


def test_missing_index_warns_only_at_close(env):
    env["index_pct"] = None
    cl.run_crash_leader_check(now=NOW)
    assert not env["sent"]
    cl.run_crash_leader_check(is_close=True, now=NOW)
    assert "取不到加權指數" in env["sent"][0]


def test_outside_window(env):
    assert cl.run_crash_leader_check(now=NOW.replace(hour=9, minute=25)) == 0
    assert not env["sent"]


def test_concept_csv(tmp_path):
    from db.sub_industry import load_concept_tags
    p = tmp_path / "c.csv"
    p.write_text("stock_id,tag\n2330,CoWoS\n2330,AI\n,x\n", encoding="utf-8-sig")
    assert load_concept_tags(p) == {"2330": {"概念｜CoWoS", "概念｜AI"}}


def test_sub_industry_cache_roundtrip(monkeypatch, tmp_path):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    import data.finmind_client as fc
    import db.database as database
    import db.sub_industry as si
    from db.models import Base
    eng = create_engine(f"sqlite:///{tmp_path}/t.db")
    Base.metadata.create_all(eng)
    monkeypatch.setattr(si, "init_db", lambda: None)
    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=eng))
    calls = []
    monkeypatch.setattr(fc, "get_industry_chain", lambda: calls.append(1) or pd.DataFrame({
        "stock_id": ["2330", "2330", "2330"], "industry": ["半導體"] * 3,
        "sub_industry": ["晶圓代工", "晶圓代工", ""], "date": "2026-01-01"}))
    assert si.load_sub_industry_tags() == {"2330": {"半導體｜晶圓代工"}}
    si.load_sub_industry_tags()
    assert len(calls) == 1                                    # TTL 內不重抓


def test_index_snapshot_relogins_on_expired_token(monkeypatch):
    from types import SimpleNamespace as NS
    from broker.shioaji_adapter import get_adapter
    a = get_adapter()

    def api(fail):
        def snapshots(contracts):
            if fail:
                raise RuntimeError("Token is expired")
            return [NS(close=38000.0, change_rate=-2.0)]
        return NS(snapshots=snapshots, Contracts=NS(Indexs=NS(TSE={"001": "TSE001"})))

    monkeypatch.setattr(a, "_api", api(True))
    monkeypatch.setattr(a, "_logged_in", True)

    def relogin():
        a._api = api(False)
        return True
    monkeypatch.setattr(a, "_maybe_relogin_after_token_expired", relogin)
    assert a.get_taiex_snapshot() == {"last_price": 38000.0, "change_rate": -2.0}
