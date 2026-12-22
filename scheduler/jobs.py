"""
排程任務
盤後自動執行：選股掃描 + 持股警示 → LINE 推播

執行方式：python scheduler/jobs.py
或在背景常駐：搭配 run_scheduler.py
"""
import random
import time
import logging
from datetime import datetime, time as dtime, timedelta
from pathlib import Path

import pandas as pd

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger

from data.finmind_client import get_stock_list, get_daily_price
from modules.scanner import run_scan
from modules.portfolio import run_portfolio_check
from modules.journal import get_all_trades, calc_performance
from db.database import init_db, get_session
from db.models import Portfolio
from notifications.line_notify import send_multicast, send_scan_results
from notifications.telegram_notify import (
    send_stock_alert as tg_alert,
    send_scan_results as tg_scan,
)
from db.event_log import log_event
from scheduler._guards import is_today_trading_day, skip_if_not_trading_day
from scripts.backup_gdrive import run_backup as _run_backup

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# 供 job_etf_holdings_update 安排一次性 retry 用；由 run_scheduler() 注入
_scheduler = None

_REPO_ROOT = Path(__file__).resolve().parent.parent
_TUNNEL_URL_FILE = _REPO_ROOT / "runtime" / "cloudflared_url.txt"
_HEARTBEAT_FILE = _REPO_ROOT / "runtime" / "scheduler.heartbeat"


def job_heartbeat():
    """每 60 秒寫 heartbeat，供 srock ensure 殭屍偵測（進程活著但排程卡死時重啟）。

    APScheduler 的 job 跑在 thread pool，長任務不會擋住這個 job；
    只有整個進程真的卡死（GIL deadlock、SQLite 鎖死等）heartbeat 才會停更。
    """
    try:
        _HEARTBEAT_FILE.parent.mkdir(parents=True, exist_ok=True)
        _HEARTBEAT_FILE.write_text(
            datetime.now().isoformat(timespec="seconds"), encoding="ascii"
        )
    except OSError:
        pass


@skip_if_not_trading_day
def job_daily_scan(top_n: int = 5, scan_count: int = 200):
    """
    盤後選股掃描任務（預設掃描前 200 檔）
    每日 14:45 執行（盤後 15 分鐘）
    """
    logger.info("開始盤後選股掃描...")
    try:
        stock_list = get_stock_list()
        if stock_list.empty:
            logger.warning("無法取得股票清單")
            return

        sample_ids = stock_list["stock_id"].head(scan_count).tolist()
        price_data = {}
        for sid in sample_ids:
            try:
                df = get_daily_price(sid, days=120)
                if not df.empty:
                    price_data[sid] = df
                time.sleep(0.05)
            except Exception:
                pass

        result_df, _, _ = run_scan(price_data=price_data, stock_info=stock_list)

        if result_df.empty:
            send_multicast("📊 今日選股雷達：無符合條件的股票")
            tg_alert("📊 今日選股雷達：無符合條件的股票")
            log_event("notification_sent", module="scheduler", severity="info",
                      summary="盤後選股推播：無入選股票",
                      payload={"channel": "line+telegram", "message_type": "daily_scan", "selected_count": 0})
        else:
            results = result_df.to_dict("records")
            send_scan_results(results, top_n=top_n)
            tg_scan(results, top_n=top_n)
            logger.info(f"選股完成，找到 {len(result_df)} 檔，已推播前 {top_n} 名")
            log_event("notification_sent", module="scheduler", severity="info",
                      summary=f"盤後選股推播：入選 {len(result_df)} 檔，推播前 {top_n} 名",
                      payload={"channel": "line+telegram", "message_type": "daily_scan",
                               "selected_count": len(result_df), "top_n": top_n})

    except Exception as e:
        logger.error(f"選股任務失敗：{e}")
        send_multicast(f"⚠️ 選股掃描失敗：{e}")
        tg_alert(f"⚠️ 選股掃描失敗：{e}")


def _overlay_live_price(df: pd.DataFrame, snap: dict) -> pd.DataFrame:
    """把 Shioaji snapshot 的即時價疊到日K df 末端。

    收盤前/收盤後 FinMind 日K 可能尚無今日列、或只有暫定收盤值，導致持股警示的
    現價落後實際。以 snapshot 的即時成交價覆蓋：
      - 末列已是今日 → 直接覆蓋 OHLCV
      - 末列早於今日 → 新增一列今日
    使 run_portfolio_check 取到的 close = 即時價。
    snapshot 量 total_volume 為「張」，乘 1000 轉「股」與 FinMind 對齊。
    """
    price = snap.get("last_price")
    if price is None or df is None or df.empty:
        return df

    today = pd.Timestamp(datetime.now().date())
    vol = snap.get("total_volume")
    new_row = {
        "date": today,
        "open": snap.get("open"),
        "max": snap.get("high"),
        "min": snap.get("low"),
        "close": float(price),
        "Trading_Volume": (float(vol) * 1000) if vol is not None else None,
    }

    df = df.copy()
    last_date = pd.Timestamp(df["date"].iloc[-1]).normalize()
    if last_date == today:
        for col, val in new_row.items():
            if col in df.columns and val is not None:
                df.iloc[-1, df.columns.get_loc(col)] = val
    else:
        df = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True)
    return df


@skip_if_not_trading_day
def job_portfolio_check():
    """
    持股警示任務
    每日 13:30（盤中）、14:35（盤後）執行

    現價取得：FinMind 日K 為底，再用 Shioaji 即時 snapshot 覆蓋今日收盤，
    避免收盤前/盤後 FinMind 尚未定案時用到暫定或落後的價格。
    """
    logger.info("開始持股警示檢查...")
    try:
        with get_session() as sess:
            rows = sess.query(Portfolio).all()
            holdings = [{
                "stock_id": r.stock_id,
                "stock_name": r.stock_name or "",
                "shares": r.shares,
                "cost_price": r.cost_price,
                "stop_loss": r.stop_loss,
                "take_profit": r.take_profit,
            } for r in rows]

        if not holdings:
            logger.info("持股清單為空，跳過")
            return

        price_data = {}
        for h in holdings:
            try:
                df = get_daily_price(h["stock_id"], days=90)
                if not df.empty:
                    price_data[h["stock_id"]] = df
                time.sleep(0.05)
            except Exception:
                pass

        # Shioaji 即時報價覆蓋今日收盤（失敗則沿用 FinMind，不阻斷）
        try:
            from broker.live_price import fetch_snapshots_safe
            snaps = fetch_snapshots_safe([h["stock_id"] for h in holdings])
            for sid, snap in snaps.items():
                if sid in price_data:
                    price_data[sid] = _overlay_live_price(price_data[sid], snap)
        except Exception as e:
            logger.debug("持股即時報價覆蓋略過：%s", e)

        stats_list, all_alerts = run_portfolio_check(holdings, price_data)

        if not all_alerts:
            logger.info("持股無警示")
            return

        from modules.portfolio import AlertLevel
        lines = ["💼 持股監控警示"]
        for a in all_alerts[:8]:
            emoji = "🔴" if a.level == AlertLevel.DANGER else "🟡"
            lines.append(f"\n{emoji} {a.stock_id} {a.stock_name}")
            lines.append(f"   {a.reason}")
            lines.append(f"   現價 {a.current_price} 元  損益 {a.pnl_pct:+.1f}%")

        alert_msg = "\n".join(lines)
        send_multicast(alert_msg)
        tg_alert(alert_msg)
        logger.info(f"推播 {len(all_alerts)} 則警示")
        log_event("notification_sent", module="scheduler", severity="warning",
                  summary=f"持股警示推播：{len(all_alerts)} 則",
                  payload={"channel": "line+telegram", "message_type": "portfolio_alert",
                           "alert_count": len(all_alerts)})

    except Exception as e:
        logger.error(f"持股警示任務失敗：{e}")


def _gather_close_correction_ids() -> list[str]:
    """蒐集收盤補正目標：持股 + 四軌 watchlist + 近期選股候選（去重）。"""
    ids: set[str] = set()

    # 持股
    try:
        with get_session() as sess:
            ids |= {str(r.stock_id) for r in sess.query(Portfolio).all()}
    except Exception as e:
        logger.debug("收盤補正取持股清單失敗：%s", e)

    # 四軌 watchlist（V5 主/late 共用 v5_sniper_watchlist）
    try:
        from db import (
            n_pattern_watchlist as n_wl,
            v3_breakout_watchlist as v3_wl,
            v5_sniper_watchlist as v5_wl,
        )
        for wl in (n_wl, v3_wl, v5_wl):
            try:
                ids |= {str(it["stock_id"]) for it in wl.today_all()}
            except Exception as e:
                logger.debug("收盤補正取 %s watchlist 失敗：%s", wl.__name__, e)
    except Exception as e:
        logger.debug("收盤補正載入 watchlist 模組失敗：%s", e)

    # 近期選股候選（最近 5 場、各取前 20）
    try:
        from db.scan_history import load_scan_history, load_session_results
        for rec in load_scan_history(limit=5):
            df = load_session_results(rec["id"])
            if not df.empty and "stock_id" in df.columns:
                ids |= {str(s) for s in df["stock_id"].dropna().head(20)}
    except Exception as e:
        logger.debug("收盤補正取選股候選失敗：%s", e)

    return sorted(i for i in ids if i)


@skip_if_not_trading_day
def job_shioaji_close_correction():
    """
    13:35 收盤補正：用 Shioaji 即時 snapshot 把當日真實收盤寫進 price_cache。

    台股 13:30 收盤集合競價後 snapshot 即為定案收盤，比 FinMind 日K 定案（約 14:30 後）
    與 Yahoo Bridge（13:45+，常抓到收盤集合競價前的價）都早且準。
    以 replace=True 覆蓋；因排在 Yahoo Bridge 之前，Yahoo 的 INSERT OR IGNORE 不會蓋掉本值，
    FinMind 在 15:00 前被交易日 gate 擋住、之後見今日快取直接跳過，故本值得以保留。
    Shioaji 不可用（未登入/token 過期/cooldown）時略過，保留 Yahoo/FinMind 後援。
    """
    logger.info("開始 Shioaji 收盤補正...")
    try:
        ids = _gather_close_correction_ids()
        if not ids:
            logger.info("收盤補正：無目標股票，略過")
            return

        from broker.live_price import fetch_snapshots_safe
        snaps = fetch_snapshots_safe(ids)
        if not snaps:
            logger.info("收盤補正：Shioaji 無報價（未登入或失敗），略過")
            return

        today = pd.Timestamp(datetime.now().date())
        rows = []
        for sid, snap in snaps.items():
            price = snap.get("last_price")
            if price is None:
                continue
            vol = snap.get("total_volume")
            rows.append({
                "stock_id": str(sid),
                "date": today,
                "open": snap.get("open"),
                "max": snap.get("high"),
                "min": snap.get("low"),
                "close": float(price),
                # snapshot total_volume 單位為「張」，乘 1000 轉「股」與 FinMind 對齊
                "Trading_Volume": (float(vol) * 1000) if vol is not None else None,
            })

        if not rows:
            logger.info("收盤補正：snapshot 無有效收盤價，略過")
            return

        from db.price_cache import save_prices_batch
        saved = save_prices_batch(pd.DataFrame(rows))
        logger.info("收盤補正完成：寫入 %d 檔（目標 %d 檔）", saved, len(ids))
        log_event(
            "shioaji_close_correction",
            module="scheduler",
            severity="info",
            summary=f"Shioaji 收盤補正：{saved} 檔寫入 price_cache（目標 {len(ids)} 檔）",
            payload={"target_count": len(ids), "written": saved},
        )
    except Exception as e:
        logger.error("Shioaji 收盤補正失敗：%s", e, exc_info=True)


def job_shioaji_ensure_login():
    """確保 Shioaji 已登入 —— 讓即時報價不必等使用者開網頁才連線。

    呼叫時機：
      1. 排程服務啟動時（= Windows 登入後 AutoStart 跑 `srock up` 拉起 scheduler）
         → 等同「Windows 一登入就自動登入 Shioaji」。
      2. 每個交易日 08:45（盤前，早於 09:00 開盤）再確保一次，避免隔夜 token 失效。
    已登入則跳過；金鑰未設定或登入失敗只記 log，不中斷排程（盤中仍會退回
    FinMind/Yahoo 後援，且 adapter 收 401 會自動重登）。
    """
    try:
        from broker.shioaji_adapter import get_adapter
        adapter = get_adapter()
        if adapter.is_logged_in():
            logger.info("Shioaji 已登入，略過預登入")
            return
        ok = adapter.login()
        logger.info("Shioaji 預登入（啟動/盤前）：%s", "成功" if ok else "失敗")
    except Exception as e:
        logger.error("Shioaji 預登入失敗：%s", e, exc_info=True)


@skip_if_not_trading_day
def job_intraday_monitor():
    """
    盤中持股監控 + N 字底突破偵測（同輪順帶跑，共用 Shioaji 連線）。
    週一到週五 09:00–13:30，每分鐘執行一次。
    CronTrigger 設 hour="9-13"，函式內自行截止在 13:30。
    兩段獨立 try/except，N 字底失敗不影響持股監控。
    N 字底事件由 run_n_pattern_check 內部在推播成功/失敗時寫 event_log，
    本函式不額外寫 heartbeat。
    """
    now = datetime.now().time()
    if now > dtime(13, 30):
        return

    try:
        from modules.intraday_monitor import run_intraday_check
        sent = run_intraday_check()
        if sent:
            logger.info(f"盤中監控：推播 {sent} 則警示")
    except Exception as e:
        logger.error(f"盤中監控任務失敗：{e}")

    try:
        from modules.intraday_n_pattern import run_n_pattern_check
        n_sent = run_n_pattern_check()
        if n_sent:
            logger.info(f"盤中 N 字底突破：推播 {n_sent} 則")
    except Exception as e:
        logger.error(f"盤中 N 字底突破檢查失敗：{e}")

    try:
        from modules.intraday_v3_breakout import run_v3_breakout_check
        v3_sent = run_v3_breakout_check()
        if v3_sent:
            logger.info(f"盤中 V3 三線齊穿：推播 {v3_sent} 則")
    except Exception as e:
        logger.error(f"盤中 V3 三線齊穿檢查失敗：{e}")

    try:
        from modules.intraday_v5_breakout import run_v5_breakout_check
        v5_sent = run_v5_breakout_check()
        if v5_sent:
            logger.info(f"盤中 v5 狙擊手版突破：推播 {v5_sent} 則")
    except Exception as e:
        logger.error(f"盤中 v5 狙擊手版突破檢查失敗：{e}")

    try:
        from modules.intraday_v_reversal import run_v_reversal_check
        vr_sent = run_v_reversal_check()
        if vr_sent:
            logger.info(f"盤中搶V反轉預警：推播 {vr_sent} 則")
    except Exception as e:
        logger.error(f"盤中搶V反轉檢查失敗：{e}")


def job_v_reversal_watchlist_build():
    """每日 08:50 重建搶 V 反轉候選清單（寫 db.v_reversal_watchlist）。"""
    logger.info("開始建立搶V反轉候選清單...")
    try:
        from modules.v_reversal_watchlist_builder import build_watchlist
        stats = build_watchlist()
        logger.info("搶V反轉候選建立完成：%s", stats)
        log_event(
            "v_reversal_watchlist_built", module="scheduler", severity="info",
            summary=f"搶V反轉候選：掃描 {stats.get('scanned',0)} 命中 {stats.get('hits',0)} 收錄 {stats.get('written',0)}",
            payload=stats,
        )
    except Exception as e:
        logger.error("搶V反轉候選建立失敗：%s", e, exc_info=True)


def job_v_reversal_close_confirm():
    """13:40（收盤補正後）用定案收盤發搶V反轉『收盤確認』。"""
    try:
        from modules.intraday_v_reversal import run_v_reversal_close_confirm
        sent = run_v_reversal_close_confirm()
        if sent:
            logger.info("搶V反轉收盤確認：推播 %d 則", sent)
    except Exception as e:
        logger.error("搶V反轉收盤確認失敗：%s", e, exc_info=True)


def job_weekly_holding_shares():
    """
    每週五 22:00 更新持股分佈資料（大戶/散戶比例）
    只更新 Portfolio 中有的股票，抓近 180 天。
    """
    logger.info("開始更新持股分佈資料...")
    try:
        from data.finmind_client import fetch_holding_shares_from_finmind
        from db.holding_shares_cache import save_holding_shares
        from datetime import date, timedelta

        with get_session() as sess:
            rows = sess.query(Portfolio).all()
            stock_ids = list({r.stock_id for r in rows})

        if not stock_ids:
            logger.info("持股清單為空，跳過持股分佈更新")
            return

        end_date = date.today().isoformat()
        start_date = (date.today() - timedelta(days=180)).isoformat()
        updated = 0

        for sid in stock_ids:
            try:
                data = fetch_holding_shares_from_finmind(sid, start_date=start_date, end_date=end_date)
                if data:
                    save_holding_shares(data)
                    updated += 1
                time.sleep(0.5)
            except Exception as e:
                logger.warning(f"持股分佈更新失敗 {sid}: {e}")

        logger.info(f"持股分佈更新完成，共更新 {updated}/{len(stock_ids)} 檔")
    except Exception as e:
        logger.error(f"持股分佈更新任務失敗：{e}")


def job_weekly_performance():
    """
    每週五收盤後推播績效摘要
    """
    logger.info("產生每週績效摘要...")
    try:
        df = get_all_trades()
        perf = calc_performance(df)
        if not perf:
            return

        msg = (
            f"📈 本週績效摘要\n"
            f"\n勝率：{perf['win_rate']}%（{perf['win_trades']}勝/{perf['loss_trades']}敗）"
            f"\n盈虧比：{perf['profit_factor']}"
            f"\n累積損益：{perf['total_pnl']:+,.0f} 元"
            f"\n最佳交易：{perf['best_trade']:+,.0f} 元"
            f"\n最差交易：{perf['worst_trade']:+,.0f} 元"
        )
        send_multicast(msg)
        tg_alert(msg)
    except Exception as e:
        logger.error(f"週報任務失敗：{e}")


def job_coverage_report():
    """
    每日 06:30 推播當日(前一交易日)資料覆蓋率到 Telegram。
    確認盤後 prefetch 是否把股價/法人/融資三表抓完。
    """
    try:
        from scripts.coverage_report import build_report
        from notifications.telegram_notify import send_message

        msg = build_report()
        ok = send_message(msg)
        if ok:
            logger.info("覆蓋率報告已推 Telegram\n%s", msg)
        else:
            logger.warning("覆蓋率報告 Telegram 推播失敗\n%s", msg)
    except Exception as e:
        logger.error(f"覆蓋率報告任務失敗：{e}", exc_info=True)


def job_etf_holdings_update(attempt: int = 1, max_attempts: int = 3, use_today: bool = True):
    """
    抓取 ETF 成分股持股快照並驗證日期。

    流程：
      1. 計算目標交易日（use_today=True → 今天；False → 昨日交易日）
      2. 已有今日快照的 ETF 直接跳過
      3. 爬蟲抓取後比對資料日期是否等於目標日
         - 符合 → 存入快取
         - 不符（投信尚未更新）→ 列入 stale 清單
      4. 若仍有 stale 且未達 max_attempts → 通知並安排 30 分鐘後重試
         若已達上限 → 通知失敗
    """
    from modules.etf_scraper import fetch_etf_holdings, SUPPORTED_ETFS, last_trading_day
    from db.etf_cache import save_etf_holdings, load_etf_holdings

    # use_today=True 代表抓「今日」快照；今日非交易日時直接跳過。
    # use_today=False 是補抓「前一交易日」，今日是不是交易日不影響其目的，故不擋。
    if use_today and not is_today_trading_day():
        logger.info("[ETF持股] 今日非台股交易日，跳過 use_today=True 的更新")
        return

    target_yyyymmdd = last_trading_day(use_today=use_today)
    target_iso = f"{target_yyyymmdd[:4]}-{target_yyyymmdd[4:6]}-{target_yyyymmdd[6:]}"

    logger.info("[ETF持股] 第 %d/%d 次，目標日期：%s", attempt, max_attempts, target_iso)

    updated, stale, failed = [], [], []

    for etf_id in SUPPORTED_ETFS:
        # 已有當日快照則跳過
        cached = load_etf_holdings(etf_id, start_date=target_iso, end_date=target_iso)
        if not cached.empty:
            logger.info("[ETF持股] %s 已有 %s 快照，跳過", etf_id, target_iso)
            updated.append(etf_id)
            continue

        try:
            df = fetch_etf_holdings(etf_id, target_date=target_yyyymmdd)
            if df.empty:
                logger.warning("[ETF持股] %s 無資料", etf_id)
                stale.append(etf_id)
                time.sleep(random.uniform(1.5, 3.0))
                continue

            data_date = str(df["date"].max())[:10]
            if data_date == target_iso:
                saved = save_etf_holdings(etf_id, df)
                updated.append(etf_id)
                logger.info("[ETF持股] %s ✅ 存入 %d 筆（%s）", etf_id, saved, data_date)
            else:
                logger.warning("[ETF持股] %s 回傳 %s，尚非今日 %s，跳過", etf_id, data_date, target_iso)
                stale.append(etf_id)

        except Exception as exc:
            logger.error("[ETF持股] %s 失敗：%s", etf_id, exc)
            failed.append(etf_id)

        time.sleep(random.uniform(1.5, 3.0))

    # ── 結果處理 ──────────────────────────────────────────────
    if not stale and not failed:
        msg = (
            f"📊 ETF持股更新完成（{target_iso}）\n"
            f"✅ 已更新：{', '.join(updated)}"
        )
        send_multicast(msg)
        tg_alert(msg)
        logger.info("[ETF持股] 全部完成")
        return

    pending = stale + failed
    if attempt < max_attempts and _scheduler is not None:
        retry_at = datetime.now() + timedelta(minutes=30)
        notify = (
            f"⏳ ETF持股 {target_iso}：{', '.join(pending)} 尚未更新\n"
            f"將於 {retry_at.strftime('%H:%M')} 重試（第 {attempt + 1}/{max_attempts} 次）"
        )
        send_multicast(notify)
        tg_alert(notify)
        logger.info("[ETF持股] 安排 %s 重試，pending=%s", retry_at.strftime("%H:%M"), pending)
        _scheduler.add_job(
            job_etf_holdings_update,
            DateTrigger(run_date=retry_at, timezone="Asia/Taipei"),
            kwargs={"attempt": attempt + 1, "max_attempts": max_attempts, "use_today": use_today},
            id=f"etf_retry_{attempt}",
            name=f"ETF持股重試#{attempt + 1}",
            replace_existing=True,
        )
    else:
        msg = (
            f"⚠️ ETF持股 {target_iso}：{', '.join(pending)} 達最大重試次數仍未取得今日資料"
        )
        send_multicast(msg)
        tg_alert(msg)
        logger.warning("[ETF持股] 達最大重試次數，放棄：%s", pending)


def job_db_backup():
    """
    每日 06:50（週一到週五）自動備份 srock.db 至 Google Drive。
    開始/結束/失敗的 event_log 與 file lock 都由 run_backup() 內部處理。
    Telegram 推播也由 run_backup() 處理。
    """
    logger.info("開始 DB 備份...")
    try:
        _run_backup()
    except Exception as e:
        # run_backup() 已經處理 Telegram、event_log、lock 釋放
        logger.error("DB 備份任務失敗：%s", e)


# 每日 03:00 log rotation：runtime log 超過 50MB 就重啟對應服務並 gzip 歸檔
# Windows 上 active file 不能 rename，所以一定要先 stop 服務才能 rotate。
# 目標只挑跑量大的：streamlit / prefetch / telegram_bot。scheduler 自己的 log 跳過
# （目前 ~7MB，且自殺式 stop 不合理）。caddy / cloudflared 也跳過（都很小）。
_LOG_ROTATION_TARGETS = [
    ("streamlit",    "streamlit.err.log",    50),
    ("streamlit",    "streamlit.out.log",    50),
    ("prefetch",     "prefetch.err.log",     50),
    ("prefetch",     "prefetch.out.log",     50),
    ("telegram_bot", "telegram_bot.err.log", 50),
]
_LOG_ARCHIVE_RETAIN_DAYS = 7


def _gzip_in_place(src: Path) -> Path:
    import gzip
    import shutil
    gz_path = src.with_suffix(src.suffix + ".gz")
    with open(src, "rb") as f_in, gzip.open(gz_path, "wb") as f_out:
        shutil.copyfileobj(f_in, f_out)
    src.unlink()
    return gz_path


def _cleanup_old_log_archives(runtime_dir: Path, retain_days: int) -> int:
    cutoff = datetime.now() - timedelta(days=retain_days)
    deleted = 0
    for f in runtime_dir.glob("*.log.*"):
        if not f.is_file():
            continue
        try:
            if datetime.fromtimestamp(f.stat().st_mtime) < cutoff:
                f.unlink()
                deleted += 1
        except Exception as e:
            logger.warning(f"log_rotation: 無法刪除舊歸檔 {f.name}：{e}")
    return deleted


def job_log_rotation():
    """每日 03:00：runtime/*.log > 50MB 就重啟對應服務、gzip 歸檔，保留 7 天。"""
    from srock.config import load_config
    from srock.services import StreamlitService, PrefetchService, TelegramBotService

    cfg = load_config()
    runtime_dir = _REPO_ROOT / "runtime"
    today = datetime.now().strftime("%Y%m%d")

    by_service: dict[str, list[tuple[Path, float]]] = {}
    for svc_name, log_name, max_mb in _LOG_ROTATION_TARGETS:
        path = runtime_dir / log_name
        if not path.exists():
            continue
        size_mb = path.stat().st_size / (1024 * 1024)
        if size_mb > max_mb:
            by_service.setdefault(svc_name, []).append((path, size_mb))

    service_classes = {
        "streamlit":    StreamlitService,
        "prefetch":     PrefetchService,
        "telegram_bot": TelegramBotService,
    }
    rotated_summary: list[str] = []
    failed_services: list[str] = []

    for svc_name, files in by_service.items():
        try:
            svc = service_classes[svc_name](cfg)
            logger.info(f"log_rotation: 停止 {svc_name} 以 rotate {len(files)} 個 log")
            svc.stop()
            time.sleep(1.5)
            for path, size_mb in files:
                # 避免同日多次跑撞名
                final = path.with_suffix(path.suffix + f".{today}")
                i = 0
                while final.exists() or final.with_suffix(final.suffix + ".gz").exists():
                    i += 1
                    final = path.with_suffix(path.suffix + f".{today}.{i}")
                path.rename(final)
                gz = _gzip_in_place(final)
                rotated_summary.append(f"{path.name} ({size_mb:.0f}MB) → {gz.name}")
            logger.info(f"log_rotation: 重啟 {svc_name}")
            svc.start()
        except Exception as e:
            logger.exception(f"log_rotation: {svc_name} 處理失敗")
            failed_services.append(svc_name)

    deleted = _cleanup_old_log_archives(runtime_dir, _LOG_ARCHIVE_RETAIN_DAYS)

    if rotated_summary or deleted:
        logger.info(f"log_rotation 完成：rotate {len(rotated_summary)} 檔、清理過期 {deleted} 檔")
        for line in rotated_summary:
            logger.info(f"  {line}")
    else:
        logger.info("log_rotation: 無需處理（全部 < 50MB）")

    log_event(
        "log_rotation_done" if not failed_services else "log_rotation_partial",
        module="scheduler",
        severity="info" if not failed_services else "warning",
        summary=(
            f"rotate {len(rotated_summary)} 檔、清理 {deleted} 檔"
            + (f"、失敗 {failed_services}" if failed_services else "")
        ),
        payload={
            "rotated": rotated_summary,
            "deleted_archives": deleted,
            "failed_services": failed_services,
        },
    )

    if failed_services:
        try:
            tg_alert(
                "⚠️ log_rotation 失敗\n"
                f"服務：{', '.join(failed_services)}\n"
                "請手動檢查服務是否還在跑。"
            )
        except Exception as e:
            logger.warning(f"log_rotation 失敗推播寫不出：{e}")


def job_tunnel_url_daily_push():
    """每天 08:30 推播當前 Cloudflare tunnel 對外網址，方便在 Telegram 歷史快速查找。"""
    try:
        if _TUNNEL_URL_FILE.exists():
            url = _TUNNEL_URL_FILE.read_text(encoding="utf-8").strip()
        else:
            url = ""

        if url:
            msg = f"🔗 srock tool 對外網址（每日 08:30 自動推送）\n{url}"
        else:
            msg = (
                "⚠️ srock tool Cloudflare tunnel 未啟動\n"
                f"找不到 {_TUNNEL_URL_FILE.name}，請手動啟動 tunnel。"
            )

        ok = tg_alert(msg)
        log_event(
            "tunnel_url_daily_push_sent" if ok else "tunnel_url_daily_push_failed",
            module="scheduler",
            severity="info" if ok else "warning",
            summary=f"08:30 tunnel URL 推播：{'成功' if ok else '失敗'}",
            payload={"url": url or None},
        )
    except Exception as e:
        logger.error(f"08:30 tunnel URL 推播失敗：{e}")


@skip_if_not_trading_day
def job_v3_breakout_watchlist_build():
    """
    每日開盤前 08:50 重建 V3 三線齊穿候選清單。
    條件：昨日收盤在 5/10/20MA 全線以下 + 三線糾結度 < 3%。
    結果寫入 db.v3_breakout_watchlist，由盤中突破檢查使用。
    """
    logger.info("開始建構 V3 三線齊穿 watchlist...")
    try:
        from modules.v3_breakout_watchlist_builder import build_watchlist
        stats = build_watchlist()
        msg = (
            f"📋 V3 三線齊穿候選清單建構完成\n"
            f"  掃描 {stats['scanned']} 檔｜命中 {stats['written']} 檔\n"
            f"  剔除：未在三線下 {stats['skipped_not_below_ma']}、"
            f"未糾結 {stats['skipped_no_squeeze']}、無量能 {stats['skipped_no_vol']}"
        )
        tg_alert(msg)
        log_event(
            "v3_breakout_watchlist_built",
            module="scheduler",
            severity="info",
            summary=msg,
            payload=stats,
        )
        logger.info("V3 三線齊穿 watchlist 完成：%s", stats)
    except Exception as e:
        err = f"⚠️ V3 三線齊穿 watchlist 建構失敗：{e}"
        tg_alert(err)
        logger.exception("V3 三線齊穿 watchlist 建構失敗")
        log_event(
            "v3_breakout_watchlist_failed",
            module="scheduler",
            severity="error",
            summary=err,
        )


@skip_if_not_trading_day
def job_n_pattern_watchlist_build():
    """
    每日開盤前 08:50 重建盤中 N 字底候選清單。
    結果寫入 db.n_pattern_watchlist，由 P2 盤中突破檢查使用。
    建構完成後推一則 Telegram 摘要，方便使用者確認名單規模。
    """
    logger.info("開始建構 N 字底 watchlist...")
    try:
        from modules.n_pattern_watchlist_builder import build_watchlist
        from db.n_pattern_watchlist import purge_alert_history
        purge_alert_history(older_than_days=90)
        stats = build_watchlist()
        msg = (
            f"📋 盤中 N 字底候選清單建構完成\n"
            f"  掃描 {stats['scanned']} 檔｜命中 {stats['hits']} 檔\n"
            f"  actionable {stats['written']} 檔（C 太舊 {stats['skipped_old_c']}、"
            f"距B太遠 {stats['skipped_far']}、已遠突破 {stats['skipped_already_broken']}、"
            f"回測過深 {stats.get('skipped_deep_retrace', 0)}）"
        )
        tg_alert(msg)
        log_event(
            "n_pattern_watchlist_built",
            module="scheduler",
            severity="info",
            summary=msg,
            payload=stats,
        )
        logger.info("N 字底 watchlist 完成：%s", stats)
    except Exception as e:
        err = f"⚠️ N 字底 watchlist 建構失敗：{e}"
        tg_alert(err)
        logger.exception("N 字底 watchlist 建構失敗")
        log_event(
            "n_pattern_watchlist_failed",
            module="scheduler",
            severity="error",
            summary=err,
        )


@skip_if_not_trading_day
def job_v5_sniper_watchlist_build():
    """
    每日開盤前 08:55 重建 v5 狙擊手版候選清單（科技股範圍）。
    雙軌型態：
      A 糾結突破：MA5/10/20 糾結 < 4%（科技股放寬）+ 昨收尚未破 10 日新高
      B 回檔再上：N 字底 A→B→C 已成形
    靜態 gate：MA5>10>20>60 + MACD 零軸上多頭 + OSC 加長
    動態 gate（破目標 / 量增 1.5× 昨量 / 漲幅 cap）留給盤中 checker。
    結果寫入 db.v5_sniper_watchlist。
    """
    logger.info("開始建構 v5 狙擊手版 watchlist...")
    try:
        from modules.v5_sniper_watchlist_builder import build_watchlist
        stats = build_watchlist()
        msg = (
            f"📋 v5 狙擊手版候選清單建構完成\n"
            f"  掃描 {stats['scanned']} 檔｜命中 {stats['written']} 檔"
            f"（A={stats['pattern_a']}, B={stats['pattern_b']}）\n"
            f"  剔除：靜態 gate 不過 {stats['skipped_gates_failed']}、"
            f"無資料 {stats['skipped_no_data']}、錯誤 {stats['errors']}"
        )
        tg_alert(msg)
        log_event(
            "v5_sniper_watchlist_built",
            module="scheduler",
            severity="info",
            summary=msg,
            payload=stats,
        )
        logger.info("v5 狙擊手版 watchlist 完成：%s", stats)
    except Exception as e:
        err = f"⚠️ v5 狙擊手版 watchlist 建構失敗：{e}"
        tg_alert(err)
        logger.exception("v5 狙擊手版 watchlist 建構失敗")
        log_event(
            "v5_sniper_watchlist_failed",
            module="scheduler",
            severity="error",
            summary=err,
        )


@skip_if_not_trading_day
def job_v5_late_qualifier():
    """
    盤中 v5 補抓軌道：對科技股池在 09:15 + 13:00–13:24 做盤中即時 V5 重判。

    為「早上 08:50 沒進 watchlist 但盤中強勢」的票補捉突破訊號。
    CronTrigger 設 hour="9-13", minute="*"，模組內 _is_push_window 限定推播時點。
    """
    try:
        from modules.intraday_v5_late_qualifier import run_v5_late_qualifier_check
        sent = run_v5_late_qualifier_check()
        if sent:
            logger.info(f"盤中 v5 補抓軌道：推播 {sent} 則")
    except Exception as e:
        logger.error(f"盤中 v5 補抓軌道檢查失敗：{e}")


@skip_if_not_trading_day
def job_final_summary():
    """
    盤中 13:15 收盤前彙整推播，分成兩則獨立訊息：
      1. 機會彙整：四軌（V3/V5主/V5late/N 字底）watchlist 中「現仍符合條件」的票
      2. 停損彙整：Portfolio 有設停損且現價 ≤ 停損的持股（繞過每分鐘監控的 60 分鐘 cooldown）

    模組內 _is_summary_window 嚴格限 13:15；兩個函式各自寫 event_log 防同分鐘重發。
    """
    try:
        from modules.intraday_final_summary import (
            run_final_summary_check,
            run_stop_loss_summary_check,
        )
        opp_sent = run_final_summary_check()
        if opp_sent:
            logger.info("盤中 13:15 機會彙整推播：已發送")
        sl_sent = run_stop_loss_summary_check()
        if sl_sent:
            logger.info("盤中 13:15 停損彙整推播：已發送")
    except Exception as e:
        logger.error(f"盤中 13:15 彙整推播失敗：{e}")


@skip_if_not_trading_day
def job_crash_leader(is_close: bool = False):
    """股災逆勢族群監控：盤中每 5 分鐘偵測族群集結；13:37 用收盤價發總結。"""
    try:
        from modules.crash_leader import run_crash_leader_check
        if run_crash_leader_check(is_close=is_close):
            logger.info("股災逆勢族群：已推播（%s）", "收盤" if is_close else "盤中")
    except Exception as e:
        logger.error("股災逆勢族群監控失敗：%s", e, exc_info=True)


def run_scheduler():
    """啟動排程器（blocking，適合獨立程序常駐）"""
    global _scheduler
    init_db()
    scheduler = BlockingScheduler(timezone="Asia/Taipei")
    _scheduler = scheduler

    # heartbeat：啟動先寫一次，之後每 60 秒（srock ensure 據此判定殭屍）
    job_heartbeat()
    scheduler.add_job(
        job_heartbeat,
        IntervalTrigger(seconds=60),
        id="heartbeat",
        name="heartbeat（自癒偵測用）",
        misfire_grace_time=30,
        coalesce=True,
    )

    # Shioaji 啟動即登入（= Windows 登入後 srock up 拉起 scheduler）→ 報價不必等開網頁
    job_shioaji_ensure_login()
    # 盤前 08:45 再確保一次（早於 09:00 開盤，避免隔夜 token 失效）
    scheduler.add_job(
        job_shioaji_ensure_login,
        CronTrigger(day_of_week="mon-fri", hour=8, minute=45, timezone="Asia/Taipei"),
        id="shioaji_premarket_login",
        name="Shioaji 盤前預登入",
        misfire_grace_time=1800,
        coalesce=True,
    )

    # 盤後選股：週一到週五 14:45
    scheduler.add_job(
        job_daily_scan,
        CronTrigger(day_of_week="mon-fri", hour=14, minute=45, timezone="Asia/Taipei"),
        id="daily_scan",
        name="盤後選股掃描",
    )

    # 盤中持股警示：週一到週五 13:30
    scheduler.add_job(
        job_portfolio_check,
        CronTrigger(day_of_week="mon-fri", hour=13, minute=30, timezone="Asia/Taipei"),
        id="portfolio_mid",
        name="盤中持股警示",
    )

    # 盤中分K監控：週一到週五 09:00–13:30，每分鐘一次
    scheduler.add_job(
        job_intraday_monitor,
        CronTrigger(day_of_week="mon-fri", hour="9-13", minute="*", timezone="Asia/Taipei"),
        id="intraday_monitor",
        name="盤中分K監控",
    )

    # 盤後持股警示：週一到週五 14:35
    scheduler.add_job(
        job_portfolio_check,
        CronTrigger(day_of_week="mon-fri", hour=14, minute=35, timezone="Asia/Taipei"),
        id="portfolio_close",
        name="盤後持股警示",
    )

    # Shioaji 收盤補正：週一到週五 13:35（收盤集合競價後、Yahoo Bridge 13:45 之前）
    # 把持股 + 四軌 watchlist + 近期候選的真實收盤寫進 price_cache，覆蓋暫定值。
    # misfire_grace_time=600：剛收盤系統忙時容錯；coalesce 避免堆積重跑。
    scheduler.add_job(
        job_shioaji_close_correction,
        CronTrigger(day_of_week="mon-fri", hour=13, minute=35, timezone="Asia/Taipei"),
        id="shioaji_close_correction",
        name="Shioaji 收盤補正 13:35",
        misfire_grace_time=600,
        coalesce=True,
    )

    # 每週五績效摘要：15:10
    scheduler.add_job(
        job_weekly_performance,
        CronTrigger(day_of_week="fri", hour=15, minute=10, timezone="Asia/Taipei"),
        id="weekly_report",
        name="週報",
    )

    # 盤後 prefetch 覆蓋率報告：週二到週六 06:30（回報前一交易日抓取狀況）
    # 同 db_backup：剛開機高 jitter 風險，給 10 分鐘容錯。
    scheduler.add_job(
        job_coverage_report,
        CronTrigger(day_of_week="tue-sat", hour=6, minute=30, timezone="Asia/Taipei"),
        id="coverage_report",
        name="盤後資料覆蓋率報告",
        misfire_grace_time=600,
        coalesce=True,
    )

    # 每週五持股分佈更新：22:00
    scheduler.add_job(
        job_weekly_holding_shares,
        CronTrigger(day_of_week="fri", hour=22, minute=0, timezone="Asia/Taipei"),
        id="weekly_holding_shares",
        name="週五持股分佈更新",
    )

    # ETF成分股持股更新 — 搶頭香：週一到週五 17:30
    scheduler.add_job(
        job_etf_holdings_update,
        CronTrigger(day_of_week="mon-fri", hour=17, minute=30, timezone="Asia/Taipei"),
        kwargs={"attempt": 1, "max_attempts": 3, "use_today": True},
        id="etf_holdings_1730",
        name="ETF持股更新 17:30",
    )

    # ETF成分股持股更新 — 黃金甜蜜點：週一到週五 20:00
    scheduler.add_job(
        job_etf_holdings_update,
        CronTrigger(day_of_week="mon-fri", hour=20, minute=0, timezone="Asia/Taipei"),
        kwargs={"attempt": 1, "max_attempts": 3, "use_today": True},
        id="etf_holdings_2000",
        name="ETF持股更新 20:00",
    )

    # ETF成分股持股更新 — 絕對防禦：週二到週六 08:10（補前一交易日）
    # misfire_grace_time=1800：晚開機 30 分鐘內仍補抓；超過 08:40 就放生（08:50 V3 要用）。
    scheduler.add_job(
        job_etf_holdings_update,
        CronTrigger(day_of_week="tue-sat", hour=8, minute=10, timezone="Asia/Taipei"),
        kwargs={"attempt": 1, "max_attempts": 2, "use_today": False},
        id="etf_holdings_0810",
        name="ETF持股更新 08:10（防禦補抓）",
        misfire_grace_time=1800,
        coalesce=True,
    )

    # 盤中 N 字底候選清單建構：週一到週五 08:00（開盤前 1 小時，留時間人工審視名單）
    # misfire_grace_time=1800：晚開機 30 分鐘內補做；超過 08:30 就跳過避免盤中半套清單。
    scheduler.add_job(
        job_n_pattern_watchlist_build,
        CronTrigger(day_of_week="mon-fri", hour=8, minute=0, timezone="Asia/Taipei"),
        id="n_pattern_watchlist",
        name="盤中 N 字底候選清單建構",
        misfire_grace_time=1800,
        coalesce=True,
    )

    # V3 三線齊穿候選清單建構：週一到週五 08:50（與 N 字底錯開 50 分鐘避免資源衝突）
    # misfire_grace_time=1800：晚開機 30 分鐘內補做（最遠補到 09:20）；過了就放生。
    scheduler.add_job(
        job_v3_breakout_watchlist_build,
        CronTrigger(day_of_week="mon-fri", hour=8, minute=50, timezone="Asia/Taipei"),
        id="v3_breakout_watchlist",
        name="盤中 V3 三線齊穿候選清單建構",
        misfire_grace_time=1800,
        coalesce=True,
    )

    # v5 狙擊手版候選清單建構：週一到週五 08:55
    # 排 v3 之後 5 分鐘：v5 載入 120 天日 K（比 v3 重）+ 跑 n_pattern_detector，
    # 錯開可避免兩者同時打 SQLite price_cache 與 compute_indicators CPU peak。
    # misfire_grace_time=1800：晚開機 30 分鐘內補做（最遠補到 09:25）；過了就放生。
    scheduler.add_job(
        job_v5_sniper_watchlist_build,
        CronTrigger(day_of_week="mon-fri", hour=8, minute=55, timezone="Asia/Taipei"),
        id="v5_sniper_watchlist",
        name="盤中 v5 狙擊手版候選清單建構",
        misfire_grace_time=1800,
        coalesce=True,
    )

    # 搶 V 反轉候選清單建構：週一到週五 08:40（全市場掃描，較重，排在 V3/v5 之前）
    # misfire_grace_time=1800：晚開機 / 08:45 喚醒後補做；過了就放生（盤中 today_active 自會等名單就緒）。
    scheduler.add_job(
        job_v_reversal_watchlist_build,
        CronTrigger(day_of_week="mon-fri", hour=8, minute=40, timezone="Asia/Taipei"),
        id="v_reversal_watchlist",
        name="搶V反轉候選清單建構",
        misfire_grace_time=1800,
        coalesce=True,
    )

    # 搶 V 反轉收盤確認：週一到週五 13:40（排在 13:35 Shioaji 收盤補正之後，用定案收盤）
    scheduler.add_job(
        job_v_reversal_close_confirm,
        CronTrigger(day_of_week="mon-fri", hour=13, minute=40, timezone="Asia/Taipei"),
        id="v_reversal_close_confirm",
        name="搶V反轉收盤確認 13:40",
        misfire_grace_time=600,
        coalesce=True,
    )

    # v5 補抓軌道：週一到週五 09:15 + 13:00–13:24，與三軌主推播同步。
    # 對「08:50 沒進 watchlist 但盤中強勢」的科技股做即時 V5 完整重判，
    # 命中後寫入同一張 watchlist（entry_path="late"）避免主 checker 重複推播。
    # CronTrigger 設 9-13 每分鐘，模組內 _is_push_window 限定推播時點（26 次/天）。
    scheduler.add_job(
        job_v5_late_qualifier,
        CronTrigger(day_of_week="mon-fri", hour="9-13", minute="*", timezone="Asia/Taipei"),
        id="v5_late_qualifier",
        name="盤中 v5 補抓軌道",
    )

    # 盤中 13:15 收盤前彙整推播：把當日四軌 watchlist 中「現在仍符合條件」的票
    # 整理成一則 Telegram，使用者在收盤前 15 分鐘可做最後的進場判斷。
    # 模組內 _is_summary_window 嚴格限 13:15；event_log 有當日紀錄則不重發。
    scheduler.add_job(
        job_final_summary,
        CronTrigger(day_of_week="mon-fri", hour=13, minute=15, timezone="Asia/Taipei"),
        id="final_summary",
        name="盤中 13:15 收盤前彙整推播",
    )

    # 股災逆勢族群：盤中每 5 分鐘（模組內限 09:30–13:25），收盤 13:37 總結
    scheduler.add_job(
        job_crash_leader,
        CronTrigger(day_of_week="mon-fri", hour="9-13", minute="*/5", timezone="Asia/Taipei"),
        id="crash_leader_intraday",
        name="股災逆勢族群 盤中",
        coalesce=True,
    )
    scheduler.add_job(
        job_crash_leader,
        CronTrigger(day_of_week="mon-fri", hour=13, minute=37, timezone="Asia/Taipei"),
        kwargs={"is_close": True},
        id="crash_leader_close",
        name="股災逆勢族群 收盤總結 13:37",
        misfire_grace_time=600,
        coalesce=True,
    )

    # 每日 03:00 log rotation：runtime/*.log > 50MB 就重啟對應服務 + gzip 歸檔
    # 凌晨非交易、非備份時段（DB 備份 06:50），重啟最不擾人。
    scheduler.add_job(
        job_log_rotation,
        CronTrigger(hour=3, minute=0, timezone="Asia/Taipei"),
        id="log_rotation",
        name="每日 03:00 log rotation",
        misfire_grace_time=600,
        coalesce=True,
    )

    # Cloudflare tunnel 對外網址每日推播：08:30（每天，含週末）
    # 服務可能很久才重開一次 → URL 不變但每天推一次方便在 Telegram 歷史快速查找。
    scheduler.add_job(
        job_tunnel_url_daily_push,
        CronTrigger(hour=8, minute=30, timezone="Asia/Taipei"),
        id="tunnel_url_daily",
        name="每日 08:30 對外網址推播",
        misfire_grace_time=600,
        coalesce=True,
    )

    # DB 備份至 Google Drive：週一到週五 14:00（盤後）
    # 2026-08-26 從 06:50 改為 14:00：原本 06:50 依賴「早上定時喚醒」才有服務可跑，
    # 但喚醒不穩(見 _ops/AUTOMATION.md 的 PIN/喚醒段)導致 06:50 常常沒服務、跑不成。
    # 改到盤後 14:00 —— 開盤期間機器一定醒著、服務一定在，備份最穩且時間固定。
    # 收盤(13:30)+ 收盤補正(13:35)後才備份，不影響盤中；睡前備份仍是雙保險。
    # 備份期間 srock.db 寫入會被 VACUUM INTO 鎖住約 1–3 分鐘（讀取不受影響）。
    scheduler.add_job(
        job_db_backup,
        CronTrigger(day_of_week="mon-fri", hour=14, minute=0, timezone="Asia/Taipei"),
        id="db_backup",
        name="DB 備份 Google Drive 14:00（盤後）",
        misfire_grace_time=600,
        coalesce=True,
    )

    logger.info("排程器啟動，等待任務觸發...")
    logger.info("排程時間：")
    logger.info("  盤中分K監控：週一至週五 09:00–13:30（每分鐘）")
    logger.info("  盤後選股：週一至週五 14:45")
    logger.info("  持股警示：週一至週五 13:30 / 14:35")
    logger.info("  Shioaji 收盤補正：週一至週五 13:35")
    logger.info("  ETF持股更新：週一至週五 17:30 / 20:00；週二至週六 08:10")
    logger.info("  週績效報告：週五 15:10")
    logger.info("  持股分佈更新：週五 22:00")
    logger.info("  DB 備份 Google Drive：週一至週五 06:50")
    logger.info("  V3 三線齊穿 watchlist：週一至週五 08:50")
    logger.info("  v5 狙擊手版 watchlist：週一至週五 08:55")
    logger.info("  v5 補抓軌道：週一至週五 09:15 + 13:00–13:24（共 26 次/天）")
    logger.info("  13:15 收盤前彙整推播：週一至週五 13:15（每日一次）")
    logger.info("  股災逆勢族群：週一至週五 09:30–13:25（每 5 分鐘）+ 13:37 收盤總結")
    logger.info("  對外網址推播：每天 08:30")
    logger.info("  Log rotation：每天 03:00（> 50MB 自動 rotate + gzip，保留 7 天）")

    try:
        scheduler.start()
    except KeyboardInterrupt:
        logger.info("排程器已停止")


if __name__ == "__main__":
    run_scheduler()
