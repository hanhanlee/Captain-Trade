"""細產業／概念標籤：{stock_id: {標籤, ...}}。

來源：FinMind 產業鏈（DB 快取 30 天）＋ data/concept_tags.csv（自訂概念，stock_id,tag）。
"""
from __future__ import annotations

import csv
import logging
from datetime import datetime, timedelta
from pathlib import Path

from .database import get_session, init_db
from .models import StockSubIndustry

logger = logging.getLogger(__name__)

TTL_DAYS = 30
CONCEPT_CSV = Path(__file__).resolve().parent.parent / "data" / "concept_tags.csv"


def load_concept_tags(path: Path = CONCEPT_CSV) -> dict[str, set[str]]:
    tags: dict[str, set[str]] = {}
    if not path.exists():
        return tags
    with path.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            sid, tag = (row.get("stock_id") or "").strip(), (row.get("tag") or "").strip()
            if sid and tag:
                tags.setdefault(sid, set()).add(f"概念｜{tag}")
    return tags


def _refresh() -> None:
    from data.finmind_client import get_industry_chain

    df = get_industry_chain()
    if df.empty:
        raise RuntimeError("TaiwanStockIndustryChain 回空")
    now = datetime.now()
    keys = {
        (str(r.stock_id).strip(), str(r.industry or "").strip(), str(r.sub_industry or "").strip())
        for r in df.itertuples()
    }
    with get_session() as s:
        s.query(StockSubIndustry).delete()
        s.add_all(StockSubIndustry(stock_id=a, industry=b, sub_industry=c, updated_at=now)
                  for a, b, c in keys if a and c)
        s.commit()


def load_sub_industry_tags() -> dict[str, set[str]]:
    """過期自動更新；更新失敗沿用舊快取；從未取得則回 {}。"""
    init_db()
    with get_session() as s:
        newest = s.query(StockSubIndustry.updated_at).order_by(
            StockSubIndustry.updated_at.desc()).limit(1).scalar()
    if newest is None or datetime.now() - newest > timedelta(days=TTL_DAYS):
        try:
            _refresh()
        except Exception as exc:
            logger.warning("細產業對照更新失敗（沿用既有快取）：%s", exc)
    tags: dict[str, set[str]] = {}
    with get_session() as s:
        for r in s.query(StockSubIndustry).all():
            tags.setdefault(r.stock_id, set()).add(f"{r.industry}｜{r.sub_industry}")
    return tags
