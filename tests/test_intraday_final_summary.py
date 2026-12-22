"""13:15 彙整流動性 gate：看前 5 日均量 ≥ 5000 張，不看預估全日量。"""
from datetime import datetime

import pytest

from modules.intraday_final_summary import (
    _check_n_pattern,
    _check_v3,
    _check_v5_common,
    _format_summary,
)

NOW = datetime(2026, 12, 22, 13, 15)

CASES = [
    (_check_v3, {"ma5": 100, "ma10": 99, "ma20": 98}),
    (_check_v5_common, {"breakout_target": 100, "pattern_type": "A", "prev_close": 99}),
    (_check_n_pattern, {"b_price": 100, "c_retrace_pct": 40,
                        "avg_volume_b_to_c": 2_000_000}),
]


def _run(check, extra, vol_ma5, total_volume):
    item = {"stock_id": "2330", "vol_ma5": vol_ma5, **extra}
    return check(item, {"last_price": 101, "total_volume": total_volume}, NOW)


@pytest.mark.parametrize("check,extra", CASES)
def test_liquidity_uses_five_day_average(check, extra):
    # 剛好 5000 張 → 通過
    assert _run(check, extra, 5000, 20000) is not None
    # 平常量不足，即使今日爆量也不列
    assert _run(check, extra, 4999, 20000) is None
    assert _run(check, extra, None, 20000) is None


def test_n_pattern_no_longer_requires_estimated_volume_floor():
    # 預估全日約 4235 張 < 5000，但均量達標且量倍（vs B→C 2000 張）足夠 → 通過
    check, extra = CASES[2]
    assert _run(check, extra, 6000, 4000) is not None


@pytest.mark.parametrize("check,extra", CASES[:2])
def test_volume_multiple_still_required(check, extra):
    assert _run(check, extra, 6000, 6000) is None


def test_footer_states_five_day_average():
    hit = _run(*CASES[0], 6000, 20000)
    msg = _format_summary(v3_hits=[hit], v5_main_hits=[], v5_late_hits=[],
                          n_hits=[], now_str="13:15")
    assert "前 5 日均量 ≥ 5000 張" in msg
