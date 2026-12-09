"""zzshare API 轻量封装：只做调用，不做字段映射（映射在 provider.py）。

zzshare 是 Python 库（pip install zzshare），入口为 zzshare.client.DataApi；
匿名可用（频率较低），token 可选。DataApi 构造本身不发请求。
"""
from __future__ import annotations

import pandas as pd


class ZzshareError(RuntimeError):
    """zzshare 请求失败；调用方按数据集契约决定软失败或明确抛错。"""


class ZzshareClient:
    """DataApi 薄包装：统一把传输/限流异常转为 ZzshareError。"""

    def __init__(self, token: str = "") -> None:
        try:
            from zzshare.client import DataApi
        except ImportError as e:
            raise ZzshareError(
                "未安装 zzshare 依赖，请先安装（pip install zzshare）"
            ) from e
        self._api = DataApi(token=token or "")

    def close(self) -> None:
        import contextlib

        with contextlib.suppress(Exception):  # 关闭失败不影响主流程
            self._api.close()

    def daily(self, ts_code=None, trade_date=None, start_date=None,
              end_date=None, limit=None, offset=None) -> pd.DataFrame:
        try:
            return self._api.daily(
                ts_code=ts_code, trade_date=trade_date, start_date=start_date,
                end_date=end_date, limit=limit, offset=offset,
            )
        except Exception as e:
            raise ZzshareError(f"zzshare daily 请求失败: {e}") from e

    def stk_mins(self, ts_code, start_time=None, end_time=None,
                 freq: str = "1min", count=None) -> pd.DataFrame:
        try:
            return self._api.stk_mins(
                ts_code=ts_code, start_time=start_time, end_time=end_time,
                freq=freq, count=count,
            )
        except Exception as e:
            raise ZzshareError(f"zzshare stk_mins 请求失败: {e}") from e

    def rt_k(self, ts_code: str = "", fields: str | None = None) -> pd.DataFrame:
        try:
            return self._api.rt_k(ts_code=ts_code, fields=fields)
        except Exception as e:
            raise ZzshareError(f"zzshare rt_k 请求失败: {e}") from e

    def trade_days(self, day_start=None, day_end=None) -> list:
        try:
            return self._api.trade_days(day_start=day_start, day_end=day_end)
        except Exception as e:
            raise ZzshareError(f"zzshare trade_days 请求失败: {e}") from e
