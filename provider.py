"""zzshare 开源数据源 provider（MIT，https://quant.zizizaizai.com）。

方法签名对齐 custom.GenericHTTPProvider，注入 custom loader 注册表后，
各 service 无需改动即可路由到本 provider。

实现数据集（plugin.yaml 只声明真实提供的）:
  - daily    A 股原始日K（candle_mode=0，不复权）；逐只拉取，或大范围时按交易日
             分页拉全市场单日再过滤；volume 股→手
  - minute   A 股 1 分钟 K（240 根/日，实测深度 11 个月以上）；trade_time 为
             YYYYMMDDHHMM，归一为北京墙钟 naive；volume 股→手
  - realtime A 股全市场实时快照（rt_k，fields=all）；quote_rate/turnover_rate
             百分制→小数制，volume 股→手；匿名 1 次/分钟，内部按 60 秒缓存，
             token 用户 20 次/分钟（3 秒间隔）
未声明 adj_factor / depth5 / financial → provider_has_dataset 为 False，
自动回退 TickFlow。

单位与口径（CONTRIBUTING §3.1，实测 2026-12-06）:
  - zzshare daily/stk_mins/rt_k 的 volume 单位均为股（amount/vol ≈ 收盘价），
    本项目日K/分钟/实时契约均为手 → 统一 floor(股/100)。
  - quote_rate / pct_chg / turnover_rate 均为百分数值（0.74 = +0.74%），
    本项目 realtime change_pct / turnover_rate 契约为小数制 → 显式 /100。
  - 日K取数不传 adj，candle_mode=0（不复权）；前复权一律由 indicators.pipeline
    用本地因子计算，provider 不得自行复权。
  - rt_k 无服务端时间戳，timestamp 取本地拉取时间；缺失字段置 None，不伪造。

Token 可选：secrets.json 的 zzshare_api_key 优先，其次环境变量 ZZSHARE_TOKEN；
均未配置时匿名调用（实时 1 次/分钟）。token 在官网个人资料页免费获取。
"""

from __future__ import annotations

import contextlib
import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

import polars as pl

from app.data_providers.base import ProviderRequestError
from app.data_providers.normalizer import normalize_daily
from app.plugins.zzshare.client import ZzshareError

logger = logging.getLogger(__name__)

# 只声明真实提供的数据集；其余数据集 provider_has_dataset 返回 False → 回退 tickflow
_DATASETS = ("daily", "minute", "realtime")

TOKEN_ENV = "ZZSHARE_TOKEN"
SECRETS_FIELD = "zzshare_api_key"  # secrets.json 字段名，优先级高于 .env

_DAILY_SMALL_LIMIT = 20      # 标的数量 ≤ 此值走逐只日K，否则按日拉全市场分页
_DAILY_SLICE_DAYS = 1000     # daily 单次跨度 ≤1500 天、≤1000 条；按 1000 自然日分片
_DAILY_PAGE_LIMIT = 1000     # 全市场单日分页每页行数
_DAILY_MAX_PAGES = 10        # 单日分页上限（防 count 异常死循环）
_DAILY_INTERVAL_S = 0.2      # 日K请求节流
_MINUTE_SLICE_DAYS = 30      # 分钟窗口分片（自然日）
_MINUTE_INTERVAL_S = 0.2     # 分钟请求节流
_RT_ANON_INTERVAL_MS = 60_000   # 匿名实时快照最小间隔（实测 1 次/分钟）
_RT_TOKEN_INTERVAL_MS = 3_000   # token 用户 20 次/分钟


def get_token() -> str:
    from app import secrets_store

    return secrets_store.get_env_backed_secret(SECRETS_FIELD, TOKEN_ENV)


def availability() -> tuple[bool, str]:
    """loader 启动自检：zzshare 依赖可导入即注册（匿名可用，token 可选）。不抛异常。"""
    import importlib.util

    if importlib.util.find_spec("zzshare") is None:
        return False, "未安装 zzshare 依赖（可在插件卡片点安装，或 pip install zzshare）"
    return True, "ok"


@dataclass
class _ZzshareConfig:
    """轻量 config shim，让 custom loader 的 provider_has_dataset 能识别本 provider。"""

    name: str = "zzshare"
    display_name: str = "zzshare"
    datasets: dict = field(default_factory=lambda: dict.fromkeys(_DATASETS))
    path: None = None
    builtin: bool = True


def _to_float(value) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _to_date(value) -> date | None:
    """'YYYYMMDD' → date；非法值返回 None，不伪造。"""
    if value is None:
        return None
    try:
        return datetime.strptime(str(value).strip(), "%Y%m%d").date()
    except (TypeError, ValueError):
        return None


def _to_datetime(value) -> datetime | None:
    """'YYYYMMDDHHMM' → 北京墙钟 naive datetime；非法值返回 None。"""
    if value is None:
        return None
    try:
        return datetime.strptime(str(value).strip(), "%Y%m%d%H%M")
    except (TypeError, ValueError):
        return None


def _ymd(d: date) -> str:
    return d.strftime("%Y%m%d")


class ZzshareProvider:
    """zzshare 数据源。realtime = 全市场快照（quote_service 全市场模式轮询调用）。"""

    name = "zzshare"
    builtin = True

    def __init__(self, client=None) -> None:
        self.config = _ZzshareConfig()
        self._client = client  # 测试注入假 client；生产默认创建真实 client
        self._token = get_token()
        self._rt_min_interval_ms = (
            _RT_TOKEN_INTERVAL_MS if self._token else _RT_ANON_INTERVAL_MS
        )
        self._rt_cache: list[dict] = []
        self._rt_cache_ts_ms = 0

    def close(self) -> None:  # loader.load_all 重建注册表时会对每个 provider 调 close
        if self._client is not None:
            with contextlib.suppress(Exception):
                self._client.close()
            self._client = None
        self._rt_cache = []

    def _get_client(self):
        if self._client is None:
            from app.plugins.zzshare.client import ZzshareClient

            self._client = ZzshareClient(token=self._token)
        return self._client

    # ---- daily ----
    def get_daily(
        self,
        symbols: list[str],
        start_time: datetime | None,
        end_time: datetime | None,
        asset_type: str = "stock",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> pl.DataFrame:
        """A 股日K → 内部契约。原始价、volume 股→手（floor /100）。

        小范围逐只拉取（单股单次≤1000 条、跨度≤1500 天，按 1000 自然日分片）；
        大范围按交易日分页拉全市场单日再过滤到请求标的。单只/单日失败只隔离
        该批并记 warning；全部失败抛 ProviderRequestError，不静默成功。
        """
        if not symbols or asset_type != "stock":
            return pl.DataFrame()
        symbols = list(dict.fromkeys(symbols))
        end_dt = end_time or datetime.now()
        start_dt = start_time or (end_dt - timedelta(days=365))
        start_d, end_d = start_dt.date(), end_dt.date()
        if start_d > end_d:
            return pl.DataFrame()

        span_days = (end_d - start_d).days + 1
        est_per_symbol = len(symbols) * math.ceil(span_days / _DAILY_SLICE_DAYS)
        est_per_day = span_days * 6  # 全市场约 5300 只，每日约 6 页
        frames: list[pl.DataFrame] = []
        if est_per_symbol <= est_per_day:
            frames = self._daily_per_symbol(symbols, start_d, end_d, on_chunk_done)
        else:
            frames = self._daily_per_day(symbols, start_d, end_d, on_chunk_done)
        parts = [f for f in frames if not f.is_empty()]
        if not parts:
            return pl.DataFrame()
        # API 返回倒序；多分片拼接后统一按标的/日期升序
        return pl.concat(parts, how="diagonal_relaxed").sort(["symbol", "date"])

    def _daily_per_symbol(self, symbols, start_d, end_d, on_chunk_done):
        frames: list[pl.DataFrame] = []
        failed: list[str] = []
        total = len(symbols)
        for i, sym in enumerate(symbols):
            rows: list[dict] = []
            ok = True
            cur = start_d
            while cur <= end_d:
                chunk_end = min(end_d, cur + timedelta(days=_DAILY_SLICE_DAYS - 1))
                try:
                    df = self._get_client().daily(
                        ts_code=sym, start_date=_ymd(cur), end_date=_ymd(chunk_end)
                    )
                    rows.extend(self._daily_rows(sym, df))
                except ZzshareError as e:
                    logger.warning("zzshare 日K拉取失败 %s [%s ~ %s]: %s", sym, cur, chunk_end, e)
                    ok = False
                    break
                time.sleep(_DAILY_INTERVAL_S)
                cur = chunk_end + timedelta(days=1)
            if not ok:
                failed.append(sym)
            elif rows:
                frames.append(normalize_daily(rows, source=self.name))
            if on_chunk_done:
                on_chunk_done(i + 1, total)
        if failed and not frames:
            raise ProviderRequestError(f"zzshare 日K全部失败: {', '.join(failed[:5])}")
        if failed:
            logger.warning("zzshare 日K缺失 %d/%d 标的: %s", len(failed), total, ", ".join(failed[:20]))
        return frames

    def _daily_per_day(self, symbols, start_d, end_d, on_chunk_done):
        try:
            trading_days = self._get_client().trade_days(
                day_start=start_d.isoformat(), day_end=end_d.isoformat()
            )
        except ZzshareError as e:
            raise ProviderRequestError(f"zzshare 交易日历拉取失败: {e}") from e
        days = sorted({
            d for t in (trading_days or []) if isinstance(t, str)
            for d in [_to_date(t.replace("-", ""))]
            if d is not None and start_d <= d <= end_d
        })
        if not days:  # 交易日历为空/不可用时退回逐只路径
            return self._daily_per_symbol(symbols, start_d, end_d, on_chunk_done)
        symset = set(symbols)
        frames: list[pl.DataFrame] = []
        failed_days: list[date] = []
        for i, day in enumerate(days):
            rows: list[dict] = []
            try:
                offset = 0
                for _page in range(_DAILY_MAX_PAGES):
                    df = self._get_client().daily(
                        trade_date=_ymd(day), limit=_DAILY_PAGE_LIMIT, offset=offset
                    )
                    page_rows = self._daily_rows(None, df, symset)
                    rows.extend(page_rows)
                    if df is None or len(df) < _DAILY_PAGE_LIMIT:
                        break
                    offset += _DAILY_PAGE_LIMIT
                    time.sleep(_DAILY_INTERVAL_S)
            except ZzshareError as e:
                logger.warning("zzshare 日K全市场拉取失败 %s: %s", day, e)
                failed_days.append(day)
                rows = []
            if rows:
                frames.append(normalize_daily(rows, source=self.name))
            if on_chunk_done:
                on_chunk_done(i + 1, len(days))
        if failed_days and not frames:
            raise ProviderRequestError(f"zzshare 日K全市场拉取全部失败: {failed_days[0]}")
        return frames

    @staticmethod
    def _daily_rows(symbol, df, symset=None) -> list[dict]:
        """zzshare daily 原始行 → 内部行（volume 股→手；非法行丢弃并记数）。"""
        if df is None or df.empty:
            return []
        out: list[dict] = []
        dropped = 0
        for row in df.to_dict("records"):
            sym = row.get("ts_code") or symbol
            if not sym or (symset is not None and sym not in symset):
                continue
            d = _to_date(row.get("trade_date"))
            v = _to_float(row.get("vol"))
            if d is None:
                dropped += 1
                continue
            out.append({
                "symbol": sym,
                "date": d,
                "open": _to_float(row.get("open")),
                "high": _to_float(row.get("high")),
                "low": _to_float(row.get("low")),
                "close": _to_float(row.get("close")),
                "volume": math.floor(v / 100.0) if v is not None else None,
                "amount": _to_float(row.get("amount")),
            })
        if dropped:
            logger.warning("zzshare 日K丢弃 %d 行（trade_date 非法）", dropped)
        return out

    # ---- minute ----
    def get_minute(
        self,
        symbols: list[str],
        start_time: datetime | None,
        end_time: datetime | None,
        asset_type: str = "stock",
        freq: str = "1m",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> pl.DataFrame:
        """A 股 1 分钟 K → 内部契约（北京墙钟 naive、volume 股→手、升序）。

        仅支持 1m；其他频率明确抛错，不静默改用 1m 数据。
        """
        if not symbols or asset_type != "stock":
            return pl.DataFrame()
        if freq != "1m":
            raise ProviderRequestError(f"zzshare 分钟仅支持 1m，收到 freq={freq!r}")
        symbols = list(dict.fromkeys(symbols))
        end_dt = end_time or datetime.now()
        start_dt = start_time or (end_dt - timedelta(days=5))
        start_d, end_d = start_dt.date(), end_dt.date()
        frames: list[pl.DataFrame] = []
        for i, sym in enumerate(symbols):
            rows: list[dict] = []
            cur = start_d
            while cur <= end_d:
                chunk_end = min(end_d, cur + timedelta(days=_MINUTE_SLICE_DAYS - 1))
                try:
                    df = self._get_client().stk_mins(
                        ts_code=sym, start_time=cur.isoformat(),
                        end_time=chunk_end.isoformat(), freq="1min",
                    )
                    rows.extend(self._minute_rows(sym, df, start_dt, end_dt))
                except ZzshareError as e:
                    raise ProviderRequestError(f"zzshare 分钟拉取失败 {sym}: {e}") from e
                time.sleep(_MINUTE_INTERVAL_S)
                cur = chunk_end + timedelta(days=1)
            if rows:
                frames.append(pl.DataFrame(rows))
            if on_chunk_done:
                on_chunk_done(i + 1, len(symbols))
        if not frames:
            return pl.DataFrame()
        return (
            pl.concat(frames, how="diagonal_relaxed")
            .sort(["symbol", "datetime"])
            .select(["symbol", "datetime", "open", "high", "low", "close", "volume", "amount"])
        )

    @staticmethod
    def _minute_rows(symbol, df, start_dt, end_dt) -> list[dict]:
        """zzshare stk_mins 原始行 → 内部行（trade_time 解析、volume 股→手、窗口过滤）。"""
        if df is None or df.empty:
            return []
        out: list[dict] = []
        for row in df.to_dict("records"):
            dt = _to_datetime(row.get("trade_time"))
            if dt is None or dt < start_dt or dt > end_dt:
                continue
            v = _to_float(row.get("vol"))
            out.append({
                "symbol": symbol,
                "datetime": dt,
                "open": _to_float(row.get("open")),
                "high": _to_float(row.get("high")),
                "low": _to_float(row.get("low")),
                "close": _to_float(row.get("close")),
                "volume": math.floor(v / 100.0) if v is not None else None,
                "amount": _to_float(row.get("amount")),
            })
        return out

    # ---- realtime ----
    def get_realtime(self) -> list[dict]:
        """全市场实时快照 → 内部 realtime records。失败软返回 []（不阻断轮询）。

        匿名 1 次/分钟：限流窗口内直接返回上轮缓存（timestamp 保持原始拉取时间，
        下游 freshness 据此判断 delayed/stale，不伪造实时性）。
        """
        now_ms = int(time.time() * 1000)
        if self._rt_cache and now_ms - self._rt_cache_ts_ms < self._rt_min_interval_ms:
            return list(self._rt_cache)
        try:
            df = self._get_client().rt_k(fields="all")
        except ZzshareError as e:
            logger.warning("zzshare 实时行情拉取失败: %s", e)
            return []
        records = [r for r in (self._map_snapshot_row(row, now_ms) for row in df.to_dict("records")) if r is not None]
        if not records:
            logger.warning("zzshare 实时快照 0 行（疑似接口结构变化），返回空列表")
            return []
        self._rt_cache = records
        self._rt_cache_ts_ms = now_ms
        logger.info("zzshare 实时行情拉取完成: %d 条", len(records))
        return list(records)

    def get_realtime_indices(self, symbols: list[str]) -> list[dict] | None:
        """指数实时快照：仅从最近一次全市场快照缓存中筛选（不额外发请求）。

        缓存为空或无匹配行时返回 None（源未覆盖指数），上层保留上轮有效指数
        缓存，本地日K兜底接管；不把“未覆盖”伪装成“成功但无数据”。
        """
        if not self._rt_cache:
            return None
        wanted = {s for s in (symbols or []) if s}
        matched = [r for r in self._rt_cache if r["symbol"] in wanted]
        return matched if matched else None

    @staticmethod
    def _map_snapshot_row(row: dict, fetched_ms: int) -> dict | None:
        """zzshare rt_k 行 → 内部 realtime record。字段缺失按依赖推导，不伪造。"""
        symbol = row.get("ts_code")
        if not symbol:
            return None
        last = _to_float(row.get("close"))
        prev = _to_float(row.get("pre_close"))
        # 百分数（0.74 = +0.74%）→ 小数制（0.0074）
        pct = _to_float(row.get("quote_rate"))
        change_pct = pct / 100.0 if pct is not None else None
        change_amount = None
        if last is not None and prev is not None:
            change_amount = last - prev
        if change_pct is None and change_amount is not None and prev not in (None, 0):
            change_pct = change_amount / prev
        turnover = _to_float(row.get("turnover_rate"))
        volume = _to_float(row.get("vol"))
        return {
            "symbol": symbol,
            "name": row.get("name"),
            "last_price": last,
            "prev_close": prev,
            "open": _to_float(row.get("open")),
            "high": _to_float(row.get("high")),
            "low": _to_float(row.get("low")),
            "volume": math.floor(volume / 100.0) if volume is not None else None,
            "amount": _to_float(row.get("amount")),
            "change_pct": change_pct,
            "change_amount": change_amount,
            "amplitude": None,  # rt_k 未提供，不启发式计算
            "turnover_rate": turnover / 100.0 if turnover is not None else None,
            "timestamp": fetched_ms,
            "session": None,
        }

    # ---- settings 試拉 ----
    def test_dataset(self, dataset: str, symbols: list[str] | None = None) -> dict:
        """设置页“试拉”：小窗口实测，返回 {provider, dataset, rows, columns, preview}；
        未声明数据集返回 error 字段（将回退 TickFlow）。"""
        test_symbols = symbols or ["000001.SZ"]
        try:
            if dataset == "daily":
                end = datetime.now()
                df = self.get_daily(test_symbols, end - timedelta(days=7), end, "stock")
                return self._test_result(dataset, df.height, df.columns, df.head(5).to_dicts())
            if dataset == "minute":
                end = datetime.now()
                df = self.get_minute(test_symbols, end - timedelta(days=3), end, "stock", "1m")
                return self._test_result(dataset, df.height, df.columns, df.head(5).to_dicts())
            if dataset == "realtime":
                rows = self.get_realtime()
                cols = sorted({k for r in rows[:5] for k in r}) if rows else []
                return self._test_result(dataset, len(rows), cols, rows[:5])
            return {
                "provider": self.name, "dataset": dataset,
                "error": f"未声明数据集 {dataset}，将回退 TickFlow",
            }
        except (ZzshareError, ProviderRequestError) as e:
            return {"provider": self.name, "dataset": dataset, "error": str(e)}

    def _test_result(self, dataset, rows, columns, preview):
        return {
            "provider": self.name,
            "dataset": dataset,
            "rows": rows,
            "columns": list(columns),
            "preview": preview,
        }
