# zzshare 数据源插件

## 位置

`backend/app/plugins/zzshare/`（内置插件，官方 `plugin.yaml` 机制；未改 panel 核心代码）

- `plugin.yaml` — 清单：`datasets: [daily, minute, realtime]`，`runtime: python`
- `provider.py` — `ZzshareProvider`（字段映射、单位换算、节流缓存、试拉）
- `client.py` — `zzshare.client.DataApi` 薄包装（只做调用，不映射）
- `requirements.txt` — `zzshare>=0.4.14`

## 启用方法

1. 安装依赖（二选一）：
   - 设置页 → 数据源 → zzshare 卡片 → 点「安装」（走 `install_plugin`，`uv pip install -r requirements.txt` 装进后端 venv）；
   - 或手动：`backend/.venv/bin/python -m pip install zzshare`（uv 管理的 venv 无 pip 时用 `uv pip install --python backend/.venv/bin/python zzshare`）。
2. 插件 `check` 只检测 zzshare 是否可导入；匿名可用，无需配置 Key，设置页即可切换为数据源。
3. 可选 token（提升实时限流）：官网 <https://quant.zizizaizai.com> 个人资料页免费获取，写入后端 `.env` 的 `ZZSHARE_TOKEN`（或 `data/user_data/secrets.json` 的 `zzshare_api_key` 字段），重启后端生效。

## 覆盖的数据集

| 数据集 | 来源 | 口径 |
| --- | --- | --- |
| `daily` | `DataApi.daily`（原始价，`candle_mode=0` 不复权） | `symbol/date/open/high/low/close/volume(手)/amount(元)`；小范围逐只拉取（按 1000 天分片），大范围按交易日分页拉全市场单日再过滤 |
| `minute` | `DataApi.stk_mins`（`freq=1min`） | 240 根/日，`trade_time YYYYMMDDHHMM` → 北京墙钟 naive，`volume` 股→手，升序返回 |
| `realtime` | `DataApi.rt_k(fields="all")` 全市场快照 | `change_pct`/`turnover_rate` 百分数→小数制，`volume` 股→手；失败软返回 `[]` |

指数补充：`get_realtime_indices` 仅从最近一次全市场快照缓存中筛选；快照不含指数时返回 `None`，由本地日K兜底（实测全市场快照不含四只核心指数）。

## 不覆盖（未声明，自动回退 TickFlow）

- `adj_factor`：zzshare daily 带 `factor` 列但为累积复权因子，与 panel 的单事件 `ex_factor` 口径不同，未做推导
- `depth5`：`rt_k` 的 `bid_grp`/`offer_grp` 五档字符串未验证解析口径
- `financial`：zzshare 有 `finance_*` 接口，但未映射 panel 的财务 canonical 列
- `instruments`：`stock_basic` 未接（维表走 TickFlow）
- 逐笔 tick、Level2 盘口深度：zzshare 无此接口

## 已知限制

- **实时限流**：匿名 `rt_k` 仅 1 次/分钟（实测第二调用即 `ApiRateLimitError`）；插件内部按 60 秒缓存上轮快照（`timestamp` 保持原始拉取时间，下游 freshness 会据此标 delayed/stale）。默认 6 秒轮询下匿名只能 60 秒刷新一次；token 用户 20 次/分钟（插件按 3 秒间隔）。
- **全市场深同步慢**：zzshare 无 fuyao 式的整包 dump；全市场多年日K需逐只或逐日分页拉取（数千次请求量级），首装/深同步建议用 TickFlow 或 fuyao，本插件适合自选/小范围同步。
- **分钟深度**：实测 11 个月前（2026-01-05）仍有数据，未声明 `minute_history_days`（按深历史处理）。
- **非交易日**：`rt_k` 在周日仍返回上一交易日快照（实测 2026-12-06 周日返回 5224 行 12-04 数据），属上游行为，`timestamp` 为拉取时间。

## 验证结果（2026-12-06，均为真实调用）

探针与端到端脚本：`/tmp/zz_probe.py`、`/tmp/zz_probe2.py`、`/tmp/zz_probe3.py`、`/tmp/zz_verify.py`。

- `daily`：`000001.SZ 2026-12-01~12-04` 返回 4 行；`vol` 单位实测为股（`amount/vol ≈ close`），已 /100 转手；`trade_date` 为 `YYYYMMDD` 字符串，倒序返回，插件内转升序。
- `daily(trade_date=20261204)`：默认只返回 100 行，`limit=100, offset=100` 返回第 101–200 只，分页可用。
- `stk_mins`：`000001.SZ 2026-12-04` 返回 240 根（09:31→15:00）；多日窗口一次返回 960 根（4 天）；2026-06-01 与 2026-01-05 均有 240 根。
- `rt_k()`：周日返回 5224 行；`fields="all"` 时 `quote_rate=0.74`、`turnover_rate=0.79` 均为百分数（已 /100），与 `(close-prev_close)/prev_close` 推导一致；`rt_k(ts_code="000001.SH")` 可返回上证指数行，但全市场快照不含指数。
- 限流：匿名 `rt_k` 第 2 次/分钟调用报 `ApiRateLimitError: Rate limit exceeded: 1 req/min`。
- Loader：`list_plugins()` 含 zzshare（`available: True`）；`provider_has_dataset` 对 daily/minute/realtime 为 True，对 adj_factor/depth5/financial 为 False。
- Provider 端到端（`loader.get_provider("zzshare")`）：`get_daily` 4 行 8 列、`get_minute` 240 行 8 列、`get_realtime` 5224 行、`get_realtime_indices` 返回 `None`（快照无指数）；`test_dataset` 三数据集均成功（daily 5 行、minute 480 行、realtime 5224 行）。
- `install_plugin("zzshare")` 返回 `(True, "安装成功")`。
- 契约测试：`backend/tests/test_zzshare_provider.py` 15 passed（假 client，不依赖真实网络）；`ruff check` 干净；`test_custom_loader_install.py` + `test_custom_provider_indices.py` 14 passed。

环境：zzshare 0.4.19（`pip install zzshare` 实际装到的版本，高于清单要求的 >=0.4.14），后端 venv Python 3.12.3。
