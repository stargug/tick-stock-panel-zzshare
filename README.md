# tick-stock-panel zzshare data source plugin

A data source plugin for [tick-stock-panel](https://github.com/shy3130/tick-stock-panel) (A-share quant workbench) that plugs in [zzshare](https://github.com/zzquant/zzshare) (MIT, https://quant.zizizaizai.com) as a data source — with zero changes to the panel's core code.

## What it provides

| Dataset | Source | Notes |
| --- | --- | --- |
| `daily` | `DataApi.daily` | Raw (unadjusted) daily K, volume converted shares → lots |
| `minute` | `DataApi.stk_mins` (`freq=1min`) | 240 bars/day, verified depth 11+ months |
| `realtime` | `DataApi.rt_k(fields="all")` | Full-market snapshot; anonymous 1 req/min with 60 s in-plugin cache, 20 req/min with a free token |

Not covered (falls back to TickFlow automatically): `adj_factor`, `depth5`, `financial`, `instruments`.

## Install

1. Copy this folder to `backend/app/plugins/zzshare/` in tick-stock-panel, or import the zip in the panel (plugin.yaml at the zip root).
2. In the panel: Settings → Data source → zzshare → Install (installs `zzshare>=0.4.14` into the backend venv).
3. Optional: get a free token at https://quant.zizizaizai.com (profile page) and set `ZZSHARE_TOKEN` in the backend `.env` to raise the realtime limit from 1/min to 20/min. Anonymous use works without it.

## Verified (2026-12-05, real calls, 2026-12-04 data)

- `daily`: 000001.SZ, 2026-12-01–12-04 → 4 rows
- `minute`: 000001.SZ, 2026-12-04 → 240 bars (09:31–15:00)
- `realtime`: full-market snapshot → 5,224 rows
- Contract tests: 15 passed (`backend/tests/test_zzshare_provider.py`); `ruff check` clean

Full details, limits and probe scripts: see `README-PLUGIN.md`.

## License

MIT — see `LICENSE`.
