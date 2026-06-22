# ⚠️ 仓库已迁移

本仓库的功能已合并到 **[daily-messenger](https://github.com/nousresearch/daily-messenger)**。

## 迁移对照

| 旧入口 | 新入口 |
|--------|--------|
| `python scripts/fetch_tushare.py` | `uv run marketops tushare daily-refresh` |
| `python scripts/backfill.py` | `uv run marketops tushare stock-st backfill` |
| `python scripts/check_stock_st_zero.py` | `uv run marketops tushare stock-st check-zero` |
| `scripts/index_weight_utils.py` | `src/tushare_jobs/index_weight_daily.py` |
| `scripts/fetch_tushare.py` (stock_st) | `src/tushare_jobs/stock_st.py` |
| `scripts/fetch_tushare.py` (index_weight) | `src/tushare_jobs/index_weight.py` |
| 邮件通知 `send_email()` | `src/ops_common/notify_email.py` |
| GitHub Actions `tushare.yml` | `.github/workflows/tushare-daily.yml`（新仓库内） |

数据输出路径从 `data/stock_st/`、`data/index_weight/` 变更为 `data/tushare/stock_st/`、`data/tushare/index_weight/`。

所有测试已同步迁入 `tests/tushare_jobs/`。

---

以下是原仓库 README（仅供参考）：

# Tushare 数据搬运（电子邮箱推送版）

通过 GitHub Actions 定时拉取 Tushare 数据，存入仓库，顺手给你发一封带 CSV 附件的汇总邮件。

## 功能简介

* 抓 ST 股 (`stock_st`)：基于指定的 `trade_date`（默认是北京时间当天）。*帮你看看今天谁在雷区蹦迪。*

* 抓指数权重 (`index_weight`)：针对可配置的指数代码（默认套餐：沪深300 `000300.SH`、中证500 `000905.SH`、中证1000 `000852.SH`、创业板指 `399006.SZ`、上证50 `000016.SH`）。按照 TuShare 推荐的“月初-月末”分段拉取，默认从 2016-01-01 起抓全量，并在已有文件基础上增量补齐。

* 日频展开：自动将快照权重向前填充到下一个调仓日，输出到 `data/index_weight_daily/index_weight_daily_<code_with_dot_replaced_by_underscore>.csv`（例如 `index_weight_daily_000300_SH.csv`）。文件同时包含快照权重 `weight`（目标权重）和基于收盘价推算的漂移权重 `drift_weight`（选项，可关闭）。

* 需要无视本地缓存可设 `INDEX_FULL_REFRESH=true`。会同时生成日频展开版到 `data/index_weight_daily/index_weight_daily_<code_with_dot_replaced_by_underscore>.csv`（若不需要可设 `INDEX_WEIGHT_DAILY=false`）。

* 非交易日自动“对齐到最近交易日”，避免产生一堆只有表头的空 `stock_st` 文件。

## 参数设置

如果要在本地运行（或者调试），请按以下步骤操作：

```bash
uv sync --locked --no-dev   # 使用 uv.lock 安装运行时依赖
# 若未安装 uv，可临时用 pip：pip install -r requirements.txt（由 uv 导出）

# 设置Tushare Token
TUSHARE_TOKEN=your_token_here uv run --locked python scripts/fetch_tushare.py

# 跑单测（覆盖日频展开和空文件判断）
uv run --locked pytest
```

本地测试和Github Action运行时的可选环境变量：

* `TRADE_DATE=YYYYMMDD`

* `INDEX_START_DATE=YYYYMMDD`（默认 `20160101`，首次建库或 `INDEX_FULL_REFRESH=true` 时使用）

* `INDEX_END_DATE=YYYYMMDD`（默认对齐到北京时间“今天”）

* `INDEX_FULL_REFRESH=true`（可选，强制从 `INDEX_START_DATE` 开始全量重抓并覆盖本地文件）

* `INDEX_WEIGHT_DAILY=false`（可选，跳过生成日频展开）

* `INDEX_WEIGHT_DRIFT=false`（可选，关闭基于收盘价计算的漂移权重，仅保留快照权重）

* `INDEX_CODES=000300.SH,000905.SH,000852.SH,399006.SZ,000016.SH` 设置想要抓取的指数成分的指数代码列表，逗号分隔（默认值同上，对应沪深300/中证500/中证1000/创业板指/上证50）

* 邮件配置 (可选)：`EMAIL_TO`, `EMAIL_FROM`, `SMTP_SERVER`, `SMTP_PORT` (默认 587), `SMTP_USERNAME`, `SMTP_PASSWORD`, `SMTP_STARTTLS` (设为 `false` 可禁用)，`EMAIL_SUBJECT_PREFIX`（默认 `[tushare]`）。

  * 如果提供了 `SMTP_USERNAME`，必须同时提供 `SMTP_PASSWORD`，否则脚本会直接退出。

* 目前代码仅读取 `TUSHARE_TOKEN`。`.env.example` 中的 `TUSHARE_TOKEN_2` 暂未使用（保留字段）。

## 本地运行批量下载历史数据

脚本：`scripts/backfill.py`

* 断点续跑：目标 CSV 已存在且非空就跳过，避免重复下载。

* 交易日过滤：先拉取交易日历，只对交易日请求 `stock_st`，减少空数据浪费配额。

* 空文件重拉：若已有 CSV 只有表头（0 行数据），会视为未下载并重新抓取一次（该功能的设计思路是，当加入重试机制后，能够填补那些因为网络抖动而下载失败的数据，并进行一次新的下载尝试）

* 自定义日期范围：通过环境变量覆盖默认区间（默认 `2016-01-01` 起算到脚本运行的当天）：

* `BACKFILL_START_DATE=YYYYMMDD`

* `BACKFILL_END_DATE=YYYYMMDD`

  * 未指定时脚本会提示并使用默认值。

  * 指数权重：

* 默认会抓 `index_weight`（按月分段，适配 TuShare 接口习惯）；如不需要，可设置 `BACKFILL_INDEX_WEIGHT=false`。

* 默认同时生成日频展开版（按交易日向前填充到下一个调仓日），输出到 `data/index_weight_daily/`；如不需要，可设置 `INDEX_WEIGHT_DAILY=false`。

* 日频文件包含快照权重 `weight`（目标权重）和漂移权重 `drift_weight`（基于收盘价推算的自然漂移）；如不需要漂移权重，可设置 `INDEX_WEIGHT_DRIFT=false`。

* 日频展开何时重算：满足以下任一条件会重新生成 `data/index_weight_daily/...`：

  * `INDEX_FULL_REFRESH=true`
  * 增量抓到了新行
  * 日频文件不存在/为空
  * 开启 `INDEX_WEIGHT_DRIFT` 但现有日频文件缺少 `drift_weight` 列时会补齐

示例：

```bash
# 只补 ST，默认 2016-01-01 到今天，已存在文件跳过
TUSHARE_TOKEN=... BACKFILL_INDEX_WEIGHT=false python scripts/backfill.py

# 补 2020-2022 的 ST + 指数权重 + 日频展开（默认就会抓指数+日频）
TUSHARE_TOKEN=... BACKFILL_START_DATE=20200101 BACKFILL_END_DATE=20221231 \
INDEX_CODES=000300.SH,000905.SH python scripts/backfill.py
```

## 漂移权重说明

* 以快照日的 `weight` 作为初始持仓，不再假设每日免费再平衡。
* 日频 `drift_weight` 的计算：w_i(t) ∝ w_i(s) × P_i(t) / P_i(s)，对同一日所有成分再归一化。开启 `INDEX_WEIGHT_DRIFT=true` 时，会为所有成分股在日频区间内循环调用 `pro.daily` 拉收盘价，指数规模越大、区间越长耗时和积分消耗越多。
* 若不想生成漂移权重（例如只做暴露分析），设置 `INDEX_WEIGHT_DRIFT=false`。

## GitHub Actions 使用指南

1.提供 Secrets (配置密钥)：进入 Settings → Secrets and variables → Actions，添加以下内容：

* 你的 Tushare Token `TUSHARE_TOKEN` 。

* 邮件通知对应参数：`EMAIL_TO`, `EMAIL_FROM`, `SMTP_SERVER`, `SMTP_PORT`, `SMTP_USERNAME`, `SMTP_PASSWORD`, `SMTP_STARTTLS` 

* 设置想要抓取的指数成分的指数代码列表 `INDEX_CODES`。

2.工作流配置 (`.github/workflows/tushare.yml`)：

* 定时任务：周一到周五 UTC 01:25 (也就是北京时间 09:25，对应A股当日开盘前)。

* 手动触发：Actions → `tushare-daily` → `Run workflow`。支持覆盖 `trade_date`（ST 抓取日期）以及指数回填区间 `index_start_date` / `index_end_date`，它们会作为环境变量传入脚本以便修补历史。

* 依赖通过 `uv sync --locked --no-dev` + `uv run --locked ...` 安装和运行，记得提交 `pyproject.toml` 与 `uv.lock`。

3.自动存档：工作流会利用 `GITHUB_TOKEN` 把抓到的 `data/` 自动 Commit 回仓库。

## 备注

* 关于积分：Tushare 积分需要3000分或以上，其中，`stock_st` 需要 3000 分，`index_weight` 需要 2000 分。

* 关于邮件：如果 `EMAIL_TO` 或 `SMTP_SERVER` 没填，脚本依然会运行并抓取数据，但是无法转发运行结果。

* 关于产出：

  * `data/stock_st/stock_st_<date>.csv`
  * `data/index_weight/index_weight_<code_with_dot_replaced_by_underscore>.csv`（例如 `index_weight_000300_SH.csv`）
  * `data/index_weight_daily/index_weight_daily_<code_with_dot_replaced_by_underscore>.csv`（例如 `index_weight_daily_000300_SH.csv`，包含 `weight` 与 `drift_weight`）

* 抓取增加了带封顶的指数回退重试（默认 8 次，最长间隔约 60s），短时网络抖动会自动撑住不会立刻失败。

## 默认指数选择思路

* 300/500/1000 分别覆盖大盘、中盘、小盘，组合起来更像全市场的分层取样。
* 创业板指（399006）偏“新经济”与成长属性，补充传统行业的暴露。
* 上证50（000016）只有 50 只成分股，价格抓取调用次数少，积分/耗时性价比高。
* 这些都是常用的官方口径，默认值追求“大而全”和调用成本的平衡，仍可通过 `INDEX_CODES` 自由调整。
