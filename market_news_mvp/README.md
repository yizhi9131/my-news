# 三地市场行情与金融时政快讯 MVP 部署说明

本原型包含 **单文件前端看板** 与 **Python 自动抓取脚本 + GitHub Actions 定时任务**，采用全免费公开数据源，零服务器即可跑通 MVP。

> 合规提示：页面演示数据仅供展示，不构成投资建议。

## 目录结构

```text
market_news_mvp/
├── fetch_data.py                      # 三地指数与快讯抓取脚本（akshare / yfinance / feedparser）
├── requirements.txt                   # Python 依赖清单
├── market_pulse_dashboard.html        # 单文件前端展示看板（支持导入 JSON）
├── data/
│   ├── latest_data.json               # 自动生成的 JSON 数据（供前端直接读取）
│   └── market_news.db                 # SQLite 历史去重数据库
└── .github/
    └── workflows/
        └── update-data.yml            # GitHub Actions 每 30 分钟定时任务
```

## 1. 本地快速运行测试

```bash
python3 -m venv .venv
source .venv/bin/activate   # Windows 使用 .venv\Scripts\activate
pip install -r requirements.txt

# 离线演示模式（验证去重、UTC 时间戳、JSON 与 SQLite 输出）
python fetch_data.py --demo

# 实盘公开数据源抓取模式
python fetch_data.py --json-out data/latest_data.json --db-out data/market_news.db
```

运行成功后，打开 `market_pulse_dashboard.html`，点击右上角 **「导入 JSON」** 选择 `data/latest_data.json`，即可在前端查看真实数据结构。

### 可选：接入大模型摘要与情绪打标

`fetch_data.py` 内置了 `enrich_with_llm()` 接口，默认兼容 OpenAI Chat Completions JSON 格式。设置以下环境变量即可启用；未配置时自动回退到规则打标：

```bash
export LLM_API_KEY="你的API密钥"
export LLM_BASE_URL="https://api.openai.com/v1"   # 可替换为兼容接口地址
export LLM_MODEL="gpt-4o-mini"
```

## 2. 使用 GitHub Actions 实现每 30 分钟自动更新

1. 在 GitHub 新建仓库并推送上述全部文件（确保工作流位于 `.github/workflows/update-data.yml`）。
2. 进入仓库 **Settings → Actions → General → Workflow permissions**，勾选 **Read and write permissions**。
3. 如需启用大模型摘要，进入 **Settings → Secrets and variables → Actions** 添加 `LLM_API_KEY`（以及可选的 `LLM_BASE_URL`、`LLM_MODEL`）。
4. 在 **Actions** 页面选择 **Update Market Data & News**，先点击 **Run workflow** 手动验证一次，确认 `data/latest_data.json` 与 `data/market_news.db` 已自动提交。

## 3. 免费上线方案：Vercel + Supabase

### 方案 A：极简纯静态托管（仅 Vercel，推荐 MVP 第一阶段）

- 将 `market_pulse_dashboard.html` 重命名为 `index.html` 放在项目根目录，并将 `data/latest_data.json` 一同托管。
- 在 Vercel 导入 GitHub 仓库，Framework Preset 选择 **Other**，直接部署。
- 前端将默认静态演示数据改为 `fetch('./data/latest_data.json')` 即可在 GitHub Actions 每次提交后自动触发更新。

### 方案 B：接入 Supabase（适合长期留存与多用户查询）

1. 在 [Supabase](https://supabase.com/) 创建免费项目，在 **SQL Editor** 执行建表语句：

```sql
create table if not exists public.news_items (
  dedup_key text primary key,
  title text not null,
  summary text not null,
  source text not null,
  market text not null,
  sentiment text not null,
  published_at_utc timestamptz not null,
  url text
);

create index if not exists idx_news_published on public.news_items (published_at_utc desc);
```

2. 开启 Row Level Security（RLS），添加只读公开策略（`SELECT` 对 `anon` 开放）。
3. 在 GitHub Secrets 配置 `SUPABASE_URL` 与 `SUPABASE_SERVICE_ROLE_KEY`，在 `fetch_data.py` 中使用 `supabase-py` 将去重后的新数据 `upsert` 到 `news_items` 表（冲突键 `dedup_key`）。
4. 前端部署到 Vercel 后，通过 Supabase REST API 或 `@supabase/supabase-js` 按 `market`、`sentiment`、`published_at_utc` 分页查询展示。

## 常见问题与注意事项

- **akshare 接口变动**：`akshare` 社区更新频繁，若某天遇到字段变更，请先执行 `pip install -U akshare` 并对照报错日志调整列名映射。
- **RSS 抓取超时**：部分海外 RSS 在国内网络环境可能超时，建议放在 GitHub Actions（海外 Runner）上定时执行。
- **合规提醒**：公网展示请保留“数据仅供参考，不构成投资建议”提示，并保留新闻来源与原文链接，避免直接全文镜像受版权保护的正文。
