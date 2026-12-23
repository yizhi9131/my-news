#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
三地市场（A股 / 港股 / 美股）行情与金融时政快讯自动抓取脚本（MVP）

数据源（全部免费）：
- A股 / 港股指数与快讯：akshare
- 美股主要指数：yfinance
- 时政与财经 RSS：feedparser（CNBC、BBC、Google News RSS 中英文订阅源）

特性：
- 统一 UTC ISO-8601 时间戳
- URL 标准化 + 标题哈希去重
- 指数退避重试与单源异常隔离
- 支持 JSON 与 SQLite 双格式输出
- 预留可选的大模型（LLM）摘要与情绪打标接口函数
- 提供 --demo 参数用于在无外网环境验证输出结构
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

# 日志配置
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("market_news_fetcher")

# RSS 订阅源配置（可按需增删）
RSS_FEEDS: list[dict[str, str]] = [
    {
        "name": "CNBC Top News",
        "url": "https://www.cnbc.com/id/100003114/device/rss/rss.html",
        "market": "美股",
    },
    {
        "name": "BBC Business",
        "url": "https://feeds.bbci.co.uk/news/business/rss.xml",
        "market": "宏观/时政",
    },
    {
        "name": "Google News 中文（A股/港股）",
        "url": "https://news.google.com/rss/search?q=A%E8%82%A1+OR+%E6%B8%AF%E8%82%A1+OR+%E6%81%92%E7%94%9F%E6%8C%87%E6%95%B0&hl=zh-CN&gl=CN&ceid=CN:zh-Hans",
        "market": "A股",
    },
    {
        "name": "Google News 英文（Fed/US Stocks）",
        "url": "https://news.google.com/rss/search?q=Federal+Reserve+OR+S%26P+500+OR+Nasdaq&hl=en-US&gl=US&ceid=US:en",
        "market": "美股",
    },
]

# 需要剥离的常见 URL 跟踪参数
TRACKING_PARAMS = {
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "fbclid",
    "gclid",
    "ref",
}


def retry_call(
    func: Callable[[], Any],
    retries: int = 3,
    base_delay: float = 1.5,
    label: str = "task",
) -> Any:
    """通用重试封装（指数退避）。"""
    last_err: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            return func()
        except Exception as exc:
            last_err = exc
            if attempt < retries:
                delay = base_delay * (2 ** (attempt - 1))
                logger.warning("[%s] 第 %d/%d 次失败: %s，%.1fs 后重试", label, attempt, retries, exc, delay)
                time.sleep(delay)
            else:
                logger.error("[%s] 连续 %d 次失败，跳过该数据源: %s", label, retries, exc)
    raise last_err if last_err else RuntimeError(f"{label} failed")


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_utc_iso(raw_ts: Any, assume_tz_offset_hours: int = 0) -> str:
    """将各种时间格式统一转换为 UTC ISO-8601 字符串。"""
    if raw_ts is None or raw_ts == "":
        return now_utc_iso()

    if isinstance(raw_ts, time.struct_time):
        dt = datetime(*raw_ts[:6], tzinfo=timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    if isinstance(raw_ts, datetime):
        if raw_ts.tzinfo is None:
            raw_ts = raw_ts.replace(tzinfo=timezone(timedelta(hours=assume_tz_offset_hours)))
        return raw_ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    text = str(raw_ts).strip()
    # 尝试 RFC 2822（RSS 常见格式）
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        pass

    # 尝试 ISO 或常见中文接口格式 YYYY-MM-DD HH:MM:SS
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(text, fmt).replace(
                tzinfo=timezone(timedelta(hours=assume_tz_offset_hours))
            )
            return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            continue

    return now_utc_iso()


def normalize_url(url: str) -> str:
    """去除跟踪参数并规范化 URL。"""
    if not url:
        return ""
    parsed = urlparse(url.strip())
    clean_query = [
        (k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=False) if k.lower() not in TRACKING_PARAMS
    ]
    return urlunparse(
        (parsed.scheme.lower(), parsed.netloc.lower(), parsed.path.rstrip("/"), "", urlencode(clean_query), "")
    )


def normalize_title(title: str) -> str:
    """用于标题去重的规范化处理（去除空白与常见标点）。"""
    return re.sub(r"[\s\-—–|｜:：,，.。!！?？\"'“”‘’()（）\[\]【】]+", "", title.lower())


def make_dedup_key(url: str, title: str) -> str:
    """结合标准化 URL 与标准化标题生成唯一去重键。"""
    norm_u = normalize_url(url)
    norm_t = normalize_title(title)
    seed = f"{norm_u}|{norm_t}" if norm_u else norm_t
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:24]


def strip_html(text: str) -> str:
    return re.sub(r"<[^>]+>", "", text or "").replace("&nbsp;", " ").strip()


def classify_sentiment_fallback(text: str) -> str:
    """无 LLM Key 时的轻量规则情绪打标（仅作演示兜底）。"""
    pos_words = ("上涨", "利好", "净流入", "增长", "回暖", "突破", "创新高", "增持", "rally", "surge", "gain", "beat")
    neg_words = ("下跌", "利空", "净流出", "回落", "承压", "下调", "预警", "风险", "drop", "fall", "plunge", "miss")
    t = text.lower()
    pos_score = sum(1 for w in pos_words if w in t)
    neg_score = sum(1 for w in neg_words if w in t)
    if pos_score > neg_score:
        return "偏利好"
    if neg_score > pos_score:
        return "偏利空"
    return "中性"


def enrich_with_llm(item: dict[str, Any]) -> dict[str, Any]:
    """
    预留的大模型摘要与情绪打标接口函数。

    启用方式：设置环境变量 LLM_API_KEY（以及可选的 LLM_BASE_URL、LLM_MODEL）。
    默认兼容 OpenAI Chat Completions JSON 格式接口；未配置时自动回退到规则兜底。
    """
    api_key = os.getenv("LLM_API_KEY", "").strip()
    if not api_key:
        item["sentiment"] = item.get("sentiment") or classify_sentiment_fallback(
            f"{item['title']} {item['summary']}"
        )
        return item

    import urllib.request

    base_url = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    model = os.getenv("LLM_MODEL", "gpt-4o-mini")
    prompt = (
        "请用简体中文对以下财经/时政新闻输出 JSON："
        '{"summary": "不超过2句的客观摘要", "sentiment": "偏利好|中性|偏利空", "market": "A股|港股|美股|宏观/时政"}\n'
        f"标题：{item['title']}\n正文片段：{item['summary'][:800]}"
    )
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": 0.2,
        "response_format": {"type": "json_object"},
    }
    req = urllib.request.Request(
        f"{base_url}/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        content = json.loads(data["choices"][0]["message"]["content"])
        if content.get("summary"):
            item["summary"] = content["summary"].strip()
        if content.get("sentiment") in ("偏利好", "中性", "偏利空"):
            item["sentiment"] = content["sentiment"]
        if content.get("market") in ("A股", "港股", "美股", "宏观/时政"):
            item["market"] = content["market"]
    except Exception as exc:
        logger.warning("[LLM] 调用失败，回退规则打标: %s", exc)
        item["sentiment"] = classify_sentiment_fallback(f"{item['title']} {item['summary']}")
    return item


# -------------------------
# 1. A股 / 港股（akshare）
# -------------------------
def fetch_cn_hk_indices() -> list[dict[str, Any]]:
    """使用 akshare 拉取上证指数、深证成指、恒生指数。"""
    import akshare as ak  # type: ignore

    results: list[dict[str, Any]] = []

    def _fetch_a() -> None:
        df = ak.stock_zh_index_spot_em()
        targets = {"000001": ("000001.SH", "上证指数", "sh"), "399001": ("399001.SZ", "深证成指", "sz")}
        for code, (symbol, name, idx_id) in targets.items():
            row = df[df["代码"].astype(str) == code]
            if not row.empty:
                r = row.iloc[0]
                results.append(
                    {
                        "id": idx_id,
                        "symbol": symbol,
                        "name": name,
                        "market": "A股",
                        "price": float(r["最新价"]),
                        "change": float(r["涨跌额"]),
                        "change_pct": float(r["涨跌幅"]),
                    }
                )

    def _fetch_hk() -> None:
        df = ak.stock_hk_index_spot_em()
        row = df[df["代码"].astype(str) == "HSI"]
        if not row.empty:
            r = row.iloc[0]
            results.append(
                {
                    "id": "hsi",
                    "symbol": "HSI",
                    "name": "恒生指数",
                    "market": "港股",
                    "price": float(r["最新价"]),
                    "change": float(r["涨跌额"]),
                    "change_pct": float(r["涨跌幅"]),
                }
            )

    for label, fn in (("akshare A股指数", _fetch_a), ("akshare 港股指数", _fetch_hk)):
        try:
            retry_call(fn, retries=2, label=label)
        except Exception:
            pass
    return results


def fetch_cn_hk_news(limit: int = 12) -> list[dict[str, Any]]:
    """使用 akshare 拉取全球财经快讯（财联社电报等公开接口）。"""
    import akshare as ak  # type: ignore

    items: list[dict[str, Any]] = []

    def _fetch() -> Any:
        # akshare 版本差异兼容：优先尝试财联社全球电报
        if hasattr(ak, "stock_info_global_cls"):
            return ak.stock_info_global_cls(symbol="全部")
        return ak.stock_info_global_em()

    try:
        df = retry_call(_fetch, retries=2, label="akshare 全球快讯")
        for _, row in df.head(limit).iterrows():
            title = str(row.get("标题") or row.get("内容") or "")[:60].strip()
            summary = str(row.get("内容") or title).strip()
            if len(summary) > 160:
                summary = summary[:157] + "..."
            raw_time = f"{row.get('发布日期', '')} {row.get('发布时间', '')}".strip()
            market = "港股" if ("港股" in title or "恒生" in title) else "A股"
            items.append(
                {
                    "title": title,
                    "summary": summary,
                    "source": "akshare 财经快讯",
                    "published_at_utc": to_utc_iso(raw_time, assume_tz_offset_hours=8),
                    "market": market,
                    "sentiment": "",
                    "url": str(row.get("链接") or ""),
                }
            )
    except Exception:
        pass
    return items


# -------------------------
# 2. 美股指数（yfinance）
# -------------------------
def fetch_us_indices() -> list[dict[str, Any]]:
    """使用 yfinance 拉取标普500与纳斯达克综合指数。"""
    import yfinance as yf  # type: ignore

    targets = [
        ("spx", "^GSPC", "SPX", "标普500"),
        ("ixic", "^IXIC", "IXIC", "纳斯达克"),
    ]
    results: list[dict[str, Any]] = []

    for idx_id, ticker, symbol, name in targets:
        def _fetch_one(tk: str = ticker) -> tuple[float, float, float]:
            hist = yf.Ticker(tk).history(period="5d")
            if hist is None or len(hist) < 2:
                raise ValueError(f"{tk} 历史数据不足")
            last_close = float(hist["Close"].iloc[-1])
            prev_close = float(hist["Close"].iloc[-2])
            change = last_close - prev_close
            pct = (change / prev_close) * 100 if prev_close else 0.0
            return last_close, change, pct

        try:
            price, change, pct = retry_call(_fetch_one, retries=2, label=f"yfinance {symbol}")
            results.append(
                {
                    "id": idx_id,
                    "symbol": symbol,
                    "name": name,
                    "market": "美股",
                    "price": round(price, 2),
                    "change": round(change, 2),
                    "change_pct": round(pct, 2),
                }
            )
        except Exception:
            continue
    return results


# -------------------------
# 3. 财经与时政 RSS（feedparser）
# -------------------------
def fetch_rss_news(per_feed_limit: int = 8) -> list[dict[str, Any]]:
    """使用 feedparser 拉取 CNBC / BBC / Google News RSS。"""
    import feedparser  # type: ignore

    items: list[dict[str, Any]] = []
    for feed_cfg in RSS_FEEDS:
        name = feed_cfg["name"]
        url = feed_cfg["url"]
        market = feed_cfg["market"]
        try:
            parsed = retry_call(lambda u=url: feedparser.parse(u), retries=2, label=f"RSS {name}")
            for entry in parsed.entries[:per_feed_limit]:
                title = strip_html(entry.get("title", ""))
                summary = strip_html(entry.get("summary") or entry.get("description") or title)
                if len(summary) > 180:
                    summary = summary[:177] + "..."
                raw_ts = entry.get("published_parsed") or entry.get("published") or entry.get("updated")
                if not title:
                    continue
                items.append(
                    {
                        "title": title,
                        "summary": summary,
                        "source": name,
                        "published_at_utc": to_utc_iso(raw_ts),
                        "market": market,
                        "sentiment": "",
                        "url": normalize_url(entry.get("link", "")),
                    }
                )
        except Exception:
            continue
    return items


# -------------------------
# 4. 去重、持久化（JSON & SQLite）
# -------------------------
def deduplicate_news(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for item in items:
        key = make_dedup_key(item.get("url", ""), item.get("title", ""))
        if key in seen:
            continue
        seen.add(key)
        item["id"] = f"n-{key[:10]}"
        item["dedup_key"] = key
        unique.append(item)
    unique.sort(key=lambda x: x.get("published_at_utc", ""), reverse=True)
    return unique


def save_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("已写入 JSON：%s（指数 %d 条，快讯 %d 条）", path, len(payload["indices"]), len(payload["news"]))


def save_sqlite(db_path: Path, indices: list[dict[str, Any]], news: list[dict[str, Any]], snapshot_utc: str) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS indices_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                market TEXT NOT NULL,
                price REAL NOT NULL,
                change REAL NOT NULL,
                change_pct REAL NOT NULL,
                snapshot_utc TEXT NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS news_items (
                dedup_key TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                summary TEXT NOT NULL,
                source TEXT NOT NULL,
                market TEXT NOT NULL,
                sentiment TEXT NOT NULL,
                published_at_utc TEXT NOT NULL,
                url TEXT
            )
            """
        )
        for idx in indices:
            cur.execute(
                """
                INSERT INTO indices_snapshots (symbol, name, market, price, change, change_pct, snapshot_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (idx["symbol"], idx["name"], idx["market"], idx["price"], idx["change"], idx["change_pct"], snapshot_utc),
            )
        for item in news:
            cur.execute(
                """
                INSERT OR IGNORE INTO news_items
                (dedup_key, title, summary, source, market, sentiment, published_at_utc, url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item["dedup_key"],
                    item["title"],
                    item["summary"],
                    item["source"],
                    item["market"],
                    item["sentiment"],
                    item["published_at_utc"],
                    item.get("url", ""),
                ),
            )
        conn.commit()
        logger.info("已更新 SQLite：%s", db_path)
    finally:
        conn.close()


def build_demo_payload() -> dict[str, Any]:
    """无外网环境演示数据（仅用于本地链路验证，不构成投资建议）。"""
    ts = now_utc_iso()
    indices = [
        {"id": "sh", "symbol": "000001.SH", "name": "上证指数", "market": "A股", "price": 3342.18, "change": 18.42, "change_pct": 0.55},
        {"id": "sz", "symbol": "399001.SZ", "name": "深证成指", "market": "A股", "price": 10685.40, "change": 92.15, "change_pct": 0.87},
        {"id": "hsi", "symbol": "HSI", "name": "恒生指数", "market": "港股", "price": 19842.60, "change": -112.35, "change_pct": -0.56},
        {"id": "spx", "symbol": "SPX", "name": "标普500", "market": "美股", "price": 5984.25, "change": 24.68, "change_pct": 0.41},
        {"id": "ixic", "symbol": "IXIC", "name": "纳斯达克", "market": "美股", "price": 19712.80, "change": 146.12, "change_pct": 0.75},
    ]
    raw_news = [
        {
            "title": "央行开展逆回购操作维护年末流动性合理充裕",
            "summary": "中国人民银行通过公开市场逆回购净投放短期流动性，平抑跨年资金面波动。市场预期短期资金利率维持平稳。",
            "source": "演示数据 · 财联社风格",
            "published_at_utc": ts,
            "market": "A股",
            "url": "https://example.com/demo/1?utm_source=test",
        },
        {
            "title": "恒生科技指数午后震荡回落，权重股承压",
            "summary": "受海外利率预期波动影响，港股互联网权重股出现获利了结。投资者关注企业后续回购与业绩指引。",
            "source": "演示数据 · 港股快讯",
            "published_at_utc": ts,
            "market": "港股",
            "url": "https://example.com/demo/2",
        },
        {
            "title": "US Tech Stocks Rally on Strong AI Infrastructure Demand",
            "summary": "Major semiconductor and cloud stocks led the Nasdaq higher during morning trading. Analysts note thinner year-end volume could amplify intraday swings.",
            "source": "演示数据 · CNBC RSS",
            "published_at_utc": ts,
            "market": "美股",
            "url": "https://example.com/demo/3",
        },
        {
            "title": "全球主要央行对明年降息节奏保持审慎表态",
            "summary": "多份货币政策纪要重申数据依赖原则，市场下调了对短期激进宽松的押注。",
            "source": "演示数据 · BBC Business",
            "published_at_utc": ts,
            "market": "宏观/时政",
            "url": "https://example.com/demo/4",
        },
        # 故意放入一条重复 URL（带跟踪参数）以验证去重逻辑
        {
            "title": "央行开展逆回购操作维护年末流动性合理充裕",
            "summary": "重复测试条目。",
            "source": "重复源测试",
            "published_at_utc": ts,
            "market": "A股",
            "url": "https://example.com/demo/1?utm_medium=rss",
        },
    ]
    news = deduplicate_news([enrich_with_llm(item) for item in raw_news])
    return {
        "meta": {
            "is_demo": True,
            "label": "示例演示数据",
            "generated_at_utc": ts,
        },
        "indices": indices,
        "news": news,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="三地市场行情与金融时政快讯自动抓取脚本（MVP）")
    parser.add_argument("--json-out", default="data/latest_data.json", help="输出 JSON 文件路径")
    parser.add_argument("--db-out", default="data/market_news.db", help="输出 SQLite 数据库路径")
    parser.add_argument("--demo", action="store_true", help="使用内置演示数据（离线验证）")
    args = parser.parse_args()

    snapshot_utc = now_utc_iso()
    if args.demo:
        payload = build_demo_payload()
    else:
        indices = fetch_cn_hk_indices() + fetch_us_indices()
        raw_news = fetch_cn_hk_news() + fetch_rss_news()
        news = deduplicate_news([enrich_with_llm(item) for item in raw_news])
        payload = {
            "meta": {
                "is_demo": False,
                "label": "自动抓取数据",
                "generated_at_utc": snapshot_utc,
            },
            "indices": indices,
            "news": news,
        }

    save_json(Path(args.json_out), payload)
    save_sqlite(Path(args.db_out), payload["indices"], payload["news"], payload["meta"]["generated_at_utc"])


if __name__ == "__main__":
    main()
