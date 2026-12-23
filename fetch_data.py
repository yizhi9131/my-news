#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
三地市场（A股 / 港股 / 美股）行情与金融时政快讯自动抓取脚本（MVP）

数据源（全部免费）：
- A股 / 港股指数与快讯：akshare（兼容 1.20.x 新旧接口名与常见列名差异）
- 美股主要指数：yfinance
- 铀与核电关联标的（可选，单源异常隔离）：yfinance（CCJ、URA、URNM、U-UN.TO、1164.HK）
- 时政与财经 RSS：feedparser（CNBC、BBC、Google News RSS 中英文订阅源，含「铀与核电」及「半导体材料」专属订阅）

特性：
- 统一 UTC ISO-8601 时间戳
- URL 标准化 + 标题哈希去重
- 指数退避重试与单源异常隔离
- 支持 JSON 与 SQLite 双格式输出（安全处理 NaN/None，自动兼容旧表结构）
- 预留可选的大模型（LLM）摘要与情绪打标接口函数
- 提供 --demo 参数用于在无外网环境验证输出结构
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import parse_qsl, quote, urlencode, urlparse, urlunparse

# 日志配置
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("market_news_fetcher")


def _google_news_rss(query: str, lang: str = "zh") -> str:
    """构造 Google News RSS 关键词订阅 URL。"""
    encoded = quote(query)
    if lang == "zh":
        return f"https://news.google.com/rss/search?q={encoded}&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"
    return f"https://news.google.com/rss/search?q={encoded}&hl=en-US&gl=US&ceid=US:en"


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
        "url": _google_news_rss("A股 OR 港股 OR 恒生指数", "zh"),
        "market": "A股",
    },
    {
        "name": "Google News 英文（Fed/US Stocks）",
        "url": _google_news_rss("Federal Reserve OR S&P 500 OR Nasdaq", "en"),
        "market": "美股",
    },
    {
        "name": "Google News 中文（铀与核电）",
        "url": _google_news_rss("天然铀 OR 核电审批 OR 中国铀业 OR 中广核矿业", "zh"),
        "market": "铀与核电",
    },
    {
        "name": "Google News 英文（Uranium & Nuclear）",
        "url": _google_news_rss('uranium OR Cameco OR Kazatomprom OR "Sprott Physical Uranium" OR "nuclear PPA"', "en"),
        "market": "铀与核电",
    },
    {
        "name": "Google News 中文（半导体材料）",
        "url": _google_news_rss(
            "光刻胶 OR ArF OR KrF OR 前驱体 OR 电子特气 OR 三氟化氮 OR 鼎龙股份 OR 彤程新材 OR 上海新阳 OR 中芯国际 OR 华虹 OR 大基金二期",
            "zh",
        ),
        "market": "半导体材料",
    },
    {
        "name": "Google News 英文（Semiconductor Materials）",
        "url": _google_news_rss('photoresist OR "semiconductor materials" OR "electronic specialty gas" OR NF3', "en"),
        "market": "半导体材料",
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

URANIUM_KEYWORDS = ("天然铀", "铀矿", "中国铀业", "中广核矿业", "核电", "核能", "uranium", "cameco", "kazatomprom")
SEMI_KEYWORDS = (
    "光刻胶", "arf", "krf", "前驱体", "电子特气", "三氟化氮", "nf3",
    "鼎龙股份", "彤程新材", "北京科华", "上海新阳", "中芯国际", "华虹", "大基金二期",
    "photoresist", "semiconductor materials", "electronic specialty gas",
)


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


def safe_float(value: Any) -> Optional[float]:
    """安全将值转换为浮点数；遇到 None、空串、'-'、NaN、Inf 时返回 None。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        cleaned = value.strip().replace(",", "").replace("%", "")
        if cleaned in ("", "-", "--", "nan", "NaN", "None", "null", "N/A"):
            return None
        value = cleaned
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(num) or math.isinf(num):
        return None
    return num


def pick_col(row: Any, candidates: list[str], default: Any = None) -> Any:
    """兼容 DataFrame 行或字典的常见列名差异。"""
    keys = list(row.index) if hasattr(row, "index") else list(row.keys())
    for cand in candidates:
        if cand in keys:
            val = row[cand]
            if val is not None and str(val).strip() not in ("", "nan", "NaN", "None"):
                return val
    return default


def find_col_name(df: Any, candidates: list[str]) -> Optional[str]:
    """在 DataFrame 列名中按优先级查找第一个存在的列。"""
    cols = set(str(c) for c in df.columns)
    for cand in candidates:
        if cand in cols:
            return cand
    return None


def call_ak_with_compat(
    ak_module: Any,
    names: tuple[str, ...],
    kwargs_candidates: Optional[list[dict[str, Any]]] = None,
) -> tuple[str, Any]:
    """优先调用新版 akshare 接口，若抛出参数/更名/版本异常则自动尝试备选接口名。"""
    kwargs_list = kwargs_candidates or [{}]
    last_err: Optional[Exception] = None
    for name in names:
        fn = getattr(ak_module, name, None)
        if not callable(fn):
            continue
        for kw in kwargs_list:
            try:
                return name, fn(**kw)
            except TypeError as exc:
                last_err = exc
                continue
            except Exception as exc:
                last_err = exc
                break
    raise last_err if last_err else AttributeError(f"未找到可用 akshare 接口: {names}")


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
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        pass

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


def classify_market(title: str, summary: str, default_market: str = "A股") -> str:
    """根据关键词自动将快讯归类到「铀与核电」或「半导体材料」，否则保留默认分类。"""
    combined = f"{title} {summary}".lower()
    if any(k in combined for k in URANIUM_KEYWORDS):
        return "铀与核电"
    if any(k in combined for k in SEMI_KEYWORDS):
        return "半导体材料"
    if default_market == "A股" and ("港股" in title or "恒生" in title):
        return "港股"
    return default_market


def classify_sentiment_fallback(text: str) -> str:
    """无 LLM Key 时的轻量规则情绪打标（仅作演示兜底）。"""
    pos_words = ("上涨", "利好", "净流入", "增长", "回暖", "突破", "创新高", "增持", "核准", "签约", "放量", "rally", "surge", "gain", "beat")
    neg_words = ("下跌", "利空", "净流出", "回落", "承压", "下调", "预警", "风险", "停产", "制裁", "限制", "减持", "价格战", "drop", "fall", "plunge", "miss")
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
    valid_markets = ("A股", "港股", "美股", "宏观/时政", "铀与核电", "半导体材料")
    prompt = (
        "请用简体中文对以下财经/时政新闻输出 JSON："
        '{"summary": "不超过2句的客观摘要", "sentiment": "偏利好|中性|偏利空", "market": "A股|港股|美股|宏观/时政|铀与核电|半导体材料"}\n'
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
        if content.get("market") in valid_markets:
            item["market"] = content["market"]
    except Exception as exc:
        logger.warning("[LLM] 调用失败，回退规则打标: %s", exc)
        item["sentiment"] = classify_sentiment_fallback(f"{item['title']} {item['summary']}")
    return item


# -------------------------
# 1. A股 / 港股（akshare）
# -------------------------
def _parse_index_row(row: Any, idx_id: str, symbol: str, name: str, market: str) -> Optional[dict[str, Any]]:
    """安全解析单行指数行情，兼容新旧列名并过滤空价格。"""
    price = safe_float(pick_col(row, ["最新价", "最新", "收盘", "现价", "price", "close"]))
    if price is None:
        return None
    change = safe_float(pick_col(row, ["涨跌额", "涨跌", "change"]))
    change_pct = safe_float(pick_col(row, ["涨跌幅", "涨幅", "change_pct", "pct_chg"]))
    return {
        "id": idx_id,
        "symbol": symbol,
        "name": name,
        "market": market,
        "price": round(price, 2),
        "change": round(change, 2) if change is not None else 0.0,
        "change_pct": round(change_pct, 2) if change_pct is not None else 0.0,
    }


def fetch_cn_hk_indices() -> list[dict[str, Any]]:
    """使用 akshare 拉取上证指数、深证成指、恒生指数（兼容 1.20.44+ 新接口名）。"""
    import akshare as ak  # type: ignore

    results: list[dict[str, Any]] = []

    def _fetch_a() -> None:
        # 新版 1.20.44+: index_zh_spot_em；旧版: stock_zh_index_spot_em
        used_name, df = call_ak_with_compat(ak, ("index_zh_spot_em", "stock_zh_index_spot_em"))
        if df is None or df.empty:
            raise ValueError(f"{used_name} 返回空数据")

        code_col = find_col_name(df, ["代码", "symbol", "code", "指数代码"])
        if not code_col:
            raise ValueError(f"{used_name} 缺少代码列，实际列名: {list(df.columns)}")

        targets = {
            "000001": ("000001.SH", "上证指数", "sh"),
            "399001": ("399001.SZ", "深证成指", "sz"),
        }
        code_series = df[code_col].astype(str).str.strip()
        for code, (symbol, name, idx_id) in targets.items():
            matched = df[(code_series == code) | (code_series.str.endswith(code))]
            if not matched.empty:
                parsed = _parse_index_row(matched.iloc[0], idx_id, symbol, name, "A股")
                if parsed:
                    results.append(parsed)
        logger.info("[akshare A股指数] 使用接口 %s，获取 %d 条有效记录", used_name, len([r for r in results if r["market"] == "A股"]))

    def _fetch_hk() -> None:
        # 新版 1.20.44+: index_hk_spot_em；旧版: stock_hk_index_spot_em
        used_name, df = call_ak_with_compat(ak, ("index_hk_spot_em", "stock_hk_index_spot_em"))
        if df is None or df.empty:
            raise ValueError(f"{used_name} 返回空数据")

        code_col = find_col_name(df, ["代码", "symbol", "code", "指数代码"])
        name_col = find_col_name(df, ["名称", "name", "指数名称"])
        if not code_col and not name_col:
            raise ValueError(f"{used_name} 缺少代码/名称列，实际列名: {list(df.columns)}")

        matched = df.iloc[0:0]
        if code_col:
            matched = df[df[code_col].astype(str).str.upper().str.strip() == "HSI"]
        if matched.empty and name_col:
            matched = df[df[name_col].astype(str).str.contains("恒生指数", na=False)]

        if not matched.empty:
            parsed = _parse_index_row(matched.iloc[0], "hsi", "HSI", "恒生指数", "港股")
            if parsed:
                results.append(parsed)
        logger.info("[akshare 港股指数] 使用接口 %s，获取 %d 条有效记录", used_name, len([r for r in results if r["market"] == "港股"]))

    for label, fn in (("akshare A股指数", _fetch_a), ("akshare 港股指数", _fetch_hk)):
        try:
            retry_call(fn, retries=2, label=label)
        except Exception:
            pass
    return results


def fetch_cn_hk_news(limit: int = 12) -> list[dict[str, Any]]:
    """使用 akshare 拉取全球财经快讯（兼容 1.20.41+ 新接口名 stock_news_global_em）。"""
    import akshare as ak  # type: ignore

    items: list[dict[str, Any]] = []

    def _fetch() -> tuple[str, Any]:
        # 新版 1.20.41+: stock_news_global_em；旧版兼容: stock_info_global_cls / stock_info_global_em
        return call_ak_with_compat(
            ak,
            ("stock_news_global_em", "stock_info_global_cls", "stock_info_global_em"),
            kwargs_candidates=[{}, {"symbol": "全部"}],
        )

    try:
        used_name, df = retry_call(_fetch, retries=2, label="akshare 全球快讯")
        if df is None or df.empty:
            return items

        for _, row in df.head(limit).iterrows():
            raw_title = pick_col(row, ["标题", "title", "新闻标题", "快讯标题"])
            raw_content = pick_col(row, ["摘要", "内容", "summary", "content", "新闻内容"])
            title = strip_html(str(raw_title or raw_content or ""))[:80].strip()
            summary = strip_html(str(raw_content or title)).strip()
            if not title:
                continue
            if len(summary) > 160:
                summary = summary[:157] + "..."

            pub_date = pick_col(row, ["发布日期", "日期", "date"], "")
            pub_time = pick_col(row, ["发布时间", "时间", "time", "datetime", "published_at"], "")
            raw_time = f"{pub_date} {pub_time}".strip() if (pub_date and str(pub_date) not in str(pub_time)) else str(pub_time or pub_date)
            url = str(pick_col(row, ["链接", "url", "link", "原文链接"], "") or "")
            market = classify_market(title, summary, default_market="A股")

            items.append(
                {
                    "title": title,
                    "summary": summary,
                    "source": f"akshare 财经快讯 ({used_name})",
                    "published_at_utc": to_utc_iso(raw_time, assume_tz_offset_hours=8),
                    "market": market,
                    "sentiment": "",
                    "url": normalize_url(url),
                }
            )
        logger.info("[akshare 全球快讯] 使用接口 %s，获取 %d 条快讯", used_name, len(items))
    except Exception:
        pass
    return items


# -------------------------
# 2. 美股指数与铀/核电跟踪标的（yfinance）
# -------------------------
def _fetch_yfinance_targets(targets: list[tuple[str, str, str, str, str]]) -> list[dict[str, Any]]:
    """通用 yfinance 行情拉取函数（单标的异常隔离 + NaN 安全过滤）。"""
    import yfinance as yf  # type: ignore

    results: list[dict[str, Any]] = []
    for idx_id, ticker, symbol, name, market in targets:
        def _fetch_one(tk: str = ticker) -> tuple[float, float, float]:
            hist = yf.Ticker(tk).history(period="5d")
            if hist is None or hist.empty:
                raise ValueError(f"{tk} 历史数据为空")
            closes = hist["Close"].dropna()
            if len(closes) < 2:
                raise ValueError(f"{tk} 有效收盘价不足")
            last_close = safe_float(closes.iloc[-1])
            prev_close = safe_float(closes.iloc[-2])
            if last_close is None or prev_close is None or prev_close == 0:
                raise ValueError(f"{tk} 收盘价无效")
            change = last_close - prev_close
            pct = (change / prev_close) * 100
            return last_close, change, pct

        try:
            price, change, pct = retry_call(_fetch_one, retries=2, label=f"yfinance {symbol}")
            results.append(
                {
                    "id": idx_id,
                    "symbol": symbol,
                    "name": name,
                    "market": market,
                    "price": round(price, 2),
                    "change": round(change, 2),
                    "change_pct": round(pct, 2),
                }
            )
        except Exception:
            continue
    return results


def fetch_us_indices() -> list[dict[str, Any]]:
    """拉取标普500与纳斯达克综合指数。"""
    return _fetch_yfinance_targets(
        [
            ("spx", "^GSPC", "SPX", "标普500", "美股"),
            ("ixic", "^IXIC", "IXIC", "纳斯达克", "美股"),
        ]
    )


def fetch_uranium_quotes() -> list[dict[str, Any]]:
    """可选拉取「铀与核电」核心跟踪标的（单源失败不影响整体）。"""
    return _fetch_yfinance_targets(
        [
            ("ccj", "CCJ", "CCJ", "Cameco", "铀与核电"),
            ("ura", "URA", "URA", "Global X 铀矿ETF", "铀与核电"),
            ("urnm", "URNM", "URNM", "Sprott 铀矿ETF", "铀与核电"),
            ("uunto", "U-UN.TO", "U-UN.TO", "SPUT 实物铀信托", "铀与核电"),
            ("hk1164", "1164.HK", "1164.HK", "中广核矿业", "铀与核电"),
        ]
    )


# -------------------------
# 3. 财经与时政 RSS（feedparser）
# -------------------------
def fetch_rss_news(per_feed_limit: int = 8) -> list[dict[str, Any]]:
    """使用 feedparser 拉取 CNBC / BBC / Google News RSS（含「铀与核电」和「半导体材料」）。"""
    import feedparser  # type: ignore

    items: list[dict[str, Any]] = []
    for feed_cfg in RSS_FEEDS:
        name = feed_cfg["name"]
        url = feed_cfg["url"]
        default_market = feed_cfg["market"]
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
                market = classify_market(title, summary, default_market=default_market)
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
    logger.info("已写入 JSON：%s（行情 %d 条，快讯 %d 条）", path, len(payload["indices"]), len(payload["news"]))


def _ensure_indices_table(cur: sqlite3.Cursor) -> None:
    """确保 indices_snapshots 表允许 price/change/change_pct 为空；若检测到旧表有 NOT NULL 约束则自动迁移重建。"""
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS indices_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL,
            name TEXT NOT NULL,
            market TEXT NOT NULL,
            price REAL,
            change REAL,
            change_pct REAL,
            snapshot_utc TEXT NOT NULL
        )
        """
    )
    cols = cur.execute("PRAGMA table_info(indices_snapshots)").fetchall()
    needs_migration = any(col[1] in ("price", "change", "change_pct") and col[3] == 1 for col in cols)
    if needs_migration:
        logger.warning("检测到旧版 indices_snapshots 表含 NOT NULL 约束，正在自动迁移为可空字段...")
        cur.execute(
            """
            CREATE TABLE indices_snapshots_new (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                market TEXT NOT NULL,
                price REAL,
                change REAL,
                change_pct REAL,
                snapshot_utc TEXT NOT NULL
            )
            """
        )
        cur.execute(
            """
            INSERT INTO indices_snapshots_new (symbol, name, market, price, change, change_pct, snapshot_utc)
            SELECT symbol, name, market, price, change, change_pct, snapshot_utc FROM indices_snapshots
            """
        )
        cur.execute("DROP TABLE indices_snapshots")
        cur.execute("ALTER TABLE indices_snapshots_new RENAME TO indices_snapshots")


def save_sqlite(db_path: Path, indices: list[dict[str, Any]], news: list[dict[str, Any]], snapshot_utc: str) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        _ensure_indices_table(cur)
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

        saved_indices = 0
        skipped_indices = 0
        for idx in indices:
            price = safe_float(idx.get("price"))
            change = safe_float(idx.get("change"))
            change_pct = safe_float(idx.get("change_pct"))
            if price is None:
                skipped_indices += 1
                logger.warning("跳过空价格指数快照：%s (%s)", idx.get("name"), idx.get("symbol"))
                continue
            cur.execute(
                """
                INSERT INTO indices_snapshots (symbol, name, market, price, change, change_pct, snapshot_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(idx.get("symbol") or ""),
                    str(idx.get("name") or ""),
                    str(idx.get("market") or ""),
                    price,
                    change,
                    change_pct,
                    snapshot_utc,
                ),
            )
            saved_indices += 1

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
        logger.info(
            "已更新 SQLite：%s（写入行情 %d 条，跳过空价格 %d 条，处理快讯 %d 条）",
            db_path,
            saved_indices,
            skipped_indices,
            len(news),
        )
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
        # 铀与核电演示标的
        {"id": "ccj", "symbol": "CCJ", "name": "Cameco", "market": "铀与核电", "price": 54.82, "change": 1.35, "change_pct": 2.52},
        {"id": "ura", "symbol": "URA", "name": "Global X 铀矿ETF", "market": "铀与核电", "price": 29.40, "change": 0.48, "change_pct": 1.66},
        {"id": "urnm", "symbol": "URNM", "name": "Sprott 铀矿ETF", "market": "铀与核电", "price": 46.15, "change": 0.72, "change_pct": 1.59},
        {"id": "uunto", "symbol": "U-UN.TO", "name": "SPUT 实物铀信托", "market": "铀与核电", "price": 25.12, "change": -0.18, "change_pct": -0.71},
        {"id": "hk1164", "symbol": "1164.HK", "name": "中广核矿业", "market": "铀与核电", "price": 1.92, "change": 0.04, "change_pct": 2.13},
        # 故意放入一条空价格/NaN 测试记录，验证安全清洗与 SQLite 不报错
        {"id": "bad", "symbol": "TEST.NULL", "name": "空值测试指数", "market": "美股", "price": None, "change": float("nan"), "change_pct": None},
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
        {
            "title": "演示数据：国内核电新机组核准预期升温，关注天然铀长协价中枢",
            "summary": "机构跟踪显示全球核电建设与 AI 数据中心锁电协议推进顺利，长协需求保持稳健。",
            "source": "演示数据 · Google News 中文（铀与核电）",
            "published_at_utc": ts,
            "market": classify_market("国内核电新机组核准预期升温，关注天然铀长协价中枢", ""),
            "url": "https://example.com/demo/uranium-1",
        },
        {
            "title": "演示数据：Cameco and Kazatomprom supply guidance watched closely",
            "summary": "Market participants monitor sulfuric acid bottlenecks and SPUT premium/discount levels for spot uranium catalysts.",
            "source": "演示数据 · Google News 英文（Uranium & Nuclear）",
            "published_at_utc": ts,
            "market": classify_market("Cameco and Kazatomprom supply guidance watched closely", ""),
            "url": "https://example.com/demo/uranium-2",
        },
        {
            "title": "演示数据：国产 ArF/KrF 光刻胶验证放量及电子特气 NF3 报价跟踪",
            "summary": "关注中芯国际、华虹稼动率回升对前驱体和三氟化氮出货的拉动，警惕扩产引发价格战。",
            "source": "演示数据 · Google News 中文（半导体材料）",
            "published_at_utc": ts,
            "market": classify_market("国产 ArF/KrF 光刻胶验证放量及电子特气 NF3 报价跟踪", ""),
            "url": "https://example.com/demo/semi-1",
        },
        {
            "title": "演示数据：Global photoresist and electronic specialty gas supply updates",
            "summary": "Semiconductor materials makers monitor export controls and wafer fab utilization trends.",
            "source": "演示数据 · Google News 英文（Semiconductor Materials）",
            "published_at_utc": ts,
            "market": classify_market("Global photoresist and electronic specialty gas supply updates", ""),
            "url": "https://example.com/demo/semi-2",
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
    clean_indices = [idx for idx in indices if safe_float(idx.get("price")) is not None]
    return {
        "meta": {
            "is_demo": True,
            "label": "示例演示数据",
            "generated_at_utc": ts,
        },
        "indices": clean_indices,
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
        raw_indices = fetch_cn_hk_indices() + fetch_us_indices() + fetch_uranium_quotes()
        indices = [idx for idx in raw_indices if safe_float(idx.get("price")) is not None]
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
