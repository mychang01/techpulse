#!/usr/bin/env python3
"""
TechPulse Pipeline — AI × 財經 × 科技 垂直媒體
用法:
  python3 pipeline.py run              # 全自動
  python3 pipeline.py fetch            # Step 1: 抓取 RSS 源
  python3 pipeline.py score [N]        # Step 2: 選題評分過濾（保留前 N 篇，預設全部>=閾值）
  python3 pipeline.py filter           # Step 3: 垃圾過濾
  python3 pipeline.py refine           # Step 4: AI 精修
  python3 pipeline.py pexels           # Step 5: Pexels 配圖
  python3 pipeline.py publish [N]      # Step 6: 發布到 Ghost
  python3 pipeline.py obsidian [N]     # Step 7: 同步 Obsidian
  python3 pipeline.py seo-patch        # 補打已發布文章 meta/schema
  python3 pipeline.py republish-lexical # 重建段落結構

安裝依賴:
  pip3 install openai requests feedparser beautifulsoup4
"""

import os, re, sys, json, time, shutil
from hashlib import md5
from pathlib import Path
from datetime import datetime
from openai import OpenAI

# ── 設定 ────────────────────────────────────────────────────────────────────

SITE_NAME     = "TechPulse"

QWEN_API_KEY  = "sk-3954605c71684a73b0687447882167e7"
QWEN_ENDPOINT = "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"
QWEN_MODEL    = "qwen3.5-flash"

OBSIDIAN_DIR  = Path("/Users/claw/obs/inbox/TechPulse")

GHOST_URL     = "http://localhost:2368"   # TODO: 新 Ghost 站時改這裡
GHOST_KEY     = "69abbca3186f2b00015d28e8:cd8cd8aeabf2f23d34d7066dc07c89cfdb4470dc227d0cf136046a862698988c"

BASE_DIR      = Path("/Users/claw/Downloads/techpulse")
SPLIT_DIR     = BASE_DIR / "split"
READY_DIR     = BASE_DIR / "ghost-ready"
STATE_FILE    = BASE_DIR / "pipeline_state.json"
IMAGE_DIR     = BASE_DIR / "images"

QWEN_IMAGE_MODEL  = "qwen-image-plus"
QWEN_IMAGE_URL    = "https://dashscope-intl.aliyuncs.com/api/v1/services/aigc/text2image/image-synthesis"
QWEN_TASK_URL     = "https://dashscope-intl.aliyuncs.com/api/v1/tasks/{task_id}"
QWEN_IMAGE_SIZE   = "1280*720"

PEXELS_API_KEY = "MIjFcHKrCJTB47hDd23zCT9GLheuhxGTeThFGnfDQ8Z8OVoN6Ce4kXzp"
PEXELS_URL     = "https://api.pexels.com/v1/search"

MIN_WORDS      = 200   # 正文最低字數
SCORE_THRESHOLD = 4    # 低於此分數的文章被 stage_score 過濾掉

# ── RSS 來源設定 ─────────────────────────────────────────────────────────────
# weight: 1-3，影響選題評分（高品質來源加分）

RSS_FEEDS = [
    # Google News 主題聚合（聚合多媒體，量大質高）
    {"url": "https://news.google.com/rss/search?q=artificial+intelligence+OR+AI+chip&hl=en-US&gl=US&ceid=US:en", "name": "Google News: AI",            "weight": 3},
    {"url": "https://news.google.com/rss/search?q=semiconductor+TSMC+NVIDIA+chip&hl=en-US&gl=US&ceid=US:en",     "name": "Google News: Semiconductor",  "weight": 3},
    {"url": "https://news.google.com/rss/search?q=AI+startup+funding+IPO+valuation&hl=en-US&gl=US&ceid=US:en",   "name": "Google News: Startup",        "weight": 3},
    # AI / 科技核心
    {"url": "https://venturebeat.com/feed/",                       "name": "VentureBeat AI",         "weight": 3},
    {"url": "https://techcrunch.com/feed/",                        "name": "TechCrunch",              "weight": 3},
    {"url": "https://www.theverge.com/rss/index.xml",             "name": "The Verge",               "weight": 2},
    {"url": "https://feeds.arstechnica.com/arstechnica/index",    "name": "Ars Technica",            "weight": 2},
    {"url": "https://www.technologyreview.com/feed/",             "name": "MIT Technology Review",   "weight": 3},
    {"url": "https://hnrss.org/frontpage?count=30",               "name": "Hacker News",             "weight": 3},
    # 半導體 / 硬體
    {"url": "https://semiengineering.com/feed/",                  "name": "Semiconductor Engineering","weight": 3},
    {"url": "https://spectrum.ieee.org/feeds/feed.rss",           "name": "IEEE Spectrum",           "weight": 3},
    {"url": "https://www.eetimes.com/feed/",                      "name": "EE Times",                "weight": 2},
    # 財經 / 投資
    {"url": "https://www.cnbc.com/id/19854910/device/rss/rss.html","name": "CNBC Technology",        "weight": 2},
    {"url": "https://news.google.com/rss/search?q=tech+stock+earnings+nasdaq&hl=en-US&gl=US&ceid=US:en", "name": "Google News: Stock",  "weight": 2},
    {"url": "https://fortune.com/feed/fortune-feeds/?id=3230629", "name": "Fortune Tech",            "weight": 2},
    # 亞洲科技
    {"url": "https://technode.com/feed/",                         "name": "TechNode",                "weight": 2},
    {"url": "https://www.digitimes.com/rss/daily_rss20.asp",     "name": "DigiTimes",               "weight": 3},
    # Wired
    {"url": "https://www.wired.com/feed/rss",                    "name": "Wired",                   "weight": 2},
]

# ── 選題評分關鍵詞 ──────────────────────────────────────────────────────────
# (keyword, score) — 出現即加分，不重複計算同組

SCORE_KEYWORDS = [
    # AI 核心
    ("artificial intelligence", 3), ("machine learning", 2), ("large language model", 3),
    ("ChatGPT", 3), ("GPT", 2), ("OpenAI", 3), ("Anthropic", 3), ("Google DeepMind", 3),
    ("Gemini", 2), ("Claude", 2), ("LLM", 3), ("generative AI", 3),
    # 晶片 / 半導體
    ("NVIDIA", 3), ("GPU", 2), ("semiconductor", 3), ("TSMC", 3), ("chip", 2),
    ("Intel", 2), ("AMD", 2), ("Arm", 2), ("HBM", 3), ("advanced packaging", 2),
    ("data center", 2), ("AI accelerator", 3),
    # 投資 / 財經
    ("IPO", 3), ("funding", 2), ("valuation", 2), ("venture capital", 2), ("acquisition", 2),
    ("earnings", 2), ("revenue", 2), ("billion", 1), ("market cap", 2),
    ("Series A", 2), ("Series B", 2), ("unicorn", 2),
    # 新創 / 產業
    ("startup", 2), ("merger", 2), ("partnership", 1), ("layoffs", 2), ("restructuring", 2),
    # 政策 / 監管
    ("regulation", 2), ("antitrust", 2), ("AI Act", 3), ("export control", 3),
    ("tariff", 2), ("ban", 1), ("sanctions", 2),
    # 台灣 / 亞洲
    ("Taiwan", 3), ("ASML", 3), ("supply chain", 2), ("foundry", 2),
]

# ── 垃圾偵測 ────────────────────────────────────────────────────────────────

JUNK_TITLE_PATTERNS = [
    r"^\d+[\.\%]?$",
    r"^by\s+",
    r"^(Subscribe|Newsletter|Podcast|Sponsored)\b",
    r"^(ADVERTISEMENT|AD)\s*$",
    r"^\$[\d,\.\s\\]+[BMbmkK%\\]?\s*$",
]
JUNK_TITLE_ZH_PATTERNS = [
    r"無效輸入", r"填字遊戲", r"雜亂數據", r"無法解析", r"非新聞文章",
]
JUNK_SUMMARY_PATTERNS = [
    r"詳細內容請閱讀正文", r"（待生成）",
]

# ── 狀態管理 ─────────────────────────────────────────────────────────────────

def load_state():
    if STATE_FILE.exists():
        s = json.loads(STATE_FILE.read_text())
        for k in ("fetched", "refined", "published", "illustrated", "pexels", "junk", "obsidian"):
            s.setdefault(k, [])
        return s
    return {"fetched": [], "refined": [], "published": [], "illustrated": [], "pexels": [], "junk": [], "obsidian": []}

def save_state(state):
    STATE_FILE.write_text(json.dumps(state, indent=2, ensure_ascii=False))

# ── 共用工具 ─────────────────────────────────────────────────────────────────

def _slugify(text):
    text = text.lower()
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"[\s_]+", "-", text)
    return text.strip("-")[:80]

def _fix_zh_names(text):
    fixes = [
        (r"特朗普|川普", "川普"), (r"拜登", "拜登"), (r"歐巴馬|奥巴馬", "歐巴馬"),
        (r"馬斯克", "馬斯克"), (r"黃仁勳", "黃仁勳"), (r"賈伯斯|乔布斯", "賈伯斯"),
    ]
    for pattern, replacement in fixes:
        text = re.sub(pattern, replacement, text)
    return text

def _strip_images(text):
    text = re.sub(r"!\[[^\]]*\]\([^\)]*\)", "", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()

def _patch_frontmatter_field(md_path, key, value):
    content = md_path.read_text(encoding="utf-8")
    m = re.match(r"^(---\n)(.*?\n)(---\n)(.*)", content, re.DOTALL)
    if not m:
        return
    header, fm_text, sep, body = m.group(1), m.group(2), m.group(3), m.group(4)
    fm_text = re.sub(rf"^{re.escape(key)}:.*\n", "", fm_text, flags=re.M)
    fm_text = fm_text.rstrip("\n") + f"\n{key}: {value}\n"
    md_path.write_text(header + fm_text + sep + body, encoding="utf-8")

def _is_junk_article(fm):
    for p in JUNK_TITLE_PATTERNS:
        if re.match(p, fm.get("title", ""), re.I):
            return True
    for p in JUNK_TITLE_ZH_PATTERNS:
        if re.search(p, fm.get("title_zh", "")):
            return True
    return False

# ── Stage 1: RSS FETCH ───────────────────────────────────────────────────────

def _fetch_article_text(url, timeout=12):
    """HTTP 抓取文章全文（公開頁面）。若回傳內容不足，傳回空字串。"""
    try:
        import requests
        from bs4 import BeautifulSoup
        headers = {"User-Agent": "Mozilla/5.0 (compatible; TechPulse/1.0)"}
        resp = requests.get(url, headers=headers, timeout=timeout)
        if resp.status_code != 200:
            return ""
        soup = BeautifulSoup(resp.text, "html.parser")
        for tag in soup(["script", "style", "nav", "footer", "header", "aside", "form", "noscript"]):
            tag.decompose()
        article = (
            soup.find("article") or
            soup.find(class_=re.compile(r"article[-_]?body|post[-_]?content|story[-_]?body|entry[-_]?content", re.I)) or
            soup.find("main") or
            soup.body
        )
        if not article:
            return ""
        text = article.get_text(separator="\n", strip=True)
        text = re.sub(r"\n{3,}", "\n\n", text)
        return text.strip()
    except Exception:
        return ""

def stage_rss_fetch():
    print(f"\n📡 Stage 1: RSS Fetch — 抓取 {len(RSS_FEEDS)} 個來源")
    try:
        import feedparser
    except ImportError:
        print("  ❌ 需要 feedparser：pip3 install feedparser")
        return

    SPLIT_DIR.mkdir(parents=True, exist_ok=True)
    state = load_state()
    fetched_set = set(state.get("fetched", []))
    today = datetime.now().strftime("%Y-%m-%d")
    new_count = 0

    for feed_cfg in RSS_FEEDS:
        feed_url  = feed_cfg["url"]
        src_name  = feed_cfg["name"]
        try:
            feed = feedparser.parse(feed_url)
        except Exception as e:
            print(f"  ⚠️  {src_name} 抓取失敗：{e}")
            continue

        items = feed.entries[:30]  # 每個源最多取 30 篇
        print(f"  📰 {src_name}：{len(items)} 篇")

        for entry in items:
            guid = entry.get("id") or entry.get("link") or entry.get("title", "")
            guid_hash = md5(guid.encode()).hexdigest()[:12]
            if guid_hash in fetched_set:
                continue

            title = entry.get("title", "").strip()
            link  = entry.get("link", "").strip()
            if not title:
                fetched_set.add(guid_hash)
                continue

            # 取文章內容
            content_html = ""
            if hasattr(entry, "content") and entry.content:
                content_html = entry.content[0].get("value", "")
            elif hasattr(entry, "summary"):
                content_html = entry.summary or ""

            try:
                from bs4 import BeautifulSoup
                content_text = BeautifulSoup(content_html, "html.parser").get_text(separator="\n", strip=True)
            except Exception:
                content_text = re.sub(r"<[^>]+>", " ", content_html).strip()

            # 若 RSS 只有摘要（< 200 words），嘗試抓全文
            if len(content_text.split()) < MIN_WORDS and link:
                content_text = _fetch_article_text(link) or content_text

            if len(content_text.split()) < MIN_WORDS:
                fetched_set.add(guid_hash)
                state["fetched"] = list(fetched_set)
                continue

            # 解析發布日期
            pub_date = today
            if hasattr(entry, "published_parsed") and entry.published_parsed:
                try:
                    pub_date = time.strftime("%Y-%m-%d", entry.published_parsed)
                except Exception:
                    pass

            # 寫入 split MD
            slug = _slugify(title)
            filename = f"{pub_date}__Tech__{slug[:70]}--{guid_hash}.md"
            out_path = SPLIT_DIR / filename

            if not out_path.exists():
                frontmatter = (
                    f'---\n'
                    f'title: "{title.replace(chr(34), chr(39))}"\n'
                    f'source: {src_name}\n'
                    f'link: {link}\n'
                    f'date: {pub_date}\n'
                    f'section: Tech\n'
                    f'tags: []\n'
                    f'summary_zh: ""\n'
                    f'commentary_zh: ""\n'
                    f'title_zh: ""\n'
                    f'---\n\n'
                    f'{content_text}\n'
                )
                out_path.write_text(frontmatter, encoding="utf-8")
                new_count += 1

            fetched_set.add(guid_hash)
            state["fetched"] = list(fetched_set)

    save_state(state)
    print(f"\n  ✅ 新增 {new_count} 篇到 {SPLIT_DIR}")

# ── Stage 2: SCORE（選題評分）────────────────────────────────────────────────

FEED_WEIGHT_MAP = {cfg["name"]: cfg["weight"] for cfg in RSS_FEEDS}

def stage_score(top_n=0):
    """評分並保留高相關度文章。top_n=0 代表只用分數閾值，不限數量。"""
    print(f"\n🎯 Stage 2: Score — 選題評分（閾值 {SCORE_THRESHOLD}，top_n={top_n or '不限'}）")
    files = list(SPLIT_DIR.glob("*.md"))
    if not files:
        print("  ℹ️  split/ 沒有文章")
        return

    scored = []
    for f in files:
        content = f.read_text(encoding="utf-8")
        content_lower = content.lower()
        score = 0

        # 關鍵詞評分
        matched = set()
        for kw, pts in SCORE_KEYWORDS:
            key = kw.lower()
            if key not in matched and key in content_lower:
                score += pts
                matched.add(key)

        # 來源加權
        src_m = re.search(r"^source:\s*(.+)$", content, re.M)
        if src_m:
            score += FEED_WEIGHT_MAP.get(src_m.group(1).strip(), 1)

        scored.append((f, score))

    scored.sort(key=lambda x: -x[1])

    if top_n:
        keep = set(f for f, s in scored[:top_n])
    else:
        keep = set(f for f, s in scored if s >= SCORE_THRESHOLD)

    kept = dropped = 0
    for f, s in scored:
        if f in keep:
            kept += 1
        else:
            f.unlink()
            dropped += 1

    print(f"  ✅ 保留 {kept} 篇，過濾 {dropped} 篇（低相關度）")
    if scored:
        print(f"  最高分：{scored[0][1]}分 — {scored[0][0].name[:60]}")

# ── Stage 3: FILTER（垃圾過濾）──────────────────────────────────────────────

def stage_filter():
    print("\n🔍 Stage 3: Filter — 垃圾過濾")
    files = list(SPLIT_DIR.glob("*.md"))
    kept = dropped = 0
    for f in files:
        content = f.read_text(encoding="utf-8")
        reason = _filter_reason(content, f.name)
        if reason:
            f.unlink()
            print(f"  🗑  {f.name[:60]} — {reason}")
            dropped += 1
        else:
            kept += 1
    print(f"  ✅ 保留 {kept} 篇，丟棄 {dropped} 篇")

def _filter_reason(content, filename):
    title_m = re.search(r'^title:\s*"(.+)"', content, re.M)
    if not title_m:
        return "無標題"
    title = title_m.group(1).strip()
    for p in JUNK_TITLE_PATTERNS:
        if re.match(p, title, re.I):
            return f"垃圾標題：{title}"
    for p in JUNK_SUMMARY_PATTERNS:
        if re.search(p, content):
            return "佔位符摘要"
    body = content.split("---")[-1] if "---" in content else content
    if len(body.split()) < MIN_WORDS:
        return f"字數不足（{len(body.split())} words）"
    return None

# ── Stage 4: REFINE（AI 精修）───────────────────────────────────────────────

REFINE_PROMPT = """你是科技財經媒體編輯。根據以下英文文章，輸出 JSON（不要 markdown code block）：

{{
  "title_zh": "繁體中文標題（15-25字，精準傳達核心議題）",
  "section": "AI|Stock|Semiconductor|Startup|Policy|Tech|Opinion",
  "tags": ["tag1", "tag2", "tag3"],
  "summary_zh": "100-200字繁體中文摘要，說明核心事件與關鍵數據",
  "commentary_zh": "200-350字繁體中文分析，從投資人與產業觀察者角度解析此新聞對市場競爭、商業格局或科技生態的影響與意義",
  "meta_description": "120-155字的繁體中文摘要，自然包含核心關鍵詞（如公司名、技術名稱），適合搜尋引擎顯示，不要以標題開頭"
}}

文章：
{content}"""

TRANSLATE_PROMPT = """將以下英文科技財經文章翻譯成繁體中文全文。規則：
1. 專有名詞首次出現：中文（English）格式，例：輝達（NVIDIA）、台積電（TSMC）
2. 後續只用中文
3. 保持專業財經語體，流暢自然
4. 只輸出翻譯正文，不要標題、不要說明、不要 markdown

文章：
{content}"""

REWRITE_PROMPT = """你是資深科技財經編輯。根據以下英文原文，以自己的筆法撰寫一篇繁體中文報導。

要求：
1. 保留所有關鍵事實、數據、人名、公司名，但重新組織段落結構
2. 不得逐句翻譯，須以編輯視角重新敘述
3. 專有名詞首次出現中英並列：輝達（NVIDIA）、台積電（TSMC）
4. 適度補充對投資人或產業觀察者有幫助的背景說明
5. 篇幅與原文相當，自然呈現
6. 只輸出報導正文，不要標題、不要說明
7. 格式規則（重要）：
   - 全文分成 3-5 個段落，段落之間用一個空行分隔
   - 第一段為導言（5W：誰、何事、何時、何地、為何）
   - 若有明顯的兩個以上子議題，可加 ## 副標題（Markdown 格式）
   - 不要用數字列表或 bullet points
   - 不要在結尾加「結語」或「總結」一詞

英文原文：
{content}"""

def _call_qwen(client, prompt, timeout=90):
    resp = client.chat.completions.create(
        model=QWEN_MODEL,
        messages=[{"role": "user", "content": prompt}],
        extra_body={"enable_thinking": False},
        timeout=timeout,
    )
    return resp.choices[0].message.content.strip()

def _build_refined_md(fm_orig, body_en, meta_json, full_zh, rewrite_zh):
    """組合最終 ghost-ready MD 文件"""
    try:
        meta = json.loads(meta_json)
    except Exception:
        m = re.search(r"\{.*\}", meta_json, re.DOTALL)
        meta = json.loads(m.group(0)) if m else {}

    title_zh = meta.get("title_zh", fm_orig.get("title", "")).strip()
    section  = meta.get("section", fm_orig.get("section", "Tech")).strip()
    tags     = meta.get("tags", [])
    summary  = _fix_zh_names(meta.get("summary_zh", "").strip())
    commentary = _fix_zh_names(meta.get("commentary_zh", "").strip())
    meta_desc  = _fix_zh_names(meta.get("meta_description", "").strip())
    full_zh  = _fix_zh_names(full_zh.strip())
    rewrite_zh = _fix_zh_names(rewrite_zh.strip())
    link = fm_orig.get("link", "")

    tags_str = json.dumps(tags, ensure_ascii=False)
    fm_lines = [
        f'title: "{fm_orig.get("title","").replace(chr(34),chr(39))}"',
        f'title_zh: "{title_zh}"',
        f'source: {fm_orig.get("source","Unknown")}',
        f'link: {link}',
        f'date: {fm_orig.get("date","")}',
        f'section: {section}',
        f'tags: {tags_str}',
        f'summary_zh: "{summary}"',
        f'commentary_zh: "{commentary}"',
    ]
    if meta_desc:
        fm_lines.append(f'meta_description: "{meta_desc}"')

    body_parts = [
        "## 英文原文\n\n" + body_en.strip(),
    ]
    if rewrite_zh:
        body_parts.append("## 綜合報導\n\n" + rewrite_zh)
    if full_zh:
        body_parts.append("## 中文全文\n\n" + full_zh)

    return "---\n" + "\n".join(fm_lines) + "\n---\n\n" + "\n\n---\n\n".join(body_parts) + "\n"

def stage_refine():
    print("\n🤖 Stage 4: Refine — AI 精修")
    READY_DIR.mkdir(parents=True, exist_ok=True)
    state = load_state()
    client = OpenAI(api_key=QWEN_API_KEY, base_url=QWEN_ENDPOINT)
    files = [f for f in SPLIT_DIR.glob("*.md") if f.name not in state["refined"]]

    if not files:
        print("  ℹ️  沒有新文章需要精修")
        return

    print(f"  共 {len(files)} 篇待精修...")
    success = 0
    for i, f in enumerate(files):
        content = f.read_text(encoding="utf-8")
        # 解析 frontmatter
        fm = {}
        m = re.match(r"^---\n(.*?)\n---\n(.*)", content, re.DOTALL)
        if m:
            for line in m.group(1).splitlines():
                kv = re.match(r"^(\w+):\s*\"?(.*?)\"?\s*$", line)
                if kv:
                    fm[kv.group(1)] = kv.group(2)
            body_en = m.group(2).strip()
        else:
            body_en = content

        title = fm.get("title", f.stem)
        print(f"\n  [{i+1}/{len(files)}] {title[:70]}")

        body_4k = body_en[:4000]
        body_8k = body_en[:8000]

        try:
            meta_raw = _call_qwen(client, REFINE_PROMPT.format(content=body_4k))
            print(f"    ✅ meta")
        except Exception as e:
            print(f"    ❌ meta 失敗：{e}")
            continue

        try:
            full_zh = _call_qwen(client, TRANSLATE_PROMPT.format(content=body_8k))
            print(f"    ✅ 中文全譯")
        except Exception as e:
            print(f"    ❌ 全譯失敗：{e}")
            full_zh = ""

        try:
            rewrite_zh = _call_qwen(client, REWRITE_PROMPT.format(content=body_8k))
            print(f"    ✅ 中文改寫")
        except Exception as e:
            print(f"    ❌ 改寫失敗：{e}")
            rewrite_zh = ""

        md_out = _build_refined_md(fm, body_en, meta_raw, full_zh, rewrite_zh)
        out_path = READY_DIR / f.name
        out_path.write_text(md_out, encoding="utf-8")

        state["refined"].append(f.name)
        save_state(state)
        success += 1

    print(f"\n  完成：{success}/{len(files)} 篇精修成功")

# ── Stage 5: OBSIDIAN ────────────────────────────────────────────────────────

def stage_obsidian(limit=0):
    print("\n📚 Stage 5: Obsidian — 同步到知識庫")
    OBSIDIAN_DIR.mkdir(parents=True, exist_ok=True)
    state = load_state()
    files = [f for f in sorted(READY_DIR.glob("*.md"))
             if f.name not in state["obsidian"]]
    if limit:
        files = files[:limit]
    if not files:
        print("  ℹ️  沒有新文章需要同步")
        return
    for f in files:
        shutil.copy2(f, OBSIDIAN_DIR / f.name)
        state["obsidian"].append(f.name)
    save_state(state)
    print(f"  ✅ 同步 {len(files)} 篇到 {OBSIDIAN_DIR}")

# ── Stage 6: ILLUSTRATE（AI 插圖）───────────────────────────────────────────

IMAGE_STYLES = {
    "AI":            "futuristic AI neural network visualization, blue neon on dark background",
    "Stock":         "minimalist financial chart illustration, clean infographic style",
    "Semiconductor": "silicon wafer microchip macro photography style, technical precision",
    "Startup":       "vibrant startup ecosystem illustration, flat design colorful",
    "Policy":        "bold editorial illustration, government and technology, high contrast",
    "Tech":          "cyberpunk tech line art, neon accents on dark background",
    "Opinion":       "bold editorial cartoon, high contrast graphic style",
}
IMAGE_STYLE_DEFAULT = "clean editorial tech illustration, professional news media quality"

ILLUSTRATE_KEYWORDS_HIGH = ["NVIDIA", "TSMC", "AI", "半導體", "晶片", "IPO", "裁員", "監管"]
ILLUSTRATE_KEYWORDS_MED  = ["投資", "融資", "收購", "合併", "GPU", "數據中心", "雲端"]

def _image_score(fm):
    score = {"AI": 3, "Semiconductor": 3, "Stock": 2, "Startup": 2, "Policy": 2}.get(fm.get("section",""), 1)
    text = fm.get("title_zh","") + fm.get("summary_zh","")
    for kw in ILLUSTRATE_KEYWORDS_HIGH:
        if kw in text:
            score += 2; break
    for kw in ILLUSTRATE_KEYWORDS_MED:
        if kw in text:
            score += 1; break
    return score

def _build_image_prompt(fm):
    style = IMAGE_STYLES.get(fm.get("section",""), IMAGE_STYLE_DEFAULT)
    subject = fm.get("title", fm.get("title_zh",""))[:100]
    return (f"{style}, depicting: {subject}. "
            "Professional news media quality. No text, no watermarks. Aspect ratio 16:9.")

def _generate_image_dashscope(prompt):
    import requests as _req
    headers = {"Authorization": f"Bearer {QWEN_API_KEY}", "Content-Type": "application/json", "X-DashScope-Async": "enable"}
    body = {"model": QWEN_IMAGE_MODEL, "input": {"prompt": prompt}, "parameters": {"size": QWEN_IMAGE_SIZE, "n": 1}}
    r = _req.post(QWEN_IMAGE_URL, headers=headers, json=body, timeout=30)
    r.raise_for_status()
    task_id = r.json()["output"]["task_id"]
    poll_headers = {"Authorization": f"Bearer {QWEN_API_KEY}"}
    for _ in range(20):
        time.sleep(3)
        tr = _req.get(QWEN_TASK_URL.format(task_id=task_id), headers=poll_headers, timeout=15)
        out = tr.json().get("output", {})
        if out.get("task_status") == "SUCCEEDED":
            return out["results"][0]["url"]
        elif out.get("task_status") == "FAILED":
            raise RuntimeError(f"圖片生成失敗：{out}")
    raise TimeoutError("圖片生成 timeout")

def stage_illustrate(limit=12):
    print(f"\n🎨 Stage 6: Illustrate — AI 插圖（最多 {limit} 篇）")
    IMAGE_DIR.mkdir(parents=True, exist_ok=True)
    state = load_state()
    published_set = set(state.get("published", []))
    candidates = [f for f in READY_DIR.glob("*.md")
                  if f.name not in state["illustrated"] and f.name not in published_set]
    if not candidates:
        print("  ℹ️  沒有待插圖文章"); return
    scored = [(f, _parse_fm(f.read_text())[0], _image_score(_parse_fm(f.read_text())[0])) for f in candidates]
    scored.sort(key=lambda x: -x[2])
    top = scored[:limit]
    success = 0
    for i, (f, fm, s) in enumerate(top):
        prompt = _build_image_prompt(fm)
        img_path = IMAGE_DIR / (f.stem + ".png")
        print(f"  [{i+1}/{len(top)}] {fm.get('title_zh', f.stem)[:50]}")
        try:
            img_url = _generate_image_dashscope(prompt)
            import urllib.request; urllib.request.urlretrieve(img_url, img_path)
            _patch_frontmatter_field(f, "feature_image_local", str(img_path))
            state["illustrated"].append(f.name)
            save_state(state); success += 1
            print(f"    ✅ {img_path.name}")
        except Exception as e:
            print(f"    ❌ {e}")
    print(f"\n  完成：{success}/{len(top)} 篇")

# ── Stage 6b: PEXELS ─────────────────────────────────────────────────────────

SECTION_KEYWORDS = {
    "AI": "artificial intelligence technology", "Stock": "stock market finance",
    "Semiconductor": "semiconductor chip technology", "Startup": "startup business innovation",
    "Policy": "government technology regulation", "Tech": "technology business",
}

def _build_pexels_query(fm):
    title_en = fm.get("title","").strip()
    query = " ".join(title_en.split()[:5])
    if len(title_en) < 15:
        query = f"{query} {SECTION_KEYWORDS.get(fm.get('section',''),'technology')}".strip()
    return query or "technology"

def stage_pexels(limit=0):
    import requests as _req
    print(f"\n📸 Stage 6b: Pexels — 真實照片")
    IMAGE_DIR.mkdir(parents=True, exist_ok=True)
    state = load_state()
    published_set = set(state.get("published", []))
    candidates = []
    for f in sorted(READY_DIR.glob("*.md")):
        if f.name in published_set: continue
        fm, _ = _parse_fm(f.read_text())
        if fm.get("feature_image_local","").strip(): continue
        candidates.append((f, fm))
    if limit: candidates = candidates[:limit]
    if not candidates:
        print("  ℹ️  所有文章已有圖片"); return
    print(f"  共 {len(candidates)} 篇待抓取...")
    success = 0
    for i, (f, fm) in enumerate(candidates):
        query = _build_pexels_query(fm)
        img_path = IMAGE_DIR / (f.stem + ".jpg")
        try:
            r = _req.get(PEXELS_URL, headers={"Authorization": PEXELS_API_KEY},
                         params={"query": query, "per_page": 3, "orientation": "landscape"}, timeout=15)
            photos = r.json().get("photos", [])
            if not photos: raise ValueError(f"無結果：{query}")
            img_data = _req.get(photos[0]["src"]["large2x"], timeout=30)
            img_path.write_bytes(img_data.content)
            _patch_frontmatter_field(f, "feature_image_local", str(img_path))
            state["pexels"].append(f.name)
            save_state(state); success += 1
            print(f"  ✅ [{i+1}] {fm.get('title_zh', f.stem)[:50]}")
        except Exception as e:
            print(f"  ❌ [{i+1}] {e}")
    print(f"\n  完成：{success}/{len(candidates)} 篇")

# ── Stage 7: PUBLISH ─────────────────────────────────────────────────────────

import base64, hmac, hashlib

SECTION_TO_NAV = {
    "AI":            {"name": "AI 動態",      "slug": "ai"},
    "Stock":         {"name": "美股市場",     "slug": "stock"},
    "Semiconductor": {"name": "半導體",        "slug": "semiconductor"},
    "Startup":       {"name": "新創投資",      "slug": "startup"},
    "Policy":        {"name": "科技政策",      "slug": "policy"},
    "Tech":          {"name": "科技商業",      "slug": "tech"},
    "Opinion":       {"name": "觀點",          "slug": "opinion"},
    "Other":         {"name": "其他",          "slug": "other"},
}

def _ghost_token():
    key_id, secret = GHOST_KEY.split(":", 1)
    h = base64.urlsafe_b64encode(json.dumps({"alg":"HS256","typ":"JWT","kid":key_id},separators=(",",":")).encode()).decode().rstrip("=")
    p = base64.urlsafe_b64encode(json.dumps({"iat":int(time.time()),"exp":int(time.time())+3600,"aud":"/admin/"},separators=(",",":")).encode()).decode().rstrip("=")
    msg = f"{h}.{p}"
    sig = base64.urlsafe_b64encode(hmac.new(bytes.fromhex(secret), msg.encode(), hashlib.sha256).digest()).decode().rstrip("=")
    return f"{h}.{p}.{sig}"

def _parse_fm(content):
    fm, body = {}, content
    m = re.match(r"^---\n(.*?)\n---\n(.*)", content, re.DOTALL)
    if m:
        fm_text, body = m.group(1), m.group(2).strip()
        for line in fm_text.splitlines():
            kv = re.match(r"^(\w+):\s*\"?(.*?)\"?\s*$", line)
            if kv:
                fm[kv.group(1)] = kv.group(2)
        tags_m = re.search(r"^tags:\s*\[([^\]]*)\]", fm_text, re.M)
        if tags_m:
            fm["tags"] = [t.strip().strip('"') for t in tags_m.group(1).split(",") if t.strip()]
    return fm, body

def _extract_section(body, section_name):
    m = re.search(rf"^## {re.escape(section_name)}\s*\n(.*)", body, re.M | re.DOTALL)
    if not m: return ""
    return re.split(r"\n(?:##|---)", m.group(1))[0].strip()

def _extract_en_section(body):
    m = re.search(r"^## 英文原文\s*\n(.*?)(?=\n---|\Z)", body, re.M | re.DOTALL)
    return m.group(1).strip() if m else body.split("\n---\n")[0].strip()

def _build_lexical(fm, body, pub_date=None):
    def _t(text, bold=False):
        return {"detail":0,"format":1 if bold else 0,"mode":"normal","style":"","text":text,"type":"text","version":1}
    def _p(text, bold=False):
        return {"children":[_t(text,bold)],"direction":"ltr","format":"","indent":0,"type":"paragraph","version":1}
    def _h(text, tag="h2"):
        return {"children":[_t(text)],"direction":"ltr","format":"","indent":0,"tag":tag,"type":"heading","version":1}
    def _hr():
        return {"type":"horizontalrule","version":1}
    def _paragraphs(text):
        out = []
        for para in text.split("\n\n"):
            para = para.strip()
            if not para: continue
            if para.startswith("### "): out.append(_h(para[4:].strip(),"h3"))
            elif para.startswith("## "): out.append(_h(para[3:].strip(),"h2"))
            else: out.append(_p(para))
        return out

    source   = fm.get("source","Unknown")
    date     = fm.get("date","")
    summary  = fm.get("summary_zh","")
    commentary = fm.get("commentary_zh","")
    tags     = fm.get("tags",[]) if isinstance(fm.get("tags"),list) else []
    full_zh  = _strip_images(_extract_section(body,"綜合報導") or _extract_section(body,"中文全文"))
    en_section = _strip_images(_extract_en_section(body))

    en_clean = re.sub(r"^#[^\n]*\n","",en_section).strip()
    first_en = next((p.strip() for p in en_clean.split("\n\n") if p.strip() and not p.strip().startswith("!")),"")
    en_title_m = re.search(r"^#\s+(.+)$",en_section,re.M)

    date_str = ""
    if date or pub_date:
        dm = re.match(r"(\d{4})-(\d{2})-(\d{2})", date or pub_date or "")
        if dm: date_str = f"{dm.group(1)}年{int(dm.group(2))}月{int(dm.group(3))}日"
    hashtags = "  ".join(f"#{t}" for t in tags) if tags else ""
    header_parts = [p for p in [f"【{source}】", date_str, hashtags] if p]
    header = "  |  ".join(header_parts)

    nodes = []
    if header: nodes.append(_p(header))
    if summary: nodes.append(_h("摘要")); nodes.extend(_paragraphs(summary))
    if commentary: nodes.append(_h("市場分析")); nodes.extend(_paragraphs(commentary))
    if full_zh: nodes.append(_h("綜合報導")); nodes.extend(_paragraphs(full_zh))
    if first_en:
        words = first_en.split()
        excerpt = " ".join(words[:75]) + ("……" if len(words)>75 else "")
        nodes.append(_hr()); nodes.append(_h("原文節錄"))
        if en_title_m: nodes.append(_p(en_title_m.group(1).strip(), bold=True))
        nodes.append(_p(excerpt))

    return json.dumps({"root":{"children":nodes,"direction":"ltr","format":"","indent":0,"type":"root","version":1}}, ensure_ascii=False)

def _build_schema_jsonld(fm, title, pub_date):
    schema = {
        "@context": "https://schema.org", "@type": "NewsArticle",
        "headline": title[:110],
        "description": fm.get("meta_description", fm.get("summary_zh",""))[:300],
        "datePublished": f"{pub_date}T00:00:00+08:00" if pub_date else "",
        "dateModified":  f"{pub_date}T00:00:00+08:00" if pub_date else "",
        "author": {"@type": "Organization", "name": SITE_NAME},
        "publisher": {"@type": "Organization", "name": SITE_NAME,
                      "logo": {"@type": "ImageObject", "url": f"{GHOST_URL}/favicon.ico"}},
        "articleSection": fm.get("section",""), "keywords": ", ".join(fm.get("tags",[]) or []),
        "inLanguage": "zh-TW"
    }
    return f'<script type="application/ld+json">{json.dumps(schema, ensure_ascii=False)}</script>'

def stage_publish(status="published", limit=0):
    import requests
    print(f"\n🚀 Stage 7: Publish — 推上 Ghost（{status}）")
    state = load_state()
    headers = {"Authorization": f"Ghost {_ghost_token()}", "Content-Type": "application/json"}
    r = requests.get(f"{GHOST_URL}/ghost/api/admin/posts/?limit=all&fields=slug", headers=headers)
    existing_slugs = {p["slug"] for p in r.json().get("posts",[])}

    all_pending = [f for f in sorted(READY_DIR.glob("*.md")) if f.name not in state["published"]]
    illustrated_set = set(state.get("illustrated",[]))
    files = ([f for f in all_pending if f.name in illustrated_set] +
             [f for f in all_pending if f.name not in illustrated_set])
    if limit: files = files[:limit]
    if not files: print("  ℹ️  沒有新文章待發布"); return

    success = 0
    for i, f in enumerate(files):
        fm, body = _parse_fm(f.read_text(encoding="utf-8"))
        if _is_junk_article(fm):
            state["published"].append(f.name); state["junk"].append(f.name)
            save_state(state); continue

        title_zh = fm.get("title_zh","").strip()
        title = (title_zh or fm.get("title", f.stem))[:255]
        pub_date = fm.get("date","") or (re.match(r"(\d{4}-\d{2}-\d{2})", f.name) or [None,None])[1] or ""
        nav = SECTION_TO_NAV.get(fm.get("section","Other"), {"name":"其他","slug":"other"})
        other_tags = [{"name":t} for t in (fm.get("tags") or [])]
        tags = [nav] + other_tags
        slug = re.sub(r"\.md$","",f.name)[:200].lower()

        if slug in existing_slugs:
            state["published"].append(f.name); save_state(state); continue

        post = {"title":title, "lexical":_build_lexical(fm,body,pub_date),
                "status":status, "slug":slug, "tags":tags}
        if pub_date: post["published_at"] = f"{pub_date}T00:00:00.000Z"
        meta_desc = fm.get("meta_description", fm.get("summary_zh",""))[:300]
        if meta_desc: post["custom_excerpt"] = meta_desc
        post["codeinjection_head"] = _build_schema_jsonld(fm, title, pub_date)

        img_local = fm.get("feature_image_local","").strip()
        if img_local and Path(img_local).exists():
            try:
                img_path = Path(img_local)
                ct = "image/jpeg" if img_path.suffix.lower() in (".jpg",".jpeg") else "image/png"
                img_resp = requests.post(f"{GHOST_URL}/ghost/api/admin/images/upload",
                    headers={"Authorization":f"Ghost {_ghost_token()}"},
                    files={"file":(img_path.name, open(img_path,"rb"), ct)})
                if img_resp.status_code in [200,201]:
                    post["feature_image"] = img_resp.json()["images"][0]["url"]
                    post["featured"] = True
            except Exception: pass

        resp = requests.post(f"{GHOST_URL}/ghost/api/admin/posts/",
            headers={"Authorization":f"Ghost {_ghost_token()}","Content-Type":"application/json"},
            json={"posts":[post]})
        if resp.status_code in [200,201]:
            print(f"  ✅ [{i+1}] {title[:60]}")
            state["published"].append(f.name); existing_slugs.add(slug)
            save_state(state); success += 1
        else:
            print(f"  ❌ [{i+1}] {title[:50]}：{resp.status_code} {resp.text[:150]}")

    print(f"\n  完成：{success}/{len(files)} 篇發布成功")

def stage_seo_patch(limit=0):
    import requests
    print("\n🔧 SEO Patch — 補打 meta/schema")
    state = load_state()
    headers = {"Authorization":f"Ghost {_ghost_token()}","Content-Type":"application/json"}
    r = requests.get(f"{GHOST_URL}/ghost/api/admin/posts/?limit=all&fields=id,slug,updated_at", headers=headers)
    ghost_posts = {p["slug"]:p for p in r.json().get("posts",[])}
    published_files = [f for f in sorted(READY_DIR.glob("*.md")) if f.name in state.get("published",[])]
    if limit: published_files = published_files[:limit]
    if not published_files: print("  ℹ️  沒有已發布文章"); return
    success = 0
    for i, f in enumerate(published_files):
        fm, _ = _parse_fm(f.read_text(encoding="utf-8"))
        title = (fm.get("title_zh","") or fm.get("title",f.stem))[:255]
        pub_date = fm.get("date","")
        slug = re.sub(r"\.md$","",f.name)[:200].lower()
        if slug not in ghost_posts: continue
        gp = ghost_posts[slug]
        meta_desc = fm.get("meta_description", fm.get("summary_zh",""))[:300]
        patch = {"updated_at":gp["updated_at"]}
        if meta_desc: patch["custom_excerpt"] = meta_desc
        patch["codeinjection_head"] = _build_schema_jsonld(fm, title, pub_date)
        resp = requests.put(f"{GHOST_URL}/ghost/api/admin/posts/{gp['id']}/",
            headers={"Authorization":f"Ghost {_ghost_token()}","Content-Type":"application/json"},
            json={"posts":[patch]})
        if resp.status_code in [200,201]:
            success += 1
            if success % 10 == 0: print(f"  ✅ {success}/{len(published_files)}")
    print(f"\n  完成：{success}/{len(published_files)} 篇")

def stage_republish_lexical(limit=0):
    import requests
    print("\n🔄 Republish Lexical — 重建段落結構")
    state = load_state()
    headers = {"Authorization":f"Ghost {_ghost_token()}","Content-Type":"application/json"}
    r = requests.get(f"{GHOST_URL}/ghost/api/admin/posts/?limit=all&fields=id,slug,updated_at", headers=headers)
    ghost_posts = {p["slug"]:p for p in r.json().get("posts",[])}
    published_files = [f for f in sorted(READY_DIR.glob("*.md")) if f.name in state.get("published",[])]
    if limit: published_files = published_files[:limit]
    if not published_files: print("  ℹ️  沒有已發布文章"); return
    success = 0
    for i, f in enumerate(published_files):
        fm, body = _parse_fm(f.read_text(encoding="utf-8"))
        pub_date = fm.get("date","")
        slug = re.sub(r"\.md$","",f.name)[:200].lower()
        if slug not in ghost_posts: continue
        gp = ghost_posts[slug]
        patch = {"updated_at":gp["updated_at"], "lexical":_build_lexical(fm,body,pub_date)}
        resp = requests.put(f"{GHOST_URL}/ghost/api/admin/posts/{gp['id']}/",
            headers={"Authorization":f"Ghost {_ghost_token()}","Content-Type":"application/json"},
            json={"posts":[patch]})
        if resp.status_code in [200,201]:
            success += 1
            if success % 10 == 0: print(f"  ✅ {success}/{len(published_files)}")
    print(f"\n  完成：{success}/{len(published_files)} 篇")

# ── 主程式 ───────────────────────────────────────────────────────────────────

def main():
    cmd   = sys.argv[1] if len(sys.argv) > 1 else "run"
    limit = 0
    status = "published"
    for arg in sys.argv[2:]:
        if arg in ("draft","published"): status = arg
        elif arg.isdigit(): limit = int(arg)

    if cmd == "fetch":           stage_rss_fetch()
    elif cmd == "score":         stage_score(limit)
    elif cmd == "filter":        stage_filter()
    elif cmd == "refine":        stage_refine()
    elif cmd == "pexels":        stage_pexels(limit)
    elif cmd == "illustrate":    stage_illustrate(limit or 12)
    elif cmd == "obsidian":      stage_obsidian(limit)
    elif cmd == "publish":       stage_publish(status, limit)
    elif cmd == "seo-patch":     stage_seo_patch(limit)
    elif cmd == "republish-lexical": stage_republish_lexical(limit)
    elif cmd == "run":
        print(f"🔄 {SITE_NAME} Pipeline 全自動模式")
        stage_rss_fetch()
        stage_score()
        stage_filter()
        stage_refine()
        stage_pexels()
        stage_illustrate(12)
        stage_obsidian(limit)
        stage_publish(status, limit)
    else:
        print(f"未知指令：{cmd}")

if __name__ == "__main__":
    main()
