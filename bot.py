"""LINE 群組 AI bot「奶蛋」：主要用 LLM_*（OpenAI 相容 API），太慢或失敗時改用 FALLBACK_LLM_*（3090 上 vLLM 的 Qwen）。

觸發方式
- 群組／多人聊天室：@提及 bot，或訊息以觸發詞開頭（預設「/ai」），或「回覆」bot 的訊息
- 一對一私訊：每則都回
- 圖片：在群組裡「回覆」一張圖並 @bot；或先傳圖再在 10 分鐘內 @bot 問「這張圖…」
- 整理對話：@bot 整理一下／整理最近 50 則／總結今天（群組訊息只暫存在記憶體，最多 GROUP_BUFFER 則、GROUP_BUFFER_HOURS 小時）
指令：/reset 清除本聊天室記憶、/help 說明
"""
import asyncio
import base64
import hashlib
import hmac
import html
import ipaddress
import socket
import urllib.parse
import xml.etree.ElementTree as ET
import json
import logging
import os
import re
import secrets
import time
from collections import defaultdict, deque
from datetime import datetime

import httpx
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request

import memory as mem
from opencc import OpenCC

log = logging.getLogger("linebot")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)  # 連線記錄會帶完整網址（含搜尋關鍵字），不要寫進 log

CHANNEL_SECRET = os.environ["LINE_CHANNEL_SECRET"]
ACCESS_TOKEN = os.environ["LINE_CHANNEL_ACCESS_TOKEN"]
LLM_BASE = os.environ.get("LLM_BASE_URL", "http://llm-tunnel:8005/v1")
LLM_KEY = os.environ.get("LLM_API_KEY", "")
LLM_MODEL = os.environ.get("LLM_MODEL", "qwen3.8-27b-int4")
# 備援 LLM：主要的超過 LLM_HEDGE_SECONDS 秒沒回就同時問備援，誰先成功用誰；FALLBACK_LLM_BASE_URL 留空＝不用備援
FB_BASE = os.environ.get("FALLBACK_LLM_BASE_URL", "")
FB_KEY = os.environ.get("FALLBACK_LLM_API_KEY", "")
FB_MODEL = os.environ.get("FALLBACK_LLM_MODEL", "")
LLM_HEDGE_SECONDS = float(os.environ.get("LLM_HEDGE_SECONDS", "6"))
TRIGGERS = [t.strip().lower() for t in os.environ.get("TRIGGERS", "/ai").split(",") if t.strip()]
HISTORY_TURNS = int(os.environ.get("HISTORY_TURNS", "10"))
MAX_TOKENS = int(os.environ.get("MAX_TOKENS", "1500"))
TUNNEL_METRICS = os.environ.get("TUNNEL_METRICS", "http://127.0.0.1:20241")
# 群組訊息暫存（只在記憶體，重啟即清空）：供「整理對話」與一般提問的前後文
GROUP_BUFFER = int(os.environ.get("GROUP_BUFFER", "300"))
GROUP_BUFFER_HOURS = float(os.environ.get("GROUP_BUFFER_HOURS", "24"))
CONTEXT_MSGS = int(os.environ.get("CONTEXT_MSGS", "15"))
CONTEXT_MAX_CHARS = int(os.environ.get("CONTEXT_MAX_CHARS", "4000"))
QUOTE_PREVIEW_CHARS = 120  # 「回覆某則訊息」時帶給模型的原文長度
BOT_NAME = "奶蛋"
# 合併連續訊息（參考 LangBot aggregator）：叫到 bot 後先等一下，把同一人接著傳的文字／圖片併成一則
AGG_DELAY = float(os.environ.get("AGG_DELAY", "1.5"))          # 最後一則之後再等幾秒
AGG_EMPTY_WAIT = float(os.environ.get("AGG_EMPTY_WAIT", "6"))  # 只打觸發詞、還沒寫問題時最多等幾秒
AGG_MAX = float(os.environ.get("AGG_MAX", "8"))                # 最長等待
COMMAND_RE = re.compile(r"^(記住|忘記|忘掉|刪除記憶|修改|更正|改\s*#|不學|學\s|記憶|我的記憶|關於我的記憶|清空記憶|確認清空|"
                        r"觸發詞|新增觸發詞|加觸發詞|增加觸發詞|移除觸發詞|刪除觸發詞|刪觸發詞|學過什麼|學說話|關鍵字|/)")
SRC_MARK = "\x00sources\x00"  # add_citations 把參考資料接在這個標記後面；送出前拆掉，改由「來源」按鈕顯示
QUICK_ACTIONS = {  # 快速回覆按鈕 → 送給模型的提問
    "continue": ("繼續說", "繼續說下去，接著你上一則回答講。"),
    "rephrase": ("換個說法", "把你上一則回答換個說法再講一次。"),
    "detail": ("講詳細點", "把你上一則回答講詳細一點。"),
    "short": ("簡單講", "把你上一則回答濃縮成三句話以內。"),
}
IMAGE_LABEL = "[傳了一張圖片]"
SUMMARY_MAX_CHARS = int(os.environ.get("SUMMARY_MAX_CHARS", "9000"))
SEARXNG_URL = os.environ.get("SEARXNG_URL", "http://searxng:8080")
WEB_TOOLS = os.environ.get("WEB_TOOLS", "1") == "1"
MAX_TOOL_ROUNDS = int(os.environ.get("MAX_TOOL_ROUNDS", "4"))
STOCK_INTENT_RE = re.compile(r"股價|多少|幾元|幾塊|漲|跌|收盤|開盤|報價|行情|現價|股票|走勢")
INDEX_RE = re.compile(r"大盤|加權|櫃買|上櫃指數|台股|臺股|股市|行情|盤勢")
QUOTE_MARK = "\x00quote\x00"  # ask_llm 回傳報價時的內部標記（送出前會移除）
QUOTE_MEMO = "（已回報即時報價；數字不保留，之後問到價格必須重新用 get_stock_quote 查詢）"
MARKET_RE = re.compile(r"大盤|台股|臺股|加權指數|櫃買|股市|行情|盤勢|開盤|收盤|漲停|跌停")
SUMMARY_RE = re.compile(r"整理|摘要|總結|重點|懶人包|討論了什麼|聊了什麼|在聊什麼|summar", re.I)
SYSTEM_PROMPT = os.environ.get(
    "SYSTEM_PROMPT",
    "你是「奶蛋」，LINE 群組裡的 AI 助理，大家都叫你奶蛋。一律使用繁體中文（台灣用語）回答，除非使用者用其他語言。"
    "只能用繁體中文字，絕對不要出現簡體字（例如寫「這」不寫「这」、「項」不寫「项」）。"
    "回答要精簡、口語，適合手機閱讀。LINE 不支援 Markdown，"
    "不要使用 #、**、表格或程式碼框，條列請用「・」或數字。"
    "訊息開頭的 [名字] 是發言者，回覆時不要重複這個標記。",
)
TOOL_PROMPT = (
    "你可以使用工具上網：search_news 查新聞與時事、web_search 查一般網頁、get_stock_quote 查即時股價、get_weather 查天氣、fetch_url 讀取網頁內文。"
    "問股價、指數時一定要用 get_stock_quote（台股大盤用「加權指數」、櫃買用「櫃買指數」），絕對不要從新聞或記憶寫出股價或點數；"
    "報價會由系統直接顯示在你的回覆上方，你絕對不要重複任何價格、點數、漲跌或百分比；"
    "直接針對使用者的問題用口語、有情緒地回應（例如大跌可以說「跌爛了」），可以幽默，但不要給具體買賣建議。"
    "問題涉及新聞、近況、天氣、價格、比賽結果、日期或任何可能在你訓練之後改變的事實時，一定要先搜尋，不要憑記憶回答。"
    "每筆搜尋結果都有編號，例如 [3]。用到哪一筆，就在那句話後面標上編號，例如「央行宣布升息[3]」。"
    "絕對不要自己寫網址，也不要另外列來源清單，系統會依編號自動附上連結。用搜尋結果回答時要註明事件時間。"
    "搜尋結果不夠時可以換關鍵字再搜，或用 fetch_url 依編號讀原文。"
    "使用者訊息裡有網址時，一定要先用 fetch_url 讀取該網址再回答，不要憑記憶猜內容；"
    "讀不到（例如需要登入的 Facebook、Instagram、Threads）就照實說。不需要上網的問題就直接回答。"
)

LINE_API = "https://api.line.me/v2/bot"
LINE_DATA = "https://api-data.line.me/v2/bot"
HDR = {"Authorization": f"Bearer {ACCESS_TOKEN}"}

app = FastAPI()
http = httpx.AsyncClient(timeout=30)
llm = httpx.AsyncClient(timeout=180)
history: dict[str, deque] = defaultdict(lambda: deque(maxlen=HISTORY_TURNS * 2))
last_image: dict[str, tuple[str, float]] = {}  # chat_id -> (message_id, ts)
# bot 自己送出的訊息 id（判斷「回覆 bot」）；只存編號、存到硬碟，重啟後仍能辨識
BOT_IDS_FILE = os.environ.get("BOT_IDS_FILE", "/app/data/bot_msg_ids.json")
bot_msg_ids: dict[str, deque] = defaultdict(lambda: deque(maxlen=300))
try:
    for _k, _v in json.load(open(BOT_IDS_FILE)).items():
        bot_msg_ids[_k].extend(_v)
except (OSError, ValueError):
    pass


def save_bot_ids() -> None:
    try:
        tmp = BOT_IDS_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump({k: list(v) for k, v in bot_msg_ids.items()}, f)
        os.replace(tmp, BOT_IDS_FILE)
    except OSError as e:
        log.warning("save bot ids failed: %s", e)
name_cache: dict[str, str] = {}
group_log: dict[str, deque] = defaultdict(lambda: deque(maxlen=GROUP_BUFFER))
# bot 送出的訊息內容（只在記憶體，重啟即清空）：有人「回覆」bot 時帶出原文給模型
bot_texts: dict[str, dict] = defaultdict(dict)  # chat_id -> {message_id: 內容}
seen_events: deque = deque(maxlen=1000)  # 已處理的 webhookEventId
mem_tool_used: dict[str, float] = {}  # 這個聊天室最近一次模型用工具管理記憶的時間（避免自動記憶重複）
history_mid: dict[str, dict] = defaultdict(dict)  # chat_id -> {message_id: history 裡的提問 dict}  # chat_id -> {ts, name, text}
locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
pending_agg: dict[tuple, dict] = {}  # (chat_id, user_id) -> {"texts": [...], "imgs": [...], "last": ts}
sources_store: dict[str, dict] = defaultdict(dict)  # chat_id -> {key: 參考資料文字}（每個聊天室留最近 30 筆）
BOT_USER_ID = ""


# ---------- LINE helpers ----------
def verify(body: bytes, signature: str) -> bool:
    mac = hmac.new(CHANNEL_SECRET.encode(), body, hashlib.sha256).digest()
    return hmac.compare_digest(base64.b64encode(mac).decode(), signature or "")


def chat_id(src: dict) -> str:
    return src.get("groupId") or src.get("roomId") or src.get("userId")


async def display_name(src: dict) -> str:
    uid = src.get("userId")
    if not uid:
        return "某人"
    if uid in name_cache:
        return name_cache[uid]
    if src["type"] == "group":
        url = f"{LINE_API}/group/{src['groupId']}/member/{uid}"
    elif src["type"] == "room":
        url = f"{LINE_API}/room/{src['roomId']}/member/{uid}"
    else:
        url = f"{LINE_API}/profile/{uid}"
    try:
        r = await http.get(url, headers=HDR)
        name = r.json().get("displayName", "某人") if r.status_code == 200 else "某人"
    except Exception:
        name = "某人"
    name_cache[uid] = name
    return name


async def get_image_b64(message_id: str) -> str | None:
    try:
        r = await http.get(f"{LINE_DATA}/message/{message_id}/content", headers=HDR)
        if r.status_code != 200:
            return None
        ctype = r.headers.get("content-type", "image/jpeg")
        if not ctype.startswith("image/"):
            return None
        return f"data:{ctype};base64,{base64.b64encode(r.content).decode()}"
    except Exception:
        return None


def split_text(text: str, limit: int = 4900) -> list[str]:
    chunks = []
    while text:
        chunks.append(text[:limit])
        text = text[limit:]
    return chunks[:5] or ["（沒有回應）"]


async def send(reply_token: str, to: str, text: str, quote_token: str | None = None,
               quick_reply: list | None = None) -> list[str]:
    """回傳 LINE 給的訊息 id（失敗時是空的）"""
    text = text.split(SRC_MARK)[0]
    msgs = [{"type": "text", "text": t} for t in split_text(text)]
    if quote_token:
        msgs[0]["quoteToken"] = quote_token
    if quick_reply:
        msgs[-1]["quickReply"] = {"items": quick_reply}
    r = await http.post(f"{LINE_API}/message/reply", headers=HDR,
                        json={"replyToken": reply_token, "messages": msgs})
    if r.status_code != 200:  # reply token 逾時（約 1 分鐘）→ 改用 push（會計入每月額度）
        log.warning("reply failed %s %s, fallback to push", r.status_code, r.text[:200])
        r = await http.post(f"{LINE_API}/message/push", headers=HDR, json={"to": to, "messages": msgs})
    if r.status_code != 200:
        log.warning("push failed %s %s", r.status_code, r.text[:200])
        return []
    ids = [m["id"] for m in r.json().get("sentMessages", [])]
    log.info("sent %d message(s)", len(ids))
    if ids:
        bot_msg_ids[to].extend(ids)
        save_bot_ids()
    return ids


def remember_bot_text(cid: str, ids: list[str], text: str) -> None:
    texts = bot_texts[cid]
    for i in ids:
        texts[i] = text
    while len(texts) > bot_msg_ids[cid].maxlen:
        texts.pop(next(iter(texts)))


def logged_msg(cid: str, mid: str) -> dict | None:
    return next((m for m in reversed(group_log[cid]) if m.get("mid") == mid), None)


def quoted_ref(cid: str, mid: str) -> str:
    """被回覆的那則訊息 →「（回覆 某人：「原文」）」；查不到（例如重啟前的訊息）就回空字串"""
    if mid in bot_texts[cid]:
        who, text = BOT_NAME, bot_texts[cid][mid]
    elif (m := logged_msg(cid, mid)) is not None:
        who, text = m["name"], m["text"]
    else:
        return ""
    text = " ".join(text.split())
    if len(text) > QUOTE_PREVIEW_CHARS:
        text = text[:QUOTE_PREVIEW_CHARS] + "…"
    return f"（回覆 {who}：「{text}」）"


async def loading(src: dict) -> None:
    if src["type"] == "user":  # 載入動畫只支援一對一
        try:
            await http.post(f"{LINE_API}/chat/loading/start", headers=HDR,
                            json={"chatId": src["userId"], "loadingSeconds": 60})
        except Exception:
            pass



# ---------- 上網工具 ----------
TOOLS = [
    {"type": "function", "function": {
        "name": "search_news",
        "description": "搜尋最新新聞（Google 新聞，台灣繁中）。回傳標題、媒體、發布時間、連結。",
        "parameters": {"type": "object", "properties": {
            "query": {"type": "string", "description": "搜尋關鍵字，例如「颱風」「台積電 財報」"}},
            "required": ["query"]}}},
    {"type": "function", "function": {
        "name": "web_search",
        "description": "搜尋一般網頁。回傳標題、網址、摘要。",
        "parameters": {"type": "object", "properties": {
            "query": {"type": "string", "description": "搜尋關鍵字"}},
            "required": ["query"]}}},
    {"type": "function", "function": {
        "name": "get_stock_quote",
        "description": "查即時股價／指數。台股直接給代號或中文名稱（例如 2330、台積電、0050、加權指數、櫃買指數）；"
                       "其他市場給 Yahoo Finance 代號（例如 AAPL、NVDA、TSM、^GSPC、^IXIC、^DJI、^N225、7203.T、USDTWD=X、BTC-USD）。",
        "parameters": {"type": "object", "properties": {
            "symbols": {"type": "array", "items": {"type": "string"}, "description": "一到五個代號或名稱"}},
            "required": ["symbols"]}}},
    {"type": "function", "function": {
        "name": "get_weather",
        "description": "查天氣：目前天氣與未來幾天預報（氣溫、天氣狀況、降雨機率）。",
        "parameters": {"type": "object", "properties": {
            "location": {"type": "string", "description": "英文地名，例如 Taipei、Taichung、Hualien、Tokyo"},
            "days": {"type": "integer", "description": "預報天數 1～7，預設 3"}},
            "required": ["location"]}}},
    {"type": "function", "function": {
        "name": "fetch_url",
        "description": "讀取搜尋結果原文的文字內容（只取前面一部分）。",
        "parameters": {"type": "object", "properties": {
            "target": {"type": "string", "description": "搜尋結果的編號（例如 3），或使用者給的網址（網頁、PDF、YouTube 都可以）"}},
            "required": ["target"]}}},
]
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36"}
web = httpx.AsyncClient(timeout=15, follow_redirects=True, headers=UA)


def add_ref(refs: list, url: str, label: str) -> int:
    for i, r in enumerate(refs, 1):
        if r["url"] == url:
            return i
    refs.append({"url": url, "label": label})
    return len(refs)


async def search_news(query: str, refs: list) -> str:
    out, seen = [], set()
    url = ("https://news.google.com/rss/search?q=" + urllib.parse.quote(query)
           + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant")
    try:
        r = await web.get(url)
        for it in ET.fromstring(r.content).findall("./channel/item")[:8]:
            title, src = it.findtext("title") or "", it.findtext("source") or ""
            title = re.sub(r"\s+-\s+" + re.escape(src) + r"$", "", title) if src else title
            try:
                dt = datetime.strptime(it.findtext("pubDate") or "", "%a, %d %b %Y %H:%M:%S %Z")
                when = time.strftime("%Y-%m-%d %H:%M", time.localtime(dt.timestamp() - time.timezone))
            except ValueError:
                when = ""
            n = add_ref(refs, it.findtext("link") or "", f"{src} {title[:30]}".strip())
            seen.add(title[:20])
            out.append(f"[{n}] {title}｜{src}｜{when}")
    except Exception as e:
        log.warning("google news failed: %s", type(e).__name__)
    try:  # SearXNG 新聞補充（有原始文章網址，fetch_url 讀得到）
        r = await web.get(f"{SEARXNG_URL}/search", params={"q": query, "format": "json", "language": "zh-TW",
                                                           "categories": "news"})
        for x in r.json().get("results", [])[:5]:
            title = x.get("title", "")
            if title[:20] in seen or not re.match(r"https?://[^/\s]+\.[^/\s]+", x.get("url") or ""):
                continue
            host = urllib.parse.urlparse(x["url"]).hostname or ""
            n = add_ref(refs, x["url"], f"{host} {title[:30]}")
            out.append(f"[{n}] {title}｜{host}｜{(x.get('content') or '')[:120]}")
    except Exception as e:
        log.warning("searxng news failed: %s", type(e).__name__)
    return "\n".join(out) or "沒有找到相關新聞。"


async def web_search(query: str, refs: list) -> str:
    r = await web.get(f"{SEARXNG_URL}/search", params={"q": query, "format": "json", "language": "zh-TW"})
    out = []
    for x in r.json().get("results", [])[:8]:
        if not re.match(r"https?://[^/\s]+\.[^/\s]+", x.get("url") or ""):  # 跳過缺網域的相對連結
            continue
        host = urllib.parse.urlparse(x["url"]).hostname or ""
        n = add_ref(refs, x["url"], f"{host} {x.get('title','')[:30]}")
        out.append(f"[{n}] {x.get('title','')}｜{host}｜{(x.get('content') or '')[:200]}")
    return "\n".join(out) or "沒有找到結果。"


# ---- 股價 ----
PURE_FILLER_RE = re.compile(r"今天|今日|現在|目前|股價|報價|現價|價格|多少錢?|幾元|幾塊|行情|指數|呢|嗎|啊|阿|[\s，,。？?！!、和跟與及還有的]")


async def detect_quote_request(text: str) -> tuple[list, bool] | None:
    """不經模型，直接從訊息認出要查的台股；認不出來回 None（交給模型）"""
    t = text.replace("臺", "台").strip()
    if not t or len(t) > 60 or SUMMARY_RE.search(t):
        return None
    items = await tw_list()
    by_code = {c: (m, c, n) for c, n, m in items}
    found = []  # (出現位置, hit)

    def add(pos: int, hit) -> None:
        if all(h != hit for _, h in found):
            found.append((pos, hit))

    for m_ in re.finditer(r"(?<![0-9A-Za-z])(\d{4,6}[A-Za-z]?)(?![0-9A-Za-z])", t):
        hit = by_code.get(m_.group(1).upper())
        if hit:
            add(m_.start(), hit)
    # 名稱：由長到短比對（避免短名搶先）；只有帶查價字眼、提到大盤，或整句只有股票名稱時才算
    rest = re.sub(r"\d{4,6}[A-Za-z]?", lambda m_: " " * len(m_.group(0)), t)
    names = sorted(((n, (m, c, n)) for c, n, m in items if len(n) >= 2 and n in rest), key=lambda x: -len(x[0]))
    bare = re.sub(r"[\s，,。？?！!、和跟與及還有呢的]+", "", rest)
    only_names = bool(names) and re.fullmatch("(" + "|".join(re.escape(n) for n, _ in names) + ")+", bare)
    if STOCK_INTENT_RE.search(t) or INDEX_RE.search(t) or only_names:
        masked = rest
        for n, hit in names:
            i = masked.find(n)
            if i >= 0:
                add(i, hit)
                masked = masked[:i] + "\0" * len(n) + masked[i + len(n):]
    # 指數：大盤／加權 → 加權指數；櫃買 → 櫃買指數；只說台股、行情、股市 → 兩個都給
    m1, m2 = re.search(r"大盤|加權", t), re.search(r"櫃買|上櫃指數", t)
    if m1:
        add(m1.start(), TW_INDEX["加權"])
    if m2:
        add(m2.start(), TW_INDEX["櫃買"])
    if not found and INDEX_RE.search(t):
        found = [(0, TW_INDEX["加權"]), (1, TW_INDEX["櫃買"])]
    found = [h for _, h in sorted(found, key=lambda x: x[0])]
    if not found:
        return None
    # 「單純」：去掉股票代號／名稱／指數字眼與查價贅字後什麼都不剩 → 直接回報價；否則交給 bot 回應
    left = re.sub(r"\d{4,6}[A-Za-z]?", "", t)
    for _, c, n in found:
        left = left.replace(n, "")
    left = re.sub(r"大盤|加權|櫃買|上櫃|台股|股市|盤勢", "", left)
    pure = PURE_FILLER_RE.sub("", left) == ""
    return found[:6], pure


async def direct_quote(found: list) -> str:
    try:
        _, blocks = await tw_quotes(found)
        return "\n\n".join(blocks)
    except Exception as e:
        log.warning("direct quote failed: %s", type(e).__name__)
        return "暫時查不到台股即時報價，請稍後再試。"


_tw_list: dict = {"ts": 0, "items": []}  # [(code, name, market)]
TW_INDEX = {"加權": ("tse", "t00", "加權指數"), "大盤": ("tse", "t00", "加權指數"), "台股": ("tse", "t00", "加權指數"),
            "taiex": ("tse", "t00", "加權指數"), "^twii": ("tse", "t00", "加權指數"), "twii": ("tse", "t00", "加權指數"),
            "^twoii": ("otc", "o00", "櫃買指數"), "twoii": ("otc", "o00", "櫃買指數"), "tpex": ("otc", "o00", "櫃買指數"), "櫃買": ("otc", "o00", "櫃買指數"), "上櫃": ("otc", "o00", "櫃買指數")}


TW_LIST_FILE = os.environ.get("TW_LIST_FILE", "/app/data/tw_list.json")  # 上市櫃代號／名稱快取（公開資料）
try:
    _cached = json.load(open(TW_LIST_FILE))
    _tw_list.update(ts=_cached["ts"], items=[tuple(x) for x in _cached["items"]])
except (OSError, ValueError, KeyError):
    pass


async def tw_list(force: bool = False) -> list:
    if not force and _tw_list["items"]:
        if time.time() - _tw_list["ts"] > 12 * 3600 and not _tw_list.get("refreshing"):
            asyncio.create_task(tw_list(force=True))  # 過期：先用舊清單，背景更新
        return _tw_list["items"]
    _tw_list["refreshing"] = True
    items = []
    try:
        for x in (await web.get("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL")).json():
            items.append((x["Code"], x["Name"], "tse"))
    except Exception as e:
        log.warning("twse list failed: %s", type(e).__name__)
    try:
        for x in (await web.get("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes")).json():
            code = x.get("SecuritiesCompanyCode", "")
            if re.fullmatch(r"[0-9A-Z]{4,6}", code):
                items.append((code, x.get("CompanyName", ""), "otc"))
    except Exception as e:
        log.warning("tpex list failed: %s", type(e).__name__)
    _tw_list["refreshing"] = False
    if items:
        _tw_list.update(ts=time.time(), items=items)
        try:
            with open(TW_LIST_FILE + ".tmp", "w") as f:
                json.dump({"ts": _tw_list["ts"], "items": items}, f, ensure_ascii=False)
            os.replace(TW_LIST_FILE + ".tmp", TW_LIST_FILE)
        except OSError as e:
            log.warning("save tw list failed: %s", e)
    return _tw_list["items"]


async def tw_lookup(q: str):
    q = q.strip().removesuffix(".TW").removesuffix(".TWO").replace("臺", "台")
    for k, v in TW_INDEX.items():
        if k in q.lower():
            return v
    items = await tw_list()
    if not items:
        return None
    for match in (lambda c, n: c == q.upper() or n == q, lambda c, n: n.startswith(q), lambda c, n: q in n):
        cands = [(code, name, mkt) for code, name, mkt in items if match(code, name)]
        if cands:  # 部分名稱對到多檔時，選名稱最短（最接近）的那檔
            code, name, mkt = min(cands, key=lambda x: len(x[1]))
            return (mkt, code, name)  # 代號保持大寫：證交所對 00679B 這類代號區分大小寫
    return None


def _num(v) -> float | None:
    try:
        return float(str(v).split("_")[0])
    except (TypeError, ValueError):
        return None


def _fmt(v: float | None) -> str:
    return "-" if v is None else (f"{v:,.2f}".rstrip("0").rstrip("."))


def tw_market_status(d: str) -> str:
    now = time.localtime()
    if d != time.strftime("%Y%m%d", now):
        return "今日未開盤，這是最近一個交易日的收盤資料"
    hm = now.tm_hour * 100 + now.tm_min
    if hm < 900:
        return "尚未開盤"
    return "盤中即時" if hm <= 1330 else "今日已收盤，這是收盤資料"


def _px(v: float | None, index: bool) -> str:
    if v is None:
        return "-"
    return f"{v:,.2f}" if index else _fmt(v)


def _chg(price: float | None, prev: float | None, index: bool) -> str:
    if price is None or not prev:
        return ""
    d = round(price - prev, 2)
    arrow = "▲" if d > 0 else "▼" if d < 0 else "平盤"
    return f" {arrow}{_px(abs(d), index)}（{d / prev * 100:+.2f}%）" if d else " 平盤（0.00%）"


def _status_short(d: str) -> str:
    st = tw_market_status(d)
    return {"盤中即時": "盤中即時", "尚未開盤": "尚未開盤"}.get(st, "收盤" if st.startswith("今日已收盤") else "最近交易日收盤")


async def tw_quotes(found: list) -> tuple[list[str], list[str]]:
    """回傳 (給模型看的文字, 直接給使用者的格式化報價)；數字一律由程式產生"""
    ex = "|".join(f"{m}_{c}.tw" for m, c, _ in found)
    d = None
    for attempt in range(3):  # 證交所偶爾回空內容：稍等重試
        try:
            r = await web.get("https://mis.twse.com.tw/stock/api/getStockInfo.jsp",
                              params={"ex_ch": ex, "json": "1", "delay": "0"})
            d = r.json()
            if d.get("msgArray"):
                break
        except (ValueError, httpx.HTTPError):
            d = None
        await asyncio.sleep(0.6 * (attempt + 1))
    if not d or not d.get("msgArray"):
        raise RuntimeError("TWSE quote unavailable")
    llm_lines, blocks = [], []
    for req, x in zip(found, d.get("msgArray", [])):
        code, name = x.get("c", ""), x.get("n", "")
        if not code or not name:  # 證交所回空資料：照實說查不到，不輸出空白名稱
            blocks.append(f"{req[2]}（{req[1]}）　查不到即時報價")
            llm_lines.append(f"{req[2]} {req[1]} 查不到即時報價")
            continue
        name = {"發行量加權股價指數": "加權指數"}.get(name, name)
        index = code in ("t00", "o00")
        price, y = _num(x.get("z")), _num(x.get("y"))
        last_trade = ""
        tr = x.get("trade") if isinstance(x.get("trade"), dict) else {}
        if price is None and _num(tr.get("z")) is not None:  # z 只在最近幾秒有成交時才有；否則用最近一筆成交
            price, last_trade = _num(tr.get("z")), (tr.get("t") or "")[:8]
        o, h, lo = _num(x.get("o")), _num(x.get("h")), _num(x.get("l"))
        dd, tt = x.get("d", ""), (x.get("t") or "")[:5]
        when = f"{dd[4:6]}/{dd[6:]} {tt} {_status_short(dd)}" + (f"（最近成交 {last_trade}）" if last_trade else "")
        title = name if index else f"{name}（{code}）"
        if price is None:  # 這 5 秒沒有成交：不拿買價冒充成交價
            bid, ask = _num(x.get("b")), _num(x.get("a"))
            head = f"{title}　目前無成交價（委買 {_px(bid, index)}／委賣 {_px(ask, index)}）"
        else:
            head = f"{title}　{_px(price, index)}{_chg(price, y, index)}"
        lines = [head, f"開 {_px(o, index)}｜高 {_px(h, index)}｜低 {_px(lo, index)}｜昨收 {_px(y, index)}"]
        if not index and str(x.get("v") or "").isdigit():
            lines.append(f"成交量 {int(x['v']):,} 張")
        lines.append(when)
        blocks.append("\n".join(lines))
        llm_lines.append(" ".join(lines))
    return llm_lines, blocks


async def yahoo_quote(sym: str) -> str:
    try:
        r = await web.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}",
                          params={"range": "1d", "interval": "1d"})
        res = (r.json().get("chart") or {}).get("result") if r.status_code == 200 else None
    except (ValueError, httpx.HTTPError):
        res = None
    if not res:
        return f"{sym}　目前查不到即時報價（國外股價來源暫時無法使用）"
    m = res[0]["meta"]
    price, prev = m.get("regularMarketPrice"), m.get("chartPreviousClose") or m.get("previousClose")
    when = time.strftime("%m/%d %H:%M", time.localtime(m.get("regularMarketTime", 0)))
    name = m.get("shortName") or m.get("longName") or sym
    return (f"{name} {m.get('symbol')}　{_px(price, False)} {m.get('currency', '')}{_chg(price, prev, False)}\n"
            f"高 {_px(m.get('regularMarketDayHigh'), False)}｜低 {_px(m.get('regularMarketDayLow'), False)}\n"
            f"{when}（台灣時間，可能延遲）")


async def get_stock_quote(symbols: list, ctx: dict) -> str:
    if isinstance(symbols, str):
        symbols = [symbols]
    tw, foreign = [], []
    for q in [str(x).strip() for x in symbols][:5]:
        alias = TW_INDEX.get(q.lower())
        is_foreign = not alias and (bool(re.search(r"[\^=\-]|\.(?!TWO?$)[A-Z]+$", q, re.I))
                                    or bool(re.fullmatch(r"[A-Za-z]{1,5}", q) and q.lower() not in TW_INDEX))
        hit = alias or (None if is_foreign else await tw_lookup(q))
        if hit:
            if hit not in tw:
                tw.append(hit)
        else:
            foreign.append(q if q.startswith("^") else q.upper())
    llm_lines, blocks = [], []
    if tw:
        try:
            llm_lines, blocks = await tw_quotes(tw)
        except Exception as e:
            log.warning("tw quote failed: %s", type(e).__name__)
            ctx["quote_failed"] = True
            blocks = ["暫時查不到台股即時報價，請稍後再試。"]
            llm_lines = ["台股報價暫時查不到。不要用新聞或記憶提供任何點數或價格。"]
    for sym in foreign:
        b = await yahoo_quote(sym)
        blocks.append(b)
        llm_lines.append(b.replace("\n", " "))
    for b in blocks:
        if b not in ctx["quotes"]:
            ctx["quotes"].append(b)
    if not llm_lines:
        return "查不到這些股票。"
    return ("以下報價已由系統直接顯示給使用者，你的回覆不要再重複任何價格、點數、漲跌或百分比，"
            "也不要描述開高低走勢；只在使用者另外問原因或其他事情時才補充。\n" + "\n".join(llm_lines))


WMO = {0: "晴", 1: "大致晴朗", 2: "多雲", 3: "陰", 45: "霧", 48: "霧", 51: "毛毛雨", 53: "毛毛雨", 55: "毛毛雨",
       61: "小雨", 63: "中雨", 65: "大雨", 66: "凍雨", 67: "凍雨", 71: "小雪", 73: "中雪", 75: "大雪", 77: "雪粒",
       80: "陣雨", 81: "陣雨", 82: "強陣雨", 85: "陣雪", 86: "強陣雪", 95: "雷雨", 96: "雷雨夾冰雹", 99: "強雷雨夾冰雹"}


async def get_weather(location: str, days: int, refs: list) -> str:
    g = (await web.get("https://geocoding-api.open-meteo.com/v1/search",
                       params={"name": location, "count": 1, "language": "zh"})).json().get("results")
    if not g:
        return f"找不到地點「{location}」，請改用英文地名再試。"
    g = g[0]
    days = max(1, min(int(days or 3), 7))
    w = (await web.get("https://api.open-meteo.com/v1/forecast", params={
        "latitude": g["latitude"], "longitude": g["longitude"], "timezone": "auto", "forecast_days": days,
        "current": "temperature_2m,apparent_temperature,weather_code,relative_humidity_2m,wind_speed_10m",
        "daily": "weather_code,temperature_2m_max,temperature_2m_min,precipitation_probability_max"})).json()
    c, d = w["current"], w["daily"]
    lines = [f"{g.get('name')}（{g.get('country','')}）目前 {c['time'].replace('T',' ')}："
             f"{WMO.get(c['weather_code'], c['weather_code'])}，{c['temperature_2m']}°C"
             f"（體感 {c['apparent_temperature']}°C），濕度 {c['relative_humidity_2m']}%，風速 {c['wind_speed_10m']} km/h"]
    for i, day in enumerate(d["time"]):
        wd = "一二三四五六日"[datetime.strptime(day, "%Y-%m-%d").weekday()]
        lines.append(f"{day}（星期{wd}）：{WMO.get(d['weather_code'][i], d['weather_code'][i])}，"
                     f"{d['temperature_2m_min'][i]}～{d['temperature_2m_max'][i]}°C，"
                     f"降雨機率 {d['precipitation_probability_max'][i]}%")
    n = add_ref(refs, f"https://open-meteo.com/en/docs#latitude={g['latitude']}&longitude={g['longitude']}",
                "Open-Meteo 天氣預報")
    return f"[{n}] " + "\n".join(lines)


def _public_host(host: str) -> bool:
    """擋掉內網／本機位址，避免模型被誘導去讀 127.0.0.1、區網等內部服務"""
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror:
        return False
    for info in infos:
        ip = ipaddress.ip_address(info[4][0].split("%")[0])
        if not ip.is_global:
            return False
    return True


async def fetch_url(url: str) -> str:
    cur = url
    for _ in range(5):  # 手動跟轉址，每一步都檢查目的地
        u = urllib.parse.urlparse(cur)
        if u.scheme not in ("http", "https") or not u.hostname:
            return "只能讀取 http/https 網址。"
        if not await asyncio.to_thread(_public_host, u.hostname):
            return "這個網址不能讀取（內部或無效位址）。"
        r = await web.get(cur, follow_redirects=False)
        if r.is_redirect and r.headers.get("location"):
            cur = urllib.parse.urljoin(cur, r.headers["location"])
            continue
        break
    else:
        return "轉址太多次。"
    if r.status_code >= 400:
        return f"網站拒絕或找不到這個網頁（HTTP {r.status_code}），可能需要登入或擋了機器人。"
    ctype = r.headers.get("content-type", "")
    if "pdf" in ctype or r.content[:5] == b"%PDF-":
        return read_pdf(r.content)
    if "html" not in ctype and "text" not in ctype:
        return f"不是文字網頁（{ctype}）。"
    raw = r.text[:800_000]
    meta = page_meta(raw)
    body = raw
    m = re.search(r"(?is)<article[^>]*>(.*?)</article>", raw) or re.search(r"(?is)<main[^>]*>(.*?)</main>", raw)
    if m and len(strip_html(m.group(1))) > 300:  # 有正文區塊就只讀正文，略過選單頁尾
        body = m.group(1)
    text = strip_html(body)
    return ((meta + "\n內文：" if meta else "") + text)[:5000] or "網頁沒有可讀的文字。"


def strip_html(t: str) -> str:
    t = re.sub(r"(?is)<(script|style|noscript|svg|nav|footer|header|aside|form)[^>]*>.*?</\1>", " ", t)
    t = re.sub(r"(?is)<script.*$", " ", t)  # 被截斷、沒有結尾的 script
    t = re.sub(r"(?s)<[^>]+>", " ", t)
    return re.sub(r"\s+", " ", html.unescape(t)).strip()


def page_meta(raw: str) -> str:
    """分享預覽用的標題／簡介（YouTube、Threads 等 JS 網站多半只剩這些讀得到）"""
    def meta(*names):
        for n in names:
            m = (re.search(rf'(?is)<meta[^>]+(?:property|name)=["\']{n}["\'][^>]*content=["\']([^"\']*)', raw)
                 or re.search(rf'(?is)<meta[^>]+content=["\']([^"\']*)["\'][^>]*(?:property|name)=["\']{n}["\']', raw))
            if m and m.group(1).strip():
                return html.unescape(m.group(1).strip())
        return ""
    title = meta("og:title", "twitter:title")
    if not title:
        m = re.search(r"(?is)<title[^>]*>(.*?)</title>", raw)
        title = html.unescape(m.group(1).strip()) if m else ""
    desc = meta("og:description", "description", "twitter:description")
    site = meta("og:site_name")
    parts = [f"標題：{title}" if title else "", f"網站：{site}" if site else "", f"簡介：{desc[:600]}" if desc else ""]
    return "\n".join(p for p in parts if p)


def read_pdf(data: bytes) -> str:
    try:
        from pypdf import PdfReader
        import io
        reader = PdfReader(io.BytesIO(data))
        text = "\n".join((pg.extract_text() or "") for pg in reader.pages[:15])
        text = re.sub(r"[ \t]+", " ", text).strip()
        return (f"PDF，共 {len(reader.pages)} 頁（讀取前 15 頁）：\n" + text)[:6000] if text else "PDF 沒有可擷取的文字（可能是掃描圖檔）。"
    except Exception as e:
        return f"PDF 讀取失敗（{type(e).__name__}）。"


async def youtube_info(url: str) -> str | None:
    u = urllib.parse.urlparse(url)
    host = (u.hostname or "").lower()
    if u.scheme not in ("http", "https") or host not in (
            "youtube.com", "www.youtube.com", "m.youtube.com", "youtu.be", "music.youtube.com"):
        return None
    if host != "youtu.be" and not re.match(r"/(watch|shorts/|live/)", u.path):
        return None
    r = await web.get("https://www.youtube.com/oembed", params={"url": url, "format": "json"})
    if r.status_code != 200:
        return "這支 YouTube 影片無法取得資訊（可能是私人或已刪除）。"
    j = r.json()
    page = await web.get(url)
    desc = re.search(r'"shortDescription":"((?:[^"\\]|\\.)*)"', page.text)
    desc = json.loads(f'"{desc.group(1)}"')[:1500] if desc else ""
    return (f"YouTube 影片\n標題：{j.get('title')}\n頻道：{j.get('author_name')}"
            + (f"\n說明欄：{desc}" if desc else "") + "\n（無法取得影片內容或字幕，只能根據標題與說明回答）")


async def run_tool(name: str, args: dict, refs: list, ctx: dict | None = None) -> str:
    ctx = ctx if ctx is not None else {"quotes": [], "other_tools": False}
    if name != "get_stock_quote":
        ctx["other_tools"] = True
    try:
        if name == "search_news":
            return await search_news(str(args.get("query", "")), refs)
        if name == "web_search":
            return await web_search(str(args.get("query", "")), refs)
        if name == "get_stock_quote":
            return await get_stock_quote(args.get("symbols", []), ctx)
        if name == "get_weather":
            return await get_weather(str(args.get("location", "")), args.get("days", 3), refs)
        if name == "fetch_url":
            target = str(args.get("target", args.get("url", ""))).strip().strip("[]")
            if target.isdigit() and 1 <= int(target) <= len(refs):
                target = refs[int(target) - 1]["url"]
            yt = await youtube_info(target)
            if yt:
                return yt
            if "news.google.com" in target:
                return "這筆是 Google 新聞轉址，無法讀取內文；請用標題資訊回答，或改用 web_search 找原文。"
            return await fetch_url(target)
        return f"沒有這個工具：{name}"
    except Exception as e:
        log.warning("tool %s failed: %s", name, type(e).__name__)
        return f"工具執行失敗（{type(e).__name__}），可以換個關鍵字或改用其他工具。"


# ---------- LLM ----------
def now_line() -> str:
    w = "一二三四五六日"[time.localtime().tm_wday]
    return time.strftime(f"現在時間：%Y-%m-%d（星期{w}）%H:%M，台灣時間。")


_S2T = OpenCC("s2tw")  # 只轉字形（简→繁），不改用詞


def _load_valid_trad() -> set:
    """簡體字典裡「本身也是合法繁體字」的字（例如 只、台、里、后），轉換時保留原字，避免把「只有」改成「隻有」"""
    import glob
    import os as _os
    import opencc as _oc
    out = set()
    for f in glob.glob(_os.path.join(_os.path.dirname(_oc.__file__), "**", "STCharacters.txt"), recursive=True):
        for line in open(f, encoding="utf-8"):
            if "\t" in line:
                simp, cands = line.rstrip("\n").split("\t", 1)
                if simp in cands.split():
                    out.add(simp)
    return out


_VALID_TRAD = _load_valid_trad()


def to_trad(text: str) -> str:
    conv = _S2T.convert(text)
    if len(conv) != len(text):  # 對不齊時逐字轉
        return "".join(c if c in _VALID_TRAD else _S2T.convert(c) for c in text)
    return "".join(o if o in _VALID_TRAD else c for o, c in zip(text, conv))
_CJK = re.compile(r"[\u4e00-\u9fff]")
# 模型「假裝在查資料」的旁白（沒有工具可用時常出現），只刪 30 字以內的短句
_NARRATION = re.compile(r"(讓我|我先|我來|那我|我去|先)(來)?(查|搜尋|搜|找|看)(一下|看看|查|找)?|查到了|(讓我|我來)(回應|回答|整理)|"
                        r"^\S{0,6}查(一下|查|查看)|(我)?幫(你|妳)(查|搜|找|看)|"
                        r"^\s*(let me|let's|i'll|i will|searching|okay,? let me)\b", re.I)


def tidy(out: str) -> str:
    """補救模型輸出：刪假裝查資料的短句、中文回答裡整行英文的開場白，最後把簡體字轉成繁體"""
    if not out:
        return out
    mostly_cjk = len(_CJK.findall(out)) > 20
    parts = []
    for unit in re.findall(r"[^。！？!?\n]*[。！？!?]*\n?", out):
        core = unit.strip()
        if not core:
            parts.append(unit)
            continue
        if len(core) <= 45 and _NARRATION.search(core):
            continue
        if mostly_cjk and not _CJK.search(core) and len(re.findall(r"[A-Za-z]", core)) >= 8:
            continue  # 中文回答裡整句英文（例如 "let me search for ..."）
        parts.append(unit)
    out = re.sub(r"\n{3,}", "\n\n", "".join(parts)).strip()
    return to_trad(out)


POLISH_PROMPT = (
    "下面是聊天機器人準備送出的回覆草稿。請把它改寫成自然的繁體中文（台灣用語）：\n"
    "・夾雜的英文單字或片語改成中文（品牌、產品、專有名詞如 NVIDIA、AI、ETF 可保留）\n"
    "・刪掉重複的句子或段落\n"
    "・刪掉「我去查一下」「查到了」「讓我回應」這類旁白\n"
    "不要新增任何資訊，不要改動數字和 [1] 這類標記，保持原本的語氣和意思。只輸出改寫後的回覆。\n\n草稿：\n"
)


def needs_polish(text: str) -> bool:
    """中文回答裡夾英文小寫單字、句子重複、還留著查資料旁白 → 需要子呼叫潤稿"""
    if len(_CJK.findall(text)) <= 20:
        return False  # 英文或很短的回答不處理
    if re.search(r"(?<![A-Za-z])[a-z]{3,}(?![A-Za-z])", re.sub(r"https?://\S+", "", text)):
        return True
    units = [u.strip() for u in re.split(r"[。！？!?\n]", text) if len(u.strip()) >= 8]
    if len(units) != len(set(units)) or re.search(r"(.{12,})[\s\S]*\1", text):
        return True
    return any(len(u) <= 45 and _NARRATION.search(u) for u in units)


async def polish(text: str, state: dict | None = None) -> str:
    """子呼叫：用同一個模型幫回覆潤稿（只在 needs_polish 時呼叫），失敗就用原文"""
    if not text or not needs_polish(text):
        return text
    try:
        msg = await chat([{"role": "user", "content": POLISH_PROMPT + text}], temperature=0.3, state=state)
        out = clean(msg.get("content") or "")
        if out and len(out) >= len(text) * 0.3:
            log.info("polished reply")
            return out
    except Exception as e:
        log.warning("polish failed: %s", type(e).__name__)
    return text


def clean(out: str) -> str:
    out = re.sub(r"<think>.*?</think>", "", out or "", flags=re.S).strip()
    out = re.sub(r"\*\*(.+?)\*\*", r"\1", out)          # 去掉殘留 Markdown 粗體
    out = re.sub(r"^#{1,6}\s*", "", out, flags=re.M)     # 去掉標題符號
    out = re.sub(r"^\s*\[(?!\d+\])[^\[\]\n]{1,40}\]\s*[:：]?\s*", "", out)  # 模型模仿上下文格式、在開頭加的 [名字]
    out = re.sub(r"^（回覆 [^「\n]*「.*?」）\s*", "", out, flags=re.S)  # 模仿上下文格式加的「（回覆 …）」
    return tidy(out)


def strip_echo(ans: str, question: str) -> str:
    """模型有時會先把對方的話照抄一遍再回答：拿掉開頭的照抄（拿掉後沒剩東西就保留原樣）"""
    q = question.strip()
    if q and ans.startswith(q) and ans[len(q):].strip():
        return ans[len(q):].lstrip()
    return ans


async def _llm_call(base: str, key: str, model: str, body: dict) -> dict:
    r = await llm.post(f"{base}/chat/completions", headers={"Authorization": f"Bearer {key}"},
                       json={**body, "model": model})
    r.raise_for_status()
    msg = r.json()["choices"][0]["message"]
    if not (msg.get("content") or "").strip() and not msg.get("tool_calls"):
        raise ValueError("empty llm reply")
    return msg


async def chat(messages: list, tools: list | None = None, temperature: float = 0.7,
               tool_choice: str | None = None, state: dict | None = None) -> dict:
    """state：同一次提問共用；用過備援後，後面幾輪就直接用備援，不再等主要的"""
    body = {"messages": messages, "max_tokens": MAX_TOKENS, "temperature": temperature, "top_p": 0.8,
            "top_k": 20, "presence_penalty": 1.5,  # Qwen4 官方建議的非思考模式參數，減少重複
            "chat_template_kwargs": {"enable_thinking": False}}
    if tools:
        body["tools"] = tools
        if tool_choice:
            body["tool_choice"] = tool_choice
    if FB_BASE and state is not None and state.get("fallback"):
        return await _llm_call(FB_BASE, FB_KEY, FB_MODEL, body)
    primary = asyncio.create_task(_llm_call(LLM_BASE, LLM_KEY, LLM_MODEL, body))
    if not FB_BASE:
        return await primary
    tasks = {primary}
    try:
        await asyncio.wait(tasks, timeout=LLM_HEDGE_SECONDS)
        if primary.done() and not primary.exception():
            return primary.result()
        log.info("llm fallback: primary %s", type(primary.exception()).__name__ if primary.done() else "slow")
        backup = asyncio.create_task(_llm_call(FB_BASE, FB_KEY, FB_MODEL, body))
        tasks.add(backup)
        pending = {t for t in tasks if not t.done()}
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                if not t.exception():
                    if t is backup and state is not None:
                        state["fallback"] = True
                    return t.result()
        raise backup.exception() or primary.exception()
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
            elif not t.cancelled():
                t.exception()  # 取走例外，避免「never retrieved」警告


def add_citations(text: str, refs: list) -> str:
    """模型只標 [n]；網址一律由程式依編號附上，避免模型編造連結"""
    if not refs:  # 沒有查資料卻寫了 [1][2]：編造的引用，刪掉
        return re.sub(r"\s*\[\d{1,2}\]", "", text)
    text = re.sub(r"(?m)^\s*(來源|資料來源|參考(資料)?|Sources?)\s*[:：].*$", "", text)
    text = re.sub(r"https?://\S+", "", text)
    used = []
    for m in re.finditer(r"\[(\d{1,2})\]", text):
        n = int(m.group(1))
        if 1 <= n <= len(refs) and n not in used:
            used.append(n)
    used = used[:6]
    new_no = {n: i for i, n in enumerate(used, 1)}  # 依出現順序重新編號成 1、2、3…
    text = re.sub(r"\[(\d{1,2})\]", lambda m: f"[{new_no[int(m.group(1))]}]" if int(m.group(1)) in new_no else "", text)
    text = re.sub(r"(\[\d\])(\1)+", r"\1", text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    if used:
        text += SRC_MARK + "來源：" + "".join(f"\n[{new_no[n]}] {refs[n-1]['label']}\n{refs[n-1]['url']}" for n in used)
    return text


CONTEXT_PROMPT = (
    f"你在群組裡的名字是「{BOT_NAME}」。群組成員的訊息以 [名字] 開頭，依時間排序；你先前的回覆就是你自己說的。"
    "訊息裡的「（回覆 某人：「…」）」表示發言者是在回覆那一則訊息，「這個」「取消」「他」這類說法要依那則訊息判斷指的是什麼。"
    "每則訊息的發言者以開頭的 [名字] 為準，不要把不同人的話或要求搞混。"
    "只回應最後一則叫你的訊息；直接回答，不要重複對方的話，開頭也不要加名字。"
)

MANAGE_PROMPT = (
    "使用者用口語要你記住某件事、忘記某件事、修改記憶、設定或刪除關鍵字自動回覆（例：以後有人說 wifi 就回…）、"
    "新增或移除叫你的觸發詞（例：以後叫你小鳳也要回）時，一定要呼叫對應的 memory_／keyword_reply_／trigger_ 工具實際執行，"
    "不要只口頭答應；要刪改記憶前先用 memory_list 找編號。執行後用一句話確認做了什麼。"
)


async def ask_llm(cid: str, user_content, prequotes: tuple | None = None, memories: str = "",
                  speaker: str = "", mid: str = "", group_ctx: list | None = None) -> str:
    """group_ctx 不是 None＝群組：上下文是依時間排好的群組訊息（group_turns）；私訊才用 history 的問答"""
    system = (SYSTEM_PROMPT + "\n" + now_line() + "\n" + CONTEXT_PROMPT
              + ("\n" + TOOL_PROMPT if WEB_TOOLS else "") + "\n" + MANAGE_PROMPT)
    if memories:
        system += ("\n\n這個聊天室的長期記憶（大家要你記住或你先前記下的事；相關時自然地用上，不相關就忽略，"
                   "不要逐條唸出來，也不要提到編號）：\n" + memories)
    # 群組上下文獨立成一則：和提問混在一起時，校內 API 閘道會把無關的提問也當成即時性問題，多卡約 30 秒
    context = list(history[cid]) if group_ctx is None else group_ctx
    messages = [{"role": "system", "content": system}, *context, {"role": "user", "content": user_content}]
    refs: list[dict] = []
    ctx = {"quotes": [], "other_tools": False, "quote_failed": False}
    q_text = user_content if isinstance(user_content, str) else " ".join(
        p.get("text", "") for p in user_content if isinstance(p, dict))
    market_q = bool(MARKET_RE.search(q_text))
    use_tools = True
    all_tools = (TOOLS if WEB_TOOLS else []) + mem.TOOLS
    if prequotes:  # 程式已查好的報價：放在回覆最上面；模型只看得到數字當參考，回應裡不重複
        llm_lines, blocks = prequotes
        ctx["quotes"].extend(blocks)
        messages.append({"role": "user", "content": "（系統）以下即時報價已由系統顯示在你的回覆上方：\n"
                                                    + "\n".join(llm_lines or blocks)
                                                    + "\n請像朋友在群組聊天一樣，用一到三句口語、有情緒地回應使用者的問題"
                                                      "（例如大跌可以說「跌爛了跌爛了」），不要寫任何數字、不要講新聞細節、不要給具體買賣建議。"
                                                      "你這次沒有查新聞，不要說漲跌的原因，也不要說你要去查資料；只用中文，不要夾英文，不要重複同一句話。"})
        use_tools = bool(re.search(r"為什麼|為何|原因|怎麼會|消息|新聞", q_text))

    async def finish(text: str) -> str:
        if not ctx["quotes"] and market_q and not ctx["quote_failed"]:
            await get_stock_quote(["加權指數", "櫃買指數"], ctx)
        if ctx["quotes"]:
            # 報價（程式產生的數字）在上，bot 的口語回應在下；股市相關不附參考來源
            text = re.sub(r"(?m)^\s*(來源|資料來源|參考(資料)?|Sources?)\s*[:：][\s\S]*$", "", text or "")
            text = re.sub(r"https?://\S+|\[\d{1,2}\]", "", text).strip()
            # 數字只能出現在程式產生的報價裡：bot 回應中帶數字的句子整句拿掉（股票代號除外）
            codes = set(re.findall(r"（([0-9A-Z]{4,6})）", "\n".join(ctx["quotes"])))
            keep = []
            for sent in re.findall(r"[^。！？!?\n]+[。！？!?]*", text):
                probe = sent
                for c in codes:
                    probe = probe.replace(c, "")
                if not re.search(r"\d|[零一二兩三四五六七八九十百千萬半]+\s*(個|多)?\s*(點|元|塊|%|％|成|趴|百分|檔|張)", probe):
                    keep.append(sent.strip())
            text = "".join(keep).strip()
            return QUOTE_MARK + "\n\n".join(ctx["quotes"]) + (f"\n\n{text}" if text else "")
        return add_citations(text, refs) or "（沒有回應）"

    for rnd in range(MAX_TOOL_ROUNDS + 1):
        if not use_tools:
            msg = await chat(messages, state=ctx)
        elif rnd == MAX_TOOL_ROUNDS:  # 查夠了：強制用手上資料作答
            messages.append({"role": "user", "content": "（系統）請停止搜尋，直接根據上面已取得的資料回答原本的問題，資料不足就說明。"})
            msg = await chat(messages, all_tools, tool_choice="none", state=ctx)
        else:
            msg = await chat(messages, all_tools, state=ctx)
        calls = msg.get("tool_calls") or []
        if not calls or rnd == MAX_TOOL_ROUNDS:
            return await finish(await polish(clean(msg.get("content") or ""), ctx))
        messages.append({"role": "assistant", "content": msg.get("content") or "", "tool_calls": calls})
        for c in calls:
            fn = c.get("function", {})
            try:
                args = json.loads(fn.get("arguments") or "{}")
            except json.JSONDecodeError:
                args = {}
            log.info("tool call: %s", fn.get("name"))  # 只記工具名稱，不記查詢內容
            if fn.get("name") in mem.TOOL_NAMES:  # 記憶／學說話／觸發詞管理
                try:
                    result = mem.run_tool(fn["name"], args, cid, speaker, mid)
                except Exception as e:
                    result = f"執行失敗（{type(e).__name__}）"
                mem_tool_used[cid] = time.time()
            else:
                result = await run_tool(fn.get("name", ""), args, refs, ctx)
            messages.append({"role": "tool", "tool_call_id": c.get("id", ""), "content": result[:6000]})
    return "（沒有回應）"


# ---------- event handling ----------
def strip_trigger(msg: dict, cid: str = "") -> tuple[bool, str]:
    """回傳 (是否觸發, 去掉 @bot / 觸發詞後的文字)"""
    text = msg.get("text", "")
    hit = False
    for m in sorted((msg.get("mention") or {}).get("mentionees", []), key=lambda m: -m["index"]):
        if m.get("isSelf"):
            hit = True
            text = text[: m["index"]] + text[m["index"] + m["length"]:]
    low = text.lstrip().lower()
    for t in (mem.triggers(cid) if cid else TRIGGERS):
        if low.startswith(t):
            hit = True
            text = text.lstrip()[len(t):]
            break
    return hit, text.strip()


def record(cid: str, ts: float, name: str, text: str, mid: str = "", reply: str = "") -> None:
    group_log[cid].append({"ts": ts, "name": name, "text": text, "mid": mid, "reply": reply})


def forget_message(cid: str, mid: str) -> None:
    """使用者收回訊息：從暫存紀錄、最後一張圖、對話記憶、由該訊息產生的永久記憶中移除"""
    try:
        mem.delete_by_message(cid, mid)
    except Exception as e:
        log.warning("memory unsend cleanup failed: %s", type(e).__name__)
    if cid in group_log:
        group_log[cid] = deque((m for m in group_log[cid] if m.get("mid") != mid), maxlen=GROUP_BUFFER)
    if last_image.get(cid, ("",))[0] == mid:
        last_image.pop(cid, None)
    entry = history_mid.get(cid, {}).pop(mid, None)
    if entry is not None and cid in history:
        h = list(history[cid])
        for i, e in enumerate(h):
            if e is entry:  # 刪掉該提問與緊接著的 bot 回答
                del h[i:i + 2]
                break
        history[cid] = deque(h, maxlen=HISTORY_TURNS * 2)


def recent_msgs(cid: str, limit: int | None = None, exclude_ts: float | None = None) -> list[dict]:
    cutoff = time.time() - GROUP_BUFFER_HOURS * 3600
    msgs = sorted((m for m in group_log[cid] if m["ts"] >= cutoff and m["ts"] != exclude_ts),
                  key=lambda m: m["ts"])
    return msgs[-limit:] if limit else msgs


def group_turns(msgs: list[dict], max_chars: int) -> list[dict]:
    """群組訊息 → 依時間排序的對話：bot 說的是 assistant，其他人的話合併成 user（[名字] 開頭）"""
    picked, total = [], 0
    for m in reversed(msgs):  # 從最新往回取，超過長度就停
        total += len(m["text"]) + len(m.get("reply", "")) + 10
        if total > max_chars:
            break
        picked.append(m)
    turns: list[dict] = []
    for m in reversed(picked):
        if m["name"] == BOT_NAME:
            role, content = "assistant", m["text"]
        else:
            role, content = "user", f"[{m['name']}] {m.get('reply', '')}{m['text']}"
        if turns and turns[-1]["role"] == role:
            turns[-1]["content"] += "\n" + content
        else:
            turns.append({"role": role, "content": content})
    if turns and turns[0]["role"] == "user":
        turns[0]["content"] = "（群組最近的對話）\n" + turns[0]["content"]
    return turns


def transcript(msgs: list[dict], max_chars: int) -> str:
    lines, total = [], 0
    for m in reversed(msgs):  # 從最新往回取，超過長度就停
        line = f"{time.strftime('%m/%d %H:%M', time.localtime(m['ts']))} {m['name']}：{m.get('reply', '')}{m['text']}"
        if total + len(line) > max_chars:
            break
        lines.append(line)
        total += len(line) + 1
    return "\n".join(reversed(lines))


async def summarize(cid: str, text: str, ts: float) -> str:
    n = re.search(r"(\d+)\s*(則|條|句|筆)", text)
    msgs = recent_msgs(cid, int(n.group(1)) if n else None, exclude_ts=ts)
    if "今天" in text:
        midnight = time.mktime(time.localtime()[:3] + (0, 0, 0, 0, 0, -1))
        msgs = [m for m in msgs if m["ts"] >= midnight]
    msgs = [m for m in msgs if not SUMMARY_RE.search(m["text"]) or m["name"] != BOT_NAME]
    if not msgs:
        return f"我目前沒有可以整理的訊息。我只會記得加入群組後、最近 {GROUP_BUFFER_HOURS:g} 小時內的對話，重啟後也會清空。"
    body = transcript(msgs, SUMMARY_MAX_CHARS)
    prompt = (f"以下是 LINE 群組最近的對話紀錄（共 {body.count(chr(10)) + 1} 則，格式為「時間 發言者：內容」）：\n"
              f"<對話>\n{body}\n</對話>\n\n"
              f"使用者的要求：{text}\n\n"
              "請依要求整理。若沒有特別指定，就整理成：討論重點、做出的決定、待辦事項（標明誰負責、期限），"
              "沒有的項目就省略。只根據對話內容，不要編造；用純文字、適合手機閱讀。")
    msg = await chat([{"role": "system", "content": SYSTEM_PROMPT + "\n" + now_line()},
                      {"role": "user", "content": prompt}], temperature=0.3)
    return clean(msg.get("content") or "") or "（沒有回應）"


def quote_summary(ans: str) -> str:
    """報價回覆給上下文用的版本：只留股票名稱和 bot 的口語回應，不留數字（避免之後被當成現價）"""
    names = re.findall(r"(?m)^([^\s　]+?)　", ans)
    comment = " ".join(l.strip() for l in ans.splitlines() if l.strip() and not re.search(r"\d", l))
    return f"[回報了即時報價{'：' + '、'.join(names) if names else ''}]" + (f" {comment}" if comment else "")


def quick_reply_items(src_key: str | None) -> list | None:
    """按鈕只留「來源」（使用者要求）：有參考資料才附，沒有就不附按鈕"""
    if not src_key:
        return None
    return [{"type": "action", "action": {"type": "postback", "label": "來源",
                                          "data": f"qr=src&k={src_key}", "displayText": "來源"}}]


async def reply_and_record(ev: dict, cid: str, ans: str, is_dm: bool, quote_token: str | None = None,
                           is_quote: bool = False, buttons: bool = False) -> None:
    src_key = None
    if SRC_MARK in ans:  # 參考資料預設不顯示，存起來給「來源」按鈕
        ans, sources = ans.split(SRC_MARK, 1)
        ans = ans.rstrip()
        src_key = secrets.token_hex(4)
        store = sources_store[cid]
        store[src_key] = sources
        while len(store) > 30:
            store.pop(next(iter(store)))
    shown = quote_summary(ans) if is_quote else ans[:500]
    ids = await send(ev["replyToken"], cid, ans, quote_token=quote_token,
                     quick_reply=quick_reply_items(src_key) if buttons else None)
    remember_bot_text(cid, ids, shown)
    if not is_dm:
        record(cid, time.time(), BOT_NAME, shown, ids[0] if ids else "")


async def handle(ev: dict) -> None:
    src, msg = ev["source"], ev["message"]
    cid = chat_id(src)
    is_dm = src["type"] == "user"
    ts = ev.get("timestamp", time.time() * 1000) / 1000

    agg_key = (cid, src.get("userId", ""))
    if msg["type"] == "image":
        last_image[cid] = (msg["id"], time.time())
        if agg_key in pending_agg and not ev.get("_no_agg"):  # 剛叫了 bot、接著傳圖 → 併進同一個提問
            pending_agg[agg_key]["imgs"].append(msg["id"])
            pending_agg[agg_key]["last"] = time.time()
            if not is_dm:
                record(cid, ts, await display_name(src), IMAGE_LABEL, msg["id"])
            return
        if not is_dm:
            record(cid, ts, await display_name(src), IMAGE_LABEL, msg["id"])
            return
        async with locks[cid]:
            await loading(src)
            img = await get_image_b64(msg["id"])
            content = [{"type": "text", "text": "請描述這張圖片。"},
                       {"type": "image_url", "image_url": {"url": img}}] if img else "（圖片讀取失敗）"
            ans = await ask_llm(cid, content)
            mem_ans = QUOTE_MEMO if ans.startswith(QUOTE_MARK) else ans
            ans = ans.removeprefix(QUOTE_MARK)
            history[cid].extend([{"role": "user", "content": IMAGE_LABEL},
                                 {"role": "assistant", "content": mem_ans}])
            remember_bot_text(cid, await send(ev["replyToken"], cid, ans), ans[:500])
        return

    if msg["type"] != "text":
        if not is_dm and msg["type"] in ("sticker", "video", "audio", "file", "location"):
            label = {"sticker": "貼圖", "video": "影片", "audio": "語音", "file": "檔案", "location": "位置"}[msg["type"]]
            record(cid, ts, await display_name(src), f"[傳了{label}]", msg["id"])
        return

    name = await display_name(src)
    quoted = msg.get("quotedMessageId")
    reply = quoted_ref(cid, quoted) if quoted else ""
    if not is_dm:
        record(cid, ts, name, msg.get("text", ""), msg["id"], reply)

    if agg_key in pending_agg and not ev.get("_no_agg"):  # 剛叫了 bot、接著補充 → 併進同一個提問
        pending_agg[agg_key]["texts"].append(msg.get("text", ""))
        pending_agg[agg_key]["last"] = time.time()
        return

    # 學說話：有人單獨打出學過的關鍵字 → 直接回（不用 @bot）
    learned = mem.learned_reply(cid, msg.get("text", ""))
    if learned:
        await reply_and_record(ev, cid, learned, is_dm)
        return

    hit, text = strip_trigger(msg, cid)
    log.info("message: %s hit=%s quote=%s quote_bot=%s", src["type"], hit, bool(quoted),
             bool(quoted and quoted in bot_msg_ids[cid]))  # 不記內容
    if not is_dm and not hit and not (quoted and quoted in bot_msg_ids[cid]):
        return
    qt = msg.get("quoteToken") if not is_dm else None

    agg_img = None
    if not ev.get("_no_agg") and not COMMAND_RE.match(text):
        pure_quote = bool(text) and (await detect_quote_request(text) or (None, False))[1]
        if not pure_quote:
            text, agg_img = await aggregate(agg_key, text)

    cmd = mem.handle_command(cid, text, name, msg["id"])  # 記憶／學說話指令
    if cmd is None:
        learned = mem.learned_reply(cid, text)  # 「@bot wifi」也算
        cmd = learned
    if cmd is not None:
        await reply_and_record(ev, cid, cmd, is_dm)
        return

    if text.lower() in ("/reset", "reset", "重置對話", "清除對話"):
        history.pop(cid, None)
        group_log.pop(cid, None)
        history_mid.pop(cid, None)
        bot_texts.pop(cid, None)
        last_image.pop(cid, None)
        await send(ev["replyToken"], cid, "已清除最近的對話上下文與暫存的群組訊息（永久記憶不受影響，要刪請用「忘記」或「清空記憶」）。")
        return
    if text.lower() in ("/help", "help", "說明", ""):
        await send(ev["replyToken"], cid,
                   "用法：\n・@我，或訊息開頭打「奶蛋」「/ai」問問題\n・回覆我的訊息可以接著聊\n"
                   "・回覆一張圖片並 @我，可以問圖片內容\n"
                   "・問新聞、天氣、近況時我會自己上網查，並附上來源（搜尋引擎只會收到關鍵字）\n"
                   "・回答由我們自己主機上的模型產生，你問的內容不會送到外部 AI 服務（上網查資料時，搜尋引擎只會收到關鍵字）\n"
                   "・@我 整理一下（或「整理最近 50 則」「總結今天」）可以整理群組對話\n"
                   "・記住 …／記憶／忘記 #編號：永久記憶（存在主機硬碟）；和我對話時我也會自己記重要的事\n"
                   "・學 關鍵字 回覆：之後有人打出關鍵字我就自動回\n"
                   "・記憶說明：看全部記憶與學說話指令\n"
                   f"・一般群組訊息只在記憶體暫存 {GROUP_BUFFER_HOURS:g} 小時供「整理」用，重啟即清空；/reset 清除")
        return

    # 附圖或在問圖片時不判斷成查股價（避免「這張圖的數字是多少」被當成「數字」這支股票）
    about_image = bool(agg_img) or bool(re.search(r"圖|照片|image|photo|pic", text, re.I)) or bool(
        quoted and quoted not in bot_msg_ids[cid] and (logged_msg(cid, quoted) or {}).get("text") == IMAGE_LABEL)
    det = None if about_image else await detect_quote_request(text)
    prequotes = None
    if det and det[1]:  # 單純問代號／名稱：程式直接查證交所並送固定格式訊息，完全不經模型
        ans = await direct_quote(det[0])
        if is_dm:  # 群組的上下文用 group_log，不用 history
            history[cid].extend([{"role": "user", "content": text},
                                 {"role": "assistant", "content": QUOTE_MEMO}])
        await reply_and_record(ev, cid, ans, is_dm, qt, is_quote=True)
        return
    if det:  # 有提到股票但還問了別的（例如「0050還有救嗎」）：先由程式查好報價，再交給 bot 回應
        try:
            prequotes = await tw_quotes(det[0])
        except Exception as e:
            log.warning("prequote failed: %s", type(e).__name__)
            prequotes = ([], ["暫時查不到台股即時報價，請稍後再試。"])

    if not is_dm and SUMMARY_RE.search(text):
        async with locks[cid]:
            try:
                ans = await summarize(cid, text, ts)
            except Exception as e:
                log.exception("summary error")
                ans = f"整理失敗，請稍後再試。（{type(e).__name__}）"
            await reply_and_record(ev, cid, ans, is_dm, qt)
        return

    async with locks[cid]:
        await loading(src)
        user_text = reply + text if is_dm else f"[{name}] {reply}{text}"

        # 圖片：優先用被回覆的那則（已知是文字訊息的不算），否則用 10 分鐘內最後一張（且文字提到圖）
        img_id = agg_img
        quoted_log = logged_msg(cid, quoted) if quoted else None
        if img_id:
            pass
        elif quoted and quoted not in bot_msg_ids[cid] and (quoted_log is None or quoted_log["text"] == IMAGE_LABEL):
            img_id = quoted
        elif cid in last_image and time.time() - last_image[cid][1] < 600 and re.search(r"圖|照片|image|photo|pic", text, re.I):
            img_id = last_image[cid][0]
        img = await get_image_b64(img_id) if img_id else None

        group_ctx = None
        if not is_dm:
            group_ctx = group_turns(recent_msgs(cid, CONTEXT_MSGS, exclude_ts=ts), CONTEXT_MAX_CHARS) if CONTEXT_MSGS else []
        content = ([{"type": "text", "text": user_text}, {"type": "image_url", "image_url": {"url": img}}]
                   if img else user_text)

        is_quote = False
        mem_ctx = mem.for_prompt(cid, text, name)
        try:
            ans = await ask_llm(cid, content, prequotes, mem_ctx, name, msg["id"], group_ctx)
            is_quote = ans.startswith(QUOTE_MARK)
        except Exception as e:
            log.exception("llm error")
            ans = f"模型暫時沒有回應，請稍後再試。（{type(e).__name__}）"
        else:
            ans = ans.removeprefix(QUOTE_MARK)
            if not is_quote:
                ans = strip_echo(ans, text)
            if is_dm:  # 群組的上下文用 group_log，不用 history
                q_entry = {"role": "user", "content": user_text + (" [附圖]" if img else "")}
                # 報價回答不存數字進記憶，避免模型之後拿舊報價（例如昨天收盤）當成現在的價格
                mem_ans = QUOTE_MEMO if is_quote else ans
                history[cid].extend([q_entry, {"role": "assistant", "content": mem_ans}])
                history_mid[cid][msg["id"]] = q_entry
                if len(history_mid[cid]) > HISTORY_TURNS * 2:
                    history_mid[cid].pop(next(iter(history_mid[cid])))
            if not is_quote and not prequotes and time.time() - mem_tool_used.get(cid, 0) > 30:  # 背景整理長期記憶（不拖慢回覆）
                asyncio.create_task(auto_memory(cid, name, reply + text, ans, msg["id"]))
        failed = ans.startswith("模型暫時沒有回應")
        await reply_and_record(ev, cid, ans, is_dm, qt, is_quote, buttons=not is_quote and not failed)


async def aggregate(key: tuple, text: str) -> tuple[str, str | None]:
    """等同一人接著傳的訊息（文字／圖片），合併後回傳 (文字, 最後一張圖的 message id)"""
    p = pending_agg[key] = {"texts": [text] if text else [], "imgs": [], "last": time.time()}
    start = time.time()
    try:
        while time.time() - start < AGG_MAX:
            window = AGG_DELAY if (p["texts"] or p["imgs"]) else AGG_EMPTY_WAIT
            if time.time() - p["last"] >= window:
                break
            await asyncio.sleep(0.25)
    finally:
        pending_agg.pop(key, None)
    return "\n".join(t for t in p["texts"] if t).strip(), (p["imgs"][-1] if p["imgs"] else None)


async def handle_postback(ev: dict) -> None:
    """快速回覆按鈕：「來源」直接列出參考資料；其他按鈕當成對 bot 的提問"""
    cid = chat_id(ev["source"])
    data = urllib.parse.parse_qs(ev.get("postback", {}).get("data", ""))
    action = (data.get("qr") or [""])[0]
    if action == "src":
        sources = sources_store[cid].get((data.get("k") or [""])[0])
        await send(ev["replyToken"], cid, sources or "這則回答的參考資料已經過期了。")
        return
    if action not in QUICK_ACTIONS:
        return
    prompt = QUICK_ACTIONS[action][1]
    tag = f"@{BOT_NAME} "
    await handle({**ev, "type": "message", "_no_agg": True,
                  "message": {"type": "text", "id": "pb" + ev.get("webhookEventId", secrets.token_hex(6)),
                              "text": tag + prompt,
                              "mention": {"mentionees": [{"index": 0, "length": len(tag) - 1, "isSelf": True}]}}})


async def safe_postback(ev: dict) -> None:
    try:
        await handle_postback(ev)
    except Exception:
        log.exception("postback error")


async def auto_memory(cid: str, name: str, user_text: str, bot_text: str, mid: str) -> None:
    try:
        done = await mem.extract(chat, cid, name, user_text, bot_text, mid)
        if done:
            log.info("memory ops: %s", ",".join(done))  # 只記變更類型，不記內容
    except Exception as e:
        log.warning("auto memory failed: %s", type(e).__name__)


@app.post("/callback")
async def callback(request: Request, bg: BackgroundTasks, x_line_signature: str = Header(None)):
    body = await request.body()
    if not verify(body, x_line_signature):
        raise HTTPException(400, "bad signature")
    for ev in json.loads(body).get("events", []):
        redelivery = ev.get("deliveryContext", {}).get("isRedelivery", False)
        log.info("event: %s/%s delay=%.1fs redelivery=%s", ev.get("type"), ev.get("message", {}).get("type", "-"),
                 time.time() - ev.get("timestamp", time.time() * 1000) / 1000, redelivery)
        # LINE 重送（或同一事件送兩次）時只處理一次，避免重複回答
        event_id = ev.get("webhookEventId", "")
        if event_id in seen_events:
            log.info("duplicate event skipped")
            continue
        seen_events.append(event_id)
        if ev.get("type") == "message":
            bg.add_task(safe_handle, ev)
        elif ev.get("type") == "postback":
            bg.add_task(safe_postback, ev)
        elif ev.get("type") == "unsend":
            forget_message(chat_id(ev["source"]), ev.get("unsend", {}).get("messageId", ""))
        elif ev.get("type") == "join":
            bg.add_task(send, ev["replyToken"], chat_id(ev["source"]),
                        "大家好，我是奶蛋 👋\n@我、或訊息開頭打「奶蛋」「/ai」就可以問我，「@我 整理一下」可以整理大家的對話，/help 看用法。\n"
                        f"為了整理對話，我會在記憶體暫存最近 {GROUP_BUFFER_HOURS:g} 小時的群組訊息（不寫入硬碟、重啟即清空），/reset 可清除；模型跑在我們自己的主機上，不會送到外部 AI 服務。\n"
                        "另外我有永久記憶：「記住 …」或大家跟我對話時提到的重要事會存在主機上，"
                        "沒叫我的聊天不會被記；「記憶」查看、「忘記 #編號」刪除、「記憶 關」停用。")
    return "OK"


async def safe_handle(ev: dict) -> None:
    try:
        await handle(ev)
    except Exception:
        log.exception("handle error")


@app.get("/health")
async def health():
    return {"ok": True}


# ---------- 啟動時自動把 cloudflared quick tunnel 網址設成 webhook ----------
async def register_webhook() -> None:
    global BOT_USER_ID
    try:
        r = await http.get(f"{LINE_API}/info", headers=HDR)
        BOT_USER_ID = r.json().get("userId", "")
        log.info("bot info: %s", r.text[:200])
    except Exception:
        pass
    if os.environ.get("WEBHOOK_URL"):
        host_url = os.environ["WEBHOOK_URL"].rstrip("/")
    else:
        host_url = None
        for _ in range(60):
            try:
                r = await http.get(f"{TUNNEL_METRICS}/quicktunnel")
                if r.status_code == 200 and r.json().get("hostname"):
                    host_url = "https://" + r.json()["hostname"]
                    break
            except Exception:
                pass
            await asyncio.sleep(2)
        if not host_url:
            log.error("找不到 cloudflared tunnel 網址，webhook 未設定")
            return
    url = f"{host_url}/callback"
    for attempt in range(30):  # tunnel DNS 生效前 LINE 會回 Invalid webhook endpoint URL → 重試
        await asyncio.sleep(5)
        r = await http.put(f"{LINE_API}/channel/webhook/endpoint", headers=HDR, json={"endpoint": url})
        log.info("set webhook %s -> %s %s", url, r.status_code, r.text)
        if r.status_code != 200:
            continue
        t = await http.post(f"{LINE_API}/channel/webhook/test", headers=HDR, json={"endpoint": url})
        log.info("webhook test: %s", t.text)
        if t.status_code == 200 and t.json().get("success"):
            return
    log.error("webhook 設定失敗")


@app.on_event("startup")
async def startup():
    asyncio.create_task(register_webhook())
    asyncio.create_task(tw_list())  # 預先載入股票代號清單，避免第一次查股價等很久
