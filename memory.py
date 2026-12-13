"""永久記憶與學說話（SQLite，存在 /app/data/memory.db）

記憶
- 手動：「記住 …」一定存
- 自動：大家跟 bot 對話後，背景讓模型判斷有沒有值得長期記住的事（mem0 式 新增／更新／刪除／不記）
- 沒叫 bot 的一般聊天不會被記
- 任何人都能查看、修改、刪除；清空要二次確認；可用「記憶 關」停用自動與使用
- 使用者收回訊息時，由該訊息產生的記憶一併刪除
學說話
- 「學 關鍵字 回覆」之後，群組有人單獨打出該關鍵字就自動回覆（不用 @bot）
"""
import json
import os
import re
import sqlite3
import time

DB_FILE = os.environ.get("MEMORY_DB", "/app/data/memory.db")
MAX_INJECT_CHARS = int(os.environ.get("MEMORY_INJECT_CHARS", "2500"))

_db = sqlite3.connect(DB_FILE, check_same_thread=False, isolation_level=None)
_db.row_factory = sqlite3.Row
_db.executescript("""
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS memories (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id TEXT NOT NULL,
    content TEXT NOT NULL,
    about TEXT DEFAULT '',          -- 關於誰（顯示名稱）；空字串＝群組共同的事
    source TEXT NOT NULL,           -- manual / auto
    source_mid TEXT DEFAULT '',     -- 來源訊息 id（收回時一併刪除）
    created_by TEXT DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mem_chat ON memories(chat_id);
CREATE TABLE IF NOT EXISTS learned (
    chat_id TEXT NOT NULL,
    keyword TEXT NOT NULL,
    reply TEXT NOT NULL,
    created_by TEXT DEFAULT '',
    created_at REAL NOT NULL,
    PRIMARY KEY (chat_id, keyword)
);
CREATE TABLE IF NOT EXISTS triggers (
    chat_id TEXT NOT NULL,
    word TEXT NOT NULL,
    PRIMARY KEY (chat_id, word)
);
CREATE TABLE IF NOT EXISTS trig_init (chat_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS settings (
    chat_id TEXT PRIMARY KEY,
    memory_on INTEGER NOT NULL DEFAULT 1
);
""")

_pending_clear: dict[str, float] = {}  # chat_id -> 要求清空的時間（2 分鐘內確認）


# ---------- 記憶 ----------
def enabled(cid: str) -> bool:
    r = _db.execute("SELECT memory_on FROM settings WHERE chat_id=?", (cid,)).fetchone()
    return True if r is None else bool(r["memory_on"])


def set_enabled(cid: str, on: bool) -> None:
    _db.execute("INSERT INTO settings(chat_id, memory_on) VALUES(?,?) "
                "ON CONFLICT(chat_id) DO UPDATE SET memory_on=excluded.memory_on", (cid, int(on)))


def add(cid: str, content: str, about: str, source: str, by: str, mid: str = "") -> int:
    now = time.time()
    cur = _db.execute("INSERT INTO memories(chat_id, content, about, source, source_mid, created_by, created_at, updated_at)"
                      " VALUES(?,?,?,?,?,?,?,?)", (cid, content.strip()[:300], about, source, mid, by, now, now))
    return cur.lastrowid


def update(cid: str, mem_id: int, content: str, mid: str = "") -> bool:
    cur = _db.execute("UPDATE memories SET content=?, updated_at=?, source_mid=CASE WHEN ?='' THEN source_mid ELSE ? END"
                      " WHERE id=? AND chat_id=?", (content.strip()[:300], time.time(), mid, mid, mem_id, cid))
    return cur.rowcount > 0


def delete(cid: str, ids: list[int]) -> int:
    if not ids:
        return 0
    q = ",".join("?" * len(ids))
    return _db.execute(f"DELETE FROM memories WHERE chat_id=? AND id IN ({q})", (cid, *ids)).rowcount


def delete_by_message(cid: str, mid: str) -> int:
    return _db.execute("DELETE FROM memories WHERE chat_id=? AND source_mid=?", (cid, mid)).rowcount if mid else 0


def clear(cid: str) -> int:
    return _db.execute("DELETE FROM memories WHERE chat_id=?", (cid,)).rowcount


def all_memories(cid: str) -> list[sqlite3.Row]:
    return _db.execute("SELECT * FROM memories WHERE chat_id=? ORDER BY id", (cid,)).fetchall()


def numbering(cid: str) -> tuple[dict, dict]:
    """每個聊天室各自從 #1 連續編號（依建立順序）；刪掉一筆後面自動遞補。回傳 (內部id→編號, 編號→內部id)"""
    rows = all_memories(cid)
    id2n = {r["id"]: i + 1 for i, r in enumerate(rows)}
    return id2n, {n: i for i, n in id2n.items()}


def ids_from_nums(cid: str, nums) -> list[int]:
    n2id = numbering(cid)[1]
    return [n2id[int(n)] for n in nums if str(n).isdigit() and int(n) in n2id]


def search(cid: str, keyword: str) -> list[sqlite3.Row]:
    kw = f"%{keyword}%"
    return _db.execute("SELECT * FROM memories WHERE chat_id=? AND (content LIKE ? OR about LIKE ?) ORDER BY id",
                       (cid, kw, kw)).fetchall()


def _bigrams(s: str) -> set:
    s = re.sub(r"\s+", "", s.lower())
    return {s[i:i + 2] for i in range(len(s) - 1)}


def for_prompt(cid: str, question: str, speaker: str = "") -> str:
    """回答時給模型參考的記憶：全部放得下就全放，否則挑和問題、發言者最相關的"""
    if not enabled(cid):
        return ""
    rows = all_memories(cid)
    if not rows:
        return ""
    lines = [f"#{i + 1} " + (f"（關於{r['about']}）" if r["about"] else "") + r["content"] for i, r in enumerate(rows)]
    if sum(len(x) + 1 for x in lines) > MAX_INJECT_CHARS:
        q = _bigrams(question + speaker)
        scored = sorted(zip(rows, lines), key=lambda x: (
            -(len(q & _bigrams(x[0]["content"] + x[0]["about"])) + (3 if speaker and x[0]["about"] == speaker else 0)),
            -x[0]["updated_at"]))
        picked, total = [], 0
        for r, line in scored:
            if total + len(line) > MAX_INJECT_CHARS:
                break
            picked.append((r["id"], line))
            total += len(line) + 1
        lines = [line for _, line in sorted(picked)]
    return "\n".join(lines)


def fmt_list(rows: list[sqlite3.Row]) -> str:
    id2n = numbering(rows[0]["chat_id"])[0] if rows else {}
    out = []
    for r in rows:
        tag = "自動" if r["source"] == "auto" else (r["created_by"] or "手動")
        about = f"［{r['about']}］" if r["about"] else ""
        out.append(f"#{id2n.get(r['id'], '?')} {about}{r['content']}（{tag}）")
    return "\n".join(out)


# ---------- 自動記憶（mem0 式） ----------
EXTRACT_PROMPT = """你是群組聊天機器人的「長期記憶整理員」。根據下面這一輪對話，決定要不要更新長期記憶。

只記「之後還會用得到、相對穩定」的事：
- 成員的個人資訊與偏好（例如：住哪裡、不吃辣、生日、職業、喜歡的球隊），只記他自己主動說的
- 群組的約定、計畫、決定、固定活動（記下日期）
- 成員明確要求 bot 以後怎麼做（例如：以後叫我阿明）
不要記：問題本身、閒聊、情緒、一次性的事、bot 自己的回答內容、新聞、股價、天氣、任何密碼或帳號以外的敏感資料推測。
也不要記「設定關鍵字自動回覆」「新增或移除觸發詞」「要你記住／忘記某事」這類對 bot 下的指令本身（系統已另外處理）。
不確定就不要記。

現有記憶（#編號 內容）：
{existing}

這一輪對話：
{speaker}：{user}
bot：{bot}

用 JSON 回答，格式：{{"ops": [ ... ]}}，每個 op 是下列其中一種：
{{"op": "add", "content": "完整一句話，主詞寫名字", "about": "這件事是關於誰的名字，群組共同的事填空字串"}}
{{"op": "update", "id": 編號, "content": "更新後的完整內容"}}   ← 新資訊和既有記憶是同一件事但有變化時
{{"op": "delete", "id": 編號}}   ← 新資訊明確推翻既有記憶時
沒有要變更就回 {{"ops": []}}。只輸出 JSON。"""


async def extract(chat_fn, cid: str, speaker: str, user_text: str, bot_text: str, mid: str) -> list[str]:
    """chat_fn(messages, temperature=...) -> message dict；回傳實際做了哪些變更（給 log 用的類型）"""
    if not enabled(cid) or len(user_text.strip()) < 4:
        return []
    rows = all_memories(cid)
    n2id = {i + 1: r["id"] for i, r in enumerate(rows)}
    existing = "\n".join(f"#{i + 1} " + (f"（關於{r['about']}）" if r["about"] else "") + r["content"]
                         for i, r in list(enumerate(rows))[-80:]) or "（無）"
    msg = await chat_fn([{"role": "user", "content": EXTRACT_PROMPT.format(
        existing=existing, speaker=speaker or "使用者", user=user_text[:800], bot=bot_text[:600])}], temperature=0.1)
    raw = (msg.get("content") or "").strip()
    m = re.search(r"\{.*\}", raw, re.S)
    if not m:
        return []
    try:
        ops = json.loads(m.group(0)).get("ops", [])
    except (ValueError, AttributeError):
        return []
    real = lambda v: n2id.get(int(v)) if str(v).isdigit() else None  # 模型用的是編號，換回內部 id
    done = []
    for op in ops[:5]:
        kind = op.get("op")
        if kind == "add" and op.get("content"):
            add(cid, op["content"], str(op.get("about") or ""), "auto", speaker, mid)
            done.append("add")
        elif kind == "update" and real(op.get("id")) and op.get("content"):
            update(cid, real(op["id"]), op["content"], mid)
            done.append("update")
        elif kind == "delete" and real(op.get("id")):
            delete(cid, [real(op["id"])])
            done.append("delete")
    return done


# ---------- 學說話 ----------
def learn(cid: str, keyword: str, reply: str, by: str) -> None:
    _db.execute("INSERT INTO learned(chat_id, keyword, reply, created_by, created_at) VALUES(?,?,?,?,?) "
                "ON CONFLICT(chat_id, keyword) DO UPDATE SET reply=excluded.reply, created_by=excluded.created_by,"
                " created_at=excluded.created_at", (cid, keyword.strip().lower()[:30], reply.strip()[:1000], by, time.time()))


def unlearn(cid: str, keyword: str) -> bool:
    return _db.execute("DELETE FROM learned WHERE chat_id=? AND keyword=?", (cid, keyword.strip().lower())).rowcount > 0


def learned_reply(cid: str, text: str) -> str | None:
    r = _db.execute("SELECT reply FROM learned WHERE chat_id=? AND keyword=?", (cid, text.strip().lower())).fetchone()
    return r["reply"] if r else None


def learned_list(cid: str) -> list[sqlite3.Row]:
    return _db.execute("SELECT * FROM learned WHERE chat_id=? ORDER BY keyword", (cid,)).fetchall()


# ---------- 觸發詞（每個聊天室各自一份；沒設定過就用預設） ----------
DEFAULT_TRIGGERS = [t.strip().lower() for t in os.environ.get("TRIGGERS", "/ai").split(",") if t.strip()]
_trig_init: set[str] = set()


def triggers(cid: str) -> list[str]:
    if cid not in _trig_init:
        rows = _db.execute("SELECT word FROM triggers WHERE chat_id=?", (cid,)).fetchall()
        if not rows and not _db.execute("SELECT 1 FROM trig_init WHERE chat_id=?", (cid,)).fetchone():
            for w in DEFAULT_TRIGGERS:
                _db.execute("INSERT OR IGNORE INTO triggers(chat_id, word) VALUES(?,?)", (cid, w))
            _db.execute("INSERT OR IGNORE INTO trig_init(chat_id) VALUES(?)", (cid,))
        _trig_init.add(cid)
    return [r["word"] for r in _db.execute("SELECT word FROM triggers WHERE chat_id=? ORDER BY length(word) DESC", (cid,))]


def add_trigger(cid: str, word: str) -> str:
    w = word.strip().lower()
    if len(w) < 2:
        return "觸發詞至少要兩個字，避免一般聊天一直叫到我。"
    if len(w) > 12:
        return "觸發詞太長了（最多 12 個字）。"
    triggers(cid)
    _db.execute("INSERT OR IGNORE INTO triggers(chat_id, word) VALUES(?,?)", (cid, w))
    return f"好，之後訊息開頭是「{w}」也會叫到我。目前觸發詞：" + "、".join(triggers(cid))


def remove_trigger(cid: str, word: str) -> str:
    triggers(cid)
    n = _db.execute("DELETE FROM triggers WHERE chat_id=? AND word=?", (cid, word.strip().lower())).rowcount
    left = triggers(cid)
    if not n:
        return f"「{word}」本來就不是觸發詞。目前觸發詞：" + ("、".join(left) or "（無）")
    return f"已移除「{word}」。目前觸發詞：" + ("、".join(left) or "（無，只能 @我 或回覆我的訊息）")


def trigger_list_text(cid: str) -> str:
    t = triggers(cid)
    return ("目前觸發詞（訊息開頭打這些就會叫到我）：" + "、".join(t) if t else "目前沒有觸發詞。") + \
        "\n另外 @我 或回覆我的訊息一定有效。新增：「新增觸發詞 小鳳」，移除：「移除觸發詞 小鳳」。"


# ---------- 指令 ----------
HELP = ("記憶指令（都要 @我 或用「鳳梨」「/ai」開頭）：\n"
        "・記住 內容（例：記住 我不吃辣、記住 每週五聚餐）\n"
        "・記憶：列出全部　・我的記憶：只看關於你的\n"
        "・忘記 #3（可多個 #3 #5）或 忘記 關鍵字\n"
        "・修改 #3 新內容\n"
        "・清空記憶（需再說一次「確認清空」）\n"
        "・記憶 關／記憶 開：停用或啟用記憶\n"
        "學說話：\n"
        "・學 關鍵字 回覆內容（之後有人單獨打出關鍵字我就自動回）\n"
        "・不學 關鍵字　・學過什麼：列出全部\n"
        "觸發詞：\n"
        "・觸發詞：列出　・新增觸發詞 小鳳　・移除觸發詞 小鳳\n"
        "以上也都可以直接用講的，例如「以後有人說 wifi 就回密碼是 xxx」「以後叫你小鳳也要回」「我不吃辣那件事忘了吧」")


def handle_command(cid: str, text: str, name: str, mid: str) -> str | None:
    """記憶／學說話指令；不是指令就回 None"""
    t = text.strip()
    tl = t.lower()

    if tl in ("記憶說明", "記憶 說明", "記憶help", "/memory help"):
        return HELP
    if tl in ("記憶", "記憶列表", "/memory", "/memories", "你記得什麼", "你記得什麼？"):
        rows = all_memories(cid)
        state = "" if enabled(cid) else "（記憶功能目前關閉）\n"
        return state + (fmt_list(rows) if rows else "目前沒有任何記憶。用「記住 …」新增，或直接跟我聊，我會自己記重要的事。")
    if tl in ("我的記憶", "關於我的記憶"):
        rows = [r for r in all_memories(cid) if r["about"] == name or (name and name in r["content"])]
        return fmt_list(rows) if rows else "我目前沒有關於你的記憶。"
    if tl in ("記憶 關", "記憶關", "關閉記憶", "/memory off"):
        set_enabled(cid, False)
        return "已關閉記憶：我不會再自動記事，回答時也不會參考記憶（已存的記憶保留，「記憶 開」恢復）。"
    if tl in ("記憶 開", "記憶開", "開啟記憶", "/memory on"):
        set_enabled(cid, True)
        return "已開啟記憶。"
    if tl in ("清空記憶", "清除所有記憶", "/memory clear"):
        _pending_clear[cid] = time.time()
        return f"確定要清空這個聊天室的全部 {len(all_memories(cid))} 筆記憶嗎？2 分鐘內回「確認清空」才會執行。"
    if tl in ("確認清空", "確認清空記憶"):
        if time.time() - _pending_clear.pop(cid, 0) < 120:
            return f"已清空 {clear(cid)} 筆記憶。"
        return "沒有待確認的清空要求，請先說「清空記憶」。"

    # 學說話的「不學／忘記關鍵字」要先判斷，避免被下面的「忘記」吃掉
    m = re.match(r"^(?:不學|忘記關鍵字|/unlearn)\s+(\S+)$", t)
    if m:
        return f"好，不會再回「{m.group(1)}」了。" if unlearn(cid, m.group(1)) else f"我沒學過「{m.group(1)}」。"

    m = re.match(r"^(?:記住|/remember)\s*[:：,，]?\s*(.+)$", t, re.S)
    if m:
        content = m.group(1).strip()
        about = ""
        if re.match(r"^我(?!們)", content) and name:
            about = name
            content = name + content[1:]
        mem_id = add(cid, content, about, "manual", name, mid)
        note = "" if enabled(cid) else "\n（記憶功能目前關閉，回答時不會用到，「記憶 開」可恢復）"
        return f"記住了 #{numbering(cid)[0][mem_id]}：{content}{note}"

    m = re.match(r"^(?:忘記|忘掉|刪除記憶|/forget)\s*(.+)$", t)
    if m:
        arg = m.group(1).strip()
        ids = ids_from_nums(cid, re.findall(r"#?(\d+)", arg)) if re.fullmatch(r"(#?\d+[\s,，、]*)+", arg) else []
        if ids:
            n = delete(cid, ids)
            return f"已刪除 {n} 筆記憶（後面的編號已往前遞補）。" if n else "找不到這些編號的記憶，用「記憶」看編號。"
        rows = search(cid, arg)
        if not rows:
            return f"找不到和「{arg}」有關的記憶。"
        if len(rows) == 1:
            num = numbering(cid)[0][rows[0]["id"]]
            delete(cid, [rows[0]["id"]])
            return f"已刪除 #{num}：{rows[0]['content']}（後面的編號已往前遞補）"
        return "有好幾筆符合，請用編號指定要刪哪一筆（例如「忘記 #3」）：\n" + fmt_list(rows)

    m = re.match(r"^(?:修改|更正|改)\s*#(\d+)\s*[:：,，]?\s*(.+)$", t, re.S)  # 必須有 #，避免「改5點集合」誤觸
    if m:
        target = ids_from_nums(cid, [m.group(1)])
        ok = bool(target) and update(cid, target[0], m.group(2).strip())
        return f"已修改 #{m.group(1)}：{m.group(2).strip()}" if ok else "找不到這個編號的記憶，用「記憶」看編號。"

    # 觸發詞
    if tl in ("觸發詞", "觸發詞列表", "關鍵字", "叫你的方式", "/triggers"):
        return trigger_list_text(cid)
    m = re.match(r"^(?:新增觸發詞|加觸發詞|增加觸發詞|/trigger add)\s*[:：]?\s*(\S+)$", t)
    if m:
        return add_trigger(cid, m.group(1))
    m = re.match(r"^(?:移除觸發詞|刪除觸發詞|刪觸發詞|/trigger del)\s*[:：]?\s*(\S+)$", t)
    if m:
        return remove_trigger(cid, m.group(1))

    # 學說話
    if tl in ("學過什麼", "學說話列表", "學了什麼", "學說話", "關鍵字回覆", "/learned"):
        rows = learned_list(cid)
        return ("\n".join(f"・{r['keyword']} → {r['reply'][:40]}" for r in rows)
                if rows else "還沒學過任何關鍵字。用「學 關鍵字 回覆」教我。")
    m = re.match(r"^(?:學|/learn)\s+(\S+)\s+(.+)$", t, re.S)
    if m:
        learn(cid, m.group(1), m.group(2), name)
        return f"學會了！之後有人打「{m.group(1)}」我就回：{m.group(2).strip()[:60]}"
    return None


# ---------- 給模型用的工具（自然語言管理） ----------
TOOLS = [
    {"type": "function", "function": {
        "name": "memory_add", "description": "把一件事存進這個聊天室的永久記憶（使用者要你記住某件事時用）。",
        "parameters": {"type": "object", "properties": {
            "content": {"type": "string", "description": "完整一句話，主詞寫名字，例如「小明不吃辣」"},
            "about": {"type": "string", "description": "關於誰（名字），群組共同的事填空字串"}},
            "required": ["content"]}}},
    {"type": "function", "function": {
        "name": "memory_list", "description": "列出這個聊天室的全部永久記憶（含編號），要刪改前先用它找編號。",
        "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {
        "name": "memory_update", "description": "修改某筆永久記憶。",
        "parameters": {"type": "object", "properties": {
            "id": {"type": "integer"}, "content": {"type": "string"}}, "required": ["id", "content"]}}},
    {"type": "function", "function": {
        "name": "memory_delete", "description": "刪除永久記憶（使用者要你忘記某件事時用）。",
        "parameters": {"type": "object", "properties": {
            "ids": {"type": "array", "items": {"type": "integer"}}}, "required": ["ids"]}}},
    {"type": "function", "function": {
        "name": "keyword_reply_set",
        "description": "設定關鍵字自動回覆：之後群組有人單獨打出這個關鍵字，就自動回覆指定內容（例：以後有人說 wifi 就回密碼）。",
        "parameters": {"type": "object", "properties": {
            "keyword": {"type": "string"}, "reply": {"type": "string"}}, "required": ["keyword", "reply"]}}},
    {"type": "function", "function": {
        "name": "keyword_reply_delete", "description": "刪除某個關鍵字自動回覆。",
        "parameters": {"type": "object", "properties": {"keyword": {"type": "string"}}, "required": ["keyword"]}}},
    {"type": "function", "function": {
        "name": "keyword_reply_list", "description": "列出全部關鍵字自動回覆。",
        "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {
        "name": "trigger_add",
        "description": "新增叫出你的觸發詞（訊息開頭是這個詞就會回應），例如使用者說「以後叫你小鳳也要回」。",
        "parameters": {"type": "object", "properties": {"word": {"type": "string"}}, "required": ["word"]}}},
    {"type": "function", "function": {
        "name": "trigger_remove", "description": "移除觸發詞。",
        "parameters": {"type": "object", "properties": {"word": {"type": "string"}}, "required": ["word"]}}},
    {"type": "function", "function": {
        "name": "trigger_list", "description": "列出目前的觸發詞。",
        "parameters": {"type": "object", "properties": {}}}},
]
TOOL_NAMES = {t["function"]["name"] for t in TOOLS}


def run_tool(name: str, args: dict, cid: str, speaker: str, mid: str) -> str:
    if name == "memory_add":
        about = str(args.get("about") or "")
        i = add(cid, str(args.get("content", "")), about, "manual", speaker, mid)
        return f"已存成記憶 #{numbering(cid)[0][i]}"
    if name == "memory_list":
        rows = all_memories(cid)
        return fmt_list(rows) if rows else "（沒有記憶）"
    if name == "memory_update":
        target = ids_from_nums(cid, [args.get("id", 0)])
        return "已修改" if target and update(cid, target[0], str(args.get("content", ""))) else "找不到這個編號"
    if name == "memory_delete":
        ids = ids_from_nums(cid, args.get("ids") or [])
        return f"已刪除 {delete(cid, ids)} 筆"
    if name == "keyword_reply_set":
        kw, rep_ = str(args.get("keyword", "")).strip(), str(args.get("reply", "")).strip()
        if not kw or not rep_:
            return "關鍵字或回覆是空的"
        learn(cid, kw, rep_, speaker)
        return f"已設定：有人打「{kw}」就回「{rep_[:60]}」"
    if name == "keyword_reply_delete":
        return "已刪除" if unlearn(cid, str(args.get("keyword", ""))) else "沒有這個關鍵字"
    if name == "keyword_reply_list":
        rows = learned_list(cid)
        return "\n".join(f"{r['keyword']} → {r['reply'][:60]}" for r in rows) or "（沒有）"
    if name == "trigger_add":
        return add_trigger(cid, str(args.get("word", "")))
    if name == "trigger_remove":
        return remove_trigger(cid, str(args.get("word", "")))
    if name == "trigger_list":
        return trigger_list_text(cid)
    return f"沒有這個工具：{name}"
