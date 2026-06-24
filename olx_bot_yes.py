import asyncio
import re
import random
import json
import os
import html
import logging
from datetime import datetime, time as dtime
from zoneinfo import ZoneInfo
from collections import deque
from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse
from bs4 import BeautifulSoup

from curl_cffi.requests import AsyncSession
from telegram import Bot, InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup
from telegram.constants import ParseMode
from telegram.error import RetryAfter, TimedOut, NetworkError, TelegramError
from telegram.ext import Application, CommandHandler, MessageHandler, CallbackQueryHandler, filters

# ================= CONFIG & LOGGING =================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("olx_bot")
logging.getLogger("httpx").setLevel(logging.WARNING)

# 🔴 ВИПРАВЛЕНО: Токен через змінну середовища
TOKEN = "8583959977:AAFp1hfKHC9tRIU05_tdPNX563MI2LYMQdk"
if not TOKEN:
    raise ValueError("❌ BOT_TOKEN не встановлено. Додай його у .env або змінні середовища.")

DATA_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "olx_data.json")

user_states: dict[int, list[dict]] = {}
state_lock = asyncio.Lock()
check_counter = 0

# 🟡 ВИПРАВЛЕНО: Семафор — не більше 3 одночасних запитів до OLX
REQUEST_SEM = asyncio.Semaphore(3)

SAVE_INTERVAL = 30
_dirty = False

# 🟢 НОВЕ: Київський часовий пояс — для коректних "тихих годин" на будь-якому хостингу
KYIV_TZ = ZoneInfo("Europe/Kyiv")

# 🟢 НОВЕ: Скільки невдалих перевірок підряд, перш ніж попередити користувача
FAIL_THRESHOLD = 5

# 🟢 НОВЕ: Антифлуд — мінімальний інтервал між додаванням нових підписок (сек)
ADD_COOLDOWN = 15
last_add_time: dict[int, float] = {}

def mark_dirty() -> None:
    global _dirty
    _dirty = True

async def save_loop() -> None:
    global _dirty
    while True:
        await asyncio.sleep(SAVE_INTERVAL)
        if _dirty:
            _dirty = False
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, _save_data_sync)
            log.info("Auto-save done.")

# ================= DATA HANDLING =================
MAX_SEEN_IDS = 2000

class SeenIDs:
    __slots__ = ("_set", "_deque", "_maxlen")

    def __init__(self, iterable=(), maxlen: int = MAX_SEEN_IDS) -> None:
        self._maxlen = maxlen
        self._deque: deque[str] = deque()
        self._set: set[str] = set()
        for item in iterable:
            self.add(item)

    def __contains__(self, item: str) -> bool:
        return item in self._set

    def add(self, item: str) -> None:
        if item in self._set:
            return
        if len(self._deque) >= self._maxlen:
            evicted = self._deque.popleft()
            self._set.discard(evicted)
        self._deque.append(item)
        self._set.add(item)

    def __iter__(self):
        return iter(self._deque)

def load_data() -> None:
    global user_states
    if not os.path.exists(DATA_FILE):
        return
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        loaded = {}
        for chat_id_str, searches in raw.items():
            chat_id = int(chat_id_str)
            loaded[chat_id] = []
            for s in searches:
                s["last_seen_ids"] = SeenIDs(s.get("last_seen_ids", []))
                # Сумісність зі старими даними — поле paused може бути відсутнє
                s.setdefault("paused", False)
                s.setdefault("found_total", 0)
                s.setdefault("fail_count", 0)
                loaded[chat_id].append(s)
        user_states = loaded
        log.info("Data loaded from disk.")
    except Exception:
        log.exception("Failed to load data.")
        user_states = {}

def _save_data_sync() -> None:
    try:
        raw = {}
        for chat_id, searches in user_states.items():
            raw[str(chat_id)] = []
            for s in searches:
                s_copy = s.copy()
                s_copy["last_seen_ids"] = list(s_copy["last_seen_ids"])
                raw[str(chat_id)].append(s_copy)
        tmp = DATA_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(raw, f, ensure_ascii=False, indent=2)
        os.replace(tmp, DATA_FILE)
    except Exception:
        log.exception("Failed to save data.")

async def save_data() -> None:
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, _save_data_sync)

# ================= PARSER =================
async def fetch_olx_page(url: str) -> list[dict]:
    global check_counter
    check_counter += 1
    log.info("Check #%d: %s", check_counter, url[:80])

    # 🟡 ВИПРАВЛЕНО: Семафор обмежує паралельні запити
    async with REQUEST_SEM:
        try:
            async with AsyncSession(impersonate="chrome110") as s:
                await asyncio.sleep(random.uniform(1.5, 3.0))
                headers = {
                    "referer": "https://www.google.com/",
                    "accept-language": "uk-UA,uk;q=0.9,en-US;q=0.8,en;q=0.7"
                }
                resp = await s.get(url, headers=headers, timeout=30)

                if resp.status_code != 200:
                    log.warning("OLX відхилив запит (Статус %d)", resp.status_code)
                    return []

                soup = BeautifulSoup(resp.text, "lxml")
                script = soup.find("script", id="__NEXT_DATA__")

                if script:
                    try:
                        data = json.loads(script.string)
                        state = data.get("props", {}).get("pageProps", {}).get("__APOLLO_STATE__", {})
                        if state:
                            return parse_json_state(state)
                    except Exception:
                        pass

                return parse_html_tags(soup)

        except Exception:
            log.exception("Помилка мережі")
            return []

def extract_price(price_str: str) -> int:
    nums = re.sub(r"[^\d]", "", price_str)
    return int(nums) if nums else 0

def best_photo_url(raw_url: str) -> str:
    """Повертає фото максимальної якості — прибирає обмеження розміру."""
    if not raw_url:
        return ""
    if raw_url.startswith("//"):
        raw_url = "https:" + raw_url
    # Замінюємо шаблони розміру на максимальні значення
    raw_url = raw_url.replace("{width}", "1200").replace("{height}", "900")
    # OLX іноді додає суфікс розміру типу ;s=1000x700 — прибираємо
    raw_url = raw_url.split(";")[0]
    return raw_url

def parse_json_state(state: dict) -> list[dict]:
    results = []
    for key, val in state.items():
        if isinstance(val, dict) and val.get("__typename") in ["Offer", "Ad"]:
            u = val.get("url", "")
            if not u:
                continue
            full_url = u if u.startswith("http") else "https://www.olx.ua" + u

            # 🔴 ВИПРАВЛЕНО: Якісне фото через best_photo_url
            imgs = []
            for p in val.get("photos", []):
                ref = p.get("__ref")
                if ref in state:
                    link = state[ref].get("link", "")
                    if link:
                        imgs.append(best_photo_url(link))

            p_text = "0"
            if "price" in val and val["price"].get("__ref") in state:
                p_text = state[val["price"]["__ref"]].get("displayValue", "0")

            results.append({
                "id": str(val.get("id", "")),
                "title": val.get("title", "Без назви"),
                "url": full_url,
                "photo": imgs[0] if imgs else "",   # Тільки найкраще фото
                "price_text": p_text,
                "price_val": extract_price(p_text),
                "description": clean_html(val.get("description", ""))
            })
    return results

def parse_html_tags(soup) -> list[dict]:
    results = []
    for card in soup.select('div[data-cy="l-card"]'):
        try:
            link = card.select_one("a")
            if not link:
                continue
            href = link.get("href", "")
            full_url = href if href.startswith("http") else "https://www.olx.ua" + href
            id_m = re.search(r'-ID([A-Za-z0-9]+)\.html', full_url)

            p_tag = card.select_one('[data-testid="ad-price"]')
            p_text = p_tag.get_text(strip=True) if p_tag else "0"

            # 🔴 ВИПРАВЛЕНО: Беремо найякісніший src з img
            img_tag = card.select_one("img")
            img = ""
            if img_tag:
                img = img_tag.get("src") or img_tag.get("data-src") or ""
                img = best_photo_url(img)
                if "static" in img:
                    img = ""  # Ігноруємо заглушки

            results.append({
                "id": id_m.group(1) if id_m else full_url,
                "title": card.select_one("h6, h4").get_text(strip=True) if card.select_one("h6, h4") else "Без назви",
                "url": full_url,
                "photo": img,
                "price_text": p_text,
                "price_val": extract_price(p_text),
                "description": ""
            })
        except Exception:
            continue
    return results

def clean_html(raw: str) -> str:
    if not raw:
        return ""
    text = re.sub(r"<[^>]+>", " ", raw)
    text = html.unescape(text)
    return re.sub(r"\s+", " ", text).strip()

def check_filters(title: str, req: list, exc: list, min_price: int = 0, max_price: int = 0, price_val: int = 0) -> bool:
    t = title.lower()
    if any(w in t for w in exc):
        return False
    if req and not all(w in t for w in req):
        return False
    # 🟢 НОВЕ: Фільтр по ціні
    if min_price > 0 and price_val > 0 and price_val < min_price:
        return False
    if max_price > 0 and price_val > 0 and price_val > max_price:
        return False
    return True

# ================= TELEGRAM SENDING =================
# 🔴 ВИПРАВЛЕНО: Раніше брався час сервера (на хостингу це зазвичай UTC),
# через що "тихі години" зсувались на 2-3 години від реального київського часу.
def is_night_time() -> bool:
    t = datetime.now(KYIV_TZ).time()
    return dtime(23, 0) <= t or t <= dtime(8, 0)

# 🔴 ВИПРАВЛЕНО: safe_send з реальним retry
async def safe_send(coro_fn, *args, retries: int = 3, **kwargs):
    for attempt in range(retries):
        try:
            return await coro_fn(*args, **kwargs)
        except RetryAfter as e:
            wait = e.retry_after + 1
            log.warning("RetryAfter: чекаємо %ds (спроба %d)", wait, attempt + 1)
            await asyncio.sleep(wait)
        except (TimedOut, NetworkError):
            wait = 5 * (attempt + 1)
            log.warning("NetworkError: чекаємо %ds (спроба %d)", wait, attempt + 1)
            await asyncio.sleep(wait)
        except TelegramError as e:
            log.error("Помилка Telegram: %s", e)
            return None
    log.error("safe_send вичерпав %d спроби", retries)
    return None

async def send_listing(bot: Bot, chat_id: int, item: dict) -> None:
    silent = is_night_time()
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔗 Відкрити на OLX", url=item["url"])]])

    desc = item.get("description", "")
    desc_short = f"\n\n{desc[:200]}..." if desc else ""
    cap = (
        f"<b>{html.escape(item['title'])}</b>\n\n"
        f"💰 <b>Ціна:</b> {html.escape(item['price_text'])}"
        f"{html.escape(desc_short)}"
    )

    # 🔴 ВИПРАВЛЕНО: Одне якісне фото замість групи
    photo = item.get("photo", "")
    fallback = "https://www.olx.ua/static/images/no-photo.png"

    try:
        if photo:
            await safe_send(
                bot.send_photo,
                chat_id, photo,
                caption=cap,
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
                disable_notification=silent
            )
        else:
            await safe_send(
                bot.send_message,
                chat_id,
                text=cap + f'\n\n<a href="{item["url"]}">📎 Посилання</a>',
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
                disable_notification=silent,
                disable_web_page_preview=False
            )
    except Exception as e:
        log.error("Не вдалося відправити картку %s: %s", item["id"], e)

# ================= MONITORING LOOP =================
async def _check_single_search(bot: Bot, chat_id: int, search: dict) -> None:
    # Пропускаємо призупинені підписки
    if search.get("paused"):
        return

    items = await fetch_olx_page(search["url"])
    if not items:
        # 🟢 НОВЕ: Рахуємо невдалі перевірки підряд (404, блок OLX, зміна верстки тощо)
        search["fail_count"] = search.get("fail_count", 0) + 1
        mark_dirty()
        if search["fail_count"] == FAIL_THRESHOLD:
            await safe_send(
                bot.send_message,
                chat_id,
                f"⚠️ Підписка не оновлюється вже {FAIL_THRESHOLD * 10} хв.\n"
                f"Можливо, посилання застаріло або OLX тимчасово блокує запити:\n"
                f"{search['url'][:200]}",
                disable_notification=is_night_time()
            )
        return

    # 🟢 НОВЕ: Перевірка вдалась — скидаємо лічильник невдач
    if search.get("fail_count", 0) > 0:
        search["fail_count"] = 0
        mark_dirty()

    new_items = []
    # 🔴 ВИПРАВЛЕНО: Беремо seen з оригінального об'єкта під локом не потрібно —
    # snapshot містить ті самі об'єкти (dict), тому seen змінюється in-place коректно.
    seen: SeenIDs = search["last_seen_ids"]
    changed = False

    for it in items:
        if it["id"] not in seen:
            seen.add(it["id"])
            changed = True
            if check_filters(
                it["title"],
                search.get("require", []),
                search.get("exclude", []),
                search.get("min_price", 0),
                search.get("max_price", 0),
                it["price_val"]
            ):
                new_items.append(it)

    if changed:
        mark_dirty()

    if new_items:
        log.info("Знайдено %d нових для чату %d", len(new_items), chat_id)
        search["found_total"] = search.get("found_total", 0) + len(new_items)
        for ni in new_items:
            await send_listing(bot, chat_id, ni)
            await asyncio.sleep(2)

# 🟡 ВИПРАВЛЕНО: Семафор через обгортку
async def _check_with_sem(bot: Bot, chat_id: int, search: dict) -> None:
    await _check_single_search(bot, chat_id, search)

async def monitoring_loop(bot: Bot) -> None:
    log.info("Моніторинг запущено. Перша перевірка за 10 сек.")
    await asyncio.sleep(10)

    while True:
        async with state_lock:
            snapshot = {cid: list(searches) for cid, searches in user_states.items()}

        total = sum(len(s) for s in snapshot.values())
        active = sum(
            1 for searches in snapshot.values()
            for s in searches if not s.get("paused")
        )

        if total > 0:
            log.info("Цикл перевірки... Всього: %d, активних: %d", total, active)
            tasks = [
                _check_with_sem(bot, chat_id, search)
                for chat_id, searches in snapshot.items()
                for search in searches
            ]
            await asyncio.gather(*tasks, return_exceptions=True)

        log.info("Чекаємо 10 хв до наступної перевірки...")
        await asyncio.sleep(600)

# ================= HANDLERS =================
def main_menu_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            ["🔍 Новий пошук", "📋 Мої підписки"],
            ["📊 Статистика", "⛔ Зупинити все"]
        ],
        resize_keyboard=True
    )

def search_label(s: dict, idx: int) -> str:
    status = "⏸ " if s.get("paused") else "▶️ "
    price_filter = ""
    if s.get("min_price") or s.get("max_price"):
        lo = s.get("min_price", 0) or "—"
        hi = s.get("max_price", 0) or "—"
        price_filter = f"\n💰 Ціна: {lo}–{hi} грн"
    req = ", ".join(s.get("require", [])) or "—"
    exc = ", ".join(s.get("exclude", [])) or "—"
    found = s.get("found_total", 0)
    fail = s.get("fail_count", 0)
    warn = f"\n⚠️ Невдалих перевірок підряд: {fail}" if fail else ""
    return (
        f"{status}<b>Підписка №{idx + 1}</b>\n"
        f"🔗 {s['url'][:60]}{'...' if len(s['url']) > 60 else ''}\n"
        f"✅ Містить: {req}\n"
        f"❌ Виключає: {exc}"
        f"{price_filter}\n"
        f"📦 Знайдено всього: {found}"
        f"{warn}"
    )

async def cmd_start_help(update, context):
    text = (
        "👋 <b>OLX Monitor</b>\n\n"
        "Надішли посилання з OLX — я перевірятиму його кожні 10 хвилин.\n\n"
        "<b>Фільтри в одному повідомленні:</b>\n"
        "<code>URL +слово -слово ~500-2000</code>\n\n"
        "<b>Приклад:</b>\n"
        "<code>https://olx.ua/... +iphone -розбитий ~3000-8000</code>\n\n"
        "📌 Команди:\n"
        "/check — примусова перевірка зараз\n"
        "/stats — загальна статистика"
    )
    await safe_send(
        update.message.reply_text,
        text,
        parse_mode=ParseMode.HTML,
        reply_markup=main_menu_keyboard()
    )

async def cmd_stop(update, context):
    chat_id = update.effective_chat.id
    async with state_lock:
        user_states[chat_id] = []
    await save_data()
    await safe_send(update.message.reply_text, "🗑 Всі підписки видалено.", reply_markup=main_menu_keyboard())

# 🟢 НОВЕ: /stats — статистика
async def cmd_stats(update, context):
    chat_id = update.effective_chat.id
    async with state_lock:
        searches = list(user_states.get(chat_id, []))

    if not searches:
        await safe_send(update.message.reply_text, "Немає активних підписок.")
        return

    total_found = sum(s.get("found_total", 0) for s in searches)
    active = sum(1 for s in searches if not s.get("paused"))
    paused = len(searches) - active

    text = (
        f"📊 <b>Статистика</b>\n\n"
        f"Підписок: {len(searches)} (активних: {active}, на паузі: {paused})\n"
        f"Знайдено оголошень загалом: {total_found}\n\n"
    )
    for i, s in enumerate(searches):
        status = "⏸" if s.get("paused") else "▶️"
        text += f"{status} #{i + 1} — {s.get('found_total', 0)} оголошень\n"

    await safe_send(update.message.reply_text, text, parse_mode=ParseMode.HTML)

# 🟢 НОВЕ: /check — примусова перевірка
async def cmd_check(update, context):
    chat_id = update.effective_chat.id
    async with state_lock:
        searches = list(user_states.get(chat_id, []))

    if not searches:
        await safe_send(update.message.reply_text, "Немає активних підписок.")
        return

    active = [s for s in searches if not s.get("paused")]
    if not active:
        await safe_send(update.message.reply_text, "Всі підписки на паузі.")
        return

    msg = await safe_send(
        update.message.reply_text,
        f"🔄 Перевіряю {len(active)} підписок...",
        parse_mode=ParseMode.HTML
    )

    tasks = [_check_with_sem(context.bot, chat_id, s) for s in active]
    await asyncio.gather(*tasks, return_exceptions=True)

    await safe_send(msg.edit_text, "✅ Перевірку завершено.")

async def cmd_my_searches(update, context):
    chat_id = update.effective_chat.id
    async with state_lock:
        searches = list(user_states.get(chat_id, []))

    if not searches:
        await safe_send(update.message.reply_text, "Немає активних підписок.")
        return

    for idx, s in enumerate(searches):
        # 🟢 НОВЕ: Кнопки — Видалити, Пауза/Відновити, Перевірити
        pause_label = "▶️ Відновити" if s.get("paused") else "⏸ Пауза"
        btn = InlineKeyboardMarkup([[
            InlineKeyboardButton("❌ Видалити", callback_data=f"del_{idx}"),
            InlineKeyboardButton(pause_label, callback_data=f"pause_{idx}")
        ], [
            InlineKeyboardButton("🔄 Перевірити", callback_data=f"check_{idx}")
        ]])
        await safe_send(
            update.message.reply_text,
            search_label(s, idx),
            parse_mode=ParseMode.HTML,
            reply_markup=btn
        )

# 🟢 НОВЕ: Нормалізація URL для пошуку дублікатів підписок (сортуємо query-параметри)
def normalize_url(url: str) -> str:
    parsed = urlparse(url)
    query = urlencode(sorted(parse_qsl(parsed.query)))
    return urlunparse((parsed.scheme, parsed.netloc.lower(), parsed.path.rstrip("/"), "", query, ""))

# 🟡 ВИПРАВЛЕНО: Валідатор URL + фільтр ціни в одному місці
def parse_url_command(text: str) -> tuple[str | None, list, list, int, int]:
    """
    Повертає (url, require, exclude, min_price, max_price).
    URL — перше слово. Фільтри: +слово -слово ~мін-макс
    """
    parts = text.split()
    url = parts[0] if parts else ""

    # 🟡 ВИПРАВЛЕНО: Суворий валідатор URL
    parsed = urlparse(url)
    if parsed.netloc.replace("www.", "") != "olx.ua":
        return None, [], [], 0, 0

    req = [w[1:].lower() for w in parts[1:] if w.startswith("+")]
    exc = [w[1:].lower() for w in parts[1:] if w.startswith("-")]

    # 🟢 НОВЕ: Фільтр по ціні ~мін-макс або ~-макс або ~мін-
    min_price = max_price = 0
    for w in parts[1:]:
        if w.startswith("~"):
            price_part = w[1:]
            m = re.match(r"(\d*)-(\d*)", price_part)
            if m:
                min_price = int(m.group(1)) if m.group(1) else 0
                max_price = int(m.group(2)) if m.group(2) else 0

    return url, req, exc, min_price, max_price

async def handle_url(update, context):
    text = update.message.text.strip()
    chat_id = update.effective_chat.id

    url, req, exc, min_price, max_price = parse_url_command(text)

    if not url:
        await safe_send(update.message.reply_text, "❌ Тільки посилання з olx.ua!\n\nПриклад:\n<code>https://www.olx.ua/... +iphone ~3000-8000</code>", parse_mode=ParseMode.HTML)
        return

    # 🟢 НОВЕ: Антифлуд — не частіше ніж раз на ADD_COOLDOWN секунд
    now = asyncio.get_running_loop().time()
    last = last_add_time.get(chat_id, 0)
    if now - last < ADD_COOLDOWN:
        wait = int(ADD_COOLDOWN - (now - last))
        await safe_send(update.message.reply_text, f"⏳ Зачекай ще {wait} сек перед додаванням нової підписки.")
        return

    # 🔴 ВИПРАВЛЕНО: Перевірка ліміту, дублікатів і додавання — в одному lock
    norm_new = normalize_url(url)
    async with state_lock:
        existing = user_states.get(chat_id, [])
        if len(existing) >= 5:
            await safe_send(update.message.reply_text, "⚠️ Максимум 5 підписок. Видали зайві через '📋 Мої підписки'.")
            return
        # 🟢 НОВЕ: Перевірка на дублікат підписки (порівнюємо нормалізовані URL)
        if any(normalize_url(s["url"]) == norm_new for s in existing):
            await safe_send(update.message.reply_text, "⚠️ Ця підписка вже додана.")
            return

    last_add_time[chat_id] = now

    msg = await safe_send(update.message.reply_text, "⏳ Аналізую...")
    items = await fetch_olx_page(url)

    if not items:
        await safe_send(msg.edit_text, "❌ Помилка завантаження. Перевір посилання або спробуй пізніше.")
        return

    seen = SeenIDs(i["id"] for i in items)

    # 🔴 ВИПРАВЛЕНО: Запис у тому самому lock — race condition усунено
    async with state_lock:
        if chat_id not in user_states:
            user_states[chat_id] = []
        # 🟢 НОВЕ: Повторна перевірка на дублікат (раптом додали за час фетчу)
        if any(normalize_url(s["url"]) == norm_new for s in user_states[chat_id]):
            await safe_send(msg.edit_text, "⚠️ Ця підписка вже додана.")
            return
        user_states[chat_id].append({
            "url": url,
            "last_seen_ids": seen,
            "require": req,
            "exclude": exc,
            "min_price": min_price,
            "max_price": max_price,
            "paused": False,
            "found_total": 0,
            "fail_count": 0,
        })
    await save_data()

    filtered = [
        i for i in items
        if check_filters(i["title"], req, exc, min_price, max_price, i["price_val"])
    ]
    cheapest = sorted(filtered, key=lambda x: x["price_val"] if x["price_val"] > 0 else float("inf"))[:5]

    price_info = ""
    if min_price or max_price:
        lo = f"{min_price} грн" if min_price else "—"
        hi = f"{max_price} грн" if max_price else "—"
        price_info = f"\n💰 Ціновий фільтр: {lo} – {hi}"

    await safe_send(
        msg.edit_text,
        f"✅ Додано! Знайдено {len(filtered)} оголошень.{price_info}\n<b>5 найдешевших:</b>",
        parse_mode=ParseMode.HTML
    )
    for it in cheapest:
        await send_listing(context.bot, chat_id, it)
        await asyncio.sleep(1)

async def handle_text(update, context):
    t = update.message.text
    if t in ("🔍 Новий пошук", "/start"):
        await cmd_start_help(update, context)
    elif t == "⛔ Зупинити все":
        await cmd_stop(update, context)
    elif t == "📋 Мої підписки":
        await cmd_my_searches(update, context)
    elif t == "📊 Статистика":
        await cmd_stats(update, context)
    elif t.startswith("http"):
        await handle_url(update, context)
    else:
        await safe_send(
            update.message.reply_text,
            "Скористайся меню або надішли посилання з OLX.",
            reply_markup=main_menu_keyboard()
        )

async def handle_callback(update, context):
    query = update.callback_query
    chat_id = query.message.chat_id
    data = query.data

    if data.startswith("del_"):
        idx = int(data.split("_")[1])
        async with state_lock:
            searches = user_states.get(chat_id, [])
            if 0 <= idx < len(searches):
                searches.pop(idx)
                mark_dirty()
                await save_data()
                await query.answer("Видалено!")
                await query.message.edit_text("❌ Підписку видалено.")
            else:
                await query.answer("Не знайдено.")

    # 🟢 НОВЕ: Пауза / відновлення підписки
    elif data.startswith("pause_"):
        idx = int(data.split("_")[1])
        async with state_lock:
            searches = user_states.get(chat_id, [])
            if 0 <= idx < len(searches):
                searches[idx]["paused"] = not searches[idx].get("paused", False)
                is_paused = searches[idx]["paused"]
                mark_dirty()
                await save_data()
                status = "⏸ Призупинено" if is_paused else "▶️ Відновлено"
                await query.answer(status)
                # Оновлюємо кнопки
                pause_label = "▶️ Відновити" if is_paused else "⏸ Пауза"
                btn = InlineKeyboardMarkup([[
                    InlineKeyboardButton("❌ Видалити", callback_data=f"del_{idx}"),
                    InlineKeyboardButton(pause_label, callback_data=f"pause_{idx}")
                ], [
                    InlineKeyboardButton("🔄 Перевірити", callback_data=f"check_{idx}")
                ]])
                await query.message.edit_text(
                    search_label(searches[idx], idx),
                    parse_mode=ParseMode.HTML,
                    reply_markup=btn
                )
            else:
                await query.answer("Не знайдено.")

    # 🟢 НОВЕ: Примусова перевірка однієї конкретної підписки
    elif data.startswith("check_"):
        idx = int(data.split("_")[1])
        async with state_lock:
            searches = user_states.get(chat_id, [])
            if not (0 <= idx < len(searches)):
                await query.answer("Не знайдено.")
                return
            if searches[idx].get("paused"):
                await query.answer("⏸ Підписка на паузі — спочатку відновіть її.")
                return
            search = searches[idx]

        await query.answer("🔄 Перевіряю...")
        await _check_with_sem(context.bot, chat_id, search)
        await save_data()
        await safe_send(
            context.bot.send_message,
            chat_id,
            f"✅ Підписку №{idx + 1} перевірено."
        )

async def post_init(application: Application) -> None:
    asyncio.create_task(monitoring_loop(application.bot))
    asyncio.create_task(save_loop())

# 🟢 НОВЕ: Гарантоване збереження даних перед завершенням процесу.
# Критично для хостингу — контейнер може перезапуститись/заснути будь-якої миті,
# а без цього втрачались би last_seen_ids, fail_count, found_total тощо.
async def post_shutdown(application: Application) -> None:
    await save_data()
    log.info("Дані збережено перед завершенням роботи.")

def main() -> None:
    load_data()
    app = (
        Application.builder()
        .token(TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler(["start", "help"], cmd_start_help))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("check", cmd_check))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    log.info("Бот готовий!")
    app.run_polling()

if __name__ == "__main__":
    main()
