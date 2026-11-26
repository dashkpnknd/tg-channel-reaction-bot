import asyncio
import html
import logging
import os
import random
import sqlite3
import sys
import time
from dataclasses import dataclass, replace
from pathlib import Path

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient, functions, types
from telethon.crypto.authkey import AuthKey
from telethon.errors import FloodWaitError
from telethon.sessions import MemorySession


load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("reactions")
DC_SERVERS = {1: "149.154.175.53", 2: "149.154.167.51", 3: "149.154.175.100", 4: "149.154.167.91", 5: "91.108.56.130"}


@dataclass(frozen=True)
class Config:
    bot_token: str
    api_id: int
    api_hash: str
    admin_id: int
    invite_hash: str
    dialoghub_db: Path
    sessions_dir: Path
    state_db: Path
    poll_seconds: int
    delay_min: float
    delay_max: float
    join_delay_min: float
    join_delay_max: float
    default_reactions: tuple[str, ...]

    @classmethod
    def from_env(cls):
        required = ("BOT_TOKEN", "API_ID", "API_HASH", "ADMIN_ID", "INVITE_HASH")
        missing = [key for key in required if not os.getenv(key)]
        if missing:
            raise RuntimeError("Missing: " + ", ".join(missing))
        return cls(
            os.environ["BOT_TOKEN"], int(os.environ["API_ID"]), os.environ["API_HASH"],
            int(os.environ["ADMIN_ID"]), os.environ["INVITE_HASH"],
            Path(os.getenv("DIALOGHUB_DB", "/opt/dialoghub/data/dialoghub.sqlite3")),
            Path(os.getenv("DIALOGHUB_SESSIONS", "/root/FULL_CRM/accounts")),
            Path(os.getenv("STATE_DB", "/opt/tg-channel-reaction-bot/data/state.sqlite3")),
            int(os.getenv("POLL_SECONDS", "30")),
            float(os.getenv("DELAY_MIN_SECONDS", "5")),
            float(os.getenv("DELAY_MAX_SECONDS", "15")),
            float(os.getenv("JOIN_DELAY_MIN_SECONDS", "110")),
            float(os.getenv("JOIN_DELAY_MAX_SECONDS", "130")),
            tuple(x.strip() for x in os.getenv("DEFAULT_REACTIONS", "👍,❤️,🔥,👏,🎉,😍").split(",") if x.strip()),
        )


class Store:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS accounts(
                name TEXT PRIMARY KEY, title TEXT NOT NULL, user_id INTEGER NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1, membership TEXT NOT NULL DEFAULT 'pending',
                channel_id INTEGER, access_hash INTEGER, premium INTEGER,
                error TEXT, updated_at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS posts(
                id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL,
                manual INTEGER NOT NULL DEFAULT 0,
                reaction_target INTEGER, completed INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS deliveries(
                post_id INTEGER NOT NULL, account_name TEXT NOT NULL, status TEXT NOT NULL,
                reactions TEXT, error TEXT, updated_at INTEGER NOT NULL,
                PRIMARY KEY(post_id,account_name));
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        """)
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(accounts)")}
        if "premium" not in columns:
            self.db.execute("ALTER TABLE accounts ADD COLUMN premium INTEGER")
        post_columns = {row[1] for row in self.db.execute("PRAGMA table_info(posts)")}
        if "manual" not in post_columns:
            self.db.execute("ALTER TABLE posts ADD COLUMN manual INTEGER NOT NULL DEFAULT 0")
        if "reaction_target" not in post_columns:
            self.db.execute("ALTER TABLE posts ADD COLUMN reaction_target INTEGER")
        if "completed" not in post_columns:
            self.db.execute("ALTER TABLE posts ADD COLUMN completed INTEGER NOT NULL DEFAULT 0")
        self.db.commit()

    def meta(self, key, default=None):
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else default

    def set_meta(self, key, value):
        self.db.execute("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))
        self.db.commit()

    def sync_accounts(self, cfg):
        source = sqlite3.connect(f"file:{cfg.dialoghub_db}?mode=ro", uri=True)
        try:
            rows = source.execute("SELECT session_name,title FROM accounts WHERE enabled=1 ORDER BY id").fetchall()
        finally:
            source.close()
        active = []
        for name, title in rows:
            path = cfg.sessions_dir / f"{name}.session"
            if not path.exists():
                log.warning("Session missing for %s", name)
                continue
            try:
                session_db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
                try:
                    user_id = session_db.execute("SELECT user_id FROM sessions LIMIT 1").fetchone()[0]
                finally:
                    session_db.close()
            except (sqlite3.Error, TypeError) as exc:
                log.warning("Session unreadable for %s: %s", name, type(exc).__name__)
                continue
            active.append(name)
            self.db.execute("""INSERT INTO accounts(name,title,user_id,updated_at) VALUES(?,?,?,?)
                ON CONFLICT(name) DO UPDATE SET title=excluded.title,user_id=excluded.user_id,
                enabled=1,updated_at=excluded.updated_at""", (name, title or name, user_id, int(time.time())))
        self.db.execute("UPDATE accounts SET enabled=0")
        if active:
            self.db.executemany("UPDATE accounts SET enabled=1 WHERE name=?", [(x,) for x in active])
        self.db.commit()

    def accounts(self, membership=None):
        if membership:
            return self.db.execute("SELECT * FROM accounts WHERE enabled=1 AND membership=? ORDER BY name", (membership,)).fetchall()
        return self.db.execute("SELECT * FROM accounts WHERE enabled=1 ORDER BY name").fetchall()

    def mark_member(self, name, chat, premium):
        self.db.execute("""UPDATE accounts SET membership='joined',channel_id=?,access_hash=?,premium=?,error=NULL,updated_at=? WHERE name=?""",
                        (chat.id, chat.access_hash, int(premium), int(time.time()), name))
        self.db.commit()

    def mark_excluded(self, name, error):
        self.db.execute("UPDATE accounts SET membership='excluded',error=?,updated_at=? WHERE name=?",
                        (error[:400], int(time.time()), name))
        self.db.commit()

    def mark_cooldown(self, name, error):
        self.db.execute("UPDATE accounts SET membership='cooldown',error=?,updated_at=? WHERE name=?",
                        (error[:400], int(time.time()), name))
        self.db.commit()

    def queue(self, post_id, manual=False):
        self.db.execute("""INSERT INTO posts(id,created_at,manual,reaction_target) VALUES(?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET manual=max(posts.manual,excluded.manual)""",
            (post_id, int(time.time()), int(manual), random.randint(15, 18)))
        self.db.commit()

    def post(self, post_id):
        return self.db.execute("SELECT * FROM posts WHERE id=?", (post_id,)).fetchone()

    def reaction_count(self, post_id):
        rows = self.db.execute(
            "SELECT reactions FROM deliveries WHERE post_id=? AND status='done'", (post_id,))
        return sum(len(row[0].split(",")) for row in rows if row[0])

    def complete_post(self, post_id):
        self.db.execute("UPDATE posts SET completed=1 WHERE id=? AND reaction_target IS NOT NULL", (post_id,))
        self.db.commit()

    def rotated_accounts(self, last_name=None):
        joined = self.accounts("joined")
        if not joined:
            return []
        if last_name is None:
            last_name = self.meta("last_used_account", "")
        start = next((i for i, row in enumerate(joined) if row["name"] > last_name), 0)
        return joined[start:] + joined[:start]

    def advance_account(self, name):
        self.set_meta("last_used_account", name)

    def pending_posts(self):
        return self.db.execute("""SELECT p.id FROM posts p WHERE p.completed=0 AND EXISTS(
            SELECT 1 FROM accounts a LEFT JOIN deliveries d
              ON d.post_id=p.id AND d.account_name=a.name
            WHERE a.enabled=1 AND a.membership='joined'
              AND d.status IS NULL)
            AND (p.manual=1 OR p.id>?) ORDER BY p.id""",
            (int(self.meta("start_from", "0")),)).fetchall()

    def delivered(self, post_id, name):
        row = self.db.execute("SELECT status FROM deliveries WHERE post_id=? AND account_name=?", (post_id, name)).fetchone()
        return row is not None

    def delivery(self, post_id, name, status, reactions="", error=""):
        self.db.execute("""INSERT INTO deliveries VALUES(?,?,?,?,?,?)
            ON CONFLICT(post_id,account_name) DO UPDATE SET status=excluded.status,
            reactions=excluded.reactions,error=excluded.error,updated_at=excluded.updated_at""",
            (post_id, name, status, reactions, error[:400], int(time.time())))
        self.db.commit()

    def summary(self):
        result = {r[0]: r[1] for r in self.db.execute("SELECT membership,count(*) FROM accounts WHERE enabled=1 GROUP BY membership")}
        result["posts"] = self.db.execute("SELECT count(*) FROM posts").fetchone()[0]
        result["done"] = self.db.execute("""SELECT count(*) FROM deliveries d
            JOIN posts p ON p.id=d.post_id WHERE d.status='done'""").fetchone()[0]
        result["errors"] = self.db.execute("""SELECT count(*) FROM deliveries d
            JOIN posts p ON p.id=d.post_id WHERE d.status='error'""").fetchone()[0]
        return result


def client_from_pyrogram(cfg: Config, name: str):
    path = cfg.sessions_dir / f"{name}.session"
    source = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        dc_id, auth_key = source.execute("SELECT dc_id,auth_key FROM sessions LIMIT 1").fetchone()
    finally:
        source.close()
    session = MemorySession()
    session.set_dc(dc_id, DC_SERVERS[dc_id], 443)
    session.auth_key = AuthKey(auth_key)
    return TelegramClient(session, cfg.api_id, cfg.api_hash, receive_updates=False, auto_reconnect=False)


def reaction_key(reaction):
    if isinstance(reaction, types.ReactionEmoji):
        return ("emoji", reaction.emoticon)
    if isinstance(reaction, types.ReactionCustomEmoji):
        return ("custom", reaction.document_id)
    return ("other", str(reaction))


def allowed_reactions(full, defaults):
    setting = full.full_chat.available_reactions
    if isinstance(setting, types.ChatReactionsSome):
        return list(setting.reactions)
    if isinstance(setting, types.ChatReactionsAll):
        return [types.ReactionEmoji(emoticon=x) for x in defaults]
    return []


def choose_reactions(options, message, max_unique, target_count):
    """Keep the user's selections and stay within the channel's unique-reaction cap."""
    counts = message.reactions.results if message.reactions else []
    existing = [x.reaction for x in counts if x.chosen_order is not None]
    if len(existing) >= target_count:
        return existing[:target_count]
    global_keys = {reaction_key(x.reaction) for x in counts}
    already_used = {reaction_key(x) for x in existing}
    available = [x for x in options if reaction_key(x) not in already_used]
    existing_global = [x for x in available if reaction_key(x) in global_keys]
    new_global = [x for x in available if reaction_key(x) not in global_keys]
    slots = max(0, max_unique - len(global_keys)) if max_unique else len(new_global)
    pool = existing_global + random.sample(new_global, min(slots, len(new_global)))
    needed = target_count - len(existing)
    if len(pool) < needed:
        raise ValueError("not enough allowed reaction types")
    return existing + random.sample(pool, needed)


def reaction_quota(premium, available_count, remaining=None):
    quota = min(3 if premium else 1, available_count)
    return min(quota, remaining) if remaining is not None else quota


def distinct_posts(messages):
    """Treat every Telegram media album as one channel post."""
    groups = {}
    for message in messages:
        key = ("album", message.grouped_id) if message.grouped_id else ("message", message.id)
        groups.setdefault(key, []).append(message)
    return [reaction_message(group) for group in groups.values()]


def reaction_message(messages):
    """The first album item carries reactions, even when a later item has the caption."""
    return max(messages, key=lambda m: (
        sum(x.count for x in m.reactions.results) if getattr(m, "reactions", None) else 0,
        -m.id))


async def resolve_reaction_message(client, peer, message):
    if not message.grouped_id:
        return message
    nearby = await client.get_messages(peer, ids=list(range(max(1, message.id - 10), message.id + 11)))
    siblings = [m for m in nearby if isinstance(m, types.Message) and m.grouped_id == message.grouped_id]
    if not siblings:
        raise RuntimeError(f"album {message.grouped_id} has no readable reaction message")
    return reaction_message(siblings)


async def check_or_join(client, invite_hash, do_join):
    invitation = await client(functions.messages.CheckChatInviteRequest(hash=invite_hash))
    if isinstance(invitation, types.ChatInviteAlready):
        return invitation.chat
    if not do_join:
        return None
    result = await client(functions.messages.ImportChatInviteRequest(hash=invite_hash))
    updates = getattr(result, "updates", result)
    channels = [x for x in updates.chats if isinstance(x, types.Channel)]
    if not channels:
        raise RuntimeError("join did not return a channel")
    return channels[0]


class Service:
    def __init__(self, cfg, label="Основной канал", rotation_store=None, defer_until_prepared=False):
        self.cfg = cfg
        self.label = label
        self.defer_until_prepared = defer_until_prepared
        self.store = Store(cfg.state_db)
        self.store.sync_accounts(cfg)
        self.rotation_store = rotation_store or self.store
        self.other = None

    async def join_one_due(self):
        if self.store.meta("auto_prepare", "0") != "1":
            return
        if time.time() < float(self.store.meta("next_join_at", "0")):
            return
        pending = self.store.accounts("pending")
        if not pending:
            self.store.set_meta("auto_prepare", "0")
            return
        row = pending[0]
        client = client_from_pyrogram(self.cfg, row["name"])
        try:
            await client.connect()
            me = await client.get_me()
            chat = await check_or_join(client, self.cfg.invite_hash, True)
            if not isinstance(chat, types.Channel) or chat.access_hash is None:
                raise RuntimeError("joined entity has no channel access hash")
            self.store.mark_member(row["name"], chat, bool(me and me.premium))
            log.info("Joined %s (Premium: %s)", row["title"], bool(me and me.premium))
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            self.store.mark_excluded(row["name"], error)
            log.warning("Excluded %s: %s", row["title"], error)
        finally:
            await client.disconnect()
            delay = random.uniform(self.cfg.join_delay_min, self.cfg.join_delay_max)
            self.store.set_meta("next_join_at", time.time() + delay)

    async def send_admin(self, message):
        async with aiohttp.ClientSession() as http:
            try:
                async with http.post(
                    f"https://api.telegram.org/bot{self.cfg.bot_token}/sendMessage",
                    json={"chat_id": self.cfg.admin_id, "text": message[:3900]},
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as response:
                    payload = await response.json()
                    if not payload.get("ok"):
                        log.warning("Admin notification failed: HTTP %s", response.status)
                        return False
                    return True
            except Exception as exc:
                log.warning("Admin notification failed: %s", type(exc).__name__)
                return False

    async def maybe_report_completion(self):
        if self.store.meta("prepare_reported") != "0" or self.store.accounts("pending"):
            return
        if time.time() < float(self.store.meta("next_report_at", "0")):
            return
        excluded = self.store.accounts("excluded")
        message = f"Подключение завершено ({self.label}).\n" + self.status_text()
        if excluded:
            message += "\n\nНе удалось вступить в канал:\n" + "\n".join(
                f"• {x['title']}: {x['error']}" for x in excluded)
        if await self.send_admin(message):
            self.store.set_meta("prepare_reported", "1")
        else:
            self.store.set_meta("next_report_at", time.time() + 300)

    async def with_monitor(self, callback):
        joined = self.store.accounts("joined")
        if not joined:
            return None
        for row in joined:
            client = client_from_pyrogram(self.cfg, row["name"])
            try:
                await client.connect()
                peer = types.InputPeerChannel(row["channel_id"], row["access_hash"])
                return await callback(client, peer)
            except Exception as exc:
                log.warning("Monitor unavailable via %s: %s", row["title"], exc)
            finally:
                await client.disconnect()
        return None

    async def baseline(self):
        async def latest(client, peer):
            messages = await client.get_messages(peer, limit=1)
            return messages[0].id if messages else 0
        post_id = await self.with_monitor(latest)
        if post_id is not None:
            self.store.set_meta("last_seen", post_id)
            self.store.set_meta("start_from", post_id)
        return post_id

    async def scan_posts(self, recent_count=0):
        async def scan(client, peer):
            messages = []
            if recent_count or self.store.meta("last_seen") is None:
                count = recent_count or 5
                seen = set()
                async for m in client.iter_messages(peer):
                    if not isinstance(m, types.Message):
                        continue
                    key = ("album", m.grouped_id) if m.grouped_id else ("message", m.id)
                    if key not in seen and len(seen) >= count:
                        break
                    seen.add(key)
                    messages.append(m)
                posts = distinct_posts(messages)
                for m in posts:
                    self.store.queue(m.id, manual=bool(recent_count))
                if messages:
                    latest = max(m.id for m in messages)
                    current = int(self.store.meta("last_seen", "0"))
                    self.store.set_meta("last_seen", max(latest, current))
                return len(posts)
            cursor = int(self.store.meta("last_seen", "0"))
            async for m in client.iter_messages(peer, min_id=cursor, reverse=True):
                if isinstance(m, types.Message):
                    messages.append(m)
            posts = distinct_posts(messages)
            for m in posts:
                canonical = await resolve_reaction_message(client, peer, m)
                self.store.queue(canonical.id)
            if messages:
                self.store.set_meta("last_seen", max(m.id for m in messages))
            return len(posts)
        return await self.with_monitor(scan)

    async def process_post(self, post_id):
        post = self.store.post(post_id)
        target = post["reaction_target"] if post else None
        async def get_allowed(client, peer):
            full = await client(functions.channels.GetFullChannelRequest(channel=peer))
            return allowed_reactions(full, self.cfg.default_reactions), getattr(full.full_chat, "reactions_limit", None)
        data = await self.with_monitor(get_allowed)
        options, max_unique = data if data else (None, None)
        if not options:
            log.warning("Post %s: no available reactions", post_id)
            return
        accounts = (self.store.rotated_accounts(self.rotation_store.meta("last_used_account", ""))
                    if target is not None else self.store.accounts("joined"))
        for row in accounts:
            if self.store.meta("paused", "1") == "1":
                return
            if self.store.delivered(post_id, row["name"]):
                continue
            client = client_from_pyrogram(self.cfg, row["name"])
            try:
                await client.connect()
                peer = types.InputPeerChannel(row["channel_id"], row["access_hash"])
                msg = await client.get_messages(peer, ids=post_id)
                if not isinstance(msg, types.Message):
                    self.store.delivery(post_id, row["name"], "skipped", error="post unavailable")
                    continue
                msg = await resolve_reaction_message(client, peer, msg)
                visible = sum(x.count for x in msg.reactions.results) if msg.reactions else 0
                remaining = target - visible if target is not None else None
                if remaining is not None and remaining <= 0:
                    self.store.complete_post(post_id)
                    log.info("Post %s already has %s reactions; target %s", post_id, visible, target)
                    return
                if target is not None:
                    self.rotation_store.advance_account(row["name"])
                me = await client.get_me()
                existing = [x.reaction for x in msg.reactions.results if x.chosen_order is not None] if msg.reactions else []
                target_count = reaction_quota(bool(me and me.premium), len(options),
                                              remaining + len(existing) if remaining is not None else None)
                target_count = max(target_count, len(existing))
                selected = choose_reactions(options, msg, max_unique, target_count)
                if len(existing) < target_count:
                    await client(functions.messages.SendReactionRequest(peer=peer, msg_id=msg.id, reaction=selected))
                result = ",".join(str(reaction_key(x)[1]) for x in selected)
                self.store.delivery(post_id, row["name"], "done", result)
                log.info("Reacted %s post %s: %s", row["title"], post_id, result)
                if target is not None and visible + len(selected) - len(existing) >= target:
                    self.store.complete_post(post_id)
                    log.info("Post %s reached reaction target %s", post_id, target)
                    return
            except FloodWaitError as exc:
                error = f"FloodWaitError: wait {exc.seconds}s"
                self.store.delivery(post_id, row["name"], "error", error=error)
                self.store.mark_cooldown(row["name"], error)
                log.warning("Paused account %s after Telegram wait of %ss", row["title"], exc.seconds)
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                self.store.delivery(post_id, row["name"], "error", error=error)
                log.warning("Reaction failed %s post %s: %s", row["title"], post_id, error)
            finally:
                await client.disconnect()
            await asyncio.sleep(random.uniform(self.cfg.delay_min, self.cfg.delay_max))
            if target is not None:
                return

    async def work_once(self):
        self.store.sync_accounts(self.cfg)
        await self.join_one_due()
        await self.maybe_report_completion()
        if self.store.meta("paused", "1") == "1":
            return
        if self.store.meta("backfill_eight", "0") == "1" and self.store.accounts("joined"):
            count = await self.scan_posts(recent_count=8)
            if count is not None:
                self.store.set_meta("backfill_eight", "0")
                log.info("Queued %s recent posts for %s", count, self.label)
        if self.defer_until_prepared and (self.store.accounts("pending") or self.store.meta("backfill_eight", "0") == "1"):
            return
        if self.store.meta("initial_post", "0") == "1":
            async def latest(client, peer):
                messages = await client.get_messages(peer, limit=1)
                return next((m for m in messages if isinstance(m, types.Message)), None)
            post = await self.with_monitor(latest)
            if post is None:
                return
            self.store.set_meta("last_seen", post.id)
            self.store.set_meta("start_from", post.id)
            self.store.queue(post.id, manual=True)
            self.store.set_meta("initial_post", "0")
            log.info("Pilot post queued: %s", post.id)
        await self.scan_posts()
        for row in self.store.pending_posts():
            if self.store.meta("paused", "1") == "1":
                break
            await self.process_post(row["id"])

    async def worker(self):
        while True:
            try:
                await self.work_once()
            except Exception:
                log.exception("Worker iteration failed for %s", self.label)
            await asyncio.sleep(self.cfg.poll_seconds)

    def status_text(self):
        s = self.store.summary()
        own = (f"{self.label}: подключено {s.get('joined', 0)}, исключено {s.get('excluded', 0)}, "
                f"ожидает {s.get('pending', 0)}, остановлено Telegram {s.get('cooldown', 0)}.\n"
                f"Постов: {s['posts']}. Успешных действий: {s['done']}. "
                f"Ошибок реакций: {s['errors']}.\n"
                f"Режим: {'пауза' if self.store.meta('paused','1')=='1' else 'работает'}; "
                f"подключение: {'идёт' if self.store.meta('auto_prepare','0')=='1' else 'завершено'}.")
        return own + ("\n\n" + self.other.status_text() if self.other else "")

    async def bot(self):
        base = f"https://api.telegram.org/bot{self.cfg.bot_token}"
        offset = int(self.store.meta("bot_offset", "0"))
        timeout = aiohttp.ClientTimeout(total=45)
        async with aiohttp.ClientSession(timeout=timeout) as http:
            while True:
                try:
                    async with http.get(f"{base}/getUpdates", params={"offset": offset, "timeout": 30, "allowed_updates": '["message"]'}) as resp:
                        result = await resp.json()
                    if not result.get("ok"):
                        raise RuntimeError(f"Bot API getUpdates failed: {result.get('error_code')}")
                    for update in result["result"]:
                        offset = update["update_id"] + 1
                        self.store.set_meta("bot_offset", offset)
                        message = update.get("message", {})
                        sender = message.get("from", {}).get("id")
                        if sender != self.cfg.admin_id:
                            continue
                        command = message.get("text", "").split()[0].split("@")[0]
                        reply = None
                        if command in ("/start", "/status"):
                            reply = self.status_text() + "\n\nКоманды: /status /accounts /excluded /prepare /launch /pause /resume /last5"
                        elif command == "/accounts":
                            rows = self.store.accounts()
                            reply = "Аккаунты:\n" + "\n".join(f"• {html.escape(x['title'])}: {x['membership']}, {'Premium' if x['premium'] else 'обычный' if x['premium']==0 else 'не проверен'}" for x in rows)
                        elif command == "/excluded":
                            services = [self] + ([self.other] if self.other else [])
                            lines = [f"{s.label}:\n" + ("\n".join(
                                f"• {html.escape(x['title'])}: {html.escape(x['error'] or '')}"
                                for x in s.store.accounts("excluded")) or "нет") for s in services]
                            reply = "Не удалось подключить:\n" + "\n\n".join(lines)
                        elif command == "/pause":
                            for service in [self] + ([self.other] if self.other else []):
                                service.store.set_meta("paused", "1")
                                service.store.set_meta("auto_prepare", "0")
                            reply = "Реакции и подключение аккаунтов поставлены на паузу."
                        elif command == "/prepare":
                            if self.store.meta("auto_prepare", "0") == "1":
                                reply = "Подключение уже идёт. Текущий результат: /status."
                            else:
                                self.store.set_meta("auto_prepare", "1")
                                self.store.set_meta("next_join_at", "0")
                                self.store.set_meta("prepare_reported", "0")
                                reply = "Подключение аккаунтов запущено с интервалом около двух минут. Реакции пока не ставятся."
                        elif command == "/launch":
                            if self.store.meta("paused", "1") == "0":
                                reply = "Сервис уже работает. Текущий результат: /status."
                            else:
                                if self.store.meta("auto_prepare", "0") != "1":
                                    self.store.set_meta("next_join_at", "0")
                                self.store.set_meta("auto_prepare", "1")
                                self.store.set_meta("prepare_reported", "0")
                                self.store.set_meta("initial_post", "1")
                                self.store.set_meta("paused", "0")
                                reply = "Запущено: аккаунты будут подключаться по очереди. Сервис начнёт с текущего последнего поста и продолжит с новыми."
                        elif command == "/resume":
                            if not self.store.accounts("joined"):
                                reply = "Нет доступных аккаунтов в канале. Проверьте /excluded."
                            else:
                                baseline_id = await self.baseline()
                                if baseline_id is None:
                                    reply = "Не удалось прочитать канал; работа осталась на паузе."
                                else:
                                    if self.store.accounts("pending"):
                                        self.store.set_meta("auto_prepare", "1")
                                    self.store.set_meta("paused", "0")
                                    if self.other:
                                        if self.other.store.accounts("pending"):
                                            self.other.store.set_meta("auto_prepare", "1")
                                        self.other.store.set_meta("paused", "0")
                                    reply = f"Работа включена. Посты до #{baseline_id} в основном канале автоматически не обрабатываются."
                        elif command == "/last5":
                            if self.store.meta("paused", "1") == "1":
                                reply = "Сначала запустите работу командой /resume."
                            else:
                                count = await self.scan_posts(recent_count=5)
                                reply = f"В очередь добавлены последние пять постов: {count or 0}. Уже обработанные аккаунты не повторяются."
                        if reply:
                            async with http.post(f"{base}/sendMessage", json={"chat_id": message["chat"]["id"], "text": reply[:3900], "parse_mode": "HTML"}) as resp:
                                await resp.read()
                except Exception as exc:
                    log.error("Control bot iteration failed: %s", type(exc).__name__)
                    await asyncio.sleep(5)


async def work_all(services, poll_seconds):
    while True:
        for service in services:
            try:
                await service.work_once()
            except Exception:
                log.exception("Worker iteration failed for %s", service.label)
        await asyncio.sleep(poll_seconds)


async def main():
    cfg = Config.from_env()
    service = Service(cfg)
    services = [service]
    second_hash = os.getenv("SECOND_INVITE_HASH")
    if second_hash:
        second_path = Path(os.getenv("SECOND_STATE_DB") or cfg.state_db.with_name("state_second.sqlite3"))
        second_cfg = replace(cfg, invite_hash=second_hash, state_db=second_path)
        second = Service(second_cfg, label="Второй канал", rotation_store=service.store,
                         defer_until_prepared=True)
        service.other = second
        services.append(second)
        if second.store.meta("configured") != "1":
            second.store.set_meta("auto_prepare", "1")
            second.store.set_meta("prepare_reported", "0")
            second.store.set_meta("backfill_eight", "1")
            second.store.set_meta("paused", "0")
            second.store.set_meta("configured", "1")
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    if cmd == "inspect":
        print("Dialog Hub accounts:", len(service.store.accounts()))
        first = service.store.accounts()[0]
        client = client_from_pyrogram(cfg, first["name"])
        try:
            await client.connect()
            await client.get_me()
            chat = await check_or_join(client, cfg.invite_hash, False)
            if chat:
                print("First account is already a member of:", chat.title)
                full = await client(functions.channels.GetFullChannelRequest(channel=chat))
                print("Allowed reactions:", [reaction_key(x) for x in allowed_reactions(full, cfg.default_reactions)])
                print("Recent post IDs:", [m.id for m in await client.get_messages(chat, limit=5) if isinstance(m, types.Message)])
            else:
                print("First account is not a member; invitation is valid.")
        finally:
            await client.disconnect()
    elif cmd == "launch":
        service.store.set_meta("auto_prepare", "1")
        service.store.set_meta("next_join_at", "0")
        service.store.set_meta("prepare_reported", "0")
        service.store.set_meta("initial_post", "1")
        service.store.set_meta("paused", "0")
        print(service.status_text())
    elif cmd == "run":
        await asyncio.gather(work_all(services, cfg.poll_seconds), service.bot())
    else:
        raise SystemExit(f"Unknown command: {cmd}")


if __name__ == "__main__":
    asyncio.run(main())
