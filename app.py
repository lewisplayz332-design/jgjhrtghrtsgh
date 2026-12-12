import asyncio
import logging
import os
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from aiohttp import web

logging.basicConfig(
    level=logging.INFO,
    format="[%(levelname)s/%(asctime)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app_controller")

BASE_DIR = Path(__file__).resolve().parent


def _resolve_env_dir() -> Path:
    configured = os.environ.get("USERBOT_ENV_DIR", "").strip()
    if configured:
        p = Path(configured)
        p.mkdir(parents=True, exist_ok=True)
        return p
    tmp_dir = Path("/tmp/userbot_envs")
    try:
        tmp_dir.mkdir(parents=True, exist_ok=True)
        return tmp_dir
    except OSError:
        local_dir = BASE_DIR / "envs"
        local_dir.mkdir(parents=True, exist_ok=True)
        return local_dir


ENV_DIR = _resolve_env_dir()
RUNNER_SCRIPT_PATH = ENV_DIR / "runtime_userbot.py"
HTML_PATH = BASE_DIR / "index.html"

PING_INTERVAL_SECONDS = 300
LOG_HISTORY = deque(maxlen=1500)
LOG_SUBSCRIBERS: set[asyncio.Queue] = set()
MAIN_LOOP: asyncio.AbstractEventLoop | None = None
INSTANCES: dict[str, dict] = {}
INSTANCE_COUNTER = 0
BOUND_PORT: int | None = None
_keep_alive_started = False

USERBOT_CODE = '''import asyncio
import logging
import os
import random
import time
from telethon import TelegramClient, events
from telethon.errors import (
    ChannelPrivateError,
    ChatAdminRequiredError,
    ChatNotModifiedError,
    ChatWriteForbiddenError,
    FloodWaitError,
    UserAlreadyParticipantError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.channels import EditAdminRequest, InviteToChannelRequest, LeaveChannelRequest
from telethon.tl.functions.channels import EditTitleRequest as EditChannelTitleRequest
from telethon.tl.functions.messages import AddChatUserRequest, DeleteChatUserRequest, EditChatTitleRequest
from telethon.tl.types import ChatAdminRights

logging.basicConfig(
    level=logging.INFO,
    format="[%(levelname)s/%(asctime)s] %(name)s: %(message)s",
)
logging.getLogger("telethon.network").setLevel(logging.WARNING)
logger = logging.getLogger("tg3")

DELAY = 0.3
BOTADD_COUNT = 10
BOTADD_STEP_DELAY = 0.4
GCNC_INTERVAL = 3.0
GCNC_MAX_INTERVAL = 20.0
START_TIME = time.monotonic()

OWNER_ID = int(os.environ.get("TG_OWNER_ID", "8504949304"))
OWNER_API_ID = int(os.environ.get("TG_API_ID_OWNER", os.environ.get("TG_API_ID", "33356966")))
OWNER_API_HASH = os.environ.get("TG_API_HASH_OWNER", os.environ.get("TG_API_HASH", "21e3b6790de300b0e5b0da20e090d7f8")).strip()
OWNER_SESSION = os.environ.get(
    "TG_OWNER_SESSION",
    "1BVtsOHcBu4OKr5c_oXCp1Y_aV7uFFQP159hy_8CrUwJ9sIy032FS4eKwC28koDnhHu82ifZLGgtwoIatavhrcnNFLYExTo260Ks7nYmOWe9vel5bcUTkU7G_9RNl5vAyOZGKeIllR1mO5k_psKT74gtDOZTvvtIQcgG4BGdW03tGPWAhgKy55UPD0ovh4Q8xWvltlD99nBlsGdbcKVZMGX-peIwSU5j2rj_ALl0WBmfBH0K98ekkXm7ldnOeegL8v5n5t6SudTrOgr7yBmFO-ygmvTiZTPi7XeEmaAK6B0cIEyh58nbC8RYoM-AGRsv_lumKs1joWhbv28yAo6gYafXOXLLusTA=",
).strip()

ACC1_API_ID = int(os.environ.get("TG_API_ID_REP1", str(OWNER_API_ID)))
ACC1_API_HASH = os.environ.get("TG_API_HASH_REP1", OWNER_API_HASH).strip()
ACC1_SESSION = os.environ.get("TG_REP1_SESSION", "").strip()

ACC2_API_ID = int(os.environ.get("TG_API_ID_REP2", str(OWNER_API_ID)))
ACC2_API_HASH = os.environ.get("TG_API_HASH_REP2", OWNER_API_HASH).strip()
ACC2_SESSION = os.environ.get("TG_REP2_SESSION", "").strip()

DEFAULT_BOT_POOL = [
    "@lewiskengbot",
    "@lewiskeng1bot",
    "@lewiskeng2bot",
    "@lewiskeng3bot",
    "@lewiskeng4bot",
    "@lewiskeng5bot",
    "@lewiskeng6bot",
    "@lewiskeng7bot",
    "@lewiskeng8bot",
    "@lewiskeng9bot",
    "@lewiskeng10bot",
    "@lewiskeng11bot",
    "@lewiskeng12bot",
    "@lewiskeng13bot",
    "@lewiskeng14bot",
]


def load_bot_pool() -> list[str]:
    env_pool = os.environ.get("TG_BOT_POOL", "").strip()
    raw_items = env_pool.split(",") if env_pool else DEFAULT_BOT_POOL
    cleaned = []
    seen = set()
    for item in raw_items:
        uname = item.strip().lstrip("@")
        if uname and uname.lower() not in seen:
            seen.add(uname.lower())
            cleaned.append(uname)
    return cleaned


bot_pool = load_bot_pool()
bot_cycle_queue = []
echo_enabled = {}
guard_enabled = {}
gcnc_targets = {}
gcnc_tasks = {}
welcomed_chats = set()


def pick_next_bot_batch(count: int = BOTADD_COUNT) -> list[str]:
    global bot_cycle_queue, bot_pool
    if not bot_pool:
        return []
    picked = []
    seen_in_batch = set()
    target = min(count, len(bot_pool))
    while len(picked) < target:
        if not bot_cycle_queue:
            shuffled = list(bot_pool)
            random.shuffle(shuffled)
            bot_cycle_queue.extend(shuffled)
        candidate = bot_cycle_queue.pop(0)
        if candidate.lower() in seen_in_batch:
            continue
        seen_in_batch.add(candidate.lower())
        picked.append(candidate)
    return picked


def format_uptime(seconds: float) -> str:
    total_sec = max(0, int(seconds))
    days, rem = divmod(total_sec, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    if days:
        return f"{days}d {hours}h {minutes}m {secs}s"
    return f"{hours}h {minutes}m {secs}s"


def format_realm_banner(uptime_str: str) -> str:
    return (
        "**ᥣꫀ᭙ɪꜱ˚˖𓍢ִ໋🌙 𝐔sᴇʀ𝐁ᴏᴛ**,  \\n"
        "**ᴛʜᴇ ᴅɪᴠɪɴᴇ ɢᴜᴀʀᴅɪᴀɴ ᴏꜰ ᥣꫀ᭙ɪꜱ˚˖𓍢ִ໋🌙**\\n\\n"
        "⛧ ━━━━━━━ ☾ ━━━━━━━ ⛧\\n\\n"
        "**☾ ᴡᴇʟᴄᴏᴍᴇ ᴛᴏ ᴛʜᴇ ʀᴇᴀʟᴍ ☽**\\n\\n"
        "✧ ᴘʀᴇꜱᴇɴᴄᴇ : ᴀᴄᴛɪᴠᴇ  \\n"
        "𖹭 ɪᴅᴇɴᴛɪᴛʏ : ᥣꫀ᭙ɪꜱ ᛕꫀꪀᧁ  \\n"
        "☾ ᴛɪᴛʟᴇ : ᴅɪᴠɪɴᴇ ɢᴜᴀʀᴅɪᴀɴ\\n\\n"
        f"❖ **UPTIME** ⏱ | `{uptime_str}`\\n\\n"
        "⛧ ━━━━━━━ ♡ ━━━━━━━ ⛧\\n\\n"
        "**𓆩 ᴛʜᴇ ʀᴇᴀʟᴍ ɪꜱ ɴᴏᴡ ᴡᴀᴛᴄʜᴇᴅ 𓆪**"
    )


def format_departure_banner(uptime_str: str) -> str:
    return (
        "**ᥣꫀ᭙ɪꜱ˚˖𓍢ִ໋🌙 𝐔sᴇʀ𝐁ᴏᴛ**,  \\n"
        "**ᴛʜᴇ ᴅɪᴠɪɴᴇ ɢᴜᴀʀᴅɪᴀɴ ᴏꜰ ᥣꫀ᭙ɪꜱ˚˖𓍢ִ໋🌙**\\n\\n"
        "⛧ ━━━━━━━ ☾ ━━━━━━━ ⛧\\n\\n"
        "**☾ ᴅᴇᴘᴀʀᴛɪɴɢ ғʀᴏᴍ ᴛʜᴇ ʀᴇᴀʟᴍ ☽**\\n\\n"
        "✧ ᴘʀᴇꜱᴇɴᴄᴇ : ᴏғғʟɪɴᴇ  \\n"
        "𖹭 ɪᴅᴇɴᴛɪᴛʏ : ᥣꫀ᭙ɪꜱ ᛕꫀꪀᧁ  \\n"
        "☾ ᴛɪᴛʟᴇ : ᴅɪᴠɪɴᴇ ɢᴜᴀʀᴅɪᴀɴ\\n\\n"
        f"❖ **UPTIME** ⏱ | `{uptime_str}`\\n\\n"
        "⛧ ━━━━━━━ ♡ ━━━━━━━ ⛧\\n\\n"
        "**𓆩 ᴛʜᴇ ɢᴜᴀʀᴅɪᴀɴ ʜᴀs ʟᴇғᴛ ᴛʜɪs ʀᴇᴀʟᴍ 𓆪**\\n\\n"
        "*☾ ᴜɴᴛɪʟ ᴏᴜʀ ᴘᴀᴛʜs ᴄʀᴏss ᴀɢᴀɪɴ...*"
    )


def cancel_gcnc_task(chat_id: int):
    task = gcnc_tasks.pop(chat_id, None)
    if task and not task.done():
        task.cancel()
    gcnc_targets.pop(chat_id, None)


def stop_all_active_modes():
    for chat_id in list(gcnc_tasks.keys()):
        cancel_gcnc_task(chat_id)
    gcnc_targets.clear()
    echo_enabled.clear()
    guard_enabled.clear()


async def add_and_promote_bot(client: TelegramClient, event, chat_id: int, username: str) -> str:
    bot_entity = await client.get_input_entity(username)
    rights = ChatAdminRights(
        add_admins=True,
        invite_users=True,
        change_info=True,
        delete_messages=True,
        ban_users=True,
        pin_messages=True,
        manage_call=True,
    )
    try:
        if getattr(event, "is_channel", False) or getattr(event, "is_group", False):
            input_chat = await event.get_input_chat()
            try:
                await client(InviteToChannelRequest(channel=input_chat, users=[bot_entity]))
            except TypeError:
                await client(AddChatUserRequest(chat_id=abs(chat_id), user_id=bot_entity, fwd_limit=0))
        else:
            await client(AddChatUserRequest(chat_id=abs(chat_id), user_id=bot_entity, fwd_limit=0))
    except UserAlreadyParticipantError:
        pass

    if getattr(event, "is_channel", False) or getattr(event, "is_group", False):
        try:
            input_chat = await event.get_input_chat()
            await client(EditAdminRequest(channel=input_chat, user_id=bot_entity, admin_rights=rights, rank="Bot"))
            return f"@{username} (admin)"
        except Exception as admin_exc:
            return f"@{username} (added, admin err: {admin_exc})"
    return f"@{username} (added)"


async def handle_botadd_command(client: TelegramClient, event, chat_id: int):
    batch = pick_next_bot_batch(BOTADD_COUNT)
    if not batch:
        return
    results = []
    for bot_uname in batch:
        try:
            results.append(await add_and_promote_bot(client, event, chat_id, bot_uname))
        except FloodWaitError as exc:
            results.append(f"@{bot_uname} (flood {exc.seconds}s)")
            await asyncio.sleep(min(exc.seconds + 1, 15))
        except Exception as exc:
            results.append(f"@{bot_uname} (err: {exc})")
        await asyncio.sleep(BOTADD_STEP_DELAY)
    try:
        await client.send_message(chat_id, "BotAdd (" + str(len(results)) + "): " + ", ".join(results))
    except Exception as exc:
        logger.warning("[botadd] summary send error in %s: %s", chat_id, exc)


async def get_current_chat_title(client: TelegramClient, sample_event, chat_id: int):
    try:
        entity = await sample_event.get_chat() if sample_event else await client.get_entity(chat_id)
        title = getattr(entity, "title", None)
        return title.strip() if isinstance(title, str) else None
    except Exception:
        return None


async def set_chat_title(client: TelegramClient, event, chat_id: int, title: str):
    if getattr(event, "is_channel", False):
        entity = await event.get_input_chat()
        await client(EditChannelTitleRequest(channel=entity, title=title))
    else:
        await client(EditChatTitleRequest(chat_id=abs(chat_id), title=title))


async def gcnc_loop(client: TelegramClient, sample_event, chat_id: int):
    current_interval = GCNC_INTERVAL
    while True:
        desired_name = gcnc_targets.get(chat_id)
        if not desired_name:
            break
        try:
            existing_title = await get_current_chat_title(client, sample_event, chat_id)
            if existing_title != desired_name:
                await set_chat_title(client, sample_event, chat_id, desired_name)
            current_interval = GCNC_INTERVAL
            await asyncio.sleep(current_interval)
        except ChatNotModifiedError:
            current_interval = GCNC_INTERVAL
            await asyncio.sleep(current_interval)
        except FloodWaitError as exc:
            wait_for = max(float(exc.seconds) + 2.0, GCNC_INTERVAL)
            current_interval = min(wait_for, GCNC_MAX_INTERVAL)
            await asyncio.sleep(current_interval)
        except (ChatAdminRequiredError, ChatWriteForbiddenError, ChannelPrivateError):
            current_interval = min(current_interval * 1.5, GCNC_MAX_INTERVAL)
            await asyncio.sleep(current_interval)
        except asyncio.CancelledError:
            break
        except Exception:
            current_interval = min(current_interval * 1.25, GCNC_MAX_INTERVAL)
            await asyncio.sleep(current_interval)


async def send_separate_ping(client: TelegramClient, chat_id: int):
    t0 = time.perf_counter()
    try:
        if not client.is_connected():
            await client.connect()
        await client.get_me()
        latency_ms = (time.perf_counter() - t0) * 1000
        await client.send_message(chat_id, f"Pong: `{latency_ms:.1f} ms`")
    except Exception as exc:
        try:
            await client.send_message(chat_id, f"Ping error: `{exc}`")
        except Exception:
            pass


async def send_separate_uptime(client: TelegramClient, chat_id: int, up_str: str):
    try:
        if not client.is_connected():
            await client.connect()
        await client.send_message(chat_id, f"Uptime: `{up_str}`")
    except Exception:
        pass


async def depart_and_leave_chat(client: TelegramClient, chat_id: int, delay: float = 0.0):
    if delay > 0:
        await asyncio.sleep(delay)
    try:
        if not client.is_connected():
            await client.connect()
        try:
            entity = await client.get_input_entity(chat_id)
        except Exception:
            await client.get_dialogs(limit=50)
            entity = await client.get_input_entity(chat_id)
        up_str = format_uptime(time.monotonic() - START_TIME)
        await client.send_message(entity, format_departure_banner(up_str), parse_mode="md")
        await asyncio.sleep(0.8)
        try:
            await client(LeaveChannelRequest(channel=entity))
        except Exception:
            me = await client.get_me(input_peer=True)
            await client(DeleteChatUserRequest(chat_id=abs(chat_id), user_id=me))
    except Exception as exc:
        logger.warning("[leaveall] Failed in %s: %s", chat_id, exc)


async def main():
    if not OWNER_SESSION:
        raise RuntimeError("TG_OWNER_SESSION is missing")

    owner = TelegramClient(StringSession(OWNER_SESSION), OWNER_API_ID, OWNER_API_HASH)
    clients = [owner]
    repeater_clients = []

    if ACC1_SESSION:
        rep1 = TelegramClient(StringSession(ACC1_SESSION), ACC1_API_ID, ACC1_API_HASH)
        clients.append(rep1)
        repeater_clients.append(rep1)

    if ACC2_SESSION:
        rep2 = TelegramClient(StringSession(ACC2_SESSION), ACC2_API_ID, ACC2_API_HASH)
        clients.append(rep2)
        repeater_clients.append(rep2)

    async def send_repeat(rep_client: TelegramClient, chat_id: int, text: str, delay: float):
        await asyncio.sleep(delay)
        try:
            await rep_client.send_message(chat_id, text)
        except Exception as exc:
            logger.warning("[echo] send error in %s: %s", chat_id, exc)

    def attach_join_welcome(idx: int, client: TelegramClient):
        @client.on(events.ChatAction)
        async def handle_chat_action(event):
            if not (event.is_group or event.is_channel):
                return
            me = await client.get_me()
            if not me:
                return
            joined_or_added_self = bool(event.user_joined or event.user_added)
            affected_ids = set(getattr(event, "user_ids", None) or [])
            if getattr(event, "user_id", None) is not None:
                affected_ids.add(event.user_id)
            if not joined_or_added_self and me.id not in affected_ids:
                return
            if joined_or_added_self and affected_ids and me.id not in affected_ids:
                return
            dedup_key = (idx, event.chat_id)
            if dedup_key in welcomed_chats:
                return
            welcomed_chats.add(dedup_key)
            if idx > 0:
                await asyncio.sleep(idx * 0.4)
            up_str = format_uptime(time.monotonic() - START_TIME)
            try:
                await client.send_message(event.chat_id, format_realm_banner(up_str))
            except Exception:
                welcomed_chats.discard(dedup_key)

    for i, c in enumerate(clients):
        attach_join_welcome(i, c)

    @owner.on(events.NewMessage(func=lambda e: bool(e.is_group or e.is_channel)))
    async def handle_owner_message(event):
        sender_id = event.sender_id
        if sender_id is not None and sender_id != OWNER_ID:
            return
        if sender_id is None and not event.out:
            return
        chat_id = event.chat_id
        text = (event.raw_text or "").strip()
        cmd_head = text.split(maxsplit=1)[0].lower() if text else ""

        if cmd_head == "^leaveall":
            try:
                await event.delete()
            except Exception:
                pass
            await asyncio.gather(*(
                depart_and_leave_chat(cli, chat_id, delay=idx * 0.4)
                for idx, cli in enumerate(repeater_clients)
            ))
            return

        if cmd_head == "^stopall":
            stop_all_active_modes()
            try:
                await event.delete()
            except Exception:
                pass
            try:
                await owner.send_message(chat_id, "Stopped all active loops.")
            except Exception:
                pass
            return

        if cmd_head == "^botadd":
            try:
                await event.delete()
            except Exception:
                pass
            asyncio.create_task(handle_botadd_command(owner, event, chat_id))
            return

        if cmd_head == "^gcnc":
            parts = text.split(maxsplit=1)
            new_title = parts[1].strip() if len(parts) > 1 else ""
            try:
                await event.delete()
            except Exception:
                pass
            if not new_title:
                return
            cancel_gcnc_task(chat_id)
            gcnc_targets[chat_id] = new_title
            gcnc_tasks[chat_id] = asyncio.create_task(gcnc_loop(owner, event, chat_id))
            return

        if cmd_head == "^stopgcnc":
            cancel_gcnc_task(chat_id)
            try:
                await event.delete()
            except Exception:
                pass
            return

        if cmd_head == "^ping":
            try:
                await event.delete()
            except Exception:
                pass
            await asyncio.gather(*(send_separate_ping(cli, chat_id) for cli in clients))
            return

        if cmd_head == "^uptime":
            up_str = format_uptime(time.monotonic() - START_TIME)
            try:
                await event.delete()
            except Exception:
                pass
            await asyncio.gather(*(send_separate_uptime(cli, chat_id, up_str) for cli in clients))
            return

        if cmd_head == "^guard":
            guard_enabled[chat_id] = True
            try:
                await event.delete()
            except Exception:
                pass
            return

        if cmd_head == "^unguard":
            guard_enabled[chat_id] = False
            try:
                await event.delete()
            except Exception:
                pass
            try:
                await owner.send_message(chat_id, "Guard disabled in this chat.")
            except Exception:
                pass
            return

        if cmd_head == "^echon":
            echo_enabled[chat_id] = True
            try:
                await event.delete()
            except Exception:
                pass
            return

        if cmd_head in ("^stopecho", "^echoff"):
            echo_enabled[chat_id] = False
            try:
                await event.delete()
            except Exception:
                pass
            return

        if echo_enabled.get(chat_id, False) and event.raw_text:
            for rep_client in repeater_clients:
                asyncio.create_task(send_repeat(rep_client, chat_id, event.raw_text, DELAY))

    @owner.on(events.NewMessage(func=lambda e: bool(e.is_group or e.is_channel)))
    async def handle_guard_delete_all(event):
        chat_id = event.chat_id
        if not guard_enabled.get(chat_id, False):
            return
        try:
            await event.delete()
        except Exception:
            pass

    for c in clients:
        await c.connect()
        if not await c.is_user_authorized():
            raise RuntimeError("Client session is invalid or unauthorized")

    logger.info("Userbot started with %s active account(s).", len(clients))
    await asyncio.gather(*(c.run_until_disconnected() for c in clients))


if __name__ == "__main__":
    asyncio.run(main())
'''


def _normalize_session_string(raw: str) -> str:
    cleaned = "".join(raw.split()).strip()
    if not cleaned:
        return ""
    remainder = len(cleaned) % 4
    if remainder:
        cleaned += "=" * (4 - remainder)
    return cleaned


def emit_log(line: str):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    formatted = f"[{ts}] {line}"
    LOG_HISTORY.append(formatted)
    if MAIN_LOOP and not MAIN_LOOP.is_closed():
        def _push():
            for q in list(LOG_SUBSCRIBERS):
                try:
                    q.put_nowait(formatted)
                except asyncio.QueueFull:
                    pass
        try:
            MAIN_LOOP.call_soon_threadsafe(_push)
        except RuntimeError:
            pass


def _stream_process_output(instance_id: str, proc: subprocess.Popen):
    try:
        assert proc.stdout is not None
        for raw_line in iter(proc.stdout.readline, ""):
            if not raw_line:
                break
            emit_log(f"[{instance_id}] {raw_line.rstrip()}")
    except Exception as exc:
        emit_log(f"[{instance_id}] Log stream error: {exc}")
    finally:
        code = proc.poll()
        if instance_id in INSTANCES:
            INSTANCES[instance_id]["running"] = False
            INSTANCES[instance_id]["pid"] = None
        emit_log(f"[{instance_id}] Process exited with code {code}")


def _parse_env_file(env_path: Path) -> dict[str, str]:
    values = {}
    if not env_path.exists():
        return values
    for line in env_path.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        k = k.strip()
        v = v.strip()
        if len(v) >= 2 and ((v[0] == '"' and v[-1] == '"') or (v[0] == "'" and v[-1] == "'")):
            v = v[1:-1]
        if k in ("TG_OWNER_SESSION", "TG_REP1_SESSION", "TG_REP2_SESSION"):
            v = _normalize_session_string(v)
        values[k] = v
    return values


def _write_env_file(env_path: Path, data: dict[str, str]):
    lines = []
    for key, val in data.items():
        if val == "":
            continue
        safe_val = val.replace("\\", "\\\\").replace('"', '\\"')
        lines.append(f'{key}="{safe_val}"')
    env_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _slug_label(label: str, fallback: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "_", label.strip()).strip("_").lower()
    return cleaned or fallback


def launch_instance_from_env(instance_id: str, env_path: Path) -> dict:
    existing = INSTANCES.get(instance_id)
    if existing and existing.get("running") and existing.get("proc"):
        try:
            existing["proc"].terminate()
        except Exception:
            pass

    RUNNER_SCRIPT_PATH.write_text(USERBOT_CODE, encoding="utf-8")
    env_vars = os.environ.copy()
    env_vars.update(_parse_env_file(env_path))
    env_vars["PYTHONUNBUFFERED"] = "1"

    proc = subprocess.Popen(
        [sys.executable, "-u", str(RUNNER_SCRIPT_PATH)],
        cwd=str(ENV_DIR),
        env=env_vars,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    record = {
        "id": instance_id,
        "env_file": str(env_path),
        "running": True,
        "pid": proc.pid,
        "proc": proc,
    }
    INSTANCES[instance_id] = record
    threading.Thread(
        target=_stream_process_output,
        args=(instance_id, proc),
        daemon=True,
    ).start()
    emit_log(f"[{instance_id}] Saved {env_path} and started process (PID {proc.pid})")
    return record


async def index_handler(request: web.Request) -> web.Response:
    return web.Response(text=HTML_PATH.read_text(encoding="utf-8"), content_type="text/html")


async def start_env_handler(request: web.Request) -> web.Response:
    global INSTANCE_COUNTER
    try:
        payload = await request.json()
    except Exception:
        return web.json_response({"error": "Invalid JSON body"}, status=400)

    api_id = str(payload.get("api_id", "")).strip()
    api_hash = str(payload.get("api_hash", "")).strip()
    session = _normalize_session_string(str(payload.get("session", "")))
    owner_id = str(payload.get("owner_id", "")).strip()
    raw_label = str(payload.get("label", "")).strip()

    if not api_id or not api_hash or not session:
        return web.json_response(
            {"error": "API ID, API Hash, and Session are required before starting."},
            status=400,
        )

    try:
        int(api_id)
    except ValueError:
        return web.json_response({"error": "API ID must be a valid integer."}, status=400)

    INSTANCE_COUNTER += 1
    instance_id = _slug_label(raw_label, f"userbot_{INSTANCE_COUNTER}")
    if instance_id in INSTANCES and INSTANCES[instance_id].get("running"):
        instance_id = f"{instance_id}_{INSTANCE_COUNTER}"

    env_path = ENV_DIR / f"{instance_id}.env"
    env_payload = {
        "TG_API_ID": api_id,
        "TG_API_ID_OWNER": api_id,
        "TG_API_HASH": api_hash,
        "TG_API_HASH_OWNER": api_hash,
        "TG_OWNER_SESSION": session,
    }
    if owner_id:
        env_payload["TG_OWNER_ID"] = owner_id

    _write_env_file(env_path, env_payload)
    rec = launch_instance_from_env(instance_id, env_path)

    return web.json_response({
        "ok": True,
        "instance_id": rec["id"],
        "env_file": rec["env_file"],
        "pid": rec["pid"],
    })


async def stop_instance_handler(request: web.Request) -> web.Response:
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    instance_id = str(payload.get("instance_id", "")).strip()
    rec = INSTANCES.get(instance_id)
    if not rec:
        return web.json_response({"error": "Instance not found"}, status=404)
    proc = rec.get("proc")
    if proc and proc.poll() is None:
        proc.terminate()
    rec["running"] = False
    rec["pid"] = None
    emit_log(f"[{instance_id}] Stop requested")
    return web.json_response({"ok": True, "instance_id": instance_id})


async def instances_handler(request: web.Request) -> web.Response:
    items = [
        {
            "id": r["id"],
            "env_file": r["env_file"],
            "running": bool(r.get("running")) and r.get("proc") is not None and r["proc"].poll() is None,
            "pid": r.get("pid") if (r.get("proc") is not None and r["proc"].poll() is None) else None,
        }
        for r in INSTANCES.values()
    ]
    return web.json_response({"instances": items})


async def logs_handler(request: web.Request) -> web.StreamResponse:
    resp = web.StreamResponse(
        status=200,
        reason="OK",
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
    await resp.prepare(request)

    queue: asyncio.Queue = asyncio.Queue(maxsize=200)
    LOG_SUBSCRIBERS.add(queue)

    try:
        for line in list(LOG_HISTORY):
            await resp.write(f"data: {line}\n\n".encode("utf-8"))

        while True:
            try:
                line = await asyncio.wait_for(queue.get(), timeout=20.0)
                await resp.write(f"data: {line}\n\n".encode("utf-8"))
            except asyncio.TimeoutError:
                await resp.write(b": keepalive\n\n")
    except (asyncio.CancelledError, ConnectionResetError):
        pass
    finally:
        LOG_SUBSCRIBERS.discard(queue)

    return resp


async def health_handler(request: web.Request) -> web.Response:
    return web.Response(text="OK", status=200)


def start_keep_alive_thread():
    global _keep_alive_started
    if _keep_alive_started:
        return
    _keep_alive_started = True

    def ping_loop():
        external_url = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
        while True:
            time.sleep(PING_INTERVAL_SECONDS)
            port = BOUND_PORT or int(os.environ.get("PORT", "10000"))
            target_url = f"{external_url}/health" if external_url else f"http://127.0.0.1:{port}/health"
            try:
                req = urllib.request.Request(target_url, headers={"User-Agent": "RenderKeepAlive/1.0"})
                with urllib.request.urlopen(req, timeout=15) as resp:
                    if resp.status == 200:
                        emit_log(f"[keep-alive] Pinged {target_url} -> 200 OK")
            except Exception as exc:
                emit_log(f"[keep-alive] Ping failed: {exc}")

    threading.Thread(target=ping_loop, name="keep-alive-pinger", daemon=True).start()


def _restore_existing_envs():
    global INSTANCE_COUNTER
    for env_file in sorted(ENV_DIR.glob("*.env")):
        if not _parse_env_file(env_file).get("TG_OWNER_SESSION"):
            continue
        INSTANCE_COUNTER += 1
        inst_id = _slug_label(env_file.stem, f"userbot_{INSTANCE_COUNTER}")
        if inst_id not in INSTANCES:
            launch_instance_from_env(inst_id, env_file)


async def on_startup(app: web.Application):
    global MAIN_LOOP
    MAIN_LOOP = asyncio.get_running_loop()
    start_keep_alive_thread()
    _restore_existing_envs()
    emit_log(f"[controller] Web controller ready (env dir: {ENV_DIR}).")


async def on_cleanup(app: web.Application):
    for rec in INSTANCES.values():
        proc = rec.get("proc")
        if proc and proc.poll() is None:
            proc.terminate()


def create_app() -> web.Application:
    app = web.Application()
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    app.router.add_get("/", index_handler)
    app.router.add_post("/start-env", start_env_handler)
    app.router.add_post("/stop-instance", stop_instance_handler)
    app.router.add_get("/instances", instances_handler)
    app.router.add_get("/logs", logs_handler)
    app.router.add_get("/health", health_handler)
    return app


def _create_bound_socket(host: str, port: int):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind((host, port))
        sock.listen(128)
        return sock
    except OSError as exc:
        sock.close()
        logger.warning("[server] Bind on %s:%s failed (%s); falling back to web.run_app", host, port, exc)
        return None


if __name__ == "__main__":
    host = "0.0.0.0"
    preferred_port = int(os.environ.get("PORT", "10000"))
    sock = _create_bound_socket(host, preferred_port)
    if sock is not None:
        BOUND_PORT = sock.getsockname()[1]
        emit_log(f"[server] Listening on http://{host}:{BOUND_PORT}")
        web.run_app(create_app(), sock=sock, reuse_address=True)
    else:
        BOUND_PORT = preferred_port
        web.run_app(create_app(), host=host, port=preferred_port)
