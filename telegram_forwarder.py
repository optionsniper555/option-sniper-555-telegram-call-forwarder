import os
import re
import asyncio
import socket
import logging
from collections import OrderedDict
from datetime import datetime, timezone, timedelta

import aiohttp
from dotenv import load_dotenv

from telethon import TelegramClient, events
from telethon.extensions import html
from telethon.sessions import StringSession


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

load_dotenv()

API_ID = int((os.getenv("API_ID") or "").strip() or "0")
API_HASH = (os.getenv("API_HASH") or "").strip()
BOT_TOKEN = (os.getenv("BOT_TOKEN") or "").strip()
SOURCE_CHAT_ID = int((os.getenv("SOURCE_CHAT_ID") or "").strip() or "0")
FREE_GROUP_ID = int((os.getenv("FREE_GROUP_ID") or "").strip() or "0")
PREMIUM_GROUP_ID = int((os.getenv("PREMIUM_GROUP_ID") or "").strip() or "0")
SESSION_STRING = (os.getenv("SESSION_STRING") or "").strip()

required_vars = {
    "API_ID": API_ID,
    "API_HASH": API_HASH,
    "BOT_TOKEN": BOT_TOKEN,
    "SOURCE_CHAT_ID": SOURCE_CHAT_ID,
    "FREE_GROUP_ID": FREE_GROUP_ID,
    "PREMIUM_GROUP_ID": PREMIUM_GROUP_ID,
    "SESSION_STRING": SESSION_STRING,
}
missing = [name for name, value in required_vars.items() if not value]
if missing:
    raise ValueError(f"Missing configuration: {', '.join(missing)}")

BOT_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
MAX_TRACKED_MESSAGES = 1000
IST = timezone(timedelta(hours=5, minutes=30))

# source_msg_id -> {dest_chat_id: dest_msg_id}
forwarded_call_map = OrderedDict()

# Tracks the IST date when the 1st option call was sent to FREE_GROUP_ID
first_call_date = None

# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def get_today_ist():
    return datetime.now(IST).date()


# --------------------------------------------------
# PRE-COMPILED REGEX PATTERNS (0 MS SPEED)
# --------------------------------------------------

HTML_TAG_RE = re.compile(r"<[^>]+>")

# 1. Main Trade Call detection (Index Options + Stock Options)
STRIKE_OPTION_RE = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:CE|PE)\b",
    re.IGNORECASE
)
ENTRY_RE = re.compile(
    r"\b(buy|sell|cmp|entry|above|below|around|near)\b",
    re.IGNORECASE
)

CALL_LINE_RE = re.compile(
    r"\b("
    r"SENSEX|NIFTY|BANKNIFTY|FINNIFTY|MIDCPNIFTY|BANKEX"
    r"|CE|PE"
    r"|buy|sell|above|below|around|near|entry|cmp"
    r"|target|tgt|t1|t2|t3"
    r"|sl|stop\s*loss|stoploss"
    r")\b",
    re.IGNORECASE
)

# 2. Inline cutoff for disclaimers/links at the bottom of valid calls/replies
JUNK_CUTOFF_RE = re.compile(
    r"(?:https?://|www\.|\b(?:"
    r"for\s+risk|risk\s+disclosures?|disclosures?|disclaimers?"
    r"|mitc|investor\s+charter|sebi|website|join|channel|visit\s+(?:our|my)"
    r")\b)",
    re.IGNORECASE
)

# 3. Promo, screenshot requests, handles, & performance recaps (BLOCK)
PROMO_OR_RECAP_RE = re.compile(
    r"(?:@\w+|https?://|www\.|\b(?:"
    r"screenshots?|review|bhejo|performance|since\s+morning"
    r"|trades?\s+given|all\s+\d*\s*trades?\s+hit"
    r"|profit(?:/loss)?\s+you\s+book|send\s+screenshot"
    r"|join|channel|website|dm\b|contact|fee|offer|discount"
    r"|premium\s+(?:group|channel|plan|service|membership)"
    r")\b)",
    re.IGNORECASE
)

# 4. Standalone Market Commentary (ALLOW if not promo/recap)
COMMENTARY_RE = re.compile(
    r"\b("
    r"market|movement|support|resistance|breakout|sideways|volatile"
    r"|capital\s+protection|no\s+trade|new\s+trade|avoid|wait\s+for"
    r"|limited\s+risk|buffer|spike"
    r")\b",
    re.IGNORECASE
)

FORMAT_TAGS = ("b", "strong", "i", "em", "u", "s", "code")
OPEN_TAG_RES = {
    tag: re.compile(rf"<{tag}\b[^>]*>", re.IGNORECASE) for tag in FORMAT_TAGS
}
CLOSE_TAG_RES = {
    tag: re.compile(rf"</{tag}>", re.IGNORECASE) for tag in FORMAT_TAGS
}


# --------------------------------------------------
# CLEAN AND FILTER MESSAGES
# --------------------------------------------------

def _close_unclosed_html_tags(text):
    """
    Ensures any HTML formatting tags left open after trimming lines
    are properly closed so Telegram does not reject the message.
    """
    for tag in FORMAT_TAGS:
        opens = len(OPEN_TAG_RES[tag].findall(text))
        closes = len(CLOSE_TAG_RES[tag].findall(text))
        if opens > closes:
            text += f"</{tag}>" * (opens - closes)
    return text


def _clean_lines_with_cutoff(message_html):
    """
    Preserves formatting and blank lines while trimming inline
    disclaimers/links from the point they start.
    """
    kept_lines = []
    for raw_line in message_html.splitlines():
        plain_line = HTML_TAG_RE.sub("", raw_line).strip()

        if not plain_line:
            if kept_lines:
                kept_lines.append("")
            continue

        cleaned_line = JUNK_CUTOFF_RE.split(raw_line, maxsplit=1)[0].rstrip()

        if HTML_TAG_RE.sub("", cleaned_line).strip():
            kept_lines.append(cleaned_line)

    while kept_lines and kept_lines[-1] == "":
        kept_lines.pop()

    if not kept_lines:
        return None

    return _close_unclosed_html_tags("\n".join(kept_lines))


def clean_call(message_html, is_reply=False):
    """
    Returns (cleaned_text, msg_type) where msg_type is:
      - "reply"      : Reply to a tracked call (Active, Wait, SL, Exit, Price ticks)
      - "call"       : New option trade call (Index or Stock, disclaimers stripped)
      - "commentary" : Standalone market/risk commentary (no promo/recap)
    Returns (None, None) if the message should be skipped.
    """
    if not message_html:
        return None, None

    plain_full = HTML_TAG_RE.sub("", message_html).strip()
    if not plain_full:
        return None, None

    # 1. Replies to already-forwarded calls (Active, Wait, SL, Exit, 20💥💥💥, etc.)
    if is_reply:
        if PROMO_OR_RECAP_RE.search(plain_full):
            return None, None
        cleaned = _clean_lines_with_cutoff(message_html)
        return (cleaned, "reply") if cleaned else (None, None)

    # 2. New main option call (Index Options + Stock Options)
    if (
        STRIKE_OPTION_RE.search(plain_full)
        and ENTRY_RE.search(plain_full)
    ):
        kept_lines = []
        for raw_line in message_html.splitlines():
            plain_line = HTML_TAG_RE.sub("", raw_line).strip()

            if not plain_line:
                if kept_lines:
                    kept_lines.append("")
                continue

            cleaned_line = JUNK_CUTOFF_RE.split(raw_line, maxsplit=1)[0].rstrip()
            cleaned_plain = HTML_TAG_RE.sub("", cleaned_line).strip()

            if not cleaned_plain:
                continue

            if CALL_LINE_RE.search(cleaned_plain):
                kept_lines.append(cleaned_line)

        while kept_lines and kept_lines[-1] == "":
            kept_lines.pop()

        if not kept_lines:
            return None, None

        return _close_unclosed_html_tags("\n".join(kept_lines)), "call"

    # 3. Block promos, screenshot requests, handles, and performance recaps
    if PROMO_OR_RECAP_RE.search(plain_full):
        return None, None

    # 4. Allow standalone market/risk commentary
    if COMMENTARY_RE.search(plain_full):
        cleaned = _clean_lines_with_cutoff(message_html)
        return (cleaned, "commentary") if cleaned else (None, None)

    return None, None


# --------------------------------------------------
# TELEGRAM BOT API REQUESTS
# --------------------------------------------------

async def api_request(session, method, data=None):
    """
    Sends a request to Telegram Bot API.
    Retries temporary network/server errors.
    """
    url = f"{BOT_API}/{method}"

    for attempt in range(3):
        try:
            async with session.post(url, data=data) as response:
                result = await response.json(content_type=None)

                if response.status == 429 or response.status >= 500:
                    if attempt < 2:
                        retry_after = result.get(
                            "parameters", {}
                        ).get("retry_after", 2)
                        await asyncio.sleep(min(retry_after, 30))
                        continue

                if not result.get("ok"):
                    logging.error("Telegram API error in %s: %s", method, result)
                    return None

                return result.get("result")

        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            logging.warning(
                "Network error in %s (attempt %s): %s",
                method,
                attempt + 1,
                type(error).__name__
            )
            if attempt < 2:
                await asyncio.sleep(2 ** attempt)

        except Exception:
            logging.exception("Unexpected error in Telegram API request")
            return None

    logging.error("Request failed after retries: %s", method)
    return None


async def keep_connection_warm(session):
    """
    Keeps the TCP/TLS connection to api.telegram.org warm during quiet periods
    so trading calls are sent with zero handshake delay.
    """
    while True:
        await asyncio.sleep(40)
        try:
            await api_request(session, "getMe")
        except asyncio.CancelledError:
            break
        except Exception:
            pass


# --------------------------------------------------
# SEND TEXT & PHOTO (PER DESTINATION)
# --------------------------------------------------

async def send_text(session, chat_id, text, reply_to_message_id=None):
    if not text:
        return None

    data = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML"
    }

    if reply_to_message_id:
        data["reply_to_message_id"] = reply_to_message_id

    result = await api_request(session, "sendMessage", data)
    return result.get("message_id") if result else None


async def send_photo(session, chat_id, photo_bytes, caption=None, reply_to_message_id=None):
    """
    Sends a photo and its caption.
    Telegram photo captions have a 1024-character limit.
    Any remaining caption text is sent separately.
    """
    caption = caption or ""
    photo_caption = caption[:1024]
    remaining_caption = caption[1024:]

    form = aiohttp.FormData()
    form.add_field("chat_id", str(chat_id))
    form.add_field(
        "photo",
        photo_bytes,
        filename="photo.jpg",
        content_type="image/jpeg"
    )

    if photo_caption:
        form.add_field("caption", photo_caption)
        form.add_field("parse_mode", "HTML")

    if reply_to_message_id:
        form.add_field("reply_to_message_id", str(reply_to_message_id))

    result = await api_request(session, "sendPhoto", form)
    if not result:
        return None

    destination_message_id = result.get("message_id")

    if remaining_caption.strip():
        await send_text(
            session,
            chat_id,
            remaining_caption.strip(),
            reply_to_message_id=destination_message_id
        )

    return destination_message_id


# --------------------------------------------------
# STARTUP CHECK (RESTART-SAFE FREE GROUP GUARD)
# --------------------------------------------------

async def sync_free_group_status(client):
    """
    Checks today's messages in FREE_GROUP_ID on startup.
    Only marks today's free call as used if an actual option call (Index or Stock)
    was already sent (ignoring standalone market commentary).
    """
    global first_call_date
    today = get_today_ist()
    try:
        recent = await client.get_messages(FREE_GROUP_ID, limit=20)
        for msg in recent:
            if not msg.date:
                continue
            msg_date_ist = msg.date.astimezone(IST).date()
            if msg_date_ist < today:
                break
            if msg_date_ist == today and msg.message:
                if (
                    STRIKE_OPTION_RE.search(msg.message)
                    and ENTRY_RE.search(msg.message)
                ):
                    first_call_date = today
                    print(
                        "Startup check: Free group already received today's call "
                        f"({first_call_date}). Sending remaining calls to Premium only.",
                        flush=True
                    )
                    break
    except Exception as error:
        logging.warning("Could not check Free group history on startup: %s", error)


# --------------------------------------------------
# MAIN AUTOMATION
# --------------------------------------------------

async def main():
    global first_call_date
    print("Connecting to Telegram...", flush=True)

    client = TelegramClient(
        StringSession(SESSION_STRING),
        API_ID,
        API_HASH
    )

    connector = aiohttp.TCPConnector(
        family=socket.AF_INET,
        keepalive_timeout=60,
        enable_cleanup_closed=True
    )

    timeout = aiohttp.ClientTimeout(
        total=30,
        connect=15,
        sock_connect=15,
        sock_read=15
    )

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout
    ) as session:

        bot_info = await api_request(session, "getMe")
        if not bot_info:
            print("Bot authentication failed. Check BOT_TOKEN.", flush=True)
            return

        print("Bot connected:", bot_info.get("username"), flush=True)
        print("Free Group ID:", FREE_GROUP_ID, flush=True)
        print("Premium Group ID:", PREMIUM_GROUP_ID, flush=True)

        await client.start()
        await sync_free_group_status(client)

        print("Personal Telegram account connected!", flush=True)
        print("Automation is running!", flush=True)
        print("Listening for trading calls...", flush=True)

        keepalive_task = asyncio.create_task(keep_connection_warm(session))

        # ------------------------------------------
        # HANDLE INCOMING SOURCE MESSAGES
        # ------------------------------------------

        @client.on(events.NewMessage(chats=SOURCE_CHAT_ID))
        async def handle_message(event):
            global first_call_date
            message = event.message

            try:
                original_text = html.unparse(
                    message.message or "",
                    message.entities or []
                )

                reply_to_source_id = (
                    message.reply_to.reply_to_msg_id
                    if message.reply_to else None
                )

                reply_map = (
                    forwarded_call_map.get(reply_to_source_id)
                    if reply_to_source_id else None
                )

                is_tracked_reply = reply_map is not None

                cleaned_text, msg_type = clean_call(
                    original_text,
                    is_reply=is_tracked_reply
                )

                if not cleaned_text:
                    logging.info("Skipped message ID: %s", message.id)
                    return

                # Decide target groups
                if msg_type == "reply":
                    # Reply goes only to the group(s) that received the original call
                    target_chats = list(reply_map.keys())

                elif msg_type == "call":
                    today = get_today_ist()
                    if first_call_date != today:
                        # 1st call of the day -> Free + Premium
                        target_chats = [FREE_GROUP_ID, PREMIUM_GROUP_ID]
                        first_call_date = today
                    else:
                        # 2nd+ call of the day -> Premium only
                        target_chats = [PREMIUM_GROUP_ID]

                else:
                    # Standalone market commentary -> Free + Premium
                    target_chats = [FREE_GROUP_ID, PREMIUM_GROUP_ID]

                photo_bytes = None
                if message.photo:
                    print(f"Photo ({msg_type}) received:", message.id, flush=True)
                    photo_bytes = await client.download_media(message, file=bytes)
                    if not photo_bytes:
                        logging.error("Could not download photo: %s", message.id)
                        return
                else:
                    print(f"Text ({msg_type}) received:", message.id, flush=True)

                # Send concurrently to all target groups
                async def _deliver(dest_id):
                    dest_reply_id = reply_map.get(dest_id) if reply_map else None
                    if photo_bytes:
                        msg_id = await send_photo(
                            session,
                            dest_id,
                            photo_bytes,
                            caption=cleaned_text,
                            reply_to_message_id=dest_reply_id
                        )
                    else:
                        msg_id = await send_text(
                            session,
                            dest_id,
                            cleaned_text,
                            reply_to_message_id=dest_reply_id
                        )
                    return dest_id, msg_id

                results = await asyncio.gather(
                    *(_deliver(dest_id) for dest_id in target_chats)
                )

                sent_map = {
                    dest_id: msg_id for dest_id, msg_id in results if msg_id
                }

                if sent_map:
                    forwarded_call_map[message.id] = sent_map
                    if len(forwarded_call_map) > MAX_TRACKED_MESSAGES:
                        forwarded_call_map.popitem(last=False)

                    print(
                        "Successfully forwarded:",
                        message.id,
                        "->",
                        sent_map,
                        flush=True
                    )
                else:
                    logging.error(
                        "Forwarding failed for source message: %s",
                        message.id
                    )

            except Exception:
                logging.exception(
                    "Error processing source message ID: %s",
                    message.id
                )

        try:
            await client.run_until_disconnected()
        finally:
            keepalive_task.cancel()
            await client.disconnect()


# --------------------------------------------------
# START
# --------------------------------------------------

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nAutomation stopped by user.", flush=True)
    except Exception:
        logging.exception("Automation stopped due to an error.")