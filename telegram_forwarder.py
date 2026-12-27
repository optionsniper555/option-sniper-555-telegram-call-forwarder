import os
import re
import asyncio
import socket
import logging
from collections import OrderedDict

import aiohttp
from dotenv import load_dotenv

from telethon import TelegramClient, events
from telethon.extensions import html
from telethon.sessions import StringSession


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

load_dotenv()

API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH")
BOT_TOKEN = os.getenv("BOT_TOKEN")
SOURCE_CHAT_ID = int(os.getenv("SOURCE_CHAT_ID", "0"))
DESTINATION_CHAT_ID = int(os.getenv("DESTINATION_CHAT_ID", "0"))
SESSION_STRING = os.getenv("SESSION_STRING")

if not all([API_ID, API_HASH, BOT_TOKEN, SOURCE_CHAT_ID,
            DESTINATION_CHAT_ID, SESSION_STRING]):
    raise ValueError("Missing configuration. Check your environment variables.")

BOT_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
MAX_TRACKED_MESSAGES = 1000

# Source message ID -> destination message ID (bounded to prevent memory growth)
forwarded_call_map = OrderedDict()

# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


# --------------------------------------------------
# PRE-COMPILED REGEX PATTERNS (FOR SPEED)
# --------------------------------------------------

HTML_TAG_RE = re.compile(r"<[^>]+>")

INDEX_RE = re.compile(
    r"\b(SENSEX|NIFTY|BANKNIFTY|FINNIFTY|MIDCPNIFTY|BANKEX)\b",
    re.IGNORECASE
)
OPTION_TYPE_RE = re.compile(r"\b(CE|PE)\b", re.IGNORECASE)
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

JUNK_CUTOFF_RE = re.compile(
    r"(?:https?://|www\.|\b(?:"
    r"for\s+risk|risk\s+disclosures?|disclosures?|disclaimers?"
    r"|mitc|investor\s+charter|sebi|website|join|channel|visit\s+(?:our|my)"
    r")\b)",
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


def clean_call(message_html, is_reply=False):
    """
    Extracts only the core option call lines while preserving original
    Telegram formatting (bold, italic, etc.) and blank-line spacing.
    For replies to tracked calls, keeps the update text and trims any
    promo/link/disclaimer text from the point it starts.
    """
    if not message_html:
        return None

    plain_full = HTML_TAG_RE.sub("", message_html).strip()
    if not plain_full:
        return None

    # 1. Handle replies to already-forwarded calls (e.g., "SL Update 00", "Target 1 hit")
    if is_reply:
        kept_reply_lines = []
        for raw_line in message_html.splitlines():
            plain_line = HTML_TAG_RE.sub("", raw_line).strip()

            if not plain_line:
                if kept_reply_lines:
                    kept_reply_lines.append("")
                continue

            cleaned_line = JUNK_CUTOFF_RE.split(raw_line, maxsplit=1)[0].rstrip()

            if HTML_TAG_RE.sub("", cleaned_line).strip():
                kept_reply_lines.append(cleaned_line)

        while kept_reply_lines and kept_reply_lines[-1] == "":
            kept_reply_lines.pop()

        if not kept_reply_lines:
            return None

        return _close_unclosed_html_tags("\n".join(kept_reply_lines))

    # 2. For new messages, verify it's an actual option call
    if not (
        INDEX_RE.search(plain_full)
        and OPTION_TYPE_RE.search(plain_full)
        and ENTRY_RE.search(plain_full)
    ):
        return None

    # 3. Whitelist only lines that belong to the trade setup, preserving blank lines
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
        return None

    return _close_unclosed_html_tags("\n".join(kept_lines))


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
# SEND TEXT & PHOTO
# --------------------------------------------------

async def send_text(session, text, reply_to_message_id=None):
    if not text:
        return None

    data = {
        "chat_id": DESTINATION_CHAT_ID,
        "text": text,
        "parse_mode": "HTML"
    }

    if reply_to_message_id:
        data["reply_to_message_id"] = reply_to_message_id

    result = await api_request(session, "sendMessage", data)
    return result.get("message_id") if result else None


async def send_photo(session, photo_bytes, caption=None, reply_to_message_id=None):
    """
    Sends a photo and its caption.
    Telegram photo captions have a 1024-character limit.
    Any remaining caption text is sent separately.
    """
    caption = caption or ""
    photo_caption = caption[:1024]
    remaining_caption = caption[1024:]

    form = aiohttp.FormData()
    form.add_field("chat_id", str(DESTINATION_CHAT_ID))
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
            remaining_caption.strip(),
            reply_to_message_id=destination_message_id
        )

    return destination_message_id


# --------------------------------------------------
# MAIN AUTOMATION
# --------------------------------------------------

async def main():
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

        await client.start()

        print("Personal Telegram account connected!", flush=True)
        print("Automation is running!", flush=True)
        print("Listening for trading calls...", flush=True)

        keepalive_task = asyncio.create_task(keep_connection_warm(session))

        # ------------------------------------------
        # HANDLE INCOMING SOURCE MESSAGES
        # ------------------------------------------

        @client.on(events.NewMessage(chats=SOURCE_CHAT_ID))
        async def handle_message(event):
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

                destination_reply_id = (
                    forwarded_call_map.get(reply_to_source_id)
                    if reply_to_source_id else None
                )

                is_tracked_reply = destination_reply_id is not None

                cleaned_text = clean_call(
                    original_text,
                    is_reply=is_tracked_reply
                )

                if not cleaned_text:
                    logging.info("Skipped message ID: %s", message.id)
                    return

                destination_message_id = None

                if message.photo:
                    print("Photo trading call received:", message.id, flush=True)
                    photo_bytes = await client.download_media(message, file=bytes)

                    if not photo_bytes:
                        logging.error("Could not download photo: %s", message.id)
                        return

                    destination_message_id = await send_photo(
                        session,
                        photo_bytes,
                        caption=cleaned_text,
                        reply_to_message_id=destination_reply_id
                    )
                else:
                    print("Text trading call received:", message.id, flush=True)
                    destination_message_id = await send_text(
                        session,
                        cleaned_text,
                        reply_to_message_id=destination_reply_id
                    )

                if destination_message_id:
                    forwarded_call_map[message.id] = destination_message_id
                    if len(forwarded_call_map) > MAX_TRACKED_MESSAGES:
                        forwarded_call_map.popitem(last=False)

                    print(
                        "Successfully forwarded:",
                        message.id,
                        "->",
                        destination_message_id,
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