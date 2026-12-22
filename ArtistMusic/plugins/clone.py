"""Secure clone registration commands.

This module registers and manages user-owned bot tokens. It deliberately does
not start clone runtimes: the current ArtistMusic codebase is built around
process-wide global app/db/queue/TgCall objects, so starting another client in
this process would not create an isolated, fully working music bot.
"""
import hashlib
import os

from cryptography.fernet import Fernet, InvalidToken
from pyrogram import filters, types
from pyrogram.errors import BadRequest, Unauthorized

from ArtistMusic import app, db, logger

COLLECTION = db.db.clone_bots
MAX_PER_USER = 1


def _fernet():
    key = os.getenv("CLONE_ENCRYPTION_KEY", "").strip()
    if not key:
        raise RuntimeError("CLONE_ENCRYPTION_KEY is not configured")
    try:
        return Fernet(key.encode())
    except Exception as exc:
        raise RuntimeError("CLONE_ENCRYPTION_KEY must be a valid Fernet key") from exc


def _token_fingerprint(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


async def _verify_token(token: str):
    """Validate token with Telegram getMe using the project's API credentials."""
    from pyrogram import Client

    client = Client(
        name=f"clone_verify_{_token_fingerprint(token)[:12]}",
        api_id=app.api_id,
        api_hash=app.api_hash,
        bot_token=token,
        in_memory=True,
        no_updates=True,
    )
    try:
        await client.start()
        me = await client.get_me()
        return me
    finally:
        if client.is_connected:
            await client.stop()


@app.on_message(filters.command("clone") & filters.private)
async def clone_command(_, message: types.Message):
    if not message.from_user:
        return
    if len(message.command) != 2:
        return await message.reply_text(
            "Usage: `/clone BOT_TOKEN`\n\nSend this command only in the bot's private chat."
        )

    token = message.command[1].strip()
    if len(token) > 128 or ":" not in token:
        return await message.reply_text("❌ Invalid token format. Get a valid token from @BotFather.")

    user_id = message.from_user.id
    existing = await COLLECTION.find_one({"owner_id": user_id})
    if existing:
        return await message.reply_text(
            "⚠️ You already have a registered clone.\nUse `/myclone` to view it or `/delclone` to remove its registration."
        )

    status = await message.reply_text("🔎 Verifying your bot token…")
    try:
        me = await _verify_token(token)
        encrypted = _fernet().encrypt(token.encode()).decode()
        await COLLECTION.insert_one({
            "owner_id": user_id,
            "bot_id": me.id,
            "username": me.username or "",
            "first_name": me.first_name or "",
            "token_encrypted": encrypted,
            "token_fingerprint": _token_fingerprint(token),
            "status": "registered",
            "created_at": __import__("datetime").datetime.utcnow(),
        })
    except (Unauthorized, BadRequest):
        return await status.edit_text("❌ Telegram rejected this token. Check it with @BotFather and try again.")
    except RuntimeError as exc:
        logger.error("Clone encryption configuration error: %s", exc)
        return await status.edit_text(
            "⚠️ Clone registration is not configured yet. The owner must set `CLONE_ENCRYPTION_KEY` in Railway Variables."
        )
    except Exception as exc:
        logger.exception("Clone registration failed")
        return await status.edit_text(f"❌ Could not register this bot: `{type(exc).__name__}`")

    # Never echo the submitted token back to the chat or logs.
    try:
        await message.delete()
    except Exception:
        pass
    await status.edit_text(
        f"✅ Bot token verified and registration saved.\n\n"
        f"🤖 Bot: @{me.username or 'no_username'}\n"
        f"🆔 Bot ID: `{me.id}`\n\n"
        "⚠️ This is registration only. Your clone is not running yet; full music/voice runtime isolation is not implemented in this version."
    )


@app.on_message(filters.command("myclone") & filters.private)
async def myclone_command(_, message: types.Message):
    if not message.from_user:
        return
    record = await COLLECTION.find_one({"owner_id": message.from_user.id})
    if not record:
        return await message.reply_text("You have no registered clone. Use `/clone BOT_TOKEN`.")
    await message.reply_text(
        "📦 **Your Clone Registration**\n"
        f"🤖 Bot: @{record.get('username') or 'unknown'}\n"
        f"🆔 Bot ID: `{record['bot_id']}`\n"
        f"📌 Status: `{record.get('status', 'registered')}`\n\n"
        "The bot is registered but not running as an independent music clone yet."
    )


@app.on_message(filters.command("delclone") & filters.private)
async def delclone_command(_, message: types.Message):
    if not message.from_user:
        return
    result = await COLLECTION.delete_one({"owner_id": message.from_user.id})
    if not result.deleted_count:
        return await message.reply_text("You do not have a registered clone.")
    await message.reply_text("🗑 Your clone registration and encrypted token have been deleted.")


@app.on_message(filters.command("clones") & filters.private & filters.user(app.owner))
async def clones_command(_, message: types.Message):
    records = [record async for record in COLLECTION.find({}, {"token_encrypted": 0, "token_fingerprint": 0})]
    if not records:
        return await message.reply_text("No clone registrations found.")
    lines = ["📊 **Registered Clones**", f"Total: `{len(records)}`", ""]
    for record in records[:50]:
        lines.append(f"• @{record.get('username') or 'unknown'} — owner `{record['owner_id']}` — `{record.get('status', 'registered')}`")
    if len(records) > 50:
        lines.append(f"\nShowing first 50 of {len(records)} records.")
    await message.reply_text("\n".join(lines))
