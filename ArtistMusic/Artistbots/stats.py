# ==========================================================
# Plugin : /stats
# Shows bot database statistics to the owner and sudo users.
# ==========================================================

from pyrogram import filters
from pyrogram.types import Message

from ArtistMusic import app, db

PREFIXES = ["/", "!", "."]


@app.on_message(filters.command(["stats"], prefixes=PREFIXES) & ~app.bl_users)
async def stats_cmd(client, message: Message):
    user = message.from_user
    if not user or user.id not in app.sudoers:
        return await message.reply_text(
            "<blockquote>🚫 Only the bot owner and sudo users can use this command.</blockquote>"
        )

    try:
        groups = await db.get_chats()
        users = await db.get_users()
        total_groups = len(groups)
        total_users = len(users)

        text = (
            "<blockquote>"
            "<b>📊 BOT STATISTICS</b>\n\n"
            f"<b>👥 Total Groups:</b> <code>{total_groups}</code>\n"
            f"<b>👤 Registered Users:</b> <code>{total_users}</code>\n\n"
            "<i>Note: Telegram does not provide a list/count of users who have blocked the bot. "
            "That number cannot be verified unless the bot records delivery failures.</i>"
            "</blockquote>"
        )
        await message.reply_text(text)
    except Exception as error:
        await message.reply_text(
            f"<blockquote>❌ Could not fetch statistics: <code>{type(error).__name__}</code></blockquote>"
        )
