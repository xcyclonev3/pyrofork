#  Pyrogram - Telegram MTProto API Client Library for Python
#
#  This file is part of Pyrogram.
#
#  Pyrogram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Pyrogram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Pyrogram.  If not, see <http://www.gnu.org/licenses/>.


from typing import Union

import pyrogram
from pyrogram import types
from pyrogram.errors import RPCError


async def copied_inline_button(client: "pyrogram.Client", button) -> "types.InlineKeyboardButton":
    """A button of a message the account didn't send, as it can be copied, as TDLib copies the buttons of rich
    messages: links, copy buttons and user profiles stay; login buttons become links; the other buttons, which act on
    behalf of the bot that sends them (callbacks, web apps, inline queries, games, payments), are disabled. Copied as
    they are, their data would come to this bot from someone else, and a web app would get this bot's user data."""
    if not isinstance(button, types.InlineKeyboardButton):  # InlineKeyboardButtonBuy
        return types.InlineKeyboardButton(text=getattr(button, "text", ""), is_disabled=True)

    style = {"style": button.style, "icon_custom_emoji_id": button.icon_custom_emoji_id}

    if button.url is not None:
        return types.InlineKeyboardButton(text=button.text, url=button.url, **style)

    if button.copy_text is not None:
        return types.InlineKeyboardButton(text=button.text, copy_text=button.copy_text, **style)

    if button.login_url is not None:
        return types.InlineKeyboardButton(text=button.text, url=button.login_url.url, **style)

    if button.user_id is not None:
        try:
            await client.resolve_peer(button.user_id)
        except (KeyError, ValueError, RPCError):
            # A user this account can't reach: a link opens its profile for those who can
            return types.InlineKeyboardButton(text=button.text, url=f"tg://user?id={button.user_id}", **style)

        return types.InlineKeyboardButton(text=button.text, user_id=button.user_id, **style)

    return types.InlineKeyboardButton(text=button.text, is_disabled=True, **style)


async def copied_reply_markup(
    client: "pyrogram.Client",
    reply_markup: Union[
        "types.InlineKeyboardMarkup",
        "types.ReplyKeyboardMarkup",
        "types.ReplyKeyboardRemove",
        "types.ForceReply"
    ]
):
    """The reply markup of a message the account didn't send, as it can be copied (see copied_inline_button)."""
    if isinstance(reply_markup, types.InlineKeyboardMarkup):
        # Not a comprehension in a comprehension: an await there is a SyntaxError before Python 3.11
        rows = []

        for row in reply_markup.inline_keyboard:
            rows.append([await copied_inline_button(client, button) for button in row])

        return types.InlineKeyboardMarkup(rows)

    if isinstance(reply_markup, types.ReplyKeyboardMarkup):
        # A web app opened from the keyboard would get this bot's user data: it's only a text button in a copy
        keyboard = [
            [
                types.KeyboardButton(
                    text=button.text, style=button.style, icon_custom_emoji_id=button.icon_custom_emoji_id
                )
                if isinstance(button, types.KeyboardButton) and button.web_app is not None
                else button
                for button in row
            ]
            for row in reply_markup.keyboard
        ]

        return types.ReplyKeyboardMarkup(
            keyboard=keyboard,
            is_persistent=reply_markup.is_persistent,
            resize_keyboard=reply_markup.resize_keyboard,
            one_time_keyboard=reply_markup.one_time_keyboard,
            selective=reply_markup.selective,
            placeholder=reply_markup.placeholder,
            force_reply=reply_markup.force_reply
        )

    return reply_markup
