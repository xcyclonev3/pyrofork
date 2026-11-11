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
from pyrogram import raw, types, utils
from .inline_session import get_session


async def edit_raw_media(
    client: "pyrogram.Client",
    media: "raw.base.InputMedia",
    chat_id: Union[int, str] = None,
    message_id: int = None,
    inline_message_id: str = None,
    reply_markup: "types.InlineKeyboardMarkup" = None,
    business_connection_id: str = None
) -> Union["types.Message", bool]:
    """Replace the media of a message with a raw InputMedia, keeping its text.

    The message is the one of *chat_id* and *message_id*, or the inline message of *inline_message_id* sent via the
    bot, which is edited on its own data center. Returns the edited message, or True for an inline message.
    """
    if inline_message_id is None:
        if chat_id is None or message_id is None:
            raise ValueError("chat_id and message_id are required unless inline_message_id is given")
    elif chat_id is not None or message_id is not None:
        raise ValueError("Pass either chat_id and message_id or inline_message_id, not both")
    elif business_connection_id is not None:
        raise ValueError("Inline messages can't be edited on behalf of a business connection")

    if inline_message_id is not None:
        unpacked = utils.unpack_inline_message_id(inline_message_id)
        rpc = raw.functions.messages.EditInlineBotMessage(
            id=unpacked,
            media=media,
            reply_markup=await reply_markup.write(client) if reply_markup else None
        )

        session = await get_session(client, unpacked.dc_id)

        return await session.invoke(rpc, sleep_threshold=client.sleep_threshold)

    rpc = raw.functions.messages.EditMessage(
        peer=await client.resolve_peer(chat_id),
        id=message_id,
        media=media,
        reply_markup=await reply_markup.write(client) if reply_markup else None
    )

    if business_connection_id is not None:
        rpc = raw.functions.InvokeWithBusinessConnection(connection_id=business_connection_id, query=rpc)

    r = await client.invoke(rpc)

    for update in r.updates:
        if isinstance(update, (raw.types.UpdateEditMessage,
                               raw.types.UpdateEditChannelMessage,
                               raw.types.UpdateBotEditBusinessMessage)):
            return await types.Message._parse(
                client, update.message,
                {i.id: i for i in r.users},
                {i.id: i for i in r.chats},
                business_connection_id=business_connection_id
            )
