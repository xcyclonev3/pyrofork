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


from datetime import datetime
from typing import List, Optional, Union

import pyrogram
from pyrogram import enums, raw, types, utils


async def send_widget_media(
    client: "pyrogram.Client",
    chat_id: Union[int, str],
    media: "raw.base.InputMedia",
    *,
    caption: str = "",
    parse_mode: Optional["enums.ParseMode"] = None,
    caption_entities: List["types.MessageEntity"] = None,
    show_caption_above_media: bool = None,
    disable_notification: bool = None,
    message_thread_id: int = None,
    business_connection_id: str = None,
    reply_to_message_id: int = None,
    reply_to_chat_id: Union[int, str] = None,
    quote_text: str = None,
    quote_entities: List["types.MessageEntity"] = None,
    schedule_date: datetime = None,
    protect_content: bool = None,
    allow_paid_broadcast: bool = None,
    message_effect_id: int = None,
    reply_markup: Union[
        "types.InlineKeyboardMarkup",
        "types.ReplyKeyboardMarkup",
        "types.ReplyKeyboardRemove",
        "types.ForceReply"
    ] = None
) -> "types.Message":
    """Send a message with a widget: what send_widget and send_shared_widget have in common."""
    message, entities = (await utils.parse_text_entities(client, caption, parse_mode, caption_entities)).values()

    reply_to = await utils.get_reply_to(
        client=client,
        chat_id=chat_id,
        reply_to_message_id=reply_to_message_id,
        message_thread_id=message_thread_id,
        reply_to_chat_id=reply_to_chat_id,
        quote_text=quote_text,
        quote_entities=quote_entities,
        parse_mode=parse_mode
    )

    rpc = raw.functions.messages.SendMedia(
        peer=await client.resolve_peer(chat_id),
        media=media,
        message=message,
        entities=entities,
        random_id=client.rnd_id(),
        invert_media=show_caption_above_media,
        silent=disable_notification or None,
        reply_to=reply_to,
        schedule_date=utils.datetime_to_timestamp(schedule_date),
        noforwards=protect_content,
        allow_paid_floodskip=allow_paid_broadcast,
        effect=message_effect_id,
        reply_markup=await reply_markup.write(client) if reply_markup else None
    )

    if business_connection_id is not None:
        r = await client.invoke(
            raw.functions.InvokeWithBusinessConnection(connection_id=business_connection_id, query=rpc)
        )
    else:
        r = await client.invoke(rpc)

    for i in r.updates:
        if isinstance(i, (raw.types.UpdateNewMessage,
                          raw.types.UpdateNewChannelMessage,
                          raw.types.UpdateNewScheduledMessage,
                          raw.types.UpdateBotNewBusinessMessage)):
            return await types.Message._parse(
                client, i.message,
                {i.id: i for i in r.users},
                {i.id: i for i in r.chats},
                is_scheduled=isinstance(i, raw.types.UpdateNewScheduledMessage),
                business_connection_id=business_connection_id
            )
