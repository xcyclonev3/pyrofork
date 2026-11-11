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
from pyrogram import enums, raw, types
from .send_widget_media import send_widget_media


class SendWidget:
    async def send_widget(
        self: "pyrogram.Client",
        chat_id: Union[int, str],
        html: str,
        width: int = None,
        height: int = None,
        public_data: str = None,
        chat_data: str = None,
        allow_queries: bool = None,
        is_shared: bool = None,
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
        """Send a message with an HTML widget.

        In the production environment, widgets can be sent only to private chats for now, and sent widgets
        automatically have protected content, so that they can't be forwarded.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target chat.

            html (``str``):
                HTML code of the widget, 1-32768 bytes, at most 4096 bytes once compressed by zlib at the highest level.

            width (``int``, *optional*):
                Width of the widget in logical pixels; omit it if the widget must occupy the whole width of the message
                bubble. Apps clamp it from 200 to the width of the message bubble.

            height (``int``, *optional*):
                Height of the widget in logical pixels; omit it if the height of the widget isn't fixed. Apps clamp it
                to 50-600.

            public_data (``str``, *optional*):
                Public data of the widget, 0-1024 bytes, which will be available wherever the widget is shown. All
                messages with a shared widget have the same public data.

            chat_data (``str``, *optional*):
                Data of the widget which is specific to the message, 0-1024 bytes.

            allow_queries (``bool``, *optional*):
                Pass True to allow the widget to send queries to the bot (see
                :meth:`~pyrogram.Client.on_widget_query`).

            is_shared (``bool``, *optional*):
                Pass True to create a shared widget, which can be sent again with
                :meth:`~pyrogram.Client.send_shared_widget`.

            caption (``str``, *optional*):
                Widget caption, 0-1024 characters after entities parsing.

            parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

            caption_entities (List of :obj:`~pyrogram.types.MessageEntity`):
                List of special entities that appear in the caption, which can be specified instead of *parse_mode*.

            show_caption_above_media (``bool``, *optional*):
                Pass True if the caption must be shown above the widget.

            disable_notification (``bool``, *optional*):
                Sends the message silently.
                Users will receive a notification with no sound.

            message_thread_id (``int``, *optional*):
                Unique identifier for the target message thread (topic) of the forum; for forum supergroups and
                private chats of bots with forum topic mode enabled only.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection on behalf of which the message will be sent.

            reply_to_message_id (``int``, *optional*):
                If the message is a reply, ID of the original message.

            reply_to_chat_id (``int`` | ``str``, *optional*):
                Unique identifier for the origin chat, for a reply to a message from another chat.

            quote_text (``str``, *optional*):
                Text to quote, for replies only.

            quote_entities (List of :obj:`~pyrogram.types.MessageEntity`, *optional*):
                List of special entities that appear in quote_text, which can be specified instead of *parse_mode*.

            schedule_date (:py:obj:`~datetime.datetime`, *optional*):
                Date when the message will be automatically sent.

            protect_content (``bool``, *optional*):
                Protects the contents of the sent message from forwarding and saving.
                Sent widgets always have protected content, for now.

            allow_paid_broadcast (``bool``, *optional*):
                Pass True to allow up to 1000 messages per second, ignoring broadcasting limits for a fee of 0.1
                Telegram Stars per message, withdrawn from the bot's balance.

            message_effect_id (``int`` ``64-bit``, *optional*):
                Unique identifier of the message effect to be added to the message; for private chats only.

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup` | :obj:`~pyrogram.types.ReplyKeyboardMarkup` | :obj:`~pyrogram.types.ReplyKeyboardRemove` | :obj:`~pyrogram.types.ForceReply`, *optional*):
                Additional interface options. An object for an inline keyboard, custom reply keyboard,
                instructions to remove reply keyboard or to force a reply from the user.

        Returns:
            :obj:`~pyrogram.types.Message`: On success, the sent message is returned.

        Raises:
            ValueError: If *html* is empty.

        Example:
            .. code-block:: python

                await app.send_widget(chat_id, "<b>Hello</b>", height=120, allow_queries=True)
        """
        if not html:
            raise ValueError("The HTML of the widget can't be empty")

        return await send_widget_media(
            self, chat_id,
            raw.types.InputMediaWidget(
                html=html,
                # As TDLib: no size is 0
                width=width or 0,
                height=height or 0,
                public_data=public_data,
                chat_data=chat_data,
                allow_queries=allow_queries,
                shared_widget=is_shared
            ),
            caption=caption,
            parse_mode=parse_mode,
            caption_entities=caption_entities,
            show_caption_above_media=show_caption_above_media,
            disable_notification=disable_notification,
            message_thread_id=message_thread_id,
            business_connection_id=business_connection_id,
            reply_to_message_id=reply_to_message_id,
            reply_to_chat_id=reply_to_chat_id,
            quote_text=quote_text,
            quote_entities=quote_entities,
            schedule_date=schedule_date,
            protect_content=protect_content,
            allow_paid_broadcast=allow_paid_broadcast,
            message_effect_id=message_effect_id,
            reply_markup=reply_markup
        )
