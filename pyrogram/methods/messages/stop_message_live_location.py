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
from pyrogram import raw
from pyrogram import types
from .raw_media_edit import edit_raw_media


class StopMessageLiveLocation:
    async def stop_message_live_location(
        self: "pyrogram.Client",
        chat_id: Union[int, str] = None,
        message_id: int = None,
        inline_message_id: str = None,
        reply_markup: "types.InlineKeyboardMarkup" = None,
        business_connection_id: str = None
    ) -> Union["types.Message", bool]:
        """Stop updating a live location message before its *live_period* expires.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            chat_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of the target chat.
                For your personal cloud (Saved Messages) you can simply use "me" or "self".
                For a contact that exists in your Telegram address book you can use his phone number (str).
                You can also use chat public link in form of *t.me/<username>* (str).
                Required if *inline_message_id* is not specified.

            message_id (``int``, *optional*):
                Identifier of the message with the live location to stop.
                Required if *inline_message_id* is not specified.

            inline_message_id (``str``, *optional*):
                Identifier of the inline message; for bots only.
                Required if *chat_id* and *message_id* are not specified.

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`, *optional*):
                An InlineKeyboardMarkup object; for bots only.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection on behalf of which the message was sent;
                for business bots only. Not for inline messages.

        Returns:
            :obj:`~pyrogram.types.Message` | ``bool``: On success, if the edited message is not an inline message,
            the edited message is returned, otherwise True is returned.
            Its topic isn't read, so *topic* isn't set, only *message_thread_id* and *is_topic_message*.

        Raises:
            ValueError: In case both or neither of *inline_message_id* and the pair of *chat_id* and *message_id* are
            specified, only one of *chat_id* and *message_id* is, or *business_connection_id* is specified for an
            inline message.

        Example:
            .. code-block:: python

                # Stop a live location sent in a chat
                await app.stop_message_live_location(chat_id, message_id)

                # Bots only: stop a live location sent via the bot in inline mode
                await app.stop_message_live_location(inline_message_id=inline_message_id)
        """
        # Like TDLib and the official apps: stopped, with no location
        media = raw.types.InputMediaGeoLive(geo_point=raw.types.InputGeoPointEmpty(), stopped=True)

        return await edit_raw_media(
            self, media,
            chat_id=chat_id,
            message_id=message_id,
            inline_message_id=inline_message_id,
            reply_markup=reply_markup,
            business_connection_id=business_connection_id
        )
