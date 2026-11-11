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
from pyrogram import raw, utils
from ..messages.inline_session import get_session


class EditMessageWidgetData:
    async def edit_message_widget_data(
        self: "pyrogram.Client",
        chat_id: Union[int, str] = None,
        message_id: int = None,
        inline_message_id: str = None,
        public_data: str = None,
        chat_data: str = None
    ) -> bool:
        """Edit the data of a widget in a message sent by the bot, or via the bot for inline messages.

        Public data of a shared widget can be changed at most once per second.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            chat_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of the target chat. Required with *message_id*, if
                *inline_message_id* isn't given.

            message_id (``int``, *optional*):
                Identifier of the message with the widget. Required with *chat_id*, if *inline_message_id* isn't given.

            inline_message_id (``str``, *optional*):
                Identifier of the inline message, instead of *chat_id* and *message_id*.

            public_data (``str``, *optional*):
                New public data of the widget, 0-1024 bytes; pass "" to remove it. If not given, it doesn't change.

            chat_data (``str``, *optional*):
                New data of the widget which is specific to the message, 0-1024 bytes; pass "" to remove it. If not
                given, it doesn't change.

        Returns:
            ``bool``: True, on success.

        Raises:
            ValueError: If neither or both of *inline_message_id* and *chat_id* with *message_id* are given.

        Example:
            .. code-block:: python

                await app.edit_message_widget_data(chat_id, message_id, chat_data="step 2")
        """
        if (inline_message_id is None) == (chat_id is None or message_id is None):
            raise ValueError("Pass either chat_id with message_id, or inline_message_id")

        if inline_message_id is not None:
            unpacked = utils.unpack_inline_message_id(inline_message_id)
            session = await get_session(self, unpacked.dc_id)

            return await session.invoke(
                raw.functions.messages.EditInlineBotMessageWidgetData(
                    id=unpacked,
                    public_data=public_data,
                    chat_data=chat_data
                ),
                sleep_threshold=self.sleep_threshold
            )

        await self.invoke(
            raw.functions.messages.EditMessageWidgetData(
                peer=await self.resolve_peer(chat_id),
                id=message_id,
                public_data=public_data,
                chat_data=chat_data
            )
        )

        return True
