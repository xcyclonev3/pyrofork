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


class ReadBusinessMessage:
    async def read_business_message(
        self: "pyrogram.Client",
        business_connection_id: str,
        chat_id: Union[int, str],
        message_id: int
    ) -> bool:
        """Mark an incoming message as read on behalf of a managed business account.

        The messages before it in the chat are marked as read too.

        .. note::

            Requires the `can_read_messages` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection on behalf of which to read the message.

            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the private chat in which the message was received.
                The chat must have been active in the last 24 hours.

            message_id (``int``):
                Unique identifier of the message to mark as read.

        Returns:
            ``bool``: On success, True is returned.

        Raises:
            ValueError: In case *chat_id* isn't a private chat or *message_id* isn't a positive message identifier.

        Example:
            .. code-block:: python

                @app.on_bot_business_message()
                async def read(client, message):
                    await client.read_business_message(
                        message.business_connection_id, message.chat.id, message.id
                    )
        """
        # A max_id of 0 would mark the whole chat as read
        if message_id < 1:
            raise ValueError("message_id must be a positive message identifier")

        peer = await self.resolve_peer(chat_id)

        # Business connections manage private chats only, as TDLib checks for the Bot API:
        # channels.readHistory can't be used through them
        if not isinstance(peer, raw.types.InputPeerUser):
            raise ValueError("chat_id must be a private chat")

        await self.invoke(
            raw.functions.InvokeWithBusinessConnection(
                connection_id=business_connection_id,
                query=raw.functions.messages.ReadHistory(
                    peer=peer,
                    max_id=message_id
                )
            )
        )

        return True
