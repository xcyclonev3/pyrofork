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


from typing import Dict, Optional, Union

import pyrogram
from pyrogram import raw, types, utils
from ..object import Object
from ..update import Update


def query_data(data: bytes) -> Union[str, bytes]:
    """Data of a query as a string, or as bytes if it isn't UTF-8, as callback data is."""
    try:
        return data.decode()
    except UnicodeDecodeError:
        return data


class WidgetQuery(Object, Update):
    """An incoming query from a widget in a message sent by the bot or via the bot.

    Answer it with :meth:`~pyrogram.types.WidgetQuery.answer` within 15 seconds. Each user can send at most 5 queries
    per 5 seconds to the bot from all its widgets.

    Parameters:
        id (``str``):
            Unique identifier for this query.

        from_user (:obj:`~pyrogram.types.User`):
            Sender.

        chat_instance (``str``):
            Global identifier, uniquely corresponding to the chat to which the message with the widget was sent.

        type (:obj:`~pyrogram.types.WidgetQueryType`):
            Type of the query.

        data (``str`` | ``bytes``):
            Data of the query, 1-64 bytes; bytes if it isn't UTF-8.

        chat (:obj:`~pyrogram.types.Chat`, *optional*):
            Chat with the message containing the widget; None if the widget is in an inline message.

        message_id (``int``, *optional*):
            Identifier of the message containing the widget; None if the widget is in an inline message.

        inline_message_id (``str``, *optional*):
            Identifier of the inline message containing the widget.

        chat_type (``str``, *optional*):
            For widgets in inline messages, type of the chat to which the message was sent: "sender" for a private
            chat with the inline query sender, "private", "group", "supergroup", or "channel".

        widget_id (``int``, *optional*):
            Unique identifier of the shared widget which sent the query; None if the widget isn't shared.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        id: str,
        from_user: "types.User",
        chat_instance: str,
        type: "types.WidgetQueryType",
        data: Union[str, bytes],
        chat: "types.Chat" = None,
        message_id: int = None,
        inline_message_id: str = None,
        chat_type: str = None,
        widget_id: int = None
    ):
        super().__init__(client)

        self.id = id
        self.from_user = from_user
        self.chat_instance = chat_instance
        self.type = type
        self.data = data
        self.chat = chat
        self.message_id = message_id
        self.inline_message_id = inline_message_id
        self.chat_type = chat_type
        self.widget_id = widget_id

    @staticmethod
    def _parse(
        client: "pyrogram.Client",
        update: Union["raw.types.UpdateBotWidgetQuery", "raw.types.UpdateInlineBotWidgetQuery"],
        users: Dict[int, "raw.base.User"],
        chats: Dict[int, "raw.base.Chat"]
    ) -> "WidgetQuery":
        is_inline = isinstance(update, raw.types.UpdateInlineBotWidgetQuery)

        return WidgetQuery(
            id=str(update.query_id),
            from_user=types.User._parse(client, users.get(update.user_id)),
            chat_instance=str(update.chat_instance),
            type=types.WidgetQueryType._parse(client, update.query_type, update.wallet_card),
            data=query_data(update.data),
            chat=None if is_inline else types.Chat._parse_peer(client, update.peer, users, chats, fallback=True),
            message_id=None if is_inline else update.msg_id,
            inline_message_id=utils.pack_inline_message_id(update.inline_message_id) if is_inline else None,
            chat_type=update.chat_type if is_inline else None,
            widget_id=update.widget_id,
            client=client
        )

    async def answer(self, data: str = None) -> bool:
        """Bound method *answer* of :obj:`~pyrogram.types.WidgetQuery`.

        Use as a shortcut for:

        .. code-block:: python

            await client.answer_widget_query(widget_query.id, data)

        Example:
            .. code-block:: python

                await widget_query.answer("ok")

        Parameters:
            data (``str``, *optional*):
                Data to be returned to the widget, 0-1024 bytes.

        Returns:
            ``bool``: True, on success.
        """
        return await self._client.answer_widget_query(self.id, data)


class SharedWidgetQuery(Object, Update):
    """An incoming query from a forwarded message with a shared widget created by the bot.

    Answer it with :meth:`~pyrogram.types.SharedWidgetQuery.answer` within 15 seconds. Each user can send at most 5
    queries per 5 seconds to the bot from all its widgets.

    Parameters:
        id (``str``):
            Unique identifier for this query.

        from_user (:obj:`~pyrogram.types.User`):
            Sender.

        type (:obj:`~pyrogram.types.WidgetQueryType`):
            Type of the query.

        data (``str`` | ``bytes``):
            Data of the query, 1-64 bytes; bytes if it isn't UTF-8.

        widget_id (``int``):
            Unique identifier of the shared widget which sent the query.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        id: str,
        from_user: "types.User",
        type: "types.WidgetQueryType",
        data: Union[str, bytes],
        widget_id: int
    ):
        super().__init__(client)

        self.id = id
        self.from_user = from_user
        self.type = type
        self.data = data
        self.widget_id = widget_id

    @staticmethod
    def _parse(
        client: "pyrogram.Client",
        update: "raw.types.UpdateBotWidgetCopyQuery",
        users: Dict[int, "raw.base.User"]
    ) -> "SharedWidgetQuery":
        return SharedWidgetQuery(
            id=str(update.query_id),
            from_user=types.User._parse(client, users.get(update.user_id)),
            type=types.WidgetQueryType._parse(client, update.query_type, update.wallet_card),
            data=query_data(update.data),
            widget_id=update.widget_id,
            client=client
        )

    async def answer(self, data: str = None) -> bool:
        """Bound method *answer* of :obj:`~pyrogram.types.SharedWidgetQuery`.

        Use as a shortcut for:

        .. code-block:: python

            await client.answer_widget_query(shared_widget_query.id, data)

        Example:
            .. code-block:: python

                await shared_widget_query.answer("ok")

        Parameters:
            data (``str``, *optional*):
                Data to be returned to the widget, 0-1024 bytes.

        Returns:
            ``bool``: True, on success.
        """
        return await self._client.answer_widget_query(self.id, data)
