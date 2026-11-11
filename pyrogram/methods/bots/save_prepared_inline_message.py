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
from pyrogram import raw, types


class SavePreparedInlineMessage:
    async def save_prepared_inline_message(
        self: "pyrogram.Client",
        user_id: Union[int, str],
        result: "types.InlineQueryResult",
        allow_user_chats: bool = None,
        allow_bot_chats: bool = None,
        allow_group_chats: bool = None,
        allow_channel_chats: bool = None
    ) -> "types.PreparedInlineMessage":
        """Store a message that can be sent by a user of a Mini App.

        The Mini App passes the identifier of the returned prepared message to the method *shareMessage* of the WebApp,
        and the user chooses a chat of an allowed type to send the message to, via the bot.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            user_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target user that can use the prepared message.

            result (:obj:`~pyrogram.types.InlineQueryResult`):
                The message to be sent, described as an inline query result.

            allow_user_chats (``bool``, *optional*):
                Pass True if the message can be sent to private chats with users.

            allow_bot_chats (``bool``, *optional*):
                Pass True if the message can be sent to private chats with bots.

            allow_group_chats (``bool``, *optional*):
                Pass True if the message can be sent to group and supergroup chats.

            allow_channel_chats (``bool``, *optional*):
                Pass True if the message can be sent to channel chats.

        Returns:
            :obj:`~pyrogram.types.PreparedInlineMessage`: On success, the prepared message is returned.

        Raises:
            ValueError: In case no type of chat is allowed.

        Example:
            .. code-block:: python

                from pyrogram.types import InlineQueryResultArticle, InputTextMessageContent

                prepared_message = await app.save_prepared_inline_message(
                    user_id,
                    InlineQueryResultArticle("Invite", InputTextMessageContent("Join me in the game!")),
                    allow_user_chats=True,
                    allow_group_chats=True
                )

                # Pass prepared_message.id to the Mini App, for WebApp.shareMessage
                print(prepared_message.id, prepared_message.expiration_date)
        """
        # The types of chat of the Bot API, as TDLib writes them: groups are basic groups and supergroups
        peer_types = []

        if allow_user_chats:
            peer_types.append(raw.types.InlineQueryPeerTypePM())

        if allow_bot_chats:
            peer_types.append(raw.types.InlineQueryPeerTypeBotPM())

        if allow_group_chats:
            peer_types.extend((raw.types.InlineQueryPeerTypeChat(), raw.types.InlineQueryPeerTypeMegagroup()))

        if allow_channel_chats:
            peer_types.append(raw.types.InlineQueryPeerTypeBroadcast())

        if not peer_types:
            raise ValueError("At least one type of chat must be allowed")

        r = await self.invoke(
            raw.functions.messages.SavePreparedInlineMessage(
                result=await result.write(self),
                user_id=await self.resolve_peer(user_id),
                # Like TDLib, no restriction when every type of chat is allowed
                peer_types=None if all(
                    (allow_user_chats, allow_bot_chats, allow_group_chats, allow_channel_chats)
                ) else peer_types
            )
        )

        return types.PreparedInlineMessage._parse(self, r)
