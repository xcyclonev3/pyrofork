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

from typing import List, Union

import pyrogram
from pyrogram import raw
from pyrogram.types.rich_messages.input_rich_message import get_input_user


class InviteUsersToBot:
    async def invite_users_to_bot(
        self: "pyrogram.Client",
        bot_id: Union[int, str],
        user_ids: Union[int, str, List[Union[int, str]]]
    ) -> bool:
        """Invite users to the private chat with a bot owned by the account, as the link t.me/botinvite/<username>
        does. The bot can then send messages to them, and receives a :obj:`~pyrogram.types.BotAllowed` service
        message with the account as *inviter*.

        .. include:: /_includes/usable-by/users.rst

        Parameters:
            bot_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the bot.

            user_ids (``int`` | ``str`` | List of ``int`` or ``str``):
                Unique identifiers (int) or usernames (str) of the users to invite, up to 10 at once.

        Returns:
            ``bool``: True on success.

        Example:
            .. code-block:: python

                await app.invite_users_to_bot("my_bot", [user_id1, user_id2])
        """
        if isinstance(user_ids, (int, str)):
            user_ids = [user_ids]

        return await self.invoke(
            raw.functions.messages.InviteUsersToBot(
                bot=get_input_user(await self.resolve_peer(bot_id)),
                users=[get_input_user(await self.resolve_peer(user_id)) for user_id in user_ids]
            )
        )
