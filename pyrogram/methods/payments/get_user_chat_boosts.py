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
from pyrogram import raw, types


class GetUserChatBoosts:
    async def get_user_chat_boosts(
        self: "pyrogram.Client",
        chat_id: Union[int, str],
        user_id: Union[int, str]
    ) -> List["types.ChatBoost"]:
        """Get the list of boosts added to a chat by a user.

        Requires administrator rights in the chat.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target chat.

            user_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target user.

        Returns:
            List of :obj:`~pyrogram.types.ChatBoost`: On success, the boosts added to the chat by the user are returned.

        Example:
            .. code-block:: python

                boosts = await app.get_user_chat_boosts(chat_id, user_id)

                for boost in boosts:
                    print(boost.boost_id, boost.source.source, boost.expiration_date)
        """
        r = await self.invoke(
            raw.functions.premium.GetUserBoosts(
                peer=await self.resolve_peer(chat_id),
                user_id=await self.resolve_peer(user_id)
            )
        )

        users = {user.id: user for user in r.users}
        boosts = (types.ChatBoost._parse(self, boost, users) for boost in r.boosts)

        return types.List(boost for boost in boosts if boost is not None)
