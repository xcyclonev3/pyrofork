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

from typing import Dict, Optional

import pyrogram
from pyrogram import raw, types

from ..object import Object


class ChatBoostSource(Object):
    """The source of a chat boost.

    It should be one of:

    - :obj:`~pyrogram.types.ChatBoostSourcePremium`
    - :obj:`~pyrogram.types.ChatBoostSourceGiftCode`
    - :obj:`~pyrogram.types.ChatBoostSourceGiveaway`
    """

    def __init__(self, *, client: "pyrogram.Client" = None, source: str):
        super().__init__(client)

        self.source = source

    @staticmethod
    def _parse(
        client: "pyrogram.Client",
        boost: "raw.types.Boost",
        users: Dict[int, "raw.base.User"]
    ) -> Optional["ChatBoostSource"]:
        def get_user(user_id: int) -> "types.User":
            return types.User._parse(client, users.get(user_id)) or types.User(id=user_id, client=client)

        # Checked in the order of TDLib (get_chat_boost_object)
        if boost.giveaway:
            return types.ChatBoostSourceGiveaway(
                # Absent until the giveaway message is sent
                giveaway_message_id=boost.giveaway_msg_id or 0,
                user=get_user(boost.user_id) if boost.user_id else None,
                prize_star_count=boost.stars or None,
                is_unclaimed=boost.unclaimed,
                client=client
            )

        # The booster, or the user the gift code was created for, is always given: like TDLib, a boost without them is
        # left out
        if not boost.user_id:
            return None

        if boost.gift:
            return types.ChatBoostSourceGiftCode(user=get_user(boost.user_id), client=client)

        return types.ChatBoostSourcePremium(user=get_user(boost.user_id), client=client)
