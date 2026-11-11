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
from typing import Dict, Optional

import pyrogram
from pyrogram import raw, types, utils

from ..object import Object


class ChatBoost(Object):
    """A boost added to a chat.

    Parameters:
        boost_id (``str``):
            Unique identifier of the boost.

        add_date (:py:obj:`~datetime.datetime`):
            Date the chat was boosted.

        expiration_date (:py:obj:`~datetime.datetime`):
            Date the boost will automatically expire, unless the booster's Telegram Premium subscription is prolonged.

        source (:obj:`~pyrogram.types.ChatBoostSource`):
            Source of the added boost.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        boost_id: str,
        add_date: datetime,
        expiration_date: datetime,
        source: "types.ChatBoostSource"
    ):
        super().__init__(client)

        self.boost_id = boost_id
        self.add_date = add_date
        self.expiration_date = expiration_date
        self.source = source

    @staticmethod
    def _parse(
        client: "pyrogram.Client",
        boost: "raw.types.Boost",
        users: Dict[int, "raw.base.User"]
    ) -> Optional["ChatBoost"]:
        source = types.ChatBoostSource._parse(client, boost, users)

        if source is None:
            return None

        return ChatBoost(
            boost_id=boost.id,
            add_date=utils.timestamp_to_datetime(boost.date),
            expiration_date=utils.timestamp_to_datetime(boost.expires),
            source=source,
            client=client
        )
