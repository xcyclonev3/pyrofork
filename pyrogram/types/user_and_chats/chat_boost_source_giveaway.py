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

import pyrogram
from pyrogram import types

from .chat_boost_source import ChatBoostSource


class ChatBoostSourceGiveaway(ChatBoostSource):
    """The boost was obtained by the creation of a Telegram Premium or a Telegram Star giveaway.

    This boosts the chat 4 times for the duration of the corresponding Telegram Premium subscription for Telegram
    Premium giveaways, and *prize_star_count* / 500 times for one year for Telegram Star giveaways.

    Parameters:
        source (``str``):
            Source of the boost, always "giveaway".

        giveaway_message_id (``int``):
            Identifier of a message in the chat with the giveaway; the message could have been deleted already.
            May be 0 if the message isn't sent yet.

        user (:obj:`~pyrogram.types.User`, *optional*):
            User that won the prize in the giveaway, if any; for Telegram Premium giveaways only.

        prize_star_count (``int``, *optional*):
            The number of Telegram Stars to be split between giveaway winners; for Telegram Star giveaways only.

        is_unclaimed (``bool``, *optional*):
            True, if the giveaway was completed, but there was no user to win the prize.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        giveaway_message_id: int,
        user: "types.User" = None,
        prize_star_count: int = None,
        is_unclaimed: bool = None
    ):
        super().__init__(client=client, source="giveaway")

        self.giveaway_message_id = giveaway_message_id
        self.user = user
        self.prize_star_count = prize_star_count
        self.is_unclaimed = is_unclaimed
