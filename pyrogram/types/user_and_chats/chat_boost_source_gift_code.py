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


class ChatBoostSourceGiftCode(ChatBoostSource):
    """The boost was obtained by the creation of Telegram Premium gift codes to boost a chat.

    Each such code boosts the chat 4 times for the duration of the corresponding Telegram Premium subscription.

    Parameters:
        source (``str``):
            Source of the boost, always "gift_code".

        user (:obj:`~pyrogram.types.User`):
            User for which the gift code was created.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        user: "types.User"
    ):
        super().__init__(client=client, source="gift_code")

        self.user = user
