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


class ChatBoostSourcePremium(ChatBoostSource):
    """The boost was obtained by subscribing to Telegram Premium or by gifting a Telegram Premium subscription to
    another user.

    Parameters:
        source (``str``):
            Source of the boost, always "premium".

        user (:obj:`~pyrogram.types.User`):
            User that boosted the chat.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        user: "types.User"
    ):
        super().__init__(client=client, source="premium")

        self.user = user
