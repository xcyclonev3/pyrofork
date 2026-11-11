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

import pyrogram
from pyrogram import raw, utils

from ..object import Object


class PreparedInlineMessage(Object):
    """An inline message prepared by the bot, to be sent by a user of a Mini App.

    It is returned by :meth:`~pyrogram.Client.save_prepared_inline_message`. The Mini App passes its identifier to the
    method *shareMessage* of the WebApp, and the user chooses a chat to send the message to.

    Parameters:
        id (``str``):
            Unique identifier of the prepared message.

        expiration_date (:py:obj:`~datetime.datetime`):
            Date the prepared message expires. Expired prepared messages can no longer be used.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        id: str,
        expiration_date: datetime
    ):
        super().__init__(client)

        self.id = id
        self.expiration_date = expiration_date

    @staticmethod
    def _parse(
        client: "pyrogram.Client",
        prepared_message: "raw.types.messages.BotPreparedInlineMessage"
    ) -> "PreparedInlineMessage":
        return PreparedInlineMessage(
            id=prepared_message.id,
            expiration_date=utils.timestamp_to_datetime(prepared_message.expire_date),
            client=client
        )
