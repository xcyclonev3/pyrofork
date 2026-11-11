#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2022-present Mayuri-Chan <https://github.com/Mayuri-Chan>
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

import datetime
import logging
from typing import Dict

import pyrogram
from pyrogram import raw, types, utils
from pyrogram.errors import RPCError

from ..object import Object

log = logging.getLogger(__name__)


class BotBusinessConnection(Object):
    """A bot business connection Information.

    Parameters:
        bot_connection_id (``str``):
            The business connection identifier.
        
        user (:obj:`~pyrogram.types.User`):
            The user that connected to the bot.

        dc_id (``int``):
            The user datacenter.

        date (:py:obj:`~datetime.datetime`):
            Date the connection was established in Unix time.

        can_reply (``bool``, *optional*):
            Whether the bot can reply.

        is_disabled (``bool``, *optional*):
            Whether the connection is disabled.

        rights (:obj:`~pyrogram.types.BusinessBotRights`, *optional*):
            The rights of the bot over the business account.
    """
    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        bot_connection_id: str,
        user: "pyrogram.types.User",
        dc_id: int,
        date: "datetime.datetime",
        can_reply: bool = None,
        is_disabled: bool = None,
        rights: "types.BusinessBotRights" = None
    ):
        super().__init__(client)

        self.bot_connection_id = bot_connection_id
        self.user = user
        self.dc_id = dc_id
        self.date = date
        self.can_reply = can_reply
        self.is_disabled = is_disabled
        self.rights = rights

    @staticmethod
    async def _parse(
        client: "pyrogram.Client",
        bot_connection: "raw.types.BotBusinessConnection",
        users: Dict[int, "raw.base.User"] = None
    ) -> "BotBusinessConnection":
        # The user comes along with updates and answers: it's only asked for otherwise
        user = types.User._parse(client, (users or {}).get(bot_connection.user_id))

        if user is None:
            try:
                user = await client.get_users(bot_connection.user_id)
            except RPCError as e:
                log.warning("The user %s of a business connection can't be read: %r", bot_connection.user_id, e)

        if user is None:
            # Only its id is known, which is what queries through the connection need
            user = types.User(id=bot_connection.user_id, client=client)

        rights = types.BusinessBotRights._parse(bot_connection.rights)

        return BotBusinessConnection(
            bot_connection_id=bot_connection.connection_id,
            user=user,
            dc_id=bot_connection.dc_id,
            date=utils.timestamp_to_datetime(bot_connection.date),
            # botBusinessConnection has no can_reply since its rights came
            can_reply=rights.can_reply if rights else False,
            is_disabled=bot_connection.disabled,
            rights=rights,
            client=client
        )
