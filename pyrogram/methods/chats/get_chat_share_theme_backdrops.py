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


from typing import List

import pyrogram
from pyrogram import raw, types


class GetChatShareThemeBackdrops:
    async def get_chat_share_theme_backdrops(
        self: "pyrogram.Client"
    ) -> List["types.ChatShareThemeBackdrop"]:
        """Get the backdrops which can be used as the background of a theme of the screen for sharing a link to a
        user or a chat.

        .. include:: /_includes/usable-by/users-bots.rst

        Returns:
            List of :obj:`~pyrogram.types.ChatShareThemeBackdrop`: On success, the backdrops are returned.

        Example:
            .. code-block:: python

                for backdrop in await app.get_chat_share_theme_backdrops():
                    print(backdrop.id, backdrop.name)
        """
        r = await self.invoke(raw.functions.messages.GetShareThemeBackdrops(hash=0))

        return types.List(types.ChatShareThemeBackdrop._parse(b) for b in getattr(r, "backdrops", []))
