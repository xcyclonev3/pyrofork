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
from pyrogram import raw


class DeleteStickerSet:
    async def delete_sticker_set(
        self: "pyrogram.Client",
        set_short_name: str
    ) -> bool:
        """Delete a sticker set you created.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            set_short_name (``str``):
                Short name of the sticker set.

        Returns:
            ``bool``: True on success.

        Example:
            .. code-block:: python

                await app.delete_sticker_set("cats_by_mybot")
        """
        return await self.invoke(
            raw.functions.stickers.DeleteStickerSet(
                stickerset=raw.types.InputStickerSetShortName(short_name=set_short_name)
            )
        )
