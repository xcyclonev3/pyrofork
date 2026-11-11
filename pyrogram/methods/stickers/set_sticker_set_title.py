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
from pyrogram import raw, types


class SetStickerSetTitle:
    async def set_sticker_set_title(
        self: "pyrogram.Client",
        set_short_name: str,
        title: str
    ) -> "types.StickerSet":
        """Change the title of a sticker set you created.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            set_short_name (``str``):
                Short name of the sticker set.

            title (``str``):
                New sticker set title, 1-64 characters.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Example:
            .. code-block:: python

                await app.set_sticker_set_title("cats_by_mybot", "My Cats")
        """
        r = await self.invoke(
            raw.functions.stickers.RenameStickerSet(
                stickerset=raw.types.InputStickerSetShortName(short_name=set_short_name),
                title=title
            )
        )

        return types.StickerSet._parse(r.set)
