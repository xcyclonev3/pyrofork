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
from .sticker_inputs import get_input_document


class DeleteStickerFromSet:
    async def delete_sticker_from_set(
        self: "pyrogram.Client",
        sticker: str
    ) -> "types.StickerSet":
        """Delete a sticker from a sticker set you created.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            sticker (``str``):
                File identifier of the sticker.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Raises:
            ValueError: In case the file identifier is invalid.

        Example:
            .. code-block:: python

                await app.delete_sticker_from_set(sticker.file_id)
        """
        r = await self.invoke(
            raw.functions.stickers.RemoveStickerFromSet(
                sticker=get_input_document(sticker)
            )
        )

        return types.StickerSet._parse(r.set)
