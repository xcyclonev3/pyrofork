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


class SetStickerMaskPosition:
    async def set_sticker_mask_position(
        self: "pyrogram.Client",
        sticker: str,
        mask_position: "types.MaskPosition" = None
    ) -> "types.StickerSet":
        """Change the mask position of a mask sticker.
        The sticker must belong to a sticker set you created.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            sticker (``str``):
                File identifier of the sticker.

            mask_position (:obj:`~pyrogram.types.MaskPosition`, *optional*):
                Position where the mask should be placed on faces.
                Omit it to remove the mask position.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Raises:
            ValueError: In case the file identifier or the point of the mask position is invalid.

        Example:
            .. code-block:: python

                from pyrogram import enums, types

                # Place the mask on the eyes, at double size
                await app.set_sticker_mask_position(
                    sticker.file_id,
                    types.MaskPosition(point=enums.MaskPoint.EYES, x_shift=0.0, y_shift=0.0, scale=2.0)
                )

                # Remove the mask position
                await app.set_sticker_mask_position(sticker.file_id)
        """
        r = await self.invoke(
            raw.functions.stickers.ChangeSticker(
                sticker=get_input_document(sticker),
                # Like TDLib, the request changes nothing else, and without a position it removes it
                mask_coords=mask_position.write() if mask_position is not None else None
            )
        )

        return types.StickerSet._parse(r.set)
