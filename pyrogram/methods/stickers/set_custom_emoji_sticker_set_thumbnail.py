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


class SetCustomEmojiStickerSetThumbnail:
    async def set_custom_emoji_sticker_set_thumbnail(
        self: "pyrogram.Client",
        set_short_name: str,
        custom_emoji_id: int = None
    ) -> "types.StickerSet":
        """Set the thumbnail of a custom emoji sticker set you created.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            set_short_name (``str``):
                Short name of the sticker set.

            custom_emoji_id (``int``, *optional*):
                Custom emoji identifier of a sticker from the sticker set.
                Omit it to drop the thumbnail: the first sticker is used as the thumbnail then.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Example:
            .. code-block:: python

                # Set the thumbnail
                await app.set_custom_emoji_sticker_set_thumbnail("emoji_by_mybot", 5368324170671202286)

                # Use the first sticker as the thumbnail
                await app.set_custom_emoji_sticker_set_thumbnail("emoji_by_mybot")
        """
        r = await self.invoke(
            raw.functions.stickers.SetStickerSetThumb(
                stickerset=raw.types.InputStickerSetShortName(short_name=set_short_name),
                # Like TDLib, 0 drops the thumbnail
                thumb_document_id=custom_emoji_id or 0
            )
        )

        return types.StickerSet._parse(r.set)
