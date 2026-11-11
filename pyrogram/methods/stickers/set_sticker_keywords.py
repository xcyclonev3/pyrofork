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
from .sticker_inputs import get_input_document, get_keywords


class SetStickerKeywords:
    async def set_sticker_keywords(
        self: "pyrogram.Client",
        sticker: str,
        keywords: List[str] = None
    ) -> "types.StickerSet":
        """Change the search keywords assigned to a regular or custom emoji sticker.
        The sticker must belong to a sticker set you created.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            sticker (``str``):
                File identifier of the sticker.

            keywords (List of ``str``, *optional*):
                List of 0-20 search keywords for the sticker with total length of up to 64 characters.
                Commas and line breaks in a keyword are replaced with spaces.
                Omit it to remove the keywords of the sticker.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Raises:
            ValueError: In case the file identifier is invalid.

        Example:
            .. code-block:: python

                # Set the keywords
                await app.set_sticker_keywords(sticker.file_id, ["cat", "happy"])

                # Remove the keywords
                await app.set_sticker_keywords(sticker.file_id)
        """
        r = await self.invoke(
            raw.functions.stickers.ChangeSticker(
                sticker=get_input_document(sticker),
                # Also when empty, which removes the keywords
                keywords=get_keywords(keywords)
            )
        )

        return types.StickerSet._parse(r.set)
