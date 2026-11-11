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
from .sticker_inputs import get_emojis, get_input_document


class SetStickerEmojiList:
    async def set_sticker_emoji_list(
        self: "pyrogram.Client",
        sticker: str,
        emoji_list: List[str]
    ) -> "types.StickerSet":
        """Change the list of emoji assigned to a regular or custom emoji sticker.
        The sticker must belong to a sticker set you created.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            sticker (``str``):
                File identifier of the sticker.

            emoji_list (List of ``str``):
                List of 1-20 emoji associated with the sticker.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Raises:
            ValueError: In case the file identifier is invalid or no emoji is given.

        Example:
            .. code-block:: python

                await app.set_sticker_emoji_list(sticker.file_id, ["😺", "😸"])
        """
        r = await self.invoke(
            raw.functions.stickers.ChangeSticker(
                sticker=get_input_document(sticker),
                emoji=get_emojis(emoji_list)
            )
        )

        return types.StickerSet._parse(r.set)
