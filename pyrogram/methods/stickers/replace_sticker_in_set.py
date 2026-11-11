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

from typing import BinaryIO, List, Union

import pyrogram
from pyrogram import enums, raw, types
from .sticker_inputs import get_emojis, get_input_document, get_keywords, get_new_input_document


class ReplaceStickerInSet:
    async def replace_sticker_in_set(
        self: "pyrogram.Client",
        old_sticker: str,
        sticker: Union[str, BinaryIO],
        user_id: Union[int, str] = None,
        emoji: str = "🤔",
        keywords: List[str] = None,
        mask_position: "types.MaskPosition" = None,
        sticker_format: "enums.StickerFormat" = None
    ) -> "types.StickerSet":
        """Replace a sticker in a sticker set you created with a new one, at the same position.
        It is the same as deleting the sticker, adding the new one and moving it to the position of the old one.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            old_sticker (``str``):
                File identifier of the replaced sticker.

            sticker (``str`` | ``BinaryIO``):
                The new sticker.
                Pass a file_id as string to use a file that exists on the Telegram servers
                (see :meth:`~pyrogram.Client.upload_sticker_file`),
                pass an HTTP URL as a string for Telegram to get a static sticker from the Internet,
                pass a file path as string to upload a new sticker that exists on your local machine, or
                pass a binary file-like object with its attribute ".name" set for in-memory uploads.
                If exactly the same sticker is already in the set, the set stays unchanged.

            user_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of the owner of the sticker set, to upload a new file.
                Required for bots when *sticker* is a new file.
                User accounts upload their own files: defaults to "me".

            emoji (``str``, *optional*):
                One or more emoji associated with the sticker.
                Defaults to "🤔".

            keywords (List of ``str``, *optional*):
                Search keywords for the sticker, for regular and custom emoji stickers only.
                Commas and line breaks in a keyword are replaced with spaces.

            mask_position (:obj:`~pyrogram.types.MaskPosition`, *optional*):
                Position where the mask should be placed on faces, for mask stickers only.

            sticker_format (:obj:`~pyrogram.enums.StickerFormat`, *optional*):
                Format of the new sticker, when it is a new file.
                By default, it is told by the file name: .TGS files are animated stickers, .WEBM files are video
                stickers and other files are static stickers.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Raises:
            ValueError: In case of invalid arguments, including a missing *user_id* for a bot that uploads a new file.

        Example:
            .. code-block:: python

                # Replace a sticker with a new file
                await app.replace_sticker_in_set(old_sticker.file_id, "sticker.webp", user_id=user_id, emoji="😺")

                # Replace a sticker with an uploaded file
                await app.replace_sticker_in_set(old_sticker.file_id, new_sticker.file_id, emoji="😺")
        """
        # The arguments are checked before the upload, which an invalid one would waste
        old_document = get_input_document(old_sticker)
        emojis = get_emojis(emoji)
        input_keywords = get_keywords(keywords) or None
        mask_coords = mask_position.write() if mask_position is not None else None

        document = await get_new_input_document(self, sticker, user_id, sticker_format)

        r = await self.invoke(
            raw.functions.stickers.ReplaceSticker(
                sticker=old_document,
                new_sticker=raw.types.InputStickerSetItem(
                    document=document,
                    emoji=emojis,
                    mask_coords=mask_coords,
                    keywords=input_keywords
                )
            )
        )

        return types.StickerSet._parse(r.set)
