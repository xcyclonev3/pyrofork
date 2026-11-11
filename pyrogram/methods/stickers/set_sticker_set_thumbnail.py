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

from typing import BinaryIO, Union

import pyrogram
from pyrogram import enums, raw, types
from .sticker_inputs import get_new_input_document


class SetStickerSetThumbnail:
    async def set_sticker_set_thumbnail(
        self: "pyrogram.Client",
        set_short_name: str,
        thumbnail: Union[str, BinaryIO] = None,
        user_id: Union[int, str] = None,
        sticker_format: "enums.StickerFormat" = None
    ) -> "types.StickerSet":
        """Set the thumbnail of a regular or mask sticker set you created.
        The format of the thumbnail must match the format of the stickers in the set.
        For custom emoji sticker sets, use :meth:`~pyrogram.Client.set_custom_emoji_sticker_set_thumbnail`.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            set_short_name (``str``):
                Short name of the sticker set.

            thumbnail (``str`` | ``BinaryIO``, *optional*):
                A .WEBP or .PNG image with the thumbnail, up to 128 kilobytes in size and of exactly 100x100 pixels,
                a .TGS animation with the thumbnail up to 32 kilobytes in size, or a .WEBM video with the thumbnail up
                to 32 kilobytes in size; see https://core.telegram.org/stickers for the technical requirements.
                Pass a file_id as string to use a file that exists on the Telegram servers,
                pass an HTTP URL as a string for Telegram to get a static thumbnail from the Internet,
                pass a file path as string to upload a new file that exists on your local machine, or
                pass a binary file-like object with its attribute ".name" set for in-memory uploads.
                Omit it to drop the thumbnail: the first sticker is used as the thumbnail then.

            user_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of the owner of the sticker set, to upload a new file.
                Required for bots when *thumbnail* is a new file.
                User accounts upload their own files: defaults to "me".

            sticker_format (:obj:`~pyrogram.enums.StickerFormat`, *optional*):
                Format of the thumbnail, when it is a new file.
                By default, it is told by the file name: .TGS files are animations, .WEBM files are videos and other
                files are static images.

        Returns:
            :obj:`~pyrogram.types.StickerSet`: On success, the sticker set is returned.

        Raises:
            ValueError: In case of invalid arguments, including a missing *user_id* for a bot that uploads a new file.

        Example:
            .. code-block:: python

                # Set the thumbnail
                await app.set_sticker_set_thumbnail("cats_by_mybot", "thumbnail.webp", user_id=user_id)

                # Use the first sticker as the thumbnail
                await app.set_sticker_set_thumbnail("cats_by_mybot")
        """
        if thumbnail is None:
            # Like TDLib: the set has no thumbnail of its own anymore
            thumb = raw.types.InputDocumentEmpty()
        else:
            thumb = await get_new_input_document(self, thumbnail, user_id, sticker_format, is_thumbnail=True)

        r = await self.invoke(
            raw.functions.stickers.SetStickerSetThumb(
                stickerset=raw.types.InputStickerSetShortName(short_name=set_short_name),
                thumb=thumb
            )
        )

        return types.StickerSet._parse(r.set)
