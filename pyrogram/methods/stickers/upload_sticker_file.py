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
from .sticker_inputs import upload_sticker


class UploadStickerFile:
    async def upload_sticker_file(
        self: "pyrogram.Client",
        sticker: Union[str, BinaryIO],
        user_id: Union[int, str] = None,
        sticker_format: "enums.StickerFormat" = None
    ) -> "types.Document":
        """Upload a file with a sticker, without sending it, for later use in
        :meth:`~pyrogram.Client.create_sticker_set`, :meth:`~pyrogram.Client.add_sticker_to_set` or
        :meth:`~pyrogram.Client.replace_sticker_in_set`.
        The file can be used multiple times.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            sticker (``str`` | ``BinaryIO``):
                A file with the sticker in .WEBP, .PNG, .TGS, or .WEBM format;
                see https://core.telegram.org/stickers for the technical requirements.
                Pass a file path as string to upload a file that exists on your local machine,
                pass an HTTP URL as a string for Telegram to get a static sticker from the Internet, or
                pass a binary file-like object with its attribute ".name" set for in-memory uploads.

            user_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of the owner of the sticker set the file is for.
                Required for bots.
                User accounts upload their own files: defaults to "me".

            sticker_format (:obj:`~pyrogram.enums.StickerFormat`, *optional*):
                Format of the sticker.
                By default, it is told by the file name: .TGS files are animated stickers, .WEBM files are video
                stickers and other files are static stickers.

        Returns:
            :obj:`~pyrogram.types.Document`: On success, the uploaded file is returned.
            Pass its *file_id* to the methods that take a sticker.

        Raises:
            ValueError: In case of invalid arguments, including a missing *user_id* for a bot.

        Example:
            .. code-block:: python

                # Upload a sticker once, then add it to two sticker sets
                sticker = await app.upload_sticker_file("sticker.png", user_id=user_id)

                await app.add_sticker_to_set("cats_by_mybot", sticker.file_id, user_id=user_id)
                await app.add_sticker_to_set("pets_by_mybot", sticker.file_id, user_id=user_id)
        """
        document = await upload_sticker(self, sticker, user_id, sticker_format)
        attributes = {type(i): i for i in document.attributes}

        return types.Document._parse(
            self,
            document,
            getattr(attributes.get(raw.types.DocumentAttributeFilename), "file_name", None)
        )
