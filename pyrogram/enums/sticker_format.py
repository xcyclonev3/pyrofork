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

from enum import auto

from .auto_name import AutoName


class StickerFormat(AutoName):
    """Sticker format enumeration used in :meth:`~pyrogram.Client.upload_sticker_file`,
    :meth:`~pyrogram.Client.replace_sticker_in_set` and :meth:`~pyrogram.Client.set_sticker_set_thumbnail`."""

    STATIC = auto()
    "A static sticker: a .WEBP or .PNG image"

    ANIMATED = auto()
    "An animated sticker: a .TGS animation"

    VIDEO = auto()
    "A video sticker: a .WEBM video"
