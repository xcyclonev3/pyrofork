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

from .auto_name import AutoName


class MaskPoint(AutoName):
    """Mask point enumeration used in :obj:`~pyrogram.types.MaskPosition`: the part of the face relative to which a
    mask is placed."""

    FOREHEAD = 0
    "The forehead"

    EYES = 1
    "The eyes"

    MOUTH = 2
    "The mouth"

    CHIN = 3
    "The chin"
