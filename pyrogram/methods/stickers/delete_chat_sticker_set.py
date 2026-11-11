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

from typing import Union

import pyrogram
from pyrogram import raw
from .set_chat_sticker_set import set_supergroup_sticker_set


class DeleteChatStickerSet:
    async def delete_chat_sticker_set(
        self: "pyrogram.Client",
        chat_id: Union[int, str]
    ) -> bool:
        """Delete the group sticker set of a supergroup.
        You must be an administrator in the chat for this to work and must have the appropriate admin rights.
        The field *can_set_sticker_set* of the chat returned by :meth:`~pyrogram.Client.get_chat` tells if you can
        use this method.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target supergroup.
                You can also use chat public link in form of *t.me/<username>* (str).

        Returns:
            ``bool``: True on success.

        Raises:
            ValueError: In case the chat isn't a supergroup.

        Example:
            .. code-block:: python

                await app.delete_chat_sticker_set(chat_id)
        """
        return await set_supergroup_sticker_set(self, chat_id, raw.types.InputStickerSetEmpty())
