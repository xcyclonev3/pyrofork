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


async def set_supergroup_sticker_set(
    client: "pyrogram.Client",
    chat_id: Union[int, str],
    stickerset: "raw.base.InputStickerSet"
) -> bool:
    # Only supergroups have a sticker set: other chats are refused before anything is sent
    peer = await client.resolve_peer(chat_id)

    if not isinstance(peer, raw.types.InputPeerChannel):
        raise ValueError(f'The chat_id "{chat_id}" doesn\'t belong to a supergroup')

    return await client.invoke(
        raw.functions.channels.SetStickers(
            channel=raw.types.InputChannel(channel_id=peer.channel_id, access_hash=peer.access_hash),
            stickerset=stickerset
        )
    )


class SetChatStickerSet:
    async def set_chat_sticker_set(
        self: "pyrogram.Client",
        chat_id: Union[int, str],
        set_short_name: str
    ) -> bool:
        """Set a new group sticker set for a supergroup.
        You must be an administrator in the chat for this to work and must have the appropriate admin rights.
        The field *can_set_sticker_set* of the chat returned by :meth:`~pyrogram.Client.get_chat` tells if you can
        use this method.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target supergroup.
                You can also use chat public link in form of *t.me/<username>* (str).

            set_short_name (``str``):
                Short name of the sticker set to be set as the group sticker set.

        Returns:
            ``bool``: True on success.

        Raises:
            ValueError: In case the chat isn't a supergroup.

        Example:
            .. code-block:: python

                await app.set_chat_sticker_set(chat_id, "cats_by_mybot")
        """
        return await set_supergroup_sticker_set(
            self,
            chat_id,
            raw.types.InputStickerSetShortName(short_name=set_short_name)
        )
