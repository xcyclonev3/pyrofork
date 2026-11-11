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


class GetForumTopicIconStickers:
    async def get_forum_topic_icon_stickers(
        self: "pyrogram.Client"
    ) -> List["types.Sticker"]:
        """Get the custom emoji stickers that any user can use as the icon of a forum topic.

        .. include:: /_includes/usable-by/users-bots.rst

        Returns:
            List of :obj:`~pyrogram.types.Sticker`: On success, the custom emoji stickers are returned.

        Example:
            .. code-block:: python

                stickers = await app.get_forum_topic_icon_stickers()

                print([sticker.emoji for sticker in stickers])
        """
        r = await self.invoke(
            raw.functions.messages.GetStickerSet(
                stickerset=raw.types.InputStickerSetEmojiDefaultTopicIcons(),
                hash=0
            )
        )

        # The stickers belong to this set: knowing its name spares reading the set again to name it
        types.Sticker.cache[(r.set.id, r.set.access_hash)] = r.set.short_name

        stickers = types.List()

        for document in r.documents:
            attributes = {type(i): i for i in document.attributes}
            stickers.append(await types.Sticker._parse(self, document, attributes))

        return stickers
