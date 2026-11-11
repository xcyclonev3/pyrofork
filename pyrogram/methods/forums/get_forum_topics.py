#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#  Copyright (C) 2022-present Mayuri-Chan <https://github.com/Mayuri-Chan>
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

import logging
from typing import Union, Optional, AsyncGenerator

import pyrogram
from pyrogram import raw
from pyrogram import types

log = logging.getLogger(__name__)

async def get_chunk(
    client: "pyrogram.Client",
    chat_id: Union[int, str],
    offset_date: int,
    offset_id: int,
    offset_topic: int,
    limit: int
):
    peer = await client.resolve_peer(chat_id)

    return await client.invoke(
        raw.functions.messages.GetForumTopics(
            peer=peer,
            offset_date=offset_date,
            offset_id=offset_id,
            offset_topic=offset_topic,
            limit=limit
        ),
        sleep_threshold=-1
    )


class GetForumTopics:
    async def get_forum_topics(
        self: "pyrogram.Client",
        chat_id: Union[int, str],
        limit: int = 0
    ) -> Optional[AsyncGenerator["types.ForumTopic", None]]:
        """Get forum topics from a chat.

        .. include:: /_includes/usable-by/users.rst

        Parameters:
            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target chat.
                You can also use chat public link in form of *t.me/<username>* (str).

            limit (``int``, *optional*):
                Limits the number of topics to be retrieved.
                By default, no limit is applied and all topics are returned.

        Returns:
            ``Generator``: On success, a generator yielding :obj:`~pyrogram.types.ForumTopic` objects is returned.

        Example:
            .. code-block:: python

                # get all forum topics
                async for topic in app.get_forum_topics(chat_id):
                    print(topic)

        Raises:
            ValueError: In case of invalid arguments.
        """
        current = 0
        offset_date = 0
        offset_id = 0
        offset_topic = 0
        offset_key = None
        total = abs(limit) or (1 << 31) - 1
        chunk_limit = min(100, total)

        while True:
            r = await get_chunk(
                client=self,
                chat_id=chat_id,
                offset_date=offset_date,
                offset_id=offset_id,
                offset_topic=offset_topic,
                limit=chunk_limit
            )

            for topic in r.topics:
                yield types.ForumTopic._parse(topic)

                current += 1

                if current >= total:
                    return

            # As TDLib does: the offsets come from the last topic that isn't deleted (a deleted one only has its id),
            # with the date of its last message, unless the topics are in order of creation
            last = next((t for t in reversed(r.topics) if isinstance(t, raw.types.ForumTopic)), None)

            if last is None:
                return

            top_message = next(
                (m for m in r.messages if not isinstance(m, raw.types.MessageEmpty) and m.id == last.top_message),
                None
            )
            date = last.date if r.order_by_create_date or top_message is None else top_message.date
            # Without its last message, as TDLib, no message id either
            next_key = (date, last.top_message if top_message is not None else 0, last.id)

            if next_key == offset_key:
                return  # The same page again: asking for it once more would never end

            offset_key = next_key
            offset_date, offset_id, offset_topic = next_key
