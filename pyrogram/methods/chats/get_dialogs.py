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
from typing import AsyncGenerator, Optional

import pyrogram
from pyrogram import types, raw, utils

log = logging.getLogger(__name__)


class GetDialogs:
    async def get_dialogs(
        self: "pyrogram.Client",
        limit: int = 0
    ) -> Optional[AsyncGenerator["types.Dialog", None]]:
        """Get a user's dialogs sequentially.

        .. include:: /_includes/usable-by/users.rst

        A dialog whose chat Telegram doesn't send along is left out. *top_message* is None when the dialog has no
        message, or when its message can't be read.

        Parameters:
            limit (``int``, *optional*):
                Limits the number of dialogs to be retrieved.
                By default, no limit is applied and all dialogs are returned.

        Returns:
            ``Generator``: A generator yielding :obj:`~pyrogram.types.Dialog` objects.

        Example:
            .. code-block:: python

                # Iterate through all dialogs
                async for dialog in app.get_dialogs():
                    print(dialog.chat.first_name or dialog.chat.title)
        """
        current = 0
        total = limit or (1 << 31) - 1
        limit = min(100, total)

        offset_date = 0
        offset_id = 0
        offset_peer = raw.types.InputPeerEmpty()
        offset_key = None
        seen = set()

        while True:
            r = await self.invoke(
                raw.functions.messages.GetDialogs(
                    offset_date=offset_date,
                    offset_id=offset_id,
                    offset_peer=offset_peer,
                    limit=limit,
                    hash=0,
                    # Pinned dialogs all come on the first page, as TDLib asks for them
                    exclude_pinned=offset_key is not None or None
                ),
                sleep_threshold=60
            )

            if isinstance(r, raw.types.messages.DialogsNotModified):
                return

            users = {i.id: i for i in r.users}
            chats = {i.id: i for i in r.chats}

            # Messages of different chats can have the same id, so they are found by chat and id
            top_messages = {
                (utils.get_peer_id(message.peer_id), message.id): message
                for message in r.messages
                if not isinstance(message, raw.types.MessageEmpty)
            }

            dialogs = []
            last_with_message = None

            for dialog in r.dialogs:
                if not isinstance(dialog, raw.types.Dialog):  # The folder of archived chats
                    continue

                chat_id = utils.get_peer_id(dialog.peer)
                top_message = top_messages.get((chat_id, dialog.top_message))

                # The offsets of the next page come from the last dialog whose top message came along: the last
                # dialog can be without it, and pinned dialogs aren't in date order
                if top_message is not None:
                    last_with_message = (dialog.peer, top_message)

                # A dialog can come again on the next page; and without its chat, it can't be used by anyone
                if chat_id in seen:
                    continue

                chat = types.Chat._parse_peer(self, dialog.peer, users, chats)

                if chat is None:
                    log.debug("Dialog %s left out: its chat didn't come along", chat_id)
                    continue

                seen.add(chat_id)

                parsed_message = None

                if top_message is not None:
                    try:
                        parsed_message = await types.Message._parse(self, top_message, users, chats)
                    except Exception as e:
                        # One message that can't be read must not stop the whole list
                        log.warning("The top message %s of the dialog %s can't be read: %r", top_message.id, chat_id, e)

                dialogs.append(types.Dialog._parse(self, dialog, {chat_id: parsed_message}, users, chats, chat=chat))

            for dialog in dialogs:
                yield dialog

                current += 1

                if current >= total:
                    return

            # All of them at once, or a page without any dialog with its top message, as TDLib, is the end of the list.
            # A short page isn't: Telegram can send fewer dialogs than asked for before the end
            if not isinstance(r, raw.types.messages.DialogsSlice) or last_with_message is None:
                return

            peer, top_message = last_with_message
            next_key = (top_message.date, top_message.id, utils.get_peer_id(peer))

            if next_key == offset_key:
                return  # Telegram gave the same page again: asking for it once more would never end

            offset_key = next_key
            offset_date, offset_id = top_message.date, top_message.id
            offset_peer = await utils.get_offset_peer(self, peer, users, chats)
