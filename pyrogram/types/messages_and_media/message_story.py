#  Pyrogram - Telegram MTProto API Client Library for Python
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
from typing import Dict, Union

import pyrogram
from pyrogram import raw, types, utils
from pyrogram.errors import RPCError
from ..object import Object

log = logging.getLogger(__name__)


class MessageStory(Object):
    """Contains information about a forwarded story.

    Parameters:
        from_user (:obj:`~pyrogram.types.User`, *optional*):
            Sender of the story.
        
        sender_chat (:obj:`~pyrogram.types.Chat`, *optional*):
            Sender of the story. If the story is from channel.

        story_id (``int``):
            Unique story identifier.
    """

    def __init__(
        self,
        *,
        from_user: "types.User" = None,
        sender_chat: "types.Chat" = None,
        story_id: int
    ):
        super().__init__()

        self.from_user = from_user
        self.sender_chat = sender_chat
        self.story_id = story_id

    @staticmethod
    async def _parse(
        client: "pyrogram.Client",
        message_story: "raw.types.MessageMediaStory",
        users: Dict[int, "raw.base.User"] = None,
        chats: Dict[int, "raw.base.Chat"] = None
    ) -> Union["MessageStory", "types.Story"]:
        """The story of a message: the whole story for user accounts, if it can be read. What can't be read leaves
        only what came with the message, so that the message itself is never lost for it."""
        users = users or {}
        chats = chats or {}
        from_user = None
        sender_chat = None
        peer = message_story.peer
        peer_id = utils.get_peer_id(peer)

        try:
            if isinstance(peer, raw.types.PeerChannel):
                sender_chat = types.Chat._parse_channel_chat(client, chats.get(peer.channel_id))

                if sender_chat is None:
                    chat = await client.invoke(
                        raw.functions.channels.GetChannels(id=[await client.resolve_peer(peer_id)])
                    )
                    sender_chat = types.Chat._parse_chat(client, chat.chats[0])
            else:
                from_user = types.User._parse(client, users.get(peer_id))

                if from_user is None:
                    from_user = await client.get_users(peer_id)

            is_bot = client.me.is_bot if client.me else await client.storage.is_bot()

            if not is_bot:
                story = await client.get_stories(peer_id, message_story.id)

                if story:
                    return story
        except RPCError as e:
            log.debug("The story %s of %s can't be read: %r", message_story.id, peer_id, e)
        except (AttributeError, KeyError, ValueError, IndexError) as e:
            log.warning("The story %s of %s can't be read: %r", message_story.id, peer_id, e)

        return MessageStory(
            from_user=from_user,
            sender_chat=sender_chat,
            story_id=message_story.id
        )
