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

from typing import Dict, Iterable, List, Optional, Union

import pyrogram
from pyrogram import types, raw, utils
from pyrogram.errors import BadRequest, Forbidden, NotAcceptable


def folder_peer_id(client: "pyrogram.Client", peer: "raw.base.InputPeer") -> Optional[int]:
    """Identifier of a chat of a folder, also for Saved Messages (InputPeerSelf); None for what has none."""
    if isinstance(peer, raw.types.InputPeerSelf):
        return client.me.id if client.me else None

    if isinstance(peer, raw.types.InputPeerUserFromMessage):
        return peer.user_id

    if isinstance(peer, raw.types.InputPeerChannelFromMessage):
        return utils.get_channel_id(peer.channel_id)

    try:
        return utils.get_peer_id(peer)
    except ValueError:
        return None


async def read_peer_dialogs(
    client: "pyrogram.Client",
    peers: List["raw.base.InputPeer"],
    users: Dict[int, "raw.base.User"],
    chats: Dict[int, "raw.base.Chat"]
):
    """Users and chats of *peers*. A chat that can't be opened anymore (e.g. CHANNEL_PRIVATE after leaving it) makes
    Telegram refuse all of them: the peers are then asked for in halves, and only those it refuses are left out."""
    try:
        r = await client.invoke(
            raw.functions.messages.GetPeerDialogs(
                peers=[raw.types.InputDialogPeer(peer=peer) for peer in peers]
            )
        )
    except (BadRequest, Forbidden, NotAcceptable):
        if len(peers) > 1:
            middle = len(peers) // 2
            await read_peer_dialogs(client, peers[:middle], users, chats)
            await read_peer_dialogs(client, peers[middle:], users, chats)

        return

    users.update({i.id: i for i in r.users})
    chats.update({i.id: i for i in r.chats})


class GetFolders:
    async def get_folders(
        self: "pyrogram.Client",
        folder_ids: Union[int, Iterable[int]] = None
    ) -> Union["types.Folder", List["types.Folder"]]:
        """Get one or more folders by using folder identifiers.

        .. include:: /_includes/usable-by/users.rst

        Parameters:
            folder_ids (``int`` | Iterable of ``int``, *optional*):
                Pass a single folder identifier or an iterable of folder ids (as integers) to get the content of the
                folders themselves.
                By default all folders are returned.

        Returns:
            :obj:`~pyrogram.types.Folder` | List of :obj:`~pyrogram.types.Folder`: In case *folder_ids* was not
            a list, a single folder is returned, otherwise a list of folders is returned.

        Example:
            .. code-block:: python

                # Get one folder
                await app.get_folders(12345)

                # Get more than one folders (list of folders)
                await app.get_folders([12345, 12346])

                # Get all folders
                await app.get_folders()
        """
        is_iterable = hasattr(folder_ids, "__iter__")
        ids = set(folder_ids) if is_iterable else {folder_ids}

        dialog_filters = await self.invoke(raw.functions.messages.GetDialogFilters())

        raw_folders = [
            folder for folder in dialog_filters.filters
            if not isinstance(folder, raw.types.DialogFilterDefault) and (is_iterable and folder.id in ids or not is_iterable)
        ]

        raw_peers = {}
        for folder in raw_folders:
            for peer in folder.pinned_peers + folder.include_peers + getattr(folder, "exclude_peers", []):
                peer_id = folder_peer_id(self, peer)

                if peer_id is not None:
                    raw_peers[peer_id] = peer

        users = {}
        chats = {}
        peers = list(raw_peers.values())

        for i in range(0, len(peers), 100):
            await read_peer_dialogs(self, peers[i:i + 100], users, chats)

        folders = types.List([types.Folder._parse(self, folder, users, chats) for folder in raw_folders])

        if not folders:
            return None

        if folder_ids:
            if is_iterable:
                return folders
            else:
                for folder in folders:
                    if folder.id == folder_ids:
                        return folder
                return None

        return folders
