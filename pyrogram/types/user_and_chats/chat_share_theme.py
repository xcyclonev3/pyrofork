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


from typing import Dict, List, Optional

import pyrogram
from pyrogram import raw, types
from ..object import Object


class ChatShareTheme(Object):
    """The theme of the screen for sharing a link to a user or a chat. It can be one of:

    - :obj:`~pyrogram.types.ChatShareThemeEmoji`
    - :obj:`~pyrogram.types.ChatShareThemeUniqueGift`
    """

    @staticmethod
    async def _parse(
        client: "pyrogram.Client",
        theme: "raw.base.ShareTheme",
        users: Dict[int, "raw.base.User"] = None,
        chats: Dict[int, "raw.base.Chat"] = None
    ) -> Optional["ChatShareTheme"]:
        if isinstance(theme, raw.types.ShareThemeEmojiBackdrop):
            return ChatShareThemeEmoji(
                emojis=types.List(filter(None, (types.Reaction._parse(client, e) for e in theme.emojis or []))),
                background_backdrop_id=theme.backdrop_id
            )

        if isinstance(theme, raw.types.ShareThemeGift):
            return ChatShareThemeUniqueGift(gift=await types.Gift._parse(client, theme.stargift, users, chats))

        # shareThemeDefault: the default theme
        return None


class ChatShareThemeEmoji(ChatShareTheme):
    """The theme with emoji placed on a background.

    Parameters:
        emojis (List of :obj:`~pyrogram.types.Reaction`):
            The emoji, regular or custom; 0-6.

        background_backdrop_id (``int``, *optional*):
            Identifier of the backdrop used as the background (see
            :meth:`~pyrogram.Client.get_chat_share_theme_backdrops`); None if the default background is used.
    """

    def __init__(self, *, emojis: List["types.Reaction"], background_backdrop_id: int = None):
        super().__init__()

        self.emojis = emojis
        self.background_backdrop_id = background_backdrop_id


class ChatShareThemeUniqueGift(ChatShareTheme):
    """The theme based on a unique gift owned by the user or the chat.

    Parameters:
        gift (:obj:`~pyrogram.types.Gift`):
            The gift.
    """

    def __init__(self, *, gift: "types.Gift"):
        super().__init__()

        self.gift = gift


class ChatShareThemeBackdrop(Object):
    """A backdrop, which can be used as the background of a theme of the screen for sharing a link to a user or a
    chat.

    Parameters:
        id (``int``):
            Unique identifier of the backdrop.

        name (``str``):
            Name of the backdrop.

        center_color (``int``):
            Color in the center of the backdrop, in the RGB format.

        edge_color (``int``):
            Color on the edges of the backdrop, in the RGB format.

        pattern_color (``int``):
            Color of the pattern on the backdrop, in the RGB format.

        text_color (``int``):
            Color of texts on the backdrop, in the RGB format.
    """

    def __init__(
        self,
        *,
        id: int,
        name: str,
        center_color: int,
        edge_color: int,
        pattern_color: int,
        text_color: int
    ):
        super().__init__()

        self.id = id
        self.name = name
        self.center_color = center_color
        self.edge_color = edge_color
        self.pattern_color = pattern_color
        self.text_color = text_color

    @staticmethod
    def _parse(backdrop: "raw.types.ShareThemeBackdropOption") -> "ChatShareThemeBackdrop":
        return ChatShareThemeBackdrop(
            id=backdrop.backdrop_id,
            name=backdrop.name,
            center_color=backdrop.center_color,
            edge_color=backdrop.edge_color,
            pattern_color=backdrop.pattern_color,
            text_color=backdrop.text_color
        )
