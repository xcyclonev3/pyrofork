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


import logging
import zlib
from typing import Optional

import pyrogram
from pyrogram import raw
from ..object import Object

log = logging.getLogger(__name__)

# The HTML of a widget is at most 32768 bytes: what decompresses to much more isn't a widget, and isn't decompressed
MAX_WIDGET_HTML_SIZE = 1 << 20


def decompress_widget_html(payload: bytes) -> Optional[str]:
    """The HTML of a widget, sent compressed with gzip (or zlib), as TDLib reads it; None if it isn't valid UTF-8 or
    decompresses to more than MAX_WIDGET_HTML_SIZE bytes."""
    try:
        decompressor = zlib.decompressobj(zlib.MAX_WBITS | 32)  # gzip or zlib header
        html = decompressor.decompress(payload, MAX_WIDGET_HTML_SIZE + 1)
    except zlib.error:
        return None

    # Too big, or cut short
    if len(html) > MAX_WIDGET_HTML_SIZE or decompressor.unconsumed_tail or not decompressor.eof:
        return None

    try:
        return html.decode()
    except UnicodeDecodeError:
        return None


class Widget(Object):
    """An HTML widget.

    Parameters:
        html (``str``):
            HTML code of the widget.

        id (``int``, *optional*):
            Unique identifier of the shared widget, which can be used to send the widget again with
            :meth:`~pyrogram.Client.send_shared_widget`; None if the widget isn't shared.

        width (``int``, *optional*):
            Width of the widget in logical pixels; None if the widget occupies the whole width of the message bubble.

        height (``int``, *optional*):
            Height of the widget in logical pixels; None if the height of the widget isn't fixed.

        public_data (``str``, *optional*):
            Public data of the widget, which is available wherever the widget is shown.
            All messages with a shared widget have the same public data.

        chat_data (``str``, *optional*):
            Data of the widget, which is specific to the message.

        can_send_queries (``bool``, *optional*):
            True, if the widget can send queries to the bot.

        is_copy (``bool``, *optional*):
            True, if the message is a copy of a message with the widget.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        html: str,
        id: int = None,
        width: int = None,
        height: int = None,
        public_data: str = None,
        chat_data: str = None,
        can_send_queries: bool = None,
        is_copy: bool = None
    ):
        super().__init__(client)

        self.html = html
        self.id = id
        self.width = width
        self.height = height
        self.public_data = public_data
        self.chat_data = chat_data
        self.can_send_queries = can_send_queries
        self.is_copy = is_copy

    @staticmethod
    def _parse(
        client: "pyrogram.Client",
        widget: "raw.types.MessageMediaWidget"
    ) -> Optional["Widget"]:
        html = decompress_widget_html(widget.payload)

        if html is None:
            log.warning("A widget with an invalid HTML payload is left out")
            return None

        return Widget(
            html=html,
            id=widget.widget_id,
            width=widget.width if widget.width > 0 else None,
            height=widget.height if widget.height > 0 else None,
            public_data=widget.public_data,
            chat_data=widget.chat_data,
            can_send_queries=widget.can_query or None,
            is_copy=widget.is_copy or None,
            client=client
        )
