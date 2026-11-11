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


import pyrogram
from pyrogram import raw


class EditSharedWidgetData:
    async def edit_shared_widget_data(
        self: "pyrogram.Client",
        widget_id: int,
        public_data: str,
        cache_time: int = None
    ) -> bool:
        """Edit the public data of a shared widget created by the bot, at most once per second.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            widget_id (``int``):
                Unique identifier of the shared widget (:obj:`~pyrogram.types.Widget` *id*).

            public_data (``str``):
                New public data of the widget, 0-1024 bytes; pass "" to remove it.

            cache_time (``int``, *optional*):
                The maximum amount of time in seconds that apps may cache the public data of the widget; 5-3600.
                If not given, the current value is kept, which is 30 by default.

        Returns:
            ``bool``: True, on success.

        Example:
            .. code-block:: python

                await app.edit_shared_widget_data(message.widget.id, "new data", cache_time=60)
        """
        return await self.invoke(
            raw.functions.messages.EditWidgetData(
                widget_id=int(widget_id),
                public_data=public_data,
                cache_time=cache_time
            )
        )
