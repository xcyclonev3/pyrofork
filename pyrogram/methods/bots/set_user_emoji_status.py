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

from datetime import datetime
from typing import Optional, Union

import pyrogram
from pyrogram import raw, utils


class SetUserEmojiStatus:
    async def set_user_emoji_status(
        self: "pyrogram.Client",
        user_id: Union[int, str],
        emoji_status_custom_emoji_id: Optional[int] = None,
        emoji_status_expiration_date: Optional[datetime] = None
    ) -> bool:
        """Change the emoji status of a user who previously allowed the bot to manage their emoji status, with the
        method *requestEmojiStatusAccess* of a Mini App.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            user_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target user.

            emoji_status_custom_emoji_id (``int``, *optional*):
                Custom emoji identifier of the emoji status to set.
                Pass None to remove the status.

            emoji_status_expiration_date (:py:obj:`~datetime.datetime`, *optional*):
                Expiration date of the emoji status, if any.

        Returns:
            ``bool``: True on success.

        Raises:
            ValueError: In case *emoji_status_expiration_date* is passed without *emoji_status_custom_emoji_id*.

        Example:
            .. code-block:: python

                from datetime import datetime, timedelta

                # Set the emoji status for a day
                await app.set_user_emoji_status(user_id, 5368324170671202286, datetime.now() + timedelta(days=1))

                # Remove the emoji status
                await app.set_user_emoji_status(user_id)
        """
        if emoji_status_custom_emoji_id:
            emoji_status = raw.types.EmojiStatus(
                document_id=int(emoji_status_custom_emoji_id),
                until=utils.datetime_to_timestamp(emoji_status_expiration_date)
            )
        elif emoji_status_expiration_date:
            raise ValueError("Pass emoji_status_custom_emoji_id with emoji_status_expiration_date")
        else:
            emoji_status = raw.types.EmojiStatusEmpty()

        return await self.invoke(
            raw.functions.bots.UpdateUserEmojiStatus(
                user_id=await self.resolve_peer(user_id),
                emoji_status=emoji_status
            )
        )
