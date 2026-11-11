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

from typing import Optional

import pyrogram
from pyrogram import raw


class SetBusinessAccountUsername:
    async def set_business_account_username(
        self: "pyrogram.Client",
        business_connection_id: str,
        username: Optional[str] = None
    ) -> bool:
        """Change the username of a managed business account.

        .. note::

            Requires the `can_edit_username` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection.

            username (``str``, *optional*):
                The new username of the business account, without the "@"; 0-32 characters.
                Omit it or pass "" (empty string) to remove the username.

        Returns:
            ``bool``: On success, True is returned.

        Example:
            .. code-block:: python

                # Set a new username
                await app.set_business_account_username(connection_id, "new_username")

                # Remove the username
                await app.set_business_account_username(connection_id)
        """
        await self.invoke(
            raw.functions.InvokeWithBusinessConnection(
                connection_id=business_connection_id,
                query=raw.functions.account.UpdateUsername(
                    username=username or ""
                )
            )
        )

        return True
