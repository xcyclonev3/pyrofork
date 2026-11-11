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


class SetBusinessAccountName:
    async def set_business_account_name(
        self: "pyrogram.Client",
        business_connection_id: str,
        first_name: str,
        last_name: Optional[str] = None
    ) -> bool:
        """Change the first and last name of a managed business account.

        .. note::

            Requires the `can_edit_name` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection.

            first_name (``str``):
                The new first name of the business account; 1-64 characters.

            last_name (``str``, *optional*):
                The new last name of the business account; 0-64 characters.
                Omit it or pass "" (empty string) to remove the last name.

        Returns:
            ``bool``: On success, True is returned.

        Raises:
            ValueError: In case *first_name* is empty.

        Example:
            .. code-block:: python

                # Set the first and last name
                await app.set_business_account_name(connection_id, "Jane", "Doe")

                # Set the first name and remove the last name
                await app.set_business_account_name(connection_id, "Jane")
        """
        if not first_name or not first_name.strip():
            raise ValueError("first_name must not be empty")

        await self.invoke(
            raw.functions.InvokeWithBusinessConnection(
                connection_id=business_connection_id,
                # Both names are sent, as the Bot API does: the name becomes exactly the one given
                query=raw.functions.account.UpdateProfile(
                    first_name=first_name,
                    last_name=last_name or ""
                )
            )
        )

        return True
