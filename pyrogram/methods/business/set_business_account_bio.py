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


class SetBusinessAccountBio:
    async def set_business_account_bio(
        self: "pyrogram.Client",
        business_connection_id: str,
        bio: Optional[str] = None
    ) -> bool:
        """Change the bio of a managed business account.

        .. note::

            Requires the `can_edit_bio` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection.

            bio (``str``, *optional*):
                The new bio of the business account; 0-140 characters.
                Omit it or pass "" (empty string) to remove the bio.

        Returns:
            ``bool``: On success, True is returned.

        Example:
            .. code-block:: python

                # Set a new bio
                await app.set_business_account_bio(connection_id, "Open every day from 9 to 18")

                # Remove the bio
                await app.set_business_account_bio(connection_id)
        """
        await self.invoke(
            raw.functions.InvokeWithBusinessConnection(
                connection_id=business_connection_id,
                query=raw.functions.account.UpdateProfile(
                    about=bio or ""
                )
            )
        )

        return True
