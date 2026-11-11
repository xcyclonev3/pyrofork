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


class RemoveBusinessAccountProfilePhoto:
    async def remove_business_account_profile_photo(
        self: "pyrogram.Client",
        business_connection_id: str,
        is_public: bool = None
    ) -> bool:
        """Remove the current profile photo of a managed business account.

        After the main photo is removed, the previous profile photo (if present) becomes the main photo.

        .. note::

            Requires the `can_edit_profile_photo` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection.

            is_public (``bool``, *optional*):
                Pass True to remove the public photo, which is visible even if the main photo is hidden by the
                privacy settings of the business account.

        Returns:
            ``bool``: On success, True is returned.

        Example:
            .. code-block:: python

                # Remove the main profile photo
                await app.remove_business_account_profile_photo(connection_id)

                # Remove the public photo
                await app.remove_business_account_profile_photo(connection_id, is_public=True)
        """
        await self.invoke(
            raw.functions.InvokeWithBusinessConnection(
                connection_id=business_connection_id,
                query=raw.functions.photos.UpdateProfilePhoto(
                    id=raw.types.InputPhotoEmpty(),
                    fallback=is_public
                )
            )
        )

        return True
