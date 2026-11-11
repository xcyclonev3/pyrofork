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

from typing import Union

import pyrogram
from pyrogram import raw

from ..payments.craft_gift import _get_input_saved_star_gift


class DeleteBusinessAccountGift:
    async def delete_business_account_gift(
        self: "pyrogram.Client",
        business_connection_id: str,
        owned_gift_id: Union[int, str]
    ) -> bool:
        """Delete a regular gift owned by a managed business account without receiving Telegram Stars for it.

        The gift can be deleted only if it isn't limited and wasn't refunded.

        .. note::

            Requires the `can_convert_gifts_to_stars` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection.

            owned_gift_id (``int`` | ``str``):
                Unique identifier of the regular gift to delete: the message ID of the gift, as in the *message_id*
                of the :obj:`~pyrogram.types.Gift` objects returned by
                :meth:`~pyrogram.Client.get_business_account_gifts`.

        Returns:
            ``bool``: On success, True is returned.

        Raises:
            ValueError: In case *owned_gift_id* isn't a gift identifier.

        Example:
            .. code-block:: python

                # Delete the regular gift received in the message 123
                await app.delete_business_account_gift(connection_id, 123)
        """
        if isinstance(owned_gift_id, bool) or not isinstance(owned_gift_id, (int, str)):
            raise ValueError(f"owned_gift_id has to be int or str, but {type(owned_gift_id)} was provided")

        r = await self.invoke(
            raw.functions.InvokeWithBusinessConnection(
                connection_id=business_connection_id,
                query=raw.functions.payments.DeleteStarGift(
                    stargift=await _get_input_saved_star_gift(self, owned_gift_id)
                )
            )
        )

        return bool(r)
