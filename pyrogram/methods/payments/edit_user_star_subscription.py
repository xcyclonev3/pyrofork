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


class EditUserStarSubscription:
    async def edit_user_star_subscription(
        self: "pyrogram.Client",
        user_id: Union[int, str],
        telegram_payment_charge_id: str,
        is_canceled: bool
    ) -> bool:
        """Cancel or re-enable the extension of a subscription of a user paid in Telegram Stars.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            user_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the user whose subscription will be edited.

            telegram_payment_charge_id (``str``):
                Telegram payment identifier for the subscription, as found in
                :obj:`~pyrogram.types.SuccessfulPayment`.

            is_canceled (``bool``):
                Pass True to cancel the extension of the subscription; the subscription stays active up to the end
                of the current subscription period.
                Pass False to allow the user to re-enable a subscription that was previously canceled by the bot.

        Returns:
            ``bool``: True on success.

        Example:
            .. code-block:: python

                # Cancel the extension of the subscription
                await app.edit_user_star_subscription(user_id, telegram_payment_charge_id, True)

                # Let the user re-enable it
                await app.edit_user_star_subscription(user_id, telegram_payment_charge_id, False)
        """
        return await self.invoke(
            raw.functions.payments.BotCancelStarsSubscription(
                user_id=await self.resolve_peer(user_id),
                charge_id=telegram_payment_charge_id,
                restore=not is_canceled
            )
        )
