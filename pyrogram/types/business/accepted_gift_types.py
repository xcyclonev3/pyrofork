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

from pyrogram import raw

from ..object import Object


class AcceptedGiftTypes(Object):
    """The types of gifts that can be gifted to a user or a chat.

    Every type is accepted unless it is set to False, as on a new account.

    Parameters:
        unlimited_gifts (``bool``, *optional*):
            True, if unlimited regular gifts are accepted. Defaults to True.

        limited_gifts (``bool``, *optional*):
            True, if limited regular gifts are accepted. Defaults to True.

        unique_gifts (``bool``, *optional*):
            True, if unique gifts or gifts that can be upgraded to unique for free are accepted. Defaults to True.

        premium_subscription (``bool``, *optional*):
            True, if a Telegram Premium subscription is accepted. Defaults to True.

        gifts_from_channels (``bool``, *optional*):
            True, if transfers of unique gifts from channels are accepted. Defaults to True.
    """

    def __init__(
        self,
        *,
        unlimited_gifts: bool = True,
        limited_gifts: bool = True,
        unique_gifts: bool = True,
        premium_subscription: bool = True,
        gifts_from_channels: bool = True
    ):
        super().__init__()

        self.unlimited_gifts = unlimited_gifts
        self.limited_gifts = limited_gifts
        self.unique_gifts = unique_gifts
        self.premium_subscription = premium_subscription
        self.gifts_from_channels = gifts_from_channels

    @staticmethod
    def _parse(disallowed_gifts: Optional["raw.types.DisallowedGiftsSettings"]) -> "AcceptedGiftTypes":
        # Telegram leaves the settings out when no gift is disallowed
        if disallowed_gifts is None:
            return AcceptedGiftTypes()

        return AcceptedGiftTypes(
            unlimited_gifts=not disallowed_gifts.disallow_unlimited_stargifts,
            limited_gifts=not disallowed_gifts.disallow_limited_stargifts,
            unique_gifts=not disallowed_gifts.disallow_unique_stargifts,
            premium_subscription=not disallowed_gifts.disallow_premium_gifts,
            gifts_from_channels=not disallowed_gifts.disallow_stargifts_from_channels
        )

    def write(self) -> Optional["raw.types.DisallowedGiftsSettings"]:
        # None is the default, so only an explicit false value refuses a type of gifts
        refused = {
            name: accepted is not None and not accepted
            for name, accepted in (
                ("disallow_unlimited_stargifts", self.unlimited_gifts),
                ("disallow_limited_stargifts", self.limited_gifts),
                ("disallow_unique_stargifts", self.unique_gifts),
                ("disallow_premium_gifts", self.premium_subscription),
                ("disallow_stargifts_from_channels", self.gifts_from_channels)
            )
        }

        # Telegram leaves the settings out when no gift is refused, and so does TDLib for the Bot API
        if not any(refused.values()):
            return None

        return raw.types.DisallowedGiftsSettings(**refused)
