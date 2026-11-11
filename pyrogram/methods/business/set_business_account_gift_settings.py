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
from pyrogram import raw, types


class SetBusinessAccountGiftSettings:
    async def set_business_account_gift_settings(
        self: "pyrogram.Client",
        business_connection_id: str,
        show_gift_button: bool,
        accepted_gift_types: "types.AcceptedGiftTypes"
    ) -> bool:
        """Change the privacy settings pertaining to incoming gifts in a managed business account.

        .. note::

            Requires the `can_change_gift_settings` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection.

            show_gift_button (``bool``):
                Pass True if a button for sending a gift to the user or by the business account must always be shown
                in the input field.

            accepted_gift_types (:obj:`~pyrogram.types.AcceptedGiftTypes`):
                Types of gifts accepted by the business account.

        Returns:
            ``bool``: On success, True is returned.

        Raises:
            ValueError: In case *accepted_gift_types* isn't a :obj:`~pyrogram.types.AcceptedGiftTypes`.

        Example:
            .. code-block:: python

                from pyrogram import types

                # Show the gift button and accept every gift but unique ones
                await app.set_business_account_gift_settings(
                    connection_id,
                    show_gift_button=True,
                    accepted_gift_types=types.AcceptedGiftTypes(unique_gifts=False)
                )
        """
        if not isinstance(accepted_gift_types, types.AcceptedGiftTypes):
            raise ValueError("accepted_gift_types must be a types.AcceptedGiftTypes")

        # The gift settings only, as TDLib sends them for the Bot API: through a business connection the privacy
        # settings can't be read (account.getGlobalPrivacySettings isn't available there), and
        # account.setGlobalPrivacySettings is restricted to what a business bot may change (BOT_ACCESS_FORBIDDEN)
        await self.invoke(
            raw.functions.InvokeWithBusinessConnection(
                connection_id=business_connection_id,
                query=raw.functions.account.SetGlobalPrivacySettings(
                    settings=raw.types.GlobalPrivacySettings(
                        display_gifts_button=bool(show_gift_button),
                        disallowed_gifts=accepted_gift_types.write()
                    )
                )
            )
        )

        return True
