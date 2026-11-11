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

from typing import List, Optional, Union

import pyrogram
from pyrogram import enums, raw, types, utils

# The entities kept in the text shown with a gift; the Bot API ignores the others
GIFT_TEXT_ENTITIES = (
    raw.types.MessageEntityBold,
    raw.types.MessageEntityItalic,
    raw.types.MessageEntityUnderline,
    raw.types.MessageEntityStrike,
    raw.types.MessageEntitySpoiler,
    raw.types.MessageEntityCustomEmoji,
    raw.types.MessageEntityFormattedDate
)


class GiftPremiumSubscription:
    async def gift_premium_subscription(
        self: "pyrogram.Client",
        user_id: Union[int, str],
        month_count: int,
        star_count: int,
        text: Optional[str] = None,
        parse_mode: Optional["enums.ParseMode"] = None,
        entities: Optional[List["types.MessageEntity"]] = None
    ) -> bool:
        """Gift a Telegram Premium subscription to a user, paid in Telegram Stars from the balance of the bot.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            user_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target user who will receive a Telegram Premium
                subscription.

            month_count (``int``):
                Number of months the Telegram Premium subscription will be active for the user; must be one of 3, 6
                or 12.

            star_count (``int``):
                Number of Telegram Stars to pay for the Telegram Premium subscription; must be 1000 for 3 months,
                1500 for 6 months, and 2500 for 12 months.
                Nothing is paid if the subscription has another price.

            text (``str``, *optional*):
                Text that will be shown along with the service message about the subscription; 0-128 characters.
                Only bold, italic, underline, strikethrough, spoiler, custom emoji and date-time entities are kept.

            parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

            entities (List of :obj:`~pyrogram.types.MessageEntity`, *optional*):
                List of special entities that appear in the text, which can be specified instead of *parse_mode*.

        Returns:
            ``bool``: True on success.

        Raises:
            ValueError: In case *month_count* or *star_count* isn't positive, or the subscription doesn't cost
                *star_count* Telegram Stars, in which case nothing is paid.

        Example:
            .. code-block:: python

                # Gift 3 months of Telegram Premium for 1000 Telegram Stars
                await app.gift_premium_subscription(user_id, 3, 1000, "Enjoy **Telegram Premium**!")
        """
        if month_count <= 0:
            raise ValueError("month_count must be positive")

        if star_count <= 0:
            raise ValueError("star_count must be positive")

        message = None

        if text:
            text, entities = (await utils.parse_text_entities(self, text, parse_mode, entities)).values()

            if text:
                message = raw.types.TextWithEntities(
                    text=text,
                    entities=[entity for entity in entities or [] if isinstance(entity, GIFT_TEXT_ENTITIES)]
                )

        invoice = raw.types.InputInvoicePremiumGiftStars(
            user_id=await self.resolve_peer(user_id),
            months=month_count,
            message=message
        )

        form = await self.invoke(
            raw.functions.payments.GetPaymentForm(
                invoice=invoice
            )
        )

        # Telegram sets the price: pay it only if it is the one the caller agreed to, as the Bot API does with
        # star_count
        if (
            not isinstance(form, (raw.types.payments.PaymentFormStars, raw.types.payments.PaymentFormStarGift))
            or form.invoice.currency != "XTR"
        ):
            raise ValueError("The Telegram Premium subscription can't be paid in Telegram Stars")

        price = sum(labeled_price.amount for labeled_price in form.invoice.prices)

        if price != star_count:
            raise ValueError(f"The Telegram Premium subscription costs {price} Telegram Stars, not {star_count}")

        await self.invoke(
            raw.functions.payments.SendStarsForm(
                form_id=form.form_id,
                invoice=invoice
            )
        )

        return True
