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


async def set_custom_verification(
    client: "pyrogram.Client",
    peer_id: Union[int, str],
    is_verified: bool,
    custom_description: Optional[str] = None,
    parse_mode: Optional["enums.ParseMode"] = None,
    custom_description_entities: Optional[List["types.MessageEntity"]] = None
) -> bool:
    description = None

    if custom_description:
        text, entities = (await utils.parse_text_entities(
            client, custom_description, parse_mode, custom_description_entities
        )).values()

        if text:
            # Only text links are supported in the description, so the other entities are left out
            description = raw.types.TextWithEntities(
                text=text,
                entities=[entity for entity in entities or [] if isinstance(entity, raw.types.MessageEntityTextUrl)]
            )

    return await client.invoke(
        raw.functions.bots.SetCustomVerification(
            peer=await client.resolve_peer(peer_id),
            enabled=is_verified,
            custom_description=description
        )
    )


class VerifyUser:
    async def verify_user(
        self: "pyrogram.Client",
        user_id: Union[int, str],
        custom_description: Optional[str] = None,
        parse_mode: Optional["enums.ParseMode"] = None,
        custom_description_entities: Optional[List["types.MessageEntity"]] = None
    ) -> bool:
        """Verify a user on behalf of the organization which is represented by the bot.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            user_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target user.

            custom_description (``str``, *optional*):
                Custom description for the verification; 0-70 characters.
                Must be empty if the organization isn't allowed to provide a custom verification description.
                Only text links are supported in it: other entities are left out.

            parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

            custom_description_entities (List of :obj:`~pyrogram.types.MessageEntity`, *optional*):
                List of special entities that appear in the custom description, which can be specified instead of
                *parse_mode*.

        Returns:
            ``bool``: True on success.

        Example:
            .. code-block:: python

                # Verify with the description of the organization
                await app.verify_user(user_id)

                # Verify with a custom description
                await app.verify_user(user_id, "Official partner of [ACME](https://example.org)")
        """
        return await set_custom_verification(
            self, user_id, True, custom_description, parse_mode, custom_description_entities
        )
