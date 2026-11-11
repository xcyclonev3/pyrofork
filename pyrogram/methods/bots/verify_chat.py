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
from pyrogram import enums, types

from .verify_user import set_custom_verification


class VerifyChat:
    async def verify_chat(
        self: "pyrogram.Client",
        chat_id: Union[int, str],
        custom_description: Optional[str] = None,
        parse_mode: Optional["enums.ParseMode"] = None,
        custom_description_entities: Optional[List["types.MessageEntity"]] = None
    ) -> bool:
        """Verify a chat on behalf of the organization which is represented by the bot.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target bot, supergroup or channel.
                Channel direct messages chats can't be verified.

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
                await app.verify_chat(chat_id)

                # Verify with a custom description
                await app.verify_chat(chat_id, "Official channel of [ACME](https://example.org)")
        """
        return await set_custom_verification(
            self, chat_id, True, custom_description, parse_mode, custom_description_entities
        )
