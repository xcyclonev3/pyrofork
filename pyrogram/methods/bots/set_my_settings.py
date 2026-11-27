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
from pyrogram.types.rich_messages.input_rich_message import get_input_user

INLINE_FEEDBACK_SHARE_DENOMINATORS = (0, 1, 10, 100, 1000)

# Bot API names of the modes, as the server's (TDLib's botCallbackQueryMode)
CALLBACK_QUERY_MODES = {"default": "", "auto": "auto", "inline": "inline"}


class SetMySettings:
    async def set_my_settings(
        self: "pyrogram.Client",
        supports_inline_queries: bool = None,
        inline_query_placeholder: str = None,
        needs_inline_query_location: bool = None,
        inline_feedback_share_denominator: int = None,
        can_join_groups: bool = None,
        can_read_all_group_messages: bool = None,
        can_connect_to_business: bool = None,
        can_manage_bots: bool = None,
        supports_guest_queries: bool = None,
        supports_join_request_queries: bool = None,
        has_topics_enabled: bool = None,
        allows_users_to_create_topics: bool = None,
        has_topic_sidebar: bool = None,
        can_communicate_with_bots: bool = None,
        callback_query_mode: str = None,
        bot_id: Union[int, str] = None
    ) -> bool:
        """Change the settings of a bot. Settings that aren't passed stay as they are.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            supports_inline_queries (``bool``, *optional*):
                Pass True to enable inline mode for the bot or False to disable it.

            inline_query_placeholder (``str``, *optional*):
                New placeholder for inline queries, shown in the input field after the bot's username.
                Pass an empty string to use the default placeholder.

            needs_inline_query_location (``bool``, *optional*):
                Pass True to request the location of the user with every inline query, or False to stop requesting it.

            inline_feedback_share_denominator (``int``, *optional*):
                The bot receives 1 out of *inline_feedback_share_denominator* chosen inline results.
                One of 1, 10, 100 or 1000; pass 0 to stop receiving chosen inline results.

            can_join_groups (``bool``, *optional*):
                Pass True to allow adding the bot to groups, or False to disallow it.

            can_read_all_group_messages (``bool``, *optional*):
                Pass True to disable privacy mode for the bot, or False to enable it.

            can_connect_to_business (``bool``, *optional*):
                Pass True to allow connecting the bot to user accounts to manage them, or False to disallow it.

            can_manage_bots (``bool``, *optional*):
                Pass True to allow creating other bots controlled by the bot, or False to disallow it.

            supports_guest_queries (``bool``, *optional*):
                Pass True to allow guest queries from chats the bot isn't a member of, or False to disallow them.

            supports_join_request_queries (``bool``, *optional*):
                Pass True to allow assigning the bot to process join request queries, or False to disallow it.

            has_topics_enabled (``bool``, *optional*):
                Pass True to enable forum topic mode in private chats with the bot, or False to disable it.

            allows_users_to_create_topics (``bool``, *optional*):
                Pass True to allow users to create and delete topics in private chats with the bot, or False to
                disallow it.

            has_topic_sidebar (``bool``, *optional*):
                Pass True to show the topics of private chats with the bot in a sidebar, or False to stop it.

            can_communicate_with_bots (``bool``, *optional*):
                Pass True to allow the bot to communicate with other bots in groups, private chats and through
                business accounts, or False to disallow it.

            callback_query_mode (``str``, *optional*):
                How the bot receives the callback queries of buttons in messages it sent:
                "default" (always with the message, inaccessible if the bot can't access it), "auto" (with the
                inline message identifier instead, if the message is inaccessible) or "inline" (always with the
                inline message identifier).

            bot_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of a bot owned by the account.
                For users only: bots change their own settings.

        Returns:
            ``bool``: True on success.

        Raises:
            ValueError: In case *inline_feedback_share_denominator* or *callback_query_mode* has an unknown value.

        Example:
            .. code-block:: python

                await app.set_my_settings(supports_inline_queries=True, inline_query_placeholder="Search…")

                # A user account changes the settings of its bot
                await app.set_my_settings(can_join_groups=False, bot_id="my_bot")
        """
        if inline_feedback_share_denominator is not None \
                and inline_feedback_share_denominator not in INLINE_FEEDBACK_SHARE_DENOMINATORS:
            raise ValueError("inline_feedback_share_denominator must be one of 0, 1, 10, 100 or 1000")

        if callback_query_mode is not None and callback_query_mode not in CALLBACK_QUERY_MODES:
            raise ValueError('callback_query_mode must be one of "default", "auto" or "inline"')

        settings = dict(
            inline_mode=supports_inline_queries,
            inline_placeholder=inline_query_placeholder,
            inline_geo=needs_inline_query_location,
            inline_feedback=inline_feedback_share_denominator,
            nochats=None if can_join_groups is None else not can_join_groups,
            chat_history=can_read_all_group_messages,
            business=can_connect_to_business,
            can_manage_bots=can_manage_bots,
            guestchat=supports_guest_queries,
            guard=supports_join_request_queries,
            forum_view=has_topics_enabled,
            forum_can_manage_topics=allows_users_to_create_topics,
            forum_sidebar=has_topic_sidebar,
            bot_to_bot_communication_mode=can_communicate_with_bots,
            callback_mode=None if callback_query_mode is None else CALLBACK_QUERY_MODES[callback_query_mode]
        )

        # Nothing to change
        if all(value is None for value in settings.values()):
            return True

        r = await self.invoke(
            raw.functions.bots.SetBotSettings(
                bot=get_input_user(await self.resolve_peer(bot_id)) if bot_id is not None else None,
                **settings
            )
        )

        # The answer is the bot with its new settings: a bot's own settings are kept in Client.me
        if isinstance(r, raw.types.User):
            await self.fetch_peers([r])

            if bot_id is None and r.is_self:
                self.me = pyrogram.types.User._parse(self, r)

        return True
