#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#  Copyright (C) 2022-present Mayuri-Chan <https://github.com/Mayuri-Chan>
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

from typing import Union, List, Match, Optional

import pyrogram
from pyrogram import raw, enums
from pyrogram import types
from ..object import Object
from ..update import Update
from ... import utils


class CallbackQuery(Object, Update):
    """An incoming callback query from a callback button in an inline keyboard.

    If the button that originated the query was attached to a message sent by the bot, the field *message*
    will be present. If the button was attached to a message sent via the bot (in inline mode), the field
    *inline_message_id* will be present. Exactly one of the fields *data* or *game_short_name* will be present.

    Parameters:
        id (``str``):
            Unique identifier for this query.

        from_user (:obj:`~pyrogram.types.User`):
            Sender.

        chat_instance (``str``, *optional*):
            Global identifier, uniquely corresponding to the chat to which the message with the callback button was
            sent. Useful for high scores in games.

        message (:obj:`~pyrogram.types.Message`, *optional*):
            Message with the callback button that originated the query. Note that message content and message date will
            not be available if the message is too old.

        inline_message_id (``str``):
            Identifier of the message sent via the bot in inline mode, that originated the query.

        data (``str`` | ``bytes``, *optional*):
            Data associated with the callback button. Be aware that a bad client can send arbitrary data in this field.

        game_short_name (``str``, *optional*):
            Short name of a Game to be returned, serves as the unique identifier for the game.

        matches (List of regex Matches, *optional*):
            A list containing all `Match Objects <https://docs.python.org/3/library/re.html#match-objects>`_ that match
            the data of this callback query. Only applicable when using :obj:`Filters.regex <pyrogram.Filters.regex>`.

        ephemeral_message (:obj:`~pyrogram.types.EphemeralMessage`, *optional*):
            Ephemeral message with the callback button that originated the query.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        id: str,
        from_user: "types.User",
        chat_instance: str,
        message: "types.Message" = None,
        inline_message_id: str = None,
        data: Union[str, bytes] = None,
        game_short_name: str = None,
        matches: List[Match] = None,
        ephemeral_message: "types.EphemeralMessage" = None
    ):
        super().__init__(client)

        self.id = id
        self.from_user = from_user
        self.chat_instance = chat_instance
        self.message = message
        self.inline_message_id = inline_message_id
        self.data = data
        self.game_short_name = game_short_name
        self.matches = matches
        self.ephemeral_message = ephemeral_message

    @staticmethod
    async def _parse(client: "pyrogram.Client", callback_query, users, chats=None) -> "CallbackQuery":
        message = None
        inline_message_id = None
        ephemeral_message = None
        chat_instance = callback_query.chat_instance

        if isinstance(callback_query, raw.types.UpdateBotCallbackQuery):
            chat_id = utils.get_peer_id(callback_query.peer)
            message_id = callback_query.msg_id

            message = client.message_cache[(chat_id, message_id)]

            if not message:
                message = await utils.read_related_message(client, chat_id, message_ids=message_id)

            if not message or message.empty:
                # Without its content, but it's still known well enough to edit it or answer to it. Also when Telegram
                # answers messageEmpty (deleted, or otherwise out of the bot's reach, the Bot API's InaccessibleMessage):
                # that empty message had no chat, so callback_query.message.edit_media() and the like failed with
                # "'NoneType' object has no attribute 'id'". It stays empty, telling it apart from one not read now
                message = types.Message(
                    id=message_id,
                    chat=types.Chat._parse_peer(client, callback_query.peer, users, chats or {}, fallback=True),
                    empty=True if message else None,
                    client=client
                )
        elif isinstance(callback_query, raw.types.UpdateInlineBotCallbackQuery):
            inline_message_id = utils.pack_inline_message_id(callback_query.msg_id)
        elif isinstance(callback_query, raw.types.UpdateBusinessBotCallbackQuery):
            message = await types.Message._parse(
                client,
                callback_query.message,
                users,
                {},
                is_scheduled=False,
                replies=0,
                business_connection_id=callback_query.connection_id
            )
        elif isinstance(callback_query, raw.types.UpdateEphemeralBotCallbackQuery):
            ephemeral_message = await types.EphemeralMessage._parse(
                client, callback_query.message, users, chats or {}
            )
        # Try to decode callback query data into string. If that fails, fallback to bytes instead of decoding by
        # ignoring/replacing errors, this way, button clicks will still work.
        data = getattr(callback_query, "data", None)
        if data:
            try:
                data = data.decode()
            except (UnicodeDecodeError, AttributeError):
                data = data

        return CallbackQuery(
            id=str(callback_query.query_id),
            from_user=types.User._parse(client, users.get(callback_query.user_id)),
            message=message,
            inline_message_id=inline_message_id,
            chat_instance=str(chat_instance) if chat_instance is not None else None,
            data=data,
            game_short_name=getattr(callback_query, "game_short_name", None),
            ephemeral_message=ephemeral_message,
            client=client
        )

    async def answer(self, text: str = None, show_alert: bool = None, url: str = None, cache_time: int = 0):
        """Bound method *answer* of :obj:`~pyrogram.types.CallbackQuery`.

        Use this method as a shortcut for:

        .. code-block:: python

            await client.answer_callback_query(
                callback_query.id,
                text="Hello",
                show_alert=True
            )

        Example:
            .. code-block:: python

                await callback_query.answer("Hello", show_alert=True)

        Parameters:
            text (``str``, *optional*):
                Text of the notification. If not specified, nothing will be shown to the user, 0-200 characters.

            show_alert (``bool`` *optional*):
                If true, an alert will be shown by the client instead of a notification at the top of the chat screen.
                Defaults to False.

            url (``str`` *optional*):
                URL that will be opened by the user's client.
                If you have created a Game and accepted the conditions via @Botfather, specify the URL that opens your
                game – note that this will only work if the query comes from a callback_game button.
                Otherwise, you may use links like t.me/your_bot?start=XXXX that open your bot with a parameter.

            cache_time (``int`` *optional*):
                The maximum amount of time in seconds that the result of the callback query may be cached client-side.
                Telegram apps will support caching starting in version 3.14. Defaults to 0.
        """
        return await self._client.answer_callback_query(
            callback_query_id=self.id,
            text=text,
            show_alert=show_alert,
            url=url,
            cache_time=cache_time
        )

    async def edit_message_text(
        self,
        text: str,
        parse_mode: Optional["enums.ParseMode"] = None,
        disable_web_page_preview: bool = None,
        reply_markup: "types.InlineKeyboardMarkup" = None,
        business_connection_id: Optional[str] = None
    ) -> Union["types.Message", bool]:
        """Edit the text of messages attached to callback queries.

        Bound method *edit_message_text* of :obj:`~pyrogram.types.CallbackQuery`.

        Parameters:
            text (``str``):
                New text of the message.

            parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

            disable_web_page_preview (``bool``, *optional*):
                Disables link previews for links in this message.

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`, *optional*):
                An InlineKeyboardMarkup object.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection.
                for business bots only.

        Returns:
            :obj:`~pyrogram.types.Message` | ``bool``: On success, if the edited message was sent by the bot, the edited
            message is returned, otherwise True is returned (message sent via the bot, as inline query result).
            For ephemeral messages, the edited :obj:`~pyrogram.types.EphemeralMessage` is returned.

        Raises:
            RPCError: In case of a Telegram RPC error.
        """
        if self.ephemeral_message is not None:
            return await self.ephemeral_message.edit(text=text, parse_mode=parse_mode, reply_markup=reply_markup)

        if self.inline_message_id is None:
            return await self._client.edit_message_text(
                chat_id=self.message.chat.id,
                message_id=self.message.id,
                text=text,
                parse_mode=parse_mode,
                disable_web_page_preview=disable_web_page_preview,
                reply_markup=reply_markup,
                business_connection_id=getattr(self.message, "business_connection_id", None)
            )
        else:
            return await self._client.edit_inline_text(
                inline_message_id=self.inline_message_id,
                text=text,
                parse_mode=parse_mode,
                disable_web_page_preview=disable_web_page_preview,
                reply_markup=reply_markup
            )

    async def edit_message_caption(
        self,
        caption: str,
        parse_mode: Optional["enums.ParseMode"] = None,
        reply_markup: "types.InlineKeyboardMarkup" = None,
        business_connection_id: Optional[str] = None
    ) -> Union["types.Message", bool]:
        """Edit the caption of media messages attached to callback queries.

        Bound method *edit_message_caption* of :obj:`~pyrogram.types.CallbackQuery`.

        Parameters:
            caption (``str``):
                New caption of the message.

            parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`, *optional*):
                An InlineKeyboardMarkup object.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection.
                for business bots only.

        Returns:
            :obj:`~pyrogram.types.Message` | ``bool``: On success, if the edited message was sent by the bot, the edited
            message is returned, otherwise True is returned (message sent via the bot, as inline query result).
            For ephemeral messages, the edited :obj:`~pyrogram.types.EphemeralMessage` is returned.

        Raises:
            RPCError: In case of a Telegram RPC error.
        """
        return await self.edit_message_text(
            caption,
            parse_mode,
            reply_markup=reply_markup,
                business_connection_id=getattr(
                    self.message,
                    "business_connection_id",
                    None
                ) if business_connection_id is None else business_connection_id
        )

    async def edit_message_media(
        self,
        media: "types.InputMedia",
        reply_markup: "types.InlineKeyboardMarkup" = None,
        business_connection_id: Optional[str] = None
    ) -> Union["types.Message", bool]:
        """Edit animation, audio, document, photo or video messages attached to callback queries.

        Bound method *edit_message_media* of :obj:`~pyrogram.types.CallbackQuery`.

        Parameters:
            media (:obj:`~pyrogram.types.InputMedia`):
                One of the InputMedia objects describing an animation, audio, document, photo or video.

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`, *optional*):
                An InlineKeyboardMarkup object.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection.
                for business bots only.

        Returns:
            :obj:`~pyrogram.types.Message` | ``bool``: On success, if the edited message was sent by the bot, the edited
            message is returned, otherwise True is returned (message sent via the bot, as inline query result).
            For ephemeral messages, the edited :obj:`~pyrogram.types.EphemeralMessage` is returned.

        Raises:
            RPCError: In case of a Telegram RPC error.
        """
        if self.ephemeral_message is not None:
            return await self.ephemeral_message.edit(media=media, reply_markup=reply_markup)

        if self.inline_message_id is None:
            return await self._client.edit_message_media(
                chat_id=self.message.chat.id,
                message_id=self.message.id,
                media=media,
                reply_markup=reply_markup,
                business_connection_id=getattr(
                    self.message,
                    "business_connection_id",
                    None
                ) if business_connection_id is None else business_connection_id
            )
        else:
            return await self._client.edit_inline_media(
                inline_message_id=self.inline_message_id,
                media=media,
                reply_markup=reply_markup
            )

    async def edit_message_reply_markup(
        self,
        reply_markup: "types.InlineKeyboardMarkup" = None,
        business_connection_id: Optional[str] = None
    ) -> Union["types.Message", bool]:
        """Edit only the reply markup of messages attached to callback queries.

        Bound method *edit_message_reply_markup* of :obj:`~pyrogram.types.CallbackQuery`.

        Parameters:
            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`):
                An InlineKeyboardMarkup object.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection.
                for business bots only.

        Returns:
            :obj:`~pyrogram.types.Message` | ``bool``: On success, if the edited message was sent by the bot, the edited
            message is returned, otherwise True is returned (message sent via the bot, as inline query result).
            For ephemeral messages, the edited :obj:`~pyrogram.types.EphemeralMessage` is returned.

        Raises:
            RPCError: In case of a Telegram RPC error.
        """
        if self.ephemeral_message is not None:
            return await self.ephemeral_message.edit(reply_markup=reply_markup)

        if self.inline_message_id is None:
            return await self._client.edit_message_reply_markup(
                chat_id=self.message.chat.id,
                message_id=self.message.id,
                reply_markup=reply_markup,
                business_connection_id=getattr(
                    self.message,
                    "business_connection_id",
                    None
                ) if business_connection_id is None else business_connection_id
            )
        else:
            return await self._client.edit_inline_reply_markup(
                inline_message_id=self.inline_message_id,
                reply_markup=reply_markup
            )

    async def reply_with_ephemeral_message(
        self,
        text: str = None,
        media: "types.InputMedia" = None,
        rich_message: "types.InputRichMessage" = None,
        parse_mode: Optional["enums.ParseMode"] = None,
        entities: List["types.MessageEntity"] = None,
        reply_markup: "types.InlineKeyboardMarkup" = None,
        replace_message: bool = None,
        protect_content: bool = None
    ) -> Optional["types.EphemeralMessage"]:
        """Answer the callback query with an ephemeral message that only the user who pressed the button can see.

        Bound method *reply_with_ephemeral_message* of :obj:`~pyrogram.types.CallbackQuery`.

        Use as a shortcut for:

        .. code-block:: python

            await client.send_ephemeral_message(
                chat_id=callback_query.message.chat.id,
                receiver_user_id=callback_query.from_user.id,
                text="Only you can see this",
                callback_query_id=callback_query.id
            )

        Example:
            .. code-block:: python

                await callback_query.reply_with_ephemeral_message("Only you can see this")

        Parameters:
            text (``str``, *optional*):
                Text of the message.

            media (:obj:`~pyrogram.types.InputMedia`, *optional*):
                Media of the message, with its caption.

            rich_message (:obj:`~pyrogram.types.InputRichMessage`, *optional*):
                Rich message to send.

            parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

            entities (List of :obj:`~pyrogram.types.MessageEntity`):
                List of special entities that appear in the text, which can be specified instead of *parse_mode*.

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`, *optional*):
                An InlineKeyboardMarkup object.

            replace_message (``bool``, *optional*):
                Pass True to show the ephemeral message instead of the message with the pressed button.

            protect_content (``bool``, *optional*):
                Protects the contents of the sent message from forwarding and saving.

        Returns:
            :obj:`~pyrogram.types.EphemeralMessage`: On success, the sent message is returned.

        Raises:
            ValueError: In case the callback query comes from an inline message.
        """
        message = self.ephemeral_message or self.message

        if message is None:
            raise ValueError("Callback queries of inline messages can't be answered with ephemeral messages")

        return await self._client.send_ephemeral_message(
            chat_id=message.chat.id,
            receiver_user_id=self.from_user.id,
            text=text,
            media=media,
            rich_message=rich_message,
            parse_mode=parse_mode,
            entities=entities,
            reply_markup=reply_markup,
            message_thread_id=message.message_thread_id,
            callback_query_id=self.id,
            replace_callback_query_message=replace_message,
            protect_content=protect_content
        )
