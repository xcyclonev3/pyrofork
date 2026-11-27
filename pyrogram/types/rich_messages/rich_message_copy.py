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

from typing import Dict, List, Optional, Set, Union

import pyrogram
from pyrogram import raw
from pyrogram.parser.utils import get_reachable_users
from pyrogram.raw.core import TLObject
from .input_rich_message import get_input_user

# Rich texts Telegram finds by itself in what is sent (mentions, hashtags, links, ...): only their text is sent again
AUTOMATIC_TEXTS = (
    raw.types.TextMention, raw.types.TextHashtag, raw.types.TextCashtag, raw.types.TextBotCommand,
    raw.types.TextAutoUrl, raw.types.TextAutoEmail, raw.types.TextAutoPhone, raw.types.TextBankCard,
    raw.types.TextTonAddress
)

# Formatting around one text
FORMATTED_TEXTS = (
    raw.types.TextBold, raw.types.TextItalic, raw.types.TextUnderline, raw.types.TextStrike, raw.types.TextFixed,
    raw.types.TextSubscript, raw.types.TextSuperscript, raw.types.TextMarked, raw.types.TextSpoiler
)

# Blocks of web pages, which rich messages can't have
WEB_PAGE_BLOCKS = (
    raw.types.PageBlockUnsupported, raw.types.PageBlockEmbed, raw.types.PageBlockEmbedPost,
    raw.types.PageBlockChannel, raw.types.PageBlockRelatedArticles
)

# Buttons that act on behalf of the bot that sends them: they stay in copies only of a bot's own messages
BOT_BUTTONS = (
    raw.types.InlineButtonTypeCallback, raw.types.InlineButtonTypeGame, raw.types.InlineButtonTypeBuy,
    raw.types.InlineButtonTypeSwitchInline, raw.types.InlineButtonTypeWebView
)


class RichMessageCopy:
    """A rich message received from Telegram, written again to be sent as a new message with the same blocks,
    media, mentions and buttons, as TDLib copies it. Not a public type: :meth:`~pyrogram.types.Message.copy` uses it.

    Blocks of web pages, which rich messages can't have, become dividers. Mentions, hashtags, links and other texts
    Telegram finds by itself are sent as plain text, which it finds again. A mentioned user who can't be reached is
    left as text. As TDLib copies them, links, copy buttons and user profiles stay, login buttons become links and the
    other buttons, which act on behalf of the bot that sent them (callbacks, web apps, inline queries, games,
    payments), are disabled: a bot copying its own message keeps them all.

    Parameters:
        rich_message (:obj:`~pyrogram.raw.types.RichMessage`):
            The full rich message, as Telegram sent it.

        keeps_bot_buttons (``bool``):
            True, if a bot copies its own message, whose buttons it made.
    """

    def __init__(self, rich_message: "raw.types.RichMessage", keeps_bot_buttons: bool):
        self.rich_message = rich_message
        self.keeps_bot_buttons = keeps_bot_buttons

    async def write(
        self,
        client: "pyrogram.Client",
        chat_id: Union[int, str] = None,
        business_connection_id: str = None
    ) -> "raw.types.InputRichMessage":
        # The users the session doesn't know are asked for all at once, as for the mentions of other messages
        reachable = await get_reachable_users(client, mentioned_user_ids(self.rich_message.blocks))
        writer = RichMessageCopyWriter(client, self.rich_message, self.keeps_bot_buttons, reachable)
        blocks = [await writer.block(block) for block in self.rich_message.blocks]

        return raw.types.InputRichMessage(
            blocks=blocks,
            rtl=self.rich_message.rtl or None,
            photos=writer.photos or None,
            documents=writer.documents or None,
            users=list(writer.users.values()) or None
        )


def mentioned_user_ids(value) -> Set[int]:
    """The users mentioned in blocks or rich texts, or whose profile their buttons open."""
    found = set()
    stack = [value]

    while stack:
        item = stack.pop()

        if isinstance(item, list):
            stack.extend(item)
        elif isinstance(item, TLObject):
            if isinstance(item, (raw.types.TextMentionName, raw.types.InlineButtonTypeUserProfile)):
                found.add(item.user_id)

            stack.extend(
                getattr(item, slot) for slot in item.__slots__
                if isinstance(getattr(item, slot, None), (TLObject, list))
            )

    return found


class RichMessageCopyWriter:
    """Writes the blocks of a received rich message as blocks to send, collecting the photos, documents and users they
    refer to. Not a public type: :class:`RichMessageCopy` uses it."""

    def __init__(
        self,
        client: "pyrogram.Client",
        rich_message: "raw.types.RichMessage",
        keeps_bot_buttons: bool,
        reachable: Set[int] = frozenset()
    ):
        self.client = client
        self.keeps_bot_buttons = keeps_bot_buttons
        self.reachable = reachable
        self.all_photos = {p.id: p for p in rich_message.photos if isinstance(p, raw.types.Photo)}
        self.all_documents = {d.id: d for d in rich_message.documents if isinstance(d, raw.types.Document)}
        self.photos: List["raw.types.InputPhoto"] = []
        self.documents: List["raw.types.InputDocument"] = []
        # The mentioned users sent along, by id
        self.users: Dict[int, "raw.base.InputUser"] = {}
        self.user_ids: Dict[int, Optional["raw.base.InputUser"]] = {}

    def add_photo(self, photo_id: int) -> bool:
        photo = self.all_photos.get(photo_id)

        if photo is None:
            return False

        if all(p.id != photo_id for p in self.photos):
            self.photos.append(raw.types.InputPhoto(
                id=photo.id, access_hash=photo.access_hash, file_reference=photo.file_reference
            ))

        return True

    def add_document(self, document_id: int) -> bool:
        document = self.all_documents.get(document_id)

        if document is None:
            return False

        if all(d.id != document_id for d in self.documents):
            self.documents.append(raw.types.InputDocument(
                id=document.id, access_hash=document.access_hash, file_reference=document.file_reference
            ))

        return True

    async def input_user(self, user_id: int) -> Optional["raw.base.InputUser"]:
        """The user, or None if this account can't reach it. Reachable users are known by the session already."""
        if user_id not in self.user_ids:
            self.user_ids[user_id] = None

            if user_id in self.reachable:
                try:
                    self.user_ids[user_id] = get_input_user(await self.client.resolve_peer(user_id))
                except (KeyError, ValueError):
                    pass

        return self.user_ids[user_id]

    async def text(self, text: "raw.base.RichText") -> "raw.base.RichText":
        if isinstance(text, AUTOMATIC_TEXTS):
            return await self.text(text.text)

        if isinstance(text, raw.types.TextConcat):
            return raw.types.TextConcat(texts=[await self.text(t) for t in text.texts])

        if isinstance(text, raw.types.TextUrl):
            return raw.types.TextUrl(text=await self.text(text.text), url=text.url, webpage_id=0)

        if isinstance(text, raw.types.TextImage):
            return text if self.add_document(text.document_id) else raw.types.TextEmpty()

        if isinstance(text, raw.types.TextMentionName):
            inner = await self.text(text.text)
            user = await self.input_user(text.user_id)

            if user is None:
                return inner

            self.users[text.user_id] = user

            return raw.types.TextMentionName(text=inner, user_id=text.user_id)

        if isinstance(text, raw.types.TextButton):
            return raw.types.TextButton(
                text=await self.text(text.text), type=await self.button_type(text.type), style=text.style
            )

        if isinstance(text, raw.types.TextDiff):
            return raw.types.TextDiff(text=await self.text(text.text), old_text=await self.text(text.old_text))

        if isinstance(text, raw.types.TextDate):
            return raw.types.TextDate(
                relative=text.relative, short_time=text.short_time, long_time=text.long_time,
                short_date=text.short_date, long_date=text.long_date, day_of_week=text.day_of_week,
                text=await self.text(text.text), date=text.date
            )

        if isinstance(text, raw.types.TextAnchor):
            return raw.types.TextAnchor(text=await self.text(text.text), name=text.name)

        if isinstance(text, raw.types.TextEmail):
            return raw.types.TextEmail(text=await self.text(text.text), email=text.email)

        if isinstance(text, raw.types.TextPhone):
            return raw.types.TextPhone(text=await self.text(text.text), phone=text.phone)

        if isinstance(text, FORMATTED_TEXTS):
            return text.__class__(text=await self.text(text.text))

        # Plain texts, custom emojis, formulas and texts of later layers, which are sent as they came
        return text

    async def button_type(self, button_type: "raw.base.InlineButtonType") -> "raw.base.InlineButtonType":
        if isinstance(button_type, raw.types.InlineButtonTypeUrlAuth):
            if not self.keeps_bot_buttons:
                return raw.types.InlineButtonTypeUrl(url=button_type.url)

            # Without a bot, Telegram uses the one sending it
            return raw.types.InputInlineButtonTypeUrlAuth(url=button_type.url, fwd_text=button_type.fwd_text)

        if isinstance(button_type, raw.types.InlineButtonTypeUserProfile):
            user = await self.input_user(button_type.user_id)

            if user is None:
                return raw.types.InlineButtonTypeUrl(url=f"tg://user?id={button_type.user_id}")

            return raw.types.InputInlineButtonTypeUserProfile(user_id=user)

        if not self.keeps_bot_buttons and isinstance(button_type, BOT_BUTTONS):
            return raw.types.InlineButtonTypeDisabled()

        return button_type

    async def caption(self, caption: "raw.types.PageCaption") -> "raw.types.PageCaption":
        return raw.types.PageCaption(text=await self.text(caption.text), credit=await self.text(caption.credit))

    async def blocks(self, blocks: List["raw.base.PageBlock"]) -> List["raw.base.PageBlock"]:
        return [await self.block(block) for block in blocks]

    async def block(self, block: "raw.base.PageBlock") -> "raw.base.PageBlock":
        b = raw.types

        if isinstance(block, WEB_PAGE_BLOCKS):
            return b.PageBlockDivider()

        if isinstance(block, (b.PageBlockTitle, b.PageBlockSubtitle, b.PageBlockHeader, b.PageBlockSubheader,
                              b.PageBlockParagraph, b.PageBlockFooter, b.PageBlockKicker, b.PageBlockThinking,
                              b.PageBlockHeading1, b.PageBlockHeading2, b.PageBlockHeading3, b.PageBlockHeading4,
                              b.PageBlockHeading5, b.PageBlockHeading6)):
            return block.__class__(text=await self.text(block.text))

        if isinstance(block, b.PageBlockAuthorDate):
            return b.PageBlockAuthorDate(author=await self.text(block.author), published_date=block.published_date)

        if isinstance(block, b.PageBlockPreformatted):
            return b.PageBlockPreformatted(text=await self.text(block.text), language=block.language)

        if isinstance(block, b.PageBlockBlockquote):
            return b.PageBlockBlockquote(
                collapsed=block.collapsed, text=await self.text(block.text), caption=await self.text(block.caption)
            )

        if isinstance(block, b.PageBlockPullquote):
            return b.PageBlockPullquote(text=await self.text(block.text), caption=await self.text(block.caption))

        if isinstance(block, b.PageBlockBlockquoteBlocks):
            return b.PageBlockBlockquoteBlocks(
                collapsed=block.collapsed, blocks=await self.blocks(block.blocks), caption=await self.text(block.caption)
            )

        if isinstance(block, b.PageBlockList):
            return b.PageBlockList(items=[await self.list_item(item) for item in block.items])

        if isinstance(block, b.PageBlockOrderedList):
            return b.PageBlockOrderedList(
                reversed=block.reversed, items=[await self.list_item(item) for item in block.items],
                start=block.start, type=block.type
            )

        if isinstance(block, b.PageBlockPhoto):
            if not self.add_photo(block.photo_id):
                return b.PageBlockDivider()

            return b.PageBlockPhoto(spoiler=block.spoiler, photo_id=block.photo_id, caption=await self.caption(block.caption))

        if isinstance(block, b.PageBlockVideo):
            if not self.add_document(block.video_id):
                return b.PageBlockDivider()

            return b.PageBlockVideo(
                autoplay=block.autoplay, loop=block.loop, spoiler=block.spoiler, video_id=block.video_id,
                caption=await self.caption(block.caption)
            )

        if isinstance(block, b.PageBlockAudio):
            if not self.add_document(block.audio_id):
                return b.PageBlockDivider()

            return b.PageBlockAudio(audio_id=block.audio_id, caption=await self.caption(block.caption))

        if isinstance(block, b.PageBlockDocument):
            if not self.add_document(block.document_id):
                return b.PageBlockDivider()

            return b.PageBlockDocument(document_id=block.document_id, caption=await self.caption(block.caption))

        if isinstance(block, b.PageBlockCover):
            return b.PageBlockCover(cover=await self.block(block.cover))

        if isinstance(block, (b.PageBlockCollage, b.PageBlockSlideshow)):
            return block.__class__(items=await self.blocks(block.items), caption=await self.caption(block.caption))

        if isinstance(block, b.PageBlockTable):
            # Not a comprehension in a comprehension: an await there is a SyntaxError before Python 3.11
            rows = []

            for row in block.rows:
                rows.append(b.PageTableRow(cells=[await self.table_cell(cell) for cell in row.cells]))

            return b.PageBlockTable(
                bordered=block.bordered, striped=block.striped, compact=block.compact,
                title=await self.text(block.title),
                rows=rows
            )

        if isinstance(block, b.PageBlockDetails):
            return b.PageBlockDetails(
                open=block.open, blocks=await self.blocks(block.blocks), title=await self.text(block.title)
            )

        if isinstance(block, b.PageBlockMap):
            geo = block.geo

            if isinstance(geo, b.GeoPoint):
                geo = b.InputGeoPoint(lat=geo.lat, long=geo.long, accuracy_radius=geo.accuracy_radius)
            else:
                geo = b.InputGeoPointEmpty()

            return b.InputPageBlockMap(geo=geo, zoom=block.zoom, w=block.w, h=block.h,
                                       caption=await self.caption(block.caption))

        if isinstance(block, b.PageBlockButtonRow):
            return b.PageBlockButtonRow(
                align_left=block.align_left, align_center=block.align_center, align_right=block.align_right,
                buttons=[
                    b.PageButton(text=await self.text(button.text), type=await self.button_type(button.type),
                                 style=button.style)
                    for button in block.buttons
                ]
            )

        # Dividers, anchors, formulas and blocks of later layers, which are sent as they came
        return block

    async def list_item(self, item):
        b = raw.types

        if isinstance(item, b.PageListItemText):
            return b.PageListItemText(checkbox=item.checkbox, checked=item.checked, text=await self.text(item.text))

        if isinstance(item, b.PageListItemBlocks):
            return b.PageListItemBlocks(checkbox=item.checkbox, checked=item.checked, blocks=await self.blocks(item.blocks))

        if isinstance(item, b.PageListOrderedItemText):
            return b.PageListOrderedItemText(
                checkbox=item.checkbox, checked=item.checked, num=item.num, text=await self.text(item.text),
                value=item.value, type=item.type
            )

        if isinstance(item, b.PageListOrderedItemBlocks):
            return b.PageListOrderedItemBlocks(
                checkbox=item.checkbox, checked=item.checked, num=item.num, blocks=await self.blocks(item.blocks),
                value=item.value, type=item.type
            )

        return item

    async def table_cell(self, cell: "raw.types.PageTableCell") -> "raw.types.PageTableCell":
        return raw.types.PageTableCell(
            header=cell.header, align_center=cell.align_center, align_right=cell.align_right,
            valign_middle=cell.valign_middle, valign_bottom=cell.valign_bottom,
            text=await self.text(cell.text) if cell.text is not None else None,
            colspan=cell.colspan, rowspan=cell.rowspan
        )
