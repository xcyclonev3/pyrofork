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

"""Rich messages (Layer 226-230): received blocks and texts, sending, editing, drafts, translation and AI."""

import asyncio
import os
from datetime import datetime

import pytest

import pyrogram
from pyrogram import enums, raw, types
from tests.test_layer_roundtrip import PEERS, USER, call, empty_updates, offline_client, roundtrip

HA = enums.PageBlockHorizontalAlignment
VA = enums.PageBlockVerticalAlignment

PHOTO_ID, VIDEO_ID, ANIMATION_ID, AUDIO_ID, VOICE_ID, DOCUMENT_ID, ICON_ID = 101, 102, 103, 104, 105, 106, 107


def plain(text):
    return raw.types.TextPlain(text=text)


def raw_photo(photo_id):
    return raw.types.Photo(
        id=photo_id, access_hash=1, file_reference=b"r", date=1, dc_id=2,
        sizes=[raw.types.PhotoSize(type="m", w=320, h=240, size=1000)]
    )


def raw_document(document_id, attributes, mime_type="application/octet-stream"):
    return raw.types.Document(
        id=document_id, access_hash=2, file_reference=b"r", date=1, mime_type=mime_type, size=10, dc_id=2,
        attributes=attributes
    )


RAW_DOCUMENTS = [
    raw_document(VIDEO_ID, [raw.types.DocumentAttributeVideo(duration=3, w=640, h=360)], "video/mp4"),
    raw_document(ANIMATION_ID, [raw.types.DocumentAttributeVideo(duration=1, w=320, h=180),
                                raw.types.DocumentAttributeAnimated()], "video/mp4"),
    raw_document(AUDIO_ID, [raw.types.DocumentAttributeAudio(duration=60, title="Song", performer="Band"),
                            raw.types.DocumentAttributeFilename(file_name="song.mp3")], "audio/mpeg"),
    raw_document(VOICE_ID, [raw.types.DocumentAttributeAudio(voice=True, duration=5)], "audio/ogg"),
    raw_document(DOCUMENT_ID, [raw.types.DocumentAttributeFilename(file_name="report.pdf")], "application/pdf"),
    raw_document(ICON_ID, [raw.types.DocumentAttributeFilename(file_name="icon.png")], "image/png"),
]


def empty_caption():
    return raw.types.PageCaption(text=raw.types.TextEmpty(), credit=raw.types.TextEmpty())


def caption(text, credit=None):
    return raw.types.PageCaption(text=plain(text), credit=plain(credit) if credit else raw.types.TextEmpty())


def offline_parser_client():
    client = pyrogram.Client("rich", api_id=1, api_hash="x", in_memory=True)
    client.me = None
    return client


def parse_rich_message(rich_message):
    return types.RichMessage._parse(offline_parser_client(), roundtrip(rich_message))


RICH_PARAGRAPH = raw.types.TextConcat(texts=[
    plain("Hi "),
    raw.types.TextBold(text=raw.types.TextItalic(text=plain("you"))),
    raw.types.TextUnderline(text=plain("u")),
    raw.types.TextStrike(text=plain("s")),
    raw.types.TextFixed(text=plain("f")),
    raw.types.TextSubscript(text=plain("2")),
    raw.types.TextSuperscript(text=plain("3")),
    raw.types.TextMarked(text=plain("m")),
    raw.types.TextSpoiler(text=plain("hidden")),
    raw.types.TextMention(text=plain("@durov")),
    raw.types.TextHashtag(text=plain("#news")),
    raw.types.TextCashtag(text=plain("$USD")),
    raw.types.TextBotCommand(text=plain("/start")),
    raw.types.TextAutoUrl(text=plain("t.me/pyrogram")),
    raw.types.TextAutoEmail(text=plain("a@b.c")),
    raw.types.TextAutoPhone(text=plain("+123456")),
    raw.types.TextBankCard(text=plain("4242424242424242")),
    raw.types.TextTonAddress(text=plain("EQabc")),
    raw.types.TextMentionName(text=plain("Pavel"), user_id=7),
    raw.types.TextDate(text=plain("tomorrow"), date=1647531900, long_date=True, day_of_week=True),
    raw.types.TextDiff(text=plain("new"), old_text=plain("old")),
    raw.types.TextMath(source="x^2"),
    raw.types.TextCustomEmoji(document_id=5, alt="\U0001f600"),
    raw.types.TextUrl(text=plain("site"), url="https://telegram.org", webpage_id=9),
    raw.types.TextEmail(text=plain("mail"), email="me@example.org"),
    raw.types.TextPhone(text=plain("call"), phone="+100"),
    raw.types.TextUrl(text=plain("section"), url="#sec", webpage_id=0),
    raw.types.TextUrl(text=plain("see note"), url="#note", webpage_id=0),
    raw.types.TextUrl(text=plain("top"), url="#", webpage_id=0),
    raw.types.TextAnchor(text=plain("the note"), name="note"),
    raw.types.TextAnchor(text=raw.types.TextEmpty(), name="here"),
    raw.types.TextImage(document_id=ICON_ID, w=16, h=16),
    raw.types.TextButton(text=plain("Open"), type=raw.types.InlineButtonTypeUrl(url="https://example.org"),
                         style=raw.types.RichButtonStyle(link=True)),
])


def test_received_rich_message_with_many_blocks_and_texts():
    rich = parse_rich_message(raw.types.RichMessage(
        rtl=True,
        part=True,
        blocks=[
            raw.types.PageBlockHeading1(text=plain("Title")),
            raw.types.PageBlockHeading6(text=raw.types.TextBold(text=plain("Small"))),
            raw.types.PageBlockParagraph(text=RICH_PARAGRAPH),
            raw.types.PageBlockAnchor(name="sec"),
            raw.types.PageBlockMath(source="e=mc^2"),
            raw.types.PageBlockThinking(text=plain("Thinking...")),
            raw.types.PageBlockPreformatted(text=plain("print(1)"), language="python"),
            raw.types.PageBlockFooter(text=plain("bye")),
            raw.types.PageBlockDivider(),
            raw.types.PageBlockList(items=[
                raw.types.PageListItemText(checkbox=True, checked=True, text=plain("done")),
                raw.types.PageListItemBlocks(checked=True, blocks=[]),
            ]),
            raw.types.PageBlockOrderedList(start=3, type="a", items=[
                raw.types.PageListOrderedItemText(text=plain("c")),
                raw.types.PageListOrderedItemBlocks(num="7", blocks=[raw.types.PageBlockParagraph(text=plain("x"))]),
                raw.types.PageListOrderedItemText(text=plain("roman"), value=14, type="I"),
                raw.types.PageListOrderedItemText(text=plain("next")),
            ]),
            raw.types.PageBlockOrderedList(reversed=True, items=[
                raw.types.PageListOrderedItemText(text=plain("one"), value=2),
                raw.types.PageListOrderedItemText(text=plain("zero")),
            ]),
            raw.types.PageBlockBlockquote(text=plain("quote"), caption=raw.types.TextEmpty()),
            raw.types.PageBlockBlockquote(collapsed=True, text=plain("long quote"), caption=plain("Author")),
            raw.types.PageBlockBlockquoteBlocks(blocks=[raw.types.PageBlockParagraph(text=plain("q"))],
                                                caption=plain("Credit")),
            raw.types.PageBlockPullquote(text=plain("pull"), caption=raw.types.TextEmpty()),
            raw.types.PageBlockPhoto(spoiler=True, photo_id=PHOTO_ID, caption=caption("A photo", "me")),
            raw.types.PageBlockVideo(autoplay=True, loop=True, video_id=VIDEO_ID, caption=empty_caption()),
            raw.types.PageBlockVideo(autoplay=True, loop=True, spoiler=True, video_id=ANIMATION_ID,
                                     caption=empty_caption()),
            raw.types.PageBlockAudio(audio_id=AUDIO_ID, caption=caption("A song")),
            raw.types.PageBlockAudio(audio_id=VOICE_ID, caption=empty_caption()),
            raw.types.PageBlockDocument(document_id=DOCUMENT_ID, caption=caption("A file")),
            raw.types.PageBlockDocument(document_id=999, caption=empty_caption()),
            raw.types.PageBlockCollage(items=[raw.types.PageBlockPhoto(photo_id=PHOTO_ID, caption=empty_caption())],
                                       caption=empty_caption()),
            raw.types.PageBlockTable(bordered=True, compact=True, title=plain("Table"), rows=[
                raw.types.PageTableRow(cells=[
                    raw.types.PageTableCell(header=True, align_center=True, valign_bottom=True, text=plain("h"),
                                            colspan=2),
                    raw.types.PageTableCell(),
                ]),
            ]),
            raw.types.PageBlockDetails(open=True, blocks=[raw.types.PageBlockParagraph(text=plain("in"))],
                                       title=plain("More")),
            raw.types.PageBlockMap(geo=raw.types.GeoPoint(long=1.5, lat=2.5, access_hash=0), zoom=10, w=300, h=200,
                                   caption=empty_caption()),
            raw.types.PageBlockButtonRow(align_center=True, buttons=[
                raw.types.PageButton(text=plain("Data"), type=raw.types.InlineButtonTypeCallback(data=b"cb"),
                                     style=raw.types.RichButtonStyle(bg_primary=True)),
                raw.types.PageButton(text=raw.types.TextConcat(texts=[
                    raw.types.TextCustomEmoji(document_id=8, alt="*"), plain("Copy")
                ]), type=raw.types.InlineButtonTypeCopy(copy_text="secret")),
                raw.types.PageButton(text=plain("Me"), type=raw.types.InlineButtonTypeUserProfile(user_id=7)),
            ]),
            raw.types.PageBlockUnsupported(),
            raw.types.InputPageBlockMap(geo=raw.types.InputGeoPoint(lat=1, long=2), zoom=1, w=1, h=1,
                                        caption=empty_caption()),
        ],
        photos=[raw_photo(PHOTO_ID)],
        documents=RAW_DOCUMENTS,
    ))

    assert isinstance(rich, types.RichMessage) and rich.is_rtl and not rich.is_full
    (
        heading1, heading6, paragraph, anchor, math, thinking, pre, footer, divider, bullets, ordered, reversed_list,
        quote, expandable, quote_blocks, pull, photo, video, animation, audio, voice, document, missing_document,
        collage, table, details, map_block, button_row, unsupported, input_map
    ) = rich.blocks

    assert isinstance(heading1, types.PageBlockSectionHeading) and heading1.size == 1
    assert heading1.text.text == "Title"
    assert heading6.size == 6 and isinstance(heading6.text, types.RichTextBold)
    assert isinstance(anchor, types.PageBlockAnchor) and anchor.name == "sec"
    assert isinstance(math, types.PageBlockMathematicalExpression) and math.expression == "e=mc^2"
    assert isinstance(thinking, types.PageBlockThinking) and thinking.text.text == "Thinking..."
    assert isinstance(pre, types.PageBlockPreformatted) and pre.language == "python"
    assert isinstance(footer, types.PageBlockFooter) and footer.footer.text == "bye"
    assert isinstance(divider, types.PageBlockDivider)

    texts = paragraph.text.texts
    assert isinstance(paragraph.text, types.RichTexts) and len(texts) == len(RICH_PARAGRAPH.texts)
    (
        hi, bold, underline, strike, fixed, sub, sup, marked, spoiler, mention, hashtag, cashtag, command, auto_url,
        auto_email, auto_phone, card, ton, mention_name, date, diff, formula, emoji, url, email, phone, anchor_link,
        reference_link, top_link, reference, inline_anchor, icon, button
    ) = texts
    assert isinstance(hi, types.RichTextPlain) and hi.text == "Hi "
    assert isinstance(bold, types.RichTextBold) and isinstance(bold.text, types.RichTextItalic)
    assert bold.text.text.text == "you"
    for text, cls in [(underline, types.RichTextUnderline), (strike, types.RichTextStrikethrough),
                      (fixed, types.RichTextFixed), (sub, types.RichTextSubscript), (sup, types.RichTextSuperscript),
                      (marked, types.RichTextMarked), (spoiler, types.RichTextSpoiler)]:
        assert type(text) is cls and isinstance(text.text, types.RichTextPlain)
    assert isinstance(mention, types.RichTextMention) and mention.username == "durov"
    assert isinstance(hashtag, types.RichTextHashtag) and hashtag.hashtag == "news"
    assert isinstance(cashtag, types.RichTextCashtag) and cashtag.cashtag == "USD"
    assert isinstance(command, types.RichTextBotCommand) and command.bot_command == "start"
    assert isinstance(auto_url, types.RichTextUrl) and auto_url.url == "t.me/pyrogram" and not auto_url.is_cached
    assert isinstance(auto_email, types.RichTextEmailAddress) and auto_email.email_address == "a@b.c"
    assert isinstance(auto_phone, types.RichTextPhoneNumber) and auto_phone.phone_number == "+123456"
    assert isinstance(card, types.RichTextBankCardNumber) and card.bank_card_number == "4242424242424242"
    assert isinstance(ton, types.RichTextTonAddress) and ton.address == "EQabc"
    assert isinstance(mention_name, types.RichTextMentionName) and mention_name.user_id == 7
    assert isinstance(date, types.RichTextDateTime) and date.date.timestamp() == 1647531900
    assert date.long_date and date.day_of_week and not date.relative and date.text.text == "tomorrow"
    assert isinstance(diff, types.RichTextDiff) and (diff.text.text, diff.old_text.text) == ("new", "old")
    assert isinstance(formula, types.RichTextMathematicalExpression) and formula.expression == "x^2"
    assert isinstance(emoji, types.RichTextCustomEmoji)
    assert (emoji.custom_emoji_id, emoji.alternative_text) == (5, "\U0001f600")
    assert isinstance(url, types.RichTextUrl) and url.url == "https://telegram.org" and url.is_cached
    assert isinstance(email, types.RichTextEmailAddress) and email.email_address == "me@example.org"
    assert isinstance(phone, types.RichTextPhoneNumber) and phone.phone_number == "+100"
    assert isinstance(anchor_link, types.RichTextAnchorLink) and anchor_link.anchor_name == "sec"
    assert anchor_link.url == "#sec"
    assert isinstance(reference_link, types.RichTextReferenceLink) and reference_link.reference_name == "note"
    assert isinstance(top_link, types.RichTextAnchorLink) and top_link.anchor_name == ""
    assert isinstance(reference, types.RichTextReference) and reference.name == "note"
    assert reference.text.text == "the note"
    assert isinstance(inline_anchor, types.RichTextAnchor) and inline_anchor.name == "here"
    assert isinstance(icon, types.RichTextIcon) and (icon.width, icon.height) == (16, 16)
    assert isinstance(icon.document, types.Document) and icon.document.file_name == "icon.png"
    assert isinstance(button, types.RichTextButton) and isinstance(button.button, types.InlineButton)
    assert button.button.url == "https://example.org" and button.button.style == enums.ButtonStyle.LINK
    assert button.button.text.text == "Open"

    assert isinstance(bullets, types.PageBlockList)
    done, empty_item = bullets.items
    assert done.label == "•" and done.has_checkbox and done.is_checked and done.value == 0 and done.type == ""
    assert done.blocks[0].text.text == "done"
    # "checked" without "checkbox" isn't a checked item, and an empty item gets an empty paragraph
    assert not empty_item.has_checkbox and not empty_item.is_checked
    assert isinstance(empty_item.blocks[0], types.PageBlockParagraph) and empty_item.blocks[0].text.text == ""

    assert [(i.label, i.value, i.type) for i in ordered.items] == [
        ("c.", 3, "a"), ("7.", 4, "a"), ("XIV.", 14, "I"), ("o.", 15, "a")
    ]
    assert ordered.items[1].blocks[0].text.text == "x"
    assert [(i.label, i.value, i.type) for i in reversed_list.items] == [("2.", 2, "1"), ("1.", 1, "1")]

    assert isinstance(quote, types.PageBlockBlockQuote) and quote.credit is None
    assert quote.blocks[0].text.text == "quote"
    assert isinstance(expandable, types.PageBlockExpandableBlockQuote) and expandable.credit.text == "Author"
    assert isinstance(quote_blocks, types.PageBlockBlockQuote) and quote_blocks.credit.text == "Credit"
    assert quote_blocks.blocks[0].text.text == "q"
    assert isinstance(pull, types.PageBlockPullQuote) and pull.credit is None

    assert isinstance(photo, types.PageBlockPhoto) and photo.has_spoiler and photo.url is None
    assert isinstance(photo.photo, types.Photo) and photo.photo.width == 320
    assert photo.caption.text.text == "A photo" and photo.caption.credit.text == "me"
    assert isinstance(video, types.PageBlockVideo) and video.need_autoplay and video.is_looped
    assert isinstance(video.video, types.Video) and video.video.duration == 3 and video.caption is None
    assert isinstance(animation, types.PageBlockAnimation) and animation.need_autoplay and animation.has_spoiler
    assert isinstance(animation.animation, types.Animation)
    assert isinstance(audio, types.PageBlockAudio) and audio.audio.title == "Song" and audio.audio.performer == "Band"
    assert audio.caption.text.text == "A song" and audio.caption.credit is None
    assert isinstance(voice, types.PageBlockVoiceNote) and isinstance(voice.voice_note, types.Voice)
    assert voice.voice_note.duration == 5
    assert isinstance(document, types.PageBlockDocument) and document.document.file_name == "report.pdf"
    assert isinstance(missing_document, types.PageBlockUnsupported)
    assert isinstance(collage, types.PageBlockCollage) and isinstance(collage.blocks[0].photo, types.Photo)

    assert isinstance(table, types.PageBlockTable) and table.is_bordered and table.is_compact and not table.is_striped
    assert table.caption.text == "Table"
    header, hidden = table.cells[0]
    assert header.is_header and header.text.text == "h" and (header.colspan, header.rowspan) == (2, 1)
    assert (header.align, header.valign) == (HA.CENTER, VA.BOTTOM)
    assert hidden.text is None and (hidden.align, hidden.valign) == (HA.LEFT, VA.TOP)

    assert isinstance(details, types.PageBlockDetails) and details.is_open and details.header.text == "More"
    assert details.blocks[0].text.text == "in"

    assert isinstance(map_block, types.PageBlockMap) and map_block.caption is None
    assert (map_block.location.latitude, map_block.location.longitude) == (2.5, 1.5)
    assert (map_block.zoom, map_block.width, map_block.height) == (10, 300, 200)

    assert isinstance(button_row, types.PageBlockButtonRow) and button_row.align == HA.CENTER
    data, copy, profile = button_row.buttons
    assert data.callback_data == "cb" and data.style == enums.ButtonStyle.PRIMARY and data.text.text == "Data"
    assert copy.copy_text == "secret" and copy.style is None
    assert isinstance(copy.text, types.RichTexts) and isinstance(copy.text.texts[0], types.RichTextCustomEmoji)
    assert profile.user_id == 7

    assert isinstance(unsupported, types.PageBlockUnsupported)
    assert isinstance(input_map, types.PageBlockUnsupported)


def test_received_instant_view_blocks():
    channel = raw.types.Channel(id=123, access_hash=1, title="News", username="news", photo=raw.types.ChatPhotoEmpty(),
                                date=0, broadcast=True)
    rich = parse_rich_message(raw.types.RichMessage(
        blocks=[
            raw.types.PageBlockTitle(text=plain("T")),
            raw.types.PageBlockSubtitle(text=plain("S")),
            raw.types.PageBlockAuthorDate(author=plain("A"), published_date=1700000000),
            raw.types.PageBlockHeader(text=plain("H")),
            raw.types.PageBlockSubheader(text=plain("SH")),
            raw.types.PageBlockKicker(text=plain("K")),
            raw.types.PageBlockCover(cover=raw.types.PageBlockPhoto(photo_id=PHOTO_ID, caption=empty_caption(),
                                                                    url="https://t.me/x", webpage_id=1)),
            raw.types.PageBlockEmbed(full_width=True, url="https://e.org", poster_photo_id=PHOTO_ID, w=10, h=20,
                                     caption=caption("embed")),
            raw.types.PageBlockEmbedPost(url="https://p.org", webpage_id=0, author_photo_id=0, author="Bob", date=0,
                                         blocks=[raw.types.PageBlockParagraph(text=plain("post"))],
                                         caption=empty_caption()),
            raw.types.PageBlockSlideshow(items=[], caption=empty_caption()),
            raw.types.PageBlockChannel(channel=channel),
            raw.types.PageBlockRelatedArticles(title=plain("Related"), articles=[
                raw.types.PageRelatedArticle(url="https://r.org", webpage_id=0, title="R", photo_id=PHOTO_ID,
                                             published_date=1700000000),
            ]),
        ],
        photos=[raw_photo(PHOTO_ID)],
        documents=[],
    ))

    title, subtitle, author_date, header, subheader, kicker, cover, embed, post, slideshow, chat_link, related = rich.blocks
    assert rich.is_full and not rich.is_rtl
    assert title.title.text == "T" and subtitle.subtitle.text == "S" and author_date.author.text == "A"
    assert author_date.publish_date.timestamp() == 1700000000
    assert header.header.text == "H" and subheader.subheader.text == "SH" and kicker.kicker.text == "K"
    assert isinstance(cover.cover, types.PageBlockPhoto) and cover.cover.url == "https://t.me/x"
    assert isinstance(embed, types.PageBlockEmbedded) and embed.is_full_width and not embed.allow_scrolling
    assert isinstance(embed.poster_photo, types.Photo) and (embed.width, embed.height) == (10, 20)
    assert embed.caption.text.text == "embed"
    assert isinstance(post, types.PageBlockEmbeddedPost) and post.author == "Bob" and post.author_photo is None
    assert post.date is None and post.blocks[0].text.text == "post"
    assert isinstance(slideshow, types.PageBlockSlideshow) and slideshow.blocks == []
    assert isinstance(chat_link, types.PageBlockChatLink) and chat_link.chat.title == "News"
    assert chat_link.chat.id == pyrogram.utils.get_channel_id(123)
    [article] = related.articles
    assert related.header.text == "Related" and article.title == "R" and isinstance(article.photo, types.Photo)
    assert article.publish_date.timestamp() == 1700000000 and article.description is None


def test_received_message_rich_message_field():
    """messages carry the rich message in message.rich_message (flags2.13)."""
    message = roundtrip(raw.types.Message(
        id=1, peer_id=raw.types.PeerUser(user_id=7), date=1, message="",
        rich_message=raw.types.RichMessage(blocks=[raw.types.PageBlockParagraph(text=plain("hi"))],
                                           photos=[], documents=[])
    ))
    rich = types.RichMessage._parse(offline_parser_client(), message.rich_message)
    assert rich.blocks[0].text.text == "hi" and rich.is_full
    assert types.RichMessage._parse(None, None) is None


# Sending

RAW_USER = raw.types.User(id=7, access_hash=2, first_name="A")
PHOTO_FILE_ID = types.Photo._parse(None, raw_photo(PHOTO_ID)).file_id
AUDIO_FILE_ID = types.Audio._parse(None, roundtrip(RAW_DOCUMENTS[2]), RAW_DOCUMENTS[2].attributes[0], "song.mp3").file_id


def uploaded_media(media):
    """What messages.uploadMedia returns for an uploaded or external media."""
    if isinstance(media, (raw.types.InputMediaUploadedPhoto, raw.types.InputMediaPhotoExternal)):
        return raw.types.MessageMediaPhoto(photo=raw_photo(PHOTO_ID))

    if isinstance(media, raw.types.InputMediaDocumentExternal):
        document_id = ANIMATION_ID
    else:
        kinds = {type(attribute) for attribute in media.attributes}
        if raw.types.DocumentAttributeAnimated in kinds:
            document_id = ANIMATION_ID
        elif raw.types.DocumentAttributeVideo in kinds:
            document_id = VIDEO_ID
        elif raw.types.DocumentAttributeAudio in kinds:
            document_id = VOICE_ID if media.attributes[0].voice else AUDIO_ID
        else:
            document_id = DOCUMENT_ID

    return raw.types.MessageMediaDocument(document=next(d for d in RAW_DOCUMENTS if d.id == document_id))


def sent_message_updates(message_id=10, update_type=raw.types.UpdateNewMessage):
    return empty_updates(
        updates=[update_type(
            message=raw.types.Message(
                id=message_id, out=True, peer_id=raw.types.PeerUser(user_id=7), date=1, message="",
                rich_message=raw.types.RichMessage(blocks=[raw.types.PageBlockParagraph(text=plain("hi"))],
                                                   photos=[], documents=[])
            ),
            pts=1, pts_count=1
        )],
        users=[RAW_USER]
    )


def rich_client(respond=None):
    def default_respond(query):
        if isinstance(query, raw.functions.messages.UploadMedia):
            return uploaded_media(query.media)
        return sent_message_updates()

    client = offline_client(PEERS, respond or default_respond)

    async def save_file(path, *args, **kwargs):
        if path is None:
            return None
        return raw.types.InputFile(id=1, parts=1, name=os.path.basename(str(path)), md5_checksum="")

    client.save_file = save_file
    return client


def requests_of(client, request_type):
    return [request for request in client.sent if isinstance(request, request_type)]


def same(actual, expected):
    """Compare raw objects (or lists of them) by their TL bytes: flags read back are False/[] instead of None."""
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(same(a, e) for a, e in zip(actual, expected))

    return actual.write() == expected.write()


@pytest.fixture
def media_files(tmp_path):
    files = {}
    for name in ("photo.jpg", "clip.mp4", "voice.ogg", "report.pdf"):
        path = tmp_path / name
        path.write_bytes(b"data")
        files[name] = str(path)
    return files


def test_send_rich_message_from_blocks(media_files):
    client = rich_client()
    message = call(lambda: client.send_rich_message(7, types.InputRichMessage(types.RichMessageSourceBlocks([
        types.InputPageBlockSectionHeading("Title", size=2),
        types.InputPageBlockParagraph(types.RichTexts([
            "Hi ",
            types.RichTextBold("bold"),
            types.RichTextItalic(types.RichTextUnderline(types.RichTextStrikethrough("deep"))),
            types.RichTextMentionName("Pavel", user_id=7),
            types.RichTextUrl("site", url="https://telegram.org"),
            types.RichTextDateTime("now", date=datetime.fromtimestamp(1647531900), relative=True),
            types.RichTextMention("@durov", username="durov"),
            types.RichTextHashtag("#tag"),
            types.RichTextCustomEmoji(5, "*"),
            types.RichTextMathematicalExpression("x^2"),
            types.RichTextAnchorLink("go", anchor_name="sec name"),
            types.RichTextReference("note", "note text"),
            types.RichTextAnchor("here"),
            types.RichTextEmailAddress("mail", "a@b.c"),
            types.RichTextPhoneNumber("call", "+1"),
            types.RichTextSpoiler("s"),
            types.RichTextButton(types.InlineButton("Open", url="https://example.org",
                                                    style=enums.ButtonStyle.SUCCESS)),
            "",
        ])),
        types.InputPageBlockPreformatted("print(1)", "python"),
        types.InputPageBlockFooter("bye"),
        types.InputPageBlockThinking("..."),
        types.InputPageBlockDivider(),
        types.InputPageBlockMathematicalExpression("e=mc^2"),
        types.InputPageBlockAnchor("sec name"),
        types.InputPageBlockList([
            types.InputPageBlockListItem([types.InputPageBlockParagraph("a")], has_checkbox=True, is_checked=True),
            types.InputPageBlockListItem([types.InputPageBlockParagraph("b")], is_checked=True),
        ]),
        types.InputPageBlockList([types.InputPageBlockListItem([types.InputPageBlockParagraph("c")], value=3,
                                                               type="i")]),
        types.InputPageBlockBlockQuote([types.InputPageBlockParagraph("q")], credit="Credit"),
        types.InputPageBlockExpandableBlockQuote("long"),
        types.InputPageBlockPullQuote("pull", credit="who"),
        types.InputPageBlockPhoto(media_files["photo.jpg"], caption="A photo", has_spoiler=True),
        types.InputPageBlockVideo(types.InputMediaVideo(media_files["clip.mp4"], width=640, height=360, duration=3)),
        types.InputPageBlockAnimation("https://example.org/a.mp4"),
        types.InputPageBlockAudio(AUDIO_FILE_ID, caption=types.PageBlockCaption("A song", credit="Band")),
        types.InputPageBlockVoiceNote(media_files["voice.ogg"], duration=5),
        types.InputPageBlockDocument(types.InputMediaDocument(media_files["report.pdf"], file_name="r.pdf")),
        types.InputPageBlockCollage([types.InputPageBlockPhoto(PHOTO_FILE_ID)]),
        types.InputPageBlockSlideshow([types.InputPageBlockParagraph("slide")], caption="Slides"),
        types.InputPageBlockTable([[
            types.PageBlockTableCell("h", is_header=True, colspan=2, align=HA.RIGHT),
            types.PageBlockTableCell(valign=VA.TOP),
        ]], caption="Table", is_striped=True),
        types.InputPageBlockDetails("More", [types.InputPageBlockParagraph("in")], is_open=True),
        types.InputPageBlockMap(types.Location(longitude=1.5, latitude=2.5), zoom=10, width=300, height=200),
        types.InputPageBlockButtonRow([
            types.InlineButton("Data", callback_data="cb", style=enums.ButtonStyle.LINK),
            types.InlineButton(types.RichTexts([types.RichTextCustomEmoji(1, "*"), "Me"]), user_id=7),
            types.InlineButton("Copy", copy_text="secret"),
        ], align=HA.RIGHT),
    ])), reply_to_message_id=5, protect_content=True, clear_draft=True))

    assert isinstance(message, types.Message) and message.id == 10

    [request] = requests_of(client, raw.functions.messages.SendMessage)
    assert request.peer.write() == USER.write() and request.message == "" and not request.entities
    assert request.noforwards and request.clear_draft and request.reply_to.reply_to_msg_id == 5
    rich = request.rich_message
    assert isinstance(rich, raw.types.InputRichMessage) and rich.noautolink and not rich.rtl

    # The media are uploaded to the target chat; a file id needs no upload
    upload_requests = requests_of(client, raw.functions.messages.UploadMedia)
    assert all(r.peer.write() == USER.write() for r in upload_requests)
    uploads = [r.media for r in upload_requests]
    assert [type(m) for m in uploads] == [
        raw.types.InputMediaUploadedPhoto, raw.types.InputMediaUploadedDocument, raw.types.InputMediaDocumentExternal,
        raw.types.InputMediaUploadedDocument, raw.types.InputMediaUploadedDocument,
    ]
    _, video_upload, animation_upload, voice_upload, document_upload = uploads
    video_attribute, video_name = video_upload.attributes
    assert (video_attribute.w, video_attribute.h, video_attribute.duration) == (640, 360, 3)
    assert video_name.file_name == "clip.mp4" and video_upload.mime_type == "video/mp4"
    assert animation_upload.url == "https://example.org/a.mp4"
    assert same(voice_upload.attributes, [raw.types.DocumentAttributeAudio(voice=True, duration=5)])
    assert voice_upload.mime_type == "audio/ogg"
    assert document_upload.attributes[0].file_name == "r.pdf" and document_upload.mime_type == "application/pdf"

    assert [p.id for p in rich.photos] == [PHOTO_ID, PHOTO_ID]
    assert [d.id for d in rich.documents] == [VIDEO_ID, ANIMATION_ID, AUDIO_ID, VOICE_ID, DOCUMENT_ID]
    assert same(rich.users, [raw.types.InputUser(user_id=7, access_hash=2)])  # mentioned once, button user too

    (
        heading, paragraph, pre, footer, thinking, divider, math, anchor, bullets, ordered, quote, expandable, pull,
        photo, video, animation, audio, voice, document, collage, slideshow, table, details, map_block, buttons
    ) = rich.blocks
    assert same(heading, raw.types.PageBlockHeading2(text=plain("Title")))
    assert same(paragraph.text.texts, [
        plain("Hi "),
        raw.types.TextBold(text=plain("bold")),
        raw.types.TextItalic(text=raw.types.TextUnderline(text=raw.types.TextStrike(text=plain("deep")))),
        raw.types.TextMentionName(text=plain("Pavel"), user_id=7),
        raw.types.TextUrl(text=plain("site"), url="https://telegram.org", webpage_id=0),
        raw.types.TextDate(text=plain("now"), date=1647531900, relative=True),
        # Mentions and hashtags are detected by Telegram: only their text is sent
        plain("@durov"),
        plain("#tag"),
        raw.types.TextCustomEmoji(document_id=5, alt="*"),
        raw.types.TextMath(source="x^2"),
        raw.types.TextUrl(text=plain("go"), url="#sec%20name", webpage_id=0),
        raw.types.TextAnchor(text=plain("note text"), name="note"),
        raw.types.TextAnchor(text=raw.types.TextEmpty(), name="here"),
        raw.types.TextEmail(text=plain("mail"), email="a@b.c"),
        raw.types.TextPhone(text=plain("call"), phone="+1"),
        raw.types.TextSpoiler(text=plain("s")),
        raw.types.TextButton(text=plain("Open"), type=raw.types.InlineButtonTypeUrl(url="https://example.org"),
                             style=raw.types.RichButtonStyle(bg_success=True)),
        raw.types.TextEmpty(),
    ])

    assert same(pre, raw.types.PageBlockPreformatted(text=plain("print(1)"), language="python"))
    assert same(footer, raw.types.PageBlockFooter(text=plain("bye")))
    assert same(thinking, raw.types.PageBlockThinking(text=plain("...")))
    assert same(divider, raw.types.PageBlockDivider()) and same(math, raw.types.PageBlockMath(source="e=mc^2"))
    assert same(anchor, raw.types.PageBlockAnchor(name="sec name"))
    assert same(bullets, raw.types.PageBlockList(items=[
        raw.types.PageListItemBlocks(checkbox=True, checked=True,
                                     blocks=[raw.types.PageBlockParagraph(text=plain("a"))]),
        raw.types.PageListItemBlocks(blocks=[raw.types.PageBlockParagraph(text=plain("b"))]),
    ]))
    assert same(ordered, raw.types.PageBlockOrderedList(start=0, type="", items=[raw.types.PageListOrderedItemBlocks(
        num="iii.", value=3, type="i", blocks=[raw.types.PageBlockParagraph(text=plain("c"))])]))
    assert same(quote, raw.types.PageBlockBlockquoteBlocks(blocks=[raw.types.PageBlockParagraph(text=plain("q"))],
                                                            caption=plain("Credit")))
    assert same(expandable, raw.types.PageBlockBlockquote(collapsed=True, text=plain("long"),
                                                          caption=raw.types.TextEmpty()))
    assert same(pull, raw.types.PageBlockPullquote(text=plain("pull"), caption=plain("who")))
    assert same(photo, raw.types.PageBlockPhoto(spoiler=True, photo_id=PHOTO_ID, caption=caption("A photo")))
    assert same(video, raw.types.PageBlockVideo(video_id=VIDEO_ID, caption=empty_caption()))
    assert same(animation, raw.types.PageBlockVideo(autoplay=True, loop=True, video_id=ANIMATION_ID,
                                                    caption=empty_caption()))
    assert same(audio, raw.types.PageBlockAudio(audio_id=AUDIO_ID, caption=caption("A song", "Band")))
    assert same(voice, raw.types.PageBlockAudio(audio_id=VOICE_ID, caption=empty_caption()))
    assert same(document, raw.types.PageBlockDocument(document_id=DOCUMENT_ID, caption=empty_caption()))
    assert same(collage, raw.types.PageBlockCollage(
        items=[raw.types.PageBlockPhoto(photo_id=PHOTO_ID, caption=empty_caption())], caption=empty_caption()))
    assert same(slideshow, raw.types.PageBlockSlideshow(items=[raw.types.PageBlockParagraph(text=plain("slide"))],
                                                        caption=caption("Slides")))
    assert same(table, raw.types.PageBlockTable(striped=True, title=plain("Table"), rows=[raw.types.PageTableRow(cells=[
        raw.types.PageTableCell(header=True, align_right=True, valign_middle=True, text=plain("h"), colspan=2),
        raw.types.PageTableCell(),
    ])]))
    assert same(details, raw.types.PageBlockDetails(open=True, blocks=[raw.types.PageBlockParagraph(text=plain("in"))],
                                                    title=plain("More")))
    assert same(map_block, raw.types.InputPageBlockMap(geo=raw.types.InputGeoPoint(lat=2.5, long=1.5), zoom=10, w=300,
                                                       h=200, caption=empty_caption()))
    assert same(buttons, raw.types.PageBlockButtonRow(align_right=True, buttons=[
        raw.types.PageButton(text=plain("Data"), type=raw.types.InlineButtonTypeCallback(data=b"cb"),
                             style=raw.types.RichButtonStyle(link=True)),
        raw.types.PageButton(
            text=raw.types.TextConcat(texts=[raw.types.TextCustomEmoji(document_id=1, alt="*"), plain("Me")]),
            type=raw.types.InputInlineButtonTypeUserProfile(user_id=raw.types.InputUser(user_id=7, access_hash=2))
        ),
        raw.types.PageButton(text=plain("Copy"), type=raw.types.InlineButtonTypeCopy(copy_text="secret")),
    ]))


def test_send_rich_message_from_html_and_markdown():
    client = rich_client()
    call(lambda: client.send_rich_message(7, types.InputRichMessage(types.RichMessageSourceHtml(
        "<h1>Report</h1><img src='tg://media?id=chart'>",
        media=[
            types.InputRichMessageMedia("chart", types.InputMediaPhoto(PHOTO_FILE_ID)),
            types.InputRichMessageMedia("clip_2", types.InputMediaVideo("https://example.org/v.mp4")),
        ]
    ), is_rtl=True, detect_automatic_blocks=True)))
    call(lambda: client.send_rich_message("me", types.InputRichMessage(
        types.RichMessageSourceMarkdown("# Title\n**bold**")), business_connection_id="biz"))

    upload, html_request, wrapped = client.sent
    assert isinstance(upload.media, raw.types.InputMediaDocumentExternal) and upload.media.url.endswith("v.mp4")
    assert isinstance(html_request, raw.functions.messages.SendMessage)
    html = html_request.rich_message
    assert isinstance(html, raw.types.InputRichMessageHTML) and html.rtl and not html.noautolink
    assert html.html == "<h1>Report</h1><img src='tg://media?id=chart'>"
    chart, clip = html.files
    assert same(chart, raw.types.InputRichFilePhoto(id="chart", photo=raw.types.InputPhoto(
        id=PHOTO_ID, access_hash=1, file_reference=b"r")))
    assert isinstance(clip, raw.types.InputRichFileDocument) and clip.id == "clip_2"
    assert clip.document.id == ANIMATION_ID

    assert isinstance(wrapped, raw.functions.InvokeWithBusinessConnection) and wrapped.connection_id == "biz"
    markdown = wrapped.query.rich_message
    assert isinstance(markdown, raw.types.InputRichMessageMarkdown) and markdown.noautolink and not markdown.rtl
    assert markdown.markdown == "# Title\n**bold**" and not markdown.files
    assert isinstance(wrapped.query.peer, raw.types.InputPeerSelf)


@pytest.mark.parametrize("source, error", [
    (types.RichMessageSourceHtml("x", media=[types.InputRichMessageMedia("bad id", types.InputMediaPhoto("x"))]),
     "identifier"),
    (types.RichMessageSourceHtml("x", media=[types.InputRichMessageMedia("a", types.InputPhoneContact("1", "a"))]),
     "rich message media"),
    (types.RichMessageSourceBlocks([types.InputPageBlockSectionHeading("x", size=7)]), "heading size"),
    (types.RichMessageSourceBlocks([types.InputPageBlockList([])]), "non-empty"),
    (types.RichMessageSourceBlocks([types.InputPageBlockList([
        types.InputPageBlockListItem([], type="1"), types.InputPageBlockListItem([])])]), "ordered or unordered"),
    (types.RichMessageSourceBlocks([types.InputPageBlockList([types.InputPageBlockListItem([], type="x")])]),
     "list item type"),
    (types.RichMessageSourceBlocks([types.InputPageBlockButtonRow([])]), "non-empty"),
    (types.RichMessageSourceBlocks([types.InputPageBlockButtonRow([types.InlineButton("no action")])]), "no action"),
    (types.RichMessageSourceBlocks([types.InputPageBlockMap(types.Location(longitude=0, latitude=0), zoom=25,
                                                            width=10, height=10)]), "map"),
    (types.RichMessageSourceBlocks([types.InputPageBlockParagraph(types.RichTextIcon(None, 1, 1))]), "can't be sent"),
    (types.RichMessageSourceBlocks([types.InputPageBlockParagraph(types.RichTextDiff("a", "b"))]), "can't be sent"),
    (types.RichMessageSourceBlocks([types.InputPageBlockPhoto(AUDIO_FILE_ID)]), "can't be used as a photo"),
])
def test_invalid_rich_messages_are_rejected(source, error):
    client = rich_client()
    with pytest.raises(ValueError, match=error):
        call(lambda: client.send_rich_message(7, types.InputRichMessage(source)))
    assert requests_of(client, raw.functions.messages.SendMessage) == []


# Editing

def html_message(text="<p>edited</p>"):
    return types.InputRichMessage(types.RichMessageSourceHtml(text))


def test_edit_message_rich_message():
    client = rich_client(lambda q: sent_message_updates(message_id=3, update_type=raw.types.UpdateEditMessage))
    message = call(lambda: client.edit_message_rich_message(
        7, 3, html_message(),
        reply_markup=types.InlineKeyboardMarkup([[types.InlineKeyboardButton("ok", callback_data="ok")]])
    ))

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.EditMessage) and request.id == 3
    assert request.peer.write() == USER.write() and request.message is None and not request.entities
    assert same(request.rich_message, raw.types.InputRichMessageHTML(noautolink=True, html="<p>edited</p>"))
    assert isinstance(request.reply_markup, raw.types.ReplyInlineMarkup)
    assert isinstance(message, types.Message) and message.id == 3

    call(lambda: client.edit_message_rich_message(7, 3, html_message(), business_connection_id="biz"))
    assert isinstance(client.sent[-1], raw.functions.InvokeWithBusinessConnection)
    assert isinstance(client.sent[-1].query, raw.functions.messages.EditMessage)


def test_edit_inline_rich_message(monkeypatch):
    async def get_session(client, dc_id):
        assert dc_id == 4
        return client

    monkeypatch.setattr("pyrogram.methods.messages.edit_inline_rich_message.get_session", get_session)
    client = rich_client(lambda q: True)
    inline_message_id = pyrogram.utils.pack_inline_message_id(
        raw.types.InputBotInlineMessageID(dc_id=4, id=5, access_hash=6))

    assert call(lambda: client.edit_inline_rich_message(inline_message_id, html_message("<b>x</b>"))) is True

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.EditInlineBotMessage)
    assert same(request.id, raw.types.InputBotInlineMessageID(dc_id=4, id=5, access_hash=6))
    assert request.message is None and request.rich_message.html == "<b>x</b>"


# Inline mode

def test_input_rich_message_content_in_inline_results():
    client = rich_client()
    result = types.InlineQueryResultArticle(
        "Report",
        types.InputRichMessageContent(types.InputRichMessage(types.RichMessageSourceBlocks([
            types.InputPageBlockPhoto(PHOTO_FILE_ID, caption="chart"),
        ]))),
        id="1",
        reply_markup=types.InlineKeyboardMarkup([[types.InlineKeyboardButton("ok", callback_data="ok")]])
    )
    written = roundtrip(call(lambda: result.write(client)))

    send_message = written.send_message
    assert isinstance(send_message, raw.types.InputBotInlineMessageRichMessage)
    assert isinstance(send_message.reply_markup, raw.types.ReplyInlineMarkup)
    rich = send_message.rich_message
    assert same(rich.blocks, [raw.types.PageBlockPhoto(photo_id=PHOTO_ID, caption=caption("chart"))])
    assert [photo.id for photo in rich.photos] == [PHOTO_ID] and client.sent == []  # a file id: nothing uploaded

    # Users get such results as botInlineMessageRichMessage
    received = roundtrip(raw.types.BotInlineMessageRichMessage(rich_message=raw.types.RichMessage(
        blocks=[raw.types.PageBlockParagraph(text=plain("inline"))], photos=[], documents=[])))
    assert types.RichMessage._parse(None, received.rich_message).blocks[0].text.text == "inline"


# Full rich messages

def test_get_full_rich_message():
    full = raw.types.RichMessage(
        blocks=[raw.types.PageBlockParagraph(text=plain("full")), raw.types.PageBlockPhoto(photo_id=PHOTO_ID,
                                                                                          caption=empty_caption())],
        photos=[raw_photo(PHOTO_ID)], documents=[]
    )
    client = rich_client(lambda q: raw.types.messages.Messages(
        messages=[raw.types.Message(id=3, peer_id=raw.types.PeerUser(user_id=7), date=1, message="",
                                    rich_message=full)],
        topics=[], chats=[], users=[RAW_USER]
    ))
    rich = call(lambda: client.get_full_rich_message(7, 3))

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.GetRichMessage) and request.id == 3
    assert request.peer.write() == USER.write()
    assert isinstance(rich, types.RichMessage) and rich.is_full
    assert rich.blocks[0].text.text == "full" and isinstance(rich.blocks[1].photo, types.Photo)

    client = rich_client(lambda q: raw.types.messages.Messages(messages=[], topics=[], chats=[], users=[]))
    assert call(lambda: client.get_full_rich_message(7, 3)) is None


# Translation

def translated(text):
    return raw.types.messages.TranslatedRichMessage(result=[raw.types.RichMessage(
        blocks=[raw.types.PageBlockParagraph(text=plain(text))], photos=[], documents=[])])


def test_translate_rich_message():
    client = rich_client(lambda q: translated("Hello everyone"))
    rich = call(lambda: client.translate_rich_message(
        types.InputRichMessage(types.RichMessageSourceBlocks([types.InputPageBlockParagraph("Ciao a tutti")])), "en",
        tone="neutral"))

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.TranslateRichMessage)
    assert request.to_lang == "en" and request.tone is None and request.peer is None and not request.id
    [text] = request.text
    assert same(text, raw.types.InputRichMessage(noautolink=True, blocks=[
        raw.types.PageBlockParagraph(text=plain("Ciao a tutti"))]))
    assert isinstance(rich, types.RichMessage) and rich.blocks[0].text.text == "Hello everyone"

    call(lambda: client.translate_rich_message(html_message("<p>Ciao</p>"), "en", tone="formal"))
    assert client.sent[-1].tone == "formal"

    with pytest.raises(ValueError, match="tone"):
        call(lambda: client.translate_rich_message(html_message(), "en", tone="angry"))


def test_translate_rich_message_with_empty_text():
    def respond(query):
        raise pyrogram.errors.InputTextEmpty()

    rich = call(lambda: rich_client(respond).translate_rich_message(html_message(""), "en"))
    assert isinstance(rich, types.RichMessage) and rich.blocks == [] and rich.is_full


def test_translate_message_rich_message():
    client = rich_client(lambda q: translated("Hello"))
    rich = call(lambda: client.translate_message_rich_message(-100123, 3, "en", tone="casual"))

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.TranslateRichMessage) and not request.text
    assert isinstance(request.peer, raw.types.InputPeerChannel) and request.id == [3]
    assert request.to_lang == "en" and request.tone == "casual"
    assert rich.blocks[0].text.text == "Hello"


# AI composition

def ai_client():
    def respond(query):
        if isinstance(query, raw.functions.aicompose.GetTones):
            return raw.types.aicompose.Tones(hash=1, users=[], tones=[
                raw.types.AiComposeToneDefault(tone="formal", emoji_id=1, title="Formal"),
                raw.types.AiComposeTone(id=5, access_hash=6, slug="pirate", title="Pirate"),
            ])
        return raw.types.messages.ComposedRichMessageWithAI(result=raw.types.RichMessage(
            blocks=[raw.types.PageBlockParagraph(text=plain("composed"))], photos=[], documents=[]))

    return rich_client(respond)


def test_compose_rich_message_with_ai():
    client = ai_client()
    rich = call(lambda: client.compose_rich_message_with_ai(
        html_message("<p>we shipped</p>"), translate_to_language_code="it", custom_prompt="Sound excited",
        add_emojis=True))

    [request] = client.sent  # a custom prompt needs no style lookup
    assert isinstance(request, raw.functions.messages.ComposeRichMessageWithAI)
    assert request.emojify and not request.proofread and request.translate_to_lang == "it"
    assert same(request.text, raw.types.InputRichMessageHTML(noautolink=True, html="<p>we shipped</p>"))
    assert same(request.tone, raw.types.InputAiComposeToneSingleUse(custom_prompt="Sound excited"))
    assert isinstance(rich, types.RichMessage) and rich.blocks[0].text.text == "composed"

    for style_name, tone in [
        ("formal", raw.types.InputAiComposeToneDefault(tone="formal")),
        ("pirate", raw.types.InputAiComposeToneID(id=5, access_hash=6)),
        ("some-slug_1", raw.types.InputAiComposeToneSlug(slug="some-slug_1")),
    ]:
        call(lambda: client.compose_rich_message_with_ai(html_message(), style=style_name))
        assert isinstance(client.sent[-2], raw.functions.aicompose.GetTones) and client.sent[-2].hash == 0
        assert same(client.sent[-1].tone, tone) and client.sent[-1].translate_to_lang is None

    count = len(client.sent)
    call(lambda: client.compose_rich_message_with_ai(html_message()))  # no style: the current one is kept
    assert len(client.sent) == count + 1 and client.sent[-1].tone is None

    with pytest.raises(ValueError, match="not found"):
        call(lambda: client.compose_rich_message_with_ai(html_message(), style="no such style"))


def test_create_rich_message_with_ai():
    client = ai_client()
    rich = call(lambda: client.create_rich_message_with_ai("A packing list", "en", add_emojis=True))

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.ComposeRichMessageWithAI) and request.text is None
    assert request.emojify and request.translate_to_lang == "en" and not request.proofread
    assert same(request.tone, raw.types.InputAiComposeToneSingleUse(custom_prompt="A packing list"))
    assert rich.blocks[0].text.text == "composed"


def test_fix_rich_message_with_ai():
    client = ai_client()
    rich = call(lambda: client.fix_rich_message_with_ai(html_message("<p>teh fox</p>")))

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.ComposeRichMessageWithAI)
    assert request.proofread and not request.emojify and request.tone is None and request.translate_to_lang is None
    assert request.text.html == "<p>teh fox</p>"
    assert rich.blocks[0].text.text == "composed"


# Drafts

def test_send_rich_message_draft():
    client = rich_client(lambda q: True)
    assert call(lambda: client.send_rich_message_draft(
        -100123, 77, types.InputRichMessage(types.RichMessageSourceBlocks([types.InputPageBlockThinking("Thinking")])),
        message_thread_id=4, can_stop=True)) is True

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.SetTyping) and request.top_msg_id == 4
    assert isinstance(request.peer, raw.types.InputPeerChannel)
    action = request.action
    assert isinstance(action, raw.types.InputSendMessageRichMessageDraftAction)
    assert action.random_id == 77 and action.can_stop and not action.keep_on_stop
    assert same(action.rich_message.blocks, [raw.types.PageBlockThinking(text=plain("Thinking"))])

    # Users receive the pending message as sendMessageRichMessageDraftAction
    received = roundtrip(raw.types.SendMessageRichMessageDraftAction(
        random_id=77, keep_on_stop=True, rich_message=raw.types.RichMessage(
            blocks=[raw.types.PageBlockThinking(text=plain("Thinking"))], photos=[], documents=[])))
    [thinking] = types.RichMessage._parse(None, received.rich_message).blocks
    assert isinstance(thinking, types.PageBlockThinking) and thinking.text.text == "Thinking"


def test_set_chat_draft_message():
    client = rich_client(lambda q: True)

    assert call(lambda: client.set_chat_draft_message(
        -100123, rich_message=html_message("<h1>Plan</h1>"), message_thread_id=4, message_effect_id=9)) is True
    assert call(lambda: client.set_chat_draft_message(7, "**later**", reply_to_message_id=3,
                                                      disable_web_page_preview=True)) is True
    assert call(lambda: client.set_chat_draft_message(7)) is True

    rich, text, cleared = client.sent
    assert all(isinstance(r, raw.functions.messages.SaveDraft) for r in client.sent)
    assert isinstance(rich.peer, raw.types.InputPeerChannel) and rich.message == "" and not rich.entities
    assert rich.rich_message.html == "<h1>Plan</h1>" and rich.effect == 9
    assert rich.reply_to.top_msg_id == 4
    assert text.message == "later" and isinstance(text.entities[0], raw.types.MessageEntityBold)
    assert text.no_webpage and text.rich_message is None and text.reply_to.reply_to_msg_id == 3
    assert cleared.message == "" and not cleared.entities and cleared.rich_message is None and cleared.reply_to is None

    with pytest.raises(ValueError):
        call(lambda: client.set_chat_draft_message(7, "text", rich_message=html_message()))


def test_draft_message_parsing():
    rich_draft = types.DraftMessage._parse(None, roundtrip(raw.types.DraftMessage(
        message="", date=1700000000, effect=9,
        reply_to=raw.types.InputReplyToMessage(reply_to_msg_id=4, top_msg_id=4),
        rich_message=raw.types.RichMessage(blocks=[raw.types.PageBlockHeading2(text=plain("Plan"))], photos=[],
                                           documents=[])
    )))
    assert isinstance(rich_draft, types.DraftMessage) and rich_draft.date.timestamp() == 1700000000
    assert rich_draft.text is None and rich_draft.entities is None and rich_draft.effect_id == 9
    assert (rich_draft.reply_to_message_id, rich_draft.message_thread_id) == (4, 4)
    [heading] = rich_draft.rich_message.blocks
    assert isinstance(heading, types.PageBlockSectionHeading) and heading.size == 2

    text_draft = types.DraftMessage._parse(None, roundtrip(raw.types.DraftMessage(
        message="hello", date=1, no_webpage=True, invert_media=True,
        entities=[raw.types.MessageEntityBold(offset=0, length=5)]
    )))
    assert text_draft.text == "hello" and text_draft.entities[0].type == enums.MessageEntityType.BOLD
    assert text_draft.text.html == "<b>hello</b>"
    assert text_draft.disable_web_page_preview and text_draft.invert_media and text_draft.rich_message is None
    assert text_draft.reply_to_message_id is None

    assert types.DraftMessage._parse(None, roundtrip(raw.types.DraftMessageEmpty(date=1))) is None


# Messages, copies, drafts and pending messages

def raw_rich(text="hi"):
    return raw.types.RichMessage(blocks=[raw.types.PageBlockParagraph(text=plain(text))], photos=[], documents=[])


RICH_PHOTO = raw.types.Photo(id=100, access_hash=101, file_reference=b"photo", date=1, dc_id=2,
                            sizes=[raw.types.PhotoSize(type="x", w=1, h=1, size=1)])
RICH_VIDEO = raw.types.Document(id=200, access_hash=201, file_reference=b"video", date=1, mime_type="video/mp4",
                                size=1, dc_id=2, attributes=[])
RICH_KEYBOARD = raw.types.ReplyInlineMarkup(rows=[raw.types.KeyboardInlineButtonRow(buttons=[
    raw.types.KeyboardInlineButton(text="k", type=raw.types.InlineButtonTypeCallback(data=b"k"))
])])


def rich_caption(text):
    return raw.types.PageCaption(text=plain(text), credit=raw.types.TextEmpty())


def same_raw(found, expected):
    """Raw objects as Telegram reads them: flags left out and flags set to False are the same."""
    return found.write() == expected.write()


def raw_rich_with_everything():
    """A rich message with what copying it changes: links, automatic texts, mentions, media and buttons."""
    return raw.types.RichMessage(
        rtl=True,
        blocks=[
            raw.types.PageBlockParagraph(text=raw.types.TextConcat(texts=[
                plain("a "),
                raw.types.TextUrl(text=plain("link"), url="https://x.org", webpage_id=55),
                raw.types.TextAutoUrl(text=plain("https://y.org")),
                raw.types.TextMentionName(text=plain("reachable"), user_id=8),
                raw.types.TextMentionName(text=plain("unreachable"), user_id=9),
                raw.types.TextBold(text=raw.types.TextHashtag(text=plain("#tag"))),
                raw.types.TextImage(document_id=200, w=1, h=1),
            ])),
            raw.types.PageBlockPhoto(photo_id=100, caption=rich_caption("p"), url="https://z.org", webpage_id=66),
            raw.types.PageBlockVideo(video_id=200, caption=rich_caption("v"), loop=True),
            raw.types.PageBlockPhoto(photo_id=404, caption=rich_caption("missing")),
            raw.types.PageBlockEmbed(caption=rich_caption("e"), url="https://embed.org"),
            raw.types.PageBlockDetails(open=True, title=plain("t"), blocks=[
                raw.types.PageBlockList(items=[raw.types.PageListItemText(text=raw.types.TextAutoEmail(text=plain("a@b.c")))])
            ]),
            raw.types.PageBlockMap(geo=raw.types.GeoPoint(long=1.5, lat=2.5, access_hash=7), zoom=3, w=4, h=5,
                                   caption=rich_caption("m")),
            raw.types.PageBlockButtonRow(align_center=True, buttons=[
                raw.types.PageButton(text=plain("callback"), type=raw.types.InlineButtonTypeCallback(data=b"d")),
                raw.types.PageButton(text=plain("login"), type=raw.types.InlineButtonTypeUrlAuth(
                    url="https://auth.org", button_id=3, fwd_text="f")),
                raw.types.PageButton(text=plain("profile"), type=raw.types.InlineButtonTypeUserProfile(user_id=8)),
                raw.types.PageButton(text=plain("stranger"), type=raw.types.InlineButtonTypeUserProfile(user_id=9)),
                raw.types.PageButton(text=plain("url"), type=raw.types.InlineButtonTypeUrl(url="https://u.org")),
            ]),
        ],
        photos=[RICH_PHOTO],
        documents=[RICH_VIDEO]
    )


def received_rich_message(rich_message=None, reply_markup=None, outgoing=None):
    from tests.test_layer_roundtrip import parse_message

    return parse_message(raw.types.Message(
        id=1, peer_id=raw.types.PeerUser(user_id=7), from_id=raw.types.PeerUser(user_id=7), date=1, message="",
        rich_message=rich_message or raw_rich(), reply_markup=reply_markup, out=outgoing
    ), users=[RAW_USER])


def test_message_rich_message():
    message = received_rich_message()

    assert message.rich_message.blocks[0].text.text == "hi" and message.rich_message.is_full
    assert message.text is None and message.media is None


def answer_with_a_rich_copy(message, reply_to=None, errors=(), full=None, is_bot=True):
    """Make the client of the message answer with a copy and return the list of its requests. The first rich messages
    sent fail with *errors*; messages.getRichMessage gives *full*."""
    sent = []
    errors = list(errors)

    async def resolve_peer(peer_id):
        if peer_id == 8:
            return raw.types.InputPeerUser(user_id=8, access_hash=80)

        if peer_id == 9:
            raise pyrogram.errors.PeerIdInvalid()

        return raw.types.InputPeerUser(user_id=7, access_hash=2)

    async def invoke(query, *args, **kwargs):
        sent.append(roundtrip(query))

        if isinstance(query, raw.functions.messages.GetRichMessage):
            return roundtrip(raw.types.messages.Messages(messages=[raw.types.Message(
                id=1, peer_id=raw.types.PeerUser(user_id=7), date=1, message="", rich_message=full
            )], topics=[], chats=[], users=[]))

        if isinstance(query, raw.functions.messages.SendMessage) and errors:
            raise errors.pop(0)

        return roundtrip(empty_updates([raw.types.UpdateNewMessage(
            message=raw.types.Message(id=20, peer_id=raw.types.PeerUser(user_id=7), date=1, message="",
                                      rich_message=raw_rich("copied"), reply_to=reply_to),
            pts=1, pts_count=1)], users=[RAW_USER]))

    async def storage_is_bot():
        return is_bot

    async def get_peer_by_id(peer_id):
        # Unknown to the session: user 9, and those of 100 and more
        if peer_id == 9 or peer_id >= 100:
            raise KeyError(peer_id)

        return await resolve_peer(peer_id)

    async def fetch_peers(peers):
        return False

    real_invoke = invoke

    async def invoke_and_find_users(query, *args, **kwargs):
        # The users the session doesn't know are asked for once: user 9 isn't found
        if isinstance(query, raw.functions.users.GetUsers):
            return []

        return await real_invoke(query, *args, **kwargs)

    message._client.resolve_peer = resolve_peer
    message._client.invoke = invoke_and_find_users
    message._client.storage.is_bot = storage_is_bot
    message._client.storage.get_peer_by_id = get_peer_by_id
    message._client.fetch_peers = fetch_peers
    message._client.is_connected = True
    return sent


def test_copy_rich_message_sends_it_again_with_its_buttons_and_reply_markup():
    # Its own message: a bot keeps all the buttons it made
    message = received_rich_message(raw_rich_with_everything(), RICH_KEYBOARD, outgoing=True)
    sent = answer_with_a_rich_copy(message)

    copied = call(lambda: message.copy(7, disable_notification=True, reply_to_message_id=3))

    [request] = sent
    assert isinstance(request, raw.functions.messages.SendMessage) and request.message == ""
    assert request.silent and request.reply_to.reply_to_msg_id == 3
    assert copied.id == 20 and copied.rich_message.blocks[0].text.text == "copied"

    # The reply markup is kept, as for any other message
    assert same_raw(request.reply_markup, RICH_KEYBOARD)

    rich = request.rich_message
    assert isinstance(rich, raw.types.InputRichMessage) and rich.rtl
    assert [p.write() for p in rich.photos] == [raw.types.InputPhoto(id=100, access_hash=101, file_reference=b"photo").write()]
    assert [d.write() for d in rich.documents] == [
        raw.types.InputDocument(id=200, access_hash=201, file_reference=b"video").write()
    ]
    # The unreachable user stays as text
    assert [u.write() for u in rich.users] == [raw.types.InputUser(user_id=8, access_hash=80).write()]

    paragraph, photo, video, missing, embed, details, map_, buttons = rich.blocks
    assert same_raw(paragraph.text, raw.types.TextConcat(texts=[
        plain("a "),
        raw.types.TextUrl(text=plain("link"), url="https://x.org", webpage_id=0),
        plain("https://y.org"),
        raw.types.TextMentionName(text=plain("reachable"), user_id=8),
        plain("unreachable"),
        raw.types.TextBold(text=plain("#tag")),
        raw.types.TextImage(document_id=200, w=1, h=1),
    ]))
    assert same_raw(photo, raw.types.PageBlockPhoto(photo_id=100, caption=rich_caption("p")))
    assert same_raw(video, raw.types.PageBlockVideo(video_id=200, caption=rich_caption("v"), loop=True))
    assert same_raw(missing, raw.types.PageBlockDivider()) and same_raw(embed, raw.types.PageBlockDivider())
    assert same_raw(details, raw.types.PageBlockDetails(open=True, title=plain("t"), blocks=[
        raw.types.PageBlockList(items=[raw.types.PageListItemText(text=plain("a@b.c"))])
    ]))
    assert same_raw(map_, raw.types.InputPageBlockMap(geo=raw.types.InputGeoPoint(lat=2.5, long=1.5), zoom=3, w=4, h=5,
                                                  caption=rich_caption("m")))
    assert buttons.align_center and [b.type.write() for b in buttons.buttons] == [t.write() for t in [
        raw.types.InlineButtonTypeCallback(data=b"d"),
        raw.types.InputInlineButtonTypeUrlAuth(url="https://auth.org", fwd_text="f"),
        raw.types.InputInlineButtonTypeUserProfile(user_id=raw.types.InputUser(user_id=8, access_hash=80)),
        raw.types.InlineButtonTypeUrl(url="tg://user?id=9"),
        raw.types.InlineButtonTypeUrl(url="https://u.org"),
    ]]


def test_a_copy_of_a_message_of_someone_else_keeps_only_the_buttons_that_do_not_act_for_another_bot():
    # Callback data would come to this bot from someone else, a web app would get this bot's user data
    message = received_rich_message(raw_rich_with_everything(), RICH_KEYBOARD)
    sent = answer_with_a_rich_copy(message)

    call(lambda: message.copy(7))

    [request] = sent
    buttons = request.rich_message.blocks[-1].buttons
    assert [b.type.write() for b in buttons] == [t.write() for t in [
        raw.types.InlineButtonTypeDisabled(),
        raw.types.InlineButtonTypeUrl(url="https://auth.org"),
        raw.types.InputInlineButtonTypeUserProfile(user_id=raw.types.InputUser(user_id=8, access_hash=80)),
        raw.types.InlineButtonTypeUrl(url="tg://user?id=9"),
        raw.types.InlineButtonTypeUrl(url="https://u.org"),
    ]]
    # The reply markup too: its callback button stays, disabled, with its text
    [[button]] = [row.buttons for row in request.reply_markup.rows]
    assert button.text == "k" and isinstance(button.type, raw.types.InlineButtonTypeDisabled)


def test_a_user_account_copies_the_buttons_it_can_send():
    message = received_rich_message(raw_rich_with_everything())
    sent = answer_with_a_rich_copy(message, is_bot=False)

    call(lambda: message.copy(7))

    [request] = sent
    buttons = request.rich_message.blocks[-1].buttons
    # As TDLib copies them: bot buttons are disabled, login buttons become links
    assert [(b.text.write(), b.type.write()) for b in buttons[:2]] == [
        (plain("callback").write(), raw.types.InlineButtonTypeDisabled().write()),
        (plain("login").write(), raw.types.InlineButtonTypeUrl(url="https://auth.org").write()),
    ]


def test_the_reply_markup_of_a_rich_copy_can_be_replaced_or_removed():
    message = received_rich_message(reply_markup=RICH_KEYBOARD, outgoing=True)
    sent = answer_with_a_rich_copy(message)
    other = types.InlineKeyboardMarkup([[types.InlineKeyboardButton("other", url="https://o.org")]])

    call(lambda: message.copy(7, reply_markup=other))
    call(lambda: message.copy(7, reply_markup=None))

    replaced, removed = sent
    assert replaced.reply_markup.rows[0].buttons[0].text == "other" and removed.reply_markup is None


def test_a_partial_rich_message_is_read_in_full_before_it_is_copied():
    partial = raw_rich("part")
    partial.part = True
    message = received_rich_message(partial)
    sent = answer_with_a_rich_copy(message, full=raw_rich("full"))

    call(lambda: message.copy(7))

    read, send = sent
    assert isinstance(read, raw.functions.messages.GetRichMessage) and read.id == 1
    assert [b.write() for b in send.rich_message.blocks] == [raw.types.PageBlockParagraph(text=plain("full")).write()]


def test_old_file_references_are_read_again():
    message = received_rich_message(raw_rich_with_everything())
    fresh = raw_rich_with_everything()
    fresh.photos = [raw.types.Photo(id=100, access_hash=101, file_reference=b"new", date=1, dc_id=2,
                                    sizes=[raw.types.PhotoSize(type="x", w=1, h=1, size=1)])]
    sent = answer_with_a_rich_copy(message, errors=[pyrogram.errors.FileReferenceExpired()], full=fresh)

    call(lambda: message.copy(7))

    first, read, again = sent
    assert first.rich_message.photos[0].file_reference == b"photo"
    assert isinstance(read, raw.functions.messages.GetRichMessage)
    assert again.rich_message.photos[0].file_reference == b"new"


def test_a_rich_message_telegram_refuses_is_copied_on_the_server():
    message = received_rich_message()
    sent = answer_with_a_rich_copy(message, errors=[pyrogram.errors.MediaInvalid()])

    copied = call(lambda: message.copy(7, disable_notification=True, reply_to_message_id=3))

    refused, forward = sent
    assert isinstance(refused, raw.functions.messages.SendMessage)
    assert isinstance(forward, raw.functions.messages.ForwardMessages) and forward.drop_author and forward.silent
    assert forward.id == [1] and forward.reply_to.reply_to_msg_id == 3
    assert copied.id == 20


def test_copy_rich_message_to_a_topic_does_not_read_the_topic():
    message = received_rich_message()
    sent = answer_with_a_rich_copy(message, raw.types.MessageReplyHeader(reply_to_msg_id=5, forum_topic=True))

    copied = call(lambda: message.copy(7, message_thread_id=5))

    [request] = sent
    assert isinstance(request, raw.functions.messages.SendMessage) and request.reply_to.top_msg_id == 5
    assert copied.message_thread_id == 5 and copied.is_topic_message and copied.topic is None


def test_copy_message_sends_rich_messages_again_with_their_reply_markup():
    message = received_rich_message(reply_markup=RICH_KEYBOARD, outgoing=True)
    sent = answer_with_a_rich_copy(message)

    async def get_messages(chat_id, message_id, replies):
        return message

    message._client.get_messages = get_messages

    copied = call(lambda: message._client.copy_message(7, 7, 1))

    [request] = sent
    assert isinstance(request, raw.functions.messages.SendMessage) and same_raw(request.reply_markup, RICH_KEYBOARD)
    assert copied.id == 20


def test_drafts_of_dialogs_and_topics():
    draft = raw.types.DraftMessage(message="draft text", date=1700000000, rich_message=raw_rich("rich draft"))
    dialog = roundtrip(raw.types.Dialog(
        peer=raw.types.PeerUser(user_id=7), top_message=1, read_inbox_max_id=0, read_outbox_max_id=0, unread_count=0,
        unread_mentions_count=0, unread_reactions_count=0, unread_poll_votes_count=0,
        notify_settings=raw.types.PeerNotifySettings(), draft=draft))
    parsed = types.Dialog._parse(offline_parser_client(), dialog, {}, {7: roundtrip(RAW_USER)}, {})

    assert parsed.draft.text == "draft text" and parsed.draft.rich_message.blocks[0].text.text == "rich draft"

    topic = roundtrip(raw.types.ForumTopic(
        id=2, date=1, peer=raw.types.PeerChannel(channel_id=123), title="t", icon_color=0, top_message=1,
        read_inbox_max_id=0, read_outbox_max_id=0, unread_count=0, unread_mentions_count=0, unread_reactions_count=0,
        unread_poll_votes_count=0, from_id=raw.types.PeerUser(user_id=7), notify_settings=raw.types.PeerNotifySettings(),
        draft=raw.types.DraftMessage(message="topic draft", date=1)))
    assert types.ForumTopic._parse(topic).draft.text == "topic draft"


def test_pending_rich_message():
    client = offline_parser_client()
    update = roundtrip(raw.types.UpdateUserTyping(user_id=7, action=raw.types.SendMessageRichMessageDraftAction(
        random_id=5, rich_message=raw_rich("streaming"), can_stop=True)))
    parsed, handler = asyncio.run(client.dispatcher.update_parsers[type(update)](update, {7: roundtrip(RAW_USER)}, {}))

    assert handler is pyrogram.handlers.PendingMessageHandler
    assert parsed.draft_id == 5 and parsed.text == "" and parsed.can_stop is True
    assert parsed.rich_message.blocks[0].text.text == "streaming"



def test_rich_message_media_upload_through_business_connection(media_files):
    client = rich_client()
    call(lambda: client.send_rich_message(7, types.InputRichMessage(types.RichMessageSourceBlocks([
        types.InputPageBlockPhoto(media_files["photo.jpg"])
    ])), business_connection_id="conn"))

    [upload] = requests_of(client, raw.functions.messages.UploadMedia)
    assert upload.business_connection_id == "conn"


def test_ordered_list_labels_get_a_single_dot():
    rich = parse_rich_message(raw.types.RichMessage(blocks=[raw.types.PageBlockOrderedList(items=[
        raw.types.PageListOrderedItemText(num="1.", text=plain("sent label"), value=1, type="1"),
        raw.types.PageListOrderedItemText(num="2", text=plain("server label"), value=2, type="1"),
    ])], photos=[], documents=[]))

    assert [item.label for item in rich.blocks[0].items] == ["1.", "2."]


def test_compose_rich_message_with_a_style_object():
    style = types.TextCompositionStyle(name="formal", title="Formal", is_custom=False)
    client = offline_client(PEERS, lambda q: raw.types.messages.ComposedRichMessageWithAI(
        result=raw_rich("composed")) if isinstance(q, raw.functions.messages.ComposeRichMessageWithAI) else None)
    call(lambda: client.compose_rich_message_with_ai(html_message(), style=style))

    [request] = client.sent  # no aicompose.getTones: the style is known
    assert request.tone == raw.types.InputAiComposeToneDefault(tone="formal")


def test_a_reply_markup_given_for_a_rich_copy_is_not_lost_to_a_forward():
    # Copied on the server, the message would lose the reply markup the caller asked for: the error is raised
    message = received_rich_message(outgoing=True)
    sent = answer_with_a_rich_copy(message, errors=[pyrogram.errors.ReplyMarkupInvalid()])
    markup = types.InlineKeyboardMarkup([[types.InlineKeyboardButton("b", url="https://b.org")]])

    with pytest.raises(pyrogram.errors.ReplyMarkupInvalid):
        call(lambda: message.copy(7, reply_markup=markup))

    assert [type(r) for r in sent] == [raw.functions.messages.SendMessage]


def test_the_users_of_a_rich_copy_are_asked_for_at_once():
    blocks = [raw.types.PageBlockParagraph(text=raw.types.TextConcat(texts=[
        raw.types.TextMentionName(text=plain(f"u{i}"), user_id=100 + i) for i in range(50)
    ]))]
    message = received_rich_message(raw.types.RichMessage(blocks=blocks, photos=[], documents=[]))
    sent = answer_with_a_rich_copy(message)
    asked = []
    invoke = message._client.invoke

    async def counting_invoke(query, *args, **kwargs):
        if isinstance(query, raw.functions.users.GetUsers):
            asked.append(len(query.id))

        return await invoke(query, *args, **kwargs)

    message._client.invoke = counting_invoke

    call(lambda: message.copy(7))

    # One request for the 50 users, not one each
    assert asked == [50] and len(sent) == 1
