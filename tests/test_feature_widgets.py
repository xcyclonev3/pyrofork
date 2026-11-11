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

"""Widgets of Bot API 10.4: widget messages, their queries and the methods to send and change them; share themes and
TON wallet cards of chats."""

import asyncio
import gzip
import zlib

import pytest

import pyrogram
from pyrogram import enums, raw, types, utils
from pyrogram.types.messages_and_media.widget import MAX_WIDGET_HTML_SIZE, decompress_widget_html
from tests.test_layer_roundtrip import PEERS, call, empty_updates, offline_client, roundtrip

RAW_USER = raw.types.User(id=7, access_hash=2, first_name="A")
HTML = "<div>Hello, <b>widget</b> ✨</div>"


def raw_widget(payload=None, **kwargs):
    return raw.types.MessageMediaWidget(
        width=kwargs.pop("width", 0), height=kwargs.pop("height", 120),
        payload=gzip.compress(HTML.encode()) if payload is None else payload, **kwargs
    )


def parse(media, text=""):
    from tests.test_layer_roundtrip import parse_message

    return parse_message(raw.types.Message(
        id=1, peer_id=raw.types.PeerUser(user_id=7), date=1, message=text, media=media
    ), users=[RAW_USER])


# Widget messages


def test_a_widget_message():
    message = parse(raw_widget(public_data="p", public_data_hash=1, chat_data="c", widget_id=55, can_query=True),
                    "caption")

    widget = message.widget
    assert message.media == enums.MessageMediaType.WIDGET and message.caption == "caption" and message.text is None
    assert widget.html == HTML and (widget.width, widget.height) == (None, 120)
    assert (widget.public_data, widget.chat_data, widget.id, widget.can_send_queries) == ("p", "c", 55, True)


@pytest.mark.parametrize("payload", [
    b"not compressed",
    gzip.compress(b"\xff\xfe not utf-8"),
    gzip.compress(HTML.encode())[:-8],  # cut short
], ids=["garbage", "not utf-8", "truncated"])
def test_a_widget_with_an_invalid_payload_has_no_widget(payload):
    message = parse(raw_widget(payload))

    assert message.media == enums.MessageMediaType.WIDGET and message.widget is None


def test_a_widget_payload_is_not_decompressed_beyond_the_limit():
    # A decompression bomb: a few KB that would become far more than any widget
    bomb = gzip.compress(b"a" * (MAX_WIDGET_HTML_SIZE * 4))

    assert len(bomb) < 10000 and decompress_widget_html(bomb) is None
    assert decompress_widget_html(gzip.compress(b"a" * MAX_WIDGET_HTML_SIZE)) == "a" * MAX_WIDGET_HTML_SIZE
    # zlib, as TDLib also takes it
    assert decompress_widget_html(zlib.compress(HTML.encode())) == HTML


def test_widgets_cannot_be_copied():
    message = parse(raw_widget())

    with pytest.raises(ValueError, match="Widgets can't be copied"):
        call(lambda: message.copy(7))


# Sending and editing widgets


def sent_message(query):
    return empty_updates([raw.types.UpdateNewMessage(
        message=raw.types.Message(id=20, peer_id=raw.types.PeerUser(user_id=7), date=1, message="",
                                  media=raw_widget()),
        pts=1, pts_count=1
    )], users=[RAW_USER])


def test_send_widget():
    client = offline_client(PEERS, sent_message)
    markup = types.InlineKeyboardMarkup([[types.InlineKeyboardButton("b", callback_data="d")]])

    message = call(lambda: client.send_widget(
        7, HTML, height=120, public_data="p", chat_data="c", allow_queries=True, is_shared=True,
        caption="**hi**", show_caption_above_media=True, disable_notification=True, reply_to_message_id=3,
        protect_content=True, message_effect_id=9, reply_markup=markup
    ))

    [request] = client.sent
    media = request.media
    assert isinstance(request, raw.functions.messages.SendMedia) and isinstance(media, raw.types.InputMediaWidget)
    # No width is 0: the widget takes the whole width
    assert (media.html, media.width, media.height) == (HTML, 0, 120)
    assert (media.public_data, media.chat_data, media.allow_queries, media.shared_widget) == ("p", "c", True, True)
    assert request.message == "hi" and isinstance(request.entities[0], raw.types.MessageEntityBold)
    assert request.invert_media and request.silent and request.noforwards and request.effect == 9
    assert request.reply_to.reply_to_msg_id == 3 and request.reply_markup
    assert message.id == 20 and message.widget.html == HTML


def test_send_widget_needs_html():
    client = offline_client(PEERS, sent_message)

    with pytest.raises(ValueError):
        call(lambda: client.send_widget(7, ""))

    assert client.sent == []


def test_send_widget_through_a_business_connection():
    client = offline_client(PEERS, sent_message)

    call(lambda: client.send_widget(7, HTML, business_connection_id="conn"))

    [request] = client.sent
    assert isinstance(request, raw.functions.InvokeWithBusinessConnection) and request.connection_id == "conn"
    assert isinstance(request.query.media, raw.types.InputMediaWidget)


def test_send_shared_widget():
    client = offline_client(PEERS, sent_message)

    call(lambda: client.send_shared_widget(7, "55", chat_data="c", caption="x"))

    [request] = client.sent
    assert request.media == raw.types.InputMediaWidgetId(widget_id=55, chat_data="c") and request.message == "x"


def test_answer_widget_query():
    client = offline_client(PEERS, lambda q: True)

    assert call(lambda: client.answer_widget_query("12345", "ok"))
    assert call(lambda: client.answer_widget_query(12345))

    with_data, without = client.sent
    assert (with_data.query_id, with_data.result) == (12345, "ok") and without.result is None


def test_edit_message_widget_data():
    client = offline_client(PEERS, lambda q: empty_updates())

    assert call(lambda: client.edit_message_widget_data(7, 1, public_data="", chat_data="c")) is True

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.EditMessageWidgetData)
    # "" removes the public data; None leaves it as it is
    assert (request.id, request.public_data, request.chat_data) == (1, "", "c")


@pytest.mark.parametrize("kwargs", [{}, {"chat_id": 7}, {"chat_id": 7, "message_id": 1, "inline_message_id": "x"}])
def test_edit_message_widget_data_needs_one_message(kwargs):
    client = offline_client(PEERS, lambda q: empty_updates())

    with pytest.raises(ValueError):
        call(lambda: client.edit_message_widget_data(**kwargs, public_data="p"))


def test_edit_message_widget_data_of_an_inline_message(monkeypatch):
    sent = []

    class Session:
        async def invoke(self, query, sleep_threshold=None):
            sent.append(roundtrip(query))
            return True

    async def get_session(client, dc_id):
        sent.append(dc_id)
        return Session()

    monkeypatch.setattr("pyrogram.methods.widgets.edit_message_widget_data.get_session", get_session)
    client = offline_client(PEERS, lambda q: empty_updates())
    inline_message_id = utils.pack_inline_message_id(raw.types.InputBotInlineMessageID(dc_id=4, id=5, access_hash=6))

    assert call(lambda: client.edit_message_widget_data(inline_message_id=inline_message_id, chat_data="c"))

    dc_id, request = sent
    assert dc_id == 4 and isinstance(request, raw.functions.messages.EditInlineBotMessageWidgetData)
    assert request.id.id == 5 and request.chat_data == "c" and request.public_data is None


def test_edit_shared_widget_data():
    client = offline_client(PEERS, lambda q: True)

    assert call(lambda: client.edit_shared_widget_data(55, "p", cache_time=60))

    [request] = client.sent
    assert isinstance(request, raw.functions.messages.EditWidgetData)
    assert (request.widget_id, request.public_data, request.cache_time) == (55, "p", 60)


# Queries from widgets


WALLET = raw.types.UserWallet(address="EQwallet", balance=123456789, public_key=b"\x01\x02", state_init=b"\x03")
CARD = raw.types.wallet.Card(
    address="EQwallet", balance=5,
    stickers=[raw.types.wallet.CardSticker(
        coordinates=raw.types.MediaAreaCoordinates(x=1, y=2, w=3, h=4, rotation=5),
        nft=raw.types.wallet.NftItem(address="EQnft", owner_address="EQwallet", index="1", name="n")
    )],
    bg_nft_item=raw.types.wallet.NftItem(address="EQnft", owner_address="EQwallet", index="1")
)


def parse_update(update, users=(RAW_USER,), chats=()):
    client = pyrogram.Client("widgets", api_id=1, api_hash="x", in_memory=True)
    update = roundtrip(update)
    parser = client.dispatcher.update_parsers[type(update)]
    return asyncio.run(parser(update, {u.id: roundtrip(u) for u in users}, {c.id: roundtrip(c) for c in chats}))


def test_a_widget_query_with_data_and_the_wallet_card():
    query, handler_type = parse_update(raw.types.UpdateBotWidgetQuery(
        query_id=99, query_type=raw.types.WidgetQueryTypeData(with_wallet=True), user_id=7,
        peer=raw.types.PeerUser(user_id=7), msg_id=3, chat_instance=-5, chat_type="private", data=b"hello",
        widget_id=55, wallet_card=CARD
    ))

    assert handler_type is pyrogram.handlers.WidgetQueryHandler
    assert isinstance(query, types.WidgetQuery) and query.id == "99" and query.from_user.id == 7
    assert (query.chat.id, query.message_id, query.inline_message_id, query.chat_type) == (7, 3, None, None)
    assert (query.chat_instance, query.data, query.widget_id) == ("-5", "hello", 55)

    card = query.type.wallet_card
    assert isinstance(query.type, types.WidgetQueryTypeData)
    assert (card.address, card.amount, card.background_nft_address) == ("EQwallet", "5", "EQnft")
    assert card.stickers[0].nft.address == "EQnft" and card.stickers[0].position.width == 3


def test_a_widget_query_of_an_inline_message_signed_by_a_wallet():
    inline_id = raw.types.InputBotInlineMessageID(dc_id=4, id=5, access_hash=6)
    query, _ = parse_update(raw.types.UpdateInlineBotWidgetQuery(
        query_id=99, query_type=raw.types.WidgetQueryTypeSignData(
            wallet=WALLET, sign_data=raw.types.DataJSON(data='{"x": 1}')
        ),
        user_id=7, inline_message_id=inline_id, chat_instance=1, chat_type="sender", data=b"\xff\x00"
    ))

    assert query.chat is None and query.message_id is None and query.chat_type == "sender"
    assert query.inline_message_id == utils.pack_inline_message_id(inline_id)
    # Data that isn't UTF-8 stays bytes, as callback data
    assert query.data == b"\xff\x00"
    wallet = query.type.wallet
    assert isinstance(query.type, types.WidgetQueryTypeSignData) and query.type.sign_data == '{"x": 1}'
    assert (wallet.address, wallet.amount, wallet.public_key, wallet.state_init) == ("EQwallet", "123456789", "0102", "Aw==")


def test_a_shared_widget_query_about_a_sent_transaction():
    query, handler_type = parse_update(raw.types.UpdateBotWidgetCopyQuery(
        query_id=99, query_type=raw.types.WidgetQueryTypeSentTransaction(wallet=WALLET, msg_hash="hash"),
        user_id=7, data=b"d", widget_id=55
    ))

    assert handler_type is pyrogram.handlers.SharedWidgetQueryHandler
    assert isinstance(query, types.SharedWidgetQuery) and (query.id, query.widget_id, query.data) == ("99", 55, "d")
    assert isinstance(query.type, types.WidgetQueryTypeSentTransaction) and query.type.msg_hash == "hash"
    assert query.type.wallet.public_key == "0102"


def test_a_widget_query_is_answered_with_its_id():
    query, _ = parse_update(raw.types.UpdateBotWidgetCopyQuery(
        query_id=99, query_type=raw.types.WidgetQueryTypeData(), user_id=7, data=b"d", widget_id=55
    ))
    client = offline_client(PEERS, lambda q: True)
    query._client = client

    assert call(lambda: query.answer("ok"))
    assert (client.sent[0].query_id, client.sent[0].result) == (99, "ok")


# Share themes and wallet cards


def test_get_chat_share_theme_backdrops():
    client = offline_client(PEERS, lambda q: raw.types.ShareThemeBackdrops(hash=1, backdrops=[
        raw.types.ShareThemeBackdropOption(backdrop_id=3, name="Sky", center_color=1, edge_color=2, pattern_color=3,
                                           text_color=4)
    ]))

    [backdrop] = call(lambda: client.get_chat_share_theme_backdrops())

    assert (backdrop.id, backdrop.name, backdrop.center_color, backdrop.text_color) == (3, "Sky", 1, 4)
    assert isinstance(client.sent[0], raw.functions.messages.GetShareThemeBackdrops)


def test_backdrops_not_modified_are_none():
    client = offline_client(PEERS, lambda q: raw.types.ShareThemeBackdropsNotModified())

    assert call(lambda: client.get_chat_share_theme_backdrops()) == []


def test_share_theme_and_wallet_card_of_a_user():
    full = raw.types.users.UserFull(
        full_user=raw.types.UserFull(
            id=7, settings=raw.types.PeerSettings(), notify_settings=raw.types.PeerNotifySettings(),
            common_chats_count=0, wallet_card=CARD,
            share_theme=raw.types.ShareThemeEmojiBackdrop(backdrop_id=3, emojis=[
                raw.types.ReactionEmoji(emoticon="🔥"), raw.types.ReactionCustomEmoji(document_id=9)
            ])
        ),
        chats=[], users=[RAW_USER]
    )
    client = offline_client(PEERS, lambda q: empty_updates())

    chat = asyncio.run(types.Chat._parse_full(client, roundtrip(full)))

    theme = chat.share_theme
    assert isinstance(theme, types.ChatShareThemeEmoji) and theme.background_backdrop_id == 3
    assert [(e.emoji, e.custom_emoji_id) for e in theme.emojis] == [("🔥", None), (None, 9)]
    assert chat.ton_wallet_card.address == "EQwallet"


def test_the_default_share_theme_is_none():
    assert asyncio.run(types.ChatShareTheme._parse(None, raw.types.ShareThemeDefault())) is None


def test_a_service_message_about_paid_messages_waived():
    from tests.test_layer_roundtrip import parse_message

    message = parse_message(raw.types.MessageService(
        id=1, peer_id=raw.types.PeerUser(user_id=7), date=1, action=raw.types.MessageActionNoPaidMessagesTokenUsed()
    ), users=[RAW_USER])

    assert message.service == enums.MessageServiceType.PAID_MESSAGES_WAIVED
    assert isinstance(message.paid_messages_waived, types.PaidMessagesWaived)
