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

"""Offline tests for the bot, verification and payment methods of the Bot API: verify_user, verify_chat,
remove_user_verification, remove_chat_verification, set_user_emoji_status, save_prepared_inline_message,
get_user_chat_boosts, edit_user_star_subscription and gift_premium_subscription."""

from datetime import datetime

import pytest

from pyrogram import enums, raw, types
from tests.test_layer_roundtrip import offline_client, call, roundtrip, empty_updates, PEERS, USER, CHANNEL

ET = enums.MessageEntityType


def entity(entity_type, offset, length, **kwargs):
    return types.MessageEntity(type=entity_type, offset=offset, length=length, **kwargs)


# Verification

@pytest.mark.parametrize("method, peer_id, peer", [
    ("verify_user", 7, USER),
    ("verify_chat", -100123, CHANNEL),
])
def test_verify_without_custom_description(method, peer_id, peer):
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: getattr(client, method)(peer_id)) is True

    request = client.sent[-1]
    assert isinstance(request, raw.functions.bots.SetCustomVerification)
    assert request.peer.write() == peer.write() and request.enabled is True
    # Set by users only, for a bot they own
    assert request.bot is None and request.custom_description is None


@pytest.mark.parametrize("text, parse_mode", [
    ("**Official** partner of [ACME](https://example.org)", None),
    ("<b>Official</b> partner of <a href=\"https://example.org\">ACME</a>", enums.ParseMode.HTML),
])
def test_verify_user_custom_description_keeps_only_text_links(text, parse_mode):
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: client.verify_user(7, text, parse_mode=parse_mode)) is True

    request = client.sent[-1]
    assert request.peer.write() == USER.write() and request.enabled is True
    description = request.custom_description
    assert isinstance(description, raw.types.TextWithEntities) and description.text == "Official partner of ACME"
    [link] = description.entities
    assert isinstance(link, raw.types.MessageEntityTextUrl) and link.url == "https://example.org"
    assert (link.offset, link.length) == (20, 4)


def test_verify_chat_custom_description_entities():
    client = offline_client(PEERS, lambda q: True)
    entities = [
        entity(ET.BOLD, 0, 8),
        entity(ET.TEXT_LINK, 20, 4, url="https://example.org"),
        entity(ET.URL, 25, 11),
    ]
    text = "Official partner of ACME example.org"
    assert call(lambda: client.verify_chat(-100123, text, custom_description_entities=entities)) is True

    request = client.sent[-1]
    assert request.peer.write() == CHANNEL.write() and request.enabled is True
    assert request.custom_description.text == text
    [link] = request.custom_description.entities
    assert isinstance(link, raw.types.MessageEntityTextUrl) and (link.offset, link.length) == (20, 4)


def test_verify_user_plain_custom_description():
    client = offline_client(PEERS, lambda q: True)
    call(lambda: client.verify_user(7, "Verified by **ACME**", parse_mode=enums.ParseMode.DISABLED))

    description = client.sent[-1].custom_description
    assert description.text == "Verified by **ACME**" and description.entities == []


@pytest.mark.parametrize("custom_description", ["", "   ", "<b></b>"])
def test_verify_user_empty_custom_description(custom_description):
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: client.verify_user(7, custom_description)) is True
    assert client.sent[-1].custom_description is None and client.sent[-1].enabled is True


@pytest.mark.parametrize("method, peer_id, peer", [
    ("remove_user_verification", 7, USER),
    ("remove_chat_verification", -100123, CHANNEL),
])
def test_remove_verification(method, peer_id, peer):
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: getattr(client, method)(peer_id)) is True

    request = client.sent[-1]
    assert isinstance(request, raw.functions.bots.SetCustomVerification)
    assert request.peer.write() == peer.write() and request.enabled is False
    assert request.bot is None and request.custom_description is None


# Emoji statuses

@pytest.mark.parametrize("custom_emoji_id", [5368324170671202286, "5368324170671202286"])
def test_set_user_emoji_status(custom_emoji_id):
    client = offline_client(PEERS, lambda q: True)
    until = datetime(2030, 1, 2, 3, 4, 5)
    assert call(lambda: client.set_user_emoji_status(7, custom_emoji_id, until)) is True

    request = client.sent[-1]
    assert isinstance(request, raw.functions.bots.UpdateUserEmojiStatus) and request.user_id.write() == USER.write()
    status = request.emoji_status
    assert isinstance(status, raw.types.EmojiStatus)
    assert status.document_id == 5368324170671202286 and status.until == int(until.timestamp())


def test_set_user_emoji_status_without_expiration_date():
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: client.set_user_emoji_status(7, 5368324170671202286)) is True

    status = client.sent[-1].emoji_status
    assert isinstance(status, raw.types.EmojiStatus) and status.until is None


@pytest.mark.parametrize("custom_emoji_id", [None, 0, ""])
def test_set_user_emoji_status_removes_the_status(custom_emoji_id):
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: client.set_user_emoji_status(7, custom_emoji_id)) is True

    request = client.sent[-1]
    assert request.user_id.write() == USER.write() and isinstance(request.emoji_status, raw.types.EmojiStatusEmpty)


def test_set_user_emoji_status_expiration_date_needs_an_emoji():
    client = offline_client(PEERS, lambda q: True)
    with pytest.raises(ValueError):
        call(lambda: client.set_user_emoji_status(7, None, datetime(2030, 1, 1)))
    assert client.sent == []


# Prepared inline messages

PM, BOT_PM, CHAT, MEGAGROUP, BROADCAST = (
    raw.types.InlineQueryPeerTypePM, raw.types.InlineQueryPeerTypeBotPM, raw.types.InlineQueryPeerTypeChat,
    raw.types.InlineQueryPeerTypeMegagroup, raw.types.InlineQueryPeerTypeBroadcast
)
EXPIRE_DATE = 1900000000


def prepared_client():
    def respond(query):
        client.queries.append(query)
        return raw.types.messages.BotPreparedInlineMessage(id="prepared-1", expire_date=EXPIRE_DATE)

    client = offline_client(PEERS, respond)
    # The queries as built: peer types have no fields and end the request, and Vector.read takes a final vector of
    # 4-byte objects for ints, so client.sent can't show them
    client.queries = []
    return client


def article():
    return types.InlineQueryResultArticle("Invite", types.InputTextMessageContent("Join me!"), id="r1")


@pytest.mark.parametrize("allowed, peer_types", [
    (dict(allow_user_chats=True), [PM]),
    (dict(allow_bot_chats=True), [BOT_PM]),
    (dict(allow_group_chats=True), [CHAT, MEGAGROUP]),
    (dict(allow_channel_chats=True), [BROADCAST]),
    (dict(allow_user_chats=True, allow_group_chats=True, allow_channel_chats=False), [PM, CHAT, MEGAGROUP]),
    (dict(allow_user_chats=True, allow_bot_chats=True, allow_group_chats=True), [PM, BOT_PM, CHAT, MEGAGROUP]),
    # Every type of chat: no peer types at all, as TDLib sends them
    (dict(allow_user_chats=True, allow_bot_chats=True, allow_group_chats=True, allow_channel_chats=True), None),
])
def test_save_prepared_inline_message(allowed, peer_types):
    client = prepared_client()
    prepared = call(lambda: client.save_prepared_inline_message(7, article(), **allowed))

    request = client.sent[-1]
    assert isinstance(request, raw.functions.messages.SavePreparedInlineMessage)
    assert request.user_id.write() == USER.write()
    assert isinstance(request.result, raw.types.InputBotInlineResult)
    assert request.result.id == "r1" and request.result.title == "Invite"
    assert request.result.send_message.message == "Join me!"

    [query] = client.queries
    if peer_types is None:
        assert query.peer_types is None and request.peer_types == []
    else:
        assert [type(peer_type) for peer_type in query.peer_types] == peer_types
        expected = raw.functions.messages.SavePreparedInlineMessage(
            result=query.result, user_id=USER, peer_types=[peer_type() for peer_type in peer_types]
        )
        assert query.write() == expected.write()

    assert isinstance(prepared, types.PreparedInlineMessage) and prepared.id == "prepared-1"
    assert prepared.expiration_date == datetime.fromtimestamp(EXPIRE_DATE)


def test_save_prepared_inline_message_writes_the_result_like_answer_inline_query():
    def respond(query):
        if isinstance(query, raw.functions.messages.SetInlineBotResults):
            return True
        return raw.types.messages.BotPreparedInlineMessage(id="prepared-2", expire_date=EXPIRE_DATE)

    client = offline_client(PEERS, respond)
    result = types.InlineQueryResultPhoto(
        "https://example.org/photo.jpg", id="p1", caption="**Hello**",
        reply_markup=types.InlineKeyboardMarkup([[types.InlineKeyboardButton("Open", url="https://example.org")]])
    )
    call(lambda: client.answer_inline_query("1", [result]))
    call(lambda: client.save_prepared_inline_message(7, result, allow_user_chats=True))

    answered, saved = client.sent
    assert saved.result.write() == answered.results[0].write()
    assert saved.result.send_message.entities[0].length == 5


@pytest.mark.parametrize("allowed", [{}, dict(allow_user_chats=False, allow_bot_chats=None)])
def test_save_prepared_inline_message_needs_a_type_of_chat(allowed):
    client = prepared_client()
    with pytest.raises(ValueError):
        call(lambda: client.save_prepared_inline_message(7, article(), **allowed))
    assert client.sent == []


def test_prepared_inline_message_type():
    prepared = types.PreparedInlineMessage._parse(None, roundtrip(
        raw.types.messages.BotPreparedInlineMessage(id="abc", expire_date=EXPIRE_DATE)
    ))
    assert prepared.id == "abc" and prepared.expiration_date == datetime.fromtimestamp(EXPIRE_DATE)


# Chat boosts

RAW_BOOSTER = raw.types.User(id=7, first_name="Alice", access_hash=2)
RAW_WINNER = raw.types.User(id=8, first_name="Bob", access_hash=5)


def boosts_list(*boosts, users=(RAW_BOOSTER, RAW_WINNER)):
    return raw.types.premium.BoostsList(count=len(boosts), boosts=list(boosts), users=list(users))


def get_boosts(boosts):
    client = offline_client(PEERS, lambda q: boosts)
    result = call(lambda: client.get_user_chat_boosts(-100123, 7))

    request = client.sent[-1]
    assert isinstance(request, raw.functions.premium.GetUserBoosts)
    assert request.peer.write() == CHANNEL.write() and request.user_id.write() == USER.write()
    assert isinstance(result, list) and all(isinstance(boost, types.ChatBoost) for boost in result)
    return result


def test_get_user_chat_boosts_premium_and_gift_code():
    premium, gift_code = get_boosts(boosts_list(
        raw.types.Boost(id="b1", user_id=7, date=1700000000, expires=1702592000),
        raw.types.Boost(id="b2", gift=True, user_id=7, date=1700000001, expires=1702592001,
                        used_gift_slug="slug", multiplier=4),
    ))

    assert premium.boost_id == "b1"
    assert premium.add_date == datetime.fromtimestamp(1700000000)
    assert premium.expiration_date == datetime.fromtimestamp(1702592000)
    assert isinstance(premium.source, types.ChatBoostSourcePremium) and premium.source.source == "premium"
    assert premium.source.user.id == 7 and premium.source.user.first_name == "Alice"

    assert gift_code.boost_id == "b2" and gift_code.expiration_date == datetime.fromtimestamp(1702592001)
    assert isinstance(gift_code.source, types.ChatBoostSourceGiftCode) and gift_code.source.source == "gift_code"
    assert gift_code.source.user.id == 7


def test_get_user_chat_boosts_giveaways():
    premium_giveaway, star_giveaway, unclaimed, unsent = get_boosts(boosts_list(
        # giveaway and giveaway_msg_id share flags.2: the server sends both
        raw.types.Boost(id="g1", giveaway=True, giveaway_msg_id=42, user_id=8, date=1, expires=2,
                        used_gift_slug="slug", multiplier=4),
        raw.types.Boost(id="g2", giveaway=True, giveaway_msg_id=43, date=1, expires=2, stars=5000),
        raw.types.Boost(id="g3", giveaway=True, unclaimed=True, giveaway_msg_id=44, date=1, expires=2),
        raw.types.Boost(id="g4", giveaway=True, giveaway_msg_id=0, date=1, expires=2),
    ))

    for boost in (premium_giveaway, star_giveaway, unclaimed, unsent):
        assert isinstance(boost.source, types.ChatBoostSourceGiveaway) and boost.source.source == "giveaway"

    source = premium_giveaway.source
    assert source.giveaway_message_id == 42 and source.user.id == 8 and source.user.first_name == "Bob"
    assert source.prize_star_count is None and source.is_unclaimed is False

    source = star_giveaway.source
    assert source.giveaway_message_id == 43 and source.user is None and source.prize_star_count == 5000

    source = unclaimed.source
    assert source.giveaway_message_id == 44 and source.user is None and source.is_unclaimed is True

    assert unsent.source.giveaway_message_id == 0


def test_get_user_chat_boosts_without_users():
    [boost] = get_boosts(boosts_list(raw.types.Boost(id="b1", user_id=9, date=1, expires=2), users=()))
    assert isinstance(boost.source, types.ChatBoostSourcePremium) and boost.source.user.id == 9


def test_get_user_chat_boosts_leaves_out_boosts_without_booster():
    boosts = get_boosts(boosts_list(
        raw.types.Boost(id="no-booster", date=1, expires=2),
        raw.types.Boost(id="no-code-user", gift=True, date=1, expires=2),
        raw.types.Boost(id="b1", user_id=7, date=1, expires=2),
    ))
    assert [boost.boost_id for boost in boosts] == ["b1"]


def test_get_user_chat_boosts_none():
    assert get_boosts(boosts_list()) == []


# Star subscriptions

@pytest.mark.parametrize("is_canceled, restore", [(True, False), (False, True)])
def test_edit_user_star_subscription(is_canceled, restore):
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: client.edit_user_star_subscription(7, "charge-1", is_canceled)) is True

    request = client.sent[-1]
    assert isinstance(request, raw.functions.payments.BotCancelStarsSubscription)
    assert request.user_id.write() == USER.write() and request.charge_id == "charge-1"
    assert request.restore is restore


# Telegram Premium gifts

def invoice(*amounts, currency="XTR"):
    return raw.types.Invoice(
        currency=currency, prices=[raw.types.LabeledPrice(label="Telegram Premium", amount=a) for a in amounts]
    )


def stars_form(*amounts, currency="XTR"):
    return raw.types.payments.PaymentFormStars(
        form_id=55, bot_id=99, title="Telegram Premium", description="3 months", invoice=invoice(*amounts,
        currency=currency), users=[]
    )


def star_gift_form(*amounts):
    return raw.types.payments.PaymentFormStarGift(form_id=55, invoice=invoice(*amounts))


def card_form(*amounts):
    return raw.types.payments.PaymentForm(
        form_id=55, bot_id=99, title="Telegram Premium", description="3 months", invoice=invoice(*amounts,
        currency="USD"), provider_id=1, url="https://example.org/pay", users=[]
    )


def gift_client(form):
    def respond(query):
        if isinstance(query, raw.functions.payments.GetPaymentForm):
            return form
        return raw.types.payments.PaymentResult(updates=empty_updates())

    return offline_client(PEERS, respond)


@pytest.mark.parametrize("form", [stars_form(1000), stars_form(600, 400), star_gift_form(1000)])
def test_gift_premium_subscription(form):
    client = gift_client(form)
    assert call(lambda: client.gift_premium_subscription(7, 3, 1000)) is True

    get_form, send_form = client.sent
    assert isinstance(get_form, raw.functions.payments.GetPaymentForm) and get_form.theme_params is None
    invoice = get_form.invoice
    assert isinstance(invoice, raw.types.InputInvoicePremiumGiftStars)
    assert invoice.user_id.write() == USER.write() and invoice.months == 3 and invoice.message is None
    # The form that was checked is paid, for the same invoice
    assert isinstance(send_form, raw.functions.payments.SendStarsForm) and send_form.form_id == 55
    assert send_form.invoice.write() == invoice.write()


def test_gift_premium_subscription_text_keeps_only_gift_entities():
    client = gift_client(stars_form(1500))
    text = "**Enjoy** __it__ [here](https://example.org) ||now|| `code`"
    assert call(lambda: client.gift_premium_subscription(7, 6, 1500, text)) is True

    message = client.sent[0].invoice.message
    assert isinstance(message, raw.types.TextWithEntities) and message.text == "Enjoy it here now code"
    assert [type(e) for e in message.entities] == [
        raw.types.MessageEntityBold, raw.types.MessageEntityItalic, raw.types.MessageEntitySpoiler
    ]
    assert client.sent[1].invoice.message.write() == message.write()


def test_gift_premium_subscription_text_entities():
    client = gift_client(stars_form(2500))
    text = "🎁 tomorrow example.org now"
    entities = [
        entity(ET.CUSTOM_EMOJI, 0, 2, custom_emoji_id=5368324170671202286),
        entity(ET.FORMATTED_DATE, 3, 8, date=1900000000, short_date=True),
        entity(ET.STRIKETHROUGH, 3, 8),
        entity(ET.URL, 12, 11),
        entity(ET.UNDERLINE, 24, 3),
        entity(ET.CODE, 24, 3),
    ]
    assert call(lambda: client.gift_premium_subscription(7, 12, 2500, text, entities=entities)) is True

    message = client.sent[0].invoice.message
    assert message.text == text
    assert [type(e) for e in message.entities] == [
        raw.types.MessageEntityCustomEmoji, raw.types.MessageEntityFormattedDate, raw.types.MessageEntityStrike,
        raw.types.MessageEntityUnderline
    ]
    custom_emoji, date = message.entities[:2]
    assert custom_emoji.document_id == 5368324170671202286
    assert date.date == 1900000000 and date.short_date is True


def test_gift_premium_subscription_plain_text():
    client = gift_client(stars_form(1000))
    assert call(lambda: client.gift_premium_subscription(
        7, 3, 1000, "Enjoy **it**", parse_mode=enums.ParseMode.DISABLED
    )) is True

    message = client.sent[0].invoice.message
    assert message.text == "Enjoy **it**" and message.entities == []


@pytest.mark.parametrize("text", ["", "   "])
def test_gift_premium_subscription_empty_text(text):
    client = gift_client(stars_form(1000))
    assert call(lambda: client.gift_premium_subscription(7, 3, 1000, text)) is True
    assert client.sent[0].invoice.message is None


@pytest.mark.parametrize("form", [
    stars_form(2500),  # costs more than agreed
    stars_form(1000, 1),
    stars_form(500),  # costs less: not the agreed price either
    star_gift_form(1001),
    stars_form(1000, currency="USD"),  # not paid in Telegram Stars
    card_form(1000),
])
def test_gift_premium_subscription_pays_only_the_agreed_price(form):
    client = gift_client(form)
    with pytest.raises(ValueError):
        call(lambda: client.gift_premium_subscription(7, 3, 1000))
    assert [type(query) for query in client.sent] == [raw.functions.payments.GetPaymentForm]


@pytest.mark.parametrize("month_count, star_count", [(0, 1000), (-3, 1000), (3, 0), (3, -1000)])
def test_gift_premium_subscription_checks_counts(month_count, star_count):
    client = gift_client(stars_form(1000))
    with pytest.raises(ValueError):
        call(lambda: client.gift_premium_subscription(7, month_count, star_count))
    assert client.sent == []
