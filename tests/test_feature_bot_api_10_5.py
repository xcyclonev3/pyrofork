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

"""Bot API 10.5: bot settings, the bot fields of users, invitations to bots and expandable quotes of blocks."""

import pytest

from pyrogram import enums, raw, types
from tests.test_feature_rich import (
    answer_with_a_rich_copy, parse_rich_message, plain, received_rich_message, rich_client, requests_of, same
)
from tests.test_layer_roundtrip import PEERS, RAW_USER, call, offline_client, parse_message, roundtrip

BOT = raw.types.InputPeerUser(user_id=50, access_hash=5)
RAW_BOT = raw.types.User(id=50, access_hash=5, bot=True, bot_info_version=1, first_name="B")
BOT_PEERS = {**PEERS, "my_bot": BOT, 8: raw.types.InputPeerUser(user_id=8, access_hash=80)}


def settings_client():
    def respond(query):
        return raw.types.User(id=50, access_hash=5, is_self=True, bot=True, bot_info_version=1, first_name="B",
                              bot_inline_placeholder="Search…")

    client = offline_client(BOT_PEERS, respond)
    client.me = None

    async def fetch_peers(peers):
        client.fetched = peers
        return False

    client.fetch_peers = fetch_peers
    return client


def test_set_my_settings_sends_every_setting_in_the_server_form():
    client = settings_client()

    assert call(lambda: client.set_my_settings(
        supports_inline_queries=True, inline_query_placeholder="", needs_inline_query_location=False,
        inline_feedback_share_denominator=100, can_join_groups=False, can_read_all_group_messages=True,
        can_connect_to_business=True, can_manage_bots=False, supports_guest_queries=True,
        supports_join_request_queries=True, has_topics_enabled=True, allows_users_to_create_topics=False,
        has_topic_sidebar=True, can_communicate_with_bots=True, callback_query_mode="default"
    )) is True

    [request] = client.sent
    assert same(request, raw.functions.bots.SetBotSettings(
        inline_mode=True, inline_placeholder="", inline_geo=False, inline_feedback=100, nochats=True,
        chat_history=True, business=True, can_manage_bots=False, guestchat=True, guard=True, forum_view=True,
        forum_can_manage_topics=False, forum_sidebar=True, bot_to_bot_communication_mode=True, callback_mode=""
    ))
    # The bot sets its own settings: no bot is named
    assert request.bot is None
    assert client.fetched[0].id == 50
    # Client.me has the new settings
    assert client.me.id == 50 and client.me.inline_query_placeholder == "Search…"


def test_set_my_settings_leaves_out_what_is_not_passed():
    client = settings_client()

    call(lambda: client.set_my_settings(can_join_groups=True, callback_query_mode="inline"))

    [request] = client.sent
    assert same(request, raw.functions.bots.SetBotSettings(nochats=False, callback_mode="inline"))


def test_a_user_account_sets_the_settings_of_its_bot():
    client = settings_client()

    call(lambda: client.set_my_settings(has_topic_sidebar=False, bot_id="my_bot"))

    [request] = client.sent
    assert same(request.bot, raw.types.InputUser(user_id=50, access_hash=5)) and request.forum_sidebar is False
    # Not the account itself
    assert client.me is None


def test_set_my_settings_without_settings_sends_nothing():
    client = settings_client()

    assert call(lambda: client.set_my_settings(bot_id="my_bot")) is True
    assert client.sent == []


@pytest.mark.parametrize("settings", [
    {"inline_feedback_share_denominator": 5},
    {"inline_feedback_share_denominator": -1},
    {"callback_query_mode": "always"},
    {"callback_query_mode": ""},
])
def test_set_my_settings_rejects_unknown_values(settings):
    client = settings_client()

    with pytest.raises(ValueError):
        call(lambda: client.set_my_settings(**settings))

    assert client.sent == []


def test_invite_users_to_bot():
    client = offline_client(BOT_PEERS, lambda query: True)

    assert call(lambda: client.invite_users_to_bot("my_bot", [7, 8])) is True

    [request] = client.sent
    assert same(request, raw.functions.messages.InviteUsersToBot(
        bot=raw.types.InputUser(user_id=50, access_hash=5),
        users=[raw.types.InputUser(user_id=7, access_hash=2), raw.types.InputUser(user_id=8, access_hash=80)]
    ))


def test_invite_one_user_to_bot():
    client = offline_client(BOT_PEERS, lambda query: True)

    call(lambda: client.invite_users_to_bot("my_bot", 7))

    [request] = client.sent
    assert same(request.users, [raw.types.InputUser(user_id=7, access_hash=2)])


def test_invite_users_to_bot_refuses_a_chat():
    client = offline_client(BOT_PEERS, lambda query: True)

    with pytest.raises(ValueError):
        call(lambda: client.invite_users_to_bot("my_bot", -100123))

    assert client.sent == []


def parse_user(user):
    return types.User._parse(None, roundtrip(user))


def test_the_settings_of_a_bot_are_read_from_its_user():
    bot = parse_user(raw.types.User(
        id=50, bot=True, bot_info_version=1, first_name="B", bot_chat_history=True, bot_inline_geo=True,
        bot_inline_placeholder="Search…", bot_has_main_app=True, bot_forum_view=True, bot_forum_sidebar=True
    ))

    assert bot.can_join_groups is True and bot.can_read_all_group_messages is True
    assert bot.supports_inline_queries is True and bot.inline_query_placeholder == "Search…"
    assert bot.needs_inline_query_location is True and bot.has_main_web_app is True
    assert bot.has_topics is True and bot.has_topic_sidebar is True


def test_a_bot_with_default_settings():
    bot = parse_user(raw.types.User(id=50, bot=True, bot_info_version=1, first_name="B", bot_nochats=True))

    assert bot.can_join_groups is False and bot.can_read_all_group_messages is False
    assert bot.supports_inline_queries is False and bot.inline_query_placeholder is None
    assert bot.needs_inline_query_location is False and bot.has_main_web_app is False
    assert bot.has_topic_sidebar is False


def test_an_empty_inline_placeholder_still_means_inline_mode():
    # As TDLib: the default placeholder is sent as an empty one
    bot = parse_user(raw.types.User(id=50, bot=True, bot_info_version=1, first_name="B", bot_inline_placeholder=""))

    assert bot.supports_inline_queries is True and bot.inline_query_placeholder is None


def test_users_have_no_bot_settings():
    user = parse_user(raw.types.User(id=7, first_name="A"))

    assert user.can_join_groups is None and user.supports_inline_queries is None
    assert user.inline_query_placeholder is None and user.has_topic_sidebar is None


def bot_invite_message(users):
    return parse_message(raw.types.MessageService(
        id=1, peer_id=raw.types.PeerUser(user_id=50), from_id=raw.types.PeerUser(user_id=50), date=1,
        action=raw.types.MessageActionBotInvite(inviter_id=7)
    ), users=users)


def test_an_invitation_by_the_owner_of_the_bot_is_a_bot_allowed_message():
    message = bot_invite_message([RAW_BOT, RAW_USER])

    assert message.service == enums.MessageServiceType.BOT_ALLOWED
    assert message.bot_allowed.inviter.id == 7 and message.bot_allowed.inviter.first_name == "A"


def test_an_invitation_by_an_owner_not_sent_along_is_known_by_id():
    message = bot_invite_message([RAW_BOT])

    assert message.bot_allowed.inviter.id == 7 and message.bot_allowed.inviter.first_name is None


def collapsed_quote_of_blocks():
    return raw.types.PageBlockBlockquoteBlocks(collapsed=True, blocks=[
        raw.types.PageBlockParagraph(text=plain("first")),
        raw.types.PageBlockList(items=[raw.types.PageListItemText(text=plain("item"))]),
    ], caption=plain("Author"))


def test_received_expandable_quote_of_blocks():
    rich = parse_rich_message(raw.types.RichMessage(blocks=[collapsed_quote_of_blocks()], photos=[], documents=[]))

    [quote] = rich.blocks
    assert isinstance(quote, types.PageBlockExpandableBlockQuote)
    paragraph, bullets = quote.blocks
    assert paragraph.text.text == "first" and isinstance(bullets, types.PageBlockList)
    assert quote.text is None and quote.credit.text == "Author"


def test_received_expandable_quote_of_a_text_has_it_as_its_block():
    rich = parse_rich_message(raw.types.RichMessage(blocks=[
        raw.types.PageBlockBlockquote(collapsed=True, text=plain("long"), caption=raw.types.TextEmpty()),
    ], photos=[], documents=[]))

    [quote] = rich.blocks
    assert isinstance(quote, types.PageBlockExpandableBlockQuote) and quote.text.text == "long"
    [paragraph] = quote.blocks
    assert isinstance(paragraph, types.PageBlockParagraph) and paragraph.text.text == "long"


def test_a_quote_of_blocks_that_is_not_collapsed_stays_a_block_quote():
    rich = parse_rich_message(raw.types.RichMessage(blocks=[
        raw.types.PageBlockBlockquoteBlocks(blocks=[raw.types.PageBlockParagraph(text=plain("q"))],
                                            caption=raw.types.TextEmpty()),
    ], photos=[], documents=[]))

    [quote] = rich.blocks
    assert isinstance(quote, types.PageBlockBlockQuote)


def send_blocks(*blocks):
    client = rich_client()
    call(lambda: client.send_rich_message(7, types.InputRichMessage(types.RichMessageSourceBlocks(list(blocks)))))
    [request] = requests_of(client, raw.functions.messages.SendMessage)
    return request.rich_message.blocks


def test_send_expandable_quote_of_blocks():
    [quote] = send_blocks(types.InputPageBlockExpandableBlockQuote(blocks=[
        types.InputPageBlockParagraph("first"),
        types.InputPageBlockList([types.InputPageBlockListItem([types.InputPageBlockParagraph("item")])]),
    ], credit="Author"))

    assert same(quote, raw.types.PageBlockBlockquoteBlocks(collapsed=True, blocks=[
        raw.types.PageBlockParagraph(text=plain("first")),
        raw.types.PageBlockList(items=[
            raw.types.PageListItemBlocks(blocks=[raw.types.PageBlockParagraph(text=plain("item"))])
        ]),
    ], caption=plain("Author")))


def test_send_expandable_quote_of_a_text_as_before():
    # Positional text, as bots wrote it before Bot API 10.5
    [quote] = send_blocks(types.InputPageBlockExpandableBlockQuote("long", "Author"))

    assert same(quote, raw.types.PageBlockBlockquote(collapsed=True, text=plain("long"), caption=plain("Author")))


@pytest.mark.parametrize("arguments", [{}, {"text": "t", "blocks": [types.InputPageBlockParagraph("b")]}])
def test_expandable_quote_needs_either_text_or_blocks(arguments):
    with pytest.raises(ValueError):
        types.InputPageBlockExpandableBlockQuote(**arguments)


def test_a_copy_keeps_an_expandable_quote_of_blocks_collapsed():
    message = received_rich_message(
        raw.types.RichMessage(blocks=[collapsed_quote_of_blocks()], photos=[], documents=[]), outgoing=True
    )
    sent = answer_with_a_rich_copy(message)

    call(lambda: message.copy(7))

    [request] = sent
    [quote] = request.rich_message.blocks
    assert same(quote, collapsed_quote_of_blocks())
