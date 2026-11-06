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

"""Messages that Telegram answers empty for (deleted, or out of reach) keep the chat they belong to.

Like the Bot API's InaccessibleMessage: their bound methods need it, they used to fail with "'NoneType' object has no
attribute 'id'". Methods that need more of such a message say what is missing.
"""

import asyncio
from io import BytesIO

import pytest

import pyrogram
from pyrogram import enums, raw, types, utils
from pyrogram.raw.core import TLObject


def wire(obj):
    """As read from the network (absent vectors are empty lists, not None)."""
    return TLObject.read(BytesIO(obj.write()))


CHANNEL_ID = 123
CHAT_ID = utils.get_channel_id(CHANNEL_ID)
OTHER_ID = 456
USER_ID = 7
RAW_CHANNEL = wire(raw.types.Channel(
    id=CHANNEL_ID, access_hash=1, title="group", photo=raw.types.ChatPhotoEmpty(), date=0, megagroup=True
))
RAW_OTHER = wire(raw.types.Channel(
    id=OTHER_ID, access_hash=3, title="other", photo=raw.types.ChatPhotoEmpty(), date=0, broadcast=True
))
RAW_USER = wire(raw.types.User(id=USER_ID, access_hash=2, first_name="u"))
IN_CHANNEL = raw.types.PeerChannel(channel_id=CHANNEL_ID)
DELETED = 5


def message(message_id, reply_to=None, media=None):
    return raw.types.Message(
        id=message_id, peer_id=IN_CHANNEL, date=1, message=f"m{message_id}", reply_to=reply_to, media=media
    )


def answer(*messages):
    return wire(raw.types.messages.ChannelMessages(
        pts=1, count=len(messages), messages=list(messages), topics=[], chats=[RAW_CHANNEL, RAW_OTHER], users=[RAW_USER]
    ))


def run(scenario, read):
    """`scenario(client)` with every read of messages answered by `read(query)`. -> what the scenario returned."""

    async def main():
        client = pyrogram.Client("empty", api_id=1, api_hash="x", in_memory=True)
        await client.storage.open()
        await client.storage.user_id(999)
        client.is_connected = True
        client.me = types.User(id=999, is_self=True)
        await client.fetch_peers([RAW_CHANNEL, RAW_OTHER, RAW_USER])

        async def invoke(query, *args, **kwargs):
            assert isinstance(query, (raw.functions.channels.GetMessages, raw.functions.messages.GetMessages))
            return read(query)

        client.invoke = invoke
        try:
            return await scenario(client)
        finally:
            await client.storage.close()

    return asyncio.run(main())


def from_update(client, raw_message):
    update = raw.types.UpdateNewChannelMessage(message=wire(raw_message), pts=1, pts_count=1)
    return client.dispatcher.update_parsers[type(update)](update, {USER_ID: RAW_USER}, {
        CHANNEL_ID: RAW_CHANNEL, OTHER_ID: RAW_OTHER
    })


def test_a_message_read_by_id_keeps_its_chat_in_a_channel():
    deleted = []

    async def scenario(client):
        async def delete_messages(chat_id, message_ids, **kwargs):
            deleted.append((chat_id, message_ids))

        client.delete_messages = delete_messages
        found = await client.get_messages(CHAT_ID, DELETED)
        await found.delete()  # Used to fail: no chat
        return found

    found = run(scenario, lambda query: answer(raw.types.MessageEmpty(id=DELETED)))

    assert found.empty and found.id == DELETED
    assert (found.chat.id, found.chat.title, found.chat.type) == (CHAT_ID, "group", enums.ChatType.SUPERGROUP)
    assert deleted == [(CHAT_ID, DELETED)]


@pytest.mark.parametrize("telegram_answer", [
    raw.types.MessageEmpty(id=DELETED),
    # Outside channels the id is found in all chats: one of another chat isn't in this one
    raw.types.Message(id=DELETED, peer_id=raw.types.PeerUser(user_id=8), date=1, message="elsewhere"),
])
def test_a_message_read_by_id_keeps_its_chat_in_a_private_chat(telegram_answer):
    def read(query):
        assert isinstance(query, raw.functions.messages.GetMessages)
        return wire(raw.types.messages.Messages(messages=[telegram_answer], topics=[], chats=[], users=[RAW_USER]))

    found = run(lambda client: client.get_messages(USER_ID, DELETED), read)

    assert found.empty and found.id == DELETED
    assert (found.chat.id, found.chat.type, found.chat.first_name) == (USER_ID, enums.ChatType.PRIVATE, "u")


@pytest.mark.parametrize("reply_to, chat_id", [
    (raw.types.MessageReplyHeader(reply_to_msg_id=DELETED), CHAT_ID),
    # A reply to a message of another chat: the replied message is one of that chat
    (raw.types.MessageReplyHeader(reply_to_msg_id=DELETED, reply_to_peer_id=raw.types.PeerChannel(channel_id=OTHER_ID)),
     utils.get_channel_id(OTHER_ID)),
])
def test_a_reply_to_a_deleted_message_keeps_the_chat_of_the_replied_message(reply_to, chat_id):
    async def scenario(client):
        parsed, _ = await from_update(client, message(10, reply_to))
        return parsed

    parsed = run(scenario, lambda query: answer(raw.types.MessageEmpty(id=DELETED)))

    assert parsed.reply_to_message.empty and parsed.reply_to_message.chat.id == chat_id


def test_replies_read_with_many_messages_keep_their_chat():
    def read(query):
        if isinstance(query.id[0], raw.types.InputMessageID):
            return answer(message(10, raw.types.MessageReplyHeader(reply_to_msg_id=DELETED)))

        return answer(raw.types.MessageEmpty(id=DELETED))  # The replied message

    found = run(lambda client: client.get_messages(CHAT_ID, [10]), read)

    assert found[0].reply_to_message.empty and found[0].reply_to_message.chat.id == CHAT_ID


def test_a_deleted_pinned_message_keeps_its_id_and_chat():
    pin = raw.types.MessageService(
        id=11, peer_id=IN_CHANNEL, date=1, action=raw.types.MessageActionPinMessage(),
        reply_to=raw.types.MessageReplyHeader(reply_to_msg_id=9)
    )

    async def scenario(client):
        parsed, _ = await from_update(client, pin)
        return parsed

    parsed = run(scenario, lambda query: answer(raw.types.MessageEmpty(id=11)))

    assert parsed.service == enums.MessageServiceType.PINNED_MESSAGE
    assert parsed.pinned_message.empty and parsed.pinned_message.id == 9 and parsed.pinned_message.chat.id == CHAT_ID


@pytest.mark.parametrize("reply_to, reply_to_message_id", [
    (raw.types.MessageReplyHeader(reply_to_msg_id=DELETED), DELETED),
    (None, None),  # Used to fail with "'NoneType' object has no attribute 'reply_to_msg_id'"
])
def test_a_to_do_completion_says_its_service_type(reply_to, reply_to_message_id):
    done = raw.types.MessageService(
        id=12, peer_id=IN_CHANNEL, date=1, reply_to=reply_to,
        action=raw.types.MessageActionTodoCompletions(completed=[1], incompleted=[])
    )

    async def scenario(client):
        parsed, _ = await from_update(client, done)
        return parsed

    parsed = run(scenario, lambda query: answer(raw.types.MessageEmpty(id=DELETED)))

    assert parsed.service == enums.MessageServiceType.TODO_TASKS_COMPLETION  # Was set as service_type, never read
    assert parsed.reply_to_message_id == reply_to_message_id
    assert parsed.reply_to_message.empty and parsed.reply_to_message.chat.id == CHAT_ID


@pytest.mark.parametrize("call, missing", [
    (lambda client: client.vote_poll(CHAT_ID, DELETED, 0), "poll"),
    (lambda client: client.stop_poll(CHAT_ID, DELETED), "poll"),
    (lambda client: client.add_task_to_todo(CHAT_ID, DELETED, [types.InputTodoTask(title="t")]), "to-do list"),
])
def test_methods_needing_the_content_of_a_deleted_message_say_what_is_missing(call, missing):
    # Used to fail with "'NoneType' object has no attribute ..."
    with pytest.raises(ValueError, match=f"The message has no {missing}"):
        run(call, lambda query: answer(raw.types.MessageEmpty(id=DELETED)))
