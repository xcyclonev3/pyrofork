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

"""Lists read page by page (dialogs, global searches, forum topics): an odd item at the end of a page must neither stop
the list nor make it endless, with the real Client.invoke and Session.invoke behind a fake Telegram."""

import asyncio
from io import BytesIO

import pytest

import pyrogram
from pyrogram import enums, errors, raw, types, utils
from pyrogram.raw.core import TLObject
from pyrogram.session import Session

AUTH_KEY = bytes(range(256))


def wire(obj):
    return TLObject.read(BytesIO(obj.write()))


def user(user_id, **kwargs):
    return raw.types.User(id=user_id, access_hash=user_id * 10, first_name=f"u{user_id}", **kwargs)


def group(chat_id):
    return raw.types.Chat(id=chat_id, title=f"g{chat_id}", photo=raw.types.ChatPhotoEmpty(), participants_count=1,
                          date=0, version=1)


def channel(channel_id, **kwargs):
    return raw.types.Channel(id=channel_id, access_hash=channel_id * 10, title=f"c{channel_id}",
                             photo=raw.types.ChatPhotoEmpty(), date=0, megagroup=True, **kwargs)


def message(peer, message_id, date):
    return raw.types.Message(id=message_id, peer_id=peer, date=date, message=f"m{message_id}")


def dialog(peer, top_message, pinned=None):
    return raw.types.Dialog(peer=peer, top_message=top_message, read_inbox_max_id=0, read_outbox_max_id=0,
                            unread_count=0, unread_mentions_count=0, unread_reactions_count=0,
                            unread_poll_votes_count=0, notify_settings=raw.types.PeerNotifySettings(), pinned=pinned)


class Telegram:
    """Behind Session.send: answers each request with the next page, and keeps the requests."""

    def __init__(self, *pages):
        self.pages = list(pages)
        self.requests = []

    async def send(self, query, *args, **kwargs):
        self.requests.append(query)

        if not self.pages:
            raise AssertionError(f"Unexpected request: {query}")

        page = self.pages.pop(0)

        if isinstance(page, Exception):
            raise page

        return wire(page)


def run(telegram, scenario):
    async def main():
        client = pyrogram.Client("lists", api_id=1, api_hash="x", in_memory=True)
        await client.storage.open()
        client.is_connected = True
        client.me = types.User(id=999, is_self=True)
        session = Session(client, 2, AUTH_KEY, False)
        session.is_started.set()
        session.send = telegram.send
        client.session = session

        try:
            return await scenario(client)
        finally:
            await client.storage.close()

    return asyncio.run(main())


def all_dialogs(telegram, limit=0):
    async def scenario(client):
        return [d async for d in client.get_dialogs(limit=limit)]

    return run(telegram, scenario)


# Dialogs


def test_a_last_dialog_without_its_top_message_does_not_stop_the_list():
    # The crash "'NoneType' object has no attribute 'id'": the top message of the last dialog didn't come along
    first = raw.types.messages.DialogsSlice(
        count=101,
        dialogs=[dialog(raw.types.PeerUser(user_id=i), i) for i in range(1, 101)],
        messages=[message(raw.types.PeerUser(user_id=i), i, 2000 - i) for i in range(1, 100)],
        chats=[], users=[user(i) for i in range(1, 101)]
    )
    second = raw.types.messages.DialogsSlice(
        count=101,
        dialogs=[dialog(raw.types.PeerChat(chat_id=300), 30)],
        messages=[message(raw.types.PeerChat(chat_id=300), 30, 900)],
        chats=[group(300)], users=[]
    )
    empty = raw.types.messages.DialogsSlice(count=101, dialogs=[], messages=[], chats=[], users=[])
    telegram = Telegram(first, second, empty)

    dialogs = all_dialogs(telegram)

    assert [d.chat.id for d in dialogs] == [*range(1, 101), -300]
    assert dialogs[99].top_message is None and dialogs[98].top_message.id == 99
    # The next page starts after the last dialog that had its message, without the pinned dialogs again
    request = telegram.requests[1]
    assert (request.offset_date, request.offset_id) == (2000 - 99, 99)
    assert request.offset_peer == raw.types.InputPeerUser(user_id=99, access_hash=990)
    assert not telegram.requests[0].exclude_pinned and request.exclude_pinned


@pytest.mark.parametrize("users", [[], [raw.types.UserEmpty(id=2)]], ids=["missing", "empty"])
def test_a_dialog_without_its_chat_is_left_out(users):
    page = raw.types.messages.Dialogs(
        dialogs=[dialog(raw.types.PeerUser(user_id=1), 10), dialog(raw.types.PeerUser(user_id=2), 20),
                 dialog(raw.types.PeerChannel(channel_id=4), 40)],
        messages=[message(raw.types.PeerUser(user_id=1), 10, 1000), message(raw.types.PeerUser(user_id=2), 20, 990),
                  message(raw.types.PeerChannel(channel_id=4), 40, 980)],
        chats=[], users=[user(1), *users]
    )
    telegram = Telegram(page)

    dialogs = all_dialogs(telegram)

    assert [d.chat.id for d in dialogs] == [1]
    # messages.Dialogs has all dialogs: nothing else is asked for
    assert len(telegram.requests) == 1


def test_a_top_message_that_cannot_be_read_leaves_the_dialog_without_it(monkeypatch):
    original = types.Message._parse

    async def failing(client, message, *args, **kwargs):
        if message.id == 20:
            raise KeyError("broken")

        return await original(client, message, *args, **kwargs)

    monkeypatch.setattr(types.Message, "_parse", staticmethod(failing))
    page = raw.types.messages.Dialogs(
        dialogs=[dialog(raw.types.PeerUser(user_id=1), 10), dialog(raw.types.PeerUser(user_id=2), 20)],
        messages=[message(raw.types.PeerUser(user_id=1), 10, 1000), message(raw.types.PeerUser(user_id=2), 20, 990)],
        chats=[], users=[user(1), user(2)]
    )

    dialogs = all_dialogs(Telegram(page))

    assert [(d.chat.id, d.top_message and d.top_message.id) for d in dialogs] == [(1, 10), (2, None)]


def test_a_short_page_does_not_end_the_list_but_an_empty_one_does():
    # Telegram can send fewer dialogs than asked for before the end: as TDLib, only an empty page ends the list
    def page(*user_ids):
        return raw.types.messages.DialogsSlice(
            count=500,
            dialogs=[dialog(raw.types.PeerUser(user_id=i), i) for i in user_ids],
            messages=[message(raw.types.PeerUser(user_id=i), i, 2000 - i) for i in user_ids],
            chats=[], users=[user(i) for i in user_ids]
        )

    telegram = Telegram(page(1), page(2), page())

    assert [d.chat.id for d in all_dialogs(telegram)] == [1, 2]
    assert len(telegram.requests) == 3


def test_dialogs_that_come_again_are_given_once_and_the_same_page_ends_the_list():
    def page():
        return raw.types.messages.DialogsSlice(
            count=500,
            dialogs=[dialog(raw.types.PeerUser(user_id=i), i) for i in range(1, 101)],
            messages=[message(raw.types.PeerUser(user_id=i), i, 2000 - i) for i in range(1, 101)],
            chats=[], users=[user(i) for i in range(1, 101)]
        )

    telegram = Telegram(page(), page(), page())

    dialogs = all_dialogs(telegram)

    assert [d.chat.id for d in dialogs] == list(range(1, 101))
    assert len(telegram.requests) == 2


def test_a_page_without_any_top_message_ends_the_list():
    page = raw.types.messages.DialogsSlice(
        count=500,
        dialogs=[dialog(raw.types.PeerUser(user_id=i), 0) for i in range(1, 101)],
        messages=[], chats=[], users=[user(i) for i in range(1, 101)]
    )
    telegram = Telegram(page)

    assert len(all_dialogs(telegram)) == 100 and len(telegram.requests) == 1


def test_the_limit_is_kept():
    page = raw.types.messages.DialogsSlice(
        count=500,
        dialogs=[dialog(raw.types.PeerUser(user_id=i), i) for i in range(1, 4)],
        messages=[message(raw.types.PeerUser(user_id=i), i, 2000 - i) for i in range(1, 4)],
        chats=[], users=[user(i) for i in range(1, 4)]
    )
    telegram = Telegram(page)

    assert [d.chat.id for d in all_dialogs(telegram, limit=2)] == [1, 2]
    assert telegram.requests[0].limit == 2


def test_the_offset_peer_of_a_min_peer_comes_from_the_storage():
    async def scenario(client):
        await client.fetch_peers([channel(5)])
        return await utils.get_offset_peer(
            client, raw.types.PeerChannel(channel_id=5), {}, {5: channel(5, min=True)}
        )

    assert run(Telegram(), scenario) == raw.types.InputPeerChannel(channel_id=5, access_hash=50)


def test_an_unknown_offset_peer_is_left_out():
    async def scenario(client):
        return await utils.get_offset_peer(client, raw.types.PeerUser(user_id=8), {}, {})

    # Telegram doesn't know the user without its access hash either
    assert run(Telegram(errors.PeerIdInvalid()), scenario) == raw.types.InputPeerEmpty()


# Folders


def folder(folder_id, include_peers, exclude_peers=(), pinned_peers=()):
    return raw.types.DialogFilter(
        id=folder_id, title=raw.types.TextWithEntities(text=f"f{folder_id}", entities=[]),
        pinned_peers=list(pinned_peers), include_peers=list(include_peers), exclude_peers=list(exclude_peers)
    )


class FolderTelegram(Telegram):
    """Answers messages.getDialogFilters with the folders, and messages.getPeerDialogs like Telegram: all the peers
    asked for, or CHANNEL_PRIVATE if one of them is a channel that can't be opened."""

    def __init__(self, folders, users=(), chats=(), private=()):
        super().__init__()
        self.folders = folders
        self.users = {u.id: u for u in users}
        self.chats = {c.id: c for c in chats}
        self.private = set(private)

    async def send(self, query, *args, **kwargs):
        self.requests.append(query)

        if isinstance(query, raw.functions.messages.GetDialogFilters):
            return wire(raw.types.messages.DialogFilters(filters=self.folders))

        assert isinstance(query, raw.functions.messages.GetPeerDialogs), query
        peers = [p.peer for p in query.peers]

        if any(isinstance(p, raw.types.InputPeerChannel) and p.channel_id in self.private for p in peers):
            raise errors.ChannelPrivate()

        users, chats = [], []

        for p in peers:
            if isinstance(p, raw.types.InputPeerSelf):
                users.append(user(999, is_self=True))
            elif isinstance(p, raw.types.InputPeerUser) and p.user_id in self.users:
                users.append(self.users[p.user_id])
            elif isinstance(p, raw.types.InputPeerChat) and p.chat_id in self.chats:
                chats.append(self.chats[p.chat_id])
            elif isinstance(p, raw.types.InputPeerChannel) and p.channel_id in self.chats:
                chats.append(self.chats[p.channel_id])

        return wire(raw.types.messages.PeerDialogs(dialogs=[], messages=[], chats=chats, users=users,
                                                   state=raw.types.updates.State(pts=1, qts=1, date=1, seq=1,
                                                                                 unread_count=0)))


def get_folders(telegram):
    async def scenario(client):
        return await client.get_folders()

    return run(telegram, scenario)


def test_saved_messages_in_a_folder_is_its_chat():
    telegram = FolderTelegram(
        [folder(2, [raw.types.InputPeerSelf(), raw.types.InputPeerUser(user_id=1, access_hash=10)])],
        users=[user(1)]
    )

    [found] = get_folders(telegram)

    assert [c.id for c in found.included_chats] == [999, 1]


def test_a_chat_that_cannot_be_opened_leaves_out_only_itself():
    peers = [raw.types.InputPeerChannel(channel_id=i, access_hash=i * 10) for i in range(1, 9)]
    telegram = FolderTelegram([folder(2, peers)], chats=[channel(i) for i in range(1, 9)], private=[5])

    [found] = get_folders(telegram)

    assert [c.id for c in found.included_chats] == [utils.get_channel_id(i) for i in (1, 2, 3, 4, 6, 7, 8)]
    # Asked for in halves, not one by one: 1 for the folders, 1 for all, then 2 + 2 + 2
    assert len(telegram.requests) == 8


def test_a_folder_without_its_chats_and_with_a_new_color_is_still_read():
    raw_folder = folder(2, [raw.types.InputPeerUser(user_id=1, access_hash=10),
                            raw.types.InputPeerUser(user_id=2, access_hash=20)])
    raw_folder.color = 99
    telegram = FolderTelegram([raw_folder, raw.types.DialogFilterDefault()], users=[user(1), raw.types.UserEmpty(id=2)])

    [found] = get_folders(telegram)

    assert [c.id for c in found.included_chats] == [1]
    assert found.color == enums.FolderColor.NO_COLOR


# Global searches


def search_page(messages, next_rate=None, slice_=True, chats=(), users=()):
    if slice_:
        return raw.types.messages.MessagesSlice(count=1000, messages=messages, chats=list(chats), users=list(users),
                                                topics=[], next_rate=next_rate)

    return raw.types.messages.Messages(messages=messages, chats=list(chats), users=list(users), topics=[])


def full_page(start, empty_last=False, next_rate=None):
    messages = [message(raw.types.PeerChannel(channel_id=5), i, 5000 - i) for i in range(start, start + 100)]

    if empty_last:
        messages[-1] = raw.types.MessageEmpty(id=start + 99)

    return search_page(messages, next_rate=next_rate, chats=[channel(5)])


def test_a_global_search_goes_on_after_an_empty_last_message_with_the_next_rate():
    telegram = Telegram(full_page(1, empty_last=True, next_rate=777), search_page([], slice_=False))

    async def scenario(client):
        return [m async for m in client.search_global("x")]

    found = run(telegram, scenario)

    assert len(found) == 100 and found[-1].empty
    request = telegram.requests[1]
    # The rate Telegram asks for, and the last message that isn't empty
    assert (request.offset_rate, request.offset_id) == (777, 99)
    assert request.offset_peer == raw.types.InputPeerChannel(channel_id=5, access_hash=50)


def test_global_search_results_all_at_once_end_the_search():
    telegram = Telegram(search_page([message(raw.types.PeerChannel(channel_id=5), 1, 1)], slice_=False,
                                    chats=[channel(5)]))

    async def scenario(client):
        return [m async for m in client.search_global("x")]

    assert len(run(telegram, scenario)) == 1 and len(telegram.requests) == 1


def test_a_hashtag_search_reads_more_than_one_page():
    # The second page used to fail: the offset date of the first was an int given again to datetime_to_timestamp
    telegram = Telegram(full_page(1), full_page(101), search_page([]))

    async def scenario(client):
        return [m async for m in client.search_global_hashtag_messages("#x")]

    found = run(telegram, scenario)

    assert [m.id for m in found] == list(range(1, 201))
    # Without next_rate, the date of the last message stands in for it
    assert (telegram.requests[1].offset_rate, telegram.requests[1].offset_id) == (5000 - 100, 100)
    assert len(telegram.requests) == 3


def test_the_same_search_page_again_ends_the_search():
    telegram = Telegram(full_page(1, next_rate=9), full_page(1, next_rate=9), full_page(1, next_rate=9))

    async def scenario(client):
        return [m async for m in client.search_global("x")]

    assert len(run(telegram, scenario)) == 200 and len(telegram.requests) == 2


# Forum topics


def topic(topic_id, top_message, date=1):
    return raw.types.ForumTopic(
        id=topic_id, date=date, peer=raw.types.PeerChannel(channel_id=5), title=f"t{topic_id}", icon_color=1,
        top_message=top_message, read_inbox_max_id=0, read_outbox_max_id=0, unread_count=0, unread_mentions_count=0,
        unread_reactions_count=0, unread_poll_votes_count=0, from_id=raw.types.PeerUser(user_id=1),
        notify_settings=raw.types.PeerNotifySettings()
    )


def topics_page(topics, messages=(), by_creation=None):
    return raw.types.messages.ForumTopics(count=500, topics=topics, messages=list(messages), chats=[channel(5)],
                                          users=[], pts=1, order_by_create_date=by_creation)


def test_a_deleted_topic_at_the_end_of_a_page_does_not_stop_the_topics():
    first = topics_page(
        [topic(i, i * 10) for i in range(2, 101)] + [raw.types.ForumTopicDeleted(id=101)],
        messages=[message(raw.types.PeerChannel(channel_id=5), 1000, 4321)]
    )
    telegram = Telegram(first, topics_page([]))

    async def scenario(client):
        await client.fetch_peers([channel(5)])
        return [t async for t in client.get_forum_topics(utils.get_channel_id(5))]

    found = run(telegram, scenario)

    assert len(found) == 100
    request = telegram.requests[1]
    # As TDLib: the last topic that isn't deleted, with the date of its last message
    assert (request.offset_date, request.offset_id, request.offset_topic) == (4321, 1000, 100)


def test_topics_in_order_of_creation_go_on_from_the_creation_date():
    first = topics_page([topic(i, i * 10, date=i) for i in range(2, 102)],
                        messages=[message(raw.types.PeerChannel(channel_id=5), 1010, 4321)], by_creation=True)
    telegram = Telegram(first, topics_page([]))

    async def scenario(client):
        await client.fetch_peers([channel(5)])
        return [t async for t in client.get_forum_topics(utils.get_channel_id(5))]

    run(telegram, scenario)

    request = telegram.requests[1]
    assert (request.offset_date, request.offset_id, request.offset_topic) == (101, 1010, 101)


# Users Telegram doesn't send along


def test_a_member_update_without_its_users_still_reaches_handlers():
    # A user missing from the users of an update used to raise KeyError, losing the update
    client = pyrogram.Client("lists", api_id=1, api_hash="x", in_memory=True)
    update = wire(raw.types.UpdateChannelParticipant(
        channel_id=5, date=1, actor_id=8, user_id=9, qts=1,
        new_participant=raw.types.ChannelParticipant(user_id=9, date=1)
    ))

    parsed, _ = asyncio.run(client.dispatcher.update_parsers[type(update)](update, {}, {5: wire(channel(5))}))

    # Known by id, which is what bound methods and filters need
    assert parsed.chat.id == utils.get_channel_id(5) and parsed.from_user.id == 8
    assert parsed.new_chat_member.user.id == 9


def test_new_members_that_did_not_come_along_are_known_by_id():
    client = pyrogram.Client("lists", api_id=1, api_hash="x", in_memory=True)
    service = wire(raw.types.MessageService(
        id=1, peer_id=raw.types.PeerChat(chat_id=3), from_id=raw.types.PeerUser(user_id=1), date=1,
        action=raw.types.MessageActionChatAddUser(users=[1, 2])
    ))

    message = asyncio.run(types.Message._parse(client, service, {1: wire(user(1))}, {3: wire(group(3))}, replies=0))

    # filters.new_chat_members still matches, as for every member who came along
    assert [u.id for u in message.new_chat_members] == [1, 2] and message.new_chat_members[1].first_name is None


def test_a_sender_who_did_not_come_along_is_known_by_id_and_does_not_lose_the_message():
    # Message._parse failed with KeyError when the sender (e.g. one who joined by link) didn't come along
    client = pyrogram.Client("lists", api_id=1, api_hash="x", in_memory=True)
    service = wire(raw.types.MessageService(
        id=1, peer_id=raw.types.PeerChannel(channel_id=5), from_id=raw.types.PeerUser(user_id=99), date=1,
        action=raw.types.MessageActionChatJoinedByLink(inviter_id=1)
    ))

    message = asyncio.run(types.Message._parse(client, service, {}, {}, replies=0))

    assert message.from_user.id == 99 and message.sender_chat is None
    assert message.chat.id == utils.get_channel_id(5)


def test_a_channel_post_keeps_its_sender_chat():
    client = pyrogram.Client("lists", api_id=1, api_hash="x", in_memory=True)
    post = wire(message(raw.types.PeerChannel(channel_id=5), 1, 1))
    post.from_id = raw.types.PeerChannel(channel_id=5)

    parsed = asyncio.run(types.Message._parse(client, post, {}, {5: wire(channel(5))}, replies=0))

    assert parsed.from_user is None and parsed.sender_chat.id == utils.get_channel_id(5)
