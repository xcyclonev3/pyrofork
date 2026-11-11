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

"""Live location, checklist and suggested post methods of the Bot API, offline."""

import asyncio
from datetime import datetime, timezone

import pytest

from pyrogram import enums, raw, types, utils
from tests import test_layer_roundtrip
from tests.test_layer_roundtrip import call, roundtrip, empty_updates, PEERS, RAW_CHANNEL

CHANNEL = PEERS[-100123]
USER = PEERS[7]
RAW_USER = raw.types.User(id=7, access_hash=2, first_name="A")

CLIENTS = []


def offline_client(peers, respond):
    """test_layer_roundtrip.offline_client, remembering the client to close the event loop it created."""
    client = test_layer_roundtrip.offline_client(peers, respond)
    CLIENTS.append(client)
    return client


@pytest.fixture(autouse=True)
def close_client_loops():
    # Every Client sets a new event loop that asyncio.run() then leaves unclosed: close them, so that their
    # garbage collection doesn't emit unraisable exception warnings in later tests.
    yield
    while CLIENTS:
        loop = CLIENTS.pop().loop
        if not loop.is_running() and not loop.is_closed():
            loop.close()
    asyncio.set_event_loop(None)


def same(actual, expected):
    """Compare raw objects by their TL bytes: flags read back are False/[] instead of None."""
    return actual.write() == expected.write()


def nothing_sent(query):
    pytest.fail(f"Nothing should have been sent, not {type(query).__name__}")


MARKUP = types.InlineKeyboardMarkup([[types.InlineKeyboardButton("Open", callback_data="open")]])


def raw_markup():
    return roundtrip(call(lambda: MARKUP.write(None)))


INLINE_ID =raw.types.InputBotInlineMessageID(dc_id=2, id=5, access_hash=6)
INLINE_ID64 = raw.types.InputBotInlineMessageID64(dc_id=4, owner_id=777, id=8, access_hash=9)


def channel_edit(media, message_id=10):
    return empty_updates(updates=[raw.types.UpdateEditChannelMessage(
        message=raw.types.Message(
            id=message_id, peer_id=raw.types.PeerChannel(channel_id=123), date=1, message="", media=media
        ),
        pts=1, pts_count=1
    )], chats=[RAW_CHANNEL])


def private_edit(media, message_id=3):
    return empty_updates(updates=[raw.types.UpdateEditMessage(
        message=raw.types.Message(
            id=message_id, out=True, peer_id=raw.types.PeerUser(user_id=7), date=1, message="", media=media
        ),
        pts=1, pts_count=1
    )], users=[RAW_USER])


def business_edit(media, message_id=3):
    return empty_updates(updates=[raw.types.UpdateBotEditBusinessMessage(
        connection_id="biz",
        message=raw.types.Message(
            id=message_id, out=True, peer_id=raw.types.PeerUser(user_id=7), date=1, message="", media=media
        ),
        qts=1
    )], users=[RAW_USER])


def inline_client(respond):
    client = offline_client(PEERS, respond)

    async def dc_id():
        return 2  # the DC of INLINE_ID: the inline message is then edited through the client itself

    client.storage.dc_id = dc_id
    return client


class OtherDcSession:
    """The session of another DC, given by a fake get_session."""

    def __init__(self):
        self.dc_ids = []
        self.sent = []

    async def get_session(self, client, dc_id):
        self.dc_ids.append(dc_id)
        return self

    async def invoke(self, query, sleep_threshold=None):
        self.sent.append((roundtrip(query), sleep_threshold))
        return True


@pytest.fixture
def other_dc(monkeypatch):
    session = OtherDcSession()
    monkeypatch.setattr("pyrogram.methods.messages.raw_media_edit.get_session", session.get_session)
    return session


# edit_message_live_location -> messages.editMessage / messages.editInlineBotMessage with inputMediaGeoLive

LIVE_GEO = raw.types.MessageMediaGeoLive(
    geo=raw.types.GeoPoint(long=-0.1246, lat=51.5007, access_hash=1, accuracy_radius=25),
    heading=90, period=7200, proximity_notification_radius=500
)


def live_location(lat=51.5007, long=-0.1246, accuracy_radius=None, **kwargs):
    return raw.types.InputMediaGeoLive(
        geo_point=raw.types.InputGeoPoint(lat=lat, long=long, accuracy_radius=accuracy_radius), **kwargs
    )


def test_edit_message_live_location():
    client = offline_client(PEERS, lambda q: channel_edit(LIVE_GEO))
    message = call(lambda: client.edit_message_live_location(
        51.5007, -0.1246, chat_id=-100123, message_id=10, live_period=7200, horizontal_accuracy=24.2, heading=90,
        proximity_alert_radius=500, reply_markup=MARKUP
    ))

    [request] = client.sent
    assert same(request, raw.functions.messages.EditMessage(
        peer=CHANNEL, id=10,
        media=live_location(accuracy_radius=25, heading=90, period=7200, proximity_notification_radius=500),
        reply_markup=raw_markup()
    ))
    assert isinstance(message, types.Message) and message.id == 10
    assert message.chat.id == utils.get_channel_id(123)


def test_edit_message_live_location_sends_only_what_is_given():
    client = offline_client(PEERS, lambda q: private_edit(LIVE_GEO))
    message = call(lambda: client.edit_message_live_location(51.5007, -0.1246, chat_id=7, message_id=3))

    [request] = client.sent
    # No text, entities nor keyboard: only the location changes; the live period stays as it is
    assert same(request, raw.functions.messages.EditMessage(peer=USER, id=3, media=live_location()))
    assert not request.media.stopped and request.media.period is None
    assert message.id == 3 and message.chat.id == 7 and message.business_connection_id is None


@pytest.mark.parametrize("kwargs, expected", [
    # A radius in whole meters, rounded up
    ({"horizontal_accuracy": 0.4}, {"accuracy_radius": 1}),
    ({"horizontal_accuracy": 1500}, {"accuracy_radius": 1500}),
    # Like the Bot API: 0 is no accuracy, no heading and an unchanged live period
    ({"horizontal_accuracy": 0, "heading": 0, "live_period": 0}, {}),
    ({"horizontal_accuracy": -3.5}, {}),
    ({"live_period": 0x7FFFFFFF}, {"period": 0x7FFFFFFF}),
    # 0 disables proximity alerts, so it's sent
    ({"proximity_alert_radius": 0}, {"proximity_notification_radius": 0}),
])
def test_edit_message_live_location_values(kwargs, expected):
    client = offline_client(PEERS, lambda q: channel_edit(LIVE_GEO))
    call(lambda: client.edit_message_live_location(1.5, 2.5, chat_id=-100123, message_id=10, **kwargs))

    [request] = client.sent
    assert same(request.media, live_location(1.5, 2.5, **expected))


def test_edit_message_live_location_of_a_business_message():
    client = offline_client(PEERS, lambda q: business_edit(LIVE_GEO))
    message = call(lambda: client.edit_message_live_location(
        51.5007, -0.1246, chat_id=7, message_id=3, heading=180, business_connection_id="biz"
    ))

    [request] = client.sent
    assert same(request, raw.functions.InvokeWithBusinessConnection(
        connection_id="biz",
        query=raw.functions.messages.EditMessage(peer=USER, id=3, media=live_location(heading=180))
    ))
    assert message.id == 3 and message.business_connection_id == "biz"


def test_edit_message_live_location_of_an_inline_message():
    client = inline_client(lambda q: True)
    assert call(lambda: client.edit_message_live_location(
        51.5007, -0.1246, inline_message_id=utils.pack_inline_message_id(INLINE_ID), horizontal_accuracy=10,
        reply_markup=MARKUP
    )) is True

    [request] = client.sent
    assert same(request, raw.functions.messages.EditInlineBotMessage(
        id=INLINE_ID, media=live_location(accuracy_radius=10), reply_markup=raw_markup()
    ))


def test_edit_message_live_location_of_an_inline_message_on_another_dc(other_dc):
    client = offline_client(PEERS, nothing_sent)
    client.sleep_threshold = 42
    assert call(lambda: client.edit_message_live_location(
        1.5, 2.5, inline_message_id=utils.pack_inline_message_id(INLINE_ID64), live_period=900
    )) is True

    assert other_dc.dc_ids == [4]
    [(request, sleep_threshold)] = other_dc.sent
    assert same(request, raw.functions.messages.EditInlineBotMessage(
        id=INLINE_ID64, media=live_location(1.5, 2.5, period=900)
    ))
    assert sleep_threshold == 42 and client.sent == []


# stop_message_live_location -> the same, with a stopped inputMediaGeoLive and no location (like TDLib)

STOPPED = raw.types.InputMediaGeoLive(geo_point=raw.types.InputGeoPointEmpty(), stopped=True)


def test_stop_message_live_location():
    client = offline_client(PEERS, lambda q: channel_edit(LIVE_GEO))
    message = call(lambda: client.stop_message_live_location(-100123, 10))

    [request] = client.sent
    assert same(request, raw.functions.messages.EditMessage(peer=CHANNEL, id=10, media=STOPPED))
    assert isinstance(message, types.Message) and message.id == 10


def test_stop_message_live_location_with_a_keyboard_of_a_business_message():
    client = offline_client(PEERS, lambda q: business_edit(LIVE_GEO))
    message = call(lambda: client.stop_message_live_location(
        7, 3, reply_markup=MARKUP, business_connection_id="biz"
    ))

    [request] = client.sent
    assert same(request, raw.functions.InvokeWithBusinessConnection(
        connection_id="biz",
        query=raw.functions.messages.EditMessage(peer=USER, id=3, media=STOPPED, reply_markup=raw_markup())
    ))
    assert message.business_connection_id == "biz"


def test_stop_message_live_location_of_an_inline_message():
    client = inline_client(lambda q: True)
    assert call(lambda: client.stop_message_live_location(
        inline_message_id=utils.pack_inline_message_id(INLINE_ID), reply_markup=MARKUP
    )) is True

    [request] = client.sent
    assert same(request, raw.functions.messages.EditInlineBotMessage(
        id=INLINE_ID, media=STOPPED, reply_markup=raw_markup()
    ))


def test_stop_message_live_location_of_an_inline_message_on_another_dc(other_dc):
    client = offline_client(PEERS, nothing_sent)
    assert call(lambda: client.stop_message_live_location(
        inline_message_id=utils.pack_inline_message_id(INLINE_ID64)
    )) is True

    assert other_dc.dc_ids == [4]
    [(request, _)] = other_dc.sent
    assert same(request, raw.functions.messages.EditInlineBotMessage(id=INLINE_ID64, media=STOPPED))


INLINE_MESSAGE_ID = utils.pack_inline_message_id(INLINE_ID)


@pytest.mark.parametrize("method, args", [
    ("edit_message_live_location", (51.5007, -0.1246)),
    ("stop_message_live_location", ()),
])
@pytest.mark.parametrize("kwargs", [
    {},
    {"chat_id": -100123},
    {"message_id": 10},
    {"business_connection_id": "biz"},
    {"chat_id": -100123, "message_id": 10, "inline_message_id": INLINE_MESSAGE_ID},
    {"chat_id": -100123, "inline_message_id": INLINE_MESSAGE_ID},
    {"message_id": 10, "inline_message_id": INLINE_MESSAGE_ID},
    {"inline_message_id": INLINE_MESSAGE_ID, "business_connection_id": "biz"},
], ids=["nothing", "no message", "no chat", "business only", "both", "chat and inline", "message and inline",
        "business inline"])
def test_live_location_needs_one_message(other_dc, method, args, kwargs):
    client = offline_client(PEERS, nothing_sent)
    with pytest.raises(ValueError):
        call(lambda: getattr(client, method)(*args, **kwargs))

    assert client.sent == [] and other_dc.dc_ids == []


# edit_message_checklist -> messages.editMessage with inputMediaTodo

def text(value, *entities):
    return raw.types.TextWithEntities(text=value, entities=list(entities))


TODO_MEDIA = raw.types.MessageMediaToDo(
    todo=raw.types.TodoList(
        title=text("Groceries", raw.types.MessageEntityBold(offset=0, length=9)),
        list=[raw.types.TodoItem(id=1, title=text("Milk")), raw.types.TodoItem(id=2, title=text("Bread"))],
        others_can_append=True
    ),
    completions=[raw.types.TodoCompletion(id=2, completed_by=raw.types.PeerUser(user_id=7), date=5)]
)


def test_edit_message_checklist():
    client = offline_client(PEERS, lambda q: channel_edit(TODO_MEDIA))
    message = call(lambda: client.edit_message_checklist(
        -100123, 10, "**Groceries**", [types.InputTodoTask(title="Milk"), types.InputTodoTask(title="__Bread__")],
        can_append=True, can_complete=True, parse_mode=enums.ParseMode.MARKDOWN, reply_markup=MARKUP
    ))

    [request] = client.sent
    assert same(request, raw.functions.messages.EditMessage(
        peer=CHANNEL, id=10,
        media=raw.types.InputMediaTodo(todo=raw.types.TodoList(
            title=text("Groceries", raw.types.MessageEntityBold(offset=0, length=9)),
            list=[
                raw.types.TodoItem(id=1, title=text("Milk")),
                raw.types.TodoItem(id=2, title=text("Bread", raw.types.MessageEntityItalic(offset=0, length=5))),
            ],
            others_can_append=True, others_can_complete=True
        )),
        reply_markup=raw_markup()
    ))
    assert message.id == 10 and message.todo.title == "Groceries"
    assert [(task.id, task.title, task.is_completed) for task in message.todo.tasks] == [
        (1, "Milk", False), (2, "Bread", True)]


def test_edit_message_checklist_keeps_the_tasks_it_is_given():
    bold = types.MessageEntity(type=enums.MessageEntityType.BOLD, offset=0, length=4)
    tasks = [
        types.TodoTask(id=2, title="Milk", entities=[bold], is_completed=False),
        types.InputTodoTask(title="**Eggs**"),
        # Its title isn't markup, even without entities: it's sent as it is
        types.TodoTask(id=4, title="**Bread**", entities=[], is_completed=True),
        types.InputTodoTask(title="Jam", entities=[bold]),
    ]
    client = offline_client(PEERS, lambda q: channel_edit(TODO_MEDIA))
    call(lambda: client.edit_message_checklist(-100123, 10, "Groceries", tasks))

    [request] = client.sent
    # The tasks keep their identifiers, and the new ones come after the largest
    assert same(request.media, raw.types.InputMediaTodo(todo=raw.types.TodoList(
        title=text("Groceries"),
        list=[
            raw.types.TodoItem(id=2, title=text("Milk", raw.types.MessageEntityBold(offset=0, length=4))),
            raw.types.TodoItem(id=5, title=text("Eggs", raw.types.MessageEntityBold(offset=0, length=4))),
            raw.types.TodoItem(id=4, title=text("**Bread**")),
            raw.types.TodoItem(id=6, title=text("Jam", raw.types.MessageEntityBold(offset=0, length=4))),
        ]
    )))


def test_edit_message_checklist_with_tasks_of_a_generator():
    client = offline_client(PEERS, lambda q: channel_edit(TODO_MEDIA))
    call(lambda: client.edit_message_checklist(
        -100123, 10, "Groceries", (types.InputTodoTask(title=title) for title in ("Milk", "Bread"))
    ))

    [request] = client.sent
    assert [(item.id, item.title.text) for item in request.media.todo.list] == [(1, "Milk"), (2, "Bread")]


def test_edit_message_checklist_of_a_business_message():
    client = offline_client(PEERS, lambda q: business_edit(TODO_MEDIA))
    message = call(lambda: client.edit_message_checklist(
        7, 3, "Groceries", [types.InputTodoTask(title="Milk")], business_connection_id="biz"
    ))

    [request] = client.sent
    assert same(request, raw.functions.InvokeWithBusinessConnection(
        connection_id="biz",
        query=raw.functions.messages.EditMessage(
            peer=USER, id=3,
            media=raw.types.InputMediaTodo(todo=raw.types.TodoList(
                title=text("Groceries"), list=[raw.types.TodoItem(id=1, title=text("Milk"))]
            ))
        )
    ))
    assert message.id == 3 and message.business_connection_id == "biz" and message.todo.title == "Groceries"


# approve_suggested_post / decline_suggested_post -> messages.toggleSuggestedPostApproval

def test_approve_suggested_post():
    client = offline_client(PEERS, lambda q: empty_updates())
    assert call(lambda: client.approve_suggested_post(-100123, 10)) is True

    [request] = client.sent
    assert same(request, raw.functions.messages.ToggleSuggestedPostApproval(peer=CHANNEL, msg_id=10))
    assert not request.reject and request.schedule_date is None and request.reject_comment is None


def test_approve_suggested_post_with_a_send_date():
    send_date = datetime(2026, 11, 12, 9, 30, tzinfo=timezone.utc)
    client = offline_client(PEERS, lambda q: empty_updates())
    assert call(lambda: client.approve_suggested_post(-100123, 10, send_date=send_date)) is True

    [request] = client.sent
    assert same(request, raw.functions.messages.ToggleSuggestedPostApproval(
        peer=CHANNEL, msg_id=10, schedule_date=int(send_date.timestamp())
    ))
    assert not request.reject


@pytest.mark.parametrize("comment, reject_comment", [("Off topic", "Off topic"), (None, None), ("", None)])
def test_decline_suggested_post(comment, reject_comment):
    client = offline_client(PEERS, lambda q: empty_updates())
    assert call(lambda: client.decline_suggested_post(-100123, 10, comment)) is True

    [request] = client.sent
    assert same(request, raw.functions.messages.ToggleSuggestedPostApproval(
        peer=CHANNEL, msg_id=10, reject=True, reject_comment=reject_comment
    ))
    assert request.reject and request.schedule_date is None


def test_new_tasks_of_a_checklist_can_have_their_own_ids():
    from tests.test_layer_roundtrip import PEERS, call, empty_updates, offline_client

    client = offline_client(PEERS, lambda q: empty_updates())

    call(lambda: client.edit_message_checklist(
        7, 1, "t", [types.InputTodoTask(title="a", id=101), types.InputTodoTask(title="b")]
    ))
    call(lambda: client.send_todo(7, "t", [types.InputTodoTask(title="a", id=5), types.InputTodoTask(title="b")]))

    edit, send = client.sent
    # The task without an id comes after the largest id given, which the checklist didn't have
    assert [item.id for item in edit.media.todo.list] == [101, 102]
    assert [item.id for item in send.media.todo.list] == [5, 6]
