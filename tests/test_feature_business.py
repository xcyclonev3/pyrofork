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

"""Offline tests for the business account methods of the Bot API: reading messages, the name, username, bio and
profile photo, the gift settings and deleting gifts of a managed business account (Layer 233).

The requests are those TDLib sends for the Bot API: wrapped in invokeWithBusinessConnection, except the upload of
a profile photo, which the bot makes itself for the business account."""

import asyncio
import io
import os

import pytest

import pyrogram
from pyrogram import errors, raw, types
from pyrogram.raw.core import TLObject
from tests.test_layer_roundtrip import offline_client, call, roundtrip, empty_updates, PEERS, USER, CHANNEL

CONNECTION = "connection-1"
# The business account, known to the bot as PEERS[7]
RAW_BUSINESS_USER = raw.types.User(id=7, first_name="Jane", access_hash=2)
BUSINESS_USER = raw.types.InputUser(user_id=7, access_hash=2)
RAW_CONNECTION = empty_updates(
    updates=[raw.types.UpdateBotBusinessConnect(
        connection=raw.types.BotBusinessConnection(connection_id=CONNECTION, user_id=7, dc_id=2, date=0), qts=1
    )],
    users=[RAW_BUSINESS_USER]
)
GET_CONNECTION = raw.functions.account.GetBotBusinessConnection(connection_id=CONNECTION)
RAW_PHOTO = raw.types.photos.Photo(photo=raw.types.PhotoEmpty(id=0), users=[RAW_BUSINESS_USER])
AFFECTED_MESSAGES = raw.types.messages.AffectedMessages(pts=3, pts_count=1)


def through_connection(query):
    return raw.functions.InvokeWithBusinessConnection(connection_id=CONNECTION, query=query)


def assert_sent(client, *requests):
    """The requests sent are exactly the ones expected, business connection wrapper included."""
    assert [request.write() for request in client.sent] == [request.write() for request in requests]


def fake_uploads(client):
    saved = []

    async def save_file(path, *args, **kwargs):
        if path is None:
            return None  # like Client.save_file
        saved.append(path)
        return raw.types.InputFile(id=len(saved), parts=1, name=os.path.basename(getattr(path, "name", path)),
                                   md5_checksum="")

    client.save_file = save_file
    return saved


def uploaded(file_id, name):
    return raw.types.InputFile(id=file_id, parts=1, name=name, md5_checksum="")


# Reading messages

def test_read_business_message():
    client = offline_client(PEERS, lambda q: AFFECTED_MESSAGES)
    assert call(lambda: client.read_business_message(CONNECTION, 7, 42)) is True
    assert_sent(client, through_connection(raw.functions.messages.ReadHistory(peer=USER, max_id=42)))


@pytest.mark.parametrize("chat_id, message_id", [
    (7, 0),  # a max_id of 0 would mark the whole chat as read
    (7, -1),
    (-100123, 42),  # business connections manage private chats only
    (-45, 42),
    ("me", 42),
])
def test_read_business_message_invalid(chat_id, message_id):
    client = offline_client(PEERS, lambda q: AFFECTED_MESSAGES)
    with pytest.raises(ValueError):
        call(lambda: client.read_business_message(CONNECTION, chat_id, message_id))
    assert client.sent == []


# Name, username and bio

@pytest.mark.parametrize("last_name, sent_last_name", [("Doe", "Doe"), (None, ""), ("", "")])
def test_set_business_account_name(last_name, sent_last_name):
    client = offline_client(PEERS, lambda q: RAW_BUSINESS_USER)
    assert call(lambda: client.set_business_account_name(CONNECTION, "Jane", last_name)) is True

    # Both names are always sent, as the Bot API does: no last name given removes it
    assert_sent(client, through_connection(
        raw.functions.account.UpdateProfile(first_name="Jane", last_name=sent_last_name)
    ))
    assert client.sent[0].query.about is None


@pytest.mark.parametrize("first_name", ["", "   ", None])
def test_set_business_account_name_needs_a_first_name(first_name):
    client = offline_client(PEERS, lambda q: RAW_BUSINESS_USER)
    with pytest.raises(ValueError):
        call(lambda: client.set_business_account_name(CONNECTION, first_name, "Doe"))
    assert client.sent == []


@pytest.mark.parametrize("username, sent_username", [("jane_shop", "jane_shop"), (None, ""), ("", "")])
def test_set_business_account_username(username, sent_username):
    client = offline_client(PEERS, lambda q: RAW_BUSINESS_USER)
    assert call(lambda: client.set_business_account_username(CONNECTION, username)) is True
    assert_sent(client, through_connection(raw.functions.account.UpdateUsername(username=sent_username)))


@pytest.mark.parametrize("bio, sent_bio", [("Open from 9 to 18", "Open from 9 to 18"), (None, ""), ("", "")])
def test_set_business_account_bio(bio, sent_bio):
    client = offline_client(PEERS, lambda q: RAW_BUSINESS_USER)
    assert call(lambda: client.set_business_account_bio(CONNECTION, bio)) is True

    # Only the bio: the names stay as they are
    assert_sent(client, through_connection(raw.functions.account.UpdateProfile(about=sent_bio)))
    query = client.sent[0].query
    assert query.first_name is None and query.last_name is None


# Profile photo

@pytest.fixture
def media(tmp_path):
    photo, video = tmp_path / "photo.jpg", tmp_path / "video.mp4"
    photo.write_bytes(b"jpeg")
    video.write_bytes(b"mp4")
    return str(photo), str(video)


def photo_respond(query):
    if isinstance(query, raw.functions.account.GetBotBusinessConnection):
        return RAW_CONNECTION
    return RAW_PHOTO


@pytest.mark.parametrize("is_public", [None, False, True])
def test_set_business_account_profile_photo(media, is_public):
    photo, _ = media
    client = offline_client(PEERS, photo_respond)
    saved = fake_uploads(client)
    assert call(lambda: client.set_business_account_profile_photo(CONNECTION, photo=photo, is_public=is_public)) is True

    assert saved == [photo]
    # Not through the connection: the bot uploads the photo and names the business account, as TDLib does
    assert_sent(
        client,
        GET_CONNECTION,
        raw.functions.photos.UploadProfilePhoto(bot=BUSINESS_USER, file=uploaded(1, "photo.jpg"), fallback=is_public)
    )


@pytest.mark.parametrize("video_start_ts", [None, 0.0, 1.5])
def test_set_business_account_animated_profile_photo(media, video_start_ts):
    _, video = media
    client = offline_client(PEERS, photo_respond)
    saved = fake_uploads(client)
    assert call(lambda: client.set_business_account_profile_photo(
        CONNECTION, video=video, video_start_ts=video_start_ts, is_public=True)) is True

    assert saved == [video]
    assert_sent(
        client,
        GET_CONNECTION,
        raw.functions.photos.UploadProfilePhoto(
            bot=BUSINESS_USER, video=uploaded(1, "video.mp4"), video_start_ts=video_start_ts, fallback=True
        )
    )
    assert client.sent[1].file is None


def test_set_business_account_profile_photo_from_memory():
    photo = io.BytesIO(b"jpeg")
    photo.name = "photo.jpg"
    client = offline_client(PEERS, photo_respond)
    saved = fake_uploads(client)
    assert call(lambda: client.set_business_account_profile_photo(CONNECTION, photo=photo)) is True

    assert saved == [photo]
    assert_sent(
        client,
        GET_CONNECTION,
        raw.functions.photos.UploadProfilePhoto(bot=BUSINESS_USER, file=uploaded(1, "photo.jpg"))
    )


@pytest.mark.parametrize("make_kwargs", [
    lambda photo, video: {},
    lambda photo, video: {"photo": photo, "video": video},
    lambda photo, video: {"photo": photo, "video_start_ts": 1.0},
    lambda photo, video: {"video": video, "video_start_ts": -1.0},
    # Profile photos can't be reused: no file ids or URLs, and no missing files
    lambda photo, video: {"photo": "AgACAgIAAxkBAAEB"},
    lambda photo, video: {"photo": "https://example.org/photo.jpg"},
    lambda photo, video: {"video": video + ".missing"},
], ids=["nothing", "both", "start_ts_with_photo", "negative_start_ts", "file_id", "url", "missing_file"])
def test_set_business_account_profile_photo_invalid(media, make_kwargs):
    client = offline_client(PEERS, photo_respond)
    saved = fake_uploads(client)
    with pytest.raises(ValueError):
        call(lambda: client.set_business_account_profile_photo(CONNECTION, **make_kwargs(*media)))
    assert saved == [] and client.sent == []  # nothing uploaded


def refuse(query):
    raise errors.BusinessConnectionInvalid()


@pytest.mark.parametrize("respond, error", [
    (lambda q: empty_updates(), ValueError),
    (refuse, errors.BusinessConnectionInvalid),
], ids=["not_found", "invalid"])
def test_set_business_account_profile_photo_needs_the_connection(media, respond, error):
    client = offline_client(PEERS, respond)
    saved = fake_uploads(client)
    with pytest.raises(error):
        call(lambda: client.set_business_account_profile_photo(CONNECTION, photo=media[0]))
    assert saved == []  # nothing uploaded
    assert_sent(client, GET_CONNECTION)


@pytest.mark.parametrize("is_public", [None, True])
def test_remove_business_account_profile_photo(is_public):
    client = offline_client(PEERS, lambda q: RAW_PHOTO)
    assert call(lambda: client.remove_business_account_profile_photo(CONNECTION, is_public)) is True
    assert_sent(client, through_connection(
        raw.functions.photos.UpdateProfilePhoto(id=raw.types.InputPhotoEmpty(), fallback=is_public)
    ))


# Gift settings

GIFT_TYPES = ["unlimited_gifts", "limited_gifts", "unique_gifts", "premium_subscription", "gifts_from_channels"]
DISALLOWED = ["disallow_unlimited_stargifts", "disallow_limited_stargifts", "disallow_unique_stargifts",
              "disallow_premium_gifts", "disallow_stargifts_from_channels"]


def test_accepted_gift_types_accept_everything_by_default():
    accepted = types.AcceptedGiftTypes()
    assert all(getattr(accepted, name) is True for name in GIFT_TYPES)
    # Nothing refused: the settings are left out, as Telegram and TDLib do, and None is the default
    assert accepted.write() is None
    assert types.AcceptedGiftTypes(**{name: None for name in GIFT_TYPES}).write() is None
    assert types.AcceptedGiftTypes._parse(None) == accepted


@pytest.mark.parametrize("accepted_name, disallowed_name", list(zip(GIFT_TYPES, DISALLOWED)))
def test_accepted_gift_types_map_each_type(accepted_name, disallowed_name):
    accepted = types.AcceptedGiftTypes(**{accepted_name: False})
    written = roundtrip(accepted.write())
    assert written.write() == raw.types.DisallowedGiftsSettings(**{disallowed_name: True}).write()

    parsed = types.AcceptedGiftTypes._parse(written)
    assert parsed == accepted
    assert [getattr(parsed, name) for name in GIFT_TYPES] == [name != accepted_name for name in GIFT_TYPES]


def test_accepted_gift_types_refusing_everything():
    refused = types.AcceptedGiftTypes(**{name: False for name in GIFT_TYPES})
    written = roundtrip(refused.write())
    assert written.write() == raw.types.DisallowedGiftsSettings(**{name: True for name in DISALLOWED}).write()
    assert types.AcceptedGiftTypes._parse(written) == refused


@pytest.mark.parametrize("show_gift_button, accepted_gift_types, settings", [
    (
        True, types.AcceptedGiftTypes(unique_gifts=False, gifts_from_channels=False),
        raw.types.GlobalPrivacySettings(display_gifts_button=True, disallowed_gifts=raw.types.DisallowedGiftsSettings(
            disallow_unique_stargifts=True, disallow_stargifts_from_channels=True
        ))
    ),
    (
        False, types.AcceptedGiftTypes(premium_subscription=False),
        raw.types.GlobalPrivacySettings(disallowed_gifts=raw.types.DisallowedGiftsSettings(disallow_premium_gifts=True))
    ),
    (True, types.AcceptedGiftTypes(), raw.types.GlobalPrivacySettings(display_gifts_button=True)),
    (False, types.AcceptedGiftTypes(), raw.types.GlobalPrivacySettings()),
])
def test_set_business_account_gift_settings(show_gift_button, accepted_gift_types, settings):
    client = offline_client(PEERS, lambda q: q.query.settings)  # the server answers with the new settings
    assert call(lambda: client.set_business_account_gift_settings(
        CONNECTION, show_gift_button, accepted_gift_types)) is True

    # Only the gift settings, in one request, as TDLib sends them: through a business connection the privacy
    # settings can't be read, and only those of gifts can be changed
    assert_sent(client, through_connection(raw.functions.account.SetGlobalPrivacySettings(settings=settings)))


@pytest.mark.parametrize("accepted_gift_types", [None, {"unique_gifts": False}, raw.types.DisallowedGiftsSettings()])
def test_set_business_account_gift_settings_needs_accepted_gift_types(accepted_gift_types):
    client = offline_client(PEERS, lambda q: q.query.settings)
    with pytest.raises(ValueError):
        call(lambda: client.set_business_account_gift_settings(CONNECTION, True, accepted_gift_types))
    assert client.sent == []


# Deleting gifts

@pytest.mark.parametrize("owned_gift_id, stargift", [
    (123, raw.types.InputSavedStarGiftUser(msg_id=123)),
    ("123", raw.types.InputSavedStarGiftUser(msg_id=123)),
    ("-100123_5", raw.types.InputSavedStarGiftChat(peer=CHANNEL, saved_id=5)),
    ("https://t.me/nft/Helmet-1", raw.types.InputSavedStarGiftSlug(slug="Helmet-1")),
])
def test_delete_business_account_gift(owned_gift_id, stargift):
    client = offline_client(PEERS, lambda q: True)
    assert call(lambda: client.delete_business_account_gift(CONNECTION, owned_gift_id)) is True
    assert_sent(client, through_connection(raw.functions.payments.DeleteStarGift(stargift=stargift)))


def test_delete_business_account_gift_returns_the_answer():
    client = offline_client(PEERS, lambda q: False)
    assert call(lambda: client.delete_business_account_gift(CONNECTION, 123)) is False


@pytest.mark.parametrize("owned_gift_id", [None, 1.5, True, "gift"])
def test_delete_business_account_gift_needs_a_gift_id(owned_gift_id):
    client = offline_client(PEERS, lambda q: True)
    with pytest.raises(ValueError):
        call(lambda: client.delete_business_account_gift(CONNECTION, owned_gift_id))
    assert client.sent == []


# Through the real Client.invoke() and Client.resolve_peer()

class RecordingSession:
    """Stands in for Session, so that the real Client.invoke() and its peer caching run offline."""

    def __init__(self, answers, dc_id=2):
        self.answers = answers
        self.sent = []
        self.dc_id = dc_id

    async def invoke(self, query, *args, **kwargs):
        self.sent.append(roundtrip(query))
        inner = query.query if isinstance(query, raw.functions.InvokeWithBusinessConnection) else query
        answer = self.answers[type(inner)]
        return roundtrip(answer) if isinstance(answer, TLObject) else answer  # Bool results are plain bools


def test_business_account_methods_through_the_real_invoke(media):
    # Client.invoke() has no business_connection_id parameter (unlike the fake invoke of offline_client, which
    # takes any keyword argument): each method wraps its own query
    photo, _ = media
    session = RecordingSession({
        raw.functions.account.GetBotBusinessConnection: RAW_CONNECTION,
        raw.functions.photos.UploadProfilePhoto: RAW_PHOTO,
        raw.functions.messages.ReadHistory: AFFECTED_MESSAGES,
        raw.functions.account.UpdateProfile: RAW_BUSINESS_USER,
        raw.functions.account.UpdateUsername: RAW_BUSINESS_USER,
        raw.functions.photos.UpdateProfilePhoto: RAW_PHOTO,
        raw.functions.account.SetGlobalPrivacySettings: raw.types.GlobalPrivacySettings(),
        raw.functions.payments.DeleteStarGift: True,
    })
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = session
    client.is_connected = True
    fake_uploads(client)

    async def main():
        await client.storage.open()
        try:
            return [
                # First: the business account is only known to the bot from the connection read here
                await client.set_business_account_profile_photo(CONNECTION, photo=photo),
                await client.read_business_message(CONNECTION, 7, 42),
                await client.set_business_account_name(CONNECTION, "Jane"),
                await client.set_business_account_username(CONNECTION, "jane_shop"),
                await client.set_business_account_bio(CONNECTION, "Open from 9 to 18"),
                await client.remove_business_account_profile_photo(CONNECTION),
                await client.set_business_account_gift_settings(CONNECTION, True, types.AcceptedGiftTypes()),
                await client.delete_business_account_gift(CONNECTION, 123),
            ]
        finally:
            await client.storage.close()

    assert asyncio.run(main()) == [True] * 8

    get_connection, upload, *wrapped = session.sent
    assert get_connection.write() == GET_CONNECTION.write()
    assert isinstance(upload, raw.functions.photos.UploadProfilePhoto) and upload.bot.write() == BUSINESS_USER.write()
    assert [type(request) for request in wrapped] == [raw.functions.InvokeWithBusinessConnection] * 7
    assert {request.connection_id for request in wrapped} == {CONNECTION}
    assert wrapped[0].query.peer.write() == USER.write()


def test_older_business_methods_through_the_real_invoke():
    # They passed business_connection_id to Client.invoke(), which didn't take it: TypeError on every call
    session = RecordingSession({
        raw.functions.account.GetBotBusinessConnection: RAW_CONNECTION,
        raw.functions.messages.DeleteMessages: raw.types.messages.AffectedMessages(pts=1, pts_count=1),
        raw.functions.payments.GetStarsStatus: raw.types.payments.StarsStatus(
            balance=raw.types.StarsAmount(amount=42, nanos=0), chats=[], users=[]
        ),
    })
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = session
    client.is_connected = True

    async def main():
        await client.storage.open()
        try:
            return (
                await client.delete_business_messages(CONNECTION, [1, 2]),
                await client.get_business_account_star_balance(CONNECTION),
                await client.get_business_connection(CONNECTION)
            )
        finally:
            await client.storage.close()

    deleted, balance, connection = asyncio.run(main())

    assert balance == 42 and connection.user.id == 7 and connection.dc_id == 2
    # The connection has no rights here: it can't reply
    assert connection.can_reply is False and connection.rights is None
    # The connection is read once to find its data center, and kept for the queries that follow;
    # get_business_connection itself always asks Telegram
    read, delete, read_for_balance, get_balance, read_again = session.sent
    assert all(isinstance(r, raw.functions.account.GetBotBusinessConnection) for r in (read, read_for_balance, read_again))
    assert isinstance(delete, raw.functions.InvokeWithBusinessConnection) and delete.connection_id == CONNECTION
    assert isinstance(delete.query, raw.functions.messages.DeleteMessages) and delete.query.id == [1, 2]
    assert isinstance(get_balance, raw.functions.InvokeWithBusinessConnection)
    assert isinstance(get_balance.query, raw.functions.payments.GetStarsStatus)


def test_a_business_connection_with_its_rights_and_without_asking_for_its_user():
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    update = roundtrip(raw.types.UpdateBotBusinessConnect(
        connection=raw.types.BotBusinessConnection(
            connection_id=CONNECTION, user_id=7, dc_id=4, date=0,
            rights=raw.types.BusinessBotRights(reply=True, read_messages=True, transfer_stars=True)
        ),
        qts=1
    ))

    connection, _ = asyncio.run(client.dispatcher.update_parsers[type(update)](update, {7: roundtrip(RAW_BUSINESS_USER)}, {}))

    rights = connection.rights
    assert connection.user.first_name == "Jane" and connection.can_reply is True
    assert (rights.can_reply, rights.can_read_messages, rights.can_transfer_stars) == (True, True, True)
    assert rights.can_edit_bio is False and rights.can_manage_stories is False


def test_invoke_wraps_a_query_for_a_business_connection():
    session = RecordingSession({
        raw.functions.account.GetBotBusinessConnection: RAW_CONNECTION,
        raw.functions.messages.ReadHistory: AFFECTED_MESSAGES
    })
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = session
    client.is_connected = True

    async def main():
        await client.storage.open()
        try:
            await client.invoke(raw.functions.messages.ReadHistory(peer=raw.types.InputPeerSelf(), max_id=1),
                                business_connection_id=CONNECTION)
            await client.invoke(raw.functions.messages.ReadHistory(peer=raw.types.InputPeerSelf(), max_id=1))
        finally:
            await client.storage.close()

    asyncio.run(main())

    _, wrapped, plain = session.sent
    assert isinstance(wrapped, raw.functions.InvokeWithBusinessConnection) and wrapped.connection_id == CONNECTION
    assert isinstance(wrapped.query, raw.functions.messages.ReadHistory)
    assert isinstance(plain, raw.functions.messages.ReadHistory)


@pytest.mark.parametrize("dc_id, on_main", [(2, True), (4, False)], ids=["same data center", "other data center"])
def test_queries_through_a_connection_go_to_its_data_center(monkeypatch, dc_id, on_main):
    other = RecordingSession({raw.functions.messages.ReadHistory: AFFECTED_MESSAGES})
    asked = []

    async def get_session(client, session_dc_id, is_media=True):
        asked.append((session_dc_id, is_media))
        return other

    monkeypatch.setattr("pyrogram.methods.messages.inline_session.get_session", get_session)
    main = RecordingSession({raw.functions.messages.ReadHistory: AFFECTED_MESSAGES})
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = main
    client.is_connected = True
    # A connection already known from an update
    client.business_user_connection_cache[CONNECTION] = types.BotBusinessConnection(
        bot_connection_id=CONNECTION, user=types.User(id=7), dc_id=dc_id, date=None
    )

    async def main_():
        await client.storage.open()
        await client.storage.dc_id(2)
        await client.fetch_peers([RAW_BUSINESS_USER])
        try:
            await client.read_business_message(CONNECTION, 7, 42)
        finally:
            await client.storage.close()

    asyncio.run(main_())

    assert (len(main.sent), len(other.sent)) == ((1, 0) if on_main else (0, 1))
    assert asked == ([] if on_main else [(4, False)])


def test_a_connection_that_cannot_be_read_leaves_queries_on_the_main_data_center():
    class Refusing(RecordingSession):
        async def invoke(self, query, *args, **kwargs):
            if isinstance(query, raw.functions.account.GetBotBusinessConnection):
                self.sent.append(query)
                raise pyrogram.errors.BusinessConnectionInvalid()

            return await super().invoke(query, *args, **kwargs)

    session = Refusing({raw.functions.messages.ReadHistory: AFFECTED_MESSAGES})
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = session
    client.is_connected = True

    async def main():
        await client.storage.open()
        await client.fetch_peers([RAW_BUSINESS_USER])
        try:
            return await client.read_business_message(CONNECTION, 7, 42)
        finally:
            await client.storage.close()

    # Telegram answers about the connection itself, on the main data center
    assert asyncio.run(main()) is True
    assert isinstance(session.sent[-1], raw.functions.InvokeWithBusinessConnection)


# Data centers of connections


def business_client(main_answers, other_answers=None, dc_id=4, monkeypatch=None):
    """A client on data center 2 whose connection CONNECTION is on *dc_id*, with the sessions of both."""
    main = RecordingSession(main_answers)
    other = RecordingSession(other_answers or {}, dc_id=dc_id)

    if monkeypatch is not None:
        async def get_session(client, session_dc_id, is_media=True):
            assert (session_dc_id, is_media) == (dc_id, False)
            return other

        monkeypatch.setattr("pyrogram.methods.messages.inline_session.get_session", get_session)

    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = main
    client.is_connected = True
    client.business_user_connection_cache[CONNECTION] = types.BotBusinessConnection(
        bot_connection_id=CONNECTION, user=types.User(id=7), dc_id=dc_id, date=None
    )
    return client, main, other


def run_with_storage(client, coroutine_function):
    async def main():
        await client.storage.open()
        await client.storage.dc_id(2)
        await client.fetch_peers([RAW_BUSINESS_USER])
        try:
            return await coroutine_function()
        finally:
            await client.storage.close()

    return asyncio.run(main())


def test_a_file_sent_through_a_connection_elsewhere_is_made_a_photo_where_its_parts_are(monkeypatch, tmp_path):
    # Its parts are uploaded to the main data center: sent as they are to the data center of the connection, which
    # doesn't have them, they were FILE_PART_MISSING again and again
    photo = tmp_path / "p.jpg"
    photo.write_bytes(b"jpeg")
    uploaded = raw.types.MessageMediaPhoto(photo=raw.types.Photo(
        id=55, access_hash=56, file_reference=b"r", date=1, sizes=[raw.types.PhotoSize(type="x", w=1, h=1, size=1)],
        dc_id=2
    ))
    sent = empty_updates([raw.types.UpdateBotNewBusinessMessage(
        connection_id=CONNECTION, message=raw.types.Message(id=9, peer_id=raw.types.PeerUser(user_id=7), date=1,
                                                            message=""), qts=1
    )], users=[RAW_BUSINESS_USER])
    client, main, other = business_client(
        {raw.functions.messages.UploadMedia: uploaded}, {raw.functions.messages.SendMedia: sent},
        monkeypatch=monkeypatch
    )
    fake_uploads(client)

    run_with_storage(client, lambda: client.send_photo(7, str(photo), business_connection_id=CONNECTION))

    [upload] = main.sent
    assert isinstance(upload, raw.functions.messages.UploadMedia) and upload.business_connection_id == CONNECTION
    [wrapped] = other.sent
    assert isinstance(wrapped, raw.functions.InvokeWithBusinessConnection)
    assert isinstance(wrapped.query.media, raw.types.InputMediaPhoto) and wrapped.query.media.id.id == 55


def test_queries_waiting_for_the_same_connection_read_it_once():
    session = RecordingSession({
        raw.functions.account.GetBotBusinessConnection: RAW_CONNECTION,
        raw.functions.messages.ReadHistory: AFFECTED_MESSAGES,
    })
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = session
    client.is_connected = True

    async def reads():
        return await asyncio.gather(*[client.read_business_message(CONNECTION, 7, 42) for _ in range(20)])

    assert run_with_storage(client, reads) == [True] * 20
    reads_of_the_connection = [r for r in session.sent if isinstance(r, raw.functions.account.GetBotBusinessConnection)]
    assert len(reads_of_the_connection) == 1


def test_a_connection_that_cannot_be_read_is_not_read_again_for_a_while(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr("pyrogram.methods.advanced.invoke.time", types_namespace(monotonic=lambda: now[0]))

    class Refusing(RecordingSession):
        async def invoke(self, query, *args, **kwargs):
            if isinstance(query, raw.functions.account.GetBotBusinessConnection):
                self.sent.append(query)
                raise pyrogram.errors.BusinessConnectionInvalid()

            return await super().invoke(query, *args, **kwargs)

    session = Refusing({raw.functions.messages.ReadHistory: AFFECTED_MESSAGES})
    client = pyrogram.Client("business", api_id=1, api_hash="x", in_memory=True)
    client.session = session
    client.is_connected = True

    async def reads():
        for _ in range(5):
            await client.read_business_message(CONNECTION, 7, 42)

        now[0] += 61
        await client.read_business_message(CONNECTION, 7, 42)

    run_with_storage(client, reads)

    reads_of_the_connection = [r for r in session.sent if isinstance(r, raw.functions.account.GetBotBusinessConnection)]
    assert len(reads_of_the_connection) == 2


def types_namespace(**kwargs):
    from types import SimpleNamespace

    return SimpleNamespace(**kwargs)


@pytest.mark.parametrize("prices, pays", [([1000], True), ([999], False), ([500, 500], False)],
                         ids=["the price", "another price", "two prices"])
def test_business_stars_are_transferred_only_at_the_price_asked(prices, pays):
    form = raw.types.payments.PaymentFormStars(
        form_id=3, bot_id=1, title="t", description="d",
        invoice=raw.types.Invoice(currency="XTR", prices=[raw.types.LabeledPrice(label="x", amount=a) for a in prices]),
        users=[]
    )
    client, main, _ = business_client({
        raw.functions.payments.GetPaymentForm: form,
        raw.functions.payments.SendStarsForm: raw.types.payments.PaymentResult(updates=empty_updates()),
        raw.functions.users.GetUsers: [RAW_BUSINESS_USER],
    }, dc_id=2)
    client.me = types.User(id=7)

    if pays:
        assert run_with_storage(client, lambda: client.transfer_business_account_stars(CONNECTION, 1000)) is True
    else:
        with pytest.raises(ValueError):
            run_with_storage(client, lambda: client.transfer_business_account_stars(CONNECTION, 1000))

    paid = [r for r in main.sent if isinstance(getattr(r, "query", r), raw.functions.payments.SendStarsForm)]
    assert len(paid) == (1 if pays else 0)
