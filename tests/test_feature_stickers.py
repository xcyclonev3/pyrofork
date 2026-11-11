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

"""Offline tests for the sticker methods of the Bot API: sticker files, the stickers of a set, sticker sets, forum
topic icons and the sticker sets of supergroups."""

import asyncio
import io
import os
import struct

import pytest

from pyrogram import enums, raw, types
from pyrogram.file_id import FileId, FileType, WEB_LOCATION_FLAG, b64_encode, rle_encode
from pyrogram.raw.core.primitives import String
from tests import test_layer_roundtrip
from tests.test_layer_roundtrip import call, roundtrip, PEERS, PHOTO_FILE_ID

USER = PEERS[7]

STICKER = FileId(file_type=FileType.STICKER, dc_id=2, media_id=11, access_hash=12, file_reference=b"old").encode()
NEW_STICKER = FileId(file_type=FileType.DOCUMENT, dc_id=2, media_id=21, access_hash=22, file_reference=b"new").encode()
# FileId.encode can't write the file id of a web file
WEB_FILE_ID = b64_encode(rle_encode(
    struct.pack("<ii", FileType.DOCUMENT | WEB_LOCATION_FLAG, 2) + String("https://example.org/cat.webp")
    + struct.pack("<qbb", 1, 30, 4)
))
INVALID_FILE_IDS = ["not a file id", PHOTO_FILE_ID, WEB_FILE_ID]

SET_NAME = "cats_by_mybot"
RAW_SET = raw.types.StickerSet(id=5, access_hash=6, title="Cats", short_name=SET_NAME, count=2, hash=0)
# What Telegram gives for the document of an uploaded file
UPLOADED = raw.types.InputDocument(id=31, access_hash=32, file_reference=b"up")

CLIENTS = []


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


def respond(query):
    if isinstance(query, raw.functions.messages.UploadMedia):
        media = query.media
        if isinstance(media, raw.types.InputMediaDocumentExternal):
            # A WEBP image by URL comes back as a sticker
            mime_type, attributes = "image/webp", [
                raw.types.DocumentAttributeImageSize(w=512, h=512),
                raw.types.DocumentAttributeSticker(alt="", stickerset=raw.types.InputStickerSetEmpty())
            ]
        else:
            mime_type, attributes = media.mime_type, media.attributes
        return raw.types.MessageMediaDocument(document=raw.types.Document(
            id=UPLOADED.id, access_hash=UPLOADED.access_hash, file_reference=UPLOADED.file_reference, date=1,
            mime_type=mime_type, size=100, dc_id=2, attributes=attributes
        ))
    if isinstance(query, (raw.functions.stickers.DeleteStickerSet, raw.functions.channels.SetStickers)):
        return True
    return raw.types.messages.StickerSet(set=RAW_SET, packs=[], keywords=[], documents=[])


def sticker_client(respond=respond, is_bot=True):
    """An offline bot (or user) that records its requests and fakes its uploads."""
    client = test_layer_roundtrip.offline_client(PEERS, respond)
    client.me = types.User(id=99 if is_bot else 1, is_bot=is_bot)
    client.saved = []

    async def save_file(path, *args, **kwargs):
        client.saved.append(path)
        name = os.path.basename(path) if isinstance(path, str) else getattr(path, "name", "file")
        return raw.types.InputFile(id=len(client.saved), parts=1, name=name, md5_checksum="")

    client.save_file = save_file
    CLIENTS.append(client)
    return client


def input_document(file_id):
    decoded = FileId.decode(file_id)
    return raw.types.InputDocument(
        id=decoded.media_id, access_hash=decoded.access_hash, file_reference=decoded.file_reference
    )


def short_name(name=SET_NAME):
    return raw.types.InputStickerSetShortName(short_name=name).write()


def assert_sticker_set(sticker_set):
    assert isinstance(sticker_set, types.StickerSet)
    assert (sticker_set.id, sticker_set.title, sticker_set.short_name, sticker_set.count) == (5, "Cats", SET_NAME, 2)


def written(attributes):
    return [attribute.write() for attribute in attributes]


def new_file(tmp_path, name):
    path = tmp_path / name
    path.write_bytes(b"sticker")
    return str(path)


STATIC_ATTRIBUTES = [raw.types.DocumentAttributeFilename(file_name="sticker.png")]
VIDEO_ATTRIBUTES = [raw.types.DocumentAttributeFilename(file_name="sticker.webm")]


def animated_attributes(size):
    return [
        raw.types.DocumentAttributeImageSize(w=size, h=size),
        raw.types.DocumentAttributeSticker(alt="", stickerset=raw.types.InputStickerSetEmpty())
    ]


# upload_sticker_file

@pytest.mark.parametrize("name, mime_type, attributes", [
    # Like TDLib for the Bot API: static stickers go as PNG documents, whatever their image
    ("cat.webp", "image/png", STATIC_ATTRIBUTES),
    ("cat.png", "image/png", STATIC_ATTRIBUTES),
    ("cat.WEBM", "video/webm", VIDEO_ATTRIBUTES),
    ("cat.tgs", "application/x-tgsticker", animated_attributes(512)),
])
def test_upload_sticker_file(tmp_path, name, mime_type, attributes):
    path = new_file(tmp_path, name)
    client = sticker_client()
    document = call(lambda: client.upload_sticker_file(path, user_id=7))

    assert client.saved == [path]
    [upload] = client.sent
    assert isinstance(upload, raw.functions.messages.UploadMedia)
    # A bot uploads into its chat with the owner of the sticker set
    assert upload.peer.write() == USER.write() and upload.business_connection_id is None
    media = upload.media
    assert isinstance(media, raw.types.InputMediaUploadedDocument)
    assert media.file.name == name and media.mime_type == mime_type
    assert written(media.attributes) == written(attributes)
    assert not media.force_file and not media.nosound_video and media.thumb is None

    assert isinstance(document, types.Document)
    assert input_document(document.file_id).write() == UPLOADED.write()
    assert FileId.decode(document.file_id).file_type == FileType.DOCUMENT
    assert document.mime_type == mime_type and document.file_size == 100
    expected_name = {"image/png": "sticker.png", "video/webm": "sticker.webm"}.get(mime_type)
    assert document.file_name == expected_name


def test_upload_sticker_file_of_a_user(tmp_path):
    client = sticker_client(is_bot=False)
    call(lambda: client.upload_sticker_file(new_file(tmp_path, "cat.webp")))

    [upload] = client.sent
    assert isinstance(upload.peer, raw.types.InputPeerSelf)


@pytest.mark.parametrize("sticker_format, mime_type, attributes", [
    (enums.StickerFormat.ANIMATED, "application/x-tgsticker", animated_attributes(512)),
    ("video", "video/webm", VIDEO_ATTRIBUTES),
    (enums.StickerFormat.STATIC, "image/png", STATIC_ATTRIBUTES),
])
def test_upload_sticker_file_in_memory_with_format(sticker_format, mime_type, attributes):
    sticker = io.BytesIO(b"sticker")
    client = sticker_client()
    call(lambda: client.upload_sticker_file(sticker, 7, sticker_format))

    assert client.saved == [sticker]
    [upload] = client.sent
    assert upload.media.mime_type == mime_type and written(upload.media.attributes) == written(attributes)


@pytest.mark.parametrize("name, mime_type", [("cat.webm", "video/webm"), ("cat.tgs", "application/x-tgsticker"),
                                             (None, "image/png")])
def test_upload_sticker_file_in_memory_tells_the_format_by_name(name, mime_type):
    sticker = io.BytesIO(b"sticker")
    if name is not None:
        sticker.name = name
    client = sticker_client()
    call(lambda: client.upload_sticker_file(sticker, user_id=7))

    assert client.sent[0].media.mime_type == mime_type


def test_upload_sticker_file_by_url():
    client = sticker_client()
    document = call(lambda: client.upload_sticker_file("https://example.org/cat.webp", user_id=7))

    assert client.saved == []
    [upload] = client.sent
    assert isinstance(upload.media, raw.types.InputMediaDocumentExternal)
    assert upload.media.url == "https://example.org/cat.webp" and upload.peer.write() == USER.write()
    assert input_document(document.file_id).write() == UPLOADED.write() and document.file_name is None


@pytest.mark.parametrize("url, sticker_format", [
    ("https://example.org/cat.tgs", None),
    ("https://example.org/cat.webm", None),
    ("https://example.org/cat.webp", enums.StickerFormat.VIDEO),
])
def test_upload_sticker_file_refuses_animations_and_videos_by_url(url, sticker_format):
    client = sticker_client()
    with pytest.raises(ValueError, match="URL"):
        call(lambda: client.upload_sticker_file(url, user_id=7, sticker_format=sticker_format))
    assert client.sent == []


@pytest.mark.parametrize("sticker, kwargs, message", [
    ("cat.webp", {}, "user_id is required"),
    ("missing.webp", dict(user_id=7), "neither an existing local file"),
    (STICKER, dict(user_id=7), "neither an existing local file"),
    ("cat.webp", dict(user_id=7, sticker_format="gif"), "not a valid StickerFormat"),
    (None, dict(user_id=7), "missing"),
])
def test_upload_sticker_file_checks_arguments(tmp_path, monkeypatch, sticker, kwargs, message):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "cat.webp").write_bytes(b"sticker")
    client = sticker_client()
    with pytest.raises(ValueError, match=message):
        call(lambda: client.upload_sticker_file(sticker, **kwargs))
    assert client.saved == [] and client.sent == []


def test_upload_sticker_file_resolves_the_user_before_uploading(tmp_path):
    client = sticker_client()
    with pytest.raises(KeyError):  # PeerIdInvalid, out of the offline client
        call(lambda: client.upload_sticker_file(new_file(tmp_path, "cat.webp"), user_id=8))
    assert client.saved == [] and client.sent == []


@pytest.mark.parametrize("media", [raw.types.MessageMediaEmpty(), raw.types.MessageMediaDocument()])
def test_upload_sticker_file_without_a_document(tmp_path, media):
    client = sticker_client(lambda query: media)
    with pytest.raises(ValueError, match="sticker file"):
        call(lambda: client.upload_sticker_file(new_file(tmp_path, "cat.webp"), user_id=7))


@pytest.mark.parametrize("add", [
    lambda client, file_id: client.add_sticker_to_set(SET_NAME, file_id, user_id=7),
    lambda client, file_id: client.create_sticker_set("Cats", SET_NAME, file_id, user_id=7),
])
def test_uploaded_sticker_file_goes_to_the_sticker_set_methods(tmp_path, add):
    client = sticker_client()
    document = call(lambda: client.upload_sticker_file(new_file(tmp_path, "cat.png"), user_id=7))
    assert_sticker_set(call(lambda: add(client, document.file_id)))

    upload, request = client.sent
    item = request.sticker if isinstance(request, raw.functions.stickers.AddStickerToSet) else request.stickers[0]
    assert item.document.write() == UPLOADED.write()


# The stickers of a set

@pytest.mark.parametrize("position", [0, 2])
def test_set_sticker_position_in_set(position):
    client = sticker_client()
    assert_sticker_set(call(lambda: client.set_sticker_position_in_set(STICKER, position)))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.ChangeStickerPosition)
    assert request.sticker.write() == input_document(STICKER).write() and request.position == position


def test_set_sticker_position_in_set_refuses_negative_positions():
    client = sticker_client()
    with pytest.raises(ValueError):
        call(lambda: client.set_sticker_position_in_set(STICKER, -1))
    assert client.sent == []


@pytest.mark.parametrize("file_type", [FileType.STICKER, FileType.DOCUMENT, FileType.ANIMATION])
def test_delete_sticker_from_set(file_type):
    # Like TDLib, the file id of any document goes
    file_id = FileId(file_type=file_type, dc_id=2, media_id=11, access_hash=12, file_reference=b"old").encode()
    client = sticker_client()
    assert_sticker_set(call(lambda: client.delete_sticker_from_set(file_id)))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.RemoveStickerFromSet)
    assert request.sticker.write() == input_document(STICKER).write()


STICKER_METHODS = [
    lambda client, sticker: client.set_sticker_position_in_set(sticker, 0),
    lambda client, sticker: client.delete_sticker_from_set(sticker),
    lambda client, sticker: client.set_sticker_emoji_list(sticker, ["😺"]),
    lambda client, sticker: client.set_sticker_keywords(sticker, ["cat"]),
    lambda client, sticker: client.set_sticker_mask_position(sticker),
    lambda client, sticker: client.replace_sticker_in_set(sticker, NEW_STICKER),
    lambda client, sticker: client.replace_sticker_in_set(STICKER, sticker),
    lambda client, sticker: client.set_sticker_set_thumbnail(SET_NAME, sticker),
]


@pytest.mark.parametrize("method", STICKER_METHODS)
@pytest.mark.parametrize("sticker", INVALID_FILE_IDS)
def test_sticker_methods_refuse_invalid_file_ids(method, sticker):
    client = sticker_client()
    with pytest.raises(ValueError):
        call(lambda: method(client, sticker))
    assert client.sent == []


@pytest.mark.parametrize("emoji_list, emoji", [(["😺", "😸"], "😺😸"), (["👍🏻"], "👍🏻"), ("😺", "😺")])
def test_set_sticker_emoji_list(emoji_list, emoji):
    client = sticker_client()
    assert_sticker_set(call(lambda: client.set_sticker_emoji_list(STICKER, emoji_list)))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.ChangeSticker)
    assert request.sticker.write() == input_document(STICKER).write()
    # Only the emoji change
    assert request.emoji == emoji and request.mask_coords is None and request.keywords is None


@pytest.mark.parametrize("emoji_list", [[], [""], None, ""])
def test_set_sticker_emoji_list_needs_an_emoji(emoji_list):
    client = sticker_client()
    with pytest.raises(ValueError):
        call(lambda: client.set_sticker_emoji_list(STICKER, emoji_list))
    assert client.sent == []


@pytest.mark.parametrize("keywords, sent", [
    (["cat", "happy"], "cat,happy"),
    # Like TDLib: they would split the keyword
    (["cat, kitty", "two\nlines"], "cat  kitty,two lines"),
    ("kitty cat", "kitty cat"),
])
def test_set_sticker_keywords(keywords, sent):
    client = sticker_client()
    assert_sticker_set(call(lambda: client.set_sticker_keywords(STICKER, keywords)))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.ChangeSticker)
    assert request.sticker.write() == input_document(STICKER).write()
    assert request.keywords == sent and request.emoji is None and request.mask_coords is None


@pytest.mark.parametrize("keywords", [None, []])
def test_set_sticker_keywords_removes_them(keywords):
    client = sticker_client()
    call(lambda: client.set_sticker_keywords(STICKER, keywords))

    [request] = client.sent
    # Sent empty, not left out: that removes the keywords
    assert request.keywords == "" and request.emoji is None and request.mask_coords is None


def test_set_sticker_mask_position():
    position = types.MaskPosition(enums.MaskPoint.EYES, x_shift=-1.0, y_shift=0.5, scale=2.0)
    client = sticker_client()
    assert_sticker_set(call(lambda: client.set_sticker_mask_position(STICKER, position)))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.ChangeSticker)
    assert request.sticker.write() == input_document(STICKER).write()
    coords = request.mask_coords
    assert isinstance(coords, raw.types.MaskCoords) and (coords.n, coords.x, coords.y, coords.zoom) == (1, -1.0, 0.5, 2.0)
    assert request.emoji is None and request.keywords is None


def test_set_sticker_mask_position_removes_it():
    client = sticker_client()
    call(lambda: client.set_sticker_mask_position(STICKER))

    [request] = client.sent
    # Like TDLib's setStickerMaskPosition without a position: a change of nothing
    assert request.emoji is None and request.mask_coords is None and request.keywords is None
    assert request.write()[4:8] == bytes(4)


def test_set_sticker_mask_position_refuses_unknown_points():
    client = sticker_client()
    with pytest.raises(ValueError):
        call(lambda: client.set_sticker_mask_position(STICKER, types.MaskPosition("nose", 0.0, 0.0, 1.0)))
    assert client.sent == []


# MaskPosition and the enums

@pytest.mark.parametrize("point, n", [
    (enums.MaskPoint.FOREHEAD, 0), (enums.MaskPoint.EYES, 1), (enums.MaskPoint.MOUTH, 2), (enums.MaskPoint.CHIN, 3)
])
def test_mask_position_type(point, n):
    position = types.MaskPosition(point, 0.25, -0.5, 1.5)
    coords = roundtrip(position.write())

    assert (coords.n, coords.x, coords.y, coords.zoom) == (n, 0.25, -0.5, 1.5)
    parsed = types.MaskPosition._parse(coords)
    assert parsed == position and parsed.point is point


def test_mask_position_type_takes_numbers():
    coords = types.MaskPosition(2, 1, 0, 2).write()

    assert (coords.n, coords.x, coords.y, coords.zoom) == (2, 1.0, 0.0, 2.0)
    assert all(isinstance(value, float) for value in (coords.x, coords.y, coords.zoom))


def test_mask_position_type_of_an_unknown_point():
    with pytest.raises(ValueError):
        types.MaskPosition(4, 0.0, 0.0, 1.0).write()
    assert types.MaskPosition._parse(raw.types.MaskCoords(n=4, x=0.0, y=0.0, zoom=1.0)) is None


def test_sticker_format_values_are_those_of_the_bot_api():
    assert [sticker_format.value for sticker_format in enums.StickerFormat] == ["static", "animated", "video"]
    assert enums.StickerFormat("animated") is enums.StickerFormat.ANIMATED


# replace_sticker_in_set

def test_replace_sticker_in_set_with_a_file_id():
    client = sticker_client()  # a bot needs no user_id without an upload
    sticker_set = call(lambda: client.replace_sticker_in_set(
        STICKER, NEW_STICKER, emoji="😺😸", keywords=["cat", "a,b"]
    ))

    assert_sticker_set(sticker_set)
    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.ReplaceSticker)
    assert request.sticker.write() == input_document(STICKER).write()
    item = request.new_sticker
    assert isinstance(item, raw.types.InputStickerSetItem)
    assert item.document.write() == input_document(NEW_STICKER).write()
    assert item.emoji == "😺😸" and item.keywords == "cat,a b" and item.mask_coords is None


def test_replace_sticker_in_set_defaults():
    client = sticker_client()
    call(lambda: client.replace_sticker_in_set(STICKER, NEW_STICKER))

    item = client.sent[0].new_sticker
    # Like add_sticker_to_set, and without keywords rather than with empty ones
    assert item.emoji == "🤔" and item.keywords is None and item.mask_coords is None


def test_replace_sticker_in_set_uploads_a_new_file(tmp_path):
    path = new_file(tmp_path, "mask.webp")
    position = types.MaskPosition(enums.MaskPoint.FOREHEAD, 0.0, -0.5, 1.0)
    client = sticker_client()
    sticker_set = call(lambda: client.replace_sticker_in_set(STICKER, path, user_id=7, mask_position=position))

    assert_sticker_set(sticker_set)
    assert client.saved == [path]
    upload, request = client.sent
    assert isinstance(upload, raw.functions.messages.UploadMedia) and upload.peer.write() == USER.write()
    assert upload.media.mime_type == "image/png" and written(upload.media.attributes) == written(STATIC_ATTRIBUTES)
    assert isinstance(request, raw.functions.stickers.ReplaceSticker)
    assert request.sticker.write() == input_document(STICKER).write()
    item = request.new_sticker
    assert item.document.write() == UPLOADED.write()
    assert (item.mask_coords.n, item.mask_coords.y) == (0, -0.5) and item.keywords is None


def test_replace_sticker_in_set_uploads_with_a_format():
    client = sticker_client()
    call(lambda: client.replace_sticker_in_set(
        STICKER, io.BytesIO(b"tgs"), user_id=7, sticker_format=enums.StickerFormat.ANIMATED
    ))

    upload, request = client.sent
    assert upload.media.mime_type == "application/x-tgsticker"
    assert written(upload.media.attributes) == written(animated_attributes(512))


@pytest.mark.parametrize("kwargs", [
    dict(old_sticker=PHOTO_FILE_ID),
    dict(emoji=""),
    dict(mask_position=types.MaskPosition(9, 0.0, 0.0, 1.0)),
    dict(user_id=None),
    dict(sticker=None),
])
def test_replace_sticker_in_set_checks_arguments_before_uploading(tmp_path, kwargs):
    arguments = dict(old_sticker=STICKER, sticker=new_file(tmp_path, "cat.webp"), user_id=7)
    arguments.update(kwargs)
    client = sticker_client()
    with pytest.raises(ValueError):
        call(lambda: client.replace_sticker_in_set(**arguments))
    assert client.saved == [] and client.sent == []


# Sticker sets

def test_set_sticker_set_title():
    client = sticker_client()
    assert_sticker_set(call(lambda: client.set_sticker_set_title(SET_NAME, "My Cats")))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.RenameStickerSet)
    assert request.stickerset.write() == short_name() and request.title == "My Cats"


def test_set_sticker_set_thumbnail_with_a_file_id():
    client = sticker_client()  # a bot needs no user_id without an upload
    assert_sticker_set(call(lambda: client.set_sticker_set_thumbnail(SET_NAME, NEW_STICKER)))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.SetStickerSetThumb)
    assert request.stickerset.write() == short_name()
    assert request.thumb.write() == input_document(NEW_STICKER).write() and request.thumb_document_id is None


def test_set_sticker_set_thumbnail_drops_it():
    client = sticker_client()
    assert_sticker_set(call(lambda: client.set_sticker_set_thumbnail(SET_NAME)))

    [request] = client.sent
    # Like TDLib: the first sticker is the thumbnail again
    assert isinstance(request.thumb, raw.types.InputDocumentEmpty) and request.thumb_document_id is None


@pytest.mark.parametrize("name, sticker_format, mime_type, attributes", [
    ("thumb.tgs", None, "application/x-tgsticker", animated_attributes(100)),
    ("thumb.webm", None, "video/webm", VIDEO_ATTRIBUTES),
    ("thumb.bin", enums.StickerFormat.STATIC, "image/png", STATIC_ATTRIBUTES),
])
def test_set_sticker_set_thumbnail_uploads_a_new_file(tmp_path, name, sticker_format, mime_type, attributes):
    path = new_file(tmp_path, name)
    client = sticker_client()
    call(lambda: client.set_sticker_set_thumbnail(SET_NAME, path, user_id=7, sticker_format=sticker_format))

    assert client.saved == [path]
    upload, request = client.sent
    assert isinstance(upload, raw.functions.messages.UploadMedia) and upload.peer.write() == USER.write()
    assert upload.media.mime_type == mime_type and written(upload.media.attributes) == written(attributes)
    assert isinstance(request, raw.functions.stickers.SetStickerSetThumb)
    assert request.stickerset.write() == short_name() and request.thumb.write() == UPLOADED.write()


def test_set_sticker_set_thumbnail_needs_the_owner_to_upload(tmp_path):
    client = sticker_client()
    with pytest.raises(ValueError, match="user_id"):
        call(lambda: client.set_sticker_set_thumbnail(SET_NAME, new_file(tmp_path, "thumb.webp")))
    assert client.saved == [] and client.sent == []


@pytest.mark.parametrize("custom_emoji_id, sent", [(5368324170671202286, 5368324170671202286), (None, 0)])
def test_set_custom_emoji_sticker_set_thumbnail(custom_emoji_id, sent):
    client = sticker_client()
    assert_sticker_set(call(lambda: client.set_custom_emoji_sticker_set_thumbnail(SET_NAME, custom_emoji_id)))

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.SetStickerSetThumb)
    # Like TDLib, 0 drops the thumbnail
    assert request.stickerset.write() == short_name()
    assert request.thumb is None and request.thumb_document_id == sent


@pytest.mark.parametrize("result", [True, False])
def test_delete_sticker_set(result):
    client = sticker_client(lambda query: result)
    assert call(lambda: client.delete_sticker_set(SET_NAME)) is result

    [request] = client.sent
    assert isinstance(request, raw.functions.stickers.DeleteStickerSet) and request.stickerset.write() == short_name()


# Forum topic icons

TOPIC_ICONS = raw.types.StickerSet(
    id=50, access_hash=51, title="Topic Icons", short_name="Topics", count=2, hash=0, emojis=True
)


def topic_icon(document_id, emoji):
    return raw.types.Document(
        id=document_id, access_hash=document_id + 1, file_reference=b"icon", date=1,
        mime_type="application/x-tgsticker", size=10, dc_id=2, attributes=[
            raw.types.DocumentAttributeImageSize(w=512, h=512),
            raw.types.DocumentAttributeCustomEmoji(
                alt=emoji, text_color=True,
                stickerset=raw.types.InputStickerSetID(id=TOPIC_ICONS.id, access_hash=TOPIC_ICONS.access_hash)
            )
        ]
    )


def test_get_forum_topic_icon_stickers(monkeypatch):
    monkeypatch.setattr(types.Sticker, "cache", {})
    client = sticker_client(lambda query: raw.types.messages.StickerSet(
        set=TOPIC_ICONS, packs=[], keywords=[], documents=[topic_icon(61, "📰"), topic_icon(62, "💡")]
    ))
    stickers = call(lambda: client.get_forum_topic_icon_stickers())

    # The set isn't read again to name the stickers
    [request] = client.sent
    assert isinstance(request, raw.functions.messages.GetStickerSet)
    assert isinstance(request.stickerset, raw.types.InputStickerSetEmojiDefaultTopicIcons) and request.hash == 0

    assert isinstance(stickers, types.List) and [sticker.emoji for sticker in stickers] == ["📰", "💡"]
    assert all(isinstance(sticker, types.Sticker) for sticker in stickers)
    assert [sticker.set_name for sticker in stickers] == ["Topics", "Topics"]
    assert all(sticker.is_animated and sticker.needs_repainting for sticker in stickers)
    assert [FileId.decode(sticker.file_id).media_id for sticker in stickers] == [61, 62]


def test_get_forum_topic_icon_stickers_of_an_empty_set():
    client = sticker_client(lambda query: raw.types.messages.StickerSet(
        set=TOPIC_ICONS, packs=[], keywords=[], documents=[]
    ))
    assert call(lambda: client.get_forum_topic_icon_stickers()) == []


# The sticker sets of supergroups

def test_set_chat_sticker_set():
    client = sticker_client()
    assert call(lambda: client.set_chat_sticker_set(-100123, SET_NAME)) is True

    [request] = client.sent
    assert isinstance(request, raw.functions.channels.SetStickers)
    assert request.channel.write() == raw.types.InputChannel(channel_id=123, access_hash=1).write()
    assert request.stickerset.write() == short_name()


def test_delete_chat_sticker_set():
    client = sticker_client()
    assert call(lambda: client.delete_chat_sticker_set(-100123)) is True

    [request] = client.sent
    assert isinstance(request, raw.functions.channels.SetStickers)
    assert request.channel.write() == raw.types.InputChannel(channel_id=123, access_hash=1).write()
    assert isinstance(request.stickerset, raw.types.InputStickerSetEmpty)


@pytest.mark.parametrize("chat_id", [-45, 7, "me"])
def test_chat_sticker_sets_are_for_supergroups(chat_id):
    client = sticker_client()
    with pytest.raises(ValueError):
        call(lambda: client.set_chat_sticker_set(chat_id, SET_NAME))
    with pytest.raises(ValueError):
        call(lambda: client.delete_chat_sticker_set(chat_id))
    assert client.sent == []


def test_stickers_have_their_custom_emoji_id_and_mask_position():
    import asyncio

    from pyrogram.types.messages_and_media.sticker import Sticker

    from io import BytesIO

    from pyrogram.raw.core import TLObject

    def document(attribute):
        # Read back as from the network, where a missing vector is an empty list
        return TLObject.read(BytesIO(raw.types.Document(
            id=77, access_hash=1, file_reference=b"", date=1, mime_type="image/webp", size=1, dc_id=2,
            attributes=[attribute]
        ).write()))

    emoji = document(raw.types.DocumentAttributeCustomEmoji(alt="🙂", stickerset=raw.types.InputStickerSetEmpty()))
    mask = document(raw.types.DocumentAttributeSticker(
        alt="😷", stickerset=raw.types.InputStickerSetEmpty(), mask=True,
        mask_coords=raw.types.MaskCoords(n=2, x=0.5, y=-0.5, zoom=1.5)
    ))

    custom = asyncio.run(Sticker._parse(None, emoji, {type(a): a for a in emoji.attributes}))
    masked = asyncio.run(Sticker._parse(None, mask, {type(a): a for a in mask.attributes}))

    assert custom.custom_emoji_id == 77 and custom.mask_position is None
    assert masked.custom_emoji_id is None and masked.mask_position.point == enums.MaskPoint.MOUTH
    assert (masked.mask_position.x_shift, masked.mask_position.y_shift, masked.mask_position.scale) == (0.5, -0.5, 1.5)
