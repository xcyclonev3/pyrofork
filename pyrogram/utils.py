#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#  Copyright (C) 2022-present Mayuri-Chan <https://github.com/Mayuri-Chan>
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

import asyncio
import base64
import functools
import hashlib
import logging
import math
import re
import os
import struct
import time
from concurrent.futures.thread import ThreadPoolExecutor
from datetime import datetime, timezone
from getpass import getpass
from typing import Union, List, Dict, Optional, Any, Callable, TypeVar
from types import SimpleNamespace

import pyrogram
from pyrogram import raw, enums, types
from pyrogram.errors import FloodPremiumWait, FloodWait, RPCError
from pyrogram.parser import utils as parser_utils
from pyrogram.types.messages_and_media.message import Str
from pyrogram.file_id import FileId, FileType, PHOTO_TYPES, DOCUMENT_TYPES

log = logging.getLogger(__name__)

# For how long the topic of a message from an update is kept for the next messages of the topic, and for how long to
# do without it when it can't be read
TOPIC_CACHE_SECONDS = 300
TOPIC_RETRY_SECONDS = 30


PyromodConfig = SimpleNamespace(
    timeout_handler=None,
    stopped_handler=None,
    throw_exceptions=True,
    unallowed_click_alert=True,
    unallowed_click_alert_text=("[pyromod] You're not expected to click this button."),
)
    

async def ainput(prompt: str = "", *, hide: bool = False):
    """Just like the built-in input, but async"""
    with ThreadPoolExecutor(1) as executor:
        func = functools.partial(getpass if hide else input, prompt)
        return await asyncio.get_event_loop().run_in_executor(executor, func)


def get_input_media_from_file_id(
    file_id: str,
    expected_file_type: FileType = None,
    ttl_seconds: int = None,
    has_spoiler: bool = None
) -> Union["raw.types.InputMediaPhoto", "raw.types.InputMediaDocument"]:
    try:
        decoded = FileId.decode(file_id)
    except Exception:
        raise ValueError(
            f'Failed to decode "{file_id}". The value does not represent an existing local file, '
            f"HTTP URL, or valid file id."
        )

    file_type = decoded.file_type

    if expected_file_type is not None and file_type != expected_file_type:
        raise ValueError(f"Expected {expected_file_type.name}, got {file_type.name} file id instead")

    if file_type in (FileType.THUMBNAIL, FileType.CHAT_PHOTO):
        raise ValueError(f"This file id can only be used for download: {file_id}")

    if file_type in PHOTO_TYPES:
        return raw.types.InputMediaPhoto(
            id=raw.types.InputPhoto(
                id=decoded.media_id,
                access_hash=decoded.access_hash,
                file_reference=decoded.file_reference
            ),
            spoiler=has_spoiler,
            ttl_seconds=ttl_seconds
        )

    if file_type in DOCUMENT_TYPES:
        return raw.types.InputMediaDocument(
            id=raw.types.InputDocument(
                id=decoded.media_id,
                access_hash=decoded.access_hash,
                file_reference=decoded.file_reference
            ),
            spoiler=has_spoiler,
            ttl_seconds=ttl_seconds
        )

    raise ValueError(f"Unknown file id: {file_id}")


async def add_live_photo_video(
    client: "pyrogram.Client",
    peer: "raw.base.InputPeer",
    media: Union["raw.types.InputMediaUploadedPhoto", "raw.types.InputMediaPhoto", "raw.types.InputMediaPhotoExternal"],
    video: Union[str, "BinaryIO"],
    business_connection_id: str = None
) -> Union["raw.types.InputMediaUploadedPhoto", "raw.types.InputMediaPhoto"]:
    """Make a photo input media a live photo with the given video (a file id, URL, path or file-like object).

    inputMediaPhoto and inputMediaUploadedPhoto can only refer to a video that is on the Telegram servers already:
    like TDLib does for inputPhoto.video, upload a new video first on its own with messages.uploadMedia.
    A photo given by URL is uploaded as well, since inputMediaPhotoExternal can't carry the video.
    """
    if isinstance(video, str) and not os.path.isfile(video) and not re.match("^https?://", video):
        input_video = get_input_media_from_file_id(video, FileType.VIDEO).id
    else:
        if isinstance(video, str) and re.match("^https?://", video):
            video_media = raw.types.InputMediaDocumentExternal(url=video)
        else:
            # Like TDLib: an MPEG-4 video of unknown duration and size that must stay a video without sound too
            video_media = raw.types.InputMediaUploadedDocument(
                file=await client.save_file(video),
                mime_type="video/mp4",
                attributes=[raw.types.DocumentAttributeVideo(duration=0, w=0, h=0)],
                nosound_video=True
            )

        uploaded = await client.invoke(
            raw.functions.messages.UploadMedia(
                business_connection_id=business_connection_id,
                peer=peer,
                media=video_media
            )
        )

        input_video = raw.types.InputDocument(
            id=uploaded.document.id,
            access_hash=uploaded.document.access_hash,
            file_reference=uploaded.document.file_reference
        )

    if isinstance(media, raw.types.InputMediaPhotoExternal):
        uploaded = await client.invoke(
            raw.functions.messages.UploadMedia(
                business_connection_id=business_connection_id,
                peer=peer,
                media=raw.types.InputMediaPhotoExternal(url=media.url)
            )
        )

        media = raw.types.InputMediaPhoto(
            id=raw.types.InputPhoto(
                id=uploaded.photo.id,
                access_hash=uploaded.photo.access_hash,
                file_reference=uploaded.photo.file_reference
            ),
            spoiler=media.spoiler,
            ttl_seconds=media.ttl_seconds
        )

    # live_photo and video share their flag
    media.live_photo = True
    media.video = input_video

    return media


async def parse_messages(
    client,
    messages: "raw.types.messages.Messages",
    replies: int = 1,
    business_connection_id: str = None,
    is_scheduled: bool = False,
    sleep_threshold: int = -1
) -> List["types.Message"]:
    users = {i.id: i for i in messages.users}
    chats = {i.id: i for i in messages.chats}
    if hasattr(messages, "topics"):
        topics = {i.id: i for i in messages.topics}
    else:
        topics = None
    if not messages.messages:
        return types.List()

    parsed_messages = []

    for message in messages.messages:
        parsed_messages.append(await types.Message._parse(client, message, users, chats, topics, replies=0, business_connection_id=business_connection_id))

    if replies:
        if not is_scheduled:
            messages_with_replies = {
                i.id: i.reply_to.reply_to_msg_id
                for i in messages.messages
                if (
                    not isinstance(i, raw.types.MessageEmpty)
                    and i.reply_to
                    and isinstance(i.reply_to, raw.types.MessageReplyHeader)
                    and i.reply_to.reply_to_msg_id is not None
                    # A message right in a topic only "replies" to the start of the topic, which is never a reply
                    and (i.reply_to.reply_to_top_id or not i.reply_to.forum_topic)
                )
            }

            message_reply_to_story = {
                i.id: {'user_id': i.reply_to.user_id, 'story_id': i.reply_to.story_id}
                for i in messages.messages
                if not isinstance(i, raw.types.MessageEmpty) and i.reply_to and isinstance(i.reply_to, raw.types.MessageReplyStoryHeader)
            }

            if messages_with_replies:
                # We need a chat id, but some messages might be empty (no chat attribute available)
                # Scan until we find a message with a chat available (there must be one, because we are fetching replies)
                for m in parsed_messages:
                    if m.chat:
                        chat_id = m.chat.id
                        break
                else:
                    chat_id = 0

                reply_messages = await client.get_messages(
                    chat_id,
                    reply_to_message_ids=messages_with_replies.keys(),
                    replies=replies - 1,
                    sleep_threshold=sleep_threshold
                )

                for message in parsed_messages:
                    reply_id = messages_with_replies.get(message.id, None)

                    for reply in reply_messages:
                        if reply.id == reply_id:
                            if not reply.forum_topic_created:
                                message.reply_to_message = keep_chat(reply, reply_chat(client, message, users, chats))
            if message_reply_to_story:
                for m in parsed_messages:
                    if m.chat:
                        chat_id = m.chat.id
                        break
                else:
                    chat_id = 0

                reply_messages = {}
                for msg_id in message_reply_to_story.keys():
                    reply_messages[msg_id] = await client.get_stories(
                        message_reply_to_story[msg_id]['user_id'],
                        message_reply_to_story[msg_id]['story_id']
                    )

                for message in parsed_messages:
                    if message.id in reply_messages:
                        message.reply_to_story = reply_messages[message.id]
        else:
            for message in parsed_messages:
                if (
                    message.reply_to_message_id
                    and not message.external_reply
                ):
                    message.reply_to_message = await client.get_messages(
                        message.chat.id,
                        message_ids=message.reply_to_message_id,
                        replies=replies - 1,
                        sleep_threshold=sleep_threshold
                    )

    return types.List(parsed_messages)


def parse_deleted_messages(client, update, business_connection_id: str = None) -> List["types.Message"]:
    messages = update.messages
    channel_id = getattr(update, "channel_id", None)

    parsed_messages = []

    for message in messages:
        parsed_messages.append(
            types.Message(
                id=message,
                chat=types.Chat(
                    id=get_channel_id(channel_id),
                    type=enums.ChatType.CHANNEL,
                    client=client
                ) if channel_id is not None else None,
                business_connection_id=business_connection_id,
                client=client
            )
        )

    return types.List(parsed_messages)


def pack_inline_message_id(msg_id: "raw.base.InputBotInlineMessageID"):
    if isinstance(msg_id, raw.types.InputBotInlineMessageID):
        inline_message_id_packed = struct.pack(
            "<iqq",
            msg_id.dc_id,
            msg_id.id,
            msg_id.access_hash
        )
    else:
        inline_message_id_packed = struct.pack(
            "<iqiq",
            msg_id.dc_id,
            msg_id.owner_id,
            msg_id.id,
            msg_id.access_hash
        )

    return base64.urlsafe_b64encode(inline_message_id_packed).decode().rstrip("=")


def unpack_inline_message_id(inline_message_id: str) -> "raw.base.InputBotInlineMessageID":
    padded = inline_message_id + "=" * (-len(inline_message_id) % 4)
    decoded = base64.urlsafe_b64decode(padded)

    if len(decoded) == 20:
        unpacked = struct.unpack("<iqq", decoded)

        return raw.types.InputBotInlineMessageID(
            dc_id=unpacked[0],
            id=unpacked[1],
            access_hash=unpacked[2]
        )
    else:
        unpacked = struct.unpack("<iqiq", decoded)

        return raw.types.InputBotInlineMessageID64(
            dc_id=unpacked[0],
            owner_id=unpacked[1],
            id=unpacked[2],
            access_hash=unpacked[3]
        )


MIN_CHANNEL_ID_OLD = -1002147483647
MIN_CHANNEL_ID = -100999999999999
MAX_CHANNEL_ID = -1000000000000
MIN_CHAT_ID = -999999999999
MAX_USER_ID_OLD = 2147483647
MAX_USER_ID = 999999999999


def get_raw_peer_id(
        peer: Union[
            raw.base.Peer,
            raw.base.RequestedPeer,
            raw.base.InputPeer
        ]
    ) -> Optional[int]:
    """Get the raw peer id from a Peer object"""
    if (
        isinstance(peer, raw.types.PeerUser)
        or isinstance(peer, raw.types.RequestedPeerUser)
        or isinstance(peer, raw.types.InputPeerUser)
    ):
        return peer.user_id

    if (
        isinstance(peer, raw.types.PeerChat)
        or isinstance(peer, raw.types.RequestedPeerChat)
        or isinstance(peer, raw.types.InputPeerChat)
    ):
        return peer.chat_id

    if (
        isinstance(peer, raw.types.PeerChannel)
        or isinstance(peer, raw.types.RequestedPeerChannel)
        or isinstance(peer, raw.types.InputPeerChannel)
    ):
        return peer.channel_id

    return None


def get_peer_id(peer: Union[raw.base.Peer, raw.base.InputPeer]) -> int:
    """Get the non-raw peer id from a Peer object"""
    if (
        isinstance(peer, raw.types.PeerUser)
        or isinstance(peer, raw.types.InputPeerUser)
    ):
        return peer.user_id

    if (
        isinstance(peer, raw.types.PeerChat)
        or isinstance(peer, raw.types.InputPeerChat)
    ):
        return -peer.chat_id

    if (
        isinstance(peer, raw.types.PeerChannel)
        or isinstance(peer, raw.types.InputPeerChannel)
    ):
        return MAX_CHANNEL_ID - peer.channel_id

    raise ValueError(f"Peer type invalid: {peer}")


async def get_offset_peer(
    client: "pyrogram.Client",
    peer: "raw.base.Peer",
    users: Dict[int, "raw.base.User"],
    chats: Dict[int, "raw.base.Chat"]
) -> "raw.base.InputPeer":
    """The input peer of *peer* for the offsets of a list, from the users and chats that came with it or, for min
    peers, from the storage. Pagination goes on without the peer rather than failing for it."""
    if isinstance(peer, raw.types.PeerChat):
        return raw.types.InputPeerChat(chat_id=peer.chat_id)

    if isinstance(peer, raw.types.PeerUser):
        user = users.get(peer.user_id)

        if isinstance(user, raw.types.User) and not user.min and user.access_hash is not None:
            return raw.types.InputPeerUser(user_id=user.id, access_hash=user.access_hash)
    elif isinstance(peer, raw.types.PeerChannel):
        channel = chats.get(peer.channel_id)

        if (
            isinstance(channel, (raw.types.Channel, raw.types.ChannelForbidden))
            and not getattr(channel, "min", False)
            and channel.access_hash is not None
        ):
            return raw.types.InputPeerChannel(channel_id=channel.id, access_hash=channel.access_hash)
    else:
        return raw.types.InputPeerEmpty()

    try:
        return await client.resolve_peer(get_peer_id(peer))
    except (KeyError, ValueError, RPCError):
        return raw.types.InputPeerEmpty()


async def get_next_search_offsets(
    client: "pyrogram.Client",
    r: "raw.base.messages.Messages"
) -> Optional[SimpleNamespace]:
    """Offsets of the page after *r*, a page of results of messages.searchGlobal or channels.searchPosts, taken from
    its raw messages, since a parsed message can lack its chat or date. None at the end of the results: when they all
    came at once (anything but messages.messagesSlice) or the page has no message."""
    if not isinstance(r, raw.types.messages.MessagesSlice):
        return None

    last = next((m for m in reversed(r.messages) if not isinstance(m, raw.types.MessageEmpty)), None)

    if last is None:
        return None

    return SimpleNamespace(
        # As Telegram asks: next_rate, which the last date only stands in for when it's missing
        rate=r.next_rate if r.next_rate is not None else last.date,
        peer=await get_offset_peer(
            client, last.peer_id, {u.id: u for u in r.users}, {c.id: c for c in r.chats}
        ),
        id=last.id,
        key=(r.next_rate, last.date, get_peer_id(last.peer_id), last.id)
    )


def get_accuracy_radius(horizontal_accuracy: Optional[float]) -> Optional[int]:
    """The accuracy radius of a point in whole meters, as Telegram takes it: horizontal accuracies are floats in the
    Bot API, which can't be written as the int Telegram wants, and are at most 1500 meters, as TDLib keeps them."""
    if horizontal_accuracy is None or horizontal_accuracy <= 0:
        return None

    return min(math.ceil(horizontal_accuracy), 1500)


# Media whose file isn't on Telegram yet: an upload, or the address of a file Telegram downloads
MEDIA_TO_UPLOAD = (
    raw.types.InputMediaUploadedPhoto, raw.types.InputMediaPhotoExternal,
    raw.types.InputMediaUploadedDocument, raw.types.InputMediaDocumentExternal
)


async def get_business_media(
    client: "pyrogram.Client",
    peer: "raw.base.InputPeer",
    media: "raw.base.InputMedia",
    business_connection_id: str
) -> "raw.base.InputMedia":
    """The media of a message sent through a business connection, as TDLib sends it: a file to upload is first made
    a photo or a document with messages.uploadMedia, on the main data center where its parts are, and sent by id to
    the data center of the connection, which doesn't have the parts. Other media are sent as they are."""
    if not isinstance(media, MEDIA_TO_UPLOAD):
        return media

    r = await client.invoke(
        raw.functions.messages.UploadMedia(business_connection_id=business_connection_id, peer=peer, media=media)
    )

    if isinstance(r, raw.types.MessageMediaPhoto) and isinstance(r.photo, raw.types.Photo):
        return raw.types.InputMediaPhoto(
            id=raw.types.InputPhoto(id=r.photo.id, access_hash=r.photo.access_hash, file_reference=r.photo.file_reference),
            spoiler=getattr(media, "spoiler", None),
            ttl_seconds=getattr(media, "ttl_seconds", None),
            # The video of a live photo, uploaded already
            live_photo=getattr(media, "live_photo", None),
            video=getattr(media, "video", None)
        )

    if isinstance(r, raw.types.MessageMediaDocument) and isinstance(r.document, raw.types.Document):
        return raw.types.InputMediaDocument(
            id=raw.types.InputDocument(
                id=r.document.id, access_hash=r.document.access_hash, file_reference=r.document.file_reference
            ),
            spoiler=getattr(media, "spoiler", None),
            ttl_seconds=getattr(media, "ttl_seconds", None),
            video_cover=getattr(media, "video_cover", None),
            video_timestamp=getattr(media, "video_timestamp", None)
        )

    raise ValueError(f"Telegram didn't make a file of the media to send: {type(r).__name__}")


def get_peer_type(peer_id: int) -> str:
    if peer_id < 0:
        if MIN_CHAT_ID <= peer_id:
            return "chat"

        if MIN_CHANNEL_ID <= peer_id < MAX_CHANNEL_ID:
            return "channel"
    elif 0 < peer_id <= MAX_USER_ID:
        return "user"

    raise ValueError(f"Peer id invalid: {peer_id}")


def get_channel_id(peer_id: int) -> int:
    return MAX_CHANNEL_ID - peer_id


async def get_input_poll_media(
    client: "pyrogram.Client",
    peer: "raw.base.InputPeer",
    media: Union[
        "types.InputMediaPhoto",
        "types.InputMediaVideo",
        "types.InputMediaAnimation",
        "types.InputMediaAudio",
        "types.InputMediaDocument"
    ] = None
) -> Optional["raw.base.InputMedia"]:
    """The InputMedia of a media attached to a poll, to one of its options or to a quiz explanation.

    As in send_media_group: file ids and URLs are sent as they are, local or in-memory files are uploaded to
    the chat with messages.uploadMedia first. Photos keep their live video, like TDLib's inputPollMediaPhoto.
    """
    input_media = await _get_input_poll_media(client, peer, media)
    live_video = getattr(media, "live_video", None) if isinstance(media, types.InputMediaPhoto) else None

    if input_media is not None and live_video is not None:
        input_media = await add_live_photo_video(client, peer, input_media, live_video)

    return input_media


async def _get_input_poll_media(
    client: "pyrogram.Client",
    peer: "raw.base.InputPeer",
    media: Optional["types.InputMedia"]
) -> Optional["raw.base.InputMedia"]:
    if media is None:
        return None

    file_types = {
        types.InputMediaPhoto: FileType.PHOTO,
        types.InputMediaVideo: FileType.VIDEO,
        types.InputMediaAnimation: FileType.ANIMATION,
        types.InputMediaAudio: FileType.AUDIO,
        types.InputMediaDocument: FileType.DOCUMENT
    }

    if type(media) not in file_types:
        raise ValueError(f"Unsupported poll media: {type(media).__name__}")

    is_photo = isinstance(media, types.InputMediaPhoto)

    if isinstance(media.media, str) and not os.path.isfile(media.media):
        if re.match("^https?://", media.media):
            external = raw.types.InputMediaPhotoExternal if is_photo else raw.types.InputMediaDocumentExternal
            return external(url=media.media)

        return get_input_media_from_file_id(media.media, file_types[type(media)])

    file = await client.save_file(media.media)

    if is_photo:
        uploaded = raw.types.InputMediaUploadedPhoto(file=file)
    else:
        file_name = getattr(media, "file_name", None) or os.path.basename(
            media.media if isinstance(media.media, str) else getattr(media.media, "name", "file")
        )
        attributes = [raw.types.DocumentAttributeFilename(file_name=file_name)]
        mime_type = client.guess_mime_type(file_name)

        if isinstance(media, (types.InputMediaVideo, types.InputMediaAnimation)):
            attributes.append(
                raw.types.DocumentAttributeVideo(
                    supports_streaming=getattr(media, "supports_streaming", None) or None,
                    duration=media.duration,
                    w=media.width,
                    h=media.height
                )
            )
            mime_type = mime_type or "video/mp4"

            if isinstance(media, types.InputMediaAnimation):
                attributes.append(raw.types.DocumentAttributeAnimated())
        elif isinstance(media, types.InputMediaAudio):
            attributes.append(
                raw.types.DocumentAttributeAudio(
                    duration=media.duration,
                    performer=media.performer,
                    title=media.title
                )
            )
            mime_type = mime_type or "audio/mpeg"

        uploaded = raw.types.InputMediaUploadedDocument(
            file=file,
            thumb=await client.save_file(media.thumb) if media.thumb else None,
            mime_type=mime_type or "application/zip",
            attributes=attributes
        )

    r = await client.invoke(raw.functions.messages.UploadMedia(peer=peer, media=uploaded))

    if isinstance(r, raw.types.MessageMediaPhoto):
        return raw.types.InputMediaPhoto(
            id=raw.types.InputPhoto(
                id=r.photo.id,
                access_hash=r.photo.access_hash,
                file_reference=r.photo.file_reference
            )
        )

    return raw.types.InputMediaDocument(
        id=raw.types.InputDocument(
            id=r.document.id,
            access_hash=r.document.access_hash,
            file_reference=r.document.file_reference
        )
    )


def parse_button_style(
    style: Optional["raw.types.KeyboardButtonStyle"]
) -> "tuple[Optional[enums.ButtonStyle], Optional[int]]":
    """Style and icon custom emoji identifier of a keyboard button, as TDLib reads keyboardButtonStyle."""
    if style is None:
        return None, None

    if style.bg_primary:
        button_style = enums.ButtonStyle.PRIMARY
    elif style.bg_danger:
        button_style = enums.ButtonStyle.DANGER
    elif style.bg_success:
        button_style = enums.ButtonStyle.SUCCESS
    else:
        button_style = enums.ButtonStyle.DEFAULT

    return button_style, style.icon


def get_button_style(
    style: Optional["enums.ButtonStyle"],
    icon_custom_emoji_id: Optional[int]
) -> Optional["raw.types.KeyboardButtonStyle"]:
    """The keyboardButtonStyle to send for a button style and icon, or None for the default look."""
    if style in (None, enums.ButtonStyle.DEFAULT) and icon_custom_emoji_id is None:
        return None

    return raw.types.KeyboardButtonStyle(
        bg_primary=style == enums.ButtonStyle.PRIMARY,
        bg_danger=style == enums.ButtonStyle.DANGER,
        bg_success=style == enums.ButtonStyle.SUCCESS,
        icon=icon_custom_emoji_id
    )


def get_premium_duration_month_count(day_count: int) -> int:
    """Convert a Telegram Premium duration in days to months; 0 if it isn't a whole number of months.

    Mirrors TDLib (get_premium_duration_month_count/get_premium_duration_day_count in td/telegram/misc.cpp).
    """
    month_count = max(1, day_count // 30)

    if month_count * 30 + month_count // 3 + month_count // 12 == day_count or day_count % 30 == 0:
        return month_count

    return 0


def btoi(b: bytes) -> int:
    return int.from_bytes(b, "big")


def itob(i: int) -> bytes:
    return i.to_bytes(256, "big")


def sha256(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def xor(a: bytes, b: bytes) -> bytes:
    return bytes(i ^ j for i, j in zip(a, b))


def compute_password_hash(
    algo: raw.types.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow,
    password: str
) -> bytes:
    hash1 = sha256(algo.salt1 + password.encode() + algo.salt1)
    hash2 = sha256(algo.salt2 + hash1 + algo.salt2)
    hash3 = hashlib.pbkdf2_hmac("sha512", hash2, algo.salt1, 100000)

    return sha256(algo.salt2 + hash3 + algo.salt2)


# noinspection PyPep8Naming
def compute_password_check(
    r: raw.types.account.Password,
    password: str
) -> raw.types.InputCheckPasswordSRP:
    algo = r.current_algo

    p_bytes = algo.p
    p = btoi(algo.p)

    g_bytes = itob(algo.g)
    g = algo.g

    B_bytes = r.srp_B
    B = btoi(B_bytes)

    srp_id = r.srp_id

    x_bytes = compute_password_hash(algo, password)
    x = btoi(x_bytes)

    g_x = pow(g, x, p)

    k_bytes = sha256(p_bytes + g_bytes)
    k = btoi(k_bytes)

    kg_x = (k * g_x) % p

    while True:
        a_bytes = os.urandom(256)
        a = btoi(a_bytes)

        A = pow(g, a, p)
        A_bytes = itob(A)

        u = btoi(sha256(A_bytes + B_bytes))

        if u > 0:
            break

    g_b = (B - kg_x) % p

    ux = u * x
    a_ux = a + ux
    S = pow(g_b, a_ux, p)
    S_bytes = itob(S)

    K_bytes = sha256(S_bytes)

    M1_bytes = sha256(
        xor(sha256(p_bytes), sha256(g_bytes))
        + sha256(algo.salt1)
        + sha256(algo.salt2)
        + A_bytes
        + B_bytes
        + K_bytes
    )

    return raw.types.InputCheckPasswordSRP(srp_id=srp_id, A=A_bytes, M1=M1_bytes)


async def parse_text_entities(
    client: "pyrogram.Client",
    text: str,
    parse_mode: enums.ParseMode,
    entities: List["types.MessageEntity"]
) -> Dict[str, Union[str, List[raw.base.MessageEntity]]]:
    if entities:
        # Inject the client instance because parsing user mentions requires it
        for entity in entities:
            entity._client = client

        text, entities = text, [await entity.write() for entity in entities] or None
    else:
        text, entities = (await client.parser.parse(text, parse_mode)).values()

    return {
        "message": text,
        "entities": entities
    }


async def read_messages(
    client: "pyrogram.Client",
    peer: "raw.base.InputPeer",
    ids: List["raw.base.InputMessage"],
    sleep_threshold: int = -1
) -> "raw.base.messages.Messages":
    """Read messages from a chat.

    Outside channels the request has no peer: it finds the ids in all the chats of the account, so the messages of
    other chats are turned into empty ones. This can't be done for replied messages, which can be in other chats.

    The ids that come back empty (deleted, out of reach, or in another chat) keep the chat they were asked in, like the
    Bot API's InaccessibleMessage: the bound methods of their messages need it. Replied messages can be in other chats:
    their callers know which (keep_chat).
    """
    by_id = all(isinstance(i, raw.types.InputMessageID) for i in ids)

    if isinstance(peer, raw.types.InputPeerChannel):
        r = await client.invoke(raw.functions.channels.GetMessages(channel=peer, id=ids), sleep_threshold=sleep_threshold)
        chat_id = get_peer_id(peer)
    else:
        r = await client.invoke(raw.functions.messages.GetMessages(id=ids), sleep_threshold=sleep_threshold)

        if not by_id:
            return r

        chat_id = await client.storage.user_id() if isinstance(peer, raw.types.InputPeerSelf) else get_peer_id(peer)

        r.messages = [
            message if isinstance(message, raw.types.MessageEmpty) or get_peer_id(message.peer_id) == chat_id
            else raw.types.MessageEmpty(id=message.id)
            for message in r.messages
        ]

    if by_id:
        chat = get_raw_peer(chat_id)

        for message in r.messages:
            if isinstance(message, raw.types.MessageEmpty) and message.peer_id is None:
                message.peer_id = chat

    return r


def get_raw_peer(peer_id: int) -> "raw.base.Peer":
    """The Peer of a non-raw id: of a user, a basic group or a channel."""
    peer_type = get_peer_type(peer_id)

    if peer_type == "user":
        return raw.types.PeerUser(user_id=peer_id)

    if peer_type == "chat":
        return raw.types.PeerChat(chat_id=-peer_id)

    return raw.types.PeerChannel(channel_id=get_channel_id(peer_id))


def keep_chat(message: Optional["types.Message"], chat: Optional["types.Chat"]) -> Optional["types.Message"]:
    """A related message that came back empty (deleted, or out of reach) is still one of `chat`: give it, like the Bot
    API's InaccessibleMessage. Without it, its bound methods failed with "'NoneType' object has no attribute 'id'"."""
    if message is not None and message.empty and message.chat is None:
        message.chat = chat

    return message


def reply_chat(client: "pyrogram.Client", message: "types.Message", users: dict, chats: dict) -> Optional["types.Chat"]:
    """The chat of the message that `message` replies to: its own, or another one for a reply to another chat."""
    peer = getattr(getattr(message.raw, "reply_to", None), "reply_to_peer_id", None)

    if peer is not None and get_peer_id(peer) != message.chat.id:
        return types.Chat._parse_peer(client, peer, users, chats, fallback=True)

    return message.chat


async def read_related_message(
    client: "pyrogram.Client",
    chat_id: int,
    sleep_threshold: int = None,
    **kwargs
) -> Optional["types.Message"]:
    """Read a message that completes the one being parsed, or None if it can't be read now.

    What is being parsed mustn't be lost for this: it can be an update, or a message that was already sent. It mustn't
    wait for long either: a long flood wait would keep all the workers of the dispatcher from handling any update, even
    the ones that don't need to read anything. After one of these, nothing is read until it's over.
    """
    if time.monotonic() < client.reads_flood_until:
        return None

    try:
        return await client.get_messages(chat_id, sleep_threshold=sleep_threshold, **kwargs)
    except (FloodWait, FloodPremiumWait) as e:
        if e.value > client.sleep_threshold:
            client.reads_flood_until = time.monotonic() + e.value
    except Exception as e:
        log.debug("Can't read a message related to another one in chat %s: %s", chat_id, e)

    return None


async def read_message_topic(client: "pyrogram.Client", chat_id: int, message_id: int, thread_id: int) -> Optional["types.ForumTopic"]:
    """The topic of a message from an update, which doesn't come with it.

    Reading it for each message would limit topics to a message per round trip and worker, so it's kept for a while, or
    until a message says that the topic changed. A message can go without its topic, so flood waits aren't waited for,
    and the next messages of the topic don't try to read it again right away.
    """
    key = (chat_id, thread_id)
    cached = client.topic_cache[key]

    if cached and time.monotonic() < cached[0]:
        return cached[1]

    message = await read_related_message(client, chat_id, sleep_threshold=0, message_ids=message_id, replies=0)

    # A message deleted before reading it says nothing about its topic
    if getattr(message, "empty", False):
        return None

    topic = getattr(message, "topic", None)
    client.topic_cache[key] = (time.monotonic() + (TOPIC_CACHE_SECONDS if topic else TOPIC_RETRY_SECONDS), topic)

    return topic


async def reachable_entities(client: "pyrogram.Client", entities: List["types.MessageEntity"]) -> List["types.MessageEntity"]:
    """Leave out the mentions of users that can't be reached, which must not prevent a message from being copied."""
    entities = entities or []
    reachable = await parser_utils.get_reachable_users(client, {
        entity.user.id for entity in entities if entity.type == enums.MessageEntityType.TEXT_MENTION and entity.user
    })

    return [
        entity for entity in entities
        if entity.type != enums.MessageEntityType.TEXT_MENTION or (entity.user and entity.user.id in reachable)
    ]


def zero_datetime() -> datetime:
    return datetime.fromtimestamp(0, timezone.utc)


def timestamp_to_datetime(ts: Optional[int]) -> Optional[datetime]:
    return datetime.fromtimestamp(ts) if ts else None


def datetime_to_timestamp(dt: Optional[datetime]) -> Optional[int]:
    return int(dt.timestamp()) if dt else None

async def run_sync(func: Callable[..., TypeVar("Result")], *args: Any, **kwargs: Any) -> TypeVar("Result"):
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, functools.partial(func, *args, **kwargs))

def parse_text_with_entities(client, message: "raw.types.TextWithEntities", users):
    entities = types.List(
        filter(
            lambda x: x is not None,
            [
                types.MessageEntity._parse(client, entity, users)
                for entity in getattr(message, "entities", [])
            ]
        )
    )

    return {
        "text": Str(getattr(message, "text", "")).init(entities) or None,
        "entities": entities or None
    }

async def get_reply_to(
    client: "pyrogram.Client",
    chat_id: Union[int,str] = None,
    reply_to_message_id: int = None,
    reply_to_story_id: int = None,
    message_thread_id: int = None,
    reply_to_monoforum_id: Union[int,str] = None,
    reply_to_chat_id: Union[int,str] = None,
    quote_text: str = None,
    quote_entities: List["types.MessageEntity"] = None,
    quote_offset: int = None,
    parse_mode: "enums.ParseMode" = None,
    reply_to_poll_option: bytes = None
):
    reply_to = None
    reply_to_chat = None
    if reply_to_monoforum_id:
        peer = await client.resolve_peer(reply_to_monoforum_id)
        reply_to = types.InputReplyToMonoforum(
            monoforum_peer=peer
        )
    elif reply_to_message_id or message_thread_id:
        text, entities = (await parse_text_entities(client, quote_text, parse_mode, quote_entities)).values()
        if reply_to_chat_id is not None:
            reply_to_chat = await client.resolve_peer(reply_to_chat_id)
        reply_to = types.InputReplyToMessage(
            reply_to_message_id=reply_to_message_id,
            message_thread_id=message_thread_id,
            reply_to_chat=reply_to_chat,
            quote_text=text,
            quote_entities=entities,
            quote_offset=quote_offset,
            poll_option=reply_to_poll_option
        )
    elif reply_to_story_id:
        peer = await client.resolve_peer(chat_id)
        reply_to = types.InputReplyToStory(
            peer=peer,
            story_id=reply_to_story_id
        )
    return reply_to

def get_first_url(text):
    text = re.sub(r"^\s*(<[\w<>=\s\"]*>)\s*", r"\1", text)
    text = parser_utils.strip_closing_tags(text)

    matches = re.findall(r"(https?):\/\/([\w_-]+(?:(?:\.[\w_-]+)+))([\w.,@?^=%&:\/~+#-]*[\w@?^=%&\/~+#-])", text)

    return f"{matches[0][0]}://{matches[0][1]}{matches[0][2]}" if matches else None


MESSAGE_CONTENT_FIELDS = (
    "text", "entities", "caption", "caption_entities", "media", "has_media_spoiler", "invert_media", "photo",
    "video", "audio", "document", "animation", "sticker", "voice", "video_note", "location", "venue", "contact",
    "web_page_preview", "rich_message"
)


async def parse_message_content(
    client: "pyrogram.Client",
    message: str,
    entities: list,
    media: "raw.base.MessageMedia",
    rich_message: "raw.base.RichMessage",
    reply_markup: "raw.base.ReplyMarkup",
    invert_media: bool,
    users: Dict[int, "raw.base.User"]
) -> Dict[str, Any]:
    """Parse the content of a message that isn't a regular message (ephemeral and welcome messages).

    The content is parsed by Message._parse on a placeholder message in a placeholder private chat, which is then
    dropped from the message cache, so that its identifier can't be taken for the one of a regular message.
    Returns the content attributes and the reply markup.
    """
    # A user id that no real user has; the placeholder is never sent to Telegram
    placeholder_id = -1
    placeholder = raw.types.Message(
        id=0, peer_id=raw.types.PeerUser(user_id=placeholder_id), date=0, message=message or "", entities=entities,
        media=media, rich_message=rich_message, reply_markup=reply_markup, invert_media=invert_media
    )
    # Optional vectors read from the network are empty lists, not None
    placeholder_user = raw.types.User(id=placeholder_id, usernames=[], restriction_reason=[])
    parsed = await types.Message._parse(client, placeholder, {**users, placeholder_id: placeholder_user}, {}, replies=0)
    client.message_cache.store.pop((placeholder_id, 0), None)

    content = {field: getattr(parsed, field, None) for field in MESSAGE_CONTENT_FIELDS}
    content["reply_markup"] = parsed.reply_markup

    return content


async def get_input_message_content(
    client: "pyrogram.Client",
    chat_id: Union[int, str],
    text: Optional[str] = None,
    parse_mode: Optional["enums.ParseMode"] = None,
    entities: Optional[List["types.MessageEntity"]] = None,
    media: Optional["types.InputMedia"] = None,
    rich_message: Optional["types.InputRichMessage"] = None
) -> Dict[str, Any]:
    """The raw text, entities, media and rich message of a message given as a text, an InputMedia (with its caption)
    or an InputRichMessage. Used by ephemeral and welcome messages, which are sent with their own methods."""
    # Here to avoid a circular import: the rich message writer uploads media like this module does
    from pyrogram.types.rich_messages.input_rich_message import RichMessageWriter

    if sum(content is not None for content in (text, media, rich_message)) > 1:
        raise ValueError("Pass only one of text, media and rich_message")

    if rich_message is not None:
        return dict(message="", entities=None, media=None, rich_message=await rich_message.write(client, chat_id))

    if media is not None:
        kinds = {
            types.InputMediaPhoto: "photo",
            types.InputMediaVideo: "video",
            types.InputMediaAnimation: "animation",
            types.InputMediaAudio: "audio",
            types.InputMediaDocument: "document"
        }
        kind = kinds.get(type(media))

        if kind is None:
            raise ValueError(f"Unsupported media: {type(media).__name__}")

        uploaded = await RichMessageWriter(client, chat_id).upload(kind, media)
        spoiler = getattr(media, "has_spoiler", None)
        input_media = (
            raw.types.InputMediaPhoto(id=uploaded, spoiler=spoiler)
            if kind == "photo"
            else raw.types.InputMediaDocument(id=uploaded, spoiler=spoiler)
        )

        if kind == "photo" and getattr(media, "live_video", None) is not None:
            peer = await client.resolve_peer(chat_id) if chat_id is not None else raw.types.InputPeerSelf()
            input_media = await add_live_photo_video(client, peer, input_media, media.live_video)

        caption = await parse_text_entities(client, media.caption or "", media.parse_mode, media.caption_entities)

        return dict(message=caption["message"], entities=caption["entities"], media=input_media, rich_message=None)

    if text is None:
        return dict(message=None, entities=None, media=None, rich_message=None)

    parsed = await parse_text_entities(client, text, parse_mode, entities)

    return dict(message=parsed["message"], entities=parsed["entities"], media=None, rich_message=None)


async def parse_ephemeral_message_updates(
    client: "pyrogram.Client",
    updates: "raw.base.Updates",
    update_type: type
) -> Optional["types.EphemeralMessage"]:
    """The ephemeral message of the first update of *update_type* in the *updates* returned by a request."""
    users = {u.id: u for u in getattr(updates, "users", [])}
    chats = {c.id: c for c in getattr(updates, "chats", [])}

    for update in getattr(updates, "updates", []):
        if isinstance(update, update_type):
            return await types.EphemeralMessage._parse(client, update.message, users, chats)

    return None
