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

"""What the sticker methods send: stickers given by file id or uploaded, and their emoji and keywords."""

import os
import re
from typing import BinaryIO, List, Optional, Union

import pyrogram
from pyrogram import enums, raw
from pyrogram.file_id import FileId, PHOTO_TYPES

# The formats a file name tells; any other file is taken for a static sticker, a WEBP or PNG image
STICKER_FORMATS = {
    "application/x-tgsticker": enums.StickerFormat.ANIMATED,
    "video/webm": enums.StickerFormat.VIDEO
}


def is_new_file(sticker: Union[str, BinaryIO]) -> bool:
    """Whether a sticker is a file to upload (a local file, an HTTP URL or a file-like object) and not a file id."""
    return not isinstance(sticker, str) or os.path.isfile(sticker) or re.match("^https?://", sticker) is not None


def get_input_document(sticker: str) -> "raw.types.InputDocument":
    """The InputDocument of a sticker given by file id: like TDLib, any file id of a document goes."""
    try:
        decoded = FileId.decode(sticker)
    except Exception:
        raise ValueError(f'Failed to decode "{sticker}": the value is not a valid file id') from None

    if decoded.file_type in PHOTO_TYPES:
        raise ValueError(f"Expected a sticker, got {decoded.file_type.name} file id instead")

    if decoded.url is not None:
        raise ValueError(f'The file id "{sticker}" belongs to a web file, which can\'t be a sticker')

    return raw.types.InputDocument(
        id=decoded.media_id,
        access_hash=decoded.access_hash,
        file_reference=decoded.file_reference
    )


async def upload_sticker(
    client: "pyrogram.Client",
    sticker: Union[str, BinaryIO],
    user_id: Union[int, str] = None,
    sticker_format: "enums.StickerFormat" = None,
    is_thumbnail: bool = False
) -> "raw.types.Document":
    """Upload a sticker file (a local file, an HTTP URL or a file-like object) without sending it.

    Like TDLib's uploadStickerFile, which the Bot API uses: static stickers are uploaded as image/png documents
    whatever their image (WEBP or PNG), video stickers as video/webm documents and animated stickers as stickers of
    512x512 (100x100 for a thumbnail). Bots upload into their chat with the owner of the sticker set, since they have
    no chat with themselves.
    """
    if sticker is None:
        # save_file() would give no file for it
        raise ValueError("The sticker file is missing")

    if user_id is None and client.me.is_bot:
        raise ValueError("user_id is required for bots")

    is_url = isinstance(sticker, str) and re.match("^https?://", sticker) is not None

    if isinstance(sticker, str) and not is_url and not os.path.isfile(sticker):
        raise ValueError(f'"{sticker}" is neither an existing local file nor an HTTP URL')

    if sticker_format is None:
        name = sticker if isinstance(sticker, str) else getattr(sticker, "name", None)
        mime_type = client.guess_mime_type(name) if isinstance(name, str) else None
        sticker_format = STICKER_FORMATS.get(mime_type, enums.StickerFormat.STATIC)
    else:
        sticker_format = enums.StickerFormat(sticker_format)

    if is_url and sticker_format != enums.StickerFormat.STATIC:
        raise ValueError("Animated and video stickers can't be uploaded by URL")

    # Before the upload, which a wrong user_id would waste
    peer = await client.resolve_peer(user_id or "me")

    if is_url:
        media = raw.types.InputMediaDocumentExternal(url=sticker)
    elif sticker_format == enums.StickerFormat.ANIMATED:
        size = 100 if is_thumbnail else 512
        media = raw.types.InputMediaUploadedDocument(
            file=await client.save_file(sticker),
            mime_type="application/x-tgsticker",
            attributes=[
                raw.types.DocumentAttributeImageSize(w=size, h=size),
                raw.types.DocumentAttributeSticker(alt="", stickerset=raw.types.InputStickerSetEmpty())
            ]
        )
    else:
        is_video = sticker_format == enums.StickerFormat.VIDEO
        media = raw.types.InputMediaUploadedDocument(
            file=await client.save_file(sticker),
            mime_type="video/webm" if is_video else "image/png",
            attributes=[raw.types.DocumentAttributeFilename(file_name="sticker.webm" if is_video else "sticker.png")]
        )

    r = await client.invoke(raw.functions.messages.UploadMedia(peer=peer, media=media))

    document = getattr(r, "document", None)

    if not isinstance(document, raw.types.Document):
        raise ValueError("Telegram didn't take the file for a sticker file")

    return document


async def get_new_input_document(
    client: "pyrogram.Client",
    sticker: Union[str, BinaryIO],
    user_id: Union[int, str] = None,
    sticker_format: "enums.StickerFormat" = None,
    is_thumbnail: bool = False
) -> "raw.types.InputDocument":
    """The InputDocument of a sticker given by file id, or of a new file once uploaded."""
    if not is_new_file(sticker):
        return get_input_document(sticker)

    document = await upload_sticker(client, sticker, user_id, sticker_format, is_thumbnail)

    return raw.types.InputDocument(
        id=document.id,
        access_hash=document.access_hash,
        file_reference=document.file_reference
    )


def get_emojis(emoji_list: Union[str, List[str]]) -> str:
    """The emoji of a sticker as Telegram takes them: all in one string."""
    emojis = "".join(emoji_list or ())

    if not emojis:
        raise ValueError("At least one emoji is required")

    return emojis


def get_keywords(keywords: Optional[List[str]]) -> str:
    """The search keywords of a sticker as Telegram takes them: separated by commas.

    Like TDLib, commas and line breaks within a keyword become spaces, so that they don't split it.
    """
    if isinstance(keywords, str):
        keywords = [keywords]

    return ",".join(keyword.replace(",", " ").replace("\n", " ") for keyword in keywords or ())
