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

import os
from pathlib import PurePath
from typing import BinaryIO, Union

import pyrogram
from pyrogram import raw


class SetBusinessAccountProfilePhoto:
    async def set_business_account_profile_photo(
        self: "pyrogram.Client",
        business_connection_id: str,
        *,
        photo: Union[str, BinaryIO] = None,
        video: Union[str, BinaryIO] = None,
        video_start_ts: float = None,
        is_public: bool = None
    ) -> bool:
        """Change the profile photo of a managed business account to a static or an animated one.

        The ``photo`` and ``video`` arguments are mutually exclusive.
        Pass either one as named argument (see examples below).

        .. note::

            Requires the `can_edit_profile_photo` business bot right.

        .. include:: /_includes/usable-by/bots.rst

        Parameters:
            business_connection_id (``str``):
                Unique identifier of the business connection.

            photo (``str`` | ``BinaryIO``, *optional*):
                New static profile photo in the .JPG format.
                Pass a file path as string to upload a new photo that exists on your local machine or
                pass a binary file-like object with its attribute ".name" set for in-memory uploads.
                Profile photos can't be reused, so file ids and URLs aren't accepted.

            video (``str`` | ``BinaryIO``, *optional*):
                New animated profile photo in the MPEG4 format.
                Pass a file path as string to upload a new video that exists on your local machine or
                pass a binary file-like object with its attribute ".name" set for in-memory uploads.
                Profile photos can't be reused, so file ids and URLs aren't accepted.

            video_start_ts (``float``, *optional*):
                Timestamp in seconds of the frame of the *video* that will be used as the static profile photo.
                Defaults to 0.0.

            is_public (``bool``, *optional*):
                Pass True to set the public photo, which will be visible even if the main photo is hidden by the
                privacy settings of the business account. An account can have only one public photo.

        Returns:
            ``bool``: On success, True is returned.

        Raises:
            ValueError: In case neither or both of *photo* and *video* are passed, a file path doesn't exist,
                *video_start_ts* is negative or passed without a *video*, or the business connection isn't found.

        Example:
            .. code-block:: python

                # Set a new profile photo
                await app.set_business_account_profile_photo(connection_id, photo="photo.jpg")

                # Set a new animated profile photo, with the frame at 1.5 seconds as the static photo
                await app.set_business_account_profile_photo(connection_id, video="video.mp4", video_start_ts=1.5)

                # Set the public photo
                await app.set_business_account_profile_photo(connection_id, photo="photo.jpg", is_public=True)
        """
        if (photo is None) == (video is None):
            raise ValueError("Pass either a photo or a video")

        if video_start_ts is not None:
            if video is None:
                raise ValueError("video_start_ts can only be used with a video")

            if video_start_ts < 0:
                raise ValueError("video_start_ts must not be negative")

        # Profile photos can't be reused: say so before uploading anything, rather than failing to open a file id
        for name, file in (("photo", photo), ("video", video)):
            if isinstance(file, (str, PurePath)) and not os.path.isfile(file):
                raise ValueError(f"The {name} must be the path of a local file or a binary file-like object")

        # As TDLib does for the Bot API, the photo isn't set through the business connection: the bot uploads it
        # and names the business account as the user whose photo it sets, so the account is read from the connection
        r = await self.invoke(
            raw.functions.account.GetBotBusinessConnection(
                connection_id=business_connection_id
            )
        )

        user_id = next(
            (
                update.connection.user_id
                for update in getattr(r, "updates", [])
                if isinstance(update, raw.types.UpdateBotBusinessConnect)
            ),
            None
        )

        if user_id is None:
            raise ValueError(f"The business connection {business_connection_id} wasn't found")

        peer = await self.resolve_peer(user_id)

        await self.invoke(
            raw.functions.photos.UploadProfilePhoto(
                bot=raw.types.InputUser(user_id=peer.user_id, access_hash=peer.access_hash),
                file=await self.save_file(photo),
                video=await self.save_file(video),
                video_start_ts=video_start_ts,
                fallback=is_public
            )
        )

        return True
