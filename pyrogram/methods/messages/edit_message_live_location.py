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

from typing import Union

import pyrogram
from pyrogram import raw
from pyrogram import types
from pyrogram import utils
from .raw_media_edit import edit_raw_media


class EditMessageLiveLocation:
    async def edit_message_live_location(
        self: "pyrogram.Client",
        latitude: float,
        longitude: float,
        chat_id: Union[int, str] = None,
        message_id: int = None,
        inline_message_id: str = None,
        live_period: int = None,
        horizontal_accuracy: float = None,
        heading: int = None,
        proximity_alert_radius: int = None,
        reply_markup: "types.InlineKeyboardMarkup" = None,
        business_connection_id: str = None
    ) -> Union["types.Message", bool]:
        """Edit a live location message.

        A location can be edited until its *live_period* expires or editing is explicitly disabled by a call to
        :meth:`~pyrogram.Client.stop_message_live_location`.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            latitude (``float``):
                Latitude of the new location.

            longitude (``float``):
                Longitude of the new location.

            chat_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of the target chat.
                For your personal cloud (Saved Messages) you can simply use "me" or "self".
                For a contact that exists in your Telegram address book you can use his phone number (str).
                You can also use chat public link in form of *t.me/<username>* (str).
                Required if *inline_message_id* is not specified.

            message_id (``int``, *optional*):
                Identifier of the message to edit.
                Required if *inline_message_id* is not specified.

            inline_message_id (``str``, *optional*):
                Identifier of the inline message; for bots only.
                Required if *chat_id* and *message_id* are not specified.

            live_period (``int``, *optional*):
                New period in seconds during which the location can be updated, starting from the message send date.
                If 0x7FFFFFFF is specified, then the location can be updated forever. Otherwise, the new value must
                not exceed the current live period by more than a day, and the live location expiration date must
                remain within the next 90 days. If not specified (or 0), the live period remains unchanged.

            horizontal_accuracy (``float``, *optional*):
                The radius of uncertainty for the location, measured in meters; 0-1500.
                Telegram takes whole meters: a fraction is rounded up.

            heading (``int``, *optional*):
                Direction in which the user is moving, in degrees; 1-360.
                0 means the direction is unknown, like not specifying it.

            proximity_alert_radius (``int``, *optional*):
                The maximum distance for proximity alerts about approaching another chat member, in meters; 1-100000.
                Pass 0 to disable proximity alerts.

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`, *optional*):
                An InlineKeyboardMarkup object; for bots only.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection on behalf of which the message was sent;
                for business bots only. Not for inline messages.

        Returns:
            :obj:`~pyrogram.types.Message` | ``bool``: On success, if the edited message is not an inline message,
            the edited message is returned, otherwise True is returned.
            Its topic isn't read, so *topic* isn't set, only *message_thread_id* and *is_topic_message*.

        Raises:
            ValueError: In case both or neither of *inline_message_id* and the pair of *chat_id* and *message_id* are
            specified, only one of *chat_id* and *message_id* is, or *business_connection_id* is specified for an
            inline message.

        Example:
            .. code-block:: python

                # Move a live location sent in a chat
                await app.edit_message_live_location(
                    51.5007, -0.1246, chat_id=chat_id, message_id=message_id)

                # Also say how accurate it is and where it's heading, and share it for 2 hours from the send date
                await app.edit_message_live_location(
                    51.5007, -0.1246, chat_id=chat_id, message_id=message_id,
                    horizontal_accuracy=25, heading=90, live_period=7200)

                # Bots only: move a live location sent via the bot in inline mode
                await app.edit_message_live_location(
                    51.5007, -0.1246, inline_message_id=inline_message_id)
        """
        # Whole meters, rounded up not to claim more accuracy than given, and none unless positive (like TDLib)
        accuracy_radius = utils.get_accuracy_radius(horizontal_accuracy)

        media = raw.types.InputMediaGeoLive(
            geo_point=raw.types.InputGeoPoint(lat=latitude, long=longitude, accuracy_radius=accuracy_radius),
            heading=heading or None,
            period=live_period or None,
            proximity_notification_radius=proximity_alert_radius
        )

        return await edit_raw_media(
            self, media,
            chat_id=chat_id,
            message_id=message_id,
            inline_message_id=inline_message_id,
            reply_markup=reply_markup,
            business_connection_id=business_connection_id
        )
