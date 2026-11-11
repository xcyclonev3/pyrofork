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

import pyrogram

from pyrogram import raw
from ..object import Object


class Location(Object):
    """A point on the map.

    Parameters:
        longitude (``float``):
            Longitude as defined by sender.

        latitude (``float``):
            Latitude as defined by sender.

        horizontal_accuracy (``int``, *optional*):
            The radius of uncertainty for the location, measured in meters; 0-1500.

        live_period (``int``, *optional*):
            Time relative to the message sending date, during which the location can be updated; in seconds.
            For live locations only.

        heading (``int``, *optional*):
            The direction in which user is moving, in degrees; 1-360. For active live locations only.

        proximity_alert_radius (``int``, *optional*):
            The maximum distance for proximity alerts about approaching another chat member, in meters.
            For sent live locations only.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        longitude: float,
        latitude: float,
        horizontal_accuracy: int = None,
        live_period: int = None,
        heading: int = None,
        proximity_alert_radius: int = None
    ):
        super().__init__(client)

        self.longitude = longitude
        self.latitude = latitude
        self.horizontal_accuracy = horizontal_accuracy
        self.live_period = live_period
        self.heading = heading
        self.proximity_alert_radius = proximity_alert_radius

    @staticmethod
    def _parse(client, geo_point: "raw.types.GeoPoint", live: "raw.types.MessageMediaGeoLive" = None) -> "Location":
        if isinstance(geo_point, raw.types.GeoPoint):
            return Location(
                longitude=geo_point.long,
                latitude=geo_point.lat,
                horizontal_accuracy=geo_point.accuracy_radius,
                live_period=live.period if live else None,
                heading=live.heading if live else None,
                proximity_alert_radius=live.proximity_notification_radius if live else None,
                client=client
            )
