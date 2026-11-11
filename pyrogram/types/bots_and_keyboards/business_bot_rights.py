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


from typing import Optional

from pyrogram import raw
from ..object import Object

# Bot API name: raw flag of businessBotRights
RIGHTS = {
    "can_reply": "reply",
    "can_read_messages": "read_messages",
    "can_delete_sent_messages": "delete_sent_messages",
    "can_delete_all_messages": "delete_received_messages",
    "can_edit_name": "edit_name",
    "can_edit_bio": "edit_bio",
    "can_edit_profile_photo": "edit_profile_photo",
    "can_edit_username": "edit_username",
    "can_view_gifts_and_stars": "view_gifts",
    "can_convert_gifts_to_stars": "sell_gifts",
    "can_change_gift_settings": "change_gift_settings",
    "can_transfer_and_upgrade_gifts": "transfer_and_upgrade_gifts",
    "can_transfer_stars": "transfer_stars",
    "can_manage_stories": "manage_stories",
}


class BusinessBotRights(Object):
    """The rights of a business bot over the business account it's connected to.

    Parameters:
        can_reply (``bool``, *optional*):
            True, if the bot can send and edit messages in the private chats that had incoming messages in the last
            24 hours.

        can_read_messages (``bool``, *optional*):
            True, if the bot can mark incoming private messages as read.

        can_delete_sent_messages (``bool``, *optional*):
            True, if the bot can delete messages sent by the bot.

        can_delete_all_messages (``bool``, *optional*):
            True, if the bot can delete all private messages in managed chats.

        can_edit_name (``bool``, *optional*):
            True, if the bot can edit the first and last name of the business account.

        can_edit_bio (``bool``, *optional*):
            True, if the bot can edit the bio of the business account.

        can_edit_profile_photo (``bool``, *optional*):
            True, if the bot can edit the profile photo of the business account.

        can_edit_username (``bool``, *optional*):
            True, if the bot can edit the username of the business account.

        can_view_gifts_and_stars (``bool``, *optional*):
            True, if the bot can view gifts and the amount of Telegram Stars owned by the business account.

        can_convert_gifts_to_stars (``bool``, *optional*):
            True, if the bot can convert regular gifts owned by the business account to Telegram Stars.

        can_change_gift_settings (``bool``, *optional*):
            True, if the bot can change the privacy settings pertaining to gifts for the business account.

        can_transfer_and_upgrade_gifts (``bool``, *optional*):
            True, if the bot can transfer and upgrade gifts owned by the business account.

        can_transfer_stars (``bool``, *optional*):
            True, if the bot can transfer Telegram Stars received by the business account to its own account, or use
            them to upgrade and transfer gifts.

        can_manage_stories (``bool``, *optional*):
            True, if the bot can post, edit and delete stories on behalf of the business account.
    """

    def __init__(
        self,
        *,
        can_reply: bool = None,
        can_read_messages: bool = None,
        can_delete_sent_messages: bool = None,
        can_delete_all_messages: bool = None,
        can_edit_name: bool = None,
        can_edit_bio: bool = None,
        can_edit_profile_photo: bool = None,
        can_edit_username: bool = None,
        can_view_gifts_and_stars: bool = None,
        can_convert_gifts_to_stars: bool = None,
        can_change_gift_settings: bool = None,
        can_transfer_and_upgrade_gifts: bool = None,
        can_transfer_stars: bool = None,
        can_manage_stories: bool = None
    ):
        super().__init__()

        self.can_reply = can_reply
        self.can_read_messages = can_read_messages
        self.can_delete_sent_messages = can_delete_sent_messages
        self.can_delete_all_messages = can_delete_all_messages
        self.can_edit_name = can_edit_name
        self.can_edit_bio = can_edit_bio
        self.can_edit_profile_photo = can_edit_profile_photo
        self.can_edit_username = can_edit_username
        self.can_view_gifts_and_stars = can_view_gifts_and_stars
        self.can_convert_gifts_to_stars = can_convert_gifts_to_stars
        self.can_change_gift_settings = can_change_gift_settings
        self.can_transfer_and_upgrade_gifts = can_transfer_and_upgrade_gifts
        self.can_transfer_stars = can_transfer_stars
        self.can_manage_stories = can_manage_stories

    @staticmethod
    def _parse(rights: "raw.types.BusinessBotRights") -> Optional["BusinessBotRights"]:
        if not isinstance(rights, raw.types.BusinessBotRights):
            return None

        return BusinessBotRights(**{name: bool(getattr(rights, flag, None)) for name, flag in RIGHTS.items()})
