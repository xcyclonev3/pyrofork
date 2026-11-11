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

from .alternative_video import AlternativeVideo
from .animation import Animation
from .audio import Audio
from .available_effect import AvailableEffect
from .chat_theme import ChatTheme
from .chat_wallpaper import ChatWallpaper
from .contact import Contact
from .contact_registered import ContactRegistered
from .dice import Dice
from .document import Document
from .draft_message import DraftMessage
from .ephemeral_message import EphemeralMessage
from .external_reply_info import ExternalReplyInfo
from .fixed_text import FixedText
from .formatted_text import FormattedText
from .game import Game
from .giveaway import Giveaway
from .giveaway_launched import GiveawayLaunched
from .giveaway_result import GiveawayResult
from .location import Location
from .mask_position import MaskPosition
from .media_area import MediaArea
from .media_area_channel_post import MediaAreaChannelPost
from .media_area_coordinates import MediaAreaCoordinates
from .message import Message
from .message_draft_stopped import MessageDraftStopped
from .message_entity import MessageEntity
from .message_origin import MessageOrigin
from .message_origin_channel import MessageOriginChannel
from .message_origin_chat import MessageOriginChat
from .message_origin_hidden_user import MessageOriginHiddenUser
from .message_origin_import import MessageOriginImport
from .message_origin_user import MessageOriginUser
from .pending_message import PendingMessage
from .photo import Photo
from .poll import Poll
from .poll_option import PollOption
from .poll_vote_statistics import PollVoteStatistics
from .reaction import Reaction
from .read_participant import ReadParticipant
from .report_option import ReportOption
from .report_result import ReportResult
from .screenshot_taken import ScreenshotTaken
from .paid_messages_waived import PaidMessagesWaived
from .stake_dice_state import StakeDiceState
from .statistical_graph import StatisticalGraph
from .statistical_graph_async import StatisticalGraphAsync
from .statistical_graph_data import StatisticalGraphData
from .statistical_graph_error import StatisticalGraphError
from .sticker import Sticker
from .stickerset import StickerSet
from .stories_privacy_rules import StoriesPrivacyRules
from .stripped_thumbnail import StrippedThumbnail
from .text_composition_style import TextCompositionStyle
from .text_composition_style_example import TextCompositionStyleExample
from .thumbnail import Thumbnail
from .todo_list import TodoList
from .todo_task import TodoTask
from .todo_tasks_added import TodoTasksAdded
from .todo_tasks_completed import TodoTasksCompleted
from .todo_tasks_incompleted import TodoTasksIncompleted
from .venue import Venue
from .video import Video
from .video_note import VideoNote
from .voice import Voice
from .web_app_data import WebAppData
from .web_page import WebPage
from .web_page_empty import WebPageEmpty
from .web_page_preview import WebPagePreview
from .widget import Widget
from .message_reactions import MessageReactions
from .message_reaction_updated import MessageReactionUpdated
from .message_reaction_count_updated import MessageReactionCountUpdated
from .message_reactor import MessageReactor
from .message_story import MessageStory
from .story import Story
from .story_deleted import StoryDeleted
from .story_forward_header import StoryForwardHeader
from .story_skipped import StorySkipped
from .story_views import StoryViews
from .exported_story_link import ExportedStoryLink
from .wallpaper import Wallpaper
from .wallpaper_settings import WallpaperSettings
from .transcribed_audio import TranscribedAudio
from .translated_text import TranslatedText
from .text_quote import TextQuote
from .welcome_message import WelcomeMessage

__all__ = [
    "AlternativeVideo",
    "Animation",
    "Audio",
    "AvailableEffect",
    "ChatTheme",
    "ChatWallpaper",
    "Contact",
    "ContactRegistered",
    "Document",
    "ExternalReplyInfo",
    "Game",
    "Giveaway",
    "GiveawayLaunched",
    "GiveawayResult",
    "Location",
    "MediaArea",
    "MediaAreaChannelPost",
    "MediaAreaCoordinates",
    "Message",
    "MessageEntity",
    "MessageOrigin",
    "MessageOriginChannel",
    "MessageOriginChat",
    "MessageOriginHiddenUser",
    "MessageOriginImport",
    "MessageOriginUser",
    "Photo",
    "Thumbnail",
    "StrippedThumbnail",
    "Poll",
    "PollOption",
    "Sticker",
    "StickerSet",
    "MaskPosition",
    "Venue",
    "Video",
    "VideoNote",
    "Voice",
    "WebPage",
    "WebPageEmpty",
    "WebPagePreview",
    "Widget",
    "Dice",
    "Reaction",
    "WebAppData",
    "MessageReactions",
    "MessageReactionUpdated",
    "MessageReactionCountUpdated",
    "MessageReactor",
    "MessageStory",
    "ReadParticipant",
    "ScreenshotTaken",
    "PaidMessagesWaived",
    "Story",
    "StoryDeleted",
    "StorySkipped",
    "StoryViews",
    "StoryForwardHeader",
    "StoriesPrivacyRules",
    "ExportedStoryLink",
    "Wallpaper",
    "WallpaperSettings",
    "TranscribedAudio",
    "TranslatedText",
    "TextQuote",
    "TodoList",
    "TodoTask",
    "TodoTasksAdded",
    "TodoTasksCompleted",
    "TodoTasksIncompleted",
    "StakeDiceState",
    "FormattedText",
    "TextCompositionStyle",
    "TextCompositionStyleExample",
    "FixedText",
    "StatisticalGraph",
    "StatisticalGraphData",
    "StatisticalGraphAsync",
    "StatisticalGraphError",
    "PollVoteStatistics",
    "PendingMessage",
    "MessageDraftStopped",
    "DraftMessage",
    "EphemeralMessage",
    "WelcomeMessage",
    "ReportOption",
    "ReportResult"
]
