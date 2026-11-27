# Release Notes

## Pyrofork 2.3.72+layer234

This release updates Pyrogram to Telegram API Layer 234 and covers Bot API 10.5. Compared with 2.3.71 (Layer 233), it
adds 2 methods.

### Highlights

- `set_my_settings` changes the settings of a bot: inline mode, its placeholder and location requests, the share of
  chosen inline results, privacy mode, groups, business connections, managed bots, guest and join request queries,
  topics and their sidebar, communication with other bots, and the mode of callback queries. User accounts change the
  settings of their bots with `bot_id`.
- Users that are bots have the new fields `can_join_groups`, `can_read_all_group_messages`,
  `supports_inline_queries`, `inline_query_placeholder`, `needs_inline_query_location`, `has_main_web_app`, and
  `has_topic_sidebar`.
- `invite_users_to_bot` invites users to the private chat with a bot owned by the account; the bot receives a
  `BotAllowed` service message with the new field `inviter`.
- Expandable quotes of rich messages can hold any blocks (`InputPageBlockExpandableBlockQuote(blocks=...)`,
  `PageBlockExpandableBlockQuote.blocks`), and copies keep them collapsed.

### Upgrade notes

No public method, parameter, attribute, or enum was removed or renamed. `InputPageBlockExpandableBlockQuote(text)`
still sends a quote of a text, and received quotes of a text have both `text` and `blocks`.

## Pyrofork 2.3.71+layer233

This release updates Pyrogram to Telegram API Layer 233 and covers the methods of Bot API 10.4. Compared with 2.3.70
(Layer 230), it adds 42 methods, 24 types, and 2 update handlers.

### Highlights

- Widgets: sending them, their data and the queries they send to bots (`on_widget_query`, `on_shared_widget_query`).
- All the sticker methods of the Bot API, from uploading a file to deleting a set.
- Business accounts: reading messages, name, username, bio, profile photo, gift settings, and deleting gifts.
- Verification of users and chats, user emoji statuses, prepared inline messages, chat boosts, and Premium gifts.
- Live locations, checklists, and suggested posts can be edited; live locations are read.
- Share themes and TON wallet cards of chats.
- Rich messages are copied with their buttons and reply markup; dice, checklists, and stories can be copied.

### Fixes

- Lists read page by page (`get_dialogs`, `search_global`, `search_global_hashtag_messages`, `get_forum_topics`,
  `get_folders`) no longer fail on a dialog without its top message or chat, an empty message, a deleted topic,
  Saved Messages in a folder, or a chat that can't be opened anymore.
- Vectors of small objects at the end of an answer are no longer read as numbers.
- Updates and messages are no longer lost for users Telegram doesn't send along, or for a story that can't be read.
- Business methods that always failed (`delete_business_messages`, `get_business_account_star_balance`,
  `get_business_account_gifts`, `transfer_business_account_stars`, `get_business_connection`, and pinning through a
  business connection) work, and their queries go to the data center of the connection.
- `send_location` with a fractional accuracy, `send_gift` with a plain text, and `send_web_page` with entities no longer
  fail.

### Upgrade notes

No public method, parameter, attribute, or enum was removed or renamed. A few behaviors changed:

- `copy_message` keeps the reply markup of the original message unless another one, or None, is given.
- Rich messages are copied by sending their blocks again rather than as forwards without their author.
- Copies of messages the account didn't send keep only buttons that don't act on behalf of the copying bot: links,
  copy buttons, user profiles, and login buttons as links. Other buttons are disabled.
- `send_web_page` lets Telegram choose the size of the preview unless `large_media` is given, and sends a text without
  the preview if Telegram can't make it.
- `get_dialogs` leaves out dialogs whose chat Telegram doesn't send.
- Users and chats missing from an answer are known by id only instead of raising KeyError.
- Queries through a business connection go to the data center of the connection, as in TDLib.

## Pyrofork 2.3.70+layer230

This repository updates Pyrogram to Telegram API Layer 230. Compared with 2.3.69 (Layer 220), the update adds 139
methods, 177 types, and 14 update handlers.

### Highlights

- Communities, join requests, and community bans.
- Ephemeral messages and configurable welcome messages.
- Expanded polls, rich messages, drafts, and message translation.
- Text composition and summarization features.
- Managed bots, guest queries, secondary usernames, and styled keyboard buttons.
- Member tags, guard bots, and additional group permissions.
- Gift crafting, resale filters, exchange rates, and stake dice.
- Live photos, music in stories, and audio transcription.
- TON wallet operations, backups, NFTs, and TON Connect.
- Telegram's formatted date and TON address entities.

### Upgrade notes

No public method, parameter, attribute, or enum was removed or renamed. A few behaviors changed:

- Joining a group protected by a guard bot can raise GuardBotApprovalRequired.
- GiftedPremium.month_count again stores months; day_count stores the exact duration.
- ChatPermissions also restricts reactions and member tag changes.
- send_poll ignores quiz-only arguments for regular polls.
- Raw API writes reject objects that set only part of fields controlled by the same flag.

See the [quick start](../getting-started/quick-start.md) and [API reference](../api/README.md) for current usage.
