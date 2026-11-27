# Peers, messages and files

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): peer ids and cache; formatting, keyboards, bots; downloads and uploads. When this page and the code disagree, the code is right: every step names its file.

## 11. Peers, IDs and the peer cache

ID formats (`pyrogram/utils.py`):

| Peer | High-level id | Raw id | Notes |
|---|---|---|---|
| user / bot | `id > 0` (≤ 999999999999) | `user_id` | needs `access_hash` |
| basic group | `-999999999999 ≤ id < 0` | `chat_id = -id` | no access hash |
| channel / supergroup / forum | `-100999999999999 ≤ id < -1000000000000` | `channel_id = -1000000000000 - id`, i.e. `-100<channel_id>` | needs `access_hash` |

`utils.get_peer_type(id)` returns `"user"`, `"chat"` or `"channel"`; `utils.get_channel_id(id)` converts between the two channel forms.

Every method that takes `chat_id`/`user_id` accepts an `int` id, a `"@username"`/`"username"`, a `t.me/username` link, a phone number (users only, for saved contacts) or `"me"`/`"self"`. They all go through `Client.resolve_peer` (`pyrogram/methods/advanced/resolve_peer.py`):

1. look the id up in the storage (`storage.get_peer_by_id`);
2. strings: `"me"`/`"self"` → `InputPeerSelf`; usernames → storage (`get_peer_by_username`, entries older than `USERNAME_TTL` = 8 h are ignored), else `contacts.ResolveUsername` and read the storage again; digits-only strings → phone number lookup in storage;
3. ints not in the storage: `users.GetUsers` / `messages.GetChats` / `channels.GetChannels` with `access_hash=0` (works for bots and for peers Telegram lets you see), then the storage again;
4. otherwise `PeerIdInvalid`.

The storage learns peers from every update (`Client.handle_updates` → `fetch_peers`) and every `invoke` result. Practical rules:
- a user account can only address a user/channel it has "met" (in a dialog, a common chat, a message, or by username); call `get_chat("@username")` or `get_users(...)` once, or iterate `get_dialogs()`, to fill the cache;
- `min` peers (partial info in big groups) are not stored;
- for a new session (in-memory or a new session file) the cache starts empty.

## 12. Messages, formatting, keyboards and bots

Formatting (`pyrogram/parser/`, enum `enums.ParseMode`): every method taking `text`/`caption` also takes `parse_mode` and `entities`.
- `ParseMode.DEFAULT` (the client default): Markdown **and** HTML in the same text;
- `ParseMode.MARKDOWN`: Markdown only (HTML special characters are escaped first);
- `ParseMode.HTML`: HTML only; `ParseMode.DISABLED`: plain text;
- explicit `entities=[types.MessageEntity(...)]` override `parse_mode`;
- the text is stripped of leading/trailing whitespace before parsing;
- Markdown: `**bold**`, `__italic__`, `--underline--`, `~~strike~~`, `||spoiler||`, `` `code` ``, ```` ```lang ```` blocks, `>` quote, `**>` expandable quote, `[text](url)`, `[name](tg://user?id=123)`, `![x](tg://emoji?id=N)` custom emoji;
- HTML: `<b>`/`<strong>`, `<i>`/`<em>`, `<u>`, `<s>`/`<del>`/`<strike>`, `<code>`, `<pre language="py">`, `<blockquote expandable>`, `<spoiler>`, `<a href="...">`, `<a href="tg://user?id=123">` (mention, needs a resolvable peer), `<emoji id="N">`, `<tg-time unix="..." format="...">`;
- reading back: `message.text.markdown` / `message.text.html` rebuild the formatted text from entities.

Sending and editing: `send_message`, `send_photo`/`send_video`/`send_document`/… (path, URL, `file_id` or file-like object), `send_media_group`, `edit_message_text`, `delete_messages`, `forward_messages`, `copy_message`; on a `Message`: `reply` (= `reply_text`), `reply_photo`…, `edit` (= `edit_text`), `delete`, `forward`, `copy`, `download`, `pin`, `react`, `click`. Replies: pass `reply_to_message_id` (optionally `reply_to_chat_id`, `quote_text`, and `message_thread_id` for forum topics); `message.reply*(..., quote=None)` replies to that message by default in groups and not in private chats.

Keyboards (`pyrogram/types/bots_and_keyboards/`), bots only (user accounts cannot send keyboards):
- `InlineKeyboardMarkup([[InlineKeyboardButton(text, callback_data=... | url=... | web_app=WebAppInfo(url) | switch_inline_query=... | copy_text=...)]])`: buttons under a message;
- `ReplyKeyboardMarkup([[KeyboardButton(text, request_contact=..., request_location=..., web_app=WebAppInfo(url), ...)]], resize_keyboard=True, one_time_keyboard=..., is_persistent=..., placeholder=...)`, `ReplyKeyboardRemove()`, `ForceReply()`;
- callback buttons: `@app.on_callback_query(filters.regex("^page:"))`, then `await callback_query.answer(text=None, show_alert=None, url=None, cache_time=0)` (always answer, or the client shows a spinner) and `callback_query.edit_message_text(...)` / `edit_message_reply_markup(...)`; `callback_data` is limited to 64 bytes.
- `callback_query.message` is the message with the button: from `app.message_cache` (messages parsed since the start), otherwise read with `get_messages`. When it can't be read now ([section 20](pitfalls.md#20-known-pitfalls-in-this-version), pitfall 11) it has only `id` and `chat`; when Telegram answers `messageEmpty` it is an empty message (below). Its bound methods work either way: editing a deleted message raises `MessageIdInvalid`. Buttons of messages sent in inline mode give `inline_message_id` and `message=None`; `callback_query.edit_message_*` handles both.
- Empty messages (`message.empty`: deleted, or otherwise out of reach, Telegram answers `messageEmpty`), like the Bot API's `InaccessibleMessage`, keep `id` and `chat`: the chat asked in for `get_messages` by id (`utils.read_messages`), the chat of the replied message for `reply_to_message` (another one for replies to other chats), the message's chat for `pinned_message` (with the pinned id). Their bound methods then reach Telegram (`MessageIdInvalid` and the like) instead of failing on `self.chat.id`; `vote_poll`, `stop_poll` and `add_task_to_todo` raise `ValueError("The message has no poll.")` / `("... no to-do list.")`. Deleted messages (`on_deleted_messages`) still have `chat=None` outside channels: Telegram doesn't say the chat.

Mini Apps (Web Apps):
- `KeyboardButton(text, web_app=WebAppInfo(url=...))` (private chats): `Telegram.WebApp.sendData(...)` arrives as a service `Message` with `message.web_app_data` (`.data`, `.button_text`); there is no built-in filter: `filters.create(lambda _, __, m: m.web_app_data is not None)`;
- `InlineKeyboardButton(text, web_app=WebAppInfo(url=...))` (private chats): the Mini App sends `query_id` to your backend, which answers with `await app.answer_web_app_query(query_id, types.InlineQueryResultArticle(title, types.InputTextMessageContent(text)))`;
- menu button: `await app.set_chat_menu_button(menu_button=types.MenuButtonWebApp(text, web_app=WebAppInfo(url=...)))`.

Inline mode: `@app.on_inline_query()` then `await inline_query.answer(results=[types.InlineQueryResultArticle(...)], cache_time=300)`; chosen results arrive through `on_chosen_inline_result` (enable inline feedback in BotFather).

Iterating: `get_chat_history(chat_id, limit=0, offset_id=0, ...)` (users only), `get_dialogs()`, `get_chat_members()`, `search_messages()` are async generators (`async for m in app.get_chat_history(chat_id, limit=100): ...`).

## 13. Files: downloads, uploads, streaming

Key limits (class attributes of `Client`, `pyrogram/client.py`):

| Name | Default | Meaning |
|---|---|---|
| `max_concurrent_transmissions` (constructor) | `1` | number of files transferred at once (one `asyncio.Semaphore` for uploads, one for downloads) |
| `Client.DOWNLOAD_PARTS_IN_FLIGHT` | `4` | parts of one file requested ahead while downloading |
| `Client.UPLOAD_PARTS_IN_FLIGHT` | `4` | parts of one file uploaded at once |
| part size | 1 MiB down, 512 KiB up | `upload.getFile` limit / `upload.saveFilePart` |

Download flow (`download_media` → `handle_download` → `get_file`, `pyrogram/client.py`):
1. `download_media(message_or_file_id, file_name="downloads/", in_memory=False, block=True, progress=None, progress_args=())` decodes the `file_id` (`pyrogram/file_id.py` `FileId.decode`) into a raw `InputFileLocation`;
2. `get_file` takes the download semaphore, gets a media session for the file's DC (`get_media_session`, `pyrogram/methods/messages/inline_session.py`: same DC → a `Session(is_media=True)` with the main auth key; other DC → a new auth key plus `auth.exportAuthorization`/`importAuthorization`), cached in `app.media_sessions` until `stop()`;
3. it keeps up to `DOWNLOAD_PARTS_IN_FLIGHT` `upload.GetFile` requests running ahead (on the DC stored in the `file_id`) and yields 1 MiB chunks in order; CDN redirects (`upload.FileCdnRedirect`) use a sequential path. Errors: `StopTransmission` and `FloodWait` are raised; an exception raised by your `progress` callback is logged once and the download goes on; any other error (e.g. `FileReferenceExpired`, network errors after the session's retries) is logged and ends the download: `download_media` deletes the temp file and returns `None`, while `stream_media` simply ends early without raising;
4. `handle_download` writes chunks to `<file>.temp` (or a `BytesIO` when `in_memory=True`) and renames it once every chunk arrived; on a failure, or `StopTransmission` (raise it inside `progress`, or call `client.stop_transmission()`), it deletes the temp file and returns `None`; `FloodWait` and `CancelledError` delete it and are raised. `progress(current, total, *progress_args)` is called per chunk (sync callbacks run in `app.executor`);
5. `block=False` returns immediately (download runs as a task).

`stream_media(message, limit=0, offset=0)` is an async generator over the same `get_file` (1 MiB chunks), for partial or on-the-fly downloads.

Upload flow (`send_document`/`send_photo`/… → `save_file`, `pyrogram/methods/advanced/save_file.py`):
1. files ≤ 10 MiB use `upload.saveFilePart` (with MD5 computed in order), bigger ones `upload.saveBigFilePart`;
2. `UPLOAD_PARTS_IN_FLIGHT` workers send 512 KiB parts concurrently on the media session of the current DC;
3. `progress` and `StopTransmission` behave as in downloads;
4. the resulting `InputFile`/`InputFileBig` is then used in `messages.sendMedia` (or `messages.uploadMedia`).

`file_id` / `file_unique_id` (`pyrogram/file_id.py`): base64url of a packed `FileId` (dc, media id, access hash, file reference, thumbnail source…). A `file_id` is bound to the account that received it (access hash and file reference); `file_unique_id` is stable across accounts but cannot be used to download.
