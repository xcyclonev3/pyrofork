# Updates and handlers

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): an incoming update from the socket to the handler; groups, filters, listeners. When this page and the code disagree, the code is right: every step names its file.

## 9. Flow: an incoming update, from the socket to your handler

1. **Receive** (`pyrogram/session/session.py`): `recv_worker` reads one packet at a time (`Connection.recv` → `TCPAbridged.recv` → `TCP.recv`) and starts a task `handle_packet(packet)` for each.
2. **Decrypt and check** (`handle_packet` → `pyrogram/crypto/mtproto.py` `unpack`): packets ≤ 64 KiB are unpacked inline, bigger ones in `pyrogram.crypto_executor` (order kept). Security checks as in [section 14](requests.md#14-sessions-data-centers-and-reconnects). Each inner message is acked later (`MsgsAck`).
3. **Route**: `RpcResult`, `Pong`, `BadServerSalt`, `BadMsgNotification`, `FutureSalts` resolve pending requests ([section 8](requests.md#8-flow-an-outgoing-request)). Every other body (an `Updates` container) becomes a task `app.handle_updates(body)`. Containers can therefore be handled concurrently.
4. **`Client.handle_updates`** (`pyrogram/client.py`):
   - `Updates` / `UpdatesCombined`: `fetch_peers(users)` and `fetch_peers(chats)` (peer cache, [section 11](messages.md#11-peers-ids-and-the-peer-cache)), builds `users = {id: raw User}` and `chats = {id: raw Chat/Channel}` (raw ids, not `-100…` ids). Then, for each update in the container:
     - if it has a `pts`, saves the state `(channel id or 0, pts, None, date, None)` with `storage.update_state`;
     - for an `UpdateNewChannelMessage` whose peers were `min`, calls `channels.GetChannelDifference` for that one message to get full peers; if that fails (any `RPCError`, or `OSError` such as a connection still down after the retries) the update is queued with the min peers;
     - enqueues `(update, users, chats)` on `app.dispatcher.updates_queue`.
   - `UpdateShortMessage` / `UpdateShortChatMessage`: saves the state, calls `updates.GetDifference` and enqueues the first new message (as `UpdateNewMessage`) or the first other update; if the request fails, it logs `Unable to get the message of a short update: ...` and the update is dropped.
   - `UpdateShort`: enqueues `(update.update, {}, {})`.
   - `UpdatesTooLong`: only logged (no difference is fetched); a watchdog (`Client.updates_watchdog`) calls `updates.GetState` after 15 minutes without updates (a failure is logged as `Unable to get the update state: ...` and the watchdog goes on).
5. **Dispatcher workers** (`pyrogram/dispatcher.py`): `workers` tasks loop on `updates_queue.get()`. For each item: find the parser for the exact raw type (`Dispatcher.update_parsers`), build the high-level object (e.g. `types.Message._parse`), then go through the handler groups ([section 10](#10-handlers-groups-propagation-filters-and-listeners)).
6. **Your callback** runs with `(client, parsed_update)`, or `(client, update, users, chats)` for `RawUpdateHandler`.

Raw update → parsed type → handler class (from `Dispatcher.__init__`; raw types without a parser reach only `RawUpdateHandler`):

| Raw update type(s) | Handler class (decorator) | Callback receives |
|---|---|---|
| `UpdateNewMessage`, `UpdateNewChannelMessage`, `UpdateNewScheduledMessage` | `MessageHandler` (`on_message`) | `Message` |
| `UpdateEditMessage`, `UpdateEditChannelMessage` | `EditedMessageHandler` (`on_edited_message`) | `Message` |
| `UpdateDeleteMessages`, `UpdateDeleteChannelMessages` | `DeletedMessagesHandler` (`on_deleted_messages`) | `list[Message]` (only ids/chat known) |
| `UpdateBotCallbackQuery`, `UpdateInlineBotCallbackQuery`, `UpdateBusinessBotCallbackQuery`, `UpdateEphemeralBotCallbackQuery` | `CallbackQueryHandler` (`on_callback_query`) | `CallbackQuery` |
| `UpdateBotInlineQuery` | `InlineQueryHandler` (`on_inline_query`) | `InlineQuery` |
| `UpdateBotInlineSend` | `ChosenInlineResultHandler` (`on_chosen_inline_result`) | `ChosenInlineResult` |
| `UpdateUserStatus` | `UserStatusHandler` (`on_user_status`) | `User` |
| `UpdateMessagePoll` | `PollHandler` (`on_poll`) | `Poll` |
| `UpdateChatParticipant`, `UpdateChannelParticipant`, `UpdateBotStopped` | `ChatMemberUpdatedHandler` (`on_chat_member_updated`) | `ChatMemberUpdated` |
| `UpdateBotChatInviteRequester` | `ChatJoinRequestHandler` (`on_chat_join_request`) | `ChatJoinRequest` |
| `UpdateJoinChatWebViewDecision` | `ChatJoinResultHandler` (`on_chat_join_result`) | join result |
| `UpdateStory` | `StoryHandler` (`on_story`) | `Story` |
| `UpdateBotShippingQuery` / `UpdateBotPrecheckoutQuery` | `ShippingQueryHandler` / `PreCheckoutQueryHandler` | `ShippingQuery` / `PreCheckoutQuery` |
| `UpdateBotMessageReaction` / `UpdateBotMessageReactions` | `MessageReactionUpdatedHandler` / `MessageReactionCountUpdatedHandler` | reaction updates |
| `UpdateBotNewBusinessMessage`, `UpdateBotEditBusinessMessage`, `UpdateBotDeleteBusinessMessage`, `UpdateBotBusinessConnect`, `UpdateNewBotConnection` | `BotBusinessMessageHandler`, `EditedBotBusinessMessageHandler`, `DeletedBotBusinessMessagesHandler`, `BotBusinessConnectHandler`, `BusinessConnectedBotHandler` | business objects |
| `UpdateBotPurchasedPaidMedia` | `PurchasedPaidMediaHandler` | `PurchasedPaidMedia` |
| `UpdateBotStarsSubscription` | `UserSubscriptionUpdatedHandler` | subscription update |
| `UpdateBotGuestChatQuery`, `UpdateManagedBot` | `GuestQueryHandler`, `ManagedBotUpdatedHandler` | |
| `UpdateUserTyping` (some actions) | `PendingMessageHandler`, `MessageDraftStoppedHandler` | |
| `UpdateNewEphemeralMessage`, `UpdateEditEphemeralMessage`, `UpdateDeleteEphemeralMessages` | `EphemeralMessageHandler`, `EditedEphemeralMessageHandler`, `DeletedEphemeralMessagesHandler` | |
| `UpdateWalletState`, `UpdateWalletGaslessInfo`, `UpdateWalletTonConnectSession`, `UpdateWalletTonConnectPendingDisconnect` | `TonWalletStateHandler`, `TonWalletGaslessTransfersInfoHandler`, `TonConnectSessionHandler`, `TonConnectPendingDisconnectHandler` | |
| anything else | `RawUpdateHandler` (`on_raw_update`) | `(update, users, chats)` |

`DisconnectHandler` (`on_disconnect`) is not dispatched: its async callback is awaited by `Session.stop()` of the main session. `ErrorHandler` (`on_error`) is described below.

## 10. Handlers, groups, propagation, filters and listeners

Registration:
- `@app.on_message(filters=None, group=0)` (and every `on_*` decorator) calls `app.add_handler(MessageHandler(func, filters), group)` and returns `func` unchanged.
- `@Client.on_message(...)` (on the class, inside plugin modules) only marks the function; `load_plugins` registers it at start ([section 6](lifecycle.md#6-flow-lifecycle-start-stop-restart-run-idle)). The filter can be passed positionally or as `filters=`, the group as the second positional argument or `group=`; `@Client.on_error(SomeError)` / `errors=` work too.
- `app.add_handler(handler, group=0)` returns `(handler, group)`; the change is applied by a background task once every worker is idle, so a handler added right before an update may miss it. `app.remove_handler(handler, group)` works the same way.

Dispatch (`Dispatcher._dispatch_to_handlers`), for each update:
1. groups run in ascending order (`group=-1` before `0` before `1`); handlers inside a group run in insertion order;
2. a handler matches when it is of the update's handler class (or a `RawUpdateHandler`) and `await handler.check(client, update)` is true (its filters pass). Exceptions in filters are logged and count as "no match";
3. **after the first matching handler of a group runs, the rest of that group is skipped** and dispatch goes on with the next group;
4. `raise pyrogram.StopPropagation` (or `update.stop_propagation()`) in a callback stops all later groups; `raise pyrogram.ContinuePropagation` (or `update.continue_propagation()`) lets the next handlers of the same group be checked;
5. any other exception in a callback goes to the error handlers (for raw update types without a parser, which only `RawUpdateHandler`s receive, it is logged as `Unhandled exception` instead), then the group ends as in step 3.

Error handlers: `@app.on_error(errors=None)` / `ErrorHandler(callback, errors)` with `errors` an exception class or a tuple (default `Exception`). The first one whose class matches is awaited as `callback(client, update, exception)` (must be `async def`). Without a matching error handler the dispatcher logs `Unhandled exception: <error>` with the traceback (logger `pyrogram.dispatcher`).

Callback style:
- **Use `async def` callbacks.** `MessageHandler`, `CallbackQueryHandler` and `BotBusinessMessageHandler` call the callback on the event-loop thread (`pyrogram/handlers/handler.py` `run_callback`) and await what it returns when that is awaitable: a plain `def` callback blocks the loop while it runs, and a Pyrogram call made inside it only runs if it is returned (`return message.reply(...)`). Other handler classes run plain `def` callbacks in `app.executor` (`Dispatcher._execute_handler`).
- Sync filters run in an executor; async filters are awaited.

Filters (`pyrogram/filters.py`): combine with `&`, `|`, `~`. Custom filters:

```python
from pyrogram import filters

def admin_only(ids):
    async def func(flt, client, update):            # sync functions work too
        return update.from_user and update.from_user.id in flt.ids
    return filters.create(func, "AdminOnly", ids=set(ids))   # extra kwargs become attributes of flt

@app.on_message(filters.command("ban", prefixes=["/", "!"]) & admin_only([123456]))
async def ban(client, message):
    target = message.command[1] if len(message.command) > 1 else None   # command parts are set by filters.command
```

`filters.command(commands, prefixes="/", case_sensitive=False)` sets `message.command` (list: command name then arguments); `filters.regex(pattern, flags=0)` sets `update.matches` (list of match objects). The full list of filters is in the [reference](reference/README.md).

Listeners (pyromod-style, `pyrogram/methods/pyromod/`, types `Listener` and `Identifier` in `pyrogram/types/pyromod/`):
- `await app.listen(filters=None, listener_type=ListenerTypes.MESSAGE, timeout=None, unallowed_click_alert=True, chat_id=None, user_id=None, message_id=None, inline_message_id=None)` returns the next matching `Message` (or `CallbackQuery` with `ListenerTypes.CALLBACK_QUERY`);
- `await app.ask(chat_id, text, filters=None, listener_type=..., timeout=None, ...)` sends `text` then listens; the answer has `.sent_message`;
- `await app.stop_listening(listener_type=..., chat_id=None, user_id=None, message_id=None, inline_message_id=None)`, `app.register_next_step_handler(callback, filters=None, ...)`;
- bound helpers: `chat.listen/ask/stop_listening`, `user.listen/ask/stop_listening`, `message.wait_for_click(from_user_id=None, timeout=None, filters=None, alert=True)`;
- on timeout: `pyrogram.errors.ListenerTimeout` (when `pyrogram.utils.PyromodConfig.throw_exceptions` is true, the default), `ListenerStopped` when stopped; configure `PyromodConfig.timeout_handler`, `stopped_handler` (sync or async functions), `unallowed_click_alert`, `unallowed_click_alert_text`; `stop_listener` on a listener from `register_next_step_handler` just removes it;
- how they resolve: only `MessageHandler`, `CallbackQueryHandler` and `BotBusinessMessageHandler` look at listeners. When a listener matches the update (chat/user/message ids from the `Identifier`, `None` = any) and its filters pass, the handler's `check` succeeds even if the handler's own filters fail, the listener's future gets the update, **your callback is not called**, and propagation stops. So a `listen()` for messages needs at least one `MessageHandler` registered (any filters), and a callback-query listener needs a `CallbackQueryHandler`;
- `app.wait_for_message(chat_id, filters=None, timeout=None)`, `app.wait_for_callback_query(...)` and `message.ask(text, ...)` use a separate mechanism: the internal `ConversationHandler` that sits first in group 0 (one waiter per chat; a timeout raises `asyncio.TimeoutError`). `message.ask` quotes the message by default in groups, not in private chats.
