# Known pitfalls

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): behaviours of this version that surprise users and reviewers. When this page and the code disagree, the code is right: every step names its file.

## 20. Known pitfalls in this version

Behaviours checked in the code of this version that surprise users. Treat them as facts when reviewing code; they may change later (check the code).

| # | Pitfall | Where | What to do |
|---|---|---|---|
| 1 | A plain `def` callback for `MessageHandler`, `CallbackQueryHandler` or `BotBusinessMessageHandler` runs on the event-loop thread and blocks it while it runs (an awaitable it returns is awaited); plain `def` callbacks of the other handler classes run in `app.executor` | `pyrogram/handlers/handler.py` `run_callback`, `pyrogram/dispatcher.py` `_execute_handler` | use `async def` callbacks |
| 2 | `restart()` (or `stop()` + `start()`) drops every handler added with `@app.on_…`/`add_handler` and every error handler (as upstream Pyrogram does); only plugins are registered again. The internal `ConversationHandler` and pending `wait_for_message`/`ask` waiters are kept | `pyrogram/dispatcher.py` `Dispatcher.stop` | use plugins, or add your handlers again after a restart |
| 3 | `add_handler`/`remove_handler` apply asynchronously (a task waiting for all dispatcher workers); errors of `remove_handler` are raised inside that task, not to the caller | `pyrogram/dispatcher.py` | register handlers before `start()`; don't rely on immediate effect |
| 4 | `UpdatesTooLong` is only logged: the gap is not fetched until the watchdog's `updates.GetState` (15 min without updates) | `pyrogram/client.py` `handle_updates` | missed updates are only recovered at the next start with `skip_updates=False` |
| 5 | One `wait_for_message`/`wait_for_callback_query` waiter per chat: a second call for the same chat replaces the first | `pyrogram/handlers/conversation_handler.py` | use `app.listen`/`app.ask` for concurrent conversations |
| 6 | Without `include`, `load_plugins` imports modules in `os.walk` order (not sorted) and does not catch import errors: a broken plugin makes `start()` fail | `pyrogram/client.py` `load_plugins` | use explicit `group` numbers for ordering; keep plugins importable |
| 7 | `Client` binds to the event loop current at construction (`self.loop = asyncio.get_event_loop()`); creating it outside the loop that runs it leaves its tasks on another loop (hangs) | `pyrogram/client.py`, `pyrogram/dispatcher.py` | create the Client inside the coroutine passed to `asyncio.run`, or use `app.run()` |
| 8 | Connecting through a proxy blocks the event loop during the proxy handshake on every (re)connect | `pyrogram/connection/transport/tcp/tcp.py` `_connect_via_proxy` | expect short stalls on reconnects when using proxies |
| 9 | In plugin form, passing the filter twice (`@Client.on_message(f, filters=g)`) registers nothing | `pyrogram/methods/decorators/` | pass it once |
| 10 | `message.topic` is only set in messages read from Telegram and in messages from updates, where it can be a few minutes old. Results of sending or editing only have `message_thread_id` and `is_topic_message` | `pyrogram/utils.py` `read_message_topic` | read the topic with `get_messages` or `get_forum_topics_by_id` when it's needed |
| 11 | While parsing a message, as an update or as the result of a request, what it relates to isn't waited for during a flood wait longer than `sleep_threshold`: `reply_to_message` and `topic` can be `None` although the message has them, and `pinned_message` or the `message` of a callback query can have only `id` and `chat` | `pyrogram/utils.py` `read_related_message` | check `reply_to_message_id` before taking a message for no reply, and read what's missing with `get_messages` if needed |
| 12 | `Message.copy()` and `copy_message()` keep the reply markup of the original message and the buttons of rich messages, but of a message the account didn't send (or that wasn't sent via this bot) only links, copy buttons and user profiles stay, login buttons become links, and callbacks, web apps, inline queries, games and payments are disabled | `pyrogram/types/bots_and_keyboards/copied_reply_markup.py`, `pyrogram/types/rich_messages/rich_message_copy.py` | pass `reply_markup=...` to give the copy other buttons |
