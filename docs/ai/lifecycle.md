# Lifecycle, authorization and storage

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): start/stop/restart/idle, login, sessions, storage backends. When this page and the code disagree, the code is right: every step names its file.

## 6. Flow: lifecycle (start, stop, restart, run, idle)

`await app.start()` (`pyrogram/methods/utilities/start.py`):
1. `connect()` (`pyrogram/methods/auth/connect.py`): `load_session()` opens the storage; for an empty session it needs `api_id`/`api_hash`, sets DC 2 and creates an auth key (`Auth.create`, `pyrogram/session/auth.py`: Diffie-Hellman exchange); then creates `app.session = Session(...)` and `await session.start()` ([section 14](requests.md#14-sessions-data-centers-and-reconnects)); returns whether a user id is stored (authorized).
2. If not authorized: `Client.authorize()` ([section 7](#7-authorization-sessions-and-storage)).
3. With `takeout=True` on a user account: `account.InitTakeoutSession`.
4. `updates.GetState` (tells the server to start sending updates) and `get_me()` (`users.GetUsers` for the own account), sent together: one round trip for both.
5. If any step above fails: `disconnect()` and re-raise.
6. `app.me` is the account `get_me()` returned.
7. `initialize()` (`pyrogram/methods/auth/initialize.py`): `load_plugins()`, `dispatcher.start()` (creates `workers` dispatcher tasks; when `skip_updates=False`, runs `recover_gaps()`), starts `updates_watchdog`.

`await app.stop(block=True)` (`pyrogram/methods/utilities/stop.py`):
1. `terminate()` (`pyrogram/methods/auth/terminate.py`): finish takeout, `storage.save()`, `dispatcher.stop()` (stops the workers and **clears the handler groups and error handlers**, keeping only the internal `ConversationHandler`), stop and clear `media_sessions` and `dc_sessions`, stop the watchdog.
2. `disconnect()` (`pyrogram/methods/auth/disconnect.py`): `session.stop()` (awaits your `on_disconnect` callback), `storage.close()` (commits pending peers/states).
`block=False` schedules it as a task and returns at once: use it to stop a client from inside one of its own handlers (awaiting `stop()` there would wait for the handler itself).

`await app.restart(block=True)`: `stop()` then `start()`. Because `stop()` clears the handler groups (as upstream Pyrogram does), only plugin handlers come back; handlers added with `@app.on_…`/`add_handler` and error handlers must be added again after a restart. The internal `ConversationHandler` and pending `wait_for_message`/`ask` waiters are kept. With `in_memory=True` and no session string the authorization is lost too (fresh in-memory database).

`app.run(coroutine=None)` (`pyrogram/methods/utilities/run.py`): uses the current event loop's `run_until_complete`, so it cannot be called from a running loop. Without argument: `start()`, `idle()`, `stop()`. With a coroutine: runs only that coroutine.

`await idle()` (`pyrogram/methods/utilities/idle.py`): installs handlers for SIGINT, SIGTERM and SIGABRT (main thread only, replacing existing ones) and sleeps until one arrives. It does not stop clients by itself.

Context managers: `async with app:` = `await start()` … `await stop()` (a `ConnectionError` from `stop` is ignored); `with app:` is the sync equivalent for code without a running loop.

`await app.log_out()`: `auth.LogOut`, `stop()`, then deletes the storage (session file).

## 7. Authorization, sessions and storage

Login (`Client.authorize`, `pyrogram/client.py`), used by `start()` when the storage has no user id:
- **bot**: with `bot_token` → `sign_in_bot` (`auth.ImportBotAuthorization`, switches DC on `UserMigrate`). No prompts.
- **user**, interactive unless `phone_number`, `phone_code`, `password` are given:
  1. prompt `Enter phone number or bot token: ` (a value containing `:` is taken as a bot token; `qrcode` switches to QR login) and a confirmation;
  2. `send_code` (switches DC on `PhoneMigrate`/`NetworkMigrate`), prints where the code was sent;
  3. prompt `Enter confirmation code: ` → `sign_in`; an unregistered number raises `PhoneNumberUnoccupied` (no sign-up flow);
  4. on `SessionPasswordNeeded`: prints the hint, prompt `Enter password (empty to recover): ` (hidden when `hide_password=True`) → `check_password`; empty → recovery code by email.
- **QR**: `use_qrcode=True` (needs the `qrcode` package) prints a QR code for `tg://login?token=...` and waits for `UpdateLoginToken`, refreshing expired tokens.
- Non-interactive services: log in once (locally), then deploy the session file or a session string; never let a server process wait on `input()`.

Storage selection (`Client.__init__`), first match wins:
1. `storage=` a custom `pyrogram.storage.Storage` instance;
2. `session_string=` → `MemoryStorage(name, session_string)`;
3. `in_memory=True` → `MemoryStorage(name)` (discarded on stop);
4. `mongodb=dict(connection=<async Mongo client>, remove_peers=False)` → `MongoStorage` (falls back to `MemoryStorage` with a warning when `pymongo` is missing);
5. otherwise `FileStorage(name, workdir)` → SQLite file `<workdir>/<name>.session`.

`FileStorage`/`MemoryStorage` (`pyrogram/storage/sqlite_storage.py`): tables `sessions` (dc_id, api_id, test_mode, auth_key, date, user_id, is_bot), `peers` (id, access_hash, type, username, phone_number, last_update_on), `usernames`, `update_state` (pts per chat, 0 = common box), `version` (4). The file is opened with `check_same_thread=False`, `timeout=1`; `open()` compacts it (`VACUUM`, which rewrites the whole file in the event loop) only when more than `FileStorage.VACUUM_FREE_RATIO` (0.25) of its pages are free. The accessors (`dc_id()`, `api_id()`, …, also in `MongoStorage`) take the column from their own name with `sys._getframe` (before, `inspect.stack()`: ~10 ms per call on Python 3.12 with Pyrogram loaded, read on every client start and session restart). Commit timing: [section 17](performance.md#17-durability-and-crash-semantics).

Session strings: `await app.export_session_string()` returns URL-safe base64 (no padding, 362 characters) of `struct.pack(">BI?256sQ?", dc_id, api_id, test_mode, auth_key, user_id, is_bot)`. Older 351/356-character strings (without `api_id`) are still accepted. A session string is a full credential: whoever has it controls the account.

Rules:
- one authorization = one running client: using the same session file or string from two processes at once causes `AUTH_KEY_DUPLICATED` and broken updates;
- the session file must stay writable; deleting it logs the account out locally (a new login is needed).
