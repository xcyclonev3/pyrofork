# Errors and troubleshooting

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): the error classes; log line → cause → action. When this page and the code disagree, the code is right: every step names its file.

## 15. Errors

All Telegram errors derive from `pyrogram.errors.RPCError` (`pyrogram/errors/rpc_error.py`); classes are generated per error message (`pyrogram/errors/exceptions/`, from `compiler/errors/source/*.tsv`). Each has `.CODE`, `.ID` (e.g. `"FLOOD_WAIT_X"`), `.MESSAGE`, and `.value` for errors with a number (seconds for `FloodWait`, DC for `*Migrate`).

Base classes (`pyrogram.errors`), each with many generated subclasses:

- `SeeOther` (code 303, 4 subclasses)
- `BadRequest` (code 400, 560 subclasses)
- `Unauthorized` (code 401, 9 subclasses)
- `Forbidden` (code 403, 38 subclasses)
- `NotAcceptable` (code 406, 20 subclasses)
- `Flood` (code 420, 9 subclasses)
- `InternalServerError` (code 500, 49 subclasses)
- `ServiceUnavailable` (code 503, 3 subclasses)

Frequent subclasses (all exist in this version): `FloodWait`, `FloodPremiumWait`, `SlowmodeWait`, `PeerIdInvalid`, `ChannelInvalid`, `ChannelPrivate`, `ChatAdminRequired`, `ChatWriteForbidden`, `UserIsBlocked`, `UserDeactivated`, `UserBannedInChannel`, `MessageNotModified`, `MessageIdInvalid`, `MessageDeleteForbidden`, `UsernameNotOccupied`, `UsernameInvalid`, `AuthKeyUnregistered`, `AuthKeyDuplicated`, `SessionPasswordNeeded`, `PhoneCodeInvalid`, `PhoneCodeExpired`, `PhoneMigrate`, `NetworkMigrate`, `FileMigrate`, `FileReferenceExpired`, `QueryIdInvalid`, `BotMethodInvalid`, `UserNotParticipant`, `InviteHashExpired`, `SessionRevoked`, `MessageTooLong`, `MediaCaptionTooLong`, `PeerFlood`, `WebpageMediaEmpty`, `ButtonDataInvalid`, `ReplyMarkupInvalid`


Handling patterns:

```python
import asyncio
from pyrogram.errors import FloodWait, RPCError, PeerIdInvalid, UserIsBlocked, ChatWriteForbidden

async def safe_send(app, chat_id, text):
    try:
        return await app.send_message(chat_id, text)
    except FloodWait as e:            # only raised when e.value > sleep_threshold
        await asyncio.sleep(e.value)
        return await app.send_message(chat_id, text)
    except (UserIsBlocked, ChatWriteForbidden, PeerIdInvalid):
        return None                    # cannot write there: don't retry
    except RPCError as e:
        print(e.ID, e.CODE, e)         # any other Telegram error
```

Non-Telegram exceptions callers see: `ConnectionError` (client not started, already started/stopped), `OSError`/`TimeoutError` (network, after all retries), `asyncio.CancelledError` (task cancelled), `ValueError`/`TypeError` (bad arguments, e.g. invalid peer id format). Reconnection failures do not surface: `Session.start` retries connecting without limit.

## 19. Troubleshooting (log line → cause → action)

| Symptom | Cause | Action |
|---|---|---|
| `[<n>] Retrying "<method>" due to: ...` | network error / 5xx on attempt `<n>` of 10 (`Session.invoke`) | transient: nothing; persistent: check connectivity, proxy, DC |
| `... the handler is closed` / `TCPTransport closed=True` (uvloop) on every request | the session's connection is closed and no restart brought it back | update Pyrogram (restart fixes `854a0026`, `5e32baa4`); restart the process as a workaround |
| the same on many clients at once, with bursts of `Connection timed out` and late callback answers (`QUERY_ID_INVALID`) | the event loop is saturated, so reconnects time out too ([section 16](performance.md#16-concurrency-and-performance)); with hundreds of clients, the storage accessors' `inspect.stack()` used most of the CPU before it was replaced | update Pyrogram; check the CPU and loop lag; fewer clients per process |
| `Task exception was never retrieved ... Session.recv_worker ... 'NoneType' object has no attribute 'read'` or `read() called while another coroutine is already waiting` | two restarts of one session at once (fixed in `854a0026`) | update Pyrogram |
| `Waiting for N seconds before continuing (required by "...")` | `FloodWait` ≤ `sleep_threshold`, auto-sleep | slow down; raise/lower `sleep_threshold` |
| `FloodWait` raised to your code | wait > `sleep_threshold` | sleep `e.value` seconds; reduce request rate |
| `PeerIdInvalid` / `ValueError: Peer id invalid` | peer not in the cache, or wrong id format | meet the peer first ([section 11](messages.md#11-peers-ids-and-the-peer-cache)); use `-100…` ids for channels |
| `AuthKeyUnregistered`, `SessionRevoked`, `UserDeactivated` | session logged out/terminated | log in again; a new session is required |
| `AuthKeyDuplicated` | the same session used from two places at once | never run two processes on one session file/string |
| `Unauthorized: Auth key not found in the system` (from `recv_worker`) | server forgot the auth key (`-404`) | delete the session and log in again |
| `Unable to receive: <Exception>` | unexpected error while reading; the session restarts | if frequent, report with the exception |
| `Server sent transport error: 429 (transport flood)` | too many connections | fewer clients/sessions per IP |
| `download_media` returns `None` | the download failed (the error is logged just before) or was stopped with `StopTransmission` | read the logged error; refresh the message for an expired file reference and retry |
| `Client has not been started yet` (`ConnectionError`) | method called before `start()` / after `stop()` | `await app.start()` first or use `async with app:` |
| `AttributeError: 'NoneType' object has no attribute 'id'` in a bound method of a message (`chat_id=self.chat.id`): `callback_query.message.edit_*()`, `reply_to_message.reply()`, a message from `get_messages` | the message was deleted or out of reach, and its empty message had no chat | update Pyrogram ([section 12](messages.md#12-messages-formatting-keyboards-and-bots), empty messages); catch `MessageIdInvalid` where the message may be gone, `message.empty` tells |
| handlers never run | `no_updates=True`; filters don't match; an earlier handler of the same group matched (only one per group runs) or a lower group raised `StopPropagation`; a listener consumed the update | check [section 10](updates.md#10-handlers-groups-propagation-filters-and-listeners) |
| tasks hang when using `asyncio.run(main())` | `Client` created outside the running loop (binds to another loop) | create the `Client` inside `main()` or use `app.run(main())` |
| event loop blocked (your own watchdog reports stalls) | blocking code in handlers, proxy reconnects, huge sync progress callbacks | move work off the loop ([section 16](performance.md#16-concurrency-and-performance)) |
