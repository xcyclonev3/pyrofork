# Requests, sessions and data centers

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): an outgoing request step by step; retries, flood waits, reconnects, media DCs. When this page and the code disagree, the code is right: every step names its file.

## 8. Flow: an outgoing request

Every high-level method ends in `Client.invoke`. Example: `await message.reply("hi")` → `Message.reply_text` → `Client.send_message` → `Client.invoke(raw.functions.messages.SendMessage(...))`.

1. `pyrogram/methods/advanced/invoke.py` `Client.invoke(query, retries=10, timeout=15, sleep_threshold=None)`
   - raises `ConnectionError("Client has not been started yet")` if `not app.is_connected`;
   - wraps the query in `InvokeWithoutUpdates` when `no_updates=True`, and in `InvokeWithTakeout` when a takeout session is active;
   - calls `self.session.invoke(query, retries, timeout, sleep_threshold)` with the call's `sleep_threshold`, or `app.sleep_threshold` when it is `None`;
   - afterwards stores every `users`/`chats` of the result (and of a nested `Updates`) in the peer cache with `fetch_peers` — this is how peers become resolvable later ([section 11](messages.md#11-peers-ids-and-the-peer-cache)).
2. `pyrogram/session/session.py` `Session.invoke`
   - waits up to `WAIT_TIMEOUT` (15 s) for `is_started` (a restart in progress), then continues anyway;
   - loop: `return await self.send(query, timeout=timeout)`;
   - `FloodWait` / `FloodPremiumWait`: if `e.value > sleep_threshold >= 0` the error is raised to the caller, otherwise it logs `[<client name>] Waiting for N seconds before continuing (required by "<query>")`, sleeps and retries (no limit on how many times);
   - `OSError` (includes `TimeoutError` and connection errors), `InternalServerError` (5xx), `ServiceUnavailable`: retried up to `retries` times (default `MAX_RETRIES = 10`) after 0.5 s, by calling `invoke` again (so each retry waits for `is_started` again). It logs `[<n>] Retrying "<query>" due to: <error>`, where `<n>` is the retry number (1–10); only the last retry is logged at WARNING, the others at INFO. After the last retry the error is raised to the caller;
   - any other `RPCError` is raised immediately.
3. `Session.send(data, wait_response=True, timeout=15)`
   - `msg_factory.new(data)` assigns `msg_id` and `seq_no` and serializes the body once;
   - for requests with `RESULT_VECTOR` (bare vectors: the type of their primitive values, or `TLObject` for objects), remembers it to parse the answer;
   - encrypts with `mtproto.pack` (inline for bodies ≤ 64 KiB when nothing of this session is queued in `pyrogram.crypto_executor`, otherwise in that single-thread executor, so payloads keep `msg_id` order);
   - `await self.connection.send(payload)`; an `OSError` there removes the pending result and is raised;
   - waits up to `timeout` for the answer (`self.results[msg_id].event`); no answer → `TimeoutError("Request timed out")`;
   - an `RpcError` answer is turned into the matching exception class (`RPCError.raise_it`), e.g. `FloodWait`, `PeerIdInvalid`.
4. Transport: `pyrogram/connection/connection.py` `Connection.send` → `pyrogram/connection/transport/tcp/tcp_abridged.py` (default `TCPAbridged`) → `TCP.send` (`writer.write` + `drain` under a lock). Any exception there is re-raised as `OSError(e)` (with uvloop a closed transport reads `unable to perform operation on <TCPTransport closed=True ...>; the handler is closed`).
5. Answers come back through the receiving loop ([section 9](updates.md#9-flow-an-incoming-update-from-the-socket-to-your-handler) step 1–3): `Session.handle_packet` matches `rpc_result.req_msg_id` to `self.results[...]`, sets the value and the event.

Consequences for callers:
- a request can take up to `timeout` (15 s) × attempts; with a dead connection and no restart, one call can block for minutes before raising;
- write operations are not idempotent: a retry after a timeout may execute twice on Telegram's side (e.g. two identical messages) if the first attempt arrived but its answer was lost;
- the check is `if e.value > sleep_threshold >= 0: raise`: `sleep_threshold=0` raises every `FloodWait`, a negative value sleeps through every `FloodWait` however long.

## 14. Sessions, data centers and reconnects

Objects (all in `pyrogram/session/` and `pyrogram/connection/`):
- `app.session`: main `Session` to the account's DC (from storage `dc_id`), created in `connect()`;
- `app.media_sessions[dc_id]`: media sessions for transfers (see [section 13](messages.md#13-files-downloads-uploads-streaming)), plus sessions to other DCs used by inline message edits (`get_session`);
- `app.dc_sessions[dc_id]`: regular sessions to other DCs (TON wallet requests);
- `Session` owns one `Connection` (`Connection.connect` tries 3 times, 1 s apart, then `ConnectionError`), one receiving task (`recv_worker`), one ping task (`ping_worker`) and the pending results.

Timing constants (`Session`, `TCP`):

| Constant | Value | Role |
|---|---|---|
| `TCP.TIMEOUT` | 10 s | connect timeout, and max silence on a read before the connection counts as lost |
| `Session.START_TIMEOUT` | 2 s | answer timeout for `Ping`/`InitConnection` while starting |
| `Session.WAIT_TIMEOUT` | 15 s | default request timeout; max wait for `is_started` in `invoke` |
| `Session.PING_INTERVAL` | 5 s | `PingDelayDisconnect(disconnect_delay=WAIT_TIMEOUT + 10)` cadence |
| `Session.MAX_RETRIES` | 10 | retries of a request on network/5xx errors |
| `Session.SLEEP_THRESHOLD` | 10 s | default flood-wait auto-sleep limit (the Client passes its own `sleep_threshold`) |
| `Session.ACKS_THRESHOLD` | 10 | pending acks before a `MsgsAck` is sent |

`Session.start()` loop: create a `Connection` → `connect()` → start `recv_worker` → `InvokeWithLayer(InitConnection(GetConfig))` (2 s; as the first request of the session it gets `BadServerSalt` and is sent again with the server salt, the salt starting at 0; CDN sessions send a `Ping` instead) → start `ping_worker` → `is_started.set()`. Any `OSError`/`RPCError` on the way → `stop()` and try again from the top (no limit); `AuthKeyDuplicated` and other exceptions → `stop()` and raise.

`Session.stop()`: clear `is_started`, stop the ping task, close the connection, wait for `recv_worker` to end, call `disconnect_handler` (main session only).

Restart triggers (each schedules `Session.restart()` = `stop()` + `start()`):
1. `recv_worker` reads `None` (EOF, error, or 10 s without data) or a 4-byte transport error while `is_started` is set; any other exception while reading is logged as `Unable to receive: ...` and handled the same way;
2. `ping_worker` fails to send (`OSError`);
3. `handle_packet` cannot unpack a packet (`ValueError`, e.g. unknown constructor).
A restart asked for while another one runs is ignored (`Session.is_restarting`). A 4-byte error `-404` raises `Unauthorized` ("Auth key not found…") from `recv_worker`; the session stays stopped.

Security checks on every received packet (`pyrogram/crypto/mtproto.py` `unpack`): auth key id, session id, `msg_key` (SHA-256), padding length (12–1024), message length, and `msg_id` (odd, not stale/too far in the future, not seen before) — a mismatch raises `SecurityCheckMismatch` and the packet is dropped.
