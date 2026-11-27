# Concurrency, performance and durability

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): workers, locks, caches; what survives a crash. When this page and the code disagree, the code is right: every step names its file.

## 16. Concurrency and performance

- Everything runs on one asyncio event loop (one CPU core for Python code, GIL). Receiving, decrypting small messages, parsing and handlers share it.
- Many clients in one process share that loop. When it is saturated (the process at 100% of a core, callbacks seconds late), the timeouts of [section 14](requests.md#14-sessions-data-centers-and-reconnects) fire before the answers are read: reads count as silent connections, connects and session starts time out (`Unable to connect due to network issues: Connection timed out`), so sessions reconnect in a loop and requests fail after their retries (`[10] Retrying ... the handler is closed`); bots answer callback queries too late (`QUERY_ID_INVALID`). Measure the lag (time an `asyncio.sleep(1)`), profile (`py-spy`), and split the clients over several processes when one core is not enough.
- `async def` handlers run as tasks on that loop: never block in them (no `time.sleep`, no blocking I/O, no heavy CPU); use `await asyncio.sleep`, async libraries, or `await app.loop.run_in_executor(...)` / a `ProcessPoolExecutor` for CPU work.
- plain `def` handlers (except `MessageHandler`, `CallbackQueryHandler` and `BotBusinessMessageHandler`, which call them on the loop thread, see [section 10](updates.md#10-handlers-groups-propagation-filters-and-listeners)) and sync progress callbacks run in `app.executor` (a `ThreadPoolExecutor` with `workers` threads); they still hold the GIL for Python code.
- `workers` (default `min(32, cpu_count + 4)`) is also the number of dispatcher tasks consuming updates; they dispatch concurrently (each holds only its own lock, which `add_handler`/`remove_handler` take to change the handler list safely), so a slow handler only occupies its own worker and update order across workers is not guaranteed. Set `workers=1` for strictly sequential handling.
- AES (TgCrypto) and SHA-256 release the GIL for data ≥ 2 KiB; messages > 64 KiB (file parts) are packed/unpacked in `pyrogram.crypto_executor`, so file crypto overlaps with the loop.
- Install the speedups: `pip install -U tgcrypto-pyrofork uvloop` (the `speedup` extra of the package lists the same two). Without TgCrypto, crypto falls back to pure-Python `pyaes` and is much slower. uvloop is never enabled by Pyrogram itself: call `uvloop.install()` before creating the `Client` (or `uvloop.run(main())` on Python 3.12+).
- Measured on one core (Python 3.10, offline benchmark `benchmarks/bench_pipeline.py`): ~3,600 updates/s from packet to handler with an in-memory session, ~3,900/s with a session file; Python 3.13 ~5,100/s. Optional app-level gains: `uvloop` (~8%), `gc.collect(); gc.freeze()` after `start()` (~20% less time, the API module creates ~114k long-lived objects).
- Transfers: raise `max_concurrent_transmissions` to move several files at once; `DOWNLOAD_PARTS_IN_FLIGHT`/`UPLOAD_PARTS_IN_FLIGHT` are conservative (4) on purpose (flood limits for normal accounts).
- Proxies: the proxy handshake (`TCP._connect_via_proxy`, PySocks) runs synchronously and blocks the event loop during every (re)connect.

## 17. Durability and crash semantics

- Session values (`dc_id`, `auth_key`, `user_id`, `is_bot`, `date`, …) are committed to the storage immediately.
- Peers (`update_peers`, `update_usernames`) and update states (`update_state`, pts per channel) are committed together at most `SQLiteStorage.COMMIT_DELAY` (1 s) after they change, and on `save()` / `close()` (`Client.stop` calls both). A hard kill (SIGKILL, OOM, power loss) can lose the last second of them; `SQLiteStorage.COMMIT_DELAY = 0` commits on the next loop iteration instead.
- `skip_updates=True` (default): updates that arrived while the client was offline are not fetched. `skip_updates=False`: at start the dispatcher calls `Client.recover_gaps()` which runs `updates.getDifference`/`updates.getChannelDifference` from the stored states; after a hard kill, updates of the last second may be delivered again (handlers must tolerate duplicates).
- `idle()` handles SIGINT, SIGTERM and SIGABRT, so `systemctl stop`/`docker stop` end with a normal `stop()`.
