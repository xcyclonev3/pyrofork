# Pyrogram guide for AI agents: usage and internal flows

This file explains how to use Pyrogram and how its main flows work inside, with the file and function behind every step, so that an AI (or a human) can trace a behaviour, review code that uses the library, or debug a log without reading the whole code base. It was written against Pyrogram `2.3.72+layer234` (MTProto layer 234). When this guide and the code disagree, the code is right: every section names the files to check.

## 1. How to use this guide

- Terms: `app` is a `pyrogram.Client`; "users" are user accounts (userbots, logged in with a phone number), "bots" are bot accounts (bot token); "raw" means the generated MTProto API in `pyrogram.raw` (`functions`, `types`, `base`).
- Paths are relative to the repository root. `file.py` `Class.method` points to the code of a step.
- Steps are listed in execution order. "Task" means an `asyncio` task running concurrently.
- To answer "where does X happen?":

| Question | Look at |
|---|---|
| what a public method does | `pyrogram/methods/<category>/<method>.py` ([reference](docs/ai/reference/README.md)) |
| how an update becomes a `Message` | `pyrogram/client.py` `handle_updates`, `pyrogram/dispatcher.py`, `pyrogram/types/messages_and_media/message.py` `Message._parse` |
| why a handler did not run | [section 10](docs/ai/updates.md#10-handlers-groups-propagation-filters-and-listeners), `pyrogram/dispatcher.py` `_dispatch_to_handlers`, the handler's `check` in `pyrogram/handlers/` |
| request retries, timeouts, flood waits | `pyrogram/session/session.py` `Session.invoke` / `send` |
| connection, reconnects | `pyrogram/session/session.py` `start/stop/restart/recv_worker/ping_worker`, `pyrogram/connection/` |
| encryption and security checks | `pyrogram/crypto/mtproto.py` |
| login prompts | `pyrogram/client.py` `Client.authorize`, `pyrogram/methods/auth/` |
| session storage | `pyrogram/storage/` |
| a raw TL type or function | `compiler/api/source/main_api.tl` (generated into `pyrogram/raw/`) |

## 2. Quick facts

| Item | Value |
|---|---|
| Import name | `pyrogram` |
| Install | from GitHub: `pip install -U "git+https://github.com/xcyclonev3/pyrofork.git"` (not from PyPI) |
| Version, layer | `2.3.72+layer234`, `pyrogram.raw.all.layer == 234` |
| Python | `>=3.10` (`requires-python = "~=3.10"`) |
| Dependencies | `pyaes`, `pysocks`, `pymediainfo-pyrofork` |
| Optional extras | `speedup` = `tgcrypto-pyrofork` + `uvloop`; `pymongo` for `MongoStorage`; `qrcode` for QR login |
| Concurrency model | `asyncio`; every Client method is a coroutine (sync wrappers exist, see below) |
| Origin | Pyrogram by Dan (delivrance); the copyright holders are named in `NOTICE` and in the file headers |
| License | LGPL-3.0-or-later |

Sync usage: `pyrogram/sync.py` wraps every public coroutine of `Client` and of the types. Inside a running event loop you must `await` them; from plain synchronous code with no running loop, calling them runs them to completion on the main loop (`app.start()`, `app.send_message(...)` without `await`). Mixing both styles in one program is a common source of bugs: prefer async code everywhere.

## 3. Pages

Open only the page the question needs; section numbers are kept, so "section 10" is on the page that lists 10.

| Page | Sections | Contents |
|---|---|---|
| [Using the client](docs/ai/usage.md) | 3, 4 | minimal programs, every Client option |
| [Code map and generated code](docs/ai/architecture.md) | 5, 18 | where each part of the library lives; the raw API and the compilers |
| [Lifecycle, authorization and storage](docs/ai/lifecycle.md) | 6, 7 | start/stop/restart/idle, login, sessions, storage backends |
| [Requests, sessions and data centers](docs/ai/requests.md) | 8, 14 | an outgoing request step by step; retries, flood waits, reconnects, media DCs |
| [Updates and handlers](docs/ai/updates.md) | 9, 10 | an incoming update from the socket to the handler; groups, filters, listeners |
| [Peers, messages and files](docs/ai/messages.md) | 11, 12, 13 | peer ids and cache; formatting, keyboards, bots; downloads and uploads |
| [Errors and troubleshooting](docs/ai/errors.md) | 15, 19 | the error classes; log line → cause → action |
| [Concurrency, performance and durability](docs/ai/performance.md) | 16, 17 | workers, locks, caches; what survives a crash |
| [Known pitfalls](docs/ai/pitfalls.md) | 20 | behaviours of this version that surprise users and reviewers |
| [Reference](docs/ai/reference/README.md) | — | generated from the source: methods by category with their parameters, decorators, filters, bound methods, enums, types |
