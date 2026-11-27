# Code map and generated code

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): where each part of the library lives; the raw API and the compilers. When this page and the code disagree, the code is right: every step names its file.

## 5. Code map

| Path | Role |
|---|---|
| `pyrogram/client.py` | `Client`: constructor, `authorize`, `load_session`, `load_plugins`, `fetch_peers`, `handle_updates`, `recover_gaps`, `handle_download`, `get_file`, `Cache` |
| `pyrogram/methods/<category>/` | one file per public method, mixed into `Client` through `pyrogram/methods/__init__.py` `Methods` |
| `pyrogram/methods/decorators/` | `on_*` decorators |
| `pyrogram/dispatcher.py` | update queue, parsers, handler groups, error handlers |
| `pyrogram/handlers/` | handler classes (`check` + callback) |
| `pyrogram/filters.py` | built-in filters and `filters.create` |
| `pyrogram/types/` | high-level objects (`Message`, `Chat`, `User`, keyboards…) and their bound methods |
| `pyrogram/enums/` | enumerations (`ChatType`, `ParseMode`, `MessageMediaType`…) |
| `pyrogram/parser/` | Markdown/HTML ↔ entities |
| `pyrogram/session/` | `Session` (MTProto session), `Auth` (auth key creation), message factory, msg ids |
| `pyrogram/connection/` | `Connection`, transports (`TCPAbridged` default, `TCPFull`, `TCPIntermediate`, obfuscated variants) |
| `pyrogram/crypto/` | AES (TgCrypto or pyaes), `mtproto.pack/unpack`, RSA, prime |
| `pyrogram/storage/` | `FileStorage`, `MemoryStorage`, `MongoStorage`, base `Storage` |
| `pyrogram/file_id.py` | `file_id` / `file_unique_id` encoding |
| `pyrogram/errors/` | `RPCError` and generated exception classes |
| `pyrogram/raw/` | generated MTProto API (`all.py`, `base/`, `functions/`, `types/`) plus `core/` (TL primitives, written by hand) |
| `pyrogram/sync.py` | sync wrappers |
| `compiler/api/`, `compiler/errors/`, `compiler/docs/` | generators for `raw/`, `errors/exceptions/`, docs |
| `tests/`, `benchmarks/` | tests (pytest) and offline benchmarks |

## 18. Raw API and generated code

- Call any MTProto function: `await app.invoke(raw.functions.messages.GetFullChat(chat_id=123))`; input peers come from `await app.resolve_peer(chat_id)`; results are raw types (`raw.types.*`), whose `users`/`chats` are cached automatically.
- Raw updates: `@app.on_raw_update()` receives `(client, update, users, chats)` for every update, including those with a high-level handler (put it in its own group if both must run).
- Generated code: `pyrogram/raw/all.py`, `raw/base`, `raw/functions`, `raw/types` come from `compiler/api/source/main_api.tl` (`make api`, or `python compiler/api/compiler.py`); `pyrogram/errors/exceptions/` from `compiler/errors/source/*.tsv`. They are not committed: a source checkout must run the generator before import. Never edit generated files; change the `.tl`/`.tsv` sources and regenerate.
- TL serialization: `pyrogram/raw/core/` (`TLObject.read/write`, primitives `Int`, `Long`, `Bytes`, `String`, `Vector`…). `len(raw_obj)` serializes the object, and `bool(raw_obj)` falls back to it (always True for non-list objects).
