# Using the client

Part of the [AI guide](https://github.com/xcyclonev3/pyrofork/blob/main/AI_GUIDE.md): minimal programs, every Client option. When this page and the code disagree, the code is right: every step names its file.

## 3. Minimal programs

Bot, blocking, simplest form:

```python
from pyrogram import Client, filters

app = Client("my_bot", api_id=12345, api_hash="0123456789abcdef0123456789abcdef", bot_token="123456:ABC-DEF")

@app.on_message(filters.command("start") & filters.private)
async def start(client, message):
    await message.reply("Hello!")

app.run()  # start(), idle() until SIGINT/SIGTERM/SIGABRT, stop()
```

Async program (recommended for anything that does more than handle updates):

```python
import asyncio
from pyrogram import Client, idle

async def main():
    # Create the Client inside the running loop: it binds to the loop current at construction
    app = Client("my_account", api_id=12345, api_hash="0123456789abcdef0123456789abcdef")

    @app.on_message()
    async def log_all(client, message):
        print(message.chat.id, message.text)

    async with app:                      # start() ... stop(), even on errors
        await app.send_message("me", "started")
        await idle()                     # wait for a stop signal; handlers run meanwhile

asyncio.run(main())
```

Several clients: `await compose([app1, app2])` (`pyrogram/methods/utilities/compose.py`) starts them all, waits in `idle()`, then stops them.

Note: `app.run(coroutine)` only runs `coroutine` on the client's loop; it does not start or stop the client. Use `async with app:` (or `await app.start()` / `await app.stop()`) inside it.

## 4. Client configuration

`Client(name, **kwargs)` — `pyrogram/client.py`. Every argument except `name` is keyword-friendly and optional.

| Parameter | Type | Default | Meaning (from the docstring) |
|---|---|---|---|
| `name` | str | required | A name for the client, e.g.: "my_account". |
| `api_id` | int or str | `None` | The *api_id* part of the Telegram API key, as integer or string. |
| `api_hash` | str | `None` | The *api_hash* part of the Telegram API key, as string. |
| `app_version` | str | `Client.APP_VERSION` (`"Pyrogram <version>"`) | Application version. |
| `device_model` | str | `Client.DEVICE_MODEL` (from `platform`) | Device model. |
| `system_version` | str | `Client.SYSTEM_VERSION` (from `platform`) | Operating System version. |
| `system_lang_code` | str | `'en-US'` | System language code sent in `InitConnection`. |
| `lang_code` | str | `'en'` | Code of the language used on the client, in ISO 639-1 standard. |
| `lang_pack` | str | `''` | Language pack name sent in `InitConnection` (empty for third-party apps). |
| `ipv6` | bool | `False` | Pass True to connect to Telegram using IPv6. |
| `alt_port` | bool | `False` | Pass True to connect to Telegram using alternative port (5222). |
| `proxy` | dict | `None` | The Proxy settings as dict. |
| `test_mode` | bool | `False` | Enable or disable login to the test servers. |
| `bot_token` | str | `None` | Pass the Bot API token to create a bot session, e.g.: "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11" Only applicable for new sessions. |
| `session_string` | str | `None` | Pass a session string to load the session in-memory. |
| `use_qrcode` | bool | `False` | Pass True to login using a QR code. |
| `in_memory` | bool | `None` | Pass True to start an in-memory session that will be discarded as soon as the client stops. |
| `mongodb` | dict | `None` | Mongodb config as dict, e.g.: *dict(connection=async_pymongo.AsyncClient("mongodb://..."), remove_peers=False)*. |
| `storage` | storage.Storage | `None` | Custom session storage. |
| `phone_number` | str | `None` | Pass the phone number as string (with the Country Code prefix included) to avoid entering it manually. |
| `phone_code` | str | `None` | Pass the phone code as string (for test numbers only) to avoid entering it manually. |
| `password` | str | `None` | Pass the Two-Step Verification password as string (if required) to avoid entering it manually. |
| `workers` | int | `Client.WORKERS` = `min(32, cpu_count + 4)` | Number of maximum concurrent workers for handling incoming updates. |
| `workdir` | str | `Client.WORKDIR` (directory of the main script) | Define a custom working directory. |
| `plugins` | dict | `None` | Smart Plugins settings as dict, e.g.: *dict(root="plugins")*. |
| `parse_mode` | enums.ParseMode | `pyrogram.enums.ParseMode.DEFAULT` | Set the global parse mode of the client. |
| `no_updates` | bool | `None` | Pass True to disable incoming updates. |
| `skip_updates` | bool | `True` | Pass True to skip pending updates that arrived while the client was offline. |
| `takeout` | bool | `None` | Use a takeout session (`account.initTakeoutSession`); despite the docstring it does not set `no_updates`. |
| `sleep_threshold` | int | `10` | Set a sleep threshold for flood wait exceptions happening globally in this client instance, below which any request that raises a flood wait will be automatically invoked again after sleeping for the required amount of time. |
| `hide_password` | bool | `True` | Pass True to hide the password when typing it during the login. |
| `max_concurrent_transmissions` | int | `1` | Set the maximum amount of concurrent transmissions (uploads & downloads). |
| `client_platform` | enums.ClientPlatform | `pyrogram.enums.ClientPlatform.OTHER` | The platform where this client is running. |
| `max_message_cache_size` | int | `10000` | Set the maximum size of the message cache. Each message takes about 9 KB, more with big texts or media, so about 90 MB at most by default. |
| `max_business_user_connection_cache_size` | int | `10000` | Maximum size of the business connection cache. |

Notes:
- `api_id`/`api_hash` are only required to create a new authorization (empty session); bot tokens still need them.
- `workdir` default: the directory of the main script (`Client.PARENT_DIR = Path(sys.argv[0]).parent`, not resolved; `python bot.py` gives `.`). The session file is `<workdir>/<name>.session`.
- `workers` default: `Client.WORKERS = min(32, os.cpu_count() + 4)`.
- `device_model`, `system_version`, `app_version` default to values from `platform` and the Pyrogram version.
- `takeout=True` wraps requests in `InvokeWithTakeout` (user accounts only) but does not disable updates: pass `no_updates=True` as well. File transfers use media sessions and are not part of the takeout session.

Class attributes you may change before creating clients: `Client.DOWNLOAD_PARTS_IN_FLIGHT = 4`, `Client.UPLOAD_PARTS_IN_FLIGHT = 4`, `Client.UPDATES_WATCHDOG_INTERVAL = 900` (seconds without updates before `updates.GetState`), `Client.MAX_CONCURRENT_TRANSMISSIONS = 1`, `Client.MAX_CACHE_SIZE = 10000`; storage: `pyrogram.storage.sqlite_storage.SQLiteStorage.COMMIT_DELAY = 1`, `pyrogram.storage.FileStorage.VACUUM_FREE_RATIO = 0.25`; network: the `Session` and `TCP` constants in [section 14](requests.md#14-sessions-data-centers-and-reconnects).

Runtime attributes of a started client: `app.me` (`types.User`), `app.is_connected`, `app.is_initialized`, `app.session` (main `Session`), `app.media_sessions` / `app.dc_sessions` (`{dc_id: Session}`), `app.storage`, `app.dispatcher`, `app.executor` (`ThreadPoolExecutor(workers)`), `app.loop`, `app.message_cache`, `app.listeners`, `app.parse_mode` (change with `app.set_parse_mode(mode)`).
