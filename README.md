<h1 align="center">Pyrogram</h1>

<p align="center">
    <b>Elegant, modern and asynchronous Telegram MTProto API framework in Python for users and bots</b>
</p>

<p align="center">
    <img alt="Telegram API Layer 234" src="https://img.shields.io/badge/Telegram%20API-Layer%20234-26A5E4?logo=telegram&logoColor=white">
    <img alt="Python 3.10+" src="https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white">
    <a href="COPYING.lesser"><img alt="License: LGPL-3.0-or-later" src="https://img.shields.io/badge/License-LGPL--3.0--or--later-blue"></a>
</p>

<p align="center">
    <a href="#installation">Installation</a>
    •
    <a href="#quick-start">Quick start</a>
    •
    <a href="#whats-new-in-layer-233">What's new</a>
    •
    <a href="https://xcyclonev3.github.io/pyrofork/">Documentation</a>
    •
    <a href="#credits-and-license">Credits</a>
</p>

```python
from pyrogram import Client, filters

app = Client("my_account")


@app.on_message(filters.private)
async def hello(client, message):
    await message.reply("Hello from Pyrogram!")


app.run()
```

**Pyrogram** lets you use the whole Telegram API from Python, either through a user account (a custom client) or as a
bot (an alternative to the Bot API).

This repository keeps Pyrogram up to date with **Telegram API Layer 234**: its schema is identical to the one of the
official apps, and every function the new layers added is available as a high-level method.

## Features

- **Ready**: install it with pip and start building your applications right away.
- **Easy**: makes the Telegram API simple and intuitive, while still allowing advanced usages.
- **Elegant**: low-level details are abstracted and re-presented in a more convenient way.
- **Fast**: boosted by [TgCrypto](https://github.com/pyrogram/tgcrypto), an optional cryptography library written in C.
- **Type-hinted**: methods and types are all type-hinted, enabling excellent editor support.
- **Async**: fully asynchronous, and also usable synchronously if you prefer.
- **Powerful**: full access to the Telegram API, down to every raw function of Layer 234.

## What's new in Layer 234

Compared to release 2.3.71 (Layer 233), this version covers Bot API 10.5:

| Area | Highlights |
|---|---|
| Bot settings | `set_my_settings`: inline mode and its placeholder, privacy mode, groups, business, topics and their sidebar, guest and join request queries, bot-to-bot messages, callback query mode; a user account can change the settings of its bots |
| Bot fields | `User.can_join_groups`, `can_read_all_group_messages`, `supports_inline_queries`, `inline_query_placeholder`, `needs_inline_query_location`, `has_main_web_app`, `has_topic_sidebar` |
| Invitations | `invite_users_to_bot` (the owner invites users to the chat with the bot, as t.me/botinvite); `BotAllowed.inviter` |
| Rich messages | expandable quotes hold any blocks: `InputPageBlockExpandableBlockQuote(blocks=...)`, `PageBlockExpandableBlockQuote.blocks` |

No public method, parameter, attribute or enum was removed or renamed: `InputPageBlockExpandableBlockQuote(text)`
still sends a quote of a text, and `PageBlockExpandableBlockQuote.text` is still set for those.

## What's new in Layer 233

Compared to release 2.3.70 (Layer 230), this version adds 42 methods, 24 types and 2 update handlers, and covers the
methods of Bot API 10.4:

| Area | Highlights |
|---|---|
| Widgets | `send_widget`, `send_shared_widget`, `answer_widget_query`, `edit_message_widget_data`, `edit_shared_widget_data`; `Message.widget`; `on_widget_query` and `on_shared_widget_query` |
| Stickers | `upload_sticker_file`, `replace_sticker_in_set`, `set_sticker_position_in_set`, emoji, keywords and mask positions of stickers, titles and thumbnails of sets, `delete_sticker_set`, `set_chat_sticker_set`, `get_forum_topic_icon_stickers` |
| Business accounts | `read_business_message`, the name, username, bio, profile photo and gift settings of the account, `delete_business_account_gift`; `BotBusinessConnection.rights` |
| Bots | `verify_user`, `verify_chat` and their removal, `set_user_emoji_status`, `save_prepared_inline_message`, `get_user_chat_boosts`, `gift_premium_subscription`, `edit_user_star_subscription` |
| Messages | `edit_message_live_location`, `stop_message_live_location`, `edit_message_checklist`, `approve_suggested_post`, `decline_suggested_post`; live locations are read |
| Chats | share themes (`get_chat_share_theme_backdrops`, `Chat.share_theme`) and TON wallet cards (`Chat.ton_wallet_card`) |
| Copies | rich messages are copied with their buttons and reply markup; link previews keep their address and size; dice, checklists and stories can be copied |

### Upgrading from 2.3.70

No public method, parameter, attribute or enum was removed or renamed. A few behaviours changed:

- `copy_message()` keeps the reply markup of the original message unless `reply_markup` is given (None removes
  it), as `Message.copy()` does. Rich messages are sent again with their blocks instead of being forwarded without
  their author, so that their buttons and reply markup are copied.
- Copies of a message the account didn't send keep only its links, copy buttons and user profiles, and its login
  buttons as links: callbacks, web apps, inline queries, games and payments, which would act on behalf of the copying
  bot, are disabled, as TDLib copies them. A bot copying its own messages keeps all their buttons.
- `send_web_page()` lets Telegram choose the size of the preview unless `large_media` is given (it forced small
  previews before), and sends the text without the preview if Telegram can't make it.
- `get_dialogs()` leaves out dialogs whose chat Telegram doesn't send, and gives `top_message=None` when the top
  message can't be read, instead of failing.
- Parsers no longer raise `KeyError` for users or chats missing from what Telegram sent: they are known by id only
  (e.g. a `User` with only its `id`), so that bound methods and filters still work with them.
- Vectors of objects are always read as objects: answers that came back as lists of ints (e.g. a lone
  `dialogFilterDefault`) are objects now.
- Queries through a business connection go to the data center of the connection, as in TDLib, and files sent
  through it are first uploaded with `messages.uploadMedia`; `invoke()` takes `business_connection_id`.

## Installation

Pyrogram needs Python 3.10 or newer. Install this version from GitHub:

```bash
pip install -U "git+https://github.com/xcyclonev3/pyrofork.git"
```

The installation generates the raw API from the TL schema, so it takes a little while.

### Optional speedups

```bash
pip install -U tgcrypto-pyrofork uvloop
```

- [TgCrypto](https://github.com/pyrogram/tgcrypto) implements in C the encryption Telegram requires. Pyrogram uses it
  automatically when it is installed, and falls back to a much slower pure-Python implementation otherwise. To build it
  from source instead: `pip install "tgcrypto-pyrofork @ git+https://github.com/xcyclonev3/tgcrypto-pyrofork.git"`.
- [uvloop](https://github.com/MagicStack/uvloop) is a faster event loop: call `uvloop.install()` before creating your
  clients. It is not available on Windows.

## Quick start

Get your `api_id` and `api_hash` at [my.telegram.org](https://my.telegram.org). The first run asks for your phone
number and the login code, then keeps the session in `my_account.session`.

```python
import asyncio

from pyrogram import Client

api_id = 12345
api_hash = "0123456789abcdef0123456789abcdef"


async def main():
    async with Client("my_account", api_id=api_id, api_hash=api_hash) as app:
        me = await app.get_me()
        await app.send_message("me", f"Hello, **{me.first_name}**! This message comes from Pyrogram.")


asyncio.run(main())
```

Bots use a token from [@BotFather](https://t.me/BotFather):

```python
from pyrogram import Client, filters

app = Client("my_bot", api_id=12345, api_hash="0123456789abcdef0123456789abcdef", bot_token="123456:ABC-DEF")


@app.on_message(filters.command("start"))
async def start(client, message):
    await message.reply("Hi! I'm running on Pyrogram.")


app.run()
```

A few of the newest features:

```python
from pyrogram import Client, enums, types

app = Client("my_account")


async def showcase(chat_id):
    # A quiz with a description and shuffled options
    await app.send_poll(
        chat_id, "Which layer does this Pyrogram speak?",
        [types.PollOption("230"), types.PollOption("233")],
        type=enums.PollType.QUIZ, correct_option_id=1,
        description="Only one answer is right", shuffle_options=True,
    )

    # A formatted date
    await app.send_message(
        chat_id, 'The meeting starts <tg-time unix="1767225600" format="wDT">on January 1st</tg-time>.',
        parse_mode=enums.ParseMode.HTML,
    )

    # A rich message built from HTML
    await app.send_rich_message(
        chat_id, types.InputRichMessage(types.RichMessageSourceHtml("<h1>Pyrogram</h1><p>Now on Layer 234.</p>"))
    )
```

## Performance tips

- Install [TgCrypto](#optional-speedups): without it, encryption runs in pure Python.
- Running many accounts in one process? Lower `max_message_cache_size` (10,000 messages per client by default) and
  `workers`, and pass `no_updates=True` to the clients that don't handle updates.
- A Python process uses about one CPU core: spread busy clients over several processes.

## Documentation

Start with the [documentation index](docs/README.md). It links to the installation and quick-start guides, practical
topics, examples, FAQ, release notes, and the complete high-level and raw API references. Every documentation page is a
GitHub-rendered Markdown file; no documentation build is needed to read it.

For architecture and implementation notes, see [AI_GUIDE.md](AI_GUIDE.md).

## Development

```bash
git clone https://github.com/xcyclonev3/pyrofork.git pyrogram
cd pyrogram
make venv     # creates venv/ and installs Pyrogram in editable mode
make api      # generates the raw API and the error classes
venv/bin/pip install -e ".[dev]"
venv/bin/python -m pytest tests
```

The TL schema lives in [`compiler/api/source/main_api.tl`](compiler/api/source/main_api.tl) and the RPC errors in
[`compiler/errors/source`](compiler/errors/source): run `make api` again after changing them.

## Credits and license

- [Pyrogram](https://github.com/pyrogram/pyrogram) by Dan ([@delivrance](https://github.com/delivrance)), the original
  framework, and everyone who has contributed to it since: the copyright holders are named in [NOTICE](NOTICE) and in
  the header of every file.
- [TgCrypto](https://github.com/pyrogram/tgcrypto), the optional cryptography library.

Pyrogram is free software, released under the [GNU Lesser General Public License v3.0](COPYING.lesser) or later. See
also [COPYING](COPYING) and [NOTICE](NOTICE).
