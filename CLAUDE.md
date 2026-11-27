# Notes for AI agents working on pyrofork

Pyrofork is a fork of Pyrogram kept on the latest Telegram API layer. Version: `pyrogram/__init__.py`
`__version__` (`<version>+layer<N>`).

## Read the least

- Start from [AI_GUIDE.md](AI_GUIDE.md) (5 KB index): it says which page of `docs/ai/` answers a question. Open
  only that page.
- Signatures of methods, decorators, filters, enums and types: `docs/ai/reference/<page>.md` (one line each,
  generated). Where a symbol is documented: `docs/api/manifest.md`, then `docs/api/symbols/<namespace>.md`.
- Don't read generated code: `pyrogram/raw/` (gitignored, made from the schema) and `docs/api/**`. Grep the schema
  instead: `grep -n "^messages.sendMessage#" compiler/api/source/main_api.tl`.
- Big files: grep them, then read only those lines (`pyrogram/types/messages_and_media/message.py` is over 6000
  lines, `pyrogram/filters.py` over 1000).

## Generated files: never edit by hand

| Files | Source | Command |
|---|---|---|
| `pyrogram/raw/` | `compiler/api/source/main_api.tl` | `cd compiler/api && python compiler.py` |
| `pyrogram/errors/exceptions/` (gitignored) | `compiler/errors/source/*.tsv` | `cd compiler/errors && python compiler.py` |
| `docs/api/**` | docstrings | `bash build-docs.sh generate` |
| `docs/ai/reference/**` | source (`compiler/docs/ai_reference.py`) | `bash build-docs.sh generate` |

`bash build-docs.sh check` fails when any of them is out of date, and validates every link of `README.md`,
`AI_GUIDE.md` and `docs/`. The site build of CI (`.github/workflows/pages.yml`: `tools/prepare_site.py`, then
`zensical build --strict` with `requirements-docs.lock`) is stricter: pages in `docs/` can't link outside it (use a
GitHub URL), and a page section over 32 KB of text breaks its search index, so split long lists with headings.

## Schema updates

`main_api.tl` is tdesktop's `api.tl` (dev branch) with the header of this file kept and the base types commented out.
A function only TDLib's `telegram_api.tl` has goes after a `// From TDLib's telegram_api.tl: ...` comment. Then
regenerate the raw API and the docs, and bump `+layer<N>` in the version, the README badges and `AI_GUIDE.md`.

## Tests

- Needs pytest, pytest-asyncio, the `pyproject.toml` dependencies and `tgcrypto-pyrofork` (without it the crypto
  tests take minutes and the suite looks hung): `python -m pytest tests -q`.
- Run them on Python 3.10 too, with `python3.10 -m compileall -q -f pyrogram`: an `await` in a comprehension
  nested in another one is a SyntaxError before 3.11.
- Tests are offline: `tests/test_layer_roundtrip.py` has `offline_client(peers, respond)`, `call`, `roundtrip`,
  `parse_message` and `empty_updates`; requests go through a TL round trip.

## Conventions

- New methods: `pyrogram/methods/<category>/<name>.py`, a mixin class registered in the category's `__init__.py`;
  the docstring is the documentation (`.. include:: /_includes/usable-by/users-bots.rst` says who may call it).
- New types: `pyrogram/types/<category>/`, exported in that `__init__.py` and its `__all__`.
- Keep public signatures backward compatible: add optional parameters at the end; don't rename or reorder.
- New files take the short license header (no copyright lines), as `pyrogram/methods/bots/set_my_settings.py`.
- Commit subjects: `pyrogram: <what>` for library code, `pyrofork: <what>` for schema, version and release files;
  the body explains why.
