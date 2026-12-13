Нужно одно уточнение: весь код делал не я, а ИИ / One clarification: I didn't write all the code — AI did.

# Telegram video downloader bot

A Telegram bot that downloads videos/audio from YouTube and many other sites (via `yt-dlp`, with fallbacks) and sends them back to the chat. It talks to a **local Telegram Bot API server**, so files up to 2 GB can be sent and received (the default cloud Bot API caps at ~50 MB).

## Requirements

- **Python 3.9+**
- **ffmpeg** — required
- **Local Telegram Bot API server** (`telegram-bot-api`) — required
- Python packages (see below)

## Setup

### 1. ffmpeg

Download a static build (e.g. from gyan.dev on Windows) and either:

- put `ffmpeg.exe` in the same folder as the script, or
- make `ffmpeg` available on your system `PATH`.

The script first looks for `ffmpeg.exe` next to itself and falls back to `ffmpeg` from `PATH`.

### 2. Local Bot API server

The bot is hardwired to `http://localhost:8081` instead of `api.telegram.org`, so the server **must be running before the bot starts**. The bot will log an error if it can't reach it.

The official [tdlib/telegram-bot-api](https://github.com/tdlib/telegram-bot-api) repo publishes only C++ source, no prebuilt binaries. Two options:

**Option 1 (recommended): build it yourself.**

```bash
git clone --recursive https://github.com/tdlib/telegram-bot-api.git
cd telegram-bot-api
mkdir build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
cmake --build . --target install
```

Requires a C++17 compiler, CMake 3.10+, OpenSSL, zlib, gperf. See the [official build instructions generator](https://tdlib.github.io/telegram-bot-api/build.html) for a step-by-step guide for your OS.

**Option 2 (quick, but read this first): third-party prebuilt Windows binary.** The bot was developed/tested against a build from [Bezdarnost01/telegram-bot-api-windows](https://github.com/Bezdarnost01/telegram-bot-api-windows). It works, but:

- it has essentially no community track record — nobody but the author has vetted it;
- its only release is from May 2025 and hasn't been updated since, so it lacks anything Telegram added to the Bot API after that date.

This staleness is a real source of bugs: the `AcceptedGiftTypes` / `gifts_from_channels` crash that the monkeypatch near the top of the script works around exists because this binary predates a Bot API field that `pyTelegramBotAPI` now expects unconditionally. Expect more patches like that over time. Use Option 2 to get running quickly; use Option 1 if you want something that stays current.

Get `api_id` / `api_hash` from <https://my.telegram.org> (free, needs a phone number), then start the server:

```
telegram-bot-api.exe --api-id=<your_id> --api-hash=<your_hash> --local
```

### 3. Python packages

Required:

```bash
pip install pyTelegramBotAPI yt-dlp requests
```

Optional (the bot works without them, with reduced features):

| Package | What it enables |
|---|---|
| `requests_toolbelt` | Real upload progress (bytes actually sent) instead of a generic "uploading…" message |
| `youtube_transcript_api` | Subtitle/transcript download, including auto-translated tracks |
| `playwright` (+ `playwright install chromium`) | Fallback "sniff the video stream" mode for sites `yt-dlp` doesn't support (opens a headless browser and captures the video request), and one of the TikTok fallback providers |
| `curl_cffi` | Needed by `yt-dlp` itself for sites that require TLS/browser impersonation (e.g. Dailymotion) |

Install everything at once:

```bash
pip install pyTelegramBotAPI yt-dlp requests requests_toolbelt youtube_transcript_api playwright curl_cffi
playwright install chromium
```

Keep `yt-dlp` up to date (`pip install -U yt-dlp`) — most "site stopped working" problems are fixed by updating it.

### 4. Configuration

Settings are read from **environment variables**, not edited in the script (except the YouTube key).

| Variable | Required | Description |
|---|---|---|
| `BOT_TOKEN` | **yes** | Bot token from [@BotFather](https://t.me/BotFather). (Lost it? @BotFather → `/mybots` → your bot → *API Token*.) |
| `ADMIN_CHAT_ID` | no | Your numeric Telegram user/chat ID. Used for status/error notifications. If unset, admin notifications are disabled. |
| `BOT_DEBUG` | no | Set to `1` for verbose telebot logging. |
| `INSECURE_TLS` | no | Set to `1` to **disable TLS certificate verification**. Only for networks where DPI replaces certificates; traffic can then be read or modified in transit. Off by default. |

Setting them:

```bat
:: Windows (cmd), current window only
set BOT_TOKEN=123456:ABC...
set ADMIN_CHAT_ID=123456789

:: Windows, permanent (applies to newly opened windows)
setx BOT_TOKEN "123456:ABC..."
```

```bash
# Linux / macOS
export BOT_TOKEN="123456:ABC..."
export ADMIN_CHAT_ID=123456789
```

Set in the script itself:

- `YOUTUBE_API_KEY` (optional, near the top of the script) — a YouTube Data API v3 key from [Google Cloud Console](https://console.cloud.google.com/) (enable "YouTube Data API v3"). Only needed for exact date-range search; without it the bot falls back to a slower best-effort method.
- `PROXY` (optional, default `None`) — an HTTP/SOCKS proxy for outgoing traffic (VPN/Tor). For SOCKS use `socks5h://host:port`.

Optional file:

- `cookies.txt` — place next to the script to let `yt-dlp` use a logged-in YouTube session (helps with age-restricted/blocked videos). Export it with a browser extension like "Get cookies.txt LOCALLY". **Never share or commit this file** — it's equivalent to your account login. Add it to `.gitignore`.

### 5. BotFather: inline mode (once)

Inline mode (`@your_bot query`) must be enabled once via [@BotFather](https://t.me/BotFather) → Bot Settings → Inline Mode → Turn on, or the inline part of search won't work. This is stored on Telegram's side, so it survives reinstalling the bot.

## Run

1. Start the local Bot API server (see above).
2. Start the bot:

```bash
python kod-pro.py
```

(Use whatever the script file is called in your copy.)

On startup the bot cleans up leftover temp files, loads its caches, checks the connection to the local server, and starts polling.

### Autostart on Windows

Create a `.bat` that starts both the server and the bot, then schedule it via Task Scheduler:

```bat
@echo off
cd /d %~dp0
set BOT_TOKEN=123456:ABC...
set ADMIN_CHAT_ID=123456789
start "bot-api" telegram-bot-api.exe --api-id=XXX --api-hash=XXX --local
timeout /t 5 >nul
python kod-pro.py
```

This file contains your token — **don't commit it** (or read the values from the environment instead).

## Files the bot creates

Next to the script (all safe to delete; recreated as needed):

| Path | Purpose |
|---|---|
| `downloads/` | Temporary download folder; leftovers are cleaned up on start |
| `sent_cache.json` | Cache of already-sent videos, so repeat requests are instant. If lost, repeats are simply re-uploaded |
| `search_history.json` | Search history |

Suggested `.gitignore`:

```
cookies.txt
sent_cache.json
search_history.json
downloads/
*.bat
ffmpeg.exe
telegram-bot-api.exe
```

## Troubleshooting

- **"local server not responding (localhost:8081)"** — the Bot API server isn't running, or it was started without `--local`. Start it first.
- **Polling crashes with an `AcceptedGiftTypes` / `gifts_from_channels` error** — a version mismatch between an old server binary and a new `pyTelegramBotAPI`. The script patches this one case; for others, update the server (Option 1) or patch similarly.
- **A site stopped downloading** — `pip install -U yt-dlp`. For YouTube blocks / age restrictions, add `cookies.txt`.
- **Behind a DPI that breaks HTTPS certificates** — `INSECURE_TLS=1` (understand the risk first).

## Notes

- Everything is wired for Windows-style paths (`ffmpeg.exe`, batch files). It should run on Linux/macOS with a plain `ffmpeg` on `PATH` and an adjusted server startup, but this hasn't been tested there.
- Some fallbacks (e.g. TikTok, Vimeo) use third-party public services; if one of them goes down, that specific fallback stops working while the rest of the bot keeps running.
