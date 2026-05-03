# Tiktok-Live-Parser

Interactive TikTok LIVE monitoring dashboard built on top of `tiktok-live-connector`.

This fork adds a practical operator workflow:
- Multi-stream live monitoring
- Live chat feed with profile pictures
- Gift tracking and gift-type breakdowns
- Combined totals across all streams
- Live analytics graph
- Gift coin mapping pipeline
- Dockerized service

## What This Repo Is

This repo still contains the upstream connector library source (`src/`, `test/`, etc.), but your primary runtime is the dashboard service in:

- `dashboard.mjs`

Utility scripts:
- `gift-monitor.mjs` (CLI monitor + summaries)
- `test-live.mjs` (single-stream diagnostics)
- `scripts/parse-gift-list.mjs` (builds `gift-coins.json` from raw gift list text)

Data files:
- `gift-coins.json` (gift name/id -> coin value mapping)
- `gift-list-raw.txt` (raw source list used by parser)
- `dashboard-streams.json` (persisted stream list; auto-created)
- `avatars/` (downloaded chatter profile pictures; auto-created)

## Requirements

- Node.js `>=22` recommended
- TikTok session cookies for reliable authenticated mode:
  - `TIKTOK_SESSIONID`
  - `TIKTOK_TT_TARGET_IDC`
- Whitelist host env:
  - `WHITELIST_AUTHENTICATED_SESSION_ID_HOST=tiktok.eulerstream.com`

## Quick Start (Local)

```powershell
cd C:\Users\samhi\Repos\TikTok-Live-Connector
npm install
```

Set env vars in PowerShell:

```powershell
$env:WHITELIST_AUTHENTICATED_SESSION_ID_HOST="tiktok.eulerstream.com"
$env:TIKTOK_SESSIONID="your_sessionid"
$env:TIKTOK_TT_TARGET_IDC="eu-ttp2"
```

Run dashboard:

```powershell
node .\dashboard.mjs
```

Open:

`http://localhost:8787`

If port is busy:

```powershell
$env:PORT="8788"
node .\dashboard.mjs
```

## Dashboard Features

- Add/remove streams from UI
- Stream status: `connecting`, `connected`, `disconnected`, `error`
- Live counters per stream:
  - chats
  - gifts
  - viewer updates
  - gift coins
- Combined totals across all streams
- Per-stream:
  - live chat panel
  - recent gifts panel
  - gift-type breakdown
- Combined gift-type breakdown across all streams
- Analytics tab with live line chart:
  - total chats
  - total gifts
  - total viewer updates
  - selected stream gifts
- Persistent stream list across restarts (`dashboard-streams.json`)
- Avatar download + render for chatters (`avatars/`)

## Gift Coin Mapping

The dashboard reads `gift-coins.json` on startup.

To regenerate from a raw source list:

1. Put source text in `gift-list-raw.txt`
2. Run:

```powershell
node .\scripts\parse-gift-list.mjs
```

This rebuilds `gift-coins.json`.

## Docker

Build/run with compose:

```powershell
copy .env.example .env
# edit .env
docker compose up --build -d
```

Open:

`http://localhost:8787`

Stop:

```powershell
docker compose down
```

## Security Notes

- `sessionid` is sensitive auth material. Treat it like a password.
- Rotate session cookies if exposed.
- Avoid exposing this dashboard publicly without additional auth.

## Repository

- GitHub: `https://github.com/GoldenCloudGuy/Tiktok-Live-Parser.git`

