# PH DL Bot — 2 GB MTProto Media Downloader

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Exon101x/Pornhub-dl-bot/blob/main/notebooks/colab_runner.ipynb)
[![Kaggle](https://kaggle.com/static/images/open-in-kaggle.svg)](https://kaggle.com/kernels/welcome?src=https://github.com/Exon101x/Pornhub-dl-bot/blob/main/notebooks/kaggle_runner.ipynb)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Telethon](https://img.shields.io/badge/Telethon-MTProto%202%20GB-26A5E4?logo=telegram&logoColor=white)](https://docs.telethon.dev/)
[![License: AGPL v3](https://img.shields.io/badge/License-AGPL%20v3-blue.svg)](https://www.gnu.org/licenses/agpl-3.0)

An asynchronous, cross-platform Telegram media downloader bot with **native 2 GB MTProto uploads** (`Telethon` + `cryptg`), parallel 512 KB chunk uploading (`UPLOAD_WORKERS=8`), HLS-to-MP4 single-pass FFmpeg remuxing, pluggable **Atomic JSON / SQLite WAL / MongoDB Atlas** storage, and an interactive in-place HTML `<blockquote>` UI — powered by `unofficial-api-for-pornhub` (`pornhub_api` v6) and modeled after [hqporner-dl-bot](https://github.com/Exon101x/hqporner-dl-bot).

## Credits & Upstream Attribution

- **Upstream API:** Built on [EchterAlsFake/unofficial-api-for-pornhub](https://github.com/EchterAlsFake/PHUB) (`pornhub_api` v6) and [EchterAlsFake/eaf_base_api](https://github.com/EchterAlsFake/eaf_base_api) (`base_api` v4) — [API Docs](https://github.com/EchterAlsFake/API_Docs) • [Ko-fi](https://ko-fi.com/EchterAlsFake) • [PayPal](https://paypal.me/EchterAlsFake).
- **Bot Architecture & Maintainer:** Modeled after [Exon101x/hqporner-dl-bot](https://github.com/Exon101x/hqporner-dl-bot) and maintained for [Exon101x/Pornhub-dl-bot](https://github.com/Exon101x/Pornhub-dl-bot).

## Key Features

- **Fast HLS Downloads & 2 GB MTProto Uploads:** Downloads via `pornhub_api` `DownloadConfigHLS` with animated `▰▱` progress cards (spinner, size, speed, ETA, inline cancel) and uploads up to **2 GB** natively using Telethon + `cryptg` parallel 512 KB chunk workers (`UPLOAD_WORKERS=8`).
- **Interactive Home & Discovery Hub:** Modern Telegram HTML `<blockquote>` cards with in-place menu navigation (`⬅️ Back` / `🏠 Home`), compact numbered search grids, recent searches, quick category presets, and inline `@yourbot <query>` search.
- **Rich Previews, Remuxing & Audio:** Pre-download thumbnail cards with live favorite toggles, FFmpeg TS→MP4 single-pass remuxing with embedded metadata, `ffprobe` duration/resolution probing, and `/audio` MP3 extraction.
- **Custom Renaming, Thumbnails & FFmpeg Tools:** `/rename <name> | <url>`, `/setprefix`, `/setsuffix`, `/setthumb` (auto-resized ≤320×320 JPEG via Pillow), `/clip <start> <end> <url>` trimming, and automatic `ffmpeg` splitting for files exceeding `MAX_UPLOAD_MB`.
- **Rich `/settings` & Multi-User Rate Limits:** Per-user Default Quality (`ASK`, `BEST`, `1080p`, `720p`, `480p`, `WORST`), Auto-Download toggle, Video/Document mode, Spoiler blur, Thumbnails, MP4 Remux, Page Size, plus cooldowns, concurrency caps, daily quotas, and optional `FORCE_SUB_CHANNEL`.
- **Full Admin Console (`/admin`):** Interactive inline console for Maintenance/Pause toggles, User Inspector (`/users`, `/user <id>`), `/ban`, `/vip`, `/allow`, `/resetquota`, `/broadcast`, `/cancelall`, `/backup` (JSON), `/exportcsv`, and `LOG_CHANNEL_ID` mirroring.
- **Pluggable Databases & Universal OS Support:** Atomic JSON by default, or switch to SQLite WAL (`DATABASE_URL=sqlite`) or MongoDB Atlas (`MONGODB_URI=...`), with one-command launchers for Windows, macOS, Linux VPS (`systemd`), Termux, Docker, Colab, and Kaggle.

## Commands

### User & Tool Commands

| Command | Description |
| :--- | :--- |
| `/start`, `/help` | Open the interactive Home Dashboard or view command help |
| `/search <query>` (or type any text in DM) | Search by actor, actress, category, or keyword with 1-tap sorting & pagination |
| `/video <url>`, `/info <url>`, `/random`, `/related <url>` | Fetch video card, metadata, random pick, or related videos |
| `/audio <url>` | Download and extract MP3 audio via FFmpeg |
| `/clip <start> <end> <url>` | Trim a video segment (`HH:MM:SS` / `MM:SS` / seconds) and upload |
| `/rename <name> \| <url>` | Download a video with a custom output filename |
| `/setprefix`, `/setsuffix` | Set or clear automatic filename prefix/suffix (`clear` to reset) |
| `/setthumb`, `/clearthumb` | Reply to a photo to save a custom ≤320×320 JPEG thumbnail |
| `/playlist`, `/channel`, `/model <url>` | Browse & batch-download from a playlist, channel, or creator profile |
| `/follow`, `/unfollow`, `/watchlist` | Follow creators/keywords for new-upload notifications |
| `/setwatermark <text\|clear>` | Overlay a custom FFmpeg text watermark on downloaded videos |
| `/favorites`, `/history` | View saved favorite videos and recent download history |
| `/premium`, `/refer`, `/redeem <code>`, `/paysupport` | Telegram Stars (`XTR`) VIP store, referral rewards, and promo codes |
| `/settings` | Configure default quality, Auto-DL, Document mode, Spoiler, Remux, Page Size |
| `/queue`, `/profile`, `/stats` | Inspect active server queue, daily quota, and download stats |
| `/cancel` | Cancel all of your active downloads |

### Admin Console Commands (`ADMIN_USER_IDS`)

| Command | Description |
| :--- | :--- |
| `/admin` | Open the interactive Admin Console with live status & toggle buttons |
| `/users`, `/user <id>` | List registered users or inspect a specific user profile |
| `/ban <id>`, `/unban <id>` | Ban or unban a user from using the bot |
| `/vip <id>`, `/unvip <id>` | Grant or revoke VIP status (bypasses cooldowns and daily quota) |
| `/allow <id>`, `/disallow <id>` | Manage whitelist access when `ALLOWED_USER_IDS` is active |
| `/resetquota <id\|all>` | Reset daily download quota for a specific user or all users |
| `/maintenance [on\|off]`, `/pause [on\|off]` | Toggle global maintenance mode or pause new downloads |
| `/setforcesub <@ch\|off>`, `/setlogchannel <id\|off>` | Configure force-subscribe channel(s) and download log mirroring |
| `/backup`, `/exportcsv`, `/promo <code> <days>` | Download backups, export CSV, or create VIP promo codes |
| `/setautopost <@ch\|id\|off>` | Mirror completed downloads to a Telegram channel |
| `/vpn`, `/setvpn`, `/vpnauth <user> <pass>` | Manage Proton VPN (`.ovpn` / `.conf`) via Admin Panel (VPS/Docker with `NET_ADMIN`) |
| `/vpnconnect`, `/vpndisconnect`, `/vpnip` | Connect/disconnect Proton VPN and check outbound IP |
| `/proxy`, `/setproxy <url\|off>`, `/loadproxies [url]` | Manage active proxy or fetch/test/rotate proxies from a ProxyScrape list |
| `/cancelall`, `/broadcast <msg>` | Cancel all active jobs or broadcast an HTML message to all users |

## Deployment (Any Machine)

### Universal One-Command Launcher (Windows / macOS / Linux / Termux)

```bash
git clone https://github.com/Exon101x/Pornhub-dl-bot.git
cd Pornhub-dl-bot
cp .env.example .env
# Edit .env with TELEGRAM_BOT_TOKEN, TELEGRAM_API_ID, TELEGRAM_API_HASH, and ADMIN_USER_IDS
python run.py
```

### Platform-Specific Launchers

- **Windows:** Double-click `scripts\run_windows.bat` or run `python run.py`.
- **macOS:** Run `bash scripts/run_macos.sh` (install FFmpeg via `brew install ffmpeg`).
- **Termux (Android):** Run `bash scripts/run_termux.sh`.
- **Linux VPS (`systemd`):** Run `sudo bash scripts/run_vps.sh` to set up `.venv` and `pornhub-bot.service`.
- **Docker / Cloud:** Run `docker compose up -d --build` (set `HEALTH_PORT=8080` for Render/Koyeb/Railway).
- **Kaggle / Google Colab:** Click the **Open in Colab** or **Open in Kaggle** badge at the top of this README.

## Troubleshooting & Environment Notes

- **Kaggle & Google Colab (`HTTP 403` / No `/dev/net/tun`):** Kaggle and Colab run on Google Cloud datacenter IPs that Pornhub frequently blocks with `HTTP 403` (`AccessDeniedError` / `MediaLoadError`). Kernel VPNs (`openvpn`, `wg-quick`) also cannot run there because `/dev/net/tun` is disabled, and Kaggle may terminate notebooks that bulk-probe public proxy lists. Use a single dedicated `PROXY_URL` (HTTP/SOCKS5) or install `wireproxy` (userspace WireGuard) for your `.conf` file.
- **Container VPS without `/dev/net/tun`:** On LXC/OpenVZ/container VPSes where `/dev/net/tun` is missing, install `wireproxy` (`GOBIN=/usr/local/bin go install github.com/windtf/wireproxy/cmd/wireproxy@latest`) so your uploaded WireGuard `.conf` runs in userspace without `/dev/net/tun` or root—or use `/admin` → **🔀 Proxy** (`Fetch & Test (PH)`).
- **Restricted Sandboxes (`blitz.cloud` / Firewalled VMs):** Hosts whose egress firewall blocks `1.1.1.1`, Telegram MTProto (`149.154.167.51:443`), VPNs, and external proxies cannot connect to Telegram; deploy on a standard unrestricted Ubuntu VPS, Docker host, local PC, or Termux instead.
- **Ubuntu 24.04 (`noble`) Packages:** `scripts/run_vps.sh` uses `libjpeg-dev` (not `libjpeg62-turbo-dev`) for Pillow compilation.

## License & Disclaimer

- **License:** Licensed under **GNU AGPLv3** in compliance with [EchterAlsFake/unofficial-api-for-pornhub](https://github.com/EchterAlsFake/PHUB) and [EchterAlsFake/eaf_base_api](https://github.com/EchterAlsFake/eaf_base_api).
- **Disclaimer:** This project is unofficial and unaffiliated with Pornhub. Use it responsibly in compliance with applicable laws, copyright rules, and platform terms of service.
