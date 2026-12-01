# Pornhub DL Bot — 2 GB MTProto Media Downloader

An asynchronous, cross-platform Telegram bot for searching and downloading videos from Pornhub with native **2 GB MTProto uploads** (Telethon + `cryptg`), parallel 512 KB chunk uploading (`UPLOAD_WORKERS=8`), pluggable **Atomic JSON / SQLite WAL / MongoDB Atlas** storage, multi-user rate limiting, and a full admin suite.

- **Repository:** [Exon101x/Pornhub-dl-bot](https://github.com/Exon101x/Pornhub-dl-bot)
- **Architecture Reference:** [Exon101x/hqporner-dl-bot](https://github.com/Exon101x/hqporner-dl-bot)
- **API Backend:** [EchterAlsFake/unofficial-api-for-pornhub](https://github.com/EchterAlsFake/PHUB) (`pornhub_api` v6 / [eaf_base_api](https://github.com/EchterAlsFake/eaf_base_api) v4)

## Key Features

- **Native 2 GB MTProto Uploads**: Built on Telethon + `cryptg` with a 512 KB parallel chunk uploader (`SaveBigFilePartRequest`) and automatic `ffmpeg` splitting for files over `MAX_UPLOAD_MB`.
- **Interactive Search & Inline Mode**: Paginated `/search <query>` with numbered quick-pick buttons plus inline `@yourbot <query>` search.
- **Media Tools**: `/audio <url>` MP3 extraction, `/clip <start> <end> <url>` FFmpeg trimming, `/rename <name> | <url>`, `/setprefix`, `/setsuffix`, `/setthumb` (auto-resized ≤320×320 JPEG), and FFmpeg MP4 remuxing (`DownloadConfigHLS(remux=True)`).
- **Rich `/settings` Menu**: Default quality (`ASK`, `BEST`, `1080p`, `720p`, `480p`, `WORST`), Auto-Download toggle, Video/Document mode, Spoiler blur, Thumbnails, MP4 Remux, and Page Size.
- **Multi-User Controls & Admin Suite**: Cooldowns, per-user concurrency caps, daily quotas, Force-Subscribe (`FORCE_SUB_CHANNEL`), Log Channel mirroring (`LOG_CHANNEL_ID`), `/admin`, `/ban`, `/vip`, `/broadcast`, `/backup`, and `/exportcsv`.
- **Pluggable Storage**: Uses Atomic JSON by default, or switch to SQLite WAL (`DATABASE_URL=sqlite`) or MongoDB Atlas (`MONGODB_URI=...`).

## Quick Start

### Universal Launcher (Windows / macOS / Linux / Termux)

```bash
git clone https://github.com/Exon101x/Pornhub-dl-bot.git
cd Pornhub-dl-bot
cp .env.example .env
# Edit .env with TELEGRAM_BOT_TOKEN, TELEGRAM_API_ID, TELEGRAM_API_HASH, and ADMIN_USER_IDS
python run.py
```

### Platform Scripts & Docker

- **Windows:** `scripts\run_windows.bat` (or `python run.py`)
- **macOS:** `bash scripts/run_macos.sh`
- **Termux:** `bash scripts/run_termux.sh`
- **Linux VPS (`systemd`):** `sudo bash scripts/run_vps.sh`
- **Docker Compose:** `docker compose up -d --build`
- **Google Colab / Kaggle:** Open `notebooks/colab_runner.ipynb` or `notebooks/kaggle_runner.ipynb`

### Pushing to Your Empty GitHub Repo

```bash
unzip Pornhub-dl-bot.zip
cd Pornhub-dl-bot
git init -b main
git add .
git commit -m "Initial commit: Pornhub DL Bot (Telethon + unofficial-api-for-pornhub)"
git remote add origin https://github.com/Exon101x/Pornhub-dl-bot.git
git push -u origin main
```

## Commands

| Category | Commands |
| :--- | :--- |
| **User** | `/start`, `/help`, `/search <query>`, `/video <url>`, `/audio <url>`, `/clip <start> <end> <url>`, `/rename <name> \| <url>`, `/setprefix`, `/setsuffix`, `/setthumb`, `/clearthumb`, `/favorites`, `/history`, `/settings`, `/queue`, `/profile`, `/stats`, `/cancel` |
| **Admin** | `/admin`, `/users`, `/user <id>`, `/ban`, `/unban`, `/vip`, `/unvip`, `/allow`, `/disallow`, `/maintenance [on\|off]`, `/pause [on\|off]`, `/resetquota <id\|all>`, `/setforcesub`, `/setlogchannel`, `/cancelall`, `/broadcast <msg>`, `/backup`, `/exportcsv` |

## License

Licensed under **GNU AGPLv3** in compliance with [EchterAlsFake/unofficial-api-for-pornhub](https://github.com/EchterAlsFake/PHUB) and [eaf_base_api](https://github.com/EchterAlsFake/eaf_base_api).
