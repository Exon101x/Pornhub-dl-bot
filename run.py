#!/usr/bin/env python3
"""Universal cross-platform launcher (Windows / macOS / Linux / Termux / Cloud)."""

from __future__ import annotations

import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
VENV_DIR = ROOT / ".venv"


def venv_python() -> Path:
    if sys.platform.startswith("win"):
        return VENV_DIR / "Scripts" / "python.exe"
    return VENV_DIR / "bin" / "python"


def ensure_env_file() -> None:
    env_file = ROOT / ".env"
    example = ROOT / ".env.example"
    if not env_file.exists() and example.exists():
        shutil.copyfile(example, env_file)
        print(
            "Created .env from .env.example.\n"
            "Please edit .env with TELEGRAM_BOT_TOKEN, TELEGRAM_API_ID, and TELEGRAM_API_HASH, "
            "then re-run: python run.py"
        )
        raise SystemExit(1)


def ensure_venv_and_deps() -> Path:
    # If already inside a virtualenv or Kaggle/Colab, run with current interpreter
    if os.environ.get("VIRTUAL_ENV") or Path("/kaggle/working").exists() or Path("/content").exists():
        return Path(sys.executable)

    py = venv_python()
    if not py.exists():
        print(f"Creating virtual environment in {VENV_DIR} ({platform.system()} {platform.machine()})...")
        args = [sys.executable, "-m", "venv"]
        if "com.termux" in os.environ.get("PREFIX", ""):
            args.append("--system-site-packages")
        args.append(str(VENV_DIR))
        subprocess.check_call(args)

    # Quick import check; install only if missing
    probe = subprocess.run(
        [str(py), "-c", "import telethon, pornhub_api, dotenv, PIL, aiohttp"],
        capture_output=True,
    )
    if probe.returncode != 0:
        print("Installing dependencies...")
        subprocess.run([str(py), "-m", "pip", "install", "--upgrade", "pip"], check=False)
        res = subprocess.run([str(py), "-m", "pip", "install", "-r", str(ROOT / "requirements.txt")])
        if res.returncode != 0:
            # Fallback without cryptg on systems lacking C/Rust build tools
            print("Retrying core dependencies without optional cryptg C-extension...")
            subprocess.check_call([
                str(py), "-m", "pip", "install",
                "unofficial-api-for-pornhub>=6.0.0", "telethon>=1.36.0",
                "python-dotenv>=1.0.0", "pillow>=10.0.0",
                "pymongo[srv]>=4.6.0", "aiohttp>=3.10.0", "python-socks[asyncio]>=2.5.0",
            ])
    return py


def main() -> None:
    os.chdir(ROOT)
    ensure_env_file()
    py = ensure_venv_and_deps()
    if not sys.platform.startswith("win"):
        os.execv(str(py), [str(py), "-u", str(ROOT / "bot.py")])
    else:
        sys.exit(subprocess.call([str(py), "-u", str(ROOT / "bot.py")]))


if __name__ == "__main__":
    main()
