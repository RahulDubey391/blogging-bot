import json
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
WORKSPACE_DIR = BASE_DIR.parent
ENV_PATH = BASE_DIR / ".env"
CREDS_TXT_PATH = BASE_DIR / "CREDS.txt"
CREDS_RAHUL_PATH = BASE_DIR / "CREDS-RAHUL.txt"
CONFIG_PATH = BASE_DIR / "config" / "settings.json"
POSTS_DIR = BASE_DIR / "posts"

KEY_ALIASES = {
    "GEMINI API KEY": "GEMINI_API_KEY",
    "GOOGLE_API_KEY": "GEMINI_API_KEY",
    "DEVTO API KEY": "DEVTO_API_KEY",
    "DEV_TO_API_KEY": "DEVTO_API_KEY",
    "CONSUMER_KEY": "X_API_KEY",
    "CONSUMER_KEY_SECRET": "X_API_KEY_SECRET",
    "ACCESS_TOKEN": "X_ACCESS_TOKEN",
    "ACCESS_TOKEN_SECRET": "X_ACCESS_TOKEN_SECRET",
    "BLUESKY HANDLE": "BLUESKY_HANDLE",
    "BLUESKY APP PASSWORD": "BLUESKY_APP_PASSWORD",
}


def _load_kv_file(path: Path) -> None:
    try:
        if not path.exists():
            return
        content = path.read_text(encoding="utf-8")
    except OSError:
        return
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        clean_key = key.strip()
        clean_val = val.strip().strip('"').strip("'")
        if not clean_val:
            continue
        os.environ.setdefault(clean_key, clean_val)
        mapped_key = KEY_ALIASES.get(clean_key.upper())
        if mapped_key:
            os.environ.setdefault(mapped_key, clean_val)


_load_kv_file(ENV_PATH)
_load_kv_file(CREDS_TXT_PATH)
_load_kv_file(CREDS_RAHUL_PATH)


def get_settings() -> dict:
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


def get_gemini_api_key() -> str:
    return (
        os.getenv("GEMINI_API_KEY", "").strip()
        or os.getenv("GOOGLE_API_KEY", "").strip()
    )


def get_gemini_model() -> str:
    return os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip()


def get_devto_api_key() -> str:
    return os.getenv("DEVTO_API_KEY", "").strip()


def get_x_credentials() -> dict:
    return {
        "api_key": (os.getenv("X_API_KEY", "") or os.getenv("CONSUMER_KEY", "")).strip(),
        "api_key_secret": (os.getenv("X_API_KEY_SECRET", "") or os.getenv("CONSUMER_KEY_SECRET", "")).strip(),
        "access_token": (os.getenv("X_ACCESS_TOKEN", "") or os.getenv("ACCESS_TOKEN", "")).strip(),
        "access_token_secret": (os.getenv("X_ACCESS_TOKEN_SECRET", "") or os.getenv("ACCESS_TOKEN_SECRET", "")).strip(),
    }


def get_bluesky_credentials() -> dict:
    return {
        "handle": os.getenv("BLUESKY_HANDLE", "").strip().lstrip("@"),
        "app_password": os.getenv("BLUESKY_APP_PASSWORD", "").strip(),
    }


def get_linkedin_credentials() -> dict:
    return {
        "client_id": os.getenv("LINKEDIN_CLIENT_ID", "").strip(),
        "client_secret": os.getenv("LINKEDIN_CLIENT_SECRET", "").strip(),
        "redirect_uri": os.getenv("LINKEDIN_REDIRECT_URI", "http://localhost:8080/callback").strip(),
        "access_token": os.getenv("LINKEDIN_ACCESS_TOKEN", "").strip(),
    }
