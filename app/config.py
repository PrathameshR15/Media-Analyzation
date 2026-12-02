import os
from dotenv import load_dotenv

load_dotenv()

GITHUB_TOKEN: str = os.getenv("GITHUB_TOKEN", "").strip()
DATABASE_URL: str = os.getenv("DATABASE_URL", "sqlite:///./buildathon.db").strip()
MONGO_URL: str = os.getenv("MONGO_URL", "").strip()
MONGO_DB: str = os.getenv("MONGO_DB", "buildathon").strip()
SYNC_INTERVAL_MINUTES: int = int(os.getenv("SYNC_INTERVAL_MINUTES", "60"))
BUILDATHON_DAYS: int = int(os.getenv("BUILDATHON_DAYS", "15"))
SOCIAL_SYNC_COOLDOWN_MINUTES: int = int(os.getenv("SOCIAL_SYNC_COOLDOWN_MINUTES", "60"))

def _load_token_list(single_key: str, numbered_prefix: str, multi_key: str) -> list[str]:
    """Collect deduplicated tokens from <SINGLE>, <PREFIX>_1..5, and comma-separated <MULTI>."""
    candidates: list[str] = []
    single = os.getenv(single_key, "").strip()
    if single:
        candidates.append(single)
    for idx in range(1, 6):
        t = os.getenv(f"{numbered_prefix}_{idx}", "").strip()
        if t:
            candidates.append(t)
    for t in os.getenv(multi_key, "").split(","):
        t = t.strip()
        if t:
            candidates.append(t)
    seen: set[str] = set()
    ordered: list[str] = []
    for t in candidates:
        if t not in seen:
            seen.add(t)
            ordered.append(t)
    return ordered


APIFY_TOKEN: str = os.getenv("APIFY_TOKEN", "").strip()
APIFY_TOKENS: list[str] = _load_token_list("APIFY_TOKEN", "APIFY_TOKEN", "APIFY_TOKENS")
APIFY_IG_ACTOR: str = os.getenv("APIFY_IG_ACTOR", "apify~instagram-post-scraper").strip()
APIFY_IG_RESULTS_LIMIT: int = int(os.getenv("APIFY_IG_RESULTS_LIMIT", "10"))
APIFY_X_ACTOR: str = os.getenv("APIFY_X_ACTOR", "hyperbach~x-tweet-scraper").strip()
APIFY_X_RESULTS_LIMIT: int = int(os.getenv("APIFY_X_RESULTS_LIMIT", "10"))
APIFY_LI_ACTOR: str = os.getenv("APIFY_LI_ACTOR", "harvestapi~linkedin-profile-posts").strip()
APIFY_LI_RESULTS_LIMIT: int = int(os.getenv("APIFY_LI_RESULTS_LIMIT", "10"))
BROWSERLESS_TOKENS: list[str] = _load_token_list("BROWSERLESS_TOKEN", "BROWSERLESS_TOKEN", "BROWSERLESS_TOKENS")
BROWSERLESS_TOKEN: str = BROWSERLESS_TOKENS[0] if BROWSERLESS_TOKENS else ""
BROWSERLESS_BASE_URL: str = os.getenv(
    "BROWSERLESS_BASE_URL", "https://production-sfo.browserless.io"
).strip().rstrip("/")
MSTSCAN_API_BASE: str = os.getenv("MSTSCAN_API_BASE", "https://testnet.mstscan.com/api/v2").strip().rstrip("/")
CORS_ORIGINS: list[str] = [
    o.strip() for o in os.getenv("CORS_ORIGINS", "*").split(",") if o.strip()
]
API_SECRET: str = os.getenv("API_SECRET", "").strip()

# Lockfiles and minified assets excluded from "lines changed" to prevent score gaming
IGNORED_FILE_SUFFIXES = (
    "package-lock.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "poetry.lock",
    "uv.lock",
    "Cargo.lock",
    "Gemfile.lock",
    "composer.lock",
    ".min.js",
    ".min.css",
)
