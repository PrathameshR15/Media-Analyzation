import os
from dotenv import load_dotenv

load_dotenv()

GITHUB_TOKEN: str = os.getenv("GITHUB_TOKEN", "").strip()
DATABASE_URL: str = os.getenv("DATABASE_URL", "sqlite:///./buildathon.db").strip()
MONGO_URL: str = os.getenv("MONGO_URL", "").strip()
MONGO_DB: str = os.getenv("MONGO_DB", "buildathon").strip()
SYNC_INTERVAL_MINUTES: int = int(os.getenv("SYNC_INTERVAL_MINUTES", "60"))
BUILDATHON_DAYS: int = int(os.getenv("BUILDATHON_DAYS", "15"))

APIFY_TOKEN: str = os.getenv("APIFY_TOKEN", "").strip()
APIFY_TOKENS: list[str] = [
    t.strip()
    for t in (os.getenv("APIFY_TOKENS", "") or os.getenv("APIFY_TOKEN", "")).split(",")
    if t.strip()
]
if APIFY_TOKEN and APIFY_TOKEN not in APIFY_TOKENS:
    APIFY_TOKENS.insert(0, APIFY_TOKEN)
APIFY_IG_ACTOR: str = os.getenv("APIFY_IG_ACTOR", "apify~instagram-post-scraper").strip()
APIFY_IG_RESULTS_LIMIT: int = int(os.getenv("APIFY_IG_RESULTS_LIMIT", "10"))
APIFY_X_ACTOR: str = os.getenv("APIFY_X_ACTOR", "hyperbach~x-tweet-scraper").strip()
APIFY_X_RESULTS_LIMIT: int = int(os.getenv("APIFY_X_RESULTS_LIMIT", "10"))
APIFY_LI_ACTOR: str = os.getenv("APIFY_LI_ACTOR", "harvestapi~linkedin-profile-posts").strip()
APIFY_LI_RESULTS_LIMIT: int = int(os.getenv("APIFY_LI_RESULTS_LIMIT", "10"))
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
