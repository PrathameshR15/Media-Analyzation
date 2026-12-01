from app.config import IGNORED_FILE_SUFFIXES


def is_ignored_file(filename: str) -> bool:
    """Return True for lockfiles or minified assets that shouldn't inflate line-change scores."""
    lower = (filename or "").lower()
    return any(lower.endswith(suffix) for suffix in IGNORED_FILE_SUFFIXES)


def filter_commit_files(files: list[dict]) -> tuple[int, int, int]:
    """Compute (additions, deletions, files_changed) excluding ignored lockfiles/minified files."""
    additions = 0
    deletions = 0
    files_changed = 0
    for f in files or []:
        fname = f.get("filename", "")
        if is_ignored_file(fname):
            continue
        additions += int(f.get("additions") or 0)
        deletions += int(f.get("deletions") or 0)
        files_changed += 1
    return additions, deletions, files_changed


def compute_daily_score(
    commits_count: int,
    total_changes: int,
    prs_opened: int,
    prs_merged: int,
) -> int:
    """
    Score formula prioritizing meaningful code changes and merged PRs:
    - 1 point per 10 lines changed (additions + deletions), capped at 500 pts/day to prevent spam
    - 5 points per non-merge commit
    - 5 points per PR opened
    - 15 points per PR merged
    """
    change_points = min(total_changes // 10, 500)
    return (
        change_points
        + (commits_count * 5)
        + (prs_opened * 5)
        + (prs_merged * 15)
    )


GRAND_WEIGHTS = {
    "contracts": 0.70,
    "social": 0.25,
    "github": 0.05,
}


def _minmax_100(raw_map: dict[str, float]) -> dict[str, float]:
    """Normalize raw scores per pillar onto a 0..100 scale."""
    if not raw_map:
        return {}
    vals = list(raw_map.values())
    min_v, max_v = min(vals), max(vals)
    if max_v == min_v:
        return {k: (100.0 if v > 0 else 0.0) for k, v in raw_map.items()}
    return {k: round(((v - min_v) / (max_v - min_v)) * 100.0, 2) for k, v in raw_map.items()}


import re


def extract_clean_name(raw: str) -> str:
    """Extract a human-readable name from a URL, handle, or display name."""
    s = (raw or "").strip()
    if not s:
        return "unknown"
    # Strip URL scheme/domain/fragment/query
    s = re.sub(r"^https?://(www\.)?(instagram\.com|x\.com|twitter\.com|linkedin\.com/in|linkedin\.com/company|github\.com)/", "", s, flags=re.I)
    s = s.split("?")[0].split("#")[0].strip("/@ ")
    # Remove trailing LinkedIn-style numeric/hex IDs (e.g. -2885b8442) and trailing digits
    s = re.sub(r"-[0-9a-f]{6,}$", "", s, flags=re.I)
    s = re.sub(r"\d+$", "", s)
    # Replace separators with spaces and strip common org/handle suffixes
    parts = [p for p in re.split(r"[-_.\s]+", s) if p]
    return " ".join(parts) if parts else raw.strip()


def match_participant_key(raw: str, known_groups: dict[str, str]) -> tuple[str, str]:
    """
    Predict/match a raw name or URL to an existing participant group key when unambiguous.
    Returns (group_key, display_name).
    """
    cleaned = extract_clean_name(raw)
    low = cleaned.lower()
    tokens = [t for t in low.split() if len(t) >= 3]
    primary = tokens[0] if tokens else low

    # 1. Exact cleaned match
    if low in known_groups:
        return low, known_groups[low]

    # 2. Match against existing groups by shared primary token (first name / handle prefix)
    # unless both have distinct second tokens (e.g. 'rahul sharma' vs 'rahul verma')
    stop_suffixes = {"mst", "creator", "dev", "official", "web3", "eth"}
    for g_key, g_name in known_groups.items():
        g_tokens = g_key.split()
        g_primary = g_tokens[0] if g_tokens else g_key
        if not primary or not g_primary:
            continue
        same_first = (
            primary == g_primary
            or (len(primary) >= 4 and len(g_primary) >= 4 and (primary.startswith(g_primary) or g_primary.startswith(primary)))
        )
        if not same_first:
            continue
        sec_a = [t for t in tokens[1:] if t not in stop_suffixes]
        sec_b = [t for t in g_tokens[1:] if t not in stop_suffixes]
        if sec_a and sec_b and set(sec_a).isdisjoint(set(sec_b)):
            continue
        # Prefer longer / multi-word display name (e.g. 'Pratham Agarkar' over 'Pratham')
        best_name = g_name if len(g_name) >= len(cleaned.title()) else cleaned.title()
        known_groups[g_key] = best_name
        return g_key, best_name

    display = cleaned.title() if not raw.startswith("http") and " " in cleaned else cleaned.title()
    known_groups[low] = display
    return low, display


def compute_grand_leaderboard(
    contracts_scores: dict[str, float],
    social_scores: dict[str, float],
    github_scores: dict[str, float],
    display_names: dict[str, str] | None = None,
) -> list[dict]:
    """
    Combine normalized (0-100) pillar scores with:
      final = 0.70 * SmartContract + 0.25 * SocialMedia + 0.05 * GitHub
    Keys in each dict are normalized lowercase participant identifiers.
    """
    c_norm = _minmax_100(contracts_scores)
    s_norm = _minmax_100(social_scores)
    g_norm = _minmax_100(github_scores)

    all_users = set(contracts_scores) | set(social_scores) | set(github_scores)
    names = display_names or {}
    rows = []
    for u in all_users:
        cn = c_norm.get(u, 0.0)
        sn = s_norm.get(u, 0.0)
        gn = g_norm.get(u, 0.0)
        cw = round(GRAND_WEIGHTS["contracts"] * cn, 2)
        sw = round(GRAND_WEIGHTS["social"] * sn, 2)
        gw = round(GRAND_WEIGHTS["github"] * gn, 2)
        final = round(cw + sw + gw, 2)
        rows.append(
            {
                "participant": names.get(u, u),
                "participant_key": u,
                "final_score": final,
                "contracts_raw": round(float(contracts_scores.get(u, 0.0)), 2),
                "contracts_norm": cn,
                "contracts_weighted": cw,
                "social_raw": round(float(social_scores.get(u, 0.0)), 2),
                "social_norm": sn,
                "social_weighted": sw,
                "github_raw": round(float(github_scores.get(u, 0.0)), 2),
                "github_norm": gn,
                "github_weighted": gw,
            }
        )
    rows.sort(key=lambda r: (r["final_score"], r["contracts_raw"], r["social_raw"], r["github_raw"]), reverse=True)
    for idx, r in enumerate(rows, start=1):
        r["rank"] = idx
    return rows
