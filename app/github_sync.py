import asyncio
import re
from datetime import datetime, timedelta, timezone
import httpx
from sqlalchemy.orm import Session

from app.config import BUILDATHON_DAYS, GITHUB_TOKEN
from app.models import (
    CommitRecord,
    DailySnapshot,
    Participant,
    PullRequestRecord,
    SyncLog,
    TrackedRepo,
)
from app.scoring import compute_daily_score, filter_commit_files

GITHUB_API = "https://api.github.com"


def parse_repo_input(raw: str) -> tuple[str, str, str]:
    """Parse 'https://github.com/owner/repo' or 'owner/repo' -> (owner, repo, full_name)."""
    s = raw.strip().rstrip("/")
    s = re.sub(r"\.git$", "", s)
    m = re.search(r"github\.com/([^/]+)/([^/?#]+)", s)
    if m:
        owner, repo = m.group(1), m.group(2)
    elif "/" in s and len(s.split("/")) == 2:
        owner, repo = s.split("/", 1)
    else:
        raise ValueError("Provide a valid GitHub repo URL or 'owner/repo'")
    return owner, repo, f"{owner}/{repo}"


def parse_username_input(raw: str) -> tuple[str, str]:
    """Parse 'https://github.com/user' or 'user' -> (username, github_url)."""
    s = raw.strip().rstrip("/").lstrip("@")
    m = re.search(r"github\.com/([^/?#]+)", s)
    username = m.group(1) if m else s
    if not username or "/" in username:
        raise ValueError("Provide a valid GitHub username or profile URL")
    return username.lower(), f"https://github.com/{username}"


def _headers() -> dict[str, str]:
    h = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "MST-Buildathon-Tracker/1.0",
    }
    if GITHUB_TOKEN:
        h["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    return h


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


async def _fetch_commit_detail(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    full_name: str,
    sha: str,
) -> dict | None:
    async with sem:
        resp = await client.get(f"{GITHUB_API}/repos/{full_name}/commits/{sha}")
        if resp.status_code == 200:
            return resp.json()
        return None


def rebuild_snapshots_for_users(db: Session, usernames: set[str]) -> None:
    """Recompute DailySnapshot rows from stored CommitRecord & PullRequestRecord."""
    if not usernames:
        return

    now = datetime.now(timezone.utc)
    cutoff_date = (now - timedelta(days=BUILDATHON_DAYS)).strftime("%Y-%m-%d")

    for uname in usernames:
        commits = (
            db.query(CommitRecord)
            .filter(
                CommitRecord.github_username == uname,
                CommitRecord.is_merge.is_(False),
            )
            .all()
        )
        prs_opened = (
            db.query(PullRequestRecord)
            .filter(PullRequestRecord.github_username == uname)
            .all()
        )
        prs_merged = (
            db.query(PullRequestRecord)
            .filter(
                PullRequestRecord.github_username == uname,
                PullRequestRecord.is_merged.is_(True),
            )
            .all()
        )

        by_date: dict[str, dict[str, int]] = {}

        def _bucket(d: str) -> dict[str, int]:
            if d not in by_date:
                by_date[d] = {
                    "commits_count": 0,
                    "additions": 0,
                    "deletions": 0,
                    "total_changes": 0,
                    "files_changed": 0,
                    "prs_opened": 0,
                    "prs_merged": 0,
                }
            return by_date[d]

        for c in commits:
            b = _bucket(c.commit_date)
            b["commits_count"] += 1
            b["additions"] += c.additions
            b["deletions"] += c.deletions
            b["total_changes"] += c.total_changes
            b["files_changed"] += c.files_changed

        for pr in prs_opened:
            _bucket(pr.created_date)["prs_opened"] += 1

        for pr in prs_merged:
            if pr.merged_date:
                _bucket(pr.merged_date)["prs_merged"] += 1

        for d, stats in by_date.items():
            score = compute_daily_score(
                stats["commits_count"],
                stats["total_changes"],
                stats["prs_opened"],
                stats["prs_merged"],
            )
            snap = (
                db.query(DailySnapshot)
                .filter(
                    DailySnapshot.github_username == uname,
                    DailySnapshot.snapshot_date == d,
                )
                .first()
            )
            if not snap:
                snap = DailySnapshot(github_username=uname, snapshot_date=d)
                db.add(snap)
            snap.commits_count = stats["commits_count"]
            snap.additions = stats["additions"]
            snap.deletions = stats["deletions"]
            snap.total_changes = stats["total_changes"]
            snap.files_changed = stats["files_changed"]
            snap.prs_opened = stats["prs_opened"]
            snap.prs_merged = stats["prs_merged"]
            snap.daily_score = score
            snap.updated_at = now

    db.commit()


def _ensure_participant(
    db: Session, login: str, display_name: str, cache: dict[str, Participant]
) -> None:
    p = cache.get(login)
    if p is None:
        p = db.query(Participant).filter(Participant.github_username == login).first()
        if p is not None:
            cache[login] = p
    if p is None:
        p = Participant(
            name=display_name,
            github_username=login,
            github_url=f"https://github.com/{login}",
        )
        db.add(p)
        cache[login] = p
    elif (p.name == login or not p.name) and display_name != login:
        p.name = display_name


async def sync_repo(db: Session, repo: TrackedRepo) -> dict:
    """Incrementally sync commits & PRs from a GitHub repo for the 15-day window."""
    since_dt = datetime.now(timezone.utc) - timedelta(days=BUILDATHON_DAYS)
    since_iso = since_dt.isoformat()
    affected_users: set[str] = set()
    new_commits_count = 0
    prs_count = 0
    participant_cache: dict[str, Participant] = {
        p.github_username: p for p in db.query(Participant).all()
    }

    try:
        async with httpx.AsyncClient(headers=_headers(), timeout=30.0) as client:
            # 1. Discover all branches so commits on feature branches are also captured
            branches: list[str] = []
            br_resp = await client.get(
                f"{GITHUB_API}/repos/{repo.full_name}/branches",
                params={"per_page": 100},
            )
            if br_resp.status_code == 200:
                branches = [b["name"] for b in (br_resp.json() or []) if b.get("name")]
            if not branches:
                branches = [""]

            pending_shas: list[dict] = []
            seen_shas: set[str] = set()
            for br in branches:
                page = 1
                while True:
                    params = {"per_page": 100, "page": page}
                    if br:
                        params["sha"] = br
                    r = await client.get(
                        f"{GITHUB_API}/repos/{repo.full_name}/commits",
                        params=params,
                    )
                    if r.status_code == 409:
                        break  # Empty repository
                    if r.status_code != 200:
                        if br:
                            break
                        raise RuntimeError(f"GitHub commits API {r.status_code}: {r.text[:200]}")
                    items = r.json()
                    if not items:
                        break
                    for item in items:
                        sha = item.get("sha")
                        if not sha or sha in seen_shas:
                            continue
                        seen_shas.add(sha)
                        exists = db.query(CommitRecord.id).filter(CommitRecord.sha == sha).first()
                        if not exists:
                            pending_shas.append(item)
                    if len(items) < 100:
                        break
                    page += 1

            # 2. Fetch commit stats concurrently (bounded by semaphore)
            sem = asyncio.Semaphore(5)
            details = await asyncio.gather(
                *[
                    _fetch_commit_detail(client, sem, repo.full_name, c["sha"])
                    for c in pending_shas
                ]
            )

            for item, detail in zip(pending_shas, details):
                author_obj = item.get("author") or {}
                login = (author_obj.get("login") or "").lower()
                if not login:
                    # Fallback to git commit author name if unlinked
                    git_author = (item.get("commit") or {}).get("author") or {}
                    login = (git_author.get("name") or "unknown").lower().replace(" ", "_")

                commit_meta = (item.get("commit") or {}).get("author") or {}
                committed_at = _parse_iso(commit_meta.get("date")) or datetime.now(timezone.utc)
                commit_date = committed_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
                is_merge = len(item.get("parents") or []) > 1

                additions, deletions, files_changed = 0, 0, 0
                if detail and not is_merge:
                    additions, deletions, files_changed = filter_commit_files(
                        detail.get("files") or []
                    )

                rec = CommitRecord(
                    repo_id=repo.id,
                    sha=item["sha"],
                    github_username=login,
                    commit_date=commit_date,
                    committed_at=committed_at,
                    message=((item.get("commit") or {}).get("message") or "")[:500],
                    additions=additions,
                    deletions=deletions,
                    total_changes=additions + deletions,
                    files_changed=files_changed,
                    is_merge=is_merge,
                )
                db.add(rec)
                affected_users.add(login)
                new_commits_count += 1

                # Auto-register contributor with display name if not present
                display_name = (commit_meta.get("name") or login).strip() or login
                _ensure_participant(db, login, display_name, participant_cache)

            # 3. Paginate PRs updated recently
            page = 1
            while True:
                r = await client.get(
                    f"{GITHUB_API}/repos/{repo.full_name}/pulls",
                    params={
                        "state": "all",
                        "sort": "updated",
                        "direction": "desc",
                        "per_page": 100,
                        "page": page,
                    },
                )
                if r.status_code != 200:
                    raise RuntimeError(f"GitHub pulls API {r.status_code}: {r.text[:200]}")
                prs = r.json()
                if not prs:
                    break
                stop_paging = False
                for pr in prs:
                    login = ((pr.get("user") or {}).get("login") or "unknown").lower()
                    created_at = _parse_iso(pr.get("created_at")) or datetime.now(timezone.utc)
                    merged_at = _parse_iso(pr.get("merged_at"))
                    is_merged = merged_at is not None

                    existing = (
                        db.query(PullRequestRecord)
                        .filter(
                            PullRequestRecord.repo_id == repo.id,
                            PullRequestRecord.pr_number == pr["number"],
                        )
                        .first()
                    )
                    if not existing:
                        existing = PullRequestRecord(
                            repo_id=repo.id,
                            pr_number=pr["number"],
                            github_username=login,
                            created_at=created_at,
                            created_date=created_at.astimezone(timezone.utc).strftime("%Y-%m-%d"),
                        )
                        db.add(existing)
                    existing.title = (pr.get("title") or "")[:500]
                    existing.state = pr.get("state") or "open"
                    existing.is_merged = is_merged
                    existing.merged_at = merged_at
                    existing.merged_date = (
                        merged_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
                        if merged_at
                        else None
                    )
                    affected_users.add(login)
                    prs_count += 1
                    _ensure_participant(db, login, login, participant_cache)
                if stop_paging or len(prs) < 100:
                    break
                page += 1

        db.commit()
        rebuild_snapshots_for_users(db, affected_users)

        repo.last_synced_at = datetime.now(timezone.utc)
        db.add(
            SyncLog(
                repo_full_name=repo.full_name,
                status="success",
                commits_fetched=new_commits_count,
                prs_fetched=prs_count,
            )
        )
        db.commit()
        try:
            from app.mongo_sync import mirror_all_to_mongo

            mirror_all_to_mongo(db)
        except Exception:
            pass
        return {
            "repo": repo.full_name,
            "status": "success",
            "new_commits": new_commits_count,
            "prs_synced": prs_count,
            "users_updated": len(affected_users),
        }
    except Exception as exc:
        db.rollback()
        db.add(
            SyncLog(
                repo_full_name=repo.full_name,
                status="error",
                error_message=str(exc)[:1000],
            )
        )
        db.commit()
        try:
            from app.mongo_sync import mirror_all_to_mongo

            mirror_all_to_mongo(db)
        except Exception:
            pass
        return {"repo": repo.full_name, "status": "error", "error": str(exc)}


async def sync_all_repos(db: Session) -> list[dict]:
    repos = db.query(TrackedRepo).filter(TrackedRepo.is_active.is_(True)).all()
    results = []
    for repo in repos:
        results.append(await sync_repo(db, repo))
    return results


async def sync_admin_account(db: Session, raw_input: str | None = None) -> dict:
    """
    Accept an admin GitHub username (or leave blank to use GITHUB_TOKEN owner),
    or a single repo URL/owner/repo. Discovers repos and syncs commits/PRs.
    """
    cleaned = (raw_input or "").strip()

    # Check if user explicitly passed a single repo (owner/repo or github.com/owner/repo)
    repo_match = re.search(r"github\.com/([^/]+)/([^/?#]+)", cleaned)
    if repo_match or ("/" in cleaned and not cleaned.startswith("http")):
        owner, repo_name, full_name = parse_repo_input(cleaned)
        repo = db.query(TrackedRepo).filter(TrackedRepo.full_name == full_name).first()
        if not repo:
            repo = TrackedRepo(
                owner=owner,
                repo_name=repo_name,
                full_name=full_name,
                repo_url=f"https://github.com/{full_name}",
            )
            db.add(repo)
            db.commit()
            db.refresh(repo)
        res = await sync_repo(db, repo)
        return {"admin": owner, "repos_discovered": 1, "results": [res]}

    async with httpx.AsyncClient(headers=_headers(), timeout=30.0) as client:
        token_login = None
        if GITHUB_TOKEN:
            me = await client.get(f"{GITHUB_API}/user")
            if me.status_code == 200:
                token_login = (me.json() or {}).get("login")

        if cleaned:
            username, _ = parse_username_input(cleaned)
        elif token_login:
            username = token_login.lower()
        else:
            raise ValueError("Enter an admin GitHub username or configure GITHUB_TOKEN in .env")

        # If username matches the PAT owner, use /user/repos so private & public owner repos are included
        if token_login and username.lower() == token_login.lower():
            r = await client.get(
                f"{GITHUB_API}/user/repos",
                params={"per_page": 100, "sort": "updated", "affiliation": "owner"},
            )
        else:
            r = await client.get(
                f"{GITHUB_API}/users/{username}/repos",
                params={"per_page": 100, "sort": "updated"},
            )
        if r.status_code != 200:
            raise RuntimeError(f"GitHub API {r.status_code}: {r.text[:200]}")
        repo_items = r.json() or []

    synced_results = []
    for item in repo_items:
        full_name = item.get("full_name")
        owner = (item.get("owner") or {}).get("login") or username
        repo_name = item.get("name")
        if not full_name or not repo_name:
            continue
        repo = db.query(TrackedRepo).filter(TrackedRepo.full_name == full_name).first()
        if not repo:
            repo = TrackedRepo(
                owner=owner,
                repo_name=repo_name,
                full_name=full_name,
                repo_url=item.get("html_url") or f"https://github.com/{full_name}",
            )
            db.add(repo)
            db.commit()
            db.refresh(repo)
        synced_results.append(await sync_repo(db, repo))

    return {
        "admin": username,
        "repos_discovered": len(repo_items),
        "results": synced_results,
    }
