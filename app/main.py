from collections import defaultdict, deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import hmac
import time
import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.apify_sync import (
    compute_unified_ranking,
    get_apify_quotas,
    is_apify_blocked,
    is_browserless_blocked,
    normalize_social_target,
    score_post_record,
    set_apify_blocked,
    set_browserless_blocked,
    sync_all_social_targets,
    sync_social_target,
)
from app.config import API_SECRET, APIFY_TOKENS, BROWSERLESS_TOKEN, BUILDATHON_DAYS, CORS_ORIGINS, GITHUB_TOKEN, SYNC_INTERVAL_MINUTES
from app.contract_sync import (
    normalize_contract_address,
    sync_all_contracts,
    sync_contract,
)
from app.database import SessionLocal, get_db, init_db
from app.github_sync import (
    parse_repo_input,
    parse_username_input,
    sync_admin_account,
    sync_all_repos,
    sync_repo,
)
from app.mongo_sync import (
    get_mongo_status,
    mirror_all_to_mongo,
    recalculate_from_mongo,
)
from app.models import (
    CommitRecord,
    ContractDailySnapshot,
    ContractTxRecord,
    DailySnapshot,
    Participant,
    SmartContractTarget,
    SocialDailySnapshot,
    SocialPostDailySnapshot,
    SocialPostRecord,
    SocialTarget,
    SyncLog,
    TrackedRepo,
)
from app.scoring import compute_grand_leaderboard, match_participant_key

scheduler = AsyncIOScheduler()


async def scheduled_sync_job():
    db = SessionLocal()
    try:
        await sync_all_repos(db)
    finally:
        db.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    scheduler.add_job(
        scheduled_sync_job,
        "interval",
        minutes=SYNC_INTERVAL_MINUTES,
        id="hourly_github_sync",
        replace_existing=True,
    )
    scheduler.start()
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(
    title="MST Buildathon Tracker",
    description="GitHub, Social Media & Smart Contract Analytics & Leaderboard",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=("*" not in CORS_ORIGINS),
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-API-Key"],
)

_RATE_LIMIT_PATHS = {"/api/scrape-all", "/api/sync", "/api/social/sync", "/api/contracts/sync", "/api/github/admin-sync", "/api/candidates/scrape"}
_rate_buckets: dict[str, deque[float]] = defaultdict(deque)


@app.middleware("http")
async def security_and_rate_limit_middleware(request: Request, call_next):
    # 1. API Key check on state-changing routes when API_SECRET is configured
    if API_SECRET and request.method in ("POST", "PUT", "PATCH", "DELETE") and request.url.path.startswith("/api/"):
        provided = request.headers.get("X-API-Key", "")
        if not hmac.compare_digest(provided, API_SECRET):
            return JSONResponse(status_code=401, content={"detail": "Invalid or missing X-API-Key header"})

    # 2. Per-IP rate limit on heavy sync endpoints (max 10 requests / 60s)
    if request.method == "POST" and request.url.path in _RATE_LIMIT_PATHS:
        client_ip = request.client.host if request.client else "unknown"
        now = time.monotonic()
        q = _rate_buckets[client_ip]
        while q and (now - q[0]) > 60.0:
            q.popleft()
        if len(q) >= 10:
            return JSONResponse(status_code=429, content={"detail": "Rate limit exceeded. Wait 60 seconds."})
        q.append(now)

    response = await call_next(request)
    # 3. Security headers
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


class RepoCreate(BaseModel):
    repo_url: str


class AdminSyncRequest(BaseModel):
    username_or_repo: str | None = None


class ParticipantCreate(BaseModel):
    github: str
    name: str | None = None


class SocialTargetCreate(BaseModel):
    handle_or_url: str
    participant_name: str | None = None
    platform: str = "instagram"


class ContractCreate(BaseModel):
    address: str
    participant_name: str | None = None


class CandidateCreate(BaseModel):
    name: str
    github_username: str | None = None
    instagram: str | None = None
    x: str | None = None
    linkedin: str | None = None
    contract_address: str | None = None


@app.get("/api/health")
def health(db: Session = Depends(get_db)):
    return {
        "ok": True,
        "pat_configured": bool(GITHUB_TOKEN),
        "apify_configured": bool(APIFY_TOKENS),
        "sync_interval_minutes": SYNC_INTERVAL_MINUTES,
        "window_days": BUILDATHON_DAYS,
        "tracked_repos": db.query(TrackedRepo).count(),
        "participants": db.query(Participant).count(),
        "social_targets": db.query(SocialTarget).count(),
    }


@app.get("/api/quota")
async def get_quota(db: Session = Depends(get_db)):
    apify = await get_apify_quotas()
    apify["blocked"] = is_apify_blocked(db)
    gh = {"configured": bool(GITHUB_TOKEN), "limit": 0, "remaining": 0, "used": 0, "remaining_percent": 0.0, "used_percent": 0.0}
    try:
        headers = {"Accept": "application/vnd.github+json", "User-Agent": "MST-Buildathon-Tracker/1.0"}
        if GITHUB_TOKEN:
            headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get("https://api.github.com/rate_limit", headers=headers)
        if r.status_code == 200:
            core = (r.json() or {}).get("resources", {}).get("core", {})
            limit = int(core.get("limit") or 0)
            rem = int(core.get("remaining") or 0)
            used = int(core.get("used") or 0)
            rem_pct = round((rem / limit) * 100, 1) if limit > 0 else 0.0
            gh = {
                "configured": bool(GITHUB_TOKEN),
                "limit": limit,
                "remaining": rem,
                "used": used,
                "remaining_percent": rem_pct,
                "used_percent": round(100.0 - rem_pct, 1) if limit > 0 else 0.0,
            }
    except Exception:
        pass
    return {
        "apify": apify,
        "browserless": {"configured": bool(BROWSERLESS_TOKEN), "blocked": is_browserless_blocked(db)},
        "github": gh,
    }


@app.post("/api/github/admin-sync")
async def admin_sync(payload: AdminSyncRequest | None = None, db: Session = Depends(get_db)):
    raw = payload.username_or_repo if payload else None
    try:
        return await sync_admin_account(db, raw)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=502, detail=str(e))


@app.post("/api/repos", status_code=201)
async def add_repo(payload: RepoCreate, db: Session = Depends(get_db)):
    try:
        owner, repo_name, full_name = parse_repo_input(payload.repo_url)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    existing = db.query(TrackedRepo).filter(TrackedRepo.full_name == full_name).first()
    if existing:
        raise HTTPException(status_code=400, detail=f"{full_name} is already tracked")

    repo = TrackedRepo(
        owner=owner,
        repo_name=repo_name,
        full_name=full_name,
        repo_url=f"https://github.com/{full_name}",
    )
    db.add(repo)
    db.commit()
    db.refresh(repo)

    sync_result = await sync_repo(db, repo)
    return {"repo": full_name, "sync": sync_result}


@app.get("/api/repos")
def list_repos(db: Session = Depends(get_db)):
    repos = db.query(TrackedRepo).order_by(TrackedRepo.created_at.desc()).all()
    logs = db.query(SyncLog).order_by(SyncLog.synced_at.desc()).limit(10).all()
    return {
        "repos": [
            {
                "id": r.id,
                "full_name": r.full_name,
                "repo_url": r.repo_url,
                "is_active": r.is_active,
                "last_synced_at": r.last_synced_at,
            }
            for r in repos
        ],
        "recent_logs": [
            {
                "repo": l.repo_full_name,
                "status": l.status,
                "commits_fetched": l.commits_fetched,
                "prs_fetched": l.prs_fetched,
                "error": l.error_message,
                "synced_at": l.synced_at,
            }
            for l in logs
        ],
    }


@app.post("/api/candidates", status_code=201)
def register_candidate(payload: CandidateCreate, db: Session = Depends(get_db)):
    """Register or link a candidate across GitHub, Instagram, X, LinkedIn, and Smart Contract (0 credits)."""
    name = (payload.name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="Candidate name is required")

    added: list[str] = []
    existing: list[str] = []

    if payload.github_username and payload.github_username.strip():
        try:
            username, github_url = parse_username_input(payload.github_username)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=f"GitHub: {e}")
        p = db.query(Participant).filter(Participant.github_username == username).first()
        if p:
            p.name = name
            existing.append(f"GitHub (@{username})")
        else:
            db.add(Participant(name=name, github_username=username, github_url=github_url))
            added.append(f"GitHub (@{username})")

    for plat, raw in (("instagram", payload.instagram), ("x", payload.x), ("linkedin", payload.linkedin)):
        if not raw or not raw.strip():
            continue
        try:
            detected_plat, normalized = normalize_social_target(raw, plat)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=f"{plat}: {e}")
        st = db.query(SocialTarget).filter(SocialTarget.handle_or_url == normalized).first()
        if st:
            st.participant_name = name
            existing.append(detected_plat)
        else:
            db.add(SocialTarget(participant_name=name, platform=detected_plat, handle_or_url=normalized))
            added.append(detected_plat)

    if payload.contract_address and payload.contract_address.strip():
        try:
            addr = normalize_contract_address(payload.contract_address)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=f"Contract: {e}")
        ct = db.query(SmartContractTarget).filter(SmartContractTarget.contract_address == addr).first()
        if ct:
            ct.participant_name = name
            existing.append("contract")
        else:
            db.add(SmartContractTarget(participant_name=name, contract_address=addr))
            added.append("contract")

    if not added and not existing:
        raise HTTPException(status_code=400, detail="Provide at least one profile (GitHub, Social, or Contract)")

    db.commit()
    return {"name": name, "added": added, "existing": existing}


def _find_candidate_records(db: Session, participant: str) -> tuple[list[Participant], list[SocialTarget], list[SmartContractTarget]]:
    """Find Participant, active SocialTarget, and active SmartContractTarget rows matching a candidate."""
    target_name = participant.strip()
    groups: dict = {}
    target_key, _ = match_participant_key(target_name, groups)

    def _matches(raw_name: str | None, fallback: str) -> bool:
        cand = (raw_name or fallback or "").strip()
        if cand.lower() == target_name.lower():
            return True
        k, _ = match_participant_key(cand, groups)
        return k == target_key

    participants = [
        p for p in db.query(Participant).all() if _matches(p.name, p.github_username)
    ]
    social_targets = [
        t
        for t in db.query(SocialTarget).filter(SocialTarget.is_active.is_(True)).all()
        if _matches(t.participant_name, t.handle_or_url)
    ]
    contract_targets = [
        c
        for c in db.query(SmartContractTarget).filter(SmartContractTarget.is_active.is_(True)).all()
        if _matches(c.participant_name, c.contract_address)
    ]
    return participants, social_targets, contract_targets


@app.get("/api/candidates/details")
def get_candidate_details(
    participant: str = Query(..., description="Candidate name or handle"),
    db: Session = Depends(get_db),
):
    """Fetch a candidate's linked GitHub, social, and contract fields for editing."""
    participants, social_targets, contract_targets = _find_candidate_records(db, participant)
    if not participants and not social_targets and not contract_targets:
        raise HTTPException(status_code=404, detail=f"Candidate '{participant}' not found")
    by_plat = {t.platform: t.handle_or_url for t in social_targets}
    return {
        "name": participant.strip(),
        "github_username": participants[0].github_username if participants else "",
        "instagram": by_plat.get("instagram", ""),
        "x": by_plat.get("x", ""),
        "linkedin": by_plat.get("linkedin", ""),
        "contract_address": contract_targets[0].contract_address if contract_targets else "",
    }


@app.put("/api/candidates")
def update_candidate(
    payload: CandidateCreate,
    participant: str = Query(..., description="Original candidate name to update"),
    db: Session = Depends(get_db),
):
    """Update a candidate's name and linked GitHub, social, or contract profiles (0 credits)."""
    new_name = (payload.name or "").strip()
    if not new_name:
        raise HTTPException(status_code=400, detail="Candidate name is required")

    participants, social_targets, contract_targets = _find_candidate_records(db, participant)
    if not participants and not social_targets and not contract_targets:
        raise HTTPException(status_code=404, detail=f"Candidate '{participant}' not found")

    for p in participants:
        p.name = new_name
    for t in social_targets:
        t.participant_name = new_name
    for c in contract_targets:
        c.participant_name = new_name

    if payload.github_username is not None and payload.github_username.strip():
        try:
            username, github_url = parse_username_input(payload.github_username)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=f"GitHub: {e}")
        existing_p = db.query(Participant).filter(Participant.github_username == username).first()
        if existing_p:
            existing_p.name = new_name
        else:
            db.add(Participant(name=new_name, github_username=username, github_url=github_url))

    for plat, raw in (("instagram", payload.instagram), ("x", payload.x), ("linkedin", payload.linkedin)):
        if raw is None or not raw.strip():
            continue
        try:
            detected_plat, normalized = normalize_social_target(raw, plat)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=f"{plat}: {e}")
        existing_st = db.query(SocialTarget).filter(SocialTarget.handle_or_url == normalized).first()
        if existing_st:
            existing_st.participant_name = new_name
            existing_st.is_active = True
        else:
            db.add(SocialTarget(participant_name=new_name, platform=detected_plat, handle_or_url=normalized))

    if payload.contract_address is not None and payload.contract_address.strip():
        try:
            addr = normalize_contract_address(payload.contract_address)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=f"Contract: {e}")
        existing_ct = db.query(SmartContractTarget).filter(SmartContractTarget.contract_address == addr).first()
        if existing_ct:
            existing_ct.participant_name = new_name
            existing_ct.is_active = True
        else:
            db.add(SmartContractTarget(participant_name=new_name, contract_address=addr))

    db.commit()
    mirror_all_to_mongo(db)
    return {"name": new_name, "updated": True}


@app.delete("/api/candidates")
def delete_candidate(
    participant: str = Query(..., description="Candidate name or handle to delete"),
    db: Session = Depends(get_db),
):
    """Delete a candidate and all their linked social, contract, and participant records."""
    participants, social_targets, contract_targets = _find_candidate_records(db, participant)
    if not participants and not social_targets and not contract_targets:
        raise HTTPException(status_code=404, detail=f"Candidate '{participant}' not found")

    for t in social_targets:
        db.query(SocialPostDailySnapshot).filter(SocialPostDailySnapshot.target_id == t.id).delete()
        db.query(SocialDailySnapshot).filter(SocialDailySnapshot.target_id == t.id).delete()
        db.query(SocialPostRecord).filter(SocialPostRecord.target_id == t.id).delete()
        db.delete(t)

    for c in contract_targets:
        db.query(ContractDailySnapshot).filter(ContractDailySnapshot.contract_id == c.id).delete()
        db.query(ContractTxRecord).filter(ContractTxRecord.contract_id == c.id).delete()
        db.delete(c)

    for p in participants:
        db.delete(p)

    db.commit()
    mirror_all_to_mongo(db)
    return {
        "deleted": participant.strip(),
        "participants_removed": len(participants),
        "social_targets_removed": len(social_targets),
        "contracts_removed": len(contract_targets),
    }


@app.post("/api/candidates/scrape")
async def scrape_single_candidate(
    participant: str = Query(..., description="Candidate name or handle to scrape across all platforms"),
    force: bool = Query(default=True, description="Bypass cooldown for this individual scrape"),
    db: Session = Depends(get_db),
):
    """Scrape all social media (IG, X, LinkedIn), smart contracts, and GitHub repos for one candidate."""
    target_name = participant.strip()
    if not target_name:
        raise HTTPException(status_code=400, detail="participant is required")

    _, social_targets, contract_targets = _find_candidate_records(db, target_name)

    if not social_targets and not contract_targets:
        raise HTTPException(status_code=404, detail=f"No social or contract targets found for '{target_name}'")

    social_results = [await sync_social_target(db, t, force=force) for t in social_targets]
    contract_results = [await sync_contract(db, c) for c in contract_targets]
    gh_results = await sync_all_repos(db)
    mirror_all_to_mongo(db)

    return {
        "participant": target_name,
        "social_synced": len(social_results),
        "social_results": social_results,
        "contracts_synced": len(contract_results),
        "contract_results": contract_results,
        "github_synced": len(gh_results),
    }


@app.post("/api/participants", status_code=201)
def register_participant(payload: ParticipantCreate, db: Session = Depends(get_db)):
    try:
        username, github_url = parse_username_input(payload.github)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    existing = db.query(Participant).filter(Participant.github_username == username).first()
    if existing:
        raise HTTPException(status_code=400, detail=f"@{username} is already registered")

    p = Participant(
        name=payload.name or username,
        github_username=username,
        github_url=github_url,
    )
    db.add(p)
    db.commit()
    db.refresh(p)
    return {"id": p.id, "name": p.name, "github_username": p.github_username, "github_url": p.github_url}


@app.get("/api/participants")
def list_participants(db: Session = Depends(get_db)):
    rows = db.query(Participant).order_by(Participant.created_at.desc()).all()
    return [
        {
            "id": p.id,
            "name": p.name,
            "github_username": p.github_username,
            "github_url": p.github_url,
        }
        for p in rows
    ]


@app.post("/api/sync")
async def trigger_sync(db: Session = Depends(get_db)):
    results = await sync_all_repos(db)
    return {"synced_repos": len(results), "results": results}


@app.get("/api/leaderboard")
def get_leaderboard(
    days: int = Query(default=0, ge=0, le=3650),
    db: Session = Depends(get_db),
):
    q = db.query(
        DailySnapshot.github_username,
        func.sum(DailySnapshot.commits_count).label("commits"),
        func.sum(DailySnapshot.additions).label("additions"),
        func.sum(DailySnapshot.deletions).label("deletions"),
        func.sum(DailySnapshot.total_changes).label("total_changes"),
        func.sum(DailySnapshot.files_changed).label("files_changed"),
        func.sum(DailySnapshot.prs_opened).label("prs_opened"),
        func.sum(DailySnapshot.prs_merged).label("prs_merged"),
        func.sum(DailySnapshot.daily_score).label("score"),
        func.count(DailySnapshot.id).label("active_days"),
        func.max(DailySnapshot.updated_at).label("last_scraped_at"),
    )
    cutoff = None
    if days > 0:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
        q = q.filter(DailySnapshot.snapshot_date >= cutoff)
    rows = (
        q.group_by(DailySnapshot.github_username)
        .order_by(
            func.sum(DailySnapshot.daily_score).desc(),
            func.sum(DailySnapshot.total_changes).desc(),
        )
        .all()
    )

    participants = {p.github_username: p for p in db.query(Participant).all()}
    leaderboard = []
    for idx, r in enumerate(rows, start=1):
        p = participants.get(r.github_username)
        leaderboard.append(
            {
                "rank": idx,
                "name": p.name if p else r.github_username,
                "github_username": r.github_username,
                "github_url": p.github_url if p else f"https://github.com/{r.github_username}",
                "score": int(r.score or 0),
                "total_changes": int(r.total_changes or 0),
                "additions": int(r.additions or 0),
                "deletions": int(r.deletions or 0),
                "commits": int(r.commits or 0),
                "files_changed": int(r.files_changed or 0),
                "prs_opened": int(r.prs_opened or 0),
                "prs_merged": int(r.prs_merged or 0),
                "active_days": int(r.active_days or 0),
                "last_scraped_at": r.last_scraped_at.isoformat() if r.last_scraped_at else None,
            }
        )
    return {"window_days": days, "since": cutoff, "leaderboard": leaderboard}


@app.get("/api/analytics/daily")
def get_daily_analytics(
    date: str | None = Query(default=None, description="YYYY-MM-DD (UTC)"),
    db: Session = Depends(get_db),
):
    target_date = date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    snaps = (
        db.query(DailySnapshot)
        .filter(DailySnapshot.snapshot_date == target_date)
        .order_by(DailySnapshot.daily_score.desc(), DailySnapshot.total_changes.desc())
        .all()
    )
    return {
        "date": target_date,
        "active_contributors": len(snaps),
        "contributors": [
            {
                "rank": idx,
                "github_username": s.github_username,
                "score": s.daily_score,
                "total_changes": s.total_changes,
                "additions": s.additions,
                "deletions": s.deletions,
                "commits": s.commits_count,
                "prs_opened": s.prs_opened,
                "prs_merged": s.prs_merged,
            }
            for idx, s in enumerate(snaps, start=1)
        ],
    }


@app.get("/api/analytics/15-days")
def get_15_day_trend(db: Session = Depends(get_db)):
    cutoff = (datetime.now(timezone.utc) - timedelta(days=BUILDATHON_DAYS)).strftime("%Y-%m-%d")
    rows = (
        db.query(
            DailySnapshot.snapshot_date,
            func.count(DailySnapshot.id).label("active_users"),
            func.sum(DailySnapshot.commits_count).label("commits"),
            func.sum(DailySnapshot.total_changes).label("total_changes"),
            func.sum(DailySnapshot.prs_merged).label("prs_merged"),
        )
        .filter(DailySnapshot.snapshot_date >= cutoff)
        .group_by(DailySnapshot.snapshot_date)
        .order_by(DailySnapshot.snapshot_date.asc())
        .all()
    )
    return {
        "window_days": BUILDATHON_DAYS,
        "daily_totals": [
            {
                "date": r.snapshot_date,
                "active_users": int(r.active_users or 0),
                "commits": int(r.commits or 0),
                "total_changes": int(r.total_changes or 0),
                "prs_merged": int(r.prs_merged or 0),
            }
            for r in rows
        ],
    }


@app.get("/api/participants/{username}/report")
def get_participant_report(username: str, db: Session = Depends(get_db)):
    uname = username.lower().lstrip("@")
    cutoff = (datetime.now(timezone.utc) - timedelta(days=BUILDATHON_DAYS)).strftime("%Y-%m-%d")
    snaps = (
        db.query(DailySnapshot)
        .filter(
            DailySnapshot.github_username == uname,
            DailySnapshot.snapshot_date >= cutoff,
        )
        .order_by(DailySnapshot.snapshot_date.asc())
        .all()
    )
    recent_commits = (
        db.query(CommitRecord)
        .filter(CommitRecord.github_username == uname)
        .order_by(CommitRecord.committed_at.desc())
        .limit(20)
        .all()
    )
    return {
        "github_username": uname,
        "window_days": BUILDATHON_DAYS,
        "totals": {
            "score": sum(s.daily_score for s in snaps),
            "total_changes": sum(s.total_changes for s in snaps),
            "commits": sum(s.commits_count for s in snaps),
            "prs_opened": sum(s.prs_opened for s in snaps),
            "prs_merged": sum(s.prs_merged for s in snaps),
            "active_days": len(snaps),
        },
        "daily_breakdown": [
            {
                "date": s.snapshot_date,
                "score": s.daily_score,
                "commits": s.commits_count,
                "total_changes": s.total_changes,
                "additions": s.additions,
                "deletions": s.deletions,
                "prs_opened": s.prs_opened,
                "prs_merged": s.prs_merged,
            }
            for s in snaps
        ],
        "recent_commits": [
            {
                "sha": c.sha[:7],
                "date": c.commit_date,
                "message": c.message,
                "additions": c.additions,
                "deletions": c.deletions,
                "is_merge": c.is_merge,
            }
            for c in recent_commits
        ],
    }


@app.post("/api/social/targets", status_code=201)
async def add_social_target(
    payload: SocialTargetCreate,
    sync_now: bool = Query(default=False, description="Set true to scrape immediately; default false saves credits"),
    db: Session = Depends(get_db),
):
    try:
        platform, normalized = normalize_social_target(payload.handle_or_url, payload.platform)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    existing = db.query(SocialTarget).filter(SocialTarget.handle_or_url == normalized).first()
    if existing:
        raise HTTPException(status_code=400, detail=f"{normalized} is already tracked")

    target = SocialTarget(
        participant_name=payload.participant_name or normalized,
        platform=platform,
        handle_or_url=normalized,
    )
    db.add(target)
    db.commit()
    db.refresh(target)

    sync_res = (
        await sync_social_target(db, target, force=True)
        if sync_now
        else {"status": "skipped", "reason": "Added without scraping (0 credits spent)"}
    )
    return {"platform": platform, "target": target.handle_or_url, "sync": sync_res}


@app.get("/api/social/targets")
def list_social_targets(
    platform: str | None = Query(default=None, description="Filter by platform (instagram|x|linkedin)"),
    db: Session = Depends(get_db),
):
    q = db.query(SocialTarget)
    if platform:
        q = q.filter(SocialTarget.platform == platform.strip().lower())
    rows = q.order_by(SocialTarget.created_at.desc()).all()
    return [
        {
            "id": t.id,
            "participant_name": t.participant_name,
            "platform": t.platform,
            "handle_or_url": t.handle_or_url,
            "last_synced_at": t.last_synced_at,
        }
        for t in rows
    ]


@app.post("/api/social/lock")
def toggle_social_lock(
    blocked: bool = Query(..., description="true to block all Apify calls, false to allow"),
    db: Session = Depends(get_db),
):
    state = set_apify_blocked(db, blocked)
    return {"apify_blocked": state}


@app.post("/api/social/browserless-lock")
def toggle_browserless_lock(
    blocked: bool = Query(..., description="true to block all Browserless calls, false to allow"),
    db: Session = Depends(get_db),
):
    state = set_browserless_blocked(db, blocked)
    return {"browserless_blocked": state}


@app.post("/api/social/sync")
async def trigger_social_sync(
    target: str | None = Query(default=None, description="Optional handle or URL to sync only that profile"),
    force: bool = Query(default=False, description="Bypass cooldown and re-scrape recently synced targets"),
    db: Session = Depends(get_db),
):
    if target:
        row = db.query(SocialTarget).filter(SocialTarget.handle_or_url == target).first()
        if not row:
            raise HTTPException(status_code=404, detail=f"Social target '{target}' not found")
        res = await sync_social_target(db, row, force=force)
        return {"synced_targets": 1, "results": [res]}
    results = await sync_all_social_targets(db, force=force)
    return {"synced_targets": len(results), "results": results}


@app.get("/api/social/leaderboard")
def get_social_leaderboard(
    platform: str | None = Query(default=None, description="Filter by platform (instagram|x|linkedin)"),
    target: str | None = Query(default=None, description="Filter by handle or URL"),
    db: Session = Depends(get_db),
):
    subq = (
        db.query(
            SocialDailySnapshot.target_id,
            func.max(SocialDailySnapshot.snapshot_date).label("latest_date"),
        )
        .group_by(SocialDailySnapshot.target_id)
        .subquery()
    )
    q = (
        db.query(SocialDailySnapshot, SocialTarget)
        .join(
            subq,
            (SocialDailySnapshot.target_id == subq.c.target_id)
            & (SocialDailySnapshot.snapshot_date == subq.c.latest_date),
        )
        .join(SocialTarget, SocialTarget.id == SocialDailySnapshot.target_id)
    )
    if platform:
        q = q.filter(SocialTarget.platform == platform.strip().lower())
    if target:
        q = q.filter(SocialTarget.handle_or_url == target)
    rows = q.order_by(
        SocialDailySnapshot.engagement_score.desc(),
        SocialDailySnapshot.total_likes.desc(),
    ).all()
    leaderboard = []
    for idx, (s, t) in enumerate(rows, start=1):
        leaderboard.append(
            {
                "rank": idx,
                "participant_name": t.participant_name or s.handle_or_url,
                "platform": s.platform,
                "handle_or_url": s.handle_or_url,
                "posts_count": s.posts_count,
                "total_likes": s.total_likes,
                "total_comments": s.total_comments,
                "total_reposts": s.total_reposts or 0,
                "total_views": s.total_views,
                "engagement_score": s.engagement_score,
                "daily_gain": s.daily_gain or 0,
                "snapshot_date": s.snapshot_date,
                "last_scraped_at": (t.last_synced_at or s.updated_at).isoformat() if (t.last_synced_at or s.updated_at) else None,
            }
        )
    return {"selected_target": target, "leaderboard": leaderboard}


@app.get("/api/mongo/status")
def mongo_status():
    return get_mongo_status()


@app.post("/api/mongo/sync")
def mongo_sync_now(db: Session = Depends(get_db)):
    return mirror_all_to_mongo(db)


@app.post("/api/mongo/recalculate")
def mongo_recalculate():
    return recalculate_from_mongo()


@app.post("/api/scrape-all")
async def scrape_all_and_analyze(
    force: bool = Query(default=False, description="Bypass social cooldown and re-scrape recently synced targets"),
    db: Session = Depends(get_db),
):
    gh_results = await sync_all_repos(db)
    social_results = await sync_all_social_targets(db, force=force)
    contract_results = await sync_all_contracts(db)
    mongo_res = mirror_all_to_mongo(db)

    gh_lb = get_leaderboard(BUILDATHON_DAYS, db)
    overall = get_overall_social_ranking(db)

    return {
        "github_synced": len(gh_results),
        "github_new_commits": sum(r.get("new_commits", 0) for r in gh_results),
        "social_synced": len(social_results),
        "social_results": social_results,
        "contracts_synced": len(contract_results),
        "contracts_new_txs": sum(r.get("new_txs", 0) for r in contract_results),
        "mongo": mongo_res,
        "github_leaderboard": gh_lb.get("leaderboard", []),
        "overall_social_ranking": overall.get("ranking", []),
    }


@app.post("/api/contracts", status_code=201)
async def add_contract(payload: ContractCreate, db: Session = Depends(get_db)):
    try:
        addr = normalize_contract_address(payload.address)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    existing = db.query(SmartContractTarget).filter(SmartContractTarget.contract_address == addr).first()
    if existing:
        raise HTTPException(status_code=400, detail=f"Contract {addr} is already tracked")

    target = SmartContractTarget(
        participant_name=payload.participant_name or addr,
        contract_address=addr,
    )
    db.add(target)
    db.commit()
    db.refresh(target)
    sync_res = await sync_contract(db, target)
    return {"contract": addr, "sync": sync_res}


@app.get("/api/contracts")
def list_contracts(db: Session = Depends(get_db)):
    rows = db.query(SmartContractTarget).order_by(SmartContractTarget.created_at.desc()).all()
    return [
        {
            "id": c.id,
            "participant_name": c.participant_name,
            "contract_address": c.contract_address,
            "contract_name": c.contract_name,
            "is_verified": c.is_verified,
            "last_synced_at": c.last_synced_at,
        }
        for c in rows
    ]


@app.post("/api/contracts/sync")
async def trigger_contracts_sync(
    address: str | None = Query(default=None, description="Optional 0x... address to sync one contract"),
    db: Session = Depends(get_db),
):
    if address:
        addr = normalize_contract_address(address)
        row = db.query(SmartContractTarget).filter(SmartContractTarget.contract_address == addr).first()
        if not row:
            raise HTTPException(status_code=404, detail=f"Contract {addr} not found")
        res = await sync_contract(db, row)
        return {"synced_contracts": 1, "results": [res]}
    results = await sync_all_contracts(db)
    return {"synced_contracts": len(results), "results": results}


@app.get("/api/contracts/leaderboard")
def get_contracts_leaderboard(
    days: int = Query(default=0, ge=0, le=3650),
    db: Session = Depends(get_db),
):
    q = db.query(
        ContractDailySnapshot.contract_id,
        func.sum(ContractDailySnapshot.tx_count).label("tx_count"),
        func.sum(ContractDailySnapshot.failed_tx_count).label("failed_tx_count"),
        func.max(ContractDailySnapshot.unique_callers).label("unique_callers"),
        func.sum(ContractDailySnapshot.gas_spent).label("gas_spent"),
        func.sum(ContractDailySnapshot.caller_gas_generated).label("caller_gas_generated"),
        func.sum(ContractDailySnapshot.daily_score).label("score"),
        func.max(ContractDailySnapshot.updated_at).label("last_scraped_at"),
    )
    if days > 0:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
        q = q.filter(ContractDailySnapshot.snapshot_date >= cutoff)
    rows = (
        q.group_by(ContractDailySnapshot.contract_id)
        .order_by(
            func.sum(ContractDailySnapshot.daily_score).desc(),
            func.sum(ContractDailySnapshot.gas_spent).desc(),
        )
        .all()
    )
    targets = {t.id: t for t in db.query(SmartContractTarget).all()}
    lb = []
    for idx, r in enumerate(rows, start=1):
        t = targets.get(r.contract_id)
        if not t:
            continue
        lb.append(
            {
                "rank": idx,
                "participant_name": t.participant_name or t.contract_address,
                "contract_address": t.contract_address,
                "contract_name": t.contract_name or "Contract",
                "is_verified": bool(t.is_verified),
                "score": int(r.score or 0),
                "gas_spent": int(r.gas_spent or 0),
                "caller_gas_generated": int(r.caller_gas_generated or 0),
                "total_tx_count": int(r.tx_count or 0) + int(r.failed_tx_count or 0),
                "tx_count": int(r.tx_count or 0),
                "failed_tx_count": int(r.failed_tx_count or 0),
                "unique_callers": int(r.unique_callers or 0),
                "explorer_url": f"https://testnet.mstscan.com/address/{t.contract_address}",
                "last_scraped_at": (t.last_synced_at or r.last_scraped_at).isoformat()
                if (t.last_synced_at or r.last_scraped_at)
                else None,
            }
        )
    return {"window_days": days, "leaderboard": lb}


@app.get("/api/contracts/{address}/transactions")
def get_contract_transactions(
    address: str,
    limit: int = Query(default=30, ge=1, le=100),
    db: Session = Depends(get_db),
):
    addr = normalize_contract_address(address)
    target = db.query(SmartContractTarget).filter(SmartContractTarget.contract_address == addr).first()
    if not target:
        raise HTTPException(status_code=404, detail="Contract not found")
    txs = (
        db.query(ContractTxRecord)
        .filter(ContractTxRecord.contract_id == target.id)
        .order_by(ContractTxRecord.timestamp.desc())
        .limit(limit)
        .all()
    )
    total_txs = db.query(ContractTxRecord).filter(ContractTxRecord.contract_id == target.id).count()
    return {
        "contract_address": addr,
        "total_transactions": total_txs,
        "transactions": [
            {
                "tx_hash": tx.tx_hash,
                "from_address": tx.from_address,
                "tx_date": tx.tx_date,
                "status": tx.status,
                "gas_used": tx.gas_used,
                "explorer_url": f"https://testnet.mstscan.com/tx/{tx.tx_hash}",
            }
            for tx in txs
        ],
    }


@app.get("/api/social/overall-ranking")
def get_overall_social_ranking(db: Session = Depends(get_db)):
    subq = (
        db.query(
            SocialDailySnapshot.target_id,
            func.max(SocialDailySnapshot.snapshot_date).label("latest_date"),
        )
        .group_by(SocialDailySnapshot.target_id)
        .subquery()
    )
    rows = (
        db.query(SocialDailySnapshot, SocialTarget)
        .join(
            subq,
            (SocialDailySnapshot.target_id == subq.c.target_id)
            & (SocialDailySnapshot.snapshot_date == subq.c.latest_date),
        )
        .join(SocialTarget, SocialTarget.id == SocialDailySnapshot.target_id)
        .all()
    )
    entries = []
    last_scraped_map = {}
    known_groups: dict[str, str] = {}
    # Seed explicit non-URL names first so URLs merge into human names
    for s, t in rows:
        raw_p = (t.participant_name or t.handle_or_url).strip()
        if not raw_p.startswith("http"):
            match_participant_key(raw_p, known_groups)

    for s, t in rows:
        raw_p = (t.participant_name or t.handle_or_url).strip()
        _, pname = match_participant_key(raw_p, known_groups)
        entries.append(
            {
                "participant": pname,
                "platform": s.platform,
                "window_score": s.engagement_score,
            }
        )
        ts = t.last_synced_at or s.updated_at
        if ts and (pname not in last_scraped_map or ts > last_scraped_map[pname]):
            last_scraped_map[pname] = ts
    # Deduplicate same participant on same platform by summing window_score
    merged: dict[tuple[str, str], float] = {}
    for e in entries:
        k = (e["participant"], e["platform"])
        merged[k] = merged.get(k, 0.0) + float(e["window_score"])
    deduped_entries = [
        {"participant": p, "platform": plat, "window_score": sc}
        for (p, plat), sc in merged.items()
    ]
    ranking = compute_unified_ranking(deduped_entries)
    for r in ranking:
        ts = last_scraped_map.get(r["participant"])
        r["last_scraped_at"] = ts.isoformat() if ts else None
    return {"ranking": ranking}


@app.get("/api/overall-leaderboard")
def get_grand_overall_leaderboard(db: Session = Depends(get_db)):
    display_names: dict[str, str] = {}
    last_scraped: dict[str, datetime] = {}
    known_groups: dict[str, str] = {}

    def _track_ts(key: str, ts: datetime | None):
        if ts and (key not in last_scraped or ts > last_scraped[key]):
            last_scraped[key] = ts

    c_lb = get_contracts_leaderboard(0, db).get("leaderboard", [])
    s_lb = get_overall_social_ranking(db).get("ranking", [])
    g_lb = get_leaderboard(0, db).get("leaderboard", [])

    # Seed explicit names first (Smart Contracts & GitHub names) before URLs
    for r in c_lb:
        raw_name = (r.get("participant_name") or r["contract_address"]).strip()
        if not raw_name.startswith("0x") and not raw_name.startswith("http"):
            match_participant_key(raw_name, known_groups)
    for r in g_lb:
        raw_name = (r.get("name") or r["github_username"]).strip()
        match_participant_key(raw_name, known_groups)

    # 1. Smart Contracts raw scores
    contracts_raw: dict[str, float] = {}
    for r in c_lb:
        raw_name = (r.get("participant_name") or r["contract_address"]).strip()
        key, disp = match_participant_key(raw_name, known_groups)
        display_names[key] = disp
        contracts_raw[key] = contracts_raw.get(key, 0.0) + float(r.get("score") or 0)
        if r.get("last_scraped_at"):
            _track_ts(key, datetime.fromisoformat(r["last_scraped_at"]))

    # 2. Social Media unified score (0..100 from 0.4*IG + 0.3*X + 0.3*LI)
    social_raw: dict[str, float] = {}
    for r in s_lb:
        raw_name = (r.get("participant") or "").strip()
        key, disp = match_participant_key(raw_name, known_groups)
        display_names[key] = disp
        social_raw[key] = social_raw.get(key, 0.0) + round(float(r.get("final_score") or 0.0) * 100.0, 2)
        if r.get("last_scraped_at"):
            _track_ts(key, datetime.fromisoformat(r["last_scraped_at"]))

    # 3. GitHub raw scores
    github_raw: dict[str, float] = {}
    for r in g_lb:
        raw_name = (r.get("name") or r["github_username"]).strip()
        key, disp = match_participant_key(raw_name, known_groups)
        display_names[key] = disp
        github_raw[key] = github_raw.get(key, 0.0) + float(r.get("score") or 0)
        if r.get("last_scraped_at"):
            _track_ts(key, datetime.fromisoformat(r["last_scraped_at"]))

    rows = compute_grand_leaderboard(contracts_raw, social_raw, github_raw, display_names)
    for r in rows:
        ts = last_scraped.get(r["participant_key"])
        r["last_scraped_at"] = ts.isoformat() if ts else None
    return {
        "weights": {"smart_contract": "70%", "social_media": "25%", "github": "5%"},
        "leaderboard": rows,
    }


@app.get("/api/social/posts")
def get_social_posts(
    platform: str | None = Query(default=None, description="Filter by platform (instagram|x|linkedin)"),
    target: str | None = Query(default=None, description="Filter by handle or URL"),
    limit: int = Query(default=25, ge=1, le=100),
    db: Session = Depends(get_db),
):
    q = db.query(SocialPostRecord, SocialTarget).join(
        SocialTarget, SocialTarget.id == SocialPostRecord.target_id
    )
    if platform:
        q = q.filter(SocialTarget.platform == platform.strip().lower())
    if target:
        q = q.filter(SocialTarget.handle_or_url == target)
    rows = q.order_by(SocialPostRecord.updated_at.desc()).limit(limit).all()
    posts = []
    for p, t in rows:
        score = score_post_record(t.platform, p)
        code = p.short_code or p.post_url.rstrip("/").split("/")[-1]
        clean_cap = " ".join((p.caption or "").split())
        post_name = (clean_cap[:28] + "...") if len(clean_cap) > 28 else (clean_cap or code)
        posts.append(
            {
                "id": p.id,
                "platform": t.platform,
                "target": t.handle_or_url,
                "short_code": code,
                "post_name": post_name,
                "caption": clean_cap[:160],
                "post_url": p.post_url,
                "likes": p.likes_count or 0,
                "comments": p.comments_count or 0,
                "reposts": p.reposts_count or 0,
                "views": p.views_count or 0,
                "engagement_score": score,
                "posted_date": p.posted_date,
            }
        )
    posts.sort(key=lambda x: x["engagement_score"], reverse=True)
    return {"selected_target": target, "posts": posts}


@app.get("/api/compare")
def compare_users(
    platform: str = Query(..., description="github | instagram | x"),
    user1: str = Query(..., description="First username or handle/URL"),
    user2: str = Query(..., description="Second username or handle/URL"),
    db: Session = Depends(get_db),
):
    plat = platform.strip().lower()
    if plat == "github":
        cutoff = (datetime.now(timezone.utc) - timedelta(days=BUILDATHON_DAYS)).strftime("%Y-%m-%d")

        def _gh_stats(uname: str) -> list[int]:
            u = uname.lower().lstrip("@")
            snaps = (
                db.query(DailySnapshot)
                .filter(DailySnapshot.github_username == u, DailySnapshot.snapshot_date >= cutoff)
                .all()
            )
            return [
                sum(s.daily_score for s in snaps),
                sum(s.commits_count for s in snaps),
                sum(s.prs_merged for s in snaps),
                len(snaps),
                sum(s.total_changes for s in snaps),
            ]

        return {
            "platform": "github",
            "labels": ["Score", "Commits", "PRs Merged", "Active Days", "Total Changes"],
            "user1": user1,
            "user2": user2,
            "user1_values": _gh_stats(user1),
            "user2_values": _gh_stats(user2),
        }

    if plat in ("instagram", "x", "linkedin"):
        def _soc_stats(target_str: str) -> list[int]:
            t = (
                db.query(SocialTarget)
                .filter(SocialTarget.platform == plat, SocialTarget.handle_or_url == target_str)
                .first()
            )
            if not t:
                return [0, 0, 0, 0, 0]
            snap = (
                db.query(SocialDailySnapshot)
                .filter(SocialDailySnapshot.target_id == t.id)
                .order_by(SocialDailySnapshot.snapshot_date.desc())
                .first()
            )
            if not snap:
                return [0, 0, 0, 0, 0]
            return [
                snap.engagement_score,
                snap.posts_count,
                snap.total_likes,
                snap.total_comments,
                snap.total_views,
            ]

        return {
            "platform": plat,
            "labels": ["Engagement Score", "Posts", "Likes", "Comments", "Views"],
            "user1": user1,
            "user2": user2,
            "user1_values": _soc_stats(user1),
            "user2_values": _soc_stats(user2),
        }

    raise HTTPException(status_code=400, detail="platform must be 'github', 'instagram', 'x', or 'linkedin'")


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>MST Buildathon — Analytics &amp; Leaderboard</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
  <style>
    * { box-sizing: border-box; font-family: system-ui, -apple-system, sans-serif; }
    body { margin: 0; background: #f5f4ef; color: #1c1917; padding: 24px; }
    .container { max-width: 1100px; margin: 0 auto; }
    h1 { margin: 0 0 6px; font-size: 26px; color: #1c1917; letter-spacing: -0.01em; }
    .sub { color: #57534e; margin-bottom: 20px; font-size: 14px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 16px; margin-bottom: 24px; }
    .card { background: #ffffff; border: 1px solid #e2dfd7; border-radius: 10px; padding: 16px; box-shadow: 0 1px 3px rgba(28, 25, 23, 0.05); }
    .card h3 { margin: 0 0 12px; font-size: 15px; color: #292524; }
    input, button { padding: 9px 12px; border-radius: 6px; border: 1px solid #d6d3cb; font-size: 14px; }
    input { background: #faf9f5; color: #1c1917; width: 100%; margin-bottom: 8px; }
    button { background: #1f4e5f; color: #ffffff; border: none; cursor: pointer; font-weight: 600; }
    button:hover { background: #163a47; }
    button.secondary { background: #2c6e49; }
    button.secondary:hover { background: #215337; }
    table { width: 100%; border-collapse: collapse; font-size: 14px; }
    th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid #e7e5df; }
    th { color: #57534e; font-weight: 600; font-size: 12px; text-transform: uppercase; }
    a { color: #1f4e5f; text-decoration: none; }
    a:hover { text-decoration: underline; }
    .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 12px; background: #eceae2; color: #1c1917; }
    .plus { color: #15803d; } .minus { color: #b91c1c; }
    .status { font-size: 13px; color: #57534e; margin-top: 8px; }
    .meter-wrap { background: #eceae2; border: 1px solid #d6d3cb; border-radius: 999px; height: 12px; overflow: hidden; margin-top: 6px; }
    .meter-fill { height: 100%; transition: width 0.3s ease; }
    .tabs { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 20px; border-bottom: 1px solid #e2dfd7; padding-bottom: 12px; }
    .tab-btn { background: #ffffff; color: #44403c; border: 1px solid #d6d3cb; padding: 9px 18px; border-radius: 8px; font-weight: 600; cursor: pointer; }
    .tab-btn.active { background: #1f4e5f; color: #ffffff; border-color: #1f4e5f; }
    .hidden { display: none; }
    .toast { position: fixed; bottom: 24px; right: 24px; background: #2c6e49; color: #ffffff; padding: 14px 20px; border-radius: 10px; font-weight: 600; font-size: 14px; box-shadow: 0 10px 25px rgba(28,25,23,0.18); z-index: 9999; display: none; max-width: 420px; }
    .toast.error { background: #b91c1c; }
  </style>
</head>
<body>
  <div id="toast" class="toast"></div>
  <div class="container">
    <h1>MST Buildathon — Analytics &amp; Leaderboard</h1>
    <div class="sub" id="healthBar">Loading status...</div>

    <div class="card" style="margin-bottom:20px;">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:10px;">
        <h3 style="margin:0;">Live API Quota Meter (% Remaining — Free Check)</h3>
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <button id="scrapeAllBtn" onclick="scrapeAllAndAnalyze()" style="padding:6px 14px; font-size:12px; background:#2f3e46;">⚡ Scrape All &amp; Refresh Analysis</button>
          <button id="apifyLockBtn" onclick="toggleApifyBlock()" style="padding:6px 12px; font-size:12px; background:#b91c1c;">🔒 Block Apify</button>
          <button id="browserlessLockBtn" onclick="toggleBrowserlessBlock()" style="padding:6px 12px; font-size:12px; background:#b91c1c;">🔒 Block Browserless</button>
          <button onclick="loadQuota()" style="padding:6px 12px; font-size:12px;">Refresh Quota</button>
        </div>
      </div>
      <div class="status" id="scrapeAllStatus" style="margin-top:0; margin-bottom:8px;"></div>
      <div class="grid" style="margin-bottom:0;">
        <div>
          <div style="display:flex; justify-content:space-between; font-size:13px;">
            <span>Apify Credits Remaining</span>
            <strong id="apifyQuotaText">--%</strong>
          </div>
          <div class="meter-wrap"><div id="apifyMeter" class="meter-fill" style="width:0%; background:#2c6e49;"></div></div>
          <div class="status" id="apifyTokensDetail"></div>
        </div>
        <div>
          <div style="display:flex; justify-content:space-between; font-size:13px;">
            <span>GitHub API Remaining</span>
            <strong id="ghQuotaText">--%</strong>
          </div>
          <div class="meter-wrap"><div id="ghMeter" class="meter-fill" style="width:0%; background:#1f4e5f;"></div></div>
          <div class="status" id="ghQuotaDetail"></div>
        </div>
      </div>
    </div>

    <!-- GRAND BUILDATHON LEADERBOARD (70% CONTRACT + 25% SOCIAL + 5% GITHUB) — AT TOP -->
    <div class="card" style="margin-bottom:20px;">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0;">🏆 Grand Buildathon Leaderboard (70% Smart Contract · 25% Social Media · 5% GitHub)</h3>
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <select id="scrapeUserSelect" style="background:#faf9f5; color:#1c1917; border:1px solid #d6d3cb; border-radius:6px; padding:6px 10px; font-size:13px;">
            <option value="">Select candidate...</option>
          </select>
          <button onclick="scrapeSelectedCandidate()" style="padding:6px 12px; font-size:12px;">⚡ Scrape User All Media</button>
        </div>
      </div>
      <table>
        <thead>
          <tr><th>Rank</th><th>Participant</th><th>Final Score (0–100)</th><th>Smart Contract (70%)</th><th>Social Media (25%)</th><th>GitHub (5%)</th><th>Last Scraped</th><th>Action</th></tr>
        </thead>
        <tbody id="grandBody"><tr><td colspan="8">No participant data yet.</td></tr></tbody>
      </table>
    </div>

    <!-- 3D INTERACTIVE SLIDING ALL-USERS FINAL SCORE COMPARISON -->
    <div class="card" style="margin-bottom:20px;">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:12px;">
        <h3 style="margin:0;">3D Interactive All-Users Final Score Comparison (Sliding &amp; Animated)</h3>
        <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
          <button onclick="slide3d(-1)" style="padding:6px 12px; font-size:12px;">◀ Prev</button>
          <input id="slideRange" type="range" min="0" max="0" value="0" oninput="onSlideRange(this.value)" style="width:140px; margin:0; accent-color:#1f4e5f;" />
          <button onclick="slide3d(1)" style="padding:6px 12px; font-size:12px;">Next ▶</button>
          <button id="autoSlideBtn" class="secondary" onclick="toggleAutoSlide()" style="padding:6px 12px; font-size:12px;">▶ Auto-Slide</button>
        </div>
      </div>
      <div id="grand3dChart" style="width:100%; height:440px;"></div>
    </div>

    <!-- UNIFIED ADD / EDIT CANDIDATE FORM -->
    <div class="card" id="candFormCard" style="margin-bottom:24px;">
      <h3 id="candFormTitle" style="margin-bottom:10px;">➕ Add Candidate (All Details in One Place)</h3>
      <div class="grid" style="margin-bottom:8px; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));">
        <input id="candName" placeholder="Candidate Name *" />
        <input id="candGithub" placeholder="GitHub ID / Username" />
        <input id="candIg" placeholder="Instagram URL or @handle" />
        <input id="candX" placeholder="X (Twitter) URL or @handle" />
        <input id="candLi" placeholder="LinkedIn Profile URL" />
        <input id="candContract" placeholder="Smart Contract (0x...)" />
      </div>
      <div style="display:flex; gap:10px; align-items:center; flex-wrap:wrap;">
        <button id="candSubmitBtn" onclick="addCandidate()">➕ Add Candidate (0 Credits)</button>
        <button id="candCancelBtn" class="hidden" onclick="cancelEditCandidate()" style="background:#57534e;">Cancel</button>
        <span class="status" id="candStatus" style="margin:0;"></span>
      </div>
    </div>

    <div class="tabs">
      <button class="tab-btn active" id="tab-github" onclick="switchTab('github')">GitHub</button>
      <button class="tab-btn" id="tab-instagram" onclick="switchTab('instagram')">Instagram</button>
      <button class="tab-btn" id="tab-x" onclick="switchTab('x')">X (Twitter)</button>
      <button class="tab-btn" id="tab-linkedin" onclick="switchTab('linkedin')">LinkedIn</button>
      <button class="tab-btn" id="tab-contracts" onclick="switchTab('contracts')">Smart Contracts (MST)</button>
    </div>

    <!-- GITHUB SECTION -->
    <div id="githubSection">
      <div class="grid">
        <div class="card">
          <h3>Admin: GitHub Account (or Repo)</h3>
          <input id="repoInput" placeholder="Admin GitHub username (or leave blank for PAT account)" />
          <button onclick="addRepo()">Load &amp; Sync Admin Account</button>
          <div class="status" id="repoStatus"></div>
        </div>

        <div class="card">
          <h3>GitHub Sync &amp; Daily Filter</h3>
          <input id="dailyDate" type="date" />
          <div style="display:flex; gap:8px;">
            <button class="secondary" onclick="syncNow()">Sync All Repos Now</button>
            <button onclick="loadGithubSection()">Refresh View</button>
          </div>
          <div class="status" id="syncStatus"></div>
        </div>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <h3>GitHub Overall Leaderboard</h3>
        <table>
          <thead>
            <tr>
              <th>Rank</th><th>Contributor</th><th>Score</th>
              <th>Changes (+/-)</th><th>Commits</th><th>PRs Merged</th><th>Active Days</th><th>Last Scraped</th>
            </tr>
          </thead>
          <tbody id="lbBody"><tr><td colspan="8">No data yet.</td></tr></tbody>
        </table>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <h3 id="dailyTitle">GitHub Daily Breakdown</h3>
        <table>
          <thead>
            <tr><th>Rank</th><th>Contributor</th><th>Daily Score</th><th>Changes (+/-)</th><th>Commits</th><th>PRs Merged</th></tr>
          </thead>
          <tbody id="dailyBody"><tr><td colspan="6">No commits/PRs recorded for this date.</td></tr></tbody>
        </table>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:12px;">
          <h3 style="margin:0;">Individual Git Progress (By User)</h3>
          <select id="ghUserFilter" onchange="loadGithubUserReport()" style="background:#faf9f5; color:#1c1917; border:1px solid #d6d3cb; border-radius:6px; padding:6px 10px; font-size:13px;">
            <option value="">Select a contributor...</option>
          </select>
        </div>
        <div class="status" id="ghUserSummary" style="margin-top:0; margin-bottom:12px;">Click any contributor above or in the leaderboard to inspect their 15-day daily Git progress.</div>
        <div style="position:relative; height:280px; margin-bottom:16px;">
          <canvas id="ghProgressChart"></canvas>
        </div>
        <table>
          <thead>
            <tr><th>SHA</th><th>Date</th><th>Commit Message</th><th>Changes (+/-)</th></tr>
          </thead>
          <tbody id="ghCommitsBody"><tr><td colspan="4">No contributor selected.</td></tr></tbody>
        </table>
      </div>
    </div>

    <!-- SOCIAL MEDIA SECTION (PER-PLATFORM ISOLATED) -->
    <div id="socialSection" class="hidden">
      <div class="card" style="margin-bottom:20px;">
        <h3 id="socialFilterTitle">Filter User</h3>
        <select id="igProfileFilter" onchange="loadSocialSection()" style="background:#faf9f5; color:#1c1917; border:1px solid #d6d3cb; border-radius:6px; padding:9px 12px; width:100%; margin-bottom:8px; font-size:14px;">
          <option value="">All Users on This Platform</option>
        </select>
        <div class="status" id="selectedSyncStatus">Select a user or click any row below to inspect their posts.</div>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <h3 id="socialLbTitle">Leaderboard</h3>
        <table>
          <thead>
            <tr><th>Rank</th><th>User / URL</th><th>Score</th><th>Daily Gain</th><th>Posts</th><th>Likes</th><th>Comments</th><th>Views</th><th>Last Scraped</th></tr>
          </thead>
          <tbody id="socialBody"><tr><td colspan="9">No users tracked on this platform yet.</td></tr></tbody>
        </table>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <h3 id="postChartTitle">Post Analytics Graph — Views, Likes, Comments &amp; Total Engagement Score</h3>
        <div style="position:relative; height:340px;">
          <canvas id="postChart"></canvas>
        </div>
      </div>
    </div>

    <!-- SMART CONTRACTS SECTION (MST TESTNET) -->
    <div id="contractsSection" class="hidden">
      <div class="card" style="margin-bottom:20px; display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px;">
        <div>
          <h3 style="margin:0;">Smart Contracts (MST Testnet)</h3>
          <div class="status" id="contractStatus" style="margin-top:4px;">Add contracts via the Add Candidate form above.</div>
        </div>
        <button class="secondary" onclick="syncContracts()">Sync All Contracts</button>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <h3>Smart Contracts Leaderboard (Gas Spent &amp; Caller Gas)</h3>
        <table>
          <thead>
            <tr><th>Rank</th><th>Participant / Contract</th><th>Score</th><th>Gas Spent</th><th>Caller Gas</th><th>Total Txs</th><th>OK Txs</th><th>Failed Txs</th><th>Callers</th><th>Verified</th><th>Last Scraped</th></tr>
          </thead>
          <tbody id="contractsBody"><tr><td colspan="11">No contracts tracked yet.</td></tr></tbody>
        </table>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <h3 id="contractTxTitle">Recent Contract Transactions (Click a Contract Above)</h3>
        <table>
          <thead>
            <tr><th>Tx Hash</th><th>From</th><th>Date</th><th>Status</th><th>Gas Used</th></tr>
          </thead>
          <tbody id="contractTxBody"><tr><td colspan="5">Select a contract above to view its OK and Failed transactions.</td></tr></tbody>
        </table>
      </div>

      <div class="card" style="margin-bottom:24px;">
        <h3>Contract Gas Analytics — Gas Spent vs Caller Gas &amp; Score</h3>
        <div style="position:relative; height:320px;">
          <canvas id="contractChart"></canvas>
        </div>
      </div>
    </div>

    <!-- OVERALL CROSS-PLATFORM RANKING -->
    <div class="card">
      <h3>Overall Cross-Platform Social Ranking (0.4·IG + 0.3·X + 0.3·LinkedIn)</h3>
      <table>
        <thead>
          <tr><th>Rank</th><th>Participant</th><th>Final Score</th><th>Platforms</th><th>Normalized Breakdown</th><th>Last Scraped</th></tr>
        </thead>
        <tbody id="overallBody"><tr><td colspan="6">No social ranking data yet.</td></tr></tbody>
      </table>
    </div>
  </div>

  <script>
    const today = new Date().toISOString().slice(0, 10);
    document.getElementById('dailyDate').value = today;
    let activePlatform = 'github';

    const PLATFORM_LABELS = {
      github: 'GitHub',
      instagram: 'Instagram',
      x: 'X (Twitter)',
      linkedin: 'LinkedIn',
      contracts: 'Smart Contracts (MST)'
    };

    async function switchTab(plat) {
      activePlatform = plat;
      for (const p of ['github', 'instagram', 'x', 'linkedin', 'contracts']) {
        document.getElementById('tab-' + p).classList.toggle('active', p === plat);
      }
      const isGh = plat === 'github';
      const isContracts = plat === 'contracts';
      document.getElementById('githubSection').classList.toggle('hidden', !isGh);
      document.getElementById('contractsSection').classList.toggle('hidden', !isContracts);
      document.getElementById('socialSection').classList.toggle('hidden', isGh || isContracts);

      const label = PLATFORM_LABELS[plat];

      if (isGh) {
        await loadGithubSection();
      } else if (isContracts) {
        await loadContractsSection();
      } else {
        document.getElementById('socialFilterTitle').innerText = `Select ${label} User`;
        document.getElementById('socialLbTitle').innerText = `${label} Engagement Leaderboard`;
        document.getElementById('postChartTitle').innerText = `${label} Post Analytics — Views, Likes, Comments & Score`;
        document.getElementById('igProfileFilter').value = '';
        await refreshProfileFilter();
        await loadSocialSection();
      }
    }

    let editingCandidateOriginal = null;

    function cancelEditCandidate() {
      editingCandidateOriginal = null;
      for (const id of ['candName', 'candGithub', 'candIg', 'candX', 'candLi', 'candContract']) {
        document.getElementById(id).value = '';
      }
      document.getElementById('candFormTitle').innerText = '➕ Add Candidate (All Details in One Place)';
      document.getElementById('candSubmitBtn').innerText = '➕ Add Candidate (0 Credits)';
      document.getElementById('candCancelBtn').classList.add('hidden');
      document.getElementById('candStatus').innerText = '';
    }

    async function editCandidate(participantName) {
      const resp = await fetch(`/api/candidates/details?participant=${encodeURIComponent(participantName)}`);
      const data = await resp.json();
      if (!resp.ok) {
        showToast(data.detail || 'Could not load candidate details', true);
        return;
      }
      editingCandidateOriginal = participantName;
      document.getElementById('candName').value = data.name || '';
      document.getElementById('candGithub').value = data.github_username || '';
      document.getElementById('candIg').value = data.instagram || '';
      document.getElementById('candX').value = data.x || '';
      document.getElementById('candLi').value = data.linkedin || '';
      document.getElementById('candContract').value = data.contract_address || '';
      document.getElementById('candFormTitle').innerText = `✏️ Edit Candidate: ${participantName}`;
      document.getElementById('candSubmitBtn').innerText = '💾 Save Changes';
      document.getElementById('candCancelBtn').classList.remove('hidden');
      document.getElementById('candStatus').innerText = `Editing ${participantName}...`;
      document.getElementById('candFormCard').scrollIntoView({ behavior: 'smooth', block: 'center' });
    }

    async function deleteCandidate(participantName) {
      if (!confirm(`Delete "${participantName}" and all their tracked social/contract data?`)) return;
      const resp = await fetch(`/api/candidates?participant=${encodeURIComponent(participantName)}`, { method: 'DELETE' });
      const data = await resp.json();
      if (!resp.ok) {
        showToast(data.detail || 'Error deleting candidate', true);
        return;
      }
      showToast(`Deleted ${data.deleted}`);
      if (editingCandidateOriginal === participantName) cancelEditCandidate();
      await loadHealth();
      await loadOverallRanking();
      await switchTab(activePlatform);
    }

    async function addCandidate() {
      const statusEl = document.getElementById('candStatus');
      const payload = {
        name: document.getElementById('candName').value.trim(),
        github_username: document.getElementById('candGithub').value.trim() || null,
        instagram: document.getElementById('candIg').value.trim() || null,
        x: document.getElementById('candX').value.trim() || null,
        linkedin: document.getElementById('candLi').value.trim() || null,
        contract_address: document.getElementById('candContract').value.trim() || null
      };
      if (!payload.name) {
        showToast('Candidate name is required', true);
        return;
      }
      const isEdit = !!editingCandidateOriginal;
      statusEl.innerText = isEdit ? 'Updating candidate...' : 'Saving candidate...';
      const url = isEdit
        ? `/api/candidates?participant=${encodeURIComponent(editingCandidateOriginal)}`
        : '/api/candidates';
      const resp = await fetch(url, {
        method: isEdit ? 'PUT' : 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(payload)
      });
      const data = await resp.json();
      if (!resp.ok) {
        const msg = data.detail || 'Error saving candidate';
        statusEl.innerText = msg;
        showToast(msg, true);
        return;
      }
      const msg = isEdit
        ? `Updated ${data.name}`
        : `Saved ${data.name} (${data.added.length} added, ${data.existing.length} linked)`;
      cancelEditCandidate();
      statusEl.innerText = msg;
      showToast(msg);
      await loadHealth();
      await loadOverallRanking();
      await switchTab(activePlatform);
    }

    async function loadHealth() {
      const h = await (await fetch('/api/health')).json();
      document.getElementById('healthBar').innerText =
        `Repos: ${h.tracked_repos} · GitHub Users: ${h.participants} · Social Targets: ${h.social_targets} · PAT: ${h.pat_configured ? 'Yes' : 'No'} · Apify: ${h.apify_configured ? 'Yes' : 'No'}`;
    }

    function escHtml(s) {
      return String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }

    function safeUrl(u) {
      const s = String(u ?? '').trim();
      return (s.startsWith('https://') || s.startsWith('http://')) ? escHtml(s) : '#';
    }

    function fmtDate(iso) {
      if (!iso) return '—';
      const d = new Date(iso);
      return isNaN(d.getTime()) ? escHtml(iso) : escHtml(d.toLocaleString());
    }

    let toastTimer = null;
    function showToast(msg, isError = false) {
      const el = document.getElementById('toast');
      el.innerText = msg;
      el.classList.toggle('error', !!isError);
      el.style.display = 'block';
      if (toastTimer) clearTimeout(toastTimer);
      toastTimer = setTimeout(() => { el.style.display = 'none'; }, 5000);
    }

    async function loadGithubSection() {
      await loadHealth();
      const lb = await (await fetch('/api/leaderboard')).json();
      const lbBody = document.getElementById('lbBody');
      lbBody.innerHTML = lb.leaderboard.length ? lb.leaderboard.map(r => `
        <tr style="cursor:pointer;" data-user="${escHtml(r.github_username)}" onclick="selectGithubUser(this.dataset.user)">
          <td><span class="badge">#${Number(r.rank)}</span></td>
          <td><strong>${escHtml(r.name || r.github_username)}</strong> (<a href="${safeUrl(r.github_url)}" target="_blank" rel="noopener noreferrer" onclick="event.stopPropagation()">@${escHtml(r.github_username)}</a>)</td>
          <td><strong>${Number(r.score)}</strong></td>
          <td>${Number(r.total_changes)} (<span class="plus">+${Number(r.additions)}</span> / <span class="minus">-${Number(r.deletions)}</span>)</td>
          <td>${Number(r.commits)}</td>
          <td>${Number(r.prs_merged)}</td>
          <td>${Number(r.active_days)} / ${Number(lb.window_days)}</td>
          <td>${fmtDate(r.last_scraped_at)}</td>
        </tr>`).join('') : '<tr><td colspan="8">No activity yet.</td></tr>';

      const ghSel = document.getElementById('ghUserFilter');
      const prevGh = ghSel.value;
      ghSel.innerHTML = (lb.leaderboard.length
        ? lb.leaderboard.map(r => `<option value="${escHtml(r.github_username)}">${escHtml(r.name || r.github_username)} (@${escHtml(r.github_username)})</option>`).join('')
        : '<option value="">No contributors yet</option>');
      if ([...ghSel.options].some(o => o.value === prevGh)) ghSel.value = prevGh;

      const d = document.getElementById('dailyDate').value || today;
      document.getElementById('dailyTitle').innerText = `GitHub Daily Breakdown (${d} UTC)`;
      const daily = await (await fetch(`/api/analytics/daily?date=${encodeURIComponent(d)}`)).json();
      const dBody = document.getElementById('dailyBody');
      dBody.innerHTML = daily.contributors.length ? daily.contributors.map(c => `
        <tr style="cursor:pointer;" data-user="${escHtml(c.github_username)}" onclick="selectGithubUser(this.dataset.user)">
          <td>#${Number(c.rank)}</td>
          <td>@${escHtml(c.github_username)}</td>
          <td><strong>${Number(c.score)}</strong></td>
          <td>${Number(c.total_changes)} (<span class="plus">+${Number(c.additions)}</span> / <span class="minus">-${Number(c.deletions)}</span>)</td>
          <td>${Number(c.commits)}</td>
          <td>${Number(c.prs_merged)}</td>
        </tr>`).join('') : '<tr><td colspan="6">No activity for this date.</td></tr>';

      await loadGithubUserReport();
    }

    function selectGithubUser(username) {
      document.getElementById('ghUserFilter').value = username;
      loadGithubUserReport();
    }

    let ghProgressChartInstance = null;
    async function loadGithubUserReport() {
      const uname = document.getElementById('ghUserFilter').value;
      const sumEl = document.getElementById('ghUserSummary');
      const bodyEl = document.getElementById('ghCommitsBody');
      const ctx = document.getElementById('ghProgressChart').getContext('2d');
      if (ghProgressChartInstance) ghProgressChartInstance.destroy();
      if (!uname) {
        sumEl.innerText = 'No contributor selected.';
        bodyEl.innerHTML = '<tr><td colspan="4">No contributor selected.</td></tr>';
        return;
      }
      const rep = await (await fetch(`/api/participants/${encodeURIComponent(uname)}/report`)).json();
      const t = rep.totals || {};
      sumEl.innerText = `@${uname} — Score: ${t.score ?? 0} · Changes: ${t.total_changes ?? 0} · Commits: ${t.commits ?? 0} · PRs Merged: ${t.prs_merged ?? 0} · Active Days: ${t.active_days ?? 0}`;

      const days = rep.daily_breakdown || [];
      ghProgressChartInstance = new Chart(ctx, {
        type: 'bar',
        data: {
          labels: days.map(d => d.date),
          datasets: [
            { label: 'Daily Score', data: days.map(d => d.score), backgroundColor: 'rgba(59, 130, 246, 0.8)' },
            { label: 'Commits', data: days.map(d => d.commits), backgroundColor: 'rgba(74, 222, 128, 0.8)' },
            { label: 'Lines Changed', data: days.map(d => d.total_changes), type: 'line', borderColor: '#f472b6', borderWidth: 2, tension: 0.25 }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          plugins: { legend: { labels: { color: '#44403c' } } },
          scales: {
            x: { ticks: { color: '#44403c' }, grid: { color: '#e7e5df' } },
            y: { beginAtZero: true, ticks: { color: '#57534e' }, grid: { color: '#e7e5df' } }
          }
        }
      });

      const commits = rep.recent_commits || [];
      bodyEl.innerHTML = commits.length ? commits.map(c => `
        <tr>
          <td><code>${escHtml(c.sha)}</code></td>
          <td>${escHtml(c.date)}</td>
          <td>${escHtml((c.message || '').split('\\n')[0])}</td>
          <td><span class="plus">+${Number(c.additions)}</span> / <span class="minus">-${Number(c.deletions)}</span></td>
        </tr>`).join('') : '<tr><td colspan="4">No commits yet.</td></tr>';
    }

    async function refreshProfileFilter() {
      const sel = document.getElementById('igProfileFilter');
      const prev = sel.value;
      const targets = await (await fetch(`/api/social/targets?platform=${encodeURIComponent(activePlatform)}`)).json();
      sel.innerHTML = `<option value="">All ${escHtml(PLATFORM_LABELS[activePlatform])} Users</option>` +
        targets.map(t => `<option value="${escHtml(t.handle_or_url)}">${escHtml(t.handle_or_url)}</option>`).join('');
      if ([...sel.options].some(o => o.value === prev)) sel.value = prev;
    }

    function selectProfile(val) {
      document.getElementById('igProfileFilter').value = val;
      loadSocialSection();
    }

    async function loadSocialSection() {
      await loadHealth();
      const target = document.getElementById('igProfileFilter').value;
      const params = new URLSearchParams({platform: activePlatform});
      if (target) params.set('target', target);
      const qs = '?' + params.toString();

      const soc = await (await fetch('/api/social/leaderboard' + qs)).json();
      const sBody = document.getElementById('socialBody');
      sBody.innerHTML = soc.leaderboard.length ? soc.leaderboard.map(s => `
        <tr style="cursor:pointer;" data-target="${escHtml(s.handle_or_url)}" onclick="selectProfile(this.dataset.target)">
          <td><span class="badge">#${Number(s.rank)}</span></td>
          <td>${escHtml(s.handle_or_url)}</td>
          <td><strong>${Number(s.engagement_score)}</strong></td>
          <td><span class="plus">+${Number(s.daily_gain ?? 0)}</span></td>
          <td>${Number(s.posts_count)}</td>
          <td>${Number(s.total_likes)}</td>
          <td>${Number(s.total_comments)}</td>
          <td>${Number(s.total_views)}</td>
          <td>${fmtDate(s.last_scraped_at || s.snapshot_date)}</td>
        </tr>`).join('') : `<tr><td colspan="9">No ${escHtml(PLATFORM_LABELS[activePlatform])} users tracked yet.</td></tr>`;

      await renderPostChart(qs);
    }

    let postChartInstance = null;
    async function renderPostChart(qs = '') {
      const res = await (await fetch('/api/social/posts' + qs)).json();
      const posts = res.posts || [];
      const ctx = document.getElementById('postChart').getContext('2d');
      if (postChartInstance) postChartInstance.destroy();
      postChartInstance = new Chart(ctx, {
        type: 'bar',
        data: {
          labels: posts.map(p => p.post_name || p.short_code),
          datasets: [
            { label: 'Views', data: posts.map(p => p.views), backgroundColor: 'rgba(56, 189, 248, 0.7)' },
            { label: 'Likes', data: posts.map(p => p.likes), backgroundColor: 'rgba(74, 222, 128, 0.8)' },
            { label: 'Comments', data: posts.map(p => p.comments), backgroundColor: 'rgba(250, 204, 21, 0.85)' },
            {
              label: 'Total Engagement Score',
              data: posts.map(p => p.engagement_score),
              type: 'line',
              borderColor: '#f472b6',
              backgroundColor: 'rgba(244, 114, 182, 0.2)',
              borderWidth: 3,
              tension: 0.25,
              yAxisID: 'y'
            }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          plugins: {
            legend: { labels: { color: '#e2e8f0' } },
            tooltip: {
              callbacks: {
                title: (items) => {
                  const p = posts[items[0].dataIndex];
                  return p ? `${p.target} — ${p.caption || p.short_code}` : '';
                }
              }
            }
          },
          scales: {
            x: { ticks: { color: '#44403c', autoSkip: false, maxRotation: 35, minRotation: 15 }, grid: { color: '#e7e5df' } },
            y: { beginAtZero: true, ticks: { color: '#57534e' }, grid: { color: '#e7e5df' } }
          }
        }
      });
    }

    async function addRepo() {
      const val = document.getElementById('repoInput').value.trim();
      document.getElementById('repoStatus').innerText = 'Discovering & syncing admin repos...';
      const res = await fetch('/api/github/admin-sync', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({username_or_repo: val || null})
      });
      const data = await res.json();
      if (res.ok) {
        const commits = (data.results || []).reduce((acc, r) => acc + (r.new_commits || 0), 0);
        const msg = `Admin @${data.admin}: synced ${data.repos_discovered} repo(s), ${commits} new commit(s).`;
        document.getElementById('repoStatus').innerText = msg;
        showToast(msg);
      } else {
        const msg = data.detail || 'Error';
        document.getElementById('repoStatus').innerText = msg;
        showToast(msg, true);
      }
      await loadGithubSection();
    }

    async function syncNow() {
      document.getElementById('syncStatus').innerText = 'Syncing all repos...';
      const res = await fetch('/api/sync', {method: 'POST'});
      const data = await res.json();
      const msg = `Synced ${data.synced_repos} repo(s).`;
      document.getElementById('syncStatus').innerText = msg;
      showToast(msg);
      await loadGithubSection();
    }

    async function addSocial() {
      const val = document.getElementById('igInput').value.trim();
      if (!val) return;
      document.getElementById('igStatus').innerText = 'Adding & syncing...';
      const res = await fetch('/api/social/targets', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({handle_or_url: val, platform: activePlatform})
      });
      const data = await res.json();
      const msg = res.ok
        ? `Added [${data.platform}] ${data.target} (${data.sync.status}: ${data.sync.posts_synced ?? 0} posts)`
        : (data.detail || 'Error');
      document.getElementById('igStatus').innerText = msg;
      showToast(msg, !res.ok || data.sync?.status === 'error' || data.sync?.status === 'blocked');
      await refreshProfileFilter();
      await loadSocialSection();
    }

    async function syncSelectedSocial() {
      const target = document.getElementById('igProfileFilter').value;
      const statusEl = document.getElementById('selectedSyncStatus');
      if (!target) {
        statusEl.innerText = 'Select a single user first.';
        return;
      }
      statusEl.innerText = 'Syncing selected user...';
      const res = await fetch(`/api/social/sync?target=${encodeURIComponent(target)}`, {method: 'POST'});
      const data = await res.json();
      if (res.ok && data.results && data.results[0]) {
        const r = data.results[0];
        const msg = r.status === 'success'
          ? `Synced ${r.posts_synced ?? 0} post(s)`
          : `${r.error || r.status}`;
        statusEl.innerText = msg;
        showToast(msg, r.status !== 'success');
      } else {
        const msg = data.detail || 'Error';
        statusEl.innerText = msg;
        showToast(msg, true);
      }
      await loadSocialSection();
    }

    function meterColor(pct) {
      if (pct >= 50) return '#2c6e49';
      if (pct >= 20) return '#b45309';
      return '#b91c1c';
    }

    let apifyBlockedState = false;
    function updateLockButton(blocked) {
      apifyBlockedState = !!blocked;
      const btn = document.getElementById('apifyLockBtn');
      if (apifyBlockedState) {
        btn.innerText = '🔒 APIFY BLOCKED (Click to Unlock)';
        btn.style.background = '#b91c1c';
      } else {
        btn.innerText = '🔓 Apify Active (Click to Block)';
        btn.style.background = '#2c6e49';
      }
    }

    async function toggleApifyBlock() {
      const nextState = !apifyBlockedState;
      const res = await (await fetch(`/api/social/lock?blocked=${nextState}`, {method: 'POST'})).json();
      updateLockButton(res.apify_blocked);
    }

    let browserlessBlockedState = false;
    function updateBrowserlessLockButton(blocked) {
      browserlessBlockedState = !!blocked;
      const btn = document.getElementById('browserlessLockBtn');
      if (browserlessBlockedState) {
        btn.innerText = '🔒 BROWSERLESS BLOCKED (Click to Unlock)';
        btn.style.background = '#b91c1c';
      } else {
        btn.innerText = '🔓 Browserless Active (Click to Block)';
        btn.style.background = '#2c6e49';
      }
    }

    async function toggleBrowserlessBlock() {
      const nextState = !browserlessBlockedState;
      const res = await (await fetch(`/api/social/browserless-lock?blocked=${nextState}`, {method: 'POST'})).json();
      updateBrowserlessLockButton(res.browserless_blocked);
    }

    async function loadQuota() {
      const q = await (await fetch('/api/quota')).json();
      const ap = q.apify || {};
      updateLockButton(ap.blocked);
      updateBrowserlessLockButton((q.browserless || {}).blocked);
      const apPct = ap.configured ? (ap.remaining_percent ?? 0) : 0;
      document.getElementById('apifyQuotaText').innerText = ap.configured
        ? `${apPct}% left ($${(ap.total_max_usd - ap.total_used_usd).toFixed(2)} / $${ap.total_max_usd})`
        : 'Not configured';
      const apBar = document.getElementById('apifyMeter');
      apBar.style.width = `${apPct}%`;
      apBar.style.background = meterColor(apPct);
      document.getElementById('apifyTokensDetail').innerText = (ap.tokens || []).map(t =>
        t.ok ? `${t.active ? '▶ ' : ''}${t.label}: ${t.remaining_percent}% left ($${t.remaining_usd})` : `${t.label}: ${t.error}`
      ).join(' · ');

      const gh = q.github || {};
      const ghPct = gh.remaining_percent ?? 0;
      document.getElementById('ghQuotaText').innerText = `${ghPct}% left (${gh.remaining}/${gh.limit})`;
      const ghBar = document.getElementById('ghMeter');
      ghBar.style.width = `${ghPct}%`;
      ghBar.style.background = meterColor(ghPct);
      document.getElementById('ghQuotaDetail').innerText = gh.configured ? 'Using GitHub PAT (5,000/hr)' : 'No PAT (60/hr)';
    }

    let contractChartInstance = null;
    async function loadContractsSection() {
      await loadHealth();
      const res = await (await fetch('/api/contracts/leaderboard')).json();
      const rows = res.leaderboard || [];
      const body = document.getElementById('contractsBody');
      body.innerHTML = rows.length ? rows.map(c => `
        <tr style="cursor:pointer;" data-addr="${escHtml(c.contract_address)}" onclick="loadContractTxs(this.dataset.addr)">
          <td><span class="badge">#${Number(c.rank)}</span></td>
          <td><strong>${escHtml(c.participant_name)}</strong> (<a href="${safeUrl(c.explorer_url)}" target="_blank" rel="noopener noreferrer" onclick="event.stopPropagation()">${escHtml(c.contract_name)} · ${escHtml(c.contract_address.slice(0,8))}…</a>)</td>
          <td><strong>${Number(c.score)}</strong></td>
          <td>${Number(c.gas_spent).toLocaleString()}</td>
          <td>${Number(c.caller_gas_generated).toLocaleString()}</td>
          <td><strong>${Number(c.total_tx_count ?? ((c.tx_count || 0) + (c.failed_tx_count || 0)))}</strong></td>
          <td>${Number(c.tx_count)}</td>
          <td>${c.failed_tx_count > 0 ? `<span class="minus">❌ ${Number(c.failed_tx_count)}</span>` : '0'}</td>
          <td>${Number(c.unique_callers)}</td>
          <td>${c.is_verified ? '✅ Yes' : '❌ No'}</td>
          <td>${fmtDate(c.last_scraped_at)}</td>
        </tr>`).join('') : '<tr><td colspan="11">No contracts tracked yet.</td></tr>';
      if (rows.length) await loadContractTxs(rows[0].contract_address);

      const ctx = document.getElementById('contractChart').getContext('2d');
      if (contractChartInstance) contractChartInstance.destroy();
      contractChartInstance = new Chart(ctx, {
        type: 'bar',
        data: {
          labels: rows.map(c => `${c.participant_name} (${c.contract_name})`),
          datasets: [
            { label: 'Gas Spent', data: rows.map(c => c.gas_spent), backgroundColor: 'rgba(56, 189, 248, 0.75)' },
            { label: 'Caller Gas Generated', data: rows.map(c => c.caller_gas_generated), backgroundColor: 'rgba(74, 222, 128, 0.75)' },
            { label: 'Score', data: rows.map(c => c.score), type: 'line', borderColor: '#f472b6', borderWidth: 3 }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          plugins: { legend: { labels: { color: '#44403c' } } },
          scales: {
            x: { ticks: { color: '#44403c' }, grid: { color: '#e7e5df' } },
            y: { beginAtZero: true, ticks: { color: '#57534e' }, grid: { color: '#e7e5df' } }
          }
        }
      });
    }

    async function loadContractTxs(addr) {
      const res = await (await fetch(`/api/contracts/${encodeURIComponent(addr)}/transactions`)).json();
      document.getElementById('contractTxTitle').innerText = `Recent Transactions (${addr} — Total Txs: ${res.total_transactions ?? 0})`;
      const txs = res.transactions || [];
      const body = document.getElementById('contractTxBody');
      body.innerHTML = txs.length ? txs.map(tx => `
        <tr>
          <td><a href="${safeUrl(tx.explorer_url)}" target="_blank" rel="noopener noreferrer"><code>${escHtml(tx.tx_hash.slice(0, 12))}…</code></a></td>
          <td><code>${escHtml(tx.from_address.slice(0, 10))}…</code></td>
          <td>${escHtml(tx.tx_date)}</td>
          <td>${tx.status === 'ok' ? '<span class="plus">✅ ok</span>' : '<span class="minus">❌ failed</span>'}</td>
          <td>${Number(tx.gas_used || 0).toLocaleString()}</td>
        </tr>`).join('') : '<tr><td colspan="5">No transactions recorded yet.</td></tr>';
    }

    async function addContract() {
      const addr = document.getElementById('contractInput').value.trim();
      const owner = document.getElementById('contractOwnerInput').value.trim();
      if (!addr) return;
      document.getElementById('contractStatus').innerText = 'Syncing contract from mstscan...';
      const res = await fetch('/api/contracts', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({address: addr, participant_name: owner || null})
      });
      const data = await res.json();
      const msg = res.ok
        ? `Added ${data.contract} (${data.sync.new_txs ?? 0} txs)`
        : (data.detail || 'Error');
      document.getElementById('contractStatus').innerText = msg;
      showToast(msg, !res.ok);
      await loadContractsSection();
    }

    async function syncContracts() {
      document.getElementById('contractStatus').innerText = 'Syncing all contracts...';
      const res = await fetch('/api/contracts/sync', {method: 'POST'});
      const data = await res.json();
      const msg = `Synced ${data.synced_contracts} contract(s).`;
      document.getElementById('contractStatus').innerText = msg;
      showToast(msg);
      await loadContractsSection();
    }

    async function loadOverallRanking() {
      const grand = await (await fetch('/api/overall-leaderboard')).json();
      const grows = grand.leaderboard || [];
      document.getElementById('grandBody').innerHTML = grows.length ? grows.map(r => `
        <tr>
          <td><span class="badge">#${Number(r.rank)}</span></td>
          <td><strong>${escHtml(r.participant)}</strong></td>
          <td><strong class="plus">${Number(r.final_score)}</strong></td>
          <td>${Number(r.contracts_weighted)} <span class="status">(raw: ${Number(r.contracts_raw)})</span></td>
          <td>${Number(r.social_weighted)} <span class="status">(raw: ${Number(r.social_raw)})</span></td>
          <td>${Number(r.github_weighted)} <span class="status">(raw: ${Number(r.github_raw)})</span></td>
          <td>${fmtDate(r.last_scraped_at)}</td>
          <td style="white-space:nowrap;">
            <button data-participant="${escHtml(r.participant)}" onclick="scrapeCandidate(this.dataset.participant)" style="padding:4px 8px; font-size:12px;">⚡ Scrape</button>
            <button data-participant="${escHtml(r.participant)}" onclick="editCandidate(this.dataset.participant)" style="padding:4px 8px; font-size:12px; background:#57534e;">✏️ Edit</button>
            <button data-participant="${escHtml(r.participant)}" onclick="deleteCandidate(this.dataset.participant)" style="padding:4px 8px; font-size:12px; background:#b91c1c;">🗑️ Delete</button>
          </td>
        </tr>`).join('') : '<tr><td colspan="8">No participant data yet.</td></tr>';

      const scrapeSel = document.getElementById('scrapeUserSelect');
      const prevScrape = scrapeSel.value;
      scrapeSel.innerHTML = (grows.length
        ? grows.map(r => `<option value="${escHtml(r.participant)}">${escHtml(r.participant)}</option>`).join('')
        : '<option value="">No candidates yet</option>');
      if (prevScrape && grows.some(r => r.participant === prevScrape)) scrapeSel.value = prevScrape;

      allGrandRows = grows;
      const maxStart = Math.max(0, allGrandRows.length - WINDOW_SIZE);
      const rangeEl = document.getElementById('slideRange');
      rangeEl.max = maxStart;
      if (slideOffset > maxStart) slideOffset = maxStart;
      rangeEl.value = slideOffset;
      render3DComparison(true);

      const res = await (await fetch('/api/social/overall-ranking')).json();
      const rows = res.ranking || [];
      const body = document.getElementById('overallBody');
      body.innerHTML = rows.length ? rows.map(r => `
        <tr>
          <td><span class="badge">#${Number(r.rank)}</span></td>
          <td><strong>${escHtml(r.participant)}</strong></td>
          <td><strong>${Number(r.final_score)}</strong></td>
          <td>${(r.platforms || []).map(p => `<span class="badge">${escHtml(p.toUpperCase())}</span>`).join(' ')}</td>
          <td>${Object.entries(r.normalized_scores || {}).map(([k, v]) => `${escHtml(k)}: ${Number(v)}`).join(' · ')}</td>
          <td>${fmtDate(r.last_scraped_at)}</td>
        </tr>`).join('') : '<tr><td colspan="6">No social ranking data yet.</td></tr>';
    }

    async function scrapeAllAndAnalyze() {
      const btn = document.getElementById('scrapeAllBtn');
      const st = document.getElementById('scrapeAllStatus');
      btn.disabled = true;
      st.innerText = 'Scraping GitHub + Social targets & recalculating 15-day analysis...';
      try {
        const res = await fetch('/api/scrape-all', {method: 'POST'});
        const data = await res.json();
        const blockedCount = (data.social_results || []).filter(r => r.status === 'blocked').length;
        const okSocial = (data.social_results || []).filter(r => r.status === 'success').length;
        const msg = `Scrape done! GitHub: ${data.github_synced} repo(s) (${data.github_new_commits} new commits) · Social: ${okSocial} synced, ${blockedCount} blocked.`;
        st.innerText = msg;
        showToast(msg);
      } catch (e) {
        const msg = 'Scrape error: ' + e;
        st.innerText = msg;
        showToast(msg, true);
      } finally {
        btn.disabled = false;
      }
      await loadQuota();
      await switchTab(activePlatform);
      await loadOverallRanking();
    }

    async function scrapeSelectedCandidate() {
      const name = document.getElementById('scrapeUserSelect').value;
      if (!name) {
        showToast('Select a candidate first', true);
        return;
      }
      await scrapeCandidate(name);
    }

    async function scrapeCandidate(participantName) {
      const st = document.getElementById('scrapeAllStatus');
      st.innerText = `Scraping all media & contracts for ${participantName}...`;
      try {
        const res = await fetch(`/api/candidates/scrape?participant=${encodeURIComponent(participantName)}&force=true`, {method: 'POST'});
        const data = await res.json();
        if (!res.ok) {
          const msg = data.detail || 'Scrape error';
          st.innerText = msg;
          showToast(msg, true);
          return;
        }
        const okSoc = (data.social_results || []).filter(r => r.status === 'success').length;
        const blkSoc = (data.social_results || []).filter(r => r.status === 'blocked').length;
        const msg = `Done for ${data.participant}! Social: ${okSoc} synced, ${blkSoc} blocked · Contracts: ${data.contracts_synced} synced.`;
        st.innerText = msg;
        showToast(msg);
      } catch (e) {
        const msg = 'Scrape error: ' + e;
        st.innerText = msg;
        showToast(msg, true);
      }
      await loadQuota();
      await switchTab(activePlatform);
      await loadOverallRanking();
    }

    let allGrandRows = [];
    let slideOffset = 0;
    const WINDOW_SIZE = 8;
    let autoSlideTimer = null;
    let orbitAngle = 0.7;

    function slide3d(delta) {
      const maxStart = Math.max(0, allGrandRows.length - WINDOW_SIZE);
      slideOffset = Math.max(0, Math.min(maxStart, slideOffset + delta));
      document.getElementById('slideRange').value = slideOffset;
      render3DComparison(false);
    }

    function onSlideRange(val) {
      slideOffset = parseInt(val, 10) || 0;
      render3DComparison(false);
    }

    function toggleAutoSlide() {
      const btn = document.getElementById('autoSlideBtn');
      if (autoSlideTimer) {
        clearInterval(autoSlideTimer);
        autoSlideTimer = null;
        btn.innerText = '▶ Auto-Slide';
        return;
      }
      btn.innerText = '⏸ Pause Slide';
      autoSlideTimer = setInterval(() => {
        orbitAngle += 0.08;
        const maxStart = Math.max(0, allGrandRows.length - WINDOW_SIZE);
        if (maxStart > 0) {
          slideOffset = slideOffset >= maxStart ? 0 : slideOffset + 1;
          document.getElementById('slideRange').value = slideOffset;
        }
        render3DComparison(false);
      }, 1400);
    }

    function build3DPillars(slice, scaleFactor = 1.0) {
      const pillars = [
        { name: 'Smart Contract (70%)', y: 0, color: '#38bdf8', getVal: r => r.contracts_weighted, getRaw: r => r.contracts_raw },
        { name: 'Social Media (25%)', y: 1, color: '#4ade80', getVal: r => r.social_weighted, getRaw: r => r.social_raw },
        { name: 'GitHub (5%)', y: 2, color: '#facc15', getVal: r => r.github_weighted, getRaw: r => r.github_raw },
        { name: 'Final Score (0-100)', y: 3, color: '#f472b6', getVal: r => r.final_score, getRaw: r => r.final_score }
      ];

      return pillars.map(p => {
        const xs = [], ys = [], zs = [], texts = [];
        const mx = [], my = [], mz = [], mtexts = [];
        slice.forEach((r, idx) => {
          const z = +(p.getVal(r) * scaleFactor).toFixed(2);
          const label = `#${r.rank} ${r.participant}<br>${p.name}: ${p.getVal(r)} (raw: ${p.getRaw(r)})<br>Final Score: ${r.final_score}`;
          xs.push(idx, idx, null);
          ys.push(p.y, p.y, null);
          zs.push(0, z, null);
          texts.push(label, label, '');
          mx.push(idx);
          my.push(p.y);
          mz.push(z);
          mtexts.push(label);
        });
        return [
          {
            type: 'scatter3d',
            mode: 'lines',
            name: p.name,
            x: xs, y: ys, z: zs,
            line: { width: 10, color: p.color },
            hoverinfo: 'text',
            text: texts,
            showlegend: true
          },
          {
            type: 'scatter3d',
            mode: 'markers',
            name: p.name,
            x: mx, y: my, z: mz,
            marker: { size: 6, color: p.color },
            hoverinfo: 'text',
            text: mtexts,
            showlegend: false
          }
        ];
      }).flat();
    }

    function render3DComparison(animateRise = true) {
      const container = document.getElementById('grand3dChart');
      if (!allGrandRows.length) {
        Plotly.purge(container);
        container.innerHTML = '<div class="status" style="padding:20px;">No participant data yet to plot in 3D.</div>';
        return;
      }
      const slice = allGrandRows.slice(slideOffset, slideOffset + WINDOW_SIZE);
      const xTickVals = slice.map((_, i) => i);
      const xTickText = slice.map(r => `#${r.rank} ${r.participant.slice(0, 14)}`);
      const camX = 1.65 * Math.cos(orbitAngle);
      const camY = 1.65 * Math.sin(orbitAngle);

      const layout = {
        paper_bgcolor: '#ffffff',
        plot_bgcolor: '#faf9f5',
        margin: { l: 0, r: 0, t: 10, b: 0 },
        font: { color: '#1c1917' },
        legend: { orientation: 'h', y: 1.04, font: { color: '#44403c' } },
        scene: {
          xaxis: { title: 'Participant (Slide)', tickvals: xTickVals, ticktext: xTickText, gridcolor: '#e2dfd7', color: '#44403c' },
          yaxis: { title: 'Pillar', tickvals: [0, 1, 2, 3], ticktext: ['Contract 70%', 'Social 25%', 'GitHub 5%', 'Final Score'], gridcolor: '#e2dfd7', color: '#44403c' },
          zaxis: { title: 'Score', range: [0, 105], gridcolor: '#e2dfd7', color: '#44403c' },
          camera: { eye: { x: camX, y: camY, z: 0.95 } }
        }
      };

      if (animateRise) {
        Plotly.newPlot(container, build3DPillars(slice, 0.05), layout, { responsive: true }).then(() => {
          Plotly.animate(container, { data: build3DPillars(slice, 1.0) }, { transition: { duration: 650, easing: 'cubic-in-out' }, frame: { duration: 650, redraw: false } });
        });
      } else {
        Plotly.react(container, build3DPillars(slice, 1.0), layout, { responsive: true });
      }
    }

    loadQuota();
    loadOverallRanking();
    switchTab('github');
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def dashboard():
    return DASHBOARD_HTML
