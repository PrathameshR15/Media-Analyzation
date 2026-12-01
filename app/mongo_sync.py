from datetime import datetime, timedelta, timezone
from pymongo import MongoClient, UpdateOne
from sqlalchemy.orm import Session

from app.config import BUILDATHON_DAYS, MONGO_DB, MONGO_URL
from app.models import (
    CommitRecord,
    DailySnapshot,
    Participant,
    PullRequestRecord,
    SocialDailySnapshot,
    SocialPostDailySnapshot,
    SocialPostRecord,
    SocialTarget,
    TrackedRepo,
)

_client: MongoClient | None = None


def get_mongo_db():
    """Return a PyMongo Database instance if MONGO_URL is configured, else None."""
    global _client
    if not MONGO_URL:
        return None
    if _client is None:
        _client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000)
    return _client[MONGO_DB]


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _bulk_upsert(coll, ops: list[UpdateOne]) -> int:
    if not ops:
        return 0
    coll.bulk_write(ops, ordered=False)
    return len(ops)


def mirror_all_to_mongo(db: Session) -> dict:
    """Mirror all GitHub and Social records from SQLite/SQLAlchemy into MongoDB."""
    mdb = get_mongo_db()
    if mdb is None:
        return {"configured": False, "status": "skipped", "reason": "MONGO_URL not set in .env"}

    counts = {}

    counts["participants"] = _bulk_upsert(
        mdb["participants"],
        [
            UpdateOne(
                {"github_username": p.github_username},
                {
                    "$set": {
                        "id": p.id,
                        "name": p.name,
                        "github_username": p.github_username,
                        "github_url": p.github_url,
                        "created_at": _iso(p.created_at),
                    }
                },
                upsert=True,
            )
            for p in db.query(Participant).all()
        ],
    )

    counts["tracked_repos"] = _bulk_upsert(
        mdb["tracked_repos"],
        [
            UpdateOne(
                {"full_name": r.full_name},
                {
                    "$set": {
                        "id": r.id,
                        "owner": r.owner,
                        "repo_name": r.repo_name,
                        "full_name": r.full_name,
                        "repo_url": r.repo_url,
                        "is_active": r.is_active,
                        "last_synced_at": _iso(r.last_synced_at),
                    }
                },
                upsert=True,
            )
            for r in db.query(TrackedRepo).all()
        ],
    )

    counts["commit_records"] = _bulk_upsert(
        mdb["commit_records"],
        [
            UpdateOne(
                {"sha": c.sha},
                {
                    "$set": {
                        "id": c.id,
                        "repo_id": c.repo_id,
                        "sha": c.sha,
                        "github_username": c.github_username,
                        "commit_date": c.commit_date,
                        "committed_at": _iso(c.committed_at),
                        "message": c.message,
                        "additions": c.additions,
                        "deletions": c.deletions,
                        "total_changes": c.total_changes,
                        "files_changed": c.files_changed,
                        "is_merge": c.is_merge,
                    }
                },
                upsert=True,
            )
            for c in db.query(CommitRecord).all()
        ],
    )

    counts["pull_request_records"] = _bulk_upsert(
        mdb["pull_request_records"],
        [
            UpdateOne(
                {"repo_id": pr.repo_id, "pr_number": pr.pr_number},
                {
                    "$set": {
                        "id": pr.id,
                        "repo_id": pr.repo_id,
                        "pr_number": pr.pr_number,
                        "github_username": pr.github_username,
                        "title": pr.title,
                        "state": pr.state,
                        "is_merged": pr.is_merged,
                        "created_date": pr.created_date,
                        "merged_date": pr.merged_date,
                        "created_at": _iso(pr.created_at),
                        "merged_at": _iso(pr.merged_at),
                    }
                },
                upsert=True,
            )
            for pr in db.query(PullRequestRecord).all()
        ],
    )

    counts["daily_snapshots"] = _bulk_upsert(
        mdb["daily_snapshots"],
        [
            UpdateOne(
                {"github_username": s.github_username, "snapshot_date": s.snapshot_date},
                {
                    "$set": {
                        "github_username": s.github_username,
                        "snapshot_date": s.snapshot_date,
                        "commits_count": s.commits_count,
                        "additions": s.additions,
                        "deletions": s.deletions,
                        "total_changes": s.total_changes,
                        "files_changed": s.files_changed,
                        "prs_opened": s.prs_opened,
                        "prs_merged": s.prs_merged,
                        "daily_score": s.daily_score,
                        "updated_at": _iso(s.updated_at),
                    }
                },
                upsert=True,
            )
            for s in db.query(DailySnapshot).all()
        ],
    )

    counts["social_targets"] = _bulk_upsert(
        mdb["social_targets"],
        [
            UpdateOne(
                {"handle_or_url": t.handle_or_url},
                {
                    "$set": {
                        "id": t.id,
                        "participant_name": t.participant_name,
                        "platform": t.platform,
                        "handle_or_url": t.handle_or_url,
                        "is_active": t.is_active,
                        "last_synced_at": _iso(t.last_synced_at),
                    }
                },
                upsert=True,
            )
            for t in db.query(SocialTarget).all()
        ],
    )

    counts["social_post_records"] = _bulk_upsert(
        mdb["social_post_records"],
        [
            UpdateOne(
                {"post_url": p.post_url},
                {
                    "$set": {
                        "id": p.id,
                        "target_id": p.target_id,
                        "post_url": p.post_url,
                        "short_code": p.short_code,
                        "caption": p.caption,
                        "likes_count": p.likes_count,
                        "comments_count": p.comments_count,
                        "reposts_count": p.reposts_count,
                        "views_count": p.views_count,
                        "posted_at": _iso(p.posted_at),
                        "posted_date": p.posted_date,
                        "updated_at": _iso(p.updated_at),
                    }
                },
                upsert=True,
            )
            for p in db.query(SocialPostRecord).all()
        ],
    )

    counts["social_post_daily_snapshots"] = _bulk_upsert(
        mdb["social_post_daily_snapshots"],
        [
            UpdateOne(
                {"post_id": sp.post_id, "snapshot_date": sp.snapshot_date},
                {
                    "$set": {
                        "target_id": sp.target_id,
                        "post_id": sp.post_id,
                        "snapshot_date": sp.snapshot_date,
                        "post_score": sp.post_score,
                        "updated_at": _iso(sp.updated_at),
                    }
                },
                upsert=True,
            )
            for sp in db.query(SocialPostDailySnapshot).all()
        ],
    )

    counts["social_daily_snapshots"] = _bulk_upsert(
        mdb["social_daily_snapshots"],
        [
            UpdateOne(
                {"target_id": ss.target_id, "snapshot_date": ss.snapshot_date},
                {
                    "$set": {
                        "target_id": ss.target_id,
                        "handle_or_url": ss.handle_or_url,
                        "platform": ss.platform,
                        "snapshot_date": ss.snapshot_date,
                        "posts_count": ss.posts_count,
                        "total_likes": ss.total_likes,
                        "total_comments": ss.total_comments,
                        "total_reposts": ss.total_reposts,
                        "total_views": ss.total_views,
                        "engagement_score": ss.engagement_score,
                        "daily_gain": ss.daily_gain,
                        "updated_at": _iso(ss.updated_at),
                    }
                },
                upsert=True,
            )
            for ss in db.query(SocialDailySnapshot).all()
        ],
    )

    return {"configured": True, "status": "synced", "database": MONGO_DB, "upserted": counts}


def get_mongo_status() -> dict:
    mdb = get_mongo_db()
    if mdb is None:
        return {"configured": False, "connected": False, "database": MONGO_DB}
    try:
        mdb.command("ping")
        collections = {
            name: mdb[name].count_documents({})
            for name in (
                "participants",
                "tracked_repos",
                "commit_records",
                "daily_snapshots",
                "social_targets",
                "social_post_records",
                "social_daily_snapshots",
            )
        }
        return {"configured": True, "connected": True, "database": MONGO_DB, "collections": collections}
    except Exception as exc:
        return {"configured": True, "connected": False, "error": str(exc)}


def recalculate_from_mongo() -> dict:
    """Re-score 15-day social entries directly from MongoDB and return unified ranking."""
    from app.apify_sync import WEIGHTS, compute_social_score, compute_unified_ranking

    mdb = get_mongo_db()
    if mdb is None:
        return {"configured": False, "error": "MONGO_URL not set in .env"}

    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=BUILDATHON_DAYS)
    today = now.strftime("%Y-%m-%d")

    targets = list(mdb["social_targets"].find({"is_active": True}))
    ranking_entries = []
    updated_targets = 0

    for t in targets:
        plat = (t.get("platform") or "").lower()
        if plat not in WEIGHTS:
            continue
        posts = list(mdb["social_post_records"].find({"target_id": t["id"]}))
        window_score = 0
        window_posts = 0
        for p in posts:
            pat_str = p.get("posted_at")
            if not pat_str:
                continue
            try:
                pat = datetime.fromisoformat(pat_str.replace("Z", "+00:00"))
                if pat.tzinfo is None:
                    pat = pat.replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            if pat < cutoff:
                continue
            window_posts += 1
            window_score += compute_social_score(
                plat,
                likes=p.get("likes_count"),
                reactions=p.get("likes_count"),
                comments=p.get("comments_count"),
                replies=p.get("comments_count"),
                reposts=p.get("reposts_count"),
                views=p.get("views_count"),
            )

        mdb["social_daily_snapshots"].update_one(
            {"target_id": t["id"], "snapshot_date": today},
            {
                "$set": {
                    "target_id": t["id"],
                    "handle_or_url": t["handle_or_url"],
                    "platform": plat,
                    "snapshot_date": today,
                    "posts_count": window_posts,
                    "engagement_score": window_score,
                    "updated_at": now.isoformat(),
                }
            },
            upsert=True,
        )
        ranking_entries.append(
            {
                "participant": t.get("participant_name") or t["handle_or_url"],
                "platform": plat,
                "window_score": window_score,
            }
        )
        updated_targets += 1

    return {
        "configured": True,
        "targets_scored": updated_targets,
        "ranking": compute_unified_ranking(ranking_entries),
    }
