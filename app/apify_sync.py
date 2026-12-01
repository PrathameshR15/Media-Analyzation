from datetime import datetime, timedelta, timezone
import httpx
from sqlalchemy.orm import Session

from app.config import (
    APIFY_IG_ACTOR,
    APIFY_IG_RESULTS_LIMIT,
    APIFY_LI_ACTOR,
    APIFY_LI_RESULTS_LIMIT,
    APIFY_TOKENS,
    APIFY_X_ACTOR,
    APIFY_X_RESULTS_LIMIT,
    BUILDATHON_DAYS,
)
from app.models import (
    AppSetting,
    SocialDailySnapshot,
    SocialPostDailySnapshot,
    SocialPostRecord,
    SocialTarget,
)

APIFY_BASE = "https://api.apify.com/v2"

WEIGHTS: dict[str, dict[str, float]] = {
    "instagram": {"likes": 1, "comments": 3, "views": 0.1},
    "x": {"likes": 1, "replies": 3, "reposts": 2, "views": 0.1},
    "linkedin": {"reactions": 1, "comments": 3, "reposts": 2},
}

PLATFORM_WEIGHTS: dict[str, float] = {
    "instagram": 0.4,
    "x": 0.3,
    "linkedin": 0.3,
}


def _ensure_scheme(s: str) -> str:
    low = s.lower()
    if low.startswith(("http://", "https://")):
        return s
    if low.startswith("www.") or any(
        d in low for d in ("linkedin.com/", "lnkd.in/", "x.com/", "twitter.com/", "instagram.com/")
    ):
        return "https://" + s
    return s


def normalize_instagram_target(raw: str) -> str:
    """Normalize @handle, username, or Instagram profile/post URL."""
    s = _ensure_scheme(raw.strip())
    if not s:
        raise ValueError("Provide an Instagram username or URL")
    if s.startswith("http"):
        return s.split("?")[0].rstrip("/")
    return s.lstrip("@")


def normalize_x_target(raw: str) -> str:
    """Normalize @handle, username, or X/Twitter profile/post URL."""
    s = _ensure_scheme(raw.strip())
    if not s:
        raise ValueError("Provide an X username or URL")
    if s.startswith("http"):
        return s.split("?")[0].rstrip("/")
    handle = s.lstrip("@").strip("/")
    return f"https://x.com/{handle}"


def normalize_linkedin_target(raw: str) -> str:
    """Normalize LinkedIn handle or profile/company/post URL."""
    s = _ensure_scheme(raw.strip())
    if not s:
        raise ValueError("Provide a LinkedIn handle or URL")
    if s.startswith("http"):
        return s.split("?")[0].rstrip("/")
    handle = s.lstrip("@").strip("/")
    if handle.startswith("in/") or handle.startswith("company/"):
        return f"https://www.linkedin.com/{handle}"
    return f"https://www.linkedin.com/in/{handle}"


def normalize_social_target(raw: str, platform: str) -> tuple[str, str]:
    """Auto-detect or normalize target for 'instagram', 'x', or 'linkedin'."""
    low = raw.strip().lower()
    plat = (platform or "instagram").strip().lower()
    if "x.com/" in low or "twitter.com/" in low:
        plat = "x"
    elif "linkedin.com/" in low or "lnkd.in/" in low:
        plat = "linkedin"
    elif "instagram.com/" in low:
        plat = "instagram"
    if plat not in WEIGHTS:
        raise ValueError("Unsupported platform. Only 'instagram', 'x', and 'linkedin' are supported.")
    if plat == "x":
        return "x", normalize_x_target(raw)
    if plat == "linkedin":
        return "linkedin", normalize_linkedin_target(raw)
    return "instagram", normalize_instagram_target(raw)


def _parse_ts(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        try:
            return datetime.strptime(ts, "%a %b %d %H:%M:%S %z %Y")
        except ValueError:
            return None


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _opt_int(*candidates) -> int | None:
    """Return first non-None integer (>=0), or None if all candidates are NULL/missing."""
    for v in candidates:
        if v is not None:
            return max(0, int(v))
    return None


def compute_social_score(platform: str, **metrics: int | None) -> int:
    """
    Compute platform-specific engagement score using WEIGHTS.
    NULL (None) metrics are skipped, never treated as 0.
    """
    plat = (platform or "").strip().lower()
    if plat not in WEIGHTS:
        raise ValueError(f"Unsupported platform '{platform}'. Allowed: {list(WEIGHTS.keys())}")

    aliases = {
        "replies": ("replies", "comments"),
        "reactions": ("reactions", "likes"),
    }
    score = 0
    for key, weight in WEIGHTS[plat].items():
        val = None
        for cand in aliases.get(key, (key,)):
            if metrics.get(cand) is not None:
                val = metrics[cand]
                break
        if val is None:
            continue
        v = max(0, int(val))
        if weight < 1:
            step = round(1 / weight)
            score += v // step
        else:
            score += v * int(weight)
    return score


def score_post_record(platform: str, post: SocialPostRecord) -> int:
    return compute_social_score(
        platform,
        likes=post.likes_count,
        reactions=post.likes_count,
        comments=post.comments_count,
        replies=post.comments_count,
        reposts=post.reposts_count,
        views=post.views_count,
    )


def compute_unified_ranking(entries: list[dict]) -> list[dict]:
    """
    Min-max normalize window_score within each platform, then combine with:
      final = 0.4*instagram + 0.3*x + 0.3*linkedin
    Redistributes weights proportionally when a participant lacks an account on a platform.
    Each entry: {"participant": str, "platform": str, "window_score": float}
    """
    by_plat: dict[str, list[dict]] = {p: [] for p in WEIGHTS}
    for e in entries:
        p = (e.get("platform") or "").lower()
        if p in by_plat:
            by_plat[p].append(e)

    norm_by_user: dict[str, dict[str, float]] = {}
    raw_by_user: dict[str, dict[str, float]] = {}

    for plat, items in by_plat.items():
        if not items:
            continue
        scores = [float(i["window_score"]) for i in items]
        min_s, max_s = min(scores), max(scores)
        for item in items:
            s = float(item["window_score"])
            if max_s == min_s:
                norm = 1.0 if max_s > 0 else 0.0
            else:
                norm = (s - min_s) / (max_s - min_s)
            user = item["participant"]
            norm_by_user.setdefault(user, {})[plat] = norm
            raw_by_user.setdefault(user, {})[plat] = s

    ranked = []
    for user, plats in norm_by_user.items():
        active_weight = sum(PLATFORM_WEIGHTS[p] for p in plats)
        if active_weight <= 0:
            continue
        final_score = sum((PLATFORM_WEIGHTS[p] / active_weight) * val for p, val in plats.items())
        ranked.append(
            {
                "participant": user,
                "final_score": round(final_score, 4),
                "normalized_scores": {p: round(v, 4) for p, v in plats.items()},
                "window_scores": raw_by_user[user],
                "platforms": sorted(plats.keys()),
            }
        )

    ranked.sort(key=lambda x: x["final_score"], reverse=True)
    for idx, row in enumerate(ranked, start=1):
        row["rank"] = idx
    return ranked


async def _token_has_quota(client: httpx.AsyncClient, tok: str) -> bool:
    """Check free /users/me/limits endpoint; return False only when monthly quota is exhausted."""
    try:
        r = await client.get(f"{APIFY_BASE}/users/me/limits", params={"token": tok}, timeout=10.0)
        if r.status_code != 200:
            return r.status_code not in (401, 402, 403)
        data = (r.json() or {}).get("data") or {}
        used = float((data.get("current") or {}).get("monthlyUsageUsd") or 0.0)
        max_usd = float((data.get("limits") or {}).get("maxMonthlyUsageUsd") or 0.0)
        return (max_usd - used) > 0.001 if max_usd > 0 else True
    except Exception:
        return True


async def _run_apify_actor(actor_id: str, payload: dict) -> tuple[list[dict] | None, str | None]:
    if not APIFY_TOKENS:
        return None, "APIFY_TOKEN / APIFY_TOKENS not set in .env"
    endpoint = f"{APIFY_BASE}/acts/{actor_id.replace('/', '~')}/run-sync-get-dataset-items"
    last_err = None
    async with httpx.AsyncClient(timeout=120.0) as client:
        for tok in APIFY_TOKENS:
            if not await _token_has_quota(client, tok):
                last_err = "Token quota exhausted"
                continue
            resp = await client.post(endpoint, params={"token": tok}, json=payload)
            if resp.status_code in (200, 201):
                items = resp.json()
                if not isinstance(items, list):
                    return None, "Unexpected Apify response"
                return items, None
            last_err = f"Apify API {resp.status_code}: {resp.text[:300]}"
            if resp.status_code not in (402, 403, 429):
                return None, last_err
    return None, last_err or "All Apify tokens exhausted"


def _cutoff_dt(now: datetime | None = None) -> datetime:
    ref = _as_utc(now) or datetime.now(timezone.utc)
    return ref - timedelta(days=BUILDATHON_DAYS)


def _cutoff_date_str(now: datetime | None = None) -> str:
    return _cutoff_dt(now).strftime("%Y-%m-%d")


def _save_posts_and_snapshot(
    db: Session,
    target: SocialTarget,
    normalized_posts: list[dict],
    now: datetime | None = None,
) -> dict:
    ref_now = _as_utc(now) or datetime.now(timezone.utc)
    today = ref_now.strftime("%Y-%m-%d")
    cutoff = _cutoff_dt(ref_now)
    synced_posts = 0

    for item in normalized_posts:
        posted_at = _as_utc(item.get("posted_at"))
        if posted_at is None or posted_at < cutoff:
            continue
        post_url = item["post_url"]
        rec = db.query(SocialPostRecord).filter(SocialPostRecord.post_url == post_url).first()
        if not rec:
            rec = SocialPostRecord(target_id=target.id, post_url=post_url)
            db.add(rec)
        rec.short_code = item.get("short_code")
        rec.caption = (item.get("caption") or "")[:1000]
        rec.likes_count = item.get("likes")
        rec.comments_count = item.get("comments")
        rec.reposts_count = item.get("reposts")
        rec.views_count = item.get("views")
        rec.posted_at = posted_at
        rec.posted_date = posted_at.strftime("%Y-%m-%d")
        rec.updated_at = ref_now
        synced_posts += 1

    db.commit()

    # Window posts: only posts from the last 15 days by posted_at
    all_target_posts = db.query(SocialPostRecord).filter(SocialPostRecord.target_id == target.id).all()
    window_posts = [
        p for p in all_target_posts if p.posted_at is not None and _as_utc(p.posted_at) >= cutoff
    ]

    total_likes = sum(p.likes_count for p in window_posts if p.likes_count is not None)
    total_comments = sum(p.comments_count for p in window_posts if p.comments_count is not None)
    total_reposts = sum(p.reposts_count for p in window_posts if p.reposts_count is not None)
    total_views = sum(p.views_count for p in window_posts if p.views_count is not None)

    window_score = 0
    total_daily_gain = 0

    for p in window_posts:
        p_score = score_post_record(target.platform, p)
        window_score += p_score

        prev = (
            db.query(SocialPostDailySnapshot)
            .filter(
                SocialPostDailySnapshot.post_id == p.id,
                SocialPostDailySnapshot.snapshot_date < today,
            )
            .order_by(SocialPostDailySnapshot.snapshot_date.desc())
            .first()
        )
        if prev is not None:
            total_daily_gain += max(p_score - prev.post_score, 0)
        else:
            total_daily_gain += p_score

        p_snap = (
            db.query(SocialPostDailySnapshot)
            .filter(
                SocialPostDailySnapshot.post_id == p.id,
                SocialPostDailySnapshot.snapshot_date == today,
            )
            .first()
        )
        if not p_snap:
            p_snap = SocialPostDailySnapshot(
                target_id=target.id,
                post_id=p.id,
                snapshot_date=today,
            )
            db.add(p_snap)
        p_snap.post_score = p_score
        p_snap.updated_at = ref_now

    snap = (
        db.query(SocialDailySnapshot)
        .filter(
            SocialDailySnapshot.target_id == target.id,
            SocialDailySnapshot.snapshot_date == today,
        )
        .first()
    )
    if not snap:
        snap = SocialDailySnapshot(
            target_id=target.id,
            handle_or_url=target.handle_or_url,
            platform=target.platform,
            snapshot_date=today,
        )
        db.add(snap)
    snap.posts_count = len(window_posts)
    snap.total_likes = total_likes
    snap.total_comments = total_comments
    snap.total_reposts = total_reposts
    snap.total_views = total_views
    snap.engagement_score = window_score
    snap.daily_gain = total_daily_gain
    snap.updated_at = ref_now

    target.last_synced_at = ref_now
    db.commit()

    try:
        from app.mongo_sync import mirror_all_to_mongo

        mirror_all_to_mongo(db)
    except Exception:
        pass

    return {
        "target": target.handle_or_url,
        "platform": target.platform,
        "status": "success",
        "posts_synced": synced_posts,
        "window_posts": len(window_posts),
        "total_likes": total_likes,
        "total_comments": total_comments,
        "total_reposts": total_reposts,
        "total_views": total_views,
        "engagement_score": window_score,
        "daily_gain": total_daily_gain,
    }


async def sync_instagram_target(db: Session, target: SocialTarget) -> dict:
    """Run apify/instagram-post-scraper for one Instagram target (15-day window)."""
    try:
        items, err = await _run_apify_actor(
            APIFY_IG_ACTOR,
            {
                "username": [target.handle_or_url],
                "resultsLimit": APIFY_IG_RESULTS_LIMIT,
                "onlyPostsNewerThan": _cutoff_date_str(),
            },
        )
        if err:
            return {"target": target.handle_or_url, "platform": "instagram", "status": "error", "error": err}

        normalized = []
        for item in items:
            post_url = (item.get("url") or "").strip()
            sc = item.get("shortCode")
            if not post_url:
                if not sc:
                    continue
                post_url = f"https://www.instagram.com/p/{sc}/"
            posted_at = _parse_ts(item.get("timestamp"))
            normalized.append(
                {
                    "post_url": post_url,
                    "short_code": sc,
                    "caption": item.get("caption") or "",
                    "likes": _opt_int(item.get("likesCount"), item.get("likes")),
                    "comments": _opt_int(item.get("commentsCount"), item.get("comments")),
                    "reposts": None,
                    "views": _opt_int(item.get("videoViewCount"), item.get("videoPlayCount")),
                    "posted_at": posted_at,
                }
            )
        return _save_posts_and_snapshot(db, target, normalized)
    except Exception as exc:
        db.rollback()
        return {"target": target.handle_or_url, "platform": "instagram", "status": "error", "error": str(exc)}


async def sync_x_target(db: Session, target: SocialTarget) -> dict:
    """Run hyperbach/x-tweet-scraper for one X/Twitter target (15-day window)."""
    try:
        items, err = await _run_apify_actor(
            APIFY_X_ACTOR,
            {
                "startUrls": [target.handle_or_url],
                "maxItems": APIFY_X_RESULTS_LIMIT,
                "sinceDate": _cutoff_date_str(),
            },
        )
        if err:
            return {"target": target.handle_or_url, "platform": "x", "status": "error", "error": err}

        normalized = []
        for item in items:
            tid = str(item.get("id") or item.get("tweetId") or item.get("rest_id") or "")
            post_url = (item.get("url") or item.get("tweetUrl") or "").strip()
            if not post_url and tid:
                post_url = f"https://x.com/i/status/{tid}"
            if not post_url:
                continue
            posted_at = _parse_ts(item.get("createdAt") or item.get("timestamp"))
            normalized.append(
                {
                    "post_url": post_url,
                    "short_code": tid or post_url.rstrip("/").split("/")[-1],
                    "caption": item.get("text") or item.get("fullText") or "",
                    "likes": _opt_int(item.get("likeCount"), item.get("likes"), item.get("favoriteCount")),
                    "comments": _opt_int(item.get("replyCount"), item.get("replies")),
                    "reposts": _opt_int(item.get("retweetCount"), item.get("retweets"), item.get("repostCount")),
                    "views": _opt_int(item.get("viewCount"), item.get("views")),
                    "posted_at": posted_at,
                }
            )
        return _save_posts_and_snapshot(db, target, normalized)
    except Exception as exc:
        db.rollback()
        return {"target": target.handle_or_url, "platform": "x", "status": "error", "error": str(exc)}


async def sync_linkedin_target(db: Session, target: SocialTarget) -> dict:
    """Run harvestapi/linkedin-profile-posts for one LinkedIn profile/company URL."""
    try:
        items, err = await _run_apify_actor(
            APIFY_LI_ACTOR,
            {
                "targetUrls": [target.handle_or_url],
                "maxPosts": APIFY_LI_RESULTS_LIMIT,
                "scrapeComments": False,
                "scrapeReactions": False,
            },
        )
        if err:
            return {"target": target.handle_or_url, "platform": "linkedin", "status": "error", "error": err}

        normalized = []
        for item in items:
            post_url = (item.get("linkedinUrl") or item.get("url") or "").strip()
            pid = str(item.get("id") or item.get("urn") or "")
            if not post_url and pid:
                post_url = f"https://www.linkedin.com/feed/update/{pid}/"
            if not post_url:
                continue

            posted_raw = item.get("postedAt")
            if isinstance(posted_raw, dict):
                posted_raw = posted_raw.get("date") or posted_raw.get("postedAgoText")
            posted_at = _parse_ts(posted_raw if isinstance(posted_raw, str) else None)

            eng = item.get("engagement") if isinstance(item.get("engagement"), dict) else {}
            normalized.append(
                {
                    "post_url": post_url,
                    "short_code": pid or post_url.rstrip("/").split("/")[-1],
                    "caption": item.get("content") or item.get("text") or item.get("commentary") or "",
                    "likes": _opt_int(eng.get("likes"), eng.get("likesCount"), item.get("likesCount"), item.get("numLikes")),
                    "comments": _opt_int(eng.get("comments"), eng.get("commentsCount"), item.get("commentsCount"), item.get("numComments")),
                    "reposts": _opt_int(eng.get("reposts"), eng.get("repostsCount"), item.get("repostsCount")),
                    "views": None,
                    "posted_at": posted_at,
                }
            )
        return _save_posts_and_snapshot(db, target, normalized)
    except Exception as exc:
        db.rollback()
        return {"target": target.handle_or_url, "platform": "linkedin", "status": "error", "error": str(exc)}


def is_apify_blocked(db: Session) -> bool:
    row = db.query(AppSetting).filter(AppSetting.key == "apify_blocked").first()
    return bool(row and row.value == "true")


def set_apify_blocked(db: Session, blocked: bool) -> bool:
    row = db.query(AppSetting).filter(AppSetting.key == "apify_blocked").first()
    if not row:
        row = AppSetting(key="apify_blocked", value="true" if blocked else "false")
        db.add(row)
    else:
        row.value = "true" if blocked else "false"
        row.updated_at = datetime.now(timezone.utc)
    db.commit()
    return blocked


async def sync_social_target(db: Session, target: SocialTarget) -> dict:
    if is_apify_blocked(db):
        return {
            "target": target.handle_or_url,
            "platform": target.platform,
            "status": "blocked",
            "error": "Apify is LOCKED by Quota Block switch in UI (0 credits spent)",
        }
    if target.platform == "x":
        return await sync_x_target(db, target)
    if target.platform == "linkedin":
        return await sync_linkedin_target(db, target)
    if target.platform == "instagram":
        return await sync_instagram_target(db, target)
    return {
        "target": target.handle_or_url,
        "platform": target.platform,
        "status": "error",
        "error": f"Unsupported platform '{target.platform}'",
    }


async def sync_all_social_targets(db: Session) -> list[dict]:
    targets = db.query(SocialTarget).filter(SocialTarget.is_active.is_(True)).all()
    results = []
    for t in targets:
        results.append(await sync_social_target(db, t))
    return results


async def get_apify_quotas() -> dict:
    """Check monthly usage & remaining % for each configured Apify token (0 credits cost)."""
    if not APIFY_TOKENS:
        return {"configured": False, "tokens": [], "remaining_percent": 0, "used_percent": 0}

    tokens_info = []
    total_used = 0.0
    total_max = 0.0

    async with httpx.AsyncClient(timeout=15.0) as client:
        for idx, tok in enumerate(APIFY_TOKENS, start=1):
            label = f"Token #{idx} (…{tok[-4:]})" if len(tok) >= 4 else f"Token #{idx}"
            try:
                resp = await client.get(f"{APIFY_BASE}/users/me/limits", params={"token": tok})
                if resp.status_code != 200:
                    tokens_info.append({"label": label, "ok": False, "error": f"HTTP {resp.status_code}"})
                    continue
                data = (resp.json() or {}).get("data") or {}
                used = float((data.get("current") or {}).get("monthlyUsageUsd") or 0.0)
                max_usd = float((data.get("limits") or {}).get("maxMonthlyUsageUsd") or 0.0)
                rem = max(0.0, max_usd - used)
                used_pct = round((used / max_usd) * 100, 1) if max_usd > 0 else 0.0
                rem_pct = round(max(0.0, 100.0 - used_pct), 1) if max_usd > 0 else 0.0
                total_used += used
                total_max += max_usd
                tokens_info.append(
                    {
                        "label": label,
                        "ok": True,
                        "used_usd": round(used, 4),
                        "max_usd": round(max_usd, 2),
                        "remaining_usd": round(rem, 4),
                        "used_percent": used_pct,
                        "remaining_percent": rem_pct,
                    }
                )
            except Exception as exc:
                tokens_info.append({"label": label, "ok": False, "error": str(exc)})

    agg_used_pct = round((total_used / total_max) * 100, 1) if total_max > 0 else 0.0
    agg_rem_pct = round(max(0.0, 100.0 - agg_used_pct), 1) if total_max > 0 else 0.0
    return {
        "configured": True,
        "tokens": tokens_info,
        "total_used_usd": round(total_used, 4),
        "total_max_usd": round(total_max, 2),
        "used_percent": agg_used_pct,
        "remaining_percent": agg_rem_pct,
    }
