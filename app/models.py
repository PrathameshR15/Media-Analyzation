from datetime import datetime, timezone
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from app.database import Base


def utcnow():
    return datetime.now(timezone.utc)


class TrackedRepo(Base):
    __tablename__ = "tracked_repos"

    id = Column(Integer, primary_key=True, index=True)
    owner = Column(String(120), nullable=False)
    repo_name = Column(String(120), nullable=False)
    full_name = Column(String(255), unique=True, index=True, nullable=False)
    repo_url = Column(String(500), nullable=False)
    is_active = Column(Boolean, default=True)
    last_synced_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), default=utcnow)


class Participant(Base):
    __tablename__ = "participants"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String(150), nullable=True)
    github_username = Column(String(120), unique=True, index=True, nullable=False)
    github_url = Column(String(500), nullable=False)
    created_at = Column(DateTime(timezone=True), default=utcnow)


class CommitRecord(Base):
    __tablename__ = "commit_records"

    id = Column(Integer, primary_key=True, index=True)
    repo_id = Column(Integer, ForeignKey("tracked_repos.id"), nullable=False, index=True)
    sha = Column(String(64), unique=True, index=True, nullable=False)
    github_username = Column(String(120), index=True, nullable=False)
    commit_date = Column(String(10), index=True, nullable=False)  # YYYY-MM-DD (UTC)
    committed_at = Column(DateTime(timezone=True), nullable=False)
    message = Column(Text, nullable=True)
    additions = Column(Integer, default=0)
    deletions = Column(Integer, default=0)
    total_changes = Column(Integer, default=0)
    files_changed = Column(Integer, default=0)
    is_merge = Column(Boolean, default=False)
    created_at = Column(DateTime(timezone=True), default=utcnow)


class PullRequestRecord(Base):
    __tablename__ = "pull_request_records"
    __table_args__ = (UniqueConstraint("repo_id", "pr_number", name="uq_repo_pr"),)

    id = Column(Integer, primary_key=True, index=True)
    repo_id = Column(Integer, ForeignKey("tracked_repos.id"), nullable=False, index=True)
    pr_number = Column(Integer, nullable=False)
    github_username = Column(String(120), index=True, nullable=False)
    title = Column(String(500), nullable=True)
    state = Column(String(30), nullable=False)
    is_merged = Column(Boolean, default=False)
    created_date = Column(String(10), index=True, nullable=False)  # YYYY-MM-DD
    merged_date = Column(String(10), index=True, nullable=True)   # YYYY-MM-DD
    created_at = Column(DateTime(timezone=True), nullable=False)
    merged_at = Column(DateTime(timezone=True), nullable=True)


class DailySnapshot(Base):
    __tablename__ = "daily_snapshots"
    __table_args__ = (UniqueConstraint("github_username", "snapshot_date", name="uq_user_date"),)

    id = Column(Integer, primary_key=True, index=True)
    github_username = Column(String(120), index=True, nullable=False)
    snapshot_date = Column(String(10), index=True, nullable=False)  # YYYY-MM-DD
    commits_count = Column(Integer, default=0)
    additions = Column(Integer, default=0)
    deletions = Column(Integer, default=0)
    total_changes = Column(Integer, default=0)
    files_changed = Column(Integer, default=0)
    prs_opened = Column(Integer, default=0)
    prs_merged = Column(Integer, default=0)
    daily_score = Column(Integer, default=0)
    updated_at = Column(DateTime(timezone=True), default=utcnow)


class SyncLog(Base):
    __tablename__ = "sync_logs"

    id = Column(Integer, primary_key=True, index=True)
    repo_full_name = Column(String(255), nullable=False)
    status = Column(String(30), nullable=False)  # success | error
    commits_fetched = Column(Integer, default=0)
    prs_fetched = Column(Integer, default=0)
    error_message = Column(Text, nullable=True)
    synced_at = Column(DateTime(timezone=True), default=utcnow)


class SocialTarget(Base):
    __tablename__ = "social_targets"

    id = Column(Integer, primary_key=True, index=True)
    participant_name = Column(String(150), nullable=True)
    platform = Column(String(30), default="instagram", nullable=False)
    handle_or_url = Column(String(500), unique=True, index=True, nullable=False)
    is_active = Column(Boolean, default=True)
    last_synced_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), default=utcnow)


class SocialPostRecord(Base):
    __tablename__ = "social_post_records"

    id = Column(Integer, primary_key=True, index=True)
    target_id = Column(Integer, ForeignKey("social_targets.id"), nullable=False, index=True)
    post_url = Column(String(500), unique=True, index=True, nullable=False)
    short_code = Column(String(120), nullable=True)
    caption = Column(Text, nullable=True)
    likes_count = Column(Integer, nullable=True, default=None)
    comments_count = Column(Integer, nullable=True, default=None)
    reposts_count = Column(Integer, nullable=True, default=None)
    views_count = Column(Integer, nullable=True, default=None)
    posted_at = Column(DateTime(timezone=True), nullable=True)
    posted_date = Column(String(10), index=True, nullable=True)
    updated_at = Column(DateTime(timezone=True), default=utcnow)


class SocialPostDailySnapshot(Base):
    __tablename__ = "social_post_daily_snapshots"
    __table_args__ = (UniqueConstraint("post_id", "snapshot_date", name="uq_social_post_date"),)

    id = Column(Integer, primary_key=True, index=True)
    target_id = Column(Integer, ForeignKey("social_targets.id"), nullable=False, index=True)
    post_id = Column(Integer, ForeignKey("social_post_records.id"), nullable=False, index=True)
    snapshot_date = Column(String(10), index=True, nullable=False)
    post_score = Column(Integer, default=0, nullable=False)
    updated_at = Column(DateTime(timezone=True), default=utcnow)


class SocialDailySnapshot(Base):
    __tablename__ = "social_daily_snapshots"
    __table_args__ = (UniqueConstraint("target_id", "snapshot_date", name="uq_social_target_date"),)

    id = Column(Integer, primary_key=True, index=True)
    target_id = Column(Integer, ForeignKey("social_targets.id"), nullable=False, index=True)
    handle_or_url = Column(String(500), nullable=False)
    platform = Column(String(30), default="instagram", nullable=False)
    snapshot_date = Column(String(10), index=True, nullable=False)
    posts_count = Column(Integer, default=0)
    total_likes = Column(Integer, default=0)
    total_comments = Column(Integer, default=0)
    total_reposts = Column(Integer, default=0)
    total_views = Column(Integer, default=0)
    engagement_score = Column(Integer, default=0)
    daily_gain = Column(Integer, default=0)
    updated_at = Column(DateTime(timezone=True), default=utcnow)


class AppSetting(Base):
    __tablename__ = "app_settings"

    key = Column(String(100), primary_key=True)
    value = Column(String(200), nullable=False)
    updated_at = Column(DateTime(timezone=True), default=utcnow)


class SmartContractTarget(Base):
    __tablename__ = "smart_contract_targets"

    id = Column(Integer, primary_key=True, index=True)
    participant_name = Column(String(150), nullable=True)
    contract_address = Column(String(64), unique=True, index=True, nullable=False)
    contract_name = Column(String(200), nullable=True)
    creator_address = Column(String(64), nullable=True)
    is_verified = Column(Boolean, default=False)
    is_active = Column(Boolean, default=True)
    last_synced_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), default=utcnow)


class ContractTxRecord(Base):
    __tablename__ = "contract_tx_records"

    id = Column(Integer, primary_key=True, index=True)
    contract_id = Column(Integer, ForeignKey("smart_contract_targets.id"), nullable=False, index=True)
    tx_hash = Column(String(100), unique=True, index=True, nullable=False)
    from_address = Column(String(64), index=True, nullable=False)
    to_address = Column(String(64), nullable=True)
    tx_date = Column(String(10), index=True, nullable=False)
    timestamp = Column(DateTime(timezone=True), nullable=False)
    status = Column(String(20), default="ok")
    gas_used = Column(Integer, default=0)
    fee_wei = Column(String(80), default="0")
    value_wei = Column(String(80), default="0")
    is_external_caller = Column(Boolean, default=True)
    created_at = Column(DateTime(timezone=True), default=utcnow)


class ContractDailySnapshot(Base):
    __tablename__ = "contract_daily_snapshots"
    __table_args__ = (UniqueConstraint("contract_id", "snapshot_date", name="uq_contract_date"),)

    id = Column(Integer, primary_key=True, index=True)
    contract_id = Column(Integer, ForeignKey("smart_contract_targets.id"), nullable=False, index=True)
    contract_address = Column(String(64), nullable=False)
    snapshot_date = Column(String(10), index=True, nullable=False)
    tx_count = Column(Integer, default=0)
    failed_tx_count = Column(Integer, default=0)
    unique_callers = Column(Integer, default=0)
    gas_spent = Column(Integer, default=0)
    caller_gas_generated = Column(Integer, default=0)
    daily_score = Column(Integer, default=0)
    updated_at = Column(DateTime(timezone=True), default=utcnow)
