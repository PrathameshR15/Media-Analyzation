import re
from datetime import datetime, timedelta, timezone
import httpx
from sqlalchemy.orm import Session

from app.config import BUILDATHON_DAYS, MSTSCAN_API_BASE
from app.models import ContractDailySnapshot, ContractTxRecord, SmartContractTarget


def normalize_contract_address(raw: str) -> str:
    """Extract and validate a 0x... EVM contract address from raw input or explorer URL."""
    s = (raw or "").strip()
    m = re.search(r"(0x[a-fA-F0-9]{40})", s)
    if not m:
        raise ValueError("Provide a valid 0x... contract address or mstscan.com URL")
    return m.group(1).lower()


def compute_contract_score(
    is_verified: bool,
    tx_count: int,
    unique_callers: int,
    gas_spent: int,
    caller_gas_generated: int,
) -> int:
    """
    Balanced Smart Contract score:
    - +25 pts if verified on mstscan
    - +10 pts per unique caller
    - +2 pts per successful transaction
    - +1 pt per 100,000 gas (gas_spent + caller_gas_generated), capped at 500 pts
    """
    verified_pts = 25 if is_verified else 0
    gas_pts = min((max(0, int(gas_spent)) + max(0, int(caller_gas_generated))) // 100_000, 500)
    return verified_pts + (max(0, int(unique_callers)) * 10) + (max(0, int(tx_count)) * 2) + gas_pts


def _parse_ts(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _rebuild_contract_snapshots(db: Session, target: SmartContractTarget) -> None:
    now = datetime.now(timezone.utc)

    txs = (
        db.query(ContractTxRecord)
        .filter(ContractTxRecord.contract_id == target.id)
        .all()
    )

    by_date: dict[str, dict] = {}
    for tx in txs:
        d = tx.tx_date
        if d not in by_date:
            by_date[d] = {
                "tx_count": 0,
                "failed_tx_count": 0,
                "callers": set(),
                "gas_spent": 0,
                "caller_gas_generated": 0,
            }
        b = by_date[d]
        if tx.status == "ok":
            b["tx_count"] += 1
        else:
            b["failed_tx_count"] += 1
        b["callers"].add(tx.from_address)
        g = int(tx.gas_used or 0)
        b["gas_spent"] += g
        if tx.is_external_caller:
            b["caller_gas_generated"] += g

    for d, stats in by_date.items():
        u_count = len(stats["callers"])
        score = compute_contract_score(
            is_verified=bool(target.is_verified),
            tx_count=stats["tx_count"],
            unique_callers=u_count,
            gas_spent=stats["gas_spent"],
            caller_gas_generated=stats["caller_gas_generated"],
        )
        snap = (
            db.query(ContractDailySnapshot)
            .filter(
                ContractDailySnapshot.contract_id == target.id,
                ContractDailySnapshot.snapshot_date == d,
            )
            .first()
        )
        if not snap:
            snap = ContractDailySnapshot(
                contract_id=target.id,
                contract_address=target.contract_address,
                snapshot_date=d,
            )
            db.add(snap)
        snap.tx_count = stats["tx_count"]
        snap.failed_tx_count = stats["failed_tx_count"]
        snap.unique_callers = u_count
        snap.gas_spent = stats["gas_spent"]
        snap.caller_gas_generated = stats["caller_gas_generated"]
        snap.daily_score = score
        snap.updated_at = now

    db.commit()


async def sync_contract(db: Session, target: SmartContractTarget) -> dict:
    """Fetch contract metadata and 15-day transactions from Blockscout (testnet.mstscan.com)."""
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=BUILDATHON_DAYS)
    new_txs = 0

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            # 1. Contract metadata
            r_addr = await client.get(f"{MSTSCAN_API_BASE}/addresses/{target.contract_address}")
            if r_addr.status_code == 200:
                info = r_addr.json() or {}
                target.contract_name = info.get("name") or target.contract_name
                target.is_verified = bool(info.get("is_verified"))
                creator = info.get("creator_address_hash")
                if creator:
                    target.creator_address = creator.lower()

            # 2. Paginate all transactions from the first one (up to 20 pages = 1,000 txs)
            params = {}
            for _ in range(20):
                r_tx = await client.get(
                    f"{MSTSCAN_API_BASE}/addresses/{target.contract_address}/transactions",
                    params=params,
                )
                if r_tx.status_code != 200:
                    break
                data = r_tx.json() or {}
                items = data.get("items") or []
                if not items:
                    break

                for item in items:
                    tx_hash = item.get("hash")
                    ts = _parse_ts(item.get("timestamp"))
                    if not tx_hash or ts is None:
                        continue
                    exists = db.query(ContractTxRecord.id).filter(ContractTxRecord.tx_hash == tx_hash).first()
                    if exists:
                        continue

                    from_addr = ((item.get("from") or {}).get("hash") or "").lower()
                    to_addr = ((item.get("to") or {}).get("hash") or "").lower()
                    gas_used = int(item.get("gas_used") or 0)
                    fee_wei = str((item.get("fee") or {}).get("value") or "0")
                    val_wei = str(item.get("value") or "0")
                    status = "ok" if item.get("status") in ("ok", True, "1", 1) else "error"
                    is_ext = bool(target.creator_address and from_addr != target.creator_address)

                    db.add(
                        ContractTxRecord(
                            contract_id=target.id,
                            tx_hash=tx_hash,
                            from_address=from_addr or "0x0",
                            to_address=to_addr,
                            tx_date=ts.astimezone(timezone.utc).strftime("%Y-%m-%d"),
                            timestamp=ts,
                            status=status,
                            gas_used=gas_used,
                            fee_wei=fee_wei,
                            value_wei=val_wei,
                            is_external_caller=is_ext,
                        )
                    )
                    new_txs += 1

                next_params = data.get("next_page_params")
                if not next_params:
                    break
                params = next_params

        db.commit()
        _rebuild_contract_snapshots(db, target)
        target.last_synced_at = now
        db.commit()
        return {
            "contract": target.contract_address,
            "name": target.contract_name,
            "verified": target.is_verified,
            "status": "success",
            "new_txs": new_txs,
        }
    except Exception as exc:
        db.rollback()
        return {"contract": target.contract_address, "status": "error", "error": str(exc)}


async def sync_all_contracts(db: Session) -> list[dict]:
    targets = db.query(SmartContractTarget).filter(SmartContractTarget.is_active.is_(True)).all()
    results = []
    for t in targets:
        results.append(await sync_contract(db, t))
    return results
