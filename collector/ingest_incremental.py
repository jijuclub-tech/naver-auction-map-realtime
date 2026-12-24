#!/usr/bin/env python3
"""증분 수집 골격: 해시 비교 Upsert + 이력 적재.

정규화된 경매 레코드(CSV/JSON)를 읽어 payload_hash를 계산하고,
복합 유일키 (source, court_code, case_number, item_number) 기준으로
멱등 Upsert 한다. 해시가 바뀐 행만 UPDATE 하고 auction_item_history에 적재한다.

환경 변수:
  DATABASE_URL  PostgreSQL 접속 문자열 (예: postgresql://user@host:5432/auction)
                값은 환경에서만 읽고 코드에 하드코딩하지 않는다.

사용 예:
  python3 collector/ingest_incremental.py --input data/normalized.json --source court --stage incremental --dry-run
  python3 collector/ingest_incremental.py --input data/same_day.csv --source court --stage same_day_vendor
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import sys
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any, Iterable, Iterator, Optional

LOG = logging.getLogger("ingest_incremental")

HASH_FIELDS = (
    "status",
    "auction_date",
    "min_bid",
    "winning_bid",
    "fail_count",
    "address_norm",
)

# 지도 대상에서 제외할 비부동산 유형 (자동차·중기·선박·항공기)
NON_REAL_ESTATE_TYPES = {
    "자동차",
    "중기",
    "건설기계",
    "선박",
    "항공기",
    "차량",
    "오토바이",
}

VALID_STATUSES = {"진행", "예정", "낙찰", "유찰", "취소", "취하", "변경", "정지"}
VALID_STAGES = {"incremental", "same_day_vendor", "court_official"}

# result_stage 우선순위: 법원 공식 결과가 당일 벤더 속보를 덮어쓴다.
STAGE_RANK = {
    None: 0,
    "incremental": 0,
    "same_day_vendor": 1,
    "court_official": 2,
}


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="경매 물건 증분 Upsert 수집기")
    parser.add_argument("--input", required=True, help="정규화 CSV 또는 JSON 경로")
    parser.add_argument("--source", required=True, help="데이터 소스 식별자 (court, onbid 등)")
    parser.add_argument(
        "--stage",
        default="incremental",
        choices=sorted(VALID_STAGES),
        help="반영 단계: incremental / same_day_vendor / court_official",
    )
    parser.add_argument("--dry-run", action="store_true", help="DB에 쓰지 않고 건수만 출력")
    parser.add_argument("--job-name", default=None, help="sync_runs.job_name (기본: ingest_<stage>)")
    return parser.parse_args(argv)


def compute_payload_hash(record: dict[str, Any]) -> str:
    """변경 감지용 SHA-256. 필드 순서는 HASH_FIELDS로 고정."""
    parts = []
    for field in HASH_FIELDS:
        value = record.get(field)
        if value is None:
            parts.append("")
        elif isinstance(value, (date, datetime)):
            parts.append(value.isoformat())
        else:
            parts.append(str(value).strip())
    canonical = "|".join(parts)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def is_real_estate(record: dict[str, Any]) -> bool:
    """비부동산이면 False. 명시 플래그가 있으면 우선한다."""
    flag = record.get("is_real_estate")
    if isinstance(flag, bool):
        return flag
    if isinstance(flag, str) and flag.strip().lower() in {"false", "0", "n", "no"}:
        return False
    property_type = str(record.get("property_type") or "").strip()
    return property_type not in NON_REAL_ESTATE_TYPES


def _parse_date(value: Any) -> Optional[str]:
    if value in (None, ""):
        return None
    text = str(value).strip()
    if "T" in text:
        text = text.split("T", 1)[0]
    return text[:10]


def _parse_int(value: Any) -> Optional[int]:
    if value in (None, ""):
        return None
    return int(str(value).replace(",", "").strip())


def normalize_record(raw: dict[str, Any], source: str, stage: str) -> dict[str, Any]:
    """입력 레코드를 DB 컬럼 형태로 맞춘다. 소스별 파서 훅은 TODO."""
    # TODO: 법원경매/온비드 원본 스키마 → 이 정규화 형태로 변환하는 소스 파서를 연결한다.
    record = {
        "source": str(raw.get("source") or source).strip(),
        "court_code": str(raw.get("court_code") or "").strip(),
        "court_name": (raw.get("court_name") or raw.get("court") or None),
        "case_number": str(raw.get("case_number") or "").strip(),
        "item_number": str(raw.get("item_number") or "1").strip(),
        "status": str(raw.get("status") or "").strip(),
        "property_type": (str(raw.get("property_type")).strip() if raw.get("property_type") else None),
        "address_raw": raw.get("address_raw") or raw.get("address"),
        "address_norm": raw.get("address_norm") or raw.get("address_raw") or raw.get("address"),
        "appraisal_value": _parse_int(raw.get("appraisal_value")),
        "min_bid": _parse_int(raw.get("min_bid")),
        "winning_bid": _parse_int(raw.get("winning_bid")),
        "bidder_count": _parse_int(raw.get("bidder_count")),
        "auction_date": _parse_date(raw.get("auction_date")),
        "winning_date": _parse_date(raw.get("winning_date")),
        "fail_count": _parse_int(raw.get("fail_count")) or 0,
        "result_stage": None if stage == "incremental" else stage,
    }
    record["is_real_estate"] = is_real_estate({**raw, **record})
    if record["address_norm"]:
        record["address_norm"] = " ".join(str(record["address_norm"]).split())
    record["payload_hash"] = compute_payload_hash(record)
    return record


def load_records(path: str) -> list[dict[str, Any]]:
    """CSV 또는 JSON(배열 / {items: [...]})을 읽는다."""
    # TODO: 대용량 피드는 스트리밍 파서로 교체한다.
    lower = path.lower()
    if lower.endswith(".json"):
        with open(path, encoding="utf-8") as fh:
            payload = json.load(fh)
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict) and isinstance(payload.get("items"), list):
            return payload["items"]
        raise ValueError("JSON은 배열이거나 {\"items\": [...]} 형태여야 합니다.")
    if lower.endswith(".csv"):
        with open(path, encoding="utf-8-sig", newline="") as fh:
            return list(csv.DictReader(fh))
    raise ValueError(f"지원하지 않는 입력 형식: {path} (csv/json)")


def should_apply_update(existing_stage: Optional[str], incoming_stage: str) -> bool:
    """court_official vs same_day_vendor 조정.

    - 법원 공식 결과는 항상 반영 가능
    - 당일 속보는 이미 court_official 인 행의 낙찰 결과를 덮어쓰지 않음
    - incremental 은 해시가 바뀌면 반영하되, 공식 결과 단계는 유지
    """
    if incoming_stage == "court_official":
        return True
    if incoming_stage == "same_day_vendor" and existing_stage == "court_official":
        return False
    return True


# ---------------------------------------------------------------------------
# DB 드라이버 훅
# TODO: 운영에서는 psycopg (v3) 또는 psycopg2 로 교체한다.
#       연결 풀이 필요하면 psycopg_pool.ConnectionPool 을 사용한다.
# ---------------------------------------------------------------------------
def _import_driver():
    try:
        import psycopg  # type: ignore

        return "psycopg", psycopg
    except ImportError:
        pass
    try:
        import psycopg2  # type: ignore

        return "psycopg2", psycopg2
    except ImportError as exc:
        raise RuntimeError(
            "PostgreSQL 드라이버가 없습니다. pip install 'psycopg[binary]' 또는 psycopg2-binary"
        ) from exc


@contextmanager
def db_connect(database_url: str) -> Iterator[Any]:
    driver_name, driver = _import_driver()
    conn = driver.connect(database_url)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    _ = driver_name  # driver-specific cursor factories can branch here later


def _cursor(conn: Any):
    return conn.cursor()


UPSERT_SQL = """
INSERT INTO auction_items (
    source, court_code, court_name, case_number, item_number,
    status, is_real_estate, property_type,
    address_raw, address_norm, coord_precision,
    appraisal_value, min_bid, winning_bid, bidder_count,
    auction_date, winning_date, fail_count,
    payload_hash, result_stage
) VALUES (
    %(source)s, %(court_code)s, %(court_name)s, %(case_number)s, %(item_number)s,
    %(status)s, %(is_real_estate)s, %(property_type)s,
    %(address_raw)s, %(address_norm)s, 'pending',
    %(appraisal_value)s, %(min_bid)s, %(winning_bid)s, %(bidder_count)s,
    %(auction_date)s, %(winning_date)s, %(fail_count)s,
    %(payload_hash)s, %(result_stage)s
)
ON CONFLICT (source, court_code, case_number, item_number) DO UPDATE SET
    court_name      = EXCLUDED.court_name,
    status          = EXCLUDED.status,
    is_real_estate  = EXCLUDED.is_real_estate,
    property_type   = EXCLUDED.property_type,
    address_raw     = EXCLUDED.address_raw,
    address_norm    = EXCLUDED.address_norm,
    appraisal_value = EXCLUDED.appraisal_value,
    min_bid         = EXCLUDED.min_bid,
    winning_bid     = EXCLUDED.winning_bid,
    bidder_count    = EXCLUDED.bidder_count,
    auction_date    = EXCLUDED.auction_date,
    winning_date    = EXCLUDED.winning_date,
    fail_count      = EXCLUDED.fail_count,
    payload_hash    = EXCLUDED.payload_hash,
    result_stage    = COALESCE(EXCLUDED.result_stage, auction_items.result_stage),
    -- 주소가 바뀌면 좌표를 다시 잡도록 pending 으로 되돌린다.
    coord_precision = CASE
        WHEN auction_items.address_norm IS DISTINCT FROM EXCLUDED.address_norm THEN 'pending'
        ELSE auction_items.coord_precision
    END,
    lat = CASE
        WHEN auction_items.address_norm IS DISTINCT FROM EXCLUDED.address_norm THEN NULL
        ELSE auction_items.lat
    END,
    lng = CASE
        WHEN auction_items.address_norm IS DISTINCT FROM EXCLUDED.address_norm THEN NULL
        ELSE auction_items.lng
    END,
    geom = CASE
        WHEN auction_items.address_norm IS DISTINCT FROM EXCLUDED.address_norm THEN NULL
        ELSE auction_items.geom
    END,
    updated_at      = NOW()
WHERE auction_items.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash
  AND (
        EXCLUDED.result_stage = 'court_official'
        OR auction_items.result_stage IS DISTINCT FROM 'court_official'
        OR EXCLUDED.result_stage IS NULL
      )
RETURNING id, (xmax = 0) AS inserted;
"""
# xmax = 0 이면 INSERT, 아니면 UPDATE. PostgreSQL 전용 관용구.

SELECT_EXISTING_SQL = """
SELECT id, status, min_bid, winning_bid, auction_date, payload_hash, result_stage
FROM auction_items
WHERE source = %(source)s
  AND court_code = %(court_code)s
  AND case_number = %(case_number)s
  AND item_number = %(item_number)s
"""

HISTORY_SQL = """
INSERT INTO auction_item_history (
    item_id, changed_fields,
    prev_status, new_status,
    prev_min_bid, new_min_bid,
    prev_winning_bid, new_winning_bid,
    prev_auction_date, new_auction_date,
    payload_hash
) VALUES (
    %(item_id)s, %(changed_fields)s::jsonb,
    %(prev_status)s, %(new_status)s,
    %(prev_min_bid)s, %(new_min_bid)s,
    %(prev_winning_bid)s, %(new_winning_bid)s,
    %(prev_auction_date)s, %(new_auction_date)s,
    %(payload_hash)s
)
"""

SYNC_START_SQL = """
INSERT INTO sync_runs (job_name, started_at, status)
VALUES (%(job_name)s, NOW(), 'running')
RETURNING id
"""

SYNC_FINISH_SQL = """
UPDATE sync_runs
SET finished_at = NOW(),
    status = %(status)s,
    inserted_count = %(inserted_count)s,
    updated_count = %(updated_count)s,
    skipped_count = %(skipped_count)s,
    error_message = %(error_message)s
WHERE id = %(id)s
"""


def _changed_fields(prev: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    watched = ("status", "min_bid", "winning_bid", "auction_date", "fail_count", "address_norm")
    diff = {}
    for key in watched:
        if prev.get(key) != new.get(key):
            diff[key] = {"prev": prev.get(key), "new": new.get(key)}
    return diff


def ingest(
    records: Iterable[dict[str, Any]],
    *,
    source: str,
    stage: str,
    dry_run: bool,
    job_name: str,
    database_url: Optional[str],
) -> dict[str, int]:
    stats = {"inserted": 0, "updated": 0, "skipped": 0, "history": 0}
    prepared: list[dict[str, Any]] = []

    for raw in records:
        rec = normalize_record(raw, source=source, stage=stage)
        if not rec["court_code"] or not rec["case_number"]:
            LOG.warning("필수 키 누락으로 건너뜀: %s", raw)
            stats["skipped"] += 1
            continue
        if rec["status"] not in VALID_STATUSES:
            LOG.warning("알 수 없는 status=%s case=%s — 건너뜀", rec["status"], rec["case_number"])
            stats["skipped"] += 1
            continue
        if not rec["is_real_estate"]:
            # 비부동산은 지도 대상이 아니므로 기본 스킵. 보관이 필요하면 플래그만 세우고 적재하도록 바꾼다.
            LOG.debug("비부동산 스킵: %s %s", rec["property_type"], rec["case_number"])
            stats["skipped"] += 1
            continue
        prepared.append(rec)

    if dry_run:
        LOG.info("[dry-run] 적재 후보 %d건, 스킵 %d건", len(prepared), stats["skipped"])
        for rec in prepared[:5]:
            LOG.info(
                "  sample %s/%s/%s hash=%s stage=%s",
                rec["court_code"],
                rec["case_number"],
                rec["item_number"],
                rec["payload_hash"][:12],
                rec["result_stage"],
            )
        stats["skipped"] += 0
        stats["inserted"] = len(prepared)  # dry-run 에서는 후보 수를 inserted 로 보고
        return stats

    if not database_url:
        raise RuntimeError("DATABASE_URL 환경 변수가 필요합니다.")

    with db_connect(database_url) as conn:
        cur = _cursor(conn)
        cur.execute(SYNC_START_SQL, {"job_name": job_name})
        run_id = cur.fetchone()[0]
        try:
            for rec in prepared:
                cur.execute(SELECT_EXISTING_SQL, rec)
                existing = cur.fetchone()
                existing_row = None
                if existing:
                    existing_row = {
                        "id": existing[0],
                        "status": existing[1],
                        "min_bid": existing[2],
                        "winning_bid": existing[3],
                        "auction_date": existing[4].isoformat() if existing[4] else None,
                        "payload_hash": existing[5],
                        "result_stage": existing[6],
                    }
                    if existing_row["payload_hash"] == rec["payload_hash"]:
                        stats["skipped"] += 1
                        continue
                    if not should_apply_update(existing_row["result_stage"], stage):
                        LOG.info(
                            "공식 결과 유지: %s %s (incoming=%s)",
                            rec["case_number"],
                            rec["item_number"],
                            stage,
                        )
                        stats["skipped"] += 1
                        continue

                cur.execute(UPSERT_SQL, rec)
                returned = cur.fetchone()
                if not returned:
                    # WHERE 절에 걸려 UPDATE 되지 않음 (해시 동일 또는 단계 보호)
                    stats["skipped"] += 1
                    continue
                item_id, inserted = returned
                if inserted:
                    stats["inserted"] += 1
                else:
                    stats["updated"] += 1
                    if existing_row:
                        diff = _changed_fields(existing_row, rec)
                        cur.execute(
                            HISTORY_SQL,
                            {
                                "item_id": item_id,
                                "changed_fields": json.dumps(diff, ensure_ascii=False, default=str),
                                "prev_status": existing_row["status"],
                                "new_status": rec["status"],
                                "prev_min_bid": existing_row["min_bid"],
                                "new_min_bid": rec["min_bid"],
                                "prev_winning_bid": existing_row["winning_bid"],
                                "new_winning_bid": rec["winning_bid"],
                                "prev_auction_date": existing_row["auction_date"],
                                "new_auction_date": rec["auction_date"],
                                "payload_hash": rec["payload_hash"],
                            },
                        )
                        stats["history"] += 1

            cur.execute(
                SYNC_FINISH_SQL,
                {
                    "id": run_id,
                    "status": "success",
                    "inserted_count": stats["inserted"],
                    "updated_count": stats["updated"],
                    "skipped_count": stats["skipped"],
                    "error_message": None,
                },
            )
        except Exception as exc:
            cur.execute(
                SYNC_FINISH_SQL,
                {
                    "id": run_id,
                    "status": "failed",
                    "inserted_count": stats["inserted"],
                    "updated_count": stats["updated"],
                    "skipped_count": stats["skipped"],
                    "error_message": str(exc)[:2000],
                },
            )
            raise
        finally:
            cur.close()

    return stats


def main(argv: Optional[list[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    job_name = args.job_name or f"ingest_{args.stage}"
    database_url = os.environ.get("DATABASE_URL")

    records = load_records(args.input)
    LOG.info("입력 %d건 source=%s stage=%s dry_run=%s", len(records), args.source, args.stage, args.dry_run)

    try:
        stats = ingest(
            records,
            source=args.source,
            stage=args.stage,
            dry_run=args.dry_run,
            job_name=job_name,
            database_url=database_url,
        )
    except Exception:
        LOG.exception("증분 수집 실패")
        return 1

    LOG.info(
        "완료 inserted=%d updated=%d skipped=%d history=%d",
        stats["inserted"],
        stats["updated"],
        stats["skipped"],
        stats["history"],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
