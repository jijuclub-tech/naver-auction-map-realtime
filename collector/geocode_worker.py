#!/usr/bin/env python3
"""지오코딩 워커 골격: 주소 정규화 · 캐시 · 네이버 API · 실패 큐.

흐름:
  1. auction_items 중 좌표가 없거나 pending/failed 인 부동산 주소를 배치로 읽는다.
  2. 주소를 정규화한 뒤 geocode_cache 를 먼저 조회한다.
  3. 캐시 미스이면 네이버 클라우드 플랫폼 Geocoding API 를 호출한다.
  4. 성공 시 geocode_cache 와 auction_items(lat, lng, geom, coord_precision) 를 갱신한다.
  5. 실패 시 retry_count / last_error 를 올리고, --retry-failed 로 재시도한다.

환경 변수 (값은 환경에서만 읽고 코드에 하드코딩하지 않는다):
  DATABASE_URL
  NAVER_MAP_CLIENT_ID
  NAVER_MAP_CLIENT_SECRET

사용 예:
  python3 collector/geocode_worker.py --batch-size 50 --rate-limit-qps 5 --dry-run
  python3 collector/geocode_worker.py --retry-failed --max-retries 5 --batch-size 100
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from typing import Any, Iterator, Optional

LOG = logging.getLogger("geocode_worker")

NAVER_GEOCODE_URL = "https://naveropenapi.apigw.ntruss.com/map-geocode/v2/geocode"

# 괄호 주석, 동·호수, 층, 불필요한 공백
_PAREN_RE = re.compile(r"\([^)]*\)|\[[^\]]*\]|\{[^}]*\}")
_UNIT_RE = re.compile(
    r"\s*(?:"
    r"\d+\s*동|\d+\s*호|\d+\s*층|"
    r"제\s*\d+\s*호"
    r")\b"
)
_SPACE_RE = re.compile(r"\s+")


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="경매 물건 주소 지오코딩 워커")
    parser.add_argument("--batch-size", type=int, default=50, help="한 번에 처리할 건수")
    parser.add_argument("--retry-failed", action="store_true", help="실패 큐(status=failed)를 재시도")
    parser.add_argument("--max-retries", type=int, default=5, help="실패 재시도 상한")
    parser.add_argument("--rate-limit-qps", type=float, default=5.0, help="네이버 API 초당 호출 한도")
    parser.add_argument("--dry-run", action="store_true", help="API/DB 쓰기 없이 대상만 출력")
    parser.add_argument("--job-name", default="geocode_worker")
    return parser.parse_args(argv)


def normalize_address(address: Optional[str]) -> str:
    """지오코딩 캐시 키용 주소 정규화.

    - 괄호/대괄호 주석 제거
    - 동·호·층 등 상세 호수 제거 (건물 단위 좌표)
    - 연속 공백 정리
    """
    if not address:
        return ""
    text = str(address).strip()
    text = _PAREN_RE.sub(" ", text)
    text = _UNIT_RE.sub(" ", text)
    text = text.replace(",", " ")
    text = _SPACE_RE.sub(" ", text).strip()
    return text


def dong_level_fallback(address_norm: str) -> Optional[str]:
    """동 단위 폴백 주소. 번지·건물번호를 잘라 읍면동까지 남긴다.

    TODO: 실패 큐에서 exact 지오코딩이 max-retries 를 넘기면
          이 폴백으로 재시도하고 coord_precision='dong' 으로 저장한다.
    """
    if not address_norm:
        return None
    # 예: "서울특별시 강남구 역삼동 123-4" → "서울특별시 강남구 역삼동"
    match = re.match(r"^(.+?(?:동|읍|면|리|가))\b", address_norm)
    if match:
        return match.group(1).strip()
    return None


class RateLimiter:
    def __init__(self, qps: float) -> None:
        self.min_interval = 1.0 / qps if qps and qps > 0 else 0.0
        self._last = 0.0

    def wait(self) -> None:
        if self.min_interval <= 0:
            return
        now = time.monotonic()
        delta = now - self._last
        if delta < self.min_interval:
            time.sleep(self.min_interval - delta)
        self._last = time.monotonic()


def _import_driver():
    # TODO: 운영 DB 드라이버. psycopg(v3) 우선, 없으면 psycopg2.
    try:
        import psycopg  # type: ignore

        return psycopg
    except ImportError:
        pass
    try:
        import psycopg2  # type: ignore

        return psycopg2
    except ImportError as exc:
        raise RuntimeError(
            "PostgreSQL 드라이버가 없습니다. pip install 'psycopg[binary]' 또는 psycopg2-binary"
        ) from exc


@contextmanager
def db_connect(database_url: str) -> Iterator[Any]:
    driver = _import_driver()
    conn = driver.connect(database_url)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


SELECT_PENDING_SQL = """
SELECT id, address_raw, address_norm, coord_precision
FROM auction_items
WHERE is_real_estate = TRUE
  AND (geom IS NULL OR coord_precision IN ('pending', 'failed'))
  AND COALESCE(address_norm, address_raw) IS NOT NULL
ORDER BY id
LIMIT %(limit)s
"""

SELECT_FAILED_SQL = """
SELECT address_norm, retry_count, last_error
FROM geocode_cache
WHERE status = 'failed'
  AND retry_count < %(max_retries)s
ORDER BY retry_count ASC, updated_at ASC
LIMIT %(limit)s
"""

SELECT_CACHE_SQL = """
SELECT address_norm, lat, lng, status, coord_precision, retry_count
FROM geocode_cache
WHERE address_norm = %(address_norm)s
"""

UPSERT_CACHE_OK_SQL = """
INSERT INTO geocode_cache (
    address_norm, lat, lng, geom, provider, coord_precision, status, retry_count, last_error, updated_at
) VALUES (
    %(address_norm)s, %(lat)s, %(lng)s,
    ST_SetSRID(ST_MakePoint(%(lng)s, %(lat)s), 4326),
    'naver', %(coord_precision)s, 'ok', 0, NULL, NOW()
)
ON CONFLICT (address_norm) DO UPDATE SET
    lat = EXCLUDED.lat,
    lng = EXCLUDED.lng,
    geom = EXCLUDED.geom,
    provider = EXCLUDED.provider,
    coord_precision = EXCLUDED.coord_precision,
    status = 'ok',
    last_error = NULL,
    updated_at = NOW()
"""

UPSERT_CACHE_FAIL_SQL = """
INSERT INTO geocode_cache (
    address_norm, provider, coord_precision, status, retry_count, last_error, updated_at
) VALUES (
    %(address_norm)s, 'naver', 'failed', 'failed', 1, %(last_error)s, NOW()
)
ON CONFLICT (address_norm) DO UPDATE SET
    status = 'failed',
    coord_precision = 'failed',
    retry_count = geocode_cache.retry_count + 1,
    last_error = EXCLUDED.last_error,
    updated_at = NOW()
"""

UPDATE_ITEM_OK_SQL = """
UPDATE auction_items
SET address_norm = %(address_norm)s,
    lat = %(lat)s,
    lng = %(lng)s,
    geom = ST_SetSRID(ST_MakePoint(%(lng)s, %(lat)s), 4326),
    coord_precision = %(coord_precision)s,
    updated_at = NOW()
WHERE id = %(id)s
   OR address_norm = %(address_norm)s
"""

UPDATE_ITEM_FAIL_SQL = """
UPDATE auction_items
SET address_norm = %(address_norm)s,
    coord_precision = 'failed',
    updated_at = NOW()
WHERE id = %(id)s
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


def call_naver_geocode(address: str, client_id: str, client_secret: str) -> dict[str, Any]:
    """네이버 클라우드 플랫폼 Geocoding API 호출.

    성공 시 {"lat": float, "lng": float, "raw": ...}
    실패 시 RuntimeError.
    """
    query = urllib.parse.urlencode({"query": address})
    req = urllib.request.Request(
        f"{NAVER_GEOCODE_URL}?{query}",
        headers={
            "X-NCP-APIGW-API-KEY-ID": client_id,
            "X-NCP-APIGW-API-KEY": client_secret,
            "Accept": "application/json",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")[:500]
        raise RuntimeError(f"Naver HTTP {exc.code}: {body}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Naver 연결 실패: {exc}") from exc

    addresses = payload.get("addresses") or []
    if not addresses:
        raise RuntimeError(f"검색 결과 없음: {address}")
    first = addresses[0]
    # 네이버는 x=경도, y=위도 문자열을 반환한다.
    lng = float(first["x"])
    lat = float(first["y"])
    return {"lat": lat, "lng": lng, "raw": first}


def apply_coords(cur: Any, item_id: Optional[int], address_norm: str, lat: float, lng: float, precision: str) -> None:
    params = {
        "id": item_id,
        "address_norm": address_norm,
        "lat": lat,
        "lng": lng,
        "coord_precision": precision,
    }
    cur.execute(UPSERT_CACHE_OK_SQL, params)
    if item_id is not None:
        cur.execute(UPDATE_ITEM_OK_SQL, params)
    else:
        cur.execute(
            """
            UPDATE auction_items
            SET lat = %(lat)s, lng = %(lng)s,
                geom = ST_SetSRID(ST_MakePoint(%(lng)s, %(lat)s), 4326),
                coord_precision = %(coord_precision)s,
                updated_at = NOW()
            WHERE address_norm = %(address_norm)s
            """,
            params,
        )


def mark_failure(cur: Any, item_id: Optional[int], address_norm: str, error: str) -> None:
    cur.execute(UPSERT_CACHE_FAIL_SQL, {"address_norm": address_norm, "last_error": error[:2000]})
    if item_id is not None:
        cur.execute(UPDATE_ITEM_FAIL_SQL, {"id": item_id, "address_norm": address_norm})


def process_one(
    cur: Any,
    *,
    item_id: Optional[int],
    address_raw: Optional[str],
    address_norm_in: Optional[str],
    client_id: str,
    client_secret: str,
    limiter: RateLimiter,
    dry_run: bool,
    max_retries: int,
) -> str:
    """단건 처리. 반환: ok / cache / failed / skipped."""
    address_norm = normalize_address(address_norm_in or address_raw)
    if not address_norm:
        return "skipped"

    if dry_run:
        LOG.info("[dry-run] id=%s norm=%s", item_id, address_norm)
        return "ok"

    cur.execute(SELECT_CACHE_SQL, {"address_norm": address_norm})
    cached = cur.fetchone()
    if cached and cached[3] == "ok" and cached[1] is not None and cached[2] is not None:
        apply_coords(cur, item_id, address_norm, float(cached[1]), float(cached[2]), cached[4] or "exact")
        return "cache"
    if cached and cached[3] == "failed" and int(cached[5] or 0) >= max_retries:
        # TODO: max-retries 초과 시 dong_level_fallback() 으로 동 단위 좌표를 시도한다.
        fallback = dong_level_fallback(address_norm)
        if fallback and fallback != address_norm:
            LOG.info("동 단위 폴백 TODO: %s → %s", address_norm, fallback)
        return "skipped"

    limiter.wait()
    try:
        result = call_naver_geocode(address_norm, client_id, client_secret)
    except Exception as exc:
        LOG.warning("지오코딩 실패 %s: %s", address_norm, exc)
        mark_failure(cur, item_id, address_norm, str(exc))
        return "failed"

    apply_coords(cur, item_id, address_norm, result["lat"], result["lng"], "exact")
    return "ok"


def run(args: argparse.Namespace) -> dict[str, int]:
    stats = {"ok": 0, "cache": 0, "failed": 0, "skipped": 0}
    database_url = os.environ.get("DATABASE_URL")
    client_id = os.environ.get("NAVER_MAP_CLIENT_ID", "")
    client_secret = os.environ.get("NAVER_MAP_CLIENT_SECRET", "")

    if args.dry_run:
        LOG.info(
            "[dry-run] batch_size=%s retry_failed=%s max_retries=%s qps=%s",
            args.batch_size,
            args.retry_failed,
            args.max_retries,
            args.rate_limit_qps,
        )
        sample = normalize_address("서울특별시 강남구 역삼동 123-4 (역삼빌딩) 101동 202호")
        LOG.info("[dry-run] normalize sample → %s", sample)
        LOG.info("[dry-run] dong fallback → %s", dong_level_fallback(sample))
        return stats

    if not database_url:
        raise RuntimeError("DATABASE_URL 환경 변수가 필요합니다.")
    if not client_id or not client_secret:
        raise RuntimeError("NAVER_MAP_CLIENT_ID / NAVER_MAP_CLIENT_SECRET 환경 변수가 필요합니다.")

    limiter = RateLimiter(args.rate_limit_qps)

    with db_connect(database_url) as conn:
        cur = conn.cursor()
        cur.execute(SYNC_START_SQL, {"job_name": args.job_name})
        run_id = cur.fetchone()[0]
        try:
            if args.retry_failed:
                cur.execute(
                    SELECT_FAILED_SQL,
                    {"max_retries": args.max_retries, "limit": args.batch_size},
                )
                rows = cur.fetchall()
                targets = [(None, None, row[0]) for row in rows]
            else:
                cur.execute(SELECT_PENDING_SQL, {"limit": args.batch_size})
                rows = cur.fetchall()
                targets = [(row[0], row[1], row[2]) for row in rows]

            for item_id, address_raw, address_norm in targets:
                outcome = process_one(
                    cur,
                    item_id=item_id,
                    address_raw=address_raw,
                    address_norm_in=address_norm,
                    client_id=client_id,
                    client_secret=client_secret,
                    limiter=limiter,
                    dry_run=False,
                    max_retries=args.max_retries,
                )
                stats[outcome] = stats.get(outcome, 0) + 1

            cur.execute(
                SYNC_FINISH_SQL,
                {
                    "id": run_id,
                    "status": "success",
                    "inserted_count": stats["ok"],
                    "updated_count": stats["cache"],
                    "skipped_count": stats["skipped"] + stats["failed"],
                    "error_message": None,
                },
            )
        except Exception as exc:
            cur.execute(
                SYNC_FINISH_SQL,
                {
                    "id": run_id,
                    "status": "failed",
                    "inserted_count": stats["ok"],
                    "updated_count": stats["cache"],
                    "skipped_count": stats["skipped"] + stats["failed"],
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
    try:
        stats = run(args)
    except Exception:
        LOG.exception("지오코딩 워커 실패")
        return 1
    LOG.info(
        "완료 ok=%d cache=%d failed=%d skipped=%d",
        stats["ok"],
        stats["cache"],
        stats["failed"],
        stats["skipped"],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
