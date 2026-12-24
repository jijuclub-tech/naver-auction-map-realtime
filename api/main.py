#!/usr/bin/env python3
"""FastAPI + PostGIS 지도 API 골격.

엔드포인트:
  GET /health
  GET /api/map/items?bounds=sw_lat,sw_lng,ne_lat,ne_lng&zoom=12&status=진행,낙찰&period=60&limit=500

저줌(zoom <= 11): ST_SnapToGrid 서버 클러스터 + 건수
고줌(zoom > 11): 개별 물건 Feature, ST_MakeEnvelope 공간 필터
낙찰 물건은 winning_date >= CURRENT_DATE - period days

환경 변수:
  DATABASE_URL   PostgreSQL 접속 문자열 (하드코딩 금지)
  CORS_ORIGINS   쉼표 구분 허용 오리진 (기본: *)

실행:
  uvicorn api.main:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

LOG = logging.getLogger("api.main")

CLUSTER_ZOOM_MAX = 11
DEFAULT_STATUSES = ("진행", "낙찰")
DEFAULT_PERIOD_DAYS = 60
DEFAULT_LIMIT = 500
MAX_LIMIT = 1000

# ---------------------------------------------------------------------------
# 연결 풀
# TODO: 운영에서는 asyncpg.create_pool 또는 psycopg_pool.AsyncConnectionPool 로
#       lifespan 에서 풀을 열고 닫는다. 아래는 요청마다 연결하는 골격이다.
# ---------------------------------------------------------------------------
_pool: Any = None


async def init_pool() -> None:
    global _pool
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        LOG.warning("DATABASE_URL 이 없어 /health 는 기동만 확인하고 /api/map/items 는 503 을 반환합니다.")
        _pool = None
        return
    try:
        import asyncpg  # type: ignore

        _pool = await asyncpg.create_pool(dsn=database_url, min_size=1, max_size=10)
        LOG.info("asyncpg pool ready")
        return
    except ImportError:
        LOG.info("asyncpg 미설치 — psycopg 동기 연결로 폴백 (TODO: 풀 도입)")
    except Exception:
        LOG.exception("asyncpg pool 생성 실패")
        _pool = None
        return

    # TODO: psycopg_pool.ConnectionPool(database_url) 로 교체
    _pool = {"dsn": database_url, "driver": "psycopg"}


async def close_pool() -> None:
    global _pool
    if _pool is not None and hasattr(_pool, "close"):
        await _pool.close()
    _pool = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await init_pool()
    yield
    await close_pool()


app = FastAPI(
    title="Naver Auction Map API",
    description="경매 물건 바운딩박스/줌 클러스터 GeoJSON API",
    version="0.1.0",
    lifespan=lifespan,
)

# TODO: 운영 CORS 오리진을 CORS_ORIGINS 로 제한한다. 현재는 골격용 와일드카드 허용.
_cors_origins = [o.strip() for o in os.environ.get("CORS_ORIGINS", "*").split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"],
)


def parse_bounds(bounds: str) -> tuple[float, float, float, float]:
    """bounds=sw_lat,sw_lng,ne_lat,ne_lng → (sw_lng, sw_lat, ne_lng, ne_lat) for ST_MakeEnvelope."""
    parts = [p.strip() for p in bounds.split(",")]
    if len(parts) != 4:
        raise HTTPException(status_code=400, detail="bounds 는 sw_lat,sw_lng,ne_lat,ne_lng 형식이어야 합니다.")
    try:
        sw_lat, sw_lng, ne_lat, ne_lng = (float(p) for p in parts)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="bounds 좌표는 숫자여야 합니다.") from exc
    if not (-90 <= sw_lat <= 90 and -90 <= ne_lat <= 90 and -180 <= sw_lng <= 180 and -180 <= ne_lng <= 180):
        raise HTTPException(status_code=400, detail="bounds 좌표 범위가 올바르지 않습니다.")
    if sw_lat > ne_lat or sw_lng > ne_lng:
        raise HTTPException(status_code=400, detail="bounds 남서/북동 순서가 올바르지 않습니다.")
    return sw_lng, sw_lat, ne_lng, ne_lat


def parse_statuses(status: str) -> list[str]:
    allowed = {"진행", "예정", "낙찰", "유찰", "취소", "취하", "변경", "정지"}
    values = [s.strip() for s in status.split(",") if s.strip()]
    if not values:
        values = list(DEFAULT_STATUSES)
    unknown = [s for s in values if s not in allowed]
    if unknown:
        raise HTTPException(status_code=400, detail=f"지원하지 않는 status: {unknown}")
    return values


def cluster_cell_degrees(zoom: int) -> float:
    """줌 레벨에 따른 ST_SnapToGrid 셀 크기(도). 저줌일수록 큰 셀."""
    # zoom 6 → ~0.5°, zoom 11 → ~0.02°. 운영에서 타일 크기에 맞게 조정.
    zoom = max(1, min(zoom, CLUSTER_ZOOM_MAX))
    return 0.5 / (2 ** (zoom - 6)) if zoom >= 6 else 0.5 * (2 ** (6 - zoom))


# 공통 필터:
#   is_real_estate = TRUE
#   geom && envelope
#   status IN (...)
#   낙찰이면 winning_date 기간 제한, 그 외 상태는 기간 제한 없음
FILTER_SQL = """
    is_real_estate = TRUE
    AND geom IS NOT NULL
    AND geom && ST_MakeEnvelope(%(sw_lng)s, %(sw_lat)s, %(ne_lng)s, %(ne_lat)s, 4326)
    AND status = ANY(%(statuses)s)
    AND (
        status <> '낙찰'
        OR winning_date >= CURRENT_DATE - (%(period)s * INTERVAL '1 day')
    )
"""

ITEMS_SQL = f"""
SELECT
    id, source, court_code, court_name, case_number, item_number,
    status, property_type, address_norm,
    lat, lng, coord_precision,
    appraisal_value, min_bid, winning_bid, bidder_count,
    auction_date, winning_date, fail_count
FROM auction_items
WHERE {FILTER_SQL}
ORDER BY auction_date DESC NULLS LAST, id
LIMIT %(limit)s
"""

CLUSTER_SQL = f"""
SELECT
    ST_X(ST_Centroid(ST_Collect(geom))) AS lng,
    ST_Y(ST_Centroid(ST_Collect(geom))) AS lat,
    COUNT(*)::int AS count,
    COUNT(*) FILTER (WHERE status = '진행')::int AS count_active,
    COUNT(*) FILTER (WHERE status = '낙찰')::int AS count_sold
FROM auction_items
WHERE {FILTER_SQL}
GROUP BY ST_SnapToGrid(geom, %(cell)s)
ORDER BY count DESC
LIMIT %(limit)s
"""


async def fetch_rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    if _pool is None:
        raise HTTPException(status_code=503, detail="DATABASE_URL 이 설정되지 않았거나 DB 풀이 없습니다.")

    if hasattr(_pool, "acquire"):
        async with _pool.acquire() as conn:
            # asyncpg 는 $1 위치 파라미터를 쓴다. 명명 파라미터 SQL 을 위치 기반으로 변환.
            converted, values = _named_to_positional(sql, params)
            records = await conn.fetch(converted, *values)
            return [dict(r) for r in records]

    # psycopg 동기 폴백
    dsn = _pool["dsn"] if isinstance(_pool, dict) else os.environ.get("DATABASE_URL")
    try:
        import psycopg  # type: ignore
        from psycopg.rows import dict_row  # type: ignore

        with psycopg.connect(dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return list(cur.fetchall())
    except ImportError:
        import psycopg2  # type: ignore
        import psycopg2.extras  # type: ignore

        with psycopg2.connect(dsn) as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql, params)
                return [dict(r) for r in cur.fetchall()]


def _named_to_positional(sql: str, params: dict[str, Any]) -> tuple[str, list[Any]]:
    """%(name)s → $1 변환. asyncpg 용. 동일 이름이 반복되면 같은 인덱스를 재사용하지 않고 순서대로 붙인다."""
    values: list[Any] = []
    out = []
    i = 0
    while i < len(sql):
        if sql.startswith("%(", i):
            end = sql.find(")s", i)
            name = sql[i + 2 : end]
            values.append(params[name])
            out.append(f"${len(values)}")
            i = end + 2
        else:
            out.append(sql[i])
            i += 1
    return "".join(out), values


def _iso(value: Any) -> Any:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def items_to_geojson(rows: list[dict[str, Any]]) -> dict[str, Any]:
    features = []
    for row in rows:
        features.append(
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [row["lng"], row["lat"]]},
                "properties": {
                    "id": row["id"],
                    "cluster": False,
                    "source": row.get("source"),
                    "court_code": row.get("court_code"),
                    "court_name": row.get("court_name"),
                    "case_number": row.get("case_number"),
                    "item_number": row.get("item_number"),
                    "status": row.get("status"),
                    "property_type": row.get("property_type"),
                    "address": row.get("address_norm"),
                    "coord_precision": row.get("coord_precision"),
                    "appraisal_value": row.get("appraisal_value"),
                    "min_bid": row.get("min_bid"),
                    "winning_bid": row.get("winning_bid"),
                    "bidder_count": row.get("bidder_count"),
                    "auction_date": _iso(row.get("auction_date")),
                    "winning_date": _iso(row.get("winning_date")),
                    "fail_count": row.get("fail_count"),
                },
            }
        )
    return {"type": "FeatureCollection", "features": features}


def clusters_to_geojson(rows: list[dict[str, Any]]) -> dict[str, Any]:
    features = []
    for idx, row in enumerate(rows):
        features.append(
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [row["lng"], row["lat"]]},
                "properties": {
                    "cluster": True,
                    "cluster_id": idx,
                    "count": row["count"],
                    "count_active": row.get("count_active"),
                    "count_sold": row.get("count_sold"),
                },
            }
        )
    return {"type": "FeatureCollection", "features": features}


@app.get("/health")
async def health() -> dict[str, Any]:
    db_ok = False
    if _pool is not None:
        try:
            rows = await fetch_rows("SELECT 1 AS ok", {})
            db_ok = bool(rows)
        except HTTPException:
            db_ok = False
        except Exception:
            LOG.exception("health DB ping 실패")
            db_ok = False
    return {"status": "ok" if db_ok or _pool is None else "degraded", "db": db_ok}


@app.get("/api/map/items")
async def map_items(
    bounds: str = Query(..., description="sw_lat,sw_lng,ne_lat,ne_lng"),
    zoom: int = Query(..., ge=1, le=21, description="네이버 지도 줌 레벨"),
    status: str = Query("진행,낙찰", description="쉼표 구분 상태"),
    period: int = Query(DEFAULT_PERIOD_DAYS, ge=1, le=365, description="낙찰 조회 기간(일)"),
    limit: int = Query(DEFAULT_LIMIT, ge=1, le=MAX_LIMIT),
) -> dict[str, Any]:
    sw_lng, sw_lat, ne_lng, ne_lat = parse_bounds(bounds)
    statuses = parse_statuses(status)
    params = {
        "sw_lng": sw_lng,
        "sw_lat": sw_lat,
        "ne_lng": ne_lng,
        "ne_lat": ne_lat,
        "statuses": statuses,
        "period": period,
        "limit": min(limit, MAX_LIMIT),
    }

    if zoom <= CLUSTER_ZOOM_MAX:
        params["cell"] = cluster_cell_degrees(zoom)
        rows = await fetch_rows(CLUSTER_SQL, params)
        return clusters_to_geojson(rows)

    rows = await fetch_rows(ITEMS_SQL, params)
    return items_to_geojson(rows)


# uvicorn 이 모듈을 직접 로드할 수 있게 app 객체를 노출한다.
# python3 api/main.py 로도 기동 가능.
if __name__ == "__main__":
    import uvicorn

    logging.basicConfig(level=logging.INFO)
    uvicorn.run("api.main:app", host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), reload=False)
