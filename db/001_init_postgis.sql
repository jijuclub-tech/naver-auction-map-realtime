-- =============================================================================
-- 001_init_postgis.sql
-- 네이버 지도 경매물건 준실시간 DB — PostGIS 초기 스키마
--
-- 반영 사항 (DESIGN.md §3.2 + 검수 의견):
--   * case_number 단독 UNIQUE 대신 복합 유일키
--     UNIQUE (source, court_code, case_number, item_number)
--   * TIMESTAMP → TIMESTAMPTZ
--   * 낙찰 조회용 부분 인덱스
--   * 지오코딩 캐시 / 변경 이력 / 배치 실행 로그 테이블 추가
--
-- 적용:
--   psql "$DATABASE_URL" -f db/001_init_postgis.sql
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS postgis;

-- -----------------------------------------------------------------------------
-- auction_items: 지도에 표시할 경매·공매 물건 현재 상태
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS auction_items (
    id               BIGSERIAL PRIMARY KEY,

    -- 복합 유일키: 소스·법원·사건번호·물건번호
    source           VARCHAR(40)  NOT NULL,          -- court / onbid 등
    court_code       VARCHAR(20)  NOT NULL,
    court_name       VARCHAR(100),
    case_number      VARCHAR(50)  NOT NULL,
    item_number      VARCHAR(20)  NOT NULL DEFAULT '1',

    -- 진행/예정/낙찰/유찰/취소/취하/변경/정지
    status           VARCHAR(20)  NOT NULL,
    is_real_estate   BOOLEAN      NOT NULL DEFAULT TRUE,
    property_type    VARCHAR(50),                    -- 아파트, 토지, 자동차 등

    address_raw      TEXT,
    address_norm     TEXT,
    lat              DOUBLE PRECISION,
    lng              DOUBLE PRECISION,
    geom             GEOMETRY(Point, 4326),
    -- exact / dong / failed / pending
    coord_precision  VARCHAR(20)  NOT NULL DEFAULT 'pending',

    appraisal_value  BIGINT,
    min_bid          BIGINT,
    winning_bid      BIGINT,
    bidder_count     INT,
    auction_date     DATE,
    winning_date     DATE,
    fail_count       INT          NOT NULL DEFAULT 0,

    payload_hash     VARCHAR(64),                    -- SHA-256 hex
    -- same_day_vendor / court_official
    result_stage     VARCHAR(30),

    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_auction_items_natural
        UNIQUE (source, court_code, case_number, item_number),
    CONSTRAINT ck_auction_items_status
        CHECK (status IN ('진행', '예정', '낙찰', '유찰', '취소', '취하', '변경', '정지')),
    CONSTRAINT ck_auction_items_coord_precision
        CHECK (coord_precision IN ('exact', 'dong', 'failed', 'pending')),
    CONSTRAINT ck_auction_items_result_stage
        CHECK (result_stage IS NULL OR result_stage IN ('same_day_vendor', 'court_official'))
);

COMMENT ON TABLE auction_items IS '경매·공매 물건 현재 스냅샷. 지도 API의 기준 테이블.';
COMMENT ON COLUMN auction_items.payload_hash IS
    'status, auction_date, min_bid, winning_bid, fail_count, address_norm 의 SHA-256. 증분 Upsert 변경 감지용.';
COMMENT ON COLUMN auction_items.result_stage IS
    'same_day_vendor=당일 벤더 속보, court_official=D+1 법원 공식 결과. 공식 결과가 속보를 덮어쓴다.';
COMMENT ON COLUMN auction_items.is_real_estate IS
    '자동차·중기·선박·항공기는 FALSE. 지도 API는 TRUE만 반환.';

-- 공간 조회 (바운딩박스 / 클러스터)
CREATE INDEX IF NOT EXISTS idx_auction_items_geom
    ON auction_items USING GIST (geom);

-- 상태 + 기일 필터
CREATE INDEX IF NOT EXISTS idx_auction_items_status_date
    ON auction_items (status, auction_date);

-- 낙찰 최근 기간 조회 (부분 인덱스)
CREATE INDEX IF NOT EXISTS idx_auction_items_winning_date_sold
    ON auction_items (winning_date DESC)
    WHERE status = '낙찰';

-- 부동산 여부 + 상태 (지도 기본 필터)
CREATE INDEX IF NOT EXISTS idx_auction_items_real_estate_status
    ON auction_items (is_real_estate, status);

-- 지오코딩 대기 건 조회
CREATE INDEX IF NOT EXISTS idx_auction_items_geocode_pending
    ON auction_items (coord_precision, address_norm)
    WHERE geom IS NULL OR coord_precision IN ('pending', 'failed');

-- -----------------------------------------------------------------------------
-- geocode_cache: 정규화 주소 → 좌표 캐시 및 실패 큐
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS geocode_cache (
    address_norm     TEXT PRIMARY KEY,
    lat              DOUBLE PRECISION,
    lng              DOUBLE PRECISION,
    geom             GEOMETRY(Point, 4326),
    provider         VARCHAR(30)  NOT NULL DEFAULT 'naver',
    coord_precision  VARCHAR(20),                    -- exact / dong / failed / pending
    status           VARCHAR(20)  NOT NULL DEFAULT 'pending',  -- ok / failed / pending
    retry_count      INT          NOT NULL DEFAULT 0,
    last_error       TEXT,
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_geocode_cache_status
        CHECK (status IN ('ok', 'failed', 'pending')),
    CONSTRAINT ck_geocode_cache_coord_precision
        CHECK (coord_precision IS NULL OR coord_precision IN ('exact', 'dong', 'failed', 'pending'))
);

COMMENT ON TABLE geocode_cache IS '주소 정규화 키 기준 지오코딩 캐시. 실패 건은 retry_count로 재시도 큐를 구성.';

CREATE INDEX IF NOT EXISTS idx_geocode_cache_status_retry
    ON geocode_cache (status, retry_count);

CREATE INDEX IF NOT EXISTS idx_geocode_cache_geom
    ON geocode_cache USING GIST (geom);

-- -----------------------------------------------------------------------------
-- auction_item_history: 상태·가격·기일 변경 이력
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS auction_item_history (
    id                 BIGSERIAL PRIMARY KEY,
    item_id            BIGINT       NOT NULL REFERENCES auction_items (id) ON DELETE CASCADE,
    changed_fields     JSONB,
    prev_status        VARCHAR(20),
    new_status         VARCHAR(20),
    prev_min_bid       BIGINT,
    new_min_bid        BIGINT,
    prev_winning_bid   BIGINT,
    new_winning_bid    BIGINT,
    prev_auction_date  DATE,
    new_auction_date   DATE,
    payload_hash       VARCHAR(64),
    recorded_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE auction_item_history IS 'payload_hash 변경 시 이전/이후 핵심 필드를 적재. 감사 및 지도 갱신 추적.';

CREATE INDEX IF NOT EXISTS idx_auction_item_history_item_recorded
    ON auction_item_history (item_id, recorded_at DESC);

-- -----------------------------------------------------------------------------
-- sync_runs: 배치·크론 실행 상태
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sync_runs (
    id               BIGSERIAL PRIMARY KEY,
    job_name         VARCHAR(80)  NOT NULL,
    started_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    finished_at      TIMESTAMPTZ,
    status           VARCHAR(20)  NOT NULL DEFAULT 'running',  -- running / success / failed
    inserted_count   INT          NOT NULL DEFAULT 0,
    updated_count    INT          NOT NULL DEFAULT 0,
    skipped_count    INT          NOT NULL DEFAULT 0,
    error_message    TEXT,

    CONSTRAINT ck_sync_runs_status
        CHECK (status IN ('running', 'success', 'failed'))
);

COMMENT ON TABLE sync_runs IS '증분 수집·법원 공식 반영·당일 속보·지오코딩 재시도 실행 로그. health-check가 lag/실패를 조회.';

CREATE INDEX IF NOT EXISTS idx_sync_runs_job_started
    ON sync_runs (job_name, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_sync_runs_status_started
    ON sync_runs (status, started_at DESC);

-- -----------------------------------------------------------------------------
-- updated_at 자동 갱신
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_auction_items_updated_at ON auction_items;
CREATE TRIGGER trg_auction_items_updated_at
    BEFORE UPDATE ON auction_items
    FOR EACH ROW
    EXECUTE PROCEDURE set_updated_at();

DROP TRIGGER IF EXISTS trg_geocode_cache_updated_at ON geocode_cache;
CREATE TRIGGER trg_geocode_cache_updated_at
    BEFORE UPDATE ON geocode_cache
    FOR EACH ROW
    EXECUTE PROCEDURE set_updated_at();

-- TODO: PostgreSQL 11+ 에서 EXECUTE PROCEDURE 사용. PG14+ 는 EXECUTE FUNCTION 도 허용.
-- TODO: 운영 롤/권한(collector, api_reader) GRANT는 환경별로 추가.
