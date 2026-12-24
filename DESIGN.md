# 네이버 지도 기반 경매물건 실시간 DB 반영 시스템 설계

## 1. 개요
법원경매·공매 물건을 네이버 지도에 표시하고, 지속적으로 수집되는 데이터를 DB에 반영하여 지도에 준실시간으로 업데이트하는 시스템 설계.

- 목표: 진행물건 상시 표시 + 낙찰물건 최근 기간 표시
- 데이터 소스: 법원경매정보(courtauction.go.kr), 온비드 등
- 지도: 네이버 지도 JavaScript API v3
- DB: PostgreSQL + PostGIS 권장

## 2. 타 업체 벤치마크 (요약)
- 경매 공매 지도: 매일 업데이트, 진행 + 최근 매각 결과
- 경매마당 / 탱크옥션 / 경매알리미: "실시간" 주장, 실제 준실시간(수 시간 단위) + 당일 신건·결과 강조
- 낙찰물건 지도 표시: 최근 1~3개월 위주, 기간 필터 제공

## 3. 시스템 아키텍처

```
[데이터 수집기] → [DB (PostGIS)] ← [API 서버] → [네이버 지도 프론트]
     ↑ cron/스케줄러
```

### 3.1 데이터 수집 계층
- 주기: 기본 1~6시간 증분 수집, 개찰일 30분~1시간
- 변경 감지: 사건번호 + 상태 + 최저가 해시 비교
- 지오코딩: 네이버 Geocoding API, 결과 DB 캐시
- 오픈소스 참고: mapcast/auction-crawler (일 1회 예정 데이터), guriguri/cauca 등

### 3.2 DB 스키마 (핵심)
```sql
CREATE TABLE auction_items (
    id SERIAL PRIMARY KEY,
    case_number VARCHAR(50) UNIQUE NOT NULL,  -- 사건번호
    court VARCHAR(100),
    status VARCHAR(20),  -- 진행, 예정, 낙찰, 유찰, 취소, 취하
    address TEXT,
    lat DOUBLE PRECISION,
    lng DOUBLE PRECISION,
    geom GEOMETRY(Point, 4326),  -- PostGIS
    appraisal_value BIGINT,
    min_bid BIGINT,
    winning_bid BIGINT,
    auction_date DATE,
    winning_date DATE,
    fail_count INT,
    property_type VARCHAR(50),
    updated_at TIMESTAMP DEFAULT NOW(),
    created_at TIMESTAMP DEFAULT NOW()
);
CREATE INDEX idx_auction_geom ON auction_items USING GIST (geom);
CREATE INDEX idx_auction_status_date ON auction_items (status, auction_date);
```

### 3.3 API 설계
- GET /api/map/items?bounds=sw_lat,sw_lng,ne_lat,ne_lng&status=진행,낙찰&period=30
  - 바운딩 박스 기반 공간 쿼리
  - 기본: 진행 전체 + 낙찰 최근 30~90일
- 응답: GeoJSON 형식

### 3.4 지도 프론트엔드
- 네이버 지도 Marker + MarkerClustering
- 지도 idle 이벤트 시 API 호출 → 마커 갱신
- 상태별 아이콘 색상 구분 (진행: 빨강, 낙찰: 파랑 등)
- 레이어 토글: 진행물건 / 낙찰물건

## 4. 실시간 반영 전략
1. 수집기가 DB 업데이트
2. 프론트는 지도 이동/줌 시 최신 데이터 조회 (폴링)
3. 선택적: 관심 지역 WebSocket 또는 짧은 폴링
4. 낙찰 기본 기간: 최근 60일 (사용자 조정 가능)

## 5. 자동화 방안
- Cron: 매 2시간 증분 수집
- 개찰일 별도 스케줄
- 실패 시 재시도 + 알림
- 지오코딩 실패 건 별도 큐

## 6. 다음 단계
- [ ] 상세 API 스펙 확정
- [ ] 수집기 스크립트 구현
- [ ] PostGIS 설정 및 마이그레이션
- [ ] 네이버 지도 프로토타입
- [ ] 테스트 데이터로 검증

작성일: 2026-12-24
목적: 네이버 지도 경매물건 맵핑 실시간 DB 반영 설계
