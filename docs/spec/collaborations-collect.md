# 브랜드 소식 수집

설계: [브랜드 소식 파이프라인 HLD](https://sprint.suitestudy.com:4641/wiki/cmve1qomb005hka01j1l6xpm9).
구현 티켓: BACKEND-258, BACKEND-316(HLD 기준 수집 규칙), BACKEND-317(Instagram). 이 문서는 collect의 구현 계약이며 공개·정렬은 enrich 이후 책임이다.

## 범위

- 포토시그니처 frame 게시판의 목록·상세·이미지 수집. 하루필름은 2026-12 소식을 Instagram으로 옮겨 공지 게시판(`harufilm-notices`) 수집을 그만둠. 이미 저장한 `harufilm-notices` 원문은 그대로 둠.
- 인생네컷·포토이즘·포토그레이·돈룩업·하루필름은 공식 Instagram 계정의 게시물·이미지 수집. 규칙은 아래 Instagram 절.
- 브랜드별 파일은 `flows/collaborations/collect/<브랜드>.py`. 공통 HTTP·이미지·저장은 collaborations 내부에서 공유.
- 브랜드는 실행 인자로 받지 않음. 출처 모듈이 `Platform` 값(`tb_brand.code`)을 상수로 두고 원문 `brand_code`에 기록. 운영 `brand_id` 변환은 DB에 반영하는 enrich 책임.
- 6개 출처 모두 매일 04:00 KST에 수집. Instagram은 최근 게시물 12건만 보여 간격이 길면 밀려난 게시물을 다시 볼 수 없음(2026-12-26 포토이즘은 3일에 9건). staging deployment는 pause 상태라 돌지 않음.
- `max_posts` 지정 시 새 게시물을 목록 앞쪽 일부만 실행(로컬 검증용). 이때는 원문은 저장해도 인덱스(`collected.csv`)에 기록하지 않음. 앞쪽 일부만 인덱스에 남으면 다음 실행이 그 ID에서 멈춰 뒤 게시물을 다시 보지 못하기 때문. 저장한 완료 원문은 다음 전체 실행이 외부 요청 없이 `recovered`로 인덱스에 올림. 기본값은 제한 없음. 목록 미발견을 삭제로 해석하지 않음.

## 수집 상태 인덱스

- 출처별 `collected.csv`가 게시물의 수집 상태를 담음. 세 열 external_id,status,recorded_at.
  - `complete` : 완료 원문 저장. recorded_at은 `post.json`의 S3 LastModified(UTC)
  - `failed` : 영구 실패. recorded_at은 판정 시각(UTC)
  - `incomplete` : 미완료. recorded_at은 처음 미완료로 기록한 시각(UTC)이며 재수집 기한을 이 시각부터 셈
- `complete`·`failed`는 바뀌지 않음. `incomplete`만 `complete`·`failed`로 바뀜. 다시 미완료면 처음 시각을 유지.
- 배치 시작 시 CSV를 한 번 읽어 메모리에 유지. NoSuchKey만 빈 인덱스로 처리. 헤더 불일치·권한 오류는 실패.
- 정상 종료 시 바뀐 행이 있을 때만 CSV를 전체 병합 교체. 최초 생성 If-None-Match, 갱신 If-Match 사용. Prefect 재시도는 최신 CSV부터 다시 읽어 병합.
- failed 게시물을 다시 수집하려면 CSV에서 해당 행을 `incomplete`로 바꾸고 recorded_at을 현재 시각(UTC)으로 둠. 다음 실행이 listing.json으로 재수집함. 행을 지우면 목록 중간의 게시물은 앞쪽의 아는 ID에서 목록이 멈춰 다시 발견되지 않음. 게시 후 수정·삭제는 자동 감지하지 않음.

## 신규 수집과 재수집

- 신규 수집 : 목록을 최신순으로 페이지 제한 없이 읽다가 인덱스에 있는 ID를 만나면 멈춤. 상태가 완료든 실패든 미완료든 멈춤. 그 ID 뒤의 게시물과 다음 페이지는 요청하지 않음. 빈 페이지나 새 ID 없는 페이지(같은 목록 반복)에서도 멈춤. 첫 페이지가 비면 실패.
- 고정 게시물은 멈춤 판단에서 제외함. 포토시그니처 목록에는 고정 게시물이 없음(2026-12-02 확인). Instagram은 고정 게시물을 수집에서 빼고, 목록이 한 페이지라 멈추지 않고 인덱스에 없는 ID를 모두 처리함.
- 인덱스가 비어 있으면(첫 실행) 게시판 끝까지 읽음. 포토시그니처는 2026-11-29 기준 589건, 목록 약 50페이지.
- 인덱스에 없는 ID만 `post.json`을 조회. 유효한 완료 원문이 있으면 외부 요청 없이 완료로 복구.
- 재수집 : 인덱스의 미완료 게시물은 목록을 거치지 않고 `listing.json`의 상세 URL로 다시 수집. 처음 미완료로 기록한 지 7일이 지나면 요청 없이 실패로 바꿈. `listing.json`이 없으면 실패로 기록.
- 반환값은 discovered(새 게시물)/retried(재수집)/collected/recovered/incomplete/failed 건수와 미완료·영구 실패 ID별 사유(reasons). persist=False는 인덱스를 읽지 않고 S3 읽기·쓰기를 모두 생략하며 검증 완료 건수를 collected로 반환.
- 상세 확인과 발견 이미지 전체 저장이 완료된 경우에만 post.json 생성. persist=False는 완료 여부 조회 없이 원문 검증.
- 상세를 확인했고 남은 이미지 실패가 모두 영구 원인(data:·빈 주소, 이미지 HTTP 4xx, 파일 검증·크기 실패)이면 failed로 기록. 상세 실패, 5xx·네트워크 오류가 하나라도 있으면 incomplete로 기록. 상세 404(게시물 삭제)도 일시 오류와 구분하지 않고 incomplete로 두며 7일 뒤 failed가 됨.
- 이번 목록에서 새로 찾은 게시물의 상세가 하나도 확인되지 않으면(파서 깨짐 의심) 인덱스를 기록한 뒤 flow 실패. 재수집 대상만 실패한 실행은 실패로 끝내지 않음.

## 원문과 이미지

- 게시물 JSON: schema_version, brand_code, source_type, source_key, external_id, source_url,
  observed_at, raw_content, title, body, published_at_raw, frame_period_raw,
  image_list_complete, images. 미제공 정보는 null, 게시일 미상도 수집.
- raw_content에는 목록 페이지(listing)와 상세 페이지(detail)의 응답 HTML 전체를 가공 없이 보존(schema_version 2). 선택자가 깨져도 저장본으로 다시 파싱하기 위함. 같은 목록 페이지에서 나온 게시물은 같은 listing을 가짐. 요청 쿠키·응답 헤더는 저장하지 않음.
- 상세 본문 선택자가 맞지 않으면 응답 HTML을 detail이 아닌 detail_unparsed에 넣어 단계별 원문으로 저장하고 incomplete로 넘어감. detail은 상세를 확인한 원문에만 채움. 목록 파서가 1페이지에서 0건을 돌려주면 게시물이 없어 목록 HTML을 저장하지 않고 flow 실패. 목록은 사이트에 남아 있어 파서를 고친 뒤 다시 요청함.
- 기간 문자열은 원문 그대로 보존. 이미지 OCR, 연도 보완, 프레임 기간 판정은 enrich 책임.
- 이미지 순서는 원문 순서 유지. URL을 발견했으나 다운로드 실패 시 해당 순서·URL을 남기고 파일 정보는 null.
- 상세 본문을 찾지 못하면 image_list_complete=null. 본문을 확인했더라도 읽을 수 없는 이미지 주소가 있으면 false. 이미지 0장도 메타데이터 보존.
- 목록에서 처음 발견한 원문은 상세 요청 전에 `listing.json`으로 한 번만 저장(이미 있으면 유지). 상세 이후 원문은 이미지 처리 전에 먼저 저장하고 처리 후 보완본 저장. 보완본이 생겨도 이전 산출물 유지.
- enrich는 `complete` 게시물의 `post.json`과 `listing.json`만 읽음(`docs/spec/collaborations-enrich.md`의 입력 선택). 단계별 원문은 입력이 아니라 파서를 고쳤을 때 다시 가공하기 위한 보존본이며, collect는 단계별 원문을 덮어쓰지 않고, observed_at을 상세 요청 시각으로 두며(같은 실행의 상세·이미지 단계 원문은 같은 값), 같은 관측 안에서 이미지 정보를 제거하지 않고, 게시물 폴더의 이미지를 지우지 않음.
- HTTPS 출처·CDN 허용 호스트만 요청하고 리디렉션도 매번 검증. 본문에 `http://`로 적힌 이미지가 허용 호스트면 https로 바꿔 요청하고, 원문의 이미지 주소(source_url)는 적힌 그대로 둠(포토시그니처 2024~2025 게시물). 허용 호스트가 아닌 http 주소는 거부. 요청 간 기본 1초 간격(Instagram은 아래 절). 허용 호스트가 `.`으로 시작하면 그 도메인의 하위 호스트를 허용.
- 응답·이미지 최대 10 MiB, 이미지 최대 4천만 픽셀. 넘으면 영구 실패. Pillow로 JPEG·PNG·WebP·GIF 파일을 검증하고 원래 바이트를 보존. 형식 변환은 하지 않음.

## Instagram

| 브랜드 | 계정 | source_key |
|---|---|---|
| 인생네컷 | `life4cuts_official` | `lifefourcuts-instagram` |
| 포토이즘 | `photoism.kr` | `photoism-instagram` |
| 포토그레이 | `photogray_official` | `photogray-instagram` |
| 돈룩업 | `dontlookup.official` | `dontlookup-instagram` |
| 하루필름 | `haru.film_` | `harufilm-instagram` |

- 로그인 없이 공개 프로필과 게시물 페이지만 요청. 로그인·인증·차단을 우회하지 않음.
- 페이지는 headless Chromium(Playwright)으로 받음. 일반 HTTP 요청에는 게시물 목록과 내장 JSON이 없는 빈 화면이 옴(2026-12-15 로컬·k3s 노드 IP 실측). 문서 요청만 보내고 스크립트·XHR·이미지 같은 하위 요청은 막아 페이지당 Instagram 요청을 1건으로 유지. 목록과 게시물 데이터는 응답 HTML에 이미 들어 있음.
- Instagram 문서 요청 전마다 2초~60초 사이 균등 무작위로 쉼(최대 1분). 게시물 12건이면 실행당 평균 약 7분. 이미지는 CDN(`*.cdninstagram.com`, `*.fbcdn.net`)에서 웹 게시판과 같은 HTTP 경로로 받음.
- 목록은 익명 프로필 첫 화면의 최근 게시물 12개뿐이라 페이지가 하나. 첫 실행도 12개까지만 수집하며 그 이전 게시물은 받지 않음.
- 고정 게시물은 수집하지 않음. 고정 게시물은 목록 앞에 모이지만 익명 응답에는 고정 표시가 없음(`is_pinned`는 프로필 링크 필드). 일반 게시물은 게시 시각 내림차순이고, 목록 노드의 `pk`(media ID) 상위 비트가 업로드 시각임. 게시물마다, 목록에서 뒤에 오는 등록 계정 게시물 중 업로드 시각이 3일 넘게 더 새로운 것이 있으면 고정으로 봄. 앞 게시물의 판정과 무관하게 따로 판정하므로 최근 고정 게시물 뒤의 오래된 고정 게시물도 거름. 고정 개수는 가정하지 않음(2026-12-17 하루필름 6개). 3일 여유는 예약 게시물의 업로드·게시 시각 차이(일반 게시물 간 역전 실측 최대 약 1일) 때문임. 일반 게시물보다 3일 이내로만 오래된 고정 게시물은 걸러지지 않고, 3일 넘게 미리 예약한 게시물은 고정으로 잘못 볼 수 있음. 판정 자체는 받은 목록 HTML 안에서 하므로 추가 요청이 없음. 고정으로 본 ID는 flow 로그에 남김.
- 고정으로 본 게시물은 인덱스에 기록하지 않음. 아는 ID에서 멈추지 않고 나머지 중 인덱스에 없는 게시물을 모두 처리함.
- 게시물 ID(external_id)는 shortcode. 작성자가 등록 계정인 게시물만 수집하고, 다른 계정이 올리고 공동 작성자로 등록 계정을 넣은 게시물은 제외.
- 동영상 게시물(`media_type` 2)은 목록에서 제외. 여러 장 게시물 안의 동영상 항목은 건너뛰고 이미지 항목만 원문 순서로 수집.
- title은 null(Instagram에는 제목 필드가 없고 제목은 enrich가 본문에서 정함), body는 캡션 전체, published_at_raw는 게시물 JSON의 `taken_at`(Unix 초) 문자열. source_type은 `instagram`.
- 이미지는 게시물 JSON `image_versions2.candidates`의 첫 후보(원본 크기). 서명된 CDN URL은 그대로 요청하고 바꾸지 않음. URL은 만료되므로 같은 실행에서 바로 받음.
- 상세 응답에서 같은 shortcode의 게시물 JSON을 찾지 못하면 상세 실패(incomplete). 목록에서 게시물을 하나도 찾지 못하면 flow 실패.
- 401/403/429, 로그인(`/accounts/login`)·확인(`/challenge`, `/checkpoint`) 페이지로의 이동은 해당 flow 중단.

## S3와 실패

- 기존 S3_BUCKET 및 boto3 기본 자격증명 사용. 지점 CSV/manifest와 별개인 collaborations prefix 사용.
- 게시물 경로: `collaborations/raw/<source_key>/<external_id>/`. 이미지: `images/<SHA-256>.<확장자>` (검증된 실제 포맷 기준 jpg/png/webp/gif). 목록 원문: `listing.json`, 단계별 원문: `<JSON SHA-256>.json`, 완료 원문: `post.json`.
- 제목 변경에 따른 경로 변경을 피하기 위해 S3 폴더명은 ID만 사용. 같은 이미지는 게시물 내에서 재사용하며 게시물 간에는 별도 저장.
- 원문·이미지는 조건부 생성으로 같은 키를 덮어쓰지 않음. 동시 실행·S3 버전 관리에서도 동일 이미지의 중복 버전 생성 방지.
- metadata의 observed_at은 실제 원문 관측 시각. 재실행 관측은 새 이력, 동일 task 재시도는 같은 파일 재사용.
- 일시 HTTP/S3 오류는 Prefect task 재시도. 401/403/429와 로그인·challenge 응답은 해당 flow 중단. 일반 상세·이미지 실패는 원문과 누락 정보를 남기고 다음 게시물 진행.
- S3 쓰기 실패는 flow 실패. 상세를 요청한 게시물이 모두 실패하면 원문 보존 후 flow 실패로 표시.
- `persist=False`는 원문·이미지 다운로드/검증까지 수행하지만 S3에는 쓰지 않음. DB·enrich·공개 상태 변경 없음.

## 검증

`make check`: 출처별 파싱, 아는 ID에서 목록 중단, 한 페이지 목록의 아는 ID 건너뛰기, Instagram 고정 게시물 제외·차단·로그인 판정, 미완료 기록·재수집·기한 초과, 부분 실패, 차단 중단, 실제 파일 검증, S3 중복 생성 방지와 deployment entrypoint 확인.
실제 사이트 확인은 max_posts=1/persist=False로 제한. 운영 S3·DB 쓰기 없이 수행.

## 구현 위치

- `src/neki_workflow/flows/collaborations/collect/photosignature.py:49` `def photosignature_collaborations(`
- `src/neki_workflow/flows/collaborations/collect/harufilm.py:16` `def harufilm_collaborations(`
- `src/neki_workflow/flows/collaborations/collect/lifefourcuts.py:13` `def lifefourcuts_collaborations(`
- `src/neki_workflow/flows/collaborations/collect/photoism.py:13` `def photoism_collaborations(`
- `src/neki_workflow/flows/collaborations/collect/photogray.py:13` `def photogray_collaborations(`
- `src/neki_workflow/flows/collaborations/collect/dontlxxkup.py:13` `def dontlxxkup_collaborations(`
- `src/neki_workflow/flows/collaborations/common/instagram.py:35` `def fetch_document(`
- `src/neki_workflow/flows/collaborations/common/instagram.py:100` `def pinned(`
- `src/neki_workflow/flows/collaborations/common/instagram.py:121` `def parse_profile(`
- `src/neki_workflow/flows/collaborations/common/instagram.py:143` `def read_post(`
- `src/neki_workflow/flows/collaborations/common/web.py:214` `def collect_posts(`
- `src/neki_workflow/flows/collaborations/common/web.py:167` `def collect_post(`
- `src/neki_workflow/flows/collaborations/common/storage.py:25` `def put_object(`
- `src/neki_workflow/flows/collaborations/common/storage.py:49` `def put_listing(`
- `src/neki_workflow/flows/collaborations/common/storage.py:102` `def read_listing(`
- `src/neki_workflow/flows/collaborations/common/storage.py:140` `def merge_index(`
- `src/neki_workflow/flows/collaborations/common/post.py:17` `class CollectedPost:`
