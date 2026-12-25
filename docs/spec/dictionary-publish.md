# 검색 사전 발행 실행(dictionary-publish) 정책

이 문서는 서버의 검색 사전 발행 잡(`dictionaryPublishJob`)을 Prefect 가 k8s Job 으로
띄우는 `dictionary-publish` flow 의 정책을 다룹니다. 발행 규칙(S3 키, 활성 버전, 롤백,
이력)은 Team-Neki-Server 의 `PublicationService` 와 `apps/batch` 의 것이고(BACKEND-336),
여기서는 언제 어떤 인자로 띄우는지만 정합니다.

**이 문서가 정본입니다.** 코드와 이 문서가 어긋나면 문서가 맞고 코드가 틀린
것입니다. 동작을 바꾸려면 이 문서를 먼저 고치고 같은 PR 에서 코드를 맞춥니다.
항목마다 `구현` 줄이 구현 위치를 가리키며 `make spec-check` 가 확인합니다.

## 누가 띄우는가?

어드민(admin-api)은 사전 원장과 버전을 편집하고, 발행은 이 flow 에 맡깁니다. 업로드가
S3 를 기다리는 동안 admin-api 의 요청 쓰레드와 DB 커넥션을 잡지 않고, 실패 알림과
재실행을 다른 배치와 같은 경로로 다룰 수 있기 때문입니다. 반면 발행 결과가 버튼
응답이 아니라 이력으로 늦게(flow run 파드와 batch 파드 기동만큼) 보이는 트레이드
오프가 있습니다.

- 어드민 발행 버튼 : admin-api 가 클러스터 안 Prefect API 로 `dictionary-publish/dictionary-publish`
  deployment 에 `version`, `actor_id` 를 넣어 flow run 을 만듦. deployment 이름을 바꾸면
  서버의 `PrefectPublicationRunner` 도 같이 바꿔야 함. admin-api 는 prod 에만 있어
  `-stg` deployment 는 버튼으로 불리지 않음
- 스케줄 : 2시간마다, 짝수 시 정각 KST (`Cron("0 */2 * * *", timezone="Asia/Seoul")`), 인자 없음. 서버 잡이
  어드민의 발행 설정(켜짐, 주기)을 보고 활성 버전이 S3 에 같은 내용으로 없을 때만 다시 올림.
  꺼져 있거나 주기가 안 됐으면 아무것도 하지 않고 성공함
- 수동 실행 : UI 실행 버튼에 `version` 을 넣으면 그 버전을 발행(활성보다 낮으면 롤백).
  이때 `actor_id` 는 비워 두고 이력의 관리자는 null 이 됨
- 동시 실행은 `concurrency_limit=1` 로 줄 세움. 버튼과 스케줄이 겹치면 나중 것이 기다림.
  서버 잡도 발행 설정 행 락으로 줄 서므로 이것은 Job 파드를 겹쳐 띄우지 않기 위한 것임

구현 : `src/neki_workflow/flows/dictionary_publish/flow.py:25` `def dictionary_publish`,
`src/neki_workflow/deployments/dictionary_publish.py:25` `concurrency_limit=1,`,
`src/neki_workflow/deployments/dictionary_publish.py:26` `schedule=Cron("0 */2 * * *"`

## Job 계약

검색 색인과 같은 `flows/common/batch_job.py` 로 `NEKI_BATCH_IMAGE` 이미지를 띄웁니다.
이미지, 네임스페이스, Secret, 리소스, 타임아웃, 이름 규칙은 `docs/spec/search-index.md`
의 Job 계약과 같습니다. 다른 점은 인자와 이름 앞부분뿐입니다.

- 인자 : `--spring.batch.job.name=dictionaryPublishJob` 에 값이 있는 것만 `version=<n>`,
  `actorId=<id>` 를 붙임. 없는 값을 빈 문자열로 넘기지 않음. 서버 잡은 직전 실행의
  파라미터를 물려받지 않으므로(서버 BACKEND-336) 빠진 키는 그대로 없는 것임
- Job 이름 : `dictionary-publish-<실행 시각>-<UUID hex>`. 앞부분이 길어 UUID 를 잘라
  전체를 63자로 맞춤
- 업로드 실패는 서버가 `FAILURE` 이력을 커밋한 뒤 잡을 실패로 끝내므로 flow 도 실패함
- 실패 알림은 Prefect Automation `batch-failed-to-discord` 가 `#error-noti` 로 보냄. 모든 flow run 의 Failed 와
  Crashed 를 잡으므로 flow 에 훅을 달지 않음(달면 같은 실패가 두 번 올라옴). 없는 버전이나 잡 기동 실패는 발행
  이력에 남지 않아 이 알림이 유일한 신호임. 웹훅은 Prefect 블록 `discord-batch-alert` 에 있고 Grafana 에러 알림과
  같은 것을 씀. 웹훅을 지우거나 바꾸면 이 블록도 바꿔야 하며, 끊겨도 Prefect 화면에는 드러나지 않음

구현 : `src/neki_workflow/flows/dictionary_publish/job.py:15` `def args`,
`src/neki_workflow/flows/dictionary_publish/job.py:23` `version={version}`,
`src/neki_workflow/flows/dictionary_publish/job.py:25` `actorId={actor_id}`,
`src/neki_workflow/flows/common/batch_job.py:45` `NAME_LENGTH = 63`

## 외부 의존과 장애

| 의존 | 없거나 죽었을 때 |
|---|---|
| `NEKI_BATCH_IMAGE` 없음 | 경고 후 끝남. flow 성공. 발행되지 않음 |
| batch 이미지에 잡이 없음 | 기동 실패로 flow 실패. 서버 deploy-batch 를 먼저 돌려야 함 |
| S3 업로드 실패 | 서버가 `FAILURE` 이력을 남기고 flow 실패. 활성 버전은 그대로 |
| S3 HEAD 권한 오류 (스케줄) | 올리지 않고 이력 없이 flow 실패 |
| 없는 버전 | flow 실패. 이력 없음 |

## 배포 순서

main 머지는 staging 만 배포합니다. prod 는 수동으로 배포해야 deployment 가 등록됩니다.

1. 서버 `deploy-batch.yml` 을 stg, prod 로 실행해 batch 이미지에 `dictionaryPublishJob` 을 넣음
2. Workflow 를 main 에 머지함 (staging 자동 배포)
3. `build.yml` 을 `environment=prod` 로 실행하고 `dictionary-publish/dictionary-publish` 등록을 확인함
4. admin-api 를 배포함. 3 보다 먼저 나가면 발행 버튼이 503 `D-24` 이고, admin-api 에 있던 정합
   스케줄러도 빠져 정합 맞추기가 멈춤

## 변경 검증

- `make check` : 임포트, deployment 수집, anchor, pytest (인자와 Job 이름 길이, 스케줄)
- prod 에서 어드민 발행 버튼을 누른 뒤 UI 의 `dictionary-publish` flow run 로그에 batch 파드
  로그가 보이고, 어드민 발행 이력에 `PUBLISH` `SUCCESS` 가 생기는지 봄
