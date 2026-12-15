# 알림 발송 실행(notification) 정책

이 문서는 서버의 알림 발송 잡 셋(`weeklyReminderJob`, `weekendExploreJob`,
`holidayExploreJob`)을 Prefect 가 k8s Job 으로 띄우는 `notification` flow 의 정책을
다룹니다. 대상 판정, 메시지 톤, 중복 방지, FCM 발송은 Team-Neki-Server
`apps/batch` 의 것이고(BACKEND-135), 여기서는 언제 무엇을 어떻게 띄우는지만 정합니다.

**이 문서가 정본입니다.** 코드와 이 문서가 어긋나면 문서가 맞고 코드가 틀린
것입니다. 동작을 바꾸려면 이 문서를 먼저 고치고 같은 PR 에서 코드를 맞춥니다.

## 잡 하나에 deployment 하나, 스케줄은 원본 그대로

flow 는 하나이고 `job_name` 파라미터만 다른 deployment 셋으로 돕니다. 스케줄은
Team-Neki-Notification 스케줄러의 cron 을 KST 로 그대로 옮깁니다.

| deployment | 잡 | 스케줄 (KST) |
|---|---|---|
| `notification/weekly-reminder` | `weeklyReminderJob` | 매일 20:00 |
| `notification/weekend-explore` | `weekendExploreJob` | 금·토·일 18:00 |
| `notification/holiday-explore` | `holidayExploreJob` | 매일 09:00. 공휴일이 아니면 서버 잡이 대상 없이 끝남 |

- `businessDate` 는 이 run 의 예약 시각(KST). 백필은 `target_date` 로 줌
- 같은 `businessDate` 로 다시 돌려도 서버 잡이 `notification_log` 로 이미 보낸
  사용자를 건너뜀. 실패 후 재실행은 남은 대상에게만 보냄
- 동시 실행은 `concurrency_limit=1` 로 막음. 같은 사용자에게 두 실행이 동시에
  보내는 것을 DB unique 제약까지 가기 전에 막음
- 처음 등록할 때 멈춘 상태(`paused=True`). Notification 앱과 동시에 돌면 같은
  시각에 두 곳에서 보내므로, 서버 batch 이미지가 잡을 갖고 Notification 앱
  스케줄러를 멈추는 시점에 UI 에서 켬. 이후 `deploy.py` 가 켠 상태를 보존함

구현 : `src/neki_workflow/flows/notification/flow.py:19` `def notification`,
`src/neki_workflow/flows/notification/flow.py:27` `cycle = target_date or cycle_date()`,
`src/neki_workflow/deployments/notification/weekly_reminder.py:21` `schedule=Cron("0 20 * * *"`,
`src/neki_workflow/deployments/notification/weekend_explore.py:21` `schedule=Cron("0 18 * * FRI,SAT,SUN"`,
`src/neki_workflow/deployments/notification/holiday_explore.py:21` `schedule=Cron("0 9 * * *"`,
`src/neki_workflow/deployments/notification/weekly_reminder.py:20` `paused=True`

## Job 계약

search-index 의 Job 계약(`docs/spec/search-index.md`)과 같습니다. 이미지
`NEKI_BATCH_IMAGE`, flow run 과 같은 네임스페이스, `backoffLimit 0`, 대기와
`activeDeadlineSeconds` 1,800초, 리소스, 하루 뒤 정리, env 셋까지 그대로입니다.
다른 점만 적습니다.

- 인자는 `--spring.batch.job.name=<잡> businessDate=<사이클>`. 잡 이름은 셋 중
  하나만 허용
- Job 이름은 `notify-<실행 시각>-<UUID hex>` (57자). 잡 종류를 넣으면 63자를 넘으므로
  label `neki-batch-job` 에 남김
- Firebase 서비스 계정 키를 Secret `prefect-workflow` 의 `FIREBASE_SERVICE_ACCOUNT_JSON`
  키에서 `/etc/firebase/firebase-service-account.json` 파일로 마운트. batch 의
  staging·prod 프로파일이 그 경로를 읽음. 키 이름은 env 이름 규칙을 따름. 점이 든
  이름이면 flow run 파드의 envFrom 이 그 키를 건너뛰며 이벤트를 남김

구현 : `src/neki_workflow/flows/notification/job.py:37` `JOBS`,
`src/neki_workflow/flows/notification/job.py:41` `FIREBASE_KEY`,
`src/neki_workflow/flows/notification/job.py:50` `def manifest`,
`src/neki_workflow/flows/notification/job.py:123` `"volumes": [`,
`src/neki_workflow/flows/notification/job.py:145` `def run_notification`

## 외부 의존과 장애

| 의존 | 없거나 죽었을 때 |
|---|---|
| `NEKI_BATCH_IMAGE` 없음 | 경고 후 끝남. flow 성공 |
| Secret 에 `FIREBASE_SERVICE_ACCOUNT_JSON` 없음 | 파드가 CreateContainerConfigError 로 안 떠 타임아웃 뒤 flow 실패 |
| batch 이미지에 잡이 없음 | 잡 실행 실패로 flow 실패 |
| FCM 키 오류 | 서버 잡이 첫 건에서 실패(`PUSH_NOT_CONFIGURED`). flow 실패 |
| 일부 사용자 발송 실패 | 서버 잡이 기록하고 다음 사용자로 넘어감. flow 성공 |

## 변경 검증

- `make check` : 임포트, deployment 수집, anchor, pytest (매니페스트, 마운트, 스케줄)
- staging 에서 `weekly-reminder-stg` 를 수동 실행해 `kubectl -n prefect-stg get jobs
  -l neki-batch-job=weeklyReminderJob` 에 Job 이 생기고 flow 로그에 batch 파드
  로그가 보이는지 봄
