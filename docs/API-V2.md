# Strand Web API v2

Cập nhật: 2026-11-30.

API v2 (`/api/v2`) là API chuẩn của Strand Web: mọi thao tác trên UI và các lệnh quản trị của CLI đều làm được qua API (đã có toàn bộ: token, pipeline, vòng đời, trạng thái, job, thao tác vận hành, schema, objects, repair, promote, backup, người dùng, tài khoản, settings, tunnel, archive, công cụ; còn lại xem mục 7). `/api/v1` vẫn chạy cho script cũ ([WEB-API.md](WEB-API.md)) nhưng không thêm tính năng mới.

- **Tài liệu tương tác (Swagger UI):** `https://<strand-web>/api/docs` (cần đăng nhập). Bấm **Authorize**, dán API token, rồi "Try it out" để gọi thật với quyền của token.
- **Spec OpenAPI 3.1:** `GET /api/v2/openapi.json`. Dùng với Postman, Insomnia, hoặc sinh client (`openapi-generator`). Spec được sinh từ chính bảng route trong code nên luôn khớp với server đang chạy.

## 1. Xác thực

Hai cách:

1. **API token** (cho script, CI, tích hợp): header `Authorization: Bearer strand_...`.
2. **Phiên đăng nhập của console** (cookie): các request ghi phải gửi kèm header `X-CSRF-Token` (Swagger UI tự làm việc này).

### Tạo token

- Web: **Account → My API tokens**: tên, quyền (không vượt quyền của bạn), hạn dùng (7–365 ngày, mặc định 90), mô tả. Secret chỉ hiện **một lần**.
- API: `POST /api/v2/account/tokens`.
- CLI trên máy chủ (khi chưa có token nào, ví dụ dựng CI lần đầu):

```bash
sudo strand web token create --config /etc/strand/web.yaml --user ci-bot --name "nightly verify" --role operator --expires-in-days 90
sudo strand web token list   --config /etc/strand/web.yaml [--user ci-bot] [--all]
sudo strand web token revoke --config /etc/strand/web.yaml <id>
```

Quy tắc:

- Token thuộc một người dùng và hoạt động với quyền **thấp hơn** giữa quyền của người dùng và `role` của token. Đổi vai trò người dùng xuống thấp hơn thì token cũng giảm theo.
- Token hết hạn bị từ chối với `401 token_expired`; token bị thu hồi hoặc không tồn tại: `401 unauthenticated`.
- Vô hiệu hóa người dùng thu hồi mọi token của họ. Xóa người dùng xóa luôn token.
- Mỗi lần tạo, xoay vòng, thu hồi token đều vào audit log. Lần dùng cuối và địa chỉ IP được lưu (`last_used_at`, `last_used_ip`).
- Token tạo trước bản này không có hạn: vẫn chạy, hiện nhãn "no expiry"; nên xoay vòng (`POST /api/v2/account/tokens/{id}/rotate`).
- Tài khoản dịch vụ: admin tạo người dùng (vai trò viewer/operator), rồi `POST /api/v2/users/{username}/tokens`.
- Token toàn cục kiểu cũ (`strand web token` không có lệnh con) vẫn chạy nhưng **deprecated**: không có người dùng, không giới hạn quyền, không hết hạn.

| Endpoint | Quyền | Việc |
| --- | --- | --- |
| `GET /account/tokens` | mọi người | Token của tôi |
| `POST /account/tokens` | mọi người | Tạo token (`name`, `description`, `role`, `expires_in_days`) → `201 {token, secret}` |
| `DELETE /account/tokens/{id}` | mọi người | Thu hồi token của tôi → `204` |
| `POST /account/tokens/{id}/rotate` | mọi người | Thu hồi và tạo lại cùng thuộc tính → `201 {token, secret}` |
| `GET /tokens?user=&active=` | admin | Token của mọi người dùng |
| `POST /users/{username}/tokens` | admin | Tạo token cho người dùng khác |
| `DELETE /tokens/{id}` | admin | Thu hồi bất kỳ token nào → `204` |
| `GET` / `PUT /account/preferences` | mọi người | Ngôn ngữ (`en`/`vi`) và giao diện (`auto`/`light`/`dark`) của tôi; PUT chỉ đổi trường có gửi |

## 2. Quy ước

- **Lỗi:** luôn một dạng, kể cả lỗi xác thực và quyền:

```json
{"error": {"code": "pipeline_not_found", "message": "pipeline \"x\" does not exist", "details": {}}}
```

| HTTP | `code` thường gặp |
| --- | --- |
| 400 | `invalid_request`, `confirmation_required` |
| 401 | `unauthenticated`, `token_expired` |
| 403 | `forbidden` (`details.required_role`), `csrf_rejected`, `user_required` |
| 404 | `not_found`, `pipeline_not_found`, `job_not_found`, `token_not_found`, `user_not_found` |
| 409 | `conflict`, `job_finished`, `token_revoked`, mã lỗi Strand (`pipeline_locked`...) |
| 503 | `standby` (instance không giữ lease), `unavailable` |

  Khi thao tác chạy lệnh `strand` và lệnh đó lỗi, `code` là mã lỗi của CLI (`schema_change_pending`, `missing_pk`, `log_gap`...; USAGE §8.3).
- **Danh sách:** `{"items": [...], "next_cursor": "..."}`; tham số `limit` (1–500, mặc định 50) và `cursor` (lấy từ `next_cursor` của trang trước).
- **Thao tác dài** (verify, plan, doctor, export...): `202 Accepted`, body `{"job": {...}}` và header `Location: /api/v2/jobs/{id}`. Theo dõi `GET /jobs/{id}` tới khi `job.running` là `false`; `job.exit_code` là mã thoát của lệnh `strand` (0 là thành công).
- **Thao tác nguy hiểm** (xóa pipeline...): body `{"confirm": "<tên pipeline>"}`.
- **Body JSON** chặt: trường lạ bị từ chối (`400 invalid_request`), tối đa 1 MiB.

## 3. Pipeline

| Endpoint | Quyền | Thay cho |
| --- | --- | --- |
| `GET /pipelines?tag=` | viewer | Danh sách pipeline |
| `POST /pipelines` | admin | Wizard New pipeline (cùng trường, mật khẩu lưu mã hóa trong DB) |
| `GET /pipelines/{name}` | viewer | Trang pipeline: cấu hình tóm tắt và trạng thái sống |
| `DELETE /pipelines/{name}` `{"confirm"}` | admin | Xóa (dừng trước; từ chối 409 nếu chưa chứng minh được đã dừng) |
| `GET /pipelines/{name}/config` | admin | Tải YAML |
| `PUT /pipelines/{name}/config` `{"yaml","restart","force"}` | admin | Sửa cấu hình (kiểm, sao lưu, restart tùy chọn) |
| `POST /pipelines/{name}/config/validate` | admin | Kiểm YAML không lưu |
| `GET` / `PUT /pipelines/{name}/credentials` | admin | Biến môi trường (giá trị bị che khi đọc) |
| `GET` / `PUT /pipelines/{name}/tuning` | viewer / admin | Tham số tinh chỉnh |
| `GET /pipelines/{name}/status` | viewer | `strand top` |
| `GET /pipelines/{name}/tables`, `/tables/{table}`, `/source-tables` | viewer | Tab Tables |
| `GET /pipelines/{name}/checkpoint`, `/errors`, `/logs`, `/series` | viewer | `strand checkpoint show`, tab Errors/Logs, biểu đồ |
| `POST /pipelines/{name}/start` `{"start_at"}`, `/stop`, `/restart` | operator | `strand sync --background`, `strand stop` |
| `POST /pipelines/{name}/enable`, `/disable` | admin | Bật/tắt tự chạy khi khởi động (systemd) |
| `POST /pipelines/{name}/pause`, `/resume` `{"scope":"all\|snapshot"}` | operator | `strand pause` / `resume` (`--snapshot`) |
| `GET /pipelines/{name}/jobs` | viewer | Job của pipeline |

### Thao tác vận hành

Thao tác chạy lệnh `strand` trả **202** kèm job trong body và `Location: /api/v2/jobs/{id}`; theo dõi bằng `GET /jobs/{id}/output` (mục 4). Một pipeline chỉ chạy một job một lúc: thao tác thứ hai trả 409. Thao tác qua admin socket (throttle, snapshots, rewind) cần pipeline đang chạy và trả 200 ngay. Mọi thao tác chạy đúng action của nút trên console: cùng kiểm tra, cùng dòng audit. `confirm` là tên pipeline gõ lại.

| Endpoint | Quyền | Thay cho |
| --- | --- | --- |
| `POST /pipelines/{name}/throttle` `{"source_iops"}` | operator | `strand throttle` (giới hạn mềm) |
| `POST /pipelines/{name}/snapshots` `{"tables":["db.t",...]}` | operator | `strand snapshot add` (tối đa 200 bảng, lần lượt) |
| `POST /pipelines/{name}/checkpoint/rewind` `{"to","confirm"}` | admin | `strand checkpoint rewind` |
| `POST /pipelines/{name}/verify` `{"mode","table","rate","resume"}` | operator | `strand verify` (MySQL/PG: `sample`/`full`/`delta`; MongoDB: `full`/`sample`, `table` là `database.collection`) |
| `POST /pipelines/{name}/doctor` | admin | `strand doctor` (trả báo cáo, không phải job) |
| `POST /pipelines/{name}/plan` | admin | `strand plan` |
| `POST /pipelines/{name}/export` `{"out"}` | admin | `strand export`; tải kết quả bằng `GET /jobs/{id}/download` |
| `POST /pipelines/{name}/schema/diff` `{"all"}` | admin | `strand schema diff` |
| `POST /pipelines/{name}/schema/changes/{id}/approve` `{"dry_run"}` hoặc `{"confirm"}` | admin | `strand schema approve` |
| `POST /pipelines/{name}/schema/init/dry-run` | admin | `strand schema init --dry-run` |
| `POST /pipelines/{name}/objects/list` | admin | `strand objects list` |
| `POST /pipelines/{name}/objects/apply` `{"phase":"pre\|post\|users","confirm"}` | admin | `strand objects apply` (MySQL → MySQL) |

### Repair và promote

Hai quy trình nhiều bước, giống trang Repair và Promote. `GET` trả bước hiện tại, job, tùy chọn và `can` (thao tác nào làm được lúc này).

| Endpoint | Quyền | Việc |
| --- | --- | --- |
| `GET /pipelines/{name}/repair` | viewer | Trạng thái quy trình repair |
| `POST /pipelines/{name}/repair/begin` `{"lag_threshold","table","confirm"}` | admin | Bắt đầu: chờ lag dưới ngưỡng |
| `POST /pipelines/{name}/repair/stop`, `/repair/run` `{"confirm"}`, `/repair/start`, `/repair/abort` | admin | Dừng pipeline, chạy `strand repair`, chạy lại pipeline, đóng quy trình |
| `GET /pipelines/{name}/promote` | viewer | Trạng thái promote, kể cả báo cáo rollback (bảng đã nhận ghi khi bị từ chối) |
| `POST /pipelines/{name}/promote/plan` | admin | `strand promote --dry-run` (bắt buộc trước run; kiểm quyền của tài khoản, thiếu thì job thoát 3) |
| `POST /pipelines/{name}/promote/run` `{..., "confirm"}` | admin | `strand promote` |
| `POST /pipelines/{name}/promote/failover` `{..., "confirm","confirm_again"}` | admin | Promote khi source chết (chỉ sau khi promote dừng chờ quyết định) |
| `POST /pipelines/{name}/promote/abort` | admin | Đóng quy trình; tiến độ vẫn ở `_strand_promote` |
| `POST /pipelines/{name}/promote/rollback` `{"target_user","target_password","fence_user","fence_password","confirm"}` (+ `"force":true,"confirm_again"`) | admin | `strand promote rollback` (`--force` chỉ sau khi bị từ chối) |

Body của plan/run/failover: `target_user`, `target_password`, `fence_user`, `fence_password` (tài khoản promote trên chính các máy trong cấu hình pipeline; bỏ trống = tài khoản của pipeline), hoặc `target_dsn` / `fence_dsn` khi cần tới máy khác (không gửi cùng tài khoản của phía đó), `catchup_timeout`, `fence_timeout`, `peak_rate`, `sync_interval`, `app_role`, `source_app_roles`, `schemas`, `objects_post`, `override_sequences` (`{"public.orders_id_seq": 123456}`). DSN và mật khẩu chỉ được chuyển vào biến môi trường của job: không nằm trong argv, bản ghi job, audit hay response.

## 3b. Backup, người dùng, settings, công cụ

Các route này chạy đúng handler của `/api/v1` (cùng kiểm tra, audit, dữ liệu), trả lỗi theo định dạng v2, và **quyền của mỗi route là quyền của route `/api/v1` tương ứng**. Danh sách nằm trong `items`; các trường phụ của v1 vẫn giữ (ví dụ `events` của notification rules, `overridable_fields` của policies). Danh sách nhỏ phân trang bằng `limit`/`cursor` như mục 2; `/backups` và `/backup-activity` tự phân trang với `next_cursor` của chúng. Thân response của từng mục giữ nguyên như v1.

| Nhóm | Endpoint | Ghi chú quyền |
| --- | --- | --- |
| Backup jobs | `GET`/`POST /backup-jobs`, `GET`/`PUT`/`DELETE /backup-jobs/{id}`, `GET /backup-jobs/{id}/runs`, `GET /backup-runs/{id}` (kèm log), `POST /backup-jobs/{id}/start\|stop\|run\|verify\|prune\|retention-preview\|convert-connection`, `POST /backup-runs/{id}/cancel` | xem: viewer; chạy, bật/tắt lịch, verify, xem trước retention, hủy: operator; prune, tạo/sửa/xóa: admin |
| Restore point | `GET /backups`, `/backups/summary`, `/backups/{id}`, `/status`, `/checks`, `/manifest`; `POST /backups/{id}/legal-hold\|verify\|copy`; `DELETE /backups/{id}`; `POST /backup-restores` | verify: operator; operator chỉ xóa được restore point chưa hoàn tất; legal hold, copy, restore: admin |
| Kết nối, repository, policy | `/backup-connections`, `/backup-repositories`, `/backup-policies` (CRUD, `POST .../test`, `POST /backup-policies/{id}/preview`), `POST /backup-schedules/preview` | test kết nối/repository: operator; tạo/sửa/xóa: admin |
| Thông báo | `/backup-notify-channels` (CRUD, `POST .../{id}/test`), `/backup-notify-rules` (`GET`, `POST`, `PUT` bật/tắt, `DELETE`) | admin |
| Báo cáo | `GET /backup-rpo`, `/backup-reports/compliance` (`.csv`), `/backup-tools`, `/backup-keys`, `/backup-activity` | tools, keys, activity: admin |
| Người dùng | `GET`/`POST /users`, `GET`/`DELETE /users/{username}`, `PUT /users/{username}/role`, `POST /users/{username}/disable\|enable\|reset-password`, `DELETE /users/{username}/tokens` | admin; admin cuối cùng không bị hạ quyền/tắt/xóa được |
| Tài khoản | `GET /account`, `POST /account/password`, `GET /account/sessions`, `POST /account/sessions/signout-others` | mọi người dùng |
| Settings | `GET`/`PUT /settings`, `GET /overview`, `GET /config/schema` | settings: admin |
| Công cụ | `GET`/`POST /tunnels`, `DELETE /tunnels/{id}`, `POST /archive/start\|stop`, `POST /tools/spool-inspect`, `POST /connections/test`, `POST /source/databases` | tunnel, archive, spool: admin; test kết nối: operator |

## 3c. Seed từ backup

| Endpoint | Quyền | Việc |
| --- | --- | --- |
| `POST /pipelines/{name}/seed/plan` | admin | `strand seed plan` thành job: kiểm SD-1..SD-4, ghi manifest. Body: `type` (`xtrabackup`, `mydumper`, `mysqldump`, `clone`; PG: `pgbackrest`, `walg`), `backup` (đường dẫn trên máy Strand Web), `source_dsn`, `target_dsn`, `tables`, `source_arch`, `archive_until`, `dump_log`, `allow_prerelease_tool`, `accept_unverified_lock_mode`; PG thêm `slot`, `backup_label`, `archive_info`, `tool_version`, `eta`, `retention_full`, `full_interval` |
| `GET /pipelines/{name}/seed` | admin | Manifest của lần plan gần nhất (`<state_dir>/seed/<pipeline>/seed.json`) |
| `POST /pipelines/{name}/seed/steps` | admin | `strand seed apply --print-only`: các lệnh restore native cần chạy |

DSN chỉ vào biến môi trường của job (`STRAND_SEED_SOURCE_DSN`, `STRAND_SEED_TARGET_DSN`), không vào argv, bản ghi job, audit hay response. **Không có endpoint restore**: `seed apply` thật ghi đè dữ liệu target và `--restore-cmd` chạy lệnh shell tùy ý, nên vẫn chạy bằng CLI trên máy với tới target ([USAGE.md §7.5](USAGE.md)), rồi `POST /pipelines/{name}/start` với `{"start_at":"seed"}`: Strand Web chạy `sync --start-at seed --seed-manifest <state_dir>/seed/<pipeline>/seed.json`. Manifest phải nằm đúng chỗ đó (chạy `seed apply --manifest` với đường dẫn ấy, hoặc chép `seed.json` đã apply vào); thiếu thì start (và restart, trước khi dừng pipeline) bị từ chối 400. Chế độ systemd không nhận `start_at`.

## 4. Job

| Endpoint | Quyền | Việc |
| --- | --- | --- |
| `GET /jobs?pipeline=&running=` | viewer | Danh sách job |
| `GET /jobs/{id}` | viewer | Trạng thái (kèm `verify_outcome` cho job verify) |
| `GET /jobs/{id}/output?offset=` | viewer | Output từ byte `offset`; gọi lại với `offset` trả về |
| `GET /jobs/{id}/download` | admin | Tải kết quả job export |
| `DELETE /jobs/{id}` | operator | Hủy job đang chạy |

## 5. Hệ thống

`GET /health` (`status`, `role` active/standby), `GET /version`, `GET /me` (người dùng và quyền thực tế của request), `GET /openapi.json`.

## 6. Ví dụ

```bash
export STRAND=https://strand.example.com
export TOKEN=strand_xxx            # từ Account → My API tokens, hoặc strand web token create
H=(-H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json")

curl -s "${H[@]}" $STRAND/api/v2/me
curl -s "${H[@]}" "$STRAND/api/v2/pipelines?limit=100"
curl -s "${H[@]}" $STRAND/api/v2/pipelines/orders/status
curl -s "${H[@]}" -X POST $STRAND/api/v2/pipelines/orders/pause -d '{"scope":"snapshot"}'
curl -s "${H[@]}" -X POST $STRAND/api/v2/pipelines/orders/resume -d '{}'
curl -s "${H[@]}" -X DELETE $STRAND/api/v2/pipelines/old -d '{"confirm":"old"}'
curl -s "${H[@]}" -X POST $STRAND/api/v2/pipelines/orders/throttle -d '{"source_iops":2000}'
curl -s "${H[@]}" -X POST $STRAND/api/v2/pipelines/orders/verify -d '{"mode":"delta"}' | jq -r .job.id

# Theo dõi một job tới khi xong
JOB=...; OFF=0
while :; do
  R=$(curl -s "${H[@]}" "$STRAND/api/v2/jobs/$JOB/output?offset=$OFF")
  printf '%s' "$(jq -r .data <<<"$R")"; OFF=$(jq -r .offset <<<"$R")
  [ "$(jq -r .running <<<"$R")" = false ] && break; sleep 2
done
curl -s "${H[@]}" $STRAND/api/v2/jobs/$JOB | jq .job.exit_code
```

## 7. Lộ trình

- **Giai đoạn 1 (xong):** khung v2, Swagger, API token, pipeline, vòng đời, trạng thái, job.
- **Giai đoạn 2 (xong):** throttle, snapshot add, checkpoint rewind, doctor/plan/verify (cả MongoDB), schema, objects, export, promote (và rollback), repair.
- **Giai đoạn 3 (xong):** backup, người dùng, tài khoản, settings, tunnel, archive, tools.
- **Giai đoạn 4 (xong):** seed plan và các bước restore qua API (restore thật vẫn bằng CLI), header `Deprecation` + `Link` successor trên `/api/v1`.

Những việc vẫn cần CLI trên máy chủ: cài đặt (`scripts/install.sh`, `strand web init`), khôi phục khi không còn admin (`strand web user enable`), và tiến trình `strand sync` (API điều khiển nó).
