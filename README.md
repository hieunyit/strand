# Strand

[English](README.en.md) · Tiếng Việt

Cập nhật: 2026-11-29, ứng với nhánh `main` (commit d681703).

Strand đồng bộ dữ liệu **một chiều** từ CSDL nguồn sang CSDL đích bằng CDC: đọc binlog (MySQL, MariaDB), logical replication (PostgreSQL) hoặc change stream (MongoDB). Sau khi đích bắt kịp, `strand promote` cutover ứng dụng sang đích. Ứng dụng vẫn ghi vào nguồn trong suốt quá trình; thời gian dừng ghi chỉ là lúc promote.

Ngoài pipeline CDC, Strand có Web UI để quản lý pipeline và một hệ thống backup tập trung (backup theo lịch, lưu S3, PITR, test restore).

## Hỗ trợ

| Nguồn → Đích | Hỗ trợ | Phiên bản đã chạy e2e |
| --- | --- | --- |
| MySQL → MySQL | Có | Nguồn 5.5, 5.6, 5.7, 8.4; đích 8.4 |
| MySQL → PostgreSQL | Có | Nguồn MySQL 5.7, 8.4; đích PG 16, 17, 18 |
| MariaDB → MySQL | Có (nguồn 10.3 trở lên) | Nguồn 10.6, 11.4 (bộ test mặc định); 10.3, 10.4, 10.5, 10.11 (chạy bằng `STRAND_E2E_MDB_IMAGE`); đích MySQL 8.4 |
| PostgreSQL → PostgreSQL | Có | PG 16, 17, 18 (snapshot logic cần nguồn PG 14+) |
| MongoDB → MongoDB | Có | 4.4, 5.0, 6.0, 7.0, 8.0 (replica set) |
| PostgreSQL → MySQL | **Không** | `sync` từ chối |
| MariaDB → PostgreSQL | **Không** | `sync` từ chối |

MySQL 8.0 làm đích được code chấp nhận nhưng chưa có e2e. Chi tiết tính năng theo từng cặp: [docs/USAGE.md §1](docs/USAGE.md#1-tổng-quan-và-ma-trận-hỗ-trợ).

## Tính năng chính

- **Không mất, không lặp dữ liệu khi dừng hoặc kill -9.** Checkpoint nằm trong DB đích và được ghi cùng transaction với dữ liệu. Chạy lại thì tiếp tục đúng chỗ.
- **Hai cách nạp dữ liệu ban đầu:** snapshot logic song song với stream (có governor điều tốc để không đè nguồn), hoặc seed từ backup (xtrabackup, clone, mydumper, mysqldump, pgBackRest, WAL-G, `strand export`).
- **Thứ tự commit như nguồn** (chế độ strict), apply song song nhiều worker.
- **DDL:** thay đổi cộng thêm được tự áp lên đích; thay đổi phá hủy, `TRUNCATE`, `DROP`/`RENAME` bảng của pipeline thì dừng với exit 10 chờ người vận hành.
- **Kiểm dữ liệu:** `verify` ba chế độ (sample, delta, full), sửa row lệch bằng `--repair fix`.
- **Cutover:** `promote` fence nguồn, chứng minh đích đã apply hết, đồng bộ sequence rồi mở ghi cho đích.
- **Bảng không khóa chính:** `tables.keyless: full_row` (cùng `bootstrap.auto_seed` với MySQL).
- **Chuyển object:** `strand objects` chép view, procedure, function, trigger, event, user và quyền (MySQL/MariaDB → MySQL).
- **Bảo mật kết nối:** TLS cho kết nối MySQL và PostgreSQL, SSH tunnel kiểm `known_hosts`. Mật khẩu chỉ qua biến môi trường hoặc file env, không qua argv.
- **Giám sát:** metric Prometheus (kể cả metric runtime Go và process), `strand top`, `strand doctor` liệt kê mọi vấn đề kèm cách sửa, exit code cố định cho từng loại lỗi.
- **Web UI:** tạo pipeline bằng wizard, start/stop/pause, xem lag, log, lỗi, audit log; REST API `/api/v1` với token.
- **Backup tập trung:** mysqldump, mydumper, pg_dump, pg_basebackup, mongodump; lưu S3 (Object Lock, mã hóa phía client), retention, PITR, test restore, thông báo.

## Build

Cần Go 1.26 trở lên.

```bash
git clone https://github.com/hieunyit/strand.git && cd strand
CGO_ENABLED=0 go build -trimpath -o strand ./cmd/strand
./strand version
sudo install -m 0755 strand /usr/local/bin/strand
```

Gói `.deb` / `.rpm` và tarball: `VERSION=1.0.0 scripts/package.sh` (kết quả ở `dist/`). Image container (kèm Web UI và các công cụ backup): `docker compose up -d --build`, xem [docs/INSTALL.md §10](docs/INSTALL.md).

## Bắt đầu nhanh

```bash
strand config init --from mysql --to mysql -o pipeline.yaml   # --from mysql|mariadb|postgres, --to mysql|postgres
export SRC_PW=... DST_PW=...        # mật khẩu qua biến môi trường, không ghi vào YAML
strand doctor   -c pipeline.yaml    # liệt kê mọi vấn đề của nguồn, đích, cấu hình
strand plan     -c pipeline.yaml    # ước lượng thời gian snapshot
strand sync     -c pipeline.yaml    # snapshot + stream (chạy thường trực, Ctrl-C dừng an toàn)
strand top      -c pipeline.yaml    # lag, throughput, tiến độ
strand verify   -c pipeline.yaml --mode full --table app.t
export STRAND_PROMOTE_FENCE_DSN=... STRAND_PROMOTE_TARGET_DSN=...   # DSN nguồn cần fence và DSN đích
strand promote  -c pipeline.yaml    # cutover: fence nguồn, chờ đích bắt kịp, mở ghi cho đích
```

MongoDB dùng nhóm lệnh `strand mongodb`, xem [docs/mongodb-cdc.md](docs/mongodb-cdc.md).

## Tài liệu

| Tài liệu | Nội dung |
| --- | --- |
| [docs/INSTALL.md](docs/INSTALL.md) | Cài đặt và vận hành CLI và Web UI trên máy Linux mới, docker compose |
| [docs/USAGE.md](docs/USAGE.md) | Tham chiếu đầy đủ: cấu hình, lệnh, metric, exit code, xử lý sự cố |
| [docs/MYSQL-5X-MIGRATION.md](docs/MYSQL-5X-MIGRATION.md) | Chuyển MySQL 5.5/5.6/5.7 lên MySQL 8.x hoặc PostgreSQL, từng bước |
| [docs/MARIADB-MIGRATION.md](docs/MARIADB-MIGRATION.md) | Chuyển MariaDB 10.3–11.4 lên MySQL 8.x, từng bước |
| [docs/mongodb-cdc.md](docs/mongodb-cdc.md) | Pipeline MongoDB → MongoDB (tiếng Anh) |
| [docs/CENTRAL-BACKUPS.md](docs/CENTRAL-BACKUPS.md) | Backup tập trung, S3, PITR, test restore (tiếng Anh) |
| [docs/API-V2.md](docs/API-V2.md) | REST API v2 (chuẩn), API token, Swagger UI ở `/api/docs` |
| [docs/WEB-API.md](docs/WEB-API.md) | REST API v1 (cũ) của Web UI |
| [docs/WEB-UI-GUIDE.md](docs/WEB-UI-GUIDE.md) | Kiến trúc và màn hình Web UI (tiếng Anh) |

Ngoài ra: `strand --help`, `strand <lệnh> --help`.
