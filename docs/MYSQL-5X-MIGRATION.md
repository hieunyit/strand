# Chuyển MySQL 5.5 / 5.6 / 5.7 lên MySQL 8.x hoặc PostgreSQL bằng Strand

Cập nhật: 2026-11-29, ứng với nhánh `main` (commit d681703).

Người mới: làm theo **mục 0** (build) rồi **mục A** (chạy thử 15 phút). Các lệnh trong hai mục này đã được chạy thật trên MySQL 5.6 → MySQL 8.4 (riêng bước 9 đã viết lại theo cách xử lý DDL hiện tại; thông báo lỗi ở đó lấy từ mã nguồn, chưa chạy lại nguyên văn). Các mục 1–11 là chi tiết cho lúc chạy thật.

Phần chung (cấu hình đầy đủ, mọi lệnh, metric, exit code) xem `docs/USAGE.md`.

## Mục lục

0. [Build và cài đặt](#0-build-và-cài-đặt)
A. [Chạy thử từ đầu đến cuối (15 phút)](#a-chạy-thử-từ-đầu-đến-cuối-15-phút)
1. [Hỗ trợ gì](#1-hỗ-trợ-gì)
2. [Chọn cách chạy](#2-chọn-cách-chạy)
3. [Chuẩn bị nguồn 5.x](#3-chuẩn-bị-nguồn-5x)
4. [Chuẩn bị đích](#4-chuẩn-bị-đích)
5. [File cấu hình](#5-file-cấu-hình)
6. [Chạy: kiểm tra trước](#6-chạy-kiểm-tra-trước)
7. [Chạy: nạp dữ liệu ban đầu và stream](#7-chạy-nạp-dữ-liệu-ban-đầu-và-stream)
8. [Theo dõi và kiểm tra dữ liệu](#8-theo-dõi-và-kiểm-tra-dữ-liệu)
9. [Cutover (promote)](#9-cutover-promote)
10. [Giới hạn và xử lý sự cố](#10-giới-hạn-và-xử-lý-sự-cố)
11. [Checklist một trang](#11-checklist-một-trang)
12. [Chạy thường trực bằng systemd](#12-chạy-thường-trực-bằng-systemd)

---

## 0. Build và cài đặt

Strand là **một file chạy duy nhất** (`strand`), không cần cài thêm thư viện. Chạy trên Linux (amd64 hoặc arm64). Máy chạy Strand chỉ cần kết nối mạng tới MySQL nguồn và CSDL đích; không cần cài trên server MySQL.

### 0.1 Build từ mã nguồn

Cần Go **1.26 trở lên** (theo `go.mod`) (`go version` để kiểm tra; tải ở https://go.dev/dl/).

```bash
git clone https://github.com/hieunyit/strand.git
cd strand
git checkout main
CGO_ENABLED=0 go build -trimpath \
  -ldflags "-s -w -X main.version=$(git describe --tags --always) -X main.commit=$(git rev-parse --short HEAD)" \
  -o strand ./cmd/strand
./strand version          # dạng: strand <tag hoặc commit> (<commit>) linux/amd64 go<phiên bản>
```

`CGO_ENABLED=0` cho ra binary tĩnh, chép sang máy Linux khác cùng kiến trúc là chạy được. Build cho arm64: thêm `GOARCH=arm64` trước `go build`.

Cài vào PATH:

```bash
sudo install -m 0755 strand /usr/local/bin/strand
strand --help             # danh sách lệnh
strand sync --help        # cờ của từng lệnh
```

### 0.2 Hoặc đóng gói `.deb` / `.rpm`

```bash
VERSION=1.0.0 scripts/package.sh          # cần mạng lần đầu (tải nfpm qua go run)
ls dist/                                  # strand_1.0.0_amd64.deb, strand-1.0.0-1.x86_64.rpm, tarball + .sha256
sudo dpkg -i dist/strand_1.0.0_amd64.deb  # hoặc: sudo rpm -i dist/strand-1.0.0-1.x86_64.rpm
```

Gói cài `/usr/bin/strand`, unit systemd `strand@.service`, user hệ thống `strand` và thư mục `/etc/strand`. Chạy bằng systemd: mục 12.

---

## A. Chạy thử từ đầu đến cuối (15 phút)

Ví dụ: MySQL 5.6 nguồn (không GTID) ở `10.0.0.11`, MySQL 8.4 đích ở `10.0.0.21`, database ứng dụng là `app`. Thay địa chỉ, mật khẩu cho đúng môi trường của bạn. Nên thử trên bản sao dữ liệu trước.

**Bước 1 — Nguồn 5.x đã bật binlog dạng ROW.** Kiểm tra:

```sql
SELECT @@log_bin, @@binlog_format, @@server_id;   -- cần: 1, ROW, khác 0
```

Nếu chưa đúng, sửa `my.cnf` theo mục 3.1 rồi restart MySQL nguồn.

**Bước 2 — Tạo user cho Strand trên nguồn** (chạy bằng root của nguồn):

```sql
CREATE USER 'strand'@'%' IDENTIFIED BY 'srcpw';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'strand'@'%';
GRANT SELECT, LOCK TABLES ON app.* TO 'strand'@'%';
```

**Bước 3 — Chuẩn bị đích 8.x** (chạy bằng root của đích):

```sql
CREATE DATABASE strand;                       -- nơi Strand lưu checkpoint (_strand_*)
CREATE USER 'strand'@'%' IDENTIFIED BY 'dstpw';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, DROP, REFERENCES ON app.*    TO 'strand'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, DROP, REFERENCES ON strand.* TO 'strand'@'%';
GRANT CONNECTION_ADMIN ON *.* TO 'strand'@'%';
```

Không cần tạo bảng `app.*` ở đích: Strand tự tạo từ cấu trúc của nguồn.

**Bước 4 — Viết file cấu hình** `legacy-app.yaml`, đặt cạnh binary:

```yaml
version: 1
name: legacy-app
source:
  kind: mysql
  host: 10.0.0.11
  port: 3306
  user: strand
  password_env: SRC_PW          # mật khẩu lấy từ biến môi trường SRC_PW
  server_id: 47001              # số bất kỳ, không trùng server_id nào trong cụm MySQL
target:
  kind: mysql
  host: 10.0.0.21
  port: 3306
  user: strand
  password_env: DST_PW
  database: strand
  commit_order: relaxed
tables:
  include: ["app.*"]
resources:
  spool: { path: ./state }      # thư mục trạng thái cục bộ; Strand tự tạo
observability:
  admin_socket: ./run/admin.sock   # để dùng strand top / verify / checkpoint
  metrics: "127.0.0.1:9464"
```

```bash
mkdir -p state run
export SRC_PW='srcpw' DST_PW='dstpw'
```

**Bước 5 — Kiểm tra trước:**

```bash
strand validate -c legacy-app.yaml
```

Kết quả mong đợi (hai dòng `warning` là bình thường với nguồn 5.6):

```
warning: source is MySQL 5.6: binlog_row_metadata is not available (...); column metadata is read from the source catalog
warning: cannot verify per-session binlog settings (... variables_by_thread ...)
2 table(s) will be created on target
Preflight validation passed for pipeline: legacy-app
```

```bash
strand plan -c legacy-app.yaml       # số row, dung lượng, ETA snapshot so với thời gian giữ binlog
```

**Bước 6 — Chạy đồng bộ** (để chạy trong cửa sổ terminal riêng, hoặc `tmux`):

```bash
strand sync -c legacy-app.yaml
```

Log in dạng JSON. Các dòng chính, theo thứ tự:

```
"source has no GTID (gtid_mode OFF or absent): running in BINLOG POSITION MODE; ..."
"logical bootstrap in binlog position mode: streaming from the current head"
"target schema initialized"
"snapshot start" / "snapshot done"        (mỗi bảng một cặp)
"bootstrap finished: pipeline synced"
```

Ứng dụng vẫn ghi vào nguồn bình thường trong lúc này.

**Bước 7 — Theo dõi** (terminal khác, cùng thư mục, cùng biến môi trường):

```bash
strand top -c legacy-app.yaml
```

```
Pipeline:   legacy-app
Trạng thái: synced
Lag:        0.000 s
```

**Bước 8 — Kiểm dữ liệu từng bảng:**

```bash
strand verify -c legacy-app.yaml --mode full --table app.customers
strand verify -c legacy-app.yaml --mode full --table app.orders
# verify app.orders (full): 3 chunks (...), 0 mismatched chunks, ..., 0 mismatches, 0 unverifiable_hot
```

`0 mismatches` là khớp.

**Bước 9 — Khi nguồn có ALTER TABLE.** Strand phân loại thay đổi:

- **Cộng thêm** (vd `ADD COLUMN` nullable hoặc có `DEFAULT`, nới `VARCHAR`, thêm index thường): với `schema.additive: auto` (mặc định) Strand tự sinh và chạy DDL tương ứng trên đích rồi đi tiếp, log `additive schema change applied to target`. Muốn duyệt cả loại này: `schema: { additive: pause }`.
- **Phá hủy** (vd `DROP COLUMN`, đổi kiểu hẹp hơn, đổi PK): `sync` ghi đề xuất vào bảng `_strand_schema_change` ở đích rồi dừng với exit 10:

```
Error [schema_change_pending]: DDL at mysql-bin.000004:2334 needs approval (destructive): ... Proposed target DDL
recorded as schema change #1. Run `strand schema diff -c <config>` to review and `strand schema approve 1 -c <config>`
to apply it on the target, then run strand sync again. DDL: "ALTER TABLE app.customers DROP COLUMN note"
```

Xem DDL đề xuất bằng `strand schema diff -c legacy-app.yaml`, áp bằng `strand schema approve 1 -c legacy-app.yaml` (hoặc tự chạy câu tương đương trên đích), rồi chạy lại `strand sync -c legacy-app.yaml`. Strand đi tiếp từ checkpoint, không mất dữ liệu. Dòng đề xuất bắt đầu bằng `-- MANUAL:` thì `approve` từ chối: áp tay trên đích. Chi tiết: `docs/USAGE.md` mục 3.4.

**Bước 10 — Dừng / chạy lại.** `Ctrl-C` dừng an toàn (log `pipeline stopped cleanly`). Chạy lại đúng lệnh ở bước 6 thì đi tiếp từ chỗ cũ, không snapshot lại.

**Bước 11 — Cutover** khi đã sẵn sàng chuyển ứng dụng sang đích. Giữ `strand sync` đang chạy, ở terminal khác:

```bash
strand promote -c legacy-app.yaml --pipeline legacy-app \
  --target "root:***@tcp(10.0.0.21:3306)/strand" \
  --fence  "root:***@tcp(10.0.0.11:3306)/" \
  --source-app-roles app_user --fence-timeout 30s --catchup-timeout 5m
```

```
Promote pipeline legacy-app thành công. Target đã mở quyền ghi.
Lưu ý nguồn MySQL cũ (...): khóa FTWRL nhả khi lệnh này thoát, read_only=ON vẫn giữ nhưng KHÔNG chặn user SUPER. ...
```

Dòng `Lưu ý` chỉ hiện với nguồn không có `super_read_only` (5.5, 5.6, 5.7 trước 5.7.8): nguồn 5.7.8 trở lên được fence bằng `super_read_only`, chặn cả user SUPER.

Sau đó: nguồn ở `read_only=1`, đích mở ghi, bộ đếm `AUTO_INCREMENT` đã chép sang đích. Trỏ ứng dụng sang đích, rồi `Ctrl-C` để dừng `strand sync`. Chi tiết: mục 9.

`--source-app-roles`: tên user MySQL của ứng dụng trên nguồn, Strand ngắt các session của user này. `--target`/`--fence` dùng user có quyền đổi `read_only` (root hoặc user có `SUPER`). Có `-c` thì ID pipeline lấy từ `name` trong file cấu hình; `--pipeline` có thể bỏ, nếu ghi thì phải trùng `name` (khác thì bị từ chối).

---

## 1. Hỗ trợ gì

| Nguồn | GTID | Chế độ của Strand | Kiểm thử tự động (e2e) |
| --- | --- | --- | --- |
| MySQL 5.5 | không có | Vị trí binlog | Có |
| MySQL 5.6 | `gtid_mode=OFF` | Vị trí binlog | Có |
| MySQL 5.6 | `gtid_mode=ON` | GTID | **Chưa có e2e**. Code cho phép nhưng nên thử kỹ trên bản sao trước |
| MySQL 5.7 | `gtid_mode=OFF` | Vị trí binlog | Có |
| MySQL 5.7 | `gtid_mode=ON` | GTID (như nguồn 8.x) | Có (đích MySQL 8.4 và PostgreSQL) |
| MySQL 5.4 trở xuống | — | Bị từ chối: `MySQL source 5.5 or later is required` | — |
| MariaDB 10.3 trở lên (chỉ sang MySQL 8.x) | (GTID MariaDB không dùng) | Vị trí binlog, xem [MARIADB-MIGRATION.md](MARIADB-MIGRATION.md) | Có, xem bảng phiên bản ở tài liệu đó |

MySQL 5.4 chưa từng có bản GA, nên không hỗ trợ.

e2e chế độ vị trí binlog mặc định chạy trên `mysql:5.5`, `mysql:5.6`, `mysql:5.7` (kill -9/chạy lại, sang PostgreSQL, seed mysqldump, `snapshot add`, DROP COLUMN, promote 5.5/5.6). Nguồn 5.7 GTID ON có bộ e2e riêng (`mysql:5.7`).

Đích: MySQL 8.4 (có e2e), MySQL 8.0 (chưa có e2e), PostgreSQL 16/17/18.

**Chế độ vị trí binlog:** Strand định danh mỗi giao dịch bằng `(file binlog, vị trí kết thúc)` thay cho GTID. Strand tự chọn chế độ này khi nguồn không có GTID và in cảnh báo:

```
source has no GTID (gtid_mode OFF or absent): running in BINLOG POSITION MODE; ...
```

Checkpoint vẫn nằm trong target. Dừng hoặc kill -9 rồi chạy lại không làm mất hay lặp dữ liệu, giống chế độ GTID.

Những gì chạy được ở chế độ vị trí binlog:

| Tính năng | Chế độ vị trí binlog | Ghi chú |
| --- | --- | --- |
| Snapshot logic + stream (`sync` không có `--start-at`) | Có | |
| `--start-at <file>:<pos>` | Có | Ví dụ `mysql-bin.000123:4567` |
| Seed từ `mysqldump` | Có | `--single-transaction --master-data=2` |
| Seed từ `mydumper` | Có | Lấy file/pos trong `metadata` |
| Seed từ XtraBackup, CLONE | **Không** | XtraBackup cần GTID; CLONE cần nguồn 8.0.17+ |
| `bootstrap.auto_seed` (tự nạp bảng không khóa và nhóm FK) | Có, đích MySQL | Cần `tables.keyless: full_row` và quyền `RELOAD` (mục 3.3). Cũng chạy với nguồn `gtid_mode=ON`: checkpoint là `Executed_Gtid_Set` đọc trong lúc giữ khóa (e2e nguồn MySQL 8.4 GTID) |
| `snapshot add` | Có | |
| ALTER / DROP COLUMN trên nguồn khi đang chạy | Có | Thay đổi cộng thêm tự áp lên đích; thay đổi phá hủy dừng (exit 10) chờ `strand schema approve` hoặc áp tay (mục A, bước 9). Strand lưu lịch sử schema nên row cũ trước DDL vẫn giải mã đúng |
| `CREATE TABLE` mới trên nguồn khi đang chạy | **Không tự động** | Phải tạo bảng ở đích bằng tay (mục 10). Nguồn có GTID (và `create_schema: auto`) thì Strand tự tạo |
| `DROP TABLE` / `TRUNCATE` bảng của pipeline | Dừng (exit 10) | Xem mục 10 |
| `verify --mode full` | Có | |
| `promote` | Có | Fence bằng `read_only` + `FLUSH TABLES WITH READ LOCK` (5.5, 5.6, 5.7 < 5.7.8) hoặc `super_read_only` (5.7.8+) (mục 9) |
| `checkpoint rewind` | **Không** | |
| Đọc từ replica / đổi sang server nguồn khác | **Không** | Vị trí binlog khác nhau trên mỗi server |
| Prefetch của `seed apply` | **Không** | Strand bỏ qua và in `note: ... prefetch is skipped` |

---

## 2. Chọn cách chạy

```
Nguồn có bật GTID (5.7 gtid_mode=ON)?
├─ Có  → làm như nguồn 8.x (docs/USAGE.md). Nạp ban đầu: snapshot logic, mysqldump hoặc mydumper
└─ Không (5.5, hoặc 5.6/5.7 gtid_mode=OFF) → chế độ vị trí binlog. Chọn một trong ba:
     A. Snapshot logic    — đơn giản nhất, không cần backup. Hợp với DB vừa và nhỏ
                            (strand plan báo ETA < 50% thời gian giữ binlog)
     B. Seed mysqldump/mydumper — DB lớn, hoặc muốn nạp nhanh bằng công cụ của bạn
     C. --start-at file:pos — bạn đã tự có một bản đích khớp nguồn tại một vị trí binlog đã biết
```

Không cần bật GTID trên nguồn cũ. Trên 5.6, đổi `gtid_mode` cần restart toàn bộ topology, nên chế độ vị trí binlog thường là lựa chọn đúng.

Bảng không có PRIMARY KEY hay unique key NOT NULL: cách A bị từ chối (`missing_pk`, kể cả khi bật `tables.keyless: full_row`, vì snapshot logic cần khóa để chia khoảng). Với `tables.keyless: full_row`, dùng cách B/C, hoặc ở đích MySQL bật thêm `bootstrap.auto_seed: true` để Strand tự nạp các bảng đó cùng nhóm FK của chúng trong cách A (mục 3.3).

---

## 3. Chuẩn bị nguồn 5.x

### 3.1 Biến server

MySQL 5.5/5.6 không có `SET PERSIST`. Đặt các biến trong `my.cnf` rồi restart. Các biến có thể đổi online thì dùng `SET GLOBAL`, rồi ghi thêm vào `my.cnf`.

```ini
[mysqld]
server-id        = 1              # khác 0, duy nhất trong cụm
log-bin          = mysql-bin      # bắt buộc; KHÔNG đổi tên này khi pipeline đang dùng
binlog_format    = ROW
binlog_row_image = FULL           # 5.6+; 5.5 không có biến này (luôn ghi đầy đủ)
expire_logs_days = 7              # thời gian giữ binlog (5.x); xem 3.2
# Chỉ khi đọc từ replica của nguồn:
# log-slave-updates = 1
```

| Biến | Cần | Ghi chú |
| --- | --- | --- |
| `log_bin` | `ON` | Thiếu thì `validate` báo `binary logging is disabled on the source` |
| `binlog_format` | `ROW` | Biến theo session: kết nối cũ của ứng dụng giữ giá trị cũ. Cho ứng dụng kết nối lại sau khi đổi |
| `binlog_row_image` | `FULL` | 5.6/5.7 |
| `server_id` | khác 0 | |
| `gtid_mode` | `ON` hoặc `OFF` | `ON_PERMISSIVE` / `OFF_PERMISSIVE` bị từ chối |
| `binlog_row_metadata` | — | Không có ở 5.x. Strand đọc tên cột, unsigned, charset và ENUM/SET từ `information_schema` |

### 3.2 Thời gian giữ binlog

5.x dùng `expire_logs_days`. Strand quy đổi thành giây.

Binlog phải còn giữ, tính từ vị trí bắt đầu, trong suốt:

- **Cách A:** toàn bộ thời gian snapshot logic. `strand plan` tính ETA và từ chối khi ETA vượt 50% thời gian giữ.
- **Cách B:** thời gian dump + chép + restore + bắt kịp.

Nếu file binlog tại vị trí bắt đầu đã bị xóa, `sync` dừng với `log_gap` (exit 5).

**Không chạy `RESET MASTER` và không đổi `log-bin` trên nguồn** khi pipeline đang dùng. Strand phát hiện vị trí binlog lùi lại hoặc đổi tên file, rồi dừng.

### 3.3 User trên nguồn

```sql
CREATE USER 'strand'@'%' IDENTIFIED BY '***';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'strand'@'%';
GRANT SELECT ON app.* TO 'strand'@'%';
-- Cách A cần LOCK TABLES để lấy watermark (5.5/5.6 không có WAIT_FOR_EXECUTED_GTID_SET):
GRANT LOCK TABLES ON app.* TO 'strand'@'%';
```

Promote cần user có `SUPER` trên nguồn, vì phải đặt `read_only` và chạy `FLUSH TABLES WITH READ LOCK`.

Bật `bootstrap.auto_seed` (tự nạp bảng không khóa và nhóm FK cascade) thì cấp thêm `GRANT RELOAD ON *.* TO 'strand'@'%';` để Strand giữ `FLUSH TABLES WITH READ LOCK` trong thời gian ngắn lúc mở ảnh nhất quán. Auto-seed chạy khi: nguồn GTID hoặc không GTID (chế độ vị trí binlog), đích MySQL, `tables.keyless: full_row`, `bootstrap.default: logical`, không `--start-at`, `binlog_row_image=FULL`, và các bảng đích của nhóm tự nạp là InnoDB, trống, không trigger. Chi tiết hành vi (nhóm FK, Group Replication, nạp lại khi bị ngắt): [MARIADB-MIGRATION.md](MARIADB-MIGRATION.md), mục "Tự nạp bảng thiếu khóa và nhóm khóa ngoại". Quyền cho `strand objects` (view, trigger, routine, event, user) ở cả hai phía: [USAGE.md](USAGE.md) mục 4.3.

---

## 4. Chuẩn bị đích

### 4.1 Đích MySQL 8.x

- Tạo database chứa metadata của Strand (bảng `_strand_*`):
  ```sql
  SET SESSION sql_log_bin=0; CREATE DATABASE IF NOT EXISTS strand; SET SESSION sql_log_bin=1;
  ```
- **Schema các bảng:**
  - Cách A và C: để `bootstrap.create_schema: auto` (mặc định). Strand tạo bảng từ `SHOW CREATE TABLE` của nguồn lúc khởi động. Nếu muốn tự kiểm DDL, chạy `strand schema init -c p.yaml --dry-run`.
  - Cách B: bản dump đã chứa DDL.
  - Tự tạo bảng đích (ví dụ đổi `latin1` của 5.7 sang `utf8mb4`): cột thuộc khóa UNIQUE phải giữ collation của nguồn, hoặc dùng collation nhị phân (`utf8mb4_0900_bin`; `utf8mb4_bin` cũng được khi collation nguồn là loại PAD SPACE như `latin1_swedish_ci`). Collation không phân biệt dấu hoặc hoa thường kiểu khác nguồn (`utf8mb4_0900_ai_ci`) có thể coi hai giá trị khác nhau ở nguồn là trùng, nên `sync` từ chối khi khởi động (exit 3, thông báo nêu cột và cách sửa).
- **Khác biệt 5.x → 8.x Strand tự xử lý:**
  - Độ rộng hiển thị số nguyên (`int(11)` của nguồn với `int` của 8.0.19+) không bị coi là lệch schema.
  - Ngày `0000-00-00`: session ghi của Strand nới `sql_mode` để giá trị này đi qua được.
  - Kiểu `TIME`/`DATETIME`/`TIMESTAMP` định dạng cũ (trước 5.6.4) được giải mã đúng.
- **Charset:** bảng `utf8` (utf8mb3) ở nguồn vẫn là `utf8mb3` ở đích nếu Strand tạo bảng. Muốn chuyển sang `utf8mb4` thì tạo bảng đích bằng tay trước khi chạy `sync`.
- User `strand` trên đích: quyền như `docs/USAGE.md` mục 4.3.

### 4.2 Đích PostgreSQL

Giống MySQL→PG ở `docs/USAGE.md` mục 3.2 (ánh xạ kiểu). Đích PG không có `sql_log_bin`, chỉ cần database và schema đích.

Ngày `0000-00-00` (hay gặp ở 5.x) PostgreSQL không biểu diễn được: mặc định `tables.zero_date: reject` dừng pipeline (exit 3). Có thể đặt `set_null` (chỉ cột nullable) hoặc `epoch` (`1970-01-01 00:00:00`), hoặc riêng từng bảng bằng `tables.zero_date_tables`. Cột thuộc khóa hàng luôn bị từ chối.

---

## 5. File cấu hình

### 5.1 MySQL 5.5/5.6 (không GTID) → MySQL 8.4

```yaml
version: 1
name: legacy-app                     # ID pipeline; giữ nguyên suốt vòng đời
source:
  kind: mysql
  host: 10.0.0.11                    # PHẢI là server có binlog sẽ đọc; không đổi server sau này
  port: 3306
  user: strand
  password_env: SRC_PW
  server_id: 47001                   # duy nhất trong cụm (Strand đăng ký như một replica)
target:
  kind: mysql
  host: 10.0.0.21
  user: strand
  password_env: DST_PW
  database: strand                   # nơi chứa bảng _strand_*
  commit_order: relaxed              # nhanh hơn; strict (mặc định) = commit đúng thứ tự của nguồn
tables:
  include: ["app.*"]
  exclude: ["app.tmp_*"]
bootstrap:
  default: logical                   # cách A. Cách B/C: seed hoặc start_at, kèm --start-at
  create_schema: auto
  logical: { chunk_rows: 5000 }
resources:
  spool: { path: /var/lib/strand/legacy-app }
  source: { iops: { soft: 600 } }    # tốc độ đọc snapshot; đổi nóng bằng strand throttle
  workers: { max: 8 }
verify: { post_seed_window: 30m }
observability:
  admin_socket: /run/strand/legacy-app/admin.sock   # systemd: nằm trong RuntimeDirectory (mục 12)
  metrics: ":9464"
  log: { level: info, format: json }
```

### 5.2 MySQL 5.7 (GTID ON) → PostgreSQL

```yaml
version: 1
name: legacy-to-pg
source: { kind: mysql, host: 10.0.0.12, user: strand, password_env: SRC_PW, server_id: 47002 }
target:
  kind: postgres
  dsn: "postgres://strand:${DST_PW}@pg-dst:5432/app?sslmode=require"
tables: { include: ["app.*"] }
resources: { spool: { path: /var/lib/strand/legacy-to-pg } }
observability: { admin_socket: /run/strand/legacy-to-pg/admin.sock, metrics: ":9465" }
```

Mật khẩu: đặt biến môi trường (`export SRC_PW=... DST_PW=...`) trước khi chạy, không ghi thẳng vào file.

TLS cho kết nối MySQL khai báo bằng `host`/`port`: thêm `tls: true` (mã hóa và kiểm chứng chỉ theo CA hệ thống và tên host) hoặc `tls: skip-verify` (mã hóa, không kiểm chứng chỉ) vào `source` hoặc `target`. Bỏ trống hoặc `false` là không dùng TLS. Khi dùng `dsn` thì ghi `tls=` trong DSN, không dùng khóa `tls`.

---

## 6. Chạy: kiểm tra trước

```bash
strand validate -c legacy-app.yaml   # exit 0 = đạt; exit 3 = bị từ chối, kèm lý do
strand doctor   -c legacy-app.yaml   # như validate + kiểm tra lúc khởi động sync, liệt kê MỌI vấn đề kèm cách sửa
strand plan     -c legacy-app.yaml   # số row, dung lượng, ETA snapshot, so với thời gian giữ binlog
```

`validate` kiểm:

- Phiên bản nguồn (MySQL ≥ 5.5, hoặc MariaDB ≥ 10.3 với đích MySQL).
- `log_bin`, `binlog_format`, `binlog_row_image`, `gtid_mode`.
- Bảng có khóa hàng (PRIMARY KEY hoặc unique key NOT NULL) và mẫu `include` có khớp bảng.
- Ánh xạ kiểu (nếu đích là PG).

`validate` dừng ở lỗi đầu tiên và không kiểm quyền. `strand doctor` (chỉ đọc) chạy mọi kiểm tra của `validate` và của bước khởi động `sync` (quyền nguồn/đích, FK, auto-seed, bảng đích có dữ liệu, thời gian giữ binlog...), in hết vấn đề một lần, mỗi vấn đề kèm câu SQL hoặc thay đổi cấu hình để sửa; exit 3 khi còn vấn đề mức `error`, `--json` cho máy đọc. Chi tiết: `docs/USAGE.md` mục 7.1a.

Lỗi thường gặp:

| Thông báo | Sửa |
| --- | --- |
| `MySQL source 5.5 or later is required` | Nguồn quá cũ |
| `binary logging is disabled on the source` | Bật `log-bin` trong `my.cnf`, restart |
| `gtid_mode must be ON (GTID mode) or OFF (binlog position mode)` | Đưa `gtid_mode` về `ON` hoặc `OFF` |
| `binlog_format must be ROW` | `SET GLOBAL binlog_format=ROW`, ghi vào `my.cnf`, cho ứng dụng kết nối lại |
| `missing_pk` | Thêm PRIMARY KEY cho bảng, hoặc `exclude` bảng đó, hoặc `tables.keyless: full_row` kèm cách B/C hay `bootstrap.auto_seed` (mục 2) |
| `bootstrap.auto_seed currently requires binlog file position mode` | Bản cũ chưa hỗ trợ auto-seed với nguồn `gtid_mode=ON`: nâng cấp Strand |
| `source gtid_mode is ON_PERMISSIVE` (hoặc `OFF_PERMISSIVE`), exit 3 | Binlog đang trộn transaction có và không có GTID: không chế độ nào của Strand đọc đúng (bản cũ chạy ở chế độ GTID và bỏ qua transaction không GTID, mất dữ liệu ở đích). Hoàn tất chuyển đổi: `SET GLOBAL gtid_mode` từng bước tới `ON` (hoặc về `OFF`) rồi Start lại |

---

## 7. Chạy: nạp dữ liệu ban đầu và stream

`sync` chạy foreground. Dùng systemd (`deploy/`, mục 12), `tmux`/`screen`, hoặc `strand sync -c ... --background` (`-d`; xem bằng `strand status -c ...`, dừng bằng `strand stop -c ...`) khi chạy thật. `Ctrl-C`/`SIGTERM` dừng an toàn (exit 0). Chạy lại cùng lệnh `strand sync -c ...` (không `--start-at`) thì tiếp tục từ checkpoint.

### 7.A Snapshot logic (không cần backup)

```bash
strand sync -c legacy-app.yaml
```

Strand làm theo thứ tự:

1. Ghi nhận vị trí hiện tại của binlog.
2. Tạo bảng ở đích.
3. Đọc từng bảng theo chunk, có điều tốc, song song với stream binlog.
4. Báo `bootstrap finished: pipeline synced`.

### 7.B Seed bằng mysqldump (nguồn không GTID)

```bash
# 1. Dump trên nguồn (5.5/5.6/5.7). --master-data=2 ghi vị trí CHANGE MASTER (dạng comment) vào file.
mysqldump -u root -p --single-transaction --master-data=2 \
  --default-character-set=utf8mb4 --databases app > dump.sql

# 2. Nạp vào đích và tạo database metadata.
mysql -h 10.0.0.21 -u root -p < dump.sql
mysql -h 10.0.0.21 -u root -p -e "SET SESSION sql_log_bin=0; CREATE DATABASE IF NOT EXISTS strand; SET SESSION sql_log_bin=1;"

# 3. Lập manifest: đọc file/pos từ dump, kiểm binlog nguồn còn phủ từ vị trí đó.
strand seed plan --type mysqldump --backup dump.sql \
  --source "root:***@tcp(10.0.0.11:3306)/" --target "root:***@tcp(10.0.0.21:3306)/" --out seed.json

# 4. Kiểm đích (prefetch tự bỏ qua ở chế độ vị trí binlog).
strand seed apply --manifest seed.json --target "root:***@tcp(10.0.0.21:3306)/" \
  --spool /var/lib/strand/legacy-app/prefetch --source "root:***@tcp(10.0.0.11:3306)/"

# 5. Chạy từ vị trí của bản dump. Đặt bootstrap.default: seed trong file cấu hình.
strand sync -c legacy-app.yaml --start-at seed --seed-manifest seed.json
```

- Ứng dụng **có thể ghi tiếp** trên nguồn trong lúc dump và restore. Các giao dịch sau vị trí dump được Strand phát lại.
- Sau khi bắt kịp, Strand chạy verify sau seed trong `verify.post_seed_window` rồi mới báo `synced`.
- **mydumper:** `--type mydumper --backup <thư mục dump> --dump-log <file stderr của mydumper>`. Vị trí lấy từ file `metadata`.
- **Nguồn 5.7 GTID ON:** dùng thêm `--set-gtid-purged=ON` và chạy `RESET MASTER` trên đích trước khi nạp. 5.7 ghi `GTID_PURGED` ở cuối file; Strand tự tính P từ vị trí `CHANGE MASTER`.

### 7.C `--start-at <file>:<pos>`

Dùng khi đích đã khớp nguồn tại một vị trí binlog bạn biết chắc, ví dụ đích từng là replica, đã `STOP SLAVE`, và bạn ghi lại `Relay_Master_Log_File`/`Exec_Master_Log_Pos`.

```bash
strand sync -c legacy-app.yaml --start-at mysql-bin.000123:4567
```

Vị trí phải là ranh giới event, trong file còn tồn tại, và không vượt cuối file. Sai thì `sync` từ chối với `not an event boundary`, `log gap` hoặc `beyond the end`.

---

## 8. Theo dõi và kiểm tra dữ liệu

```bash
strand top -c legacy-app.yaml        # trạng thái (bootstrapping/synced), lag, row/s, tiến độ snapshot
strand checkpoint show -c legacy-app.yaml
curl -s localhost:9464/metrics | grep strand_lag_seconds
```

- Trạng thái mong đợi: `bootstrapping` → `synced`.
- **Kiểm dữ liệu trước cutover:** `--mode full` không có `--table` kiểm mọi bảng của pipeline (`--table` nhận một bảng `schema.table`, không nhận wildcard). Trước cutover dùng `--require-complete`: lệnh chỉ thoát 0 khi lượt full mới phủ đủ mọi bảng trong cấu hình và không có kết quả dở:
  ```bash
  strand verify -c legacy-app.yaml --mode full --require-complete
  ```
  Kết quả `0 mismatches` là khớp. Row đang bị ghi liên tục có thể được đếm `unverifiable_hot`; đó không phải lệch. Bảng keyless chỉ so số hàng và checksum.
- **Tạm dừng / điều tốc:** `strand pause`, `strand resume`, `strand throttle set --source-iops 300`.

---

## 9. Cutover (promote)

Giữ `strand sync` chạy trong lúc promote. Có `-c` thì `--pipeline` có thể bỏ (lấy từ `name`; ghi khác `name` thì bị từ chối).

```bash
strand promote -c legacy-app.yaml --pipeline legacy-app \
  --target "strand_admin:***@tcp(10.0.0.21:3306)/strand" \
  --fence  "root:***@tcp(10.0.0.11:3306)/" \
  --source-app-roles app_user \
  --fence-timeout 30s --catchup-timeout 5m
```

Nguồn 5.7.8 trở lên được fence bằng `SET GLOBAL super_read_only = ON` (chặn cả user `SUPER`). Các bước Strand làm với nguồn 5.5 / 5.6 / 5.7 < 5.7.8 (không có `super_read_only`):

1. Đặt `read_only=ON` và giữ `FLUSH TABLES WITH READ LOCK` trên một kết nối riêng suốt quá trình promote. Lúc này cả user `SUPER` cũng không ghi được. FTWRL chờ câu lệnh và giao dịch đang chạy xong, tối đa `--fence-timeout` (mặc định 1 phút); quá hạn thì promote dừng và trả `read_only` về giá trị cũ.
2. Ngắt session của các user trong `--source-app-roles`.
3. Chờ pipeline áp nốt tới cuối binlog nguồn, tối đa `--catchup-timeout`.
4. Chuyển bộ đếm `AUTO_INCREMENT` của từng bảng từ nguồn sang đích. `-c` cung cấp `tables.rename` nếu có.
5. Mở quyền ghi trên đích.

Sau khi lệnh thoát:

- Khóa FTWRL **được nhả**. `read_only=ON` vẫn giữ, nhưng **không chặn user `SUPER`**.
- Giữ nguồn tắt, hoặc chặn kết nối ứng dụng, cho tới khi trỏ ứng dụng sang đích xong.
- Rồi dừng `strand sync` (`Ctrl-C`).

Promote bị ngắt giữa chừng thì chạy lại cùng lệnh: nó tiếp tục từ bước dở.

Không fence được nguồn (không truy cập được, thiếu `--fence`), hoặc nguồn mất kết nối sau khi đã fence nhưng trước khi xác nhận đích đã áp hết: promote dừng với `=== PROMOTE NEEDS OPERATOR DECISION ===` (exit 10), đích vẫn chưa mở ghi. Chờ nguồn quay lại rồi chạy lại lệnh, hoặc tự cô lập nguồn rồi chạy lại với `--source-fenced-externally` (có thể thiếu giao dịch chưa áp).

---

## 10. Giới hạn và xử lý sự cố

| Tình huống | Hành vi / cách xử lý |
| --- | --- |
| `CREATE TABLE` mới trên nguồn (khớp `include`) khi đang chạy, chế độ vị trí binlog | Pipeline dừng với `cannot prove source schema at CREATE ...` (exit 10). Tạo bảng ở đích bằng tay (cùng cấu trúc), rồi chạy lại `sync` |
| `DROP TABLE` bảng của pipeline trên nguồn | Dừng exit 10 (`drops pipeline table ... still exists on the target with the old rows`) khi bảng đích còn tồn tại, kể cả khi nguồn đã `CREATE` lại bảng cùng cột ngay sau đó. Drop bảng ở đích (hoặc đưa bảng vào `tables.exclude` để giữ lại) rồi chạy lại `sync`. `CREATE TABLE` sau đó được xử lý như bảng mới (ở chế độ vị trí binlog: tạo tay ở đích, dòng trên) |
| `TRUNCATE` bảng của pipeline trên nguồn | Dừng exit 10 (`TRUNCATE on replicated table ... requires resynchronization`): checkpoint không đi qua được event này. Cần đồng bộ lại bảng/pipeline |
| `RENAME` bảng của pipeline, hoặc rename một bảng từ ngoài bộ lọc vào | Dừng exit 10. Áp tay ở đích rồi chạy lại; bảng rename-vào được snapshot khi chạy lại |
| DDL khóa ngoại (`ADD/DROP FOREIGN KEY`, `DROP CONSTRAINT`, `CREATE TABLE ... REFERENCES`) trên bảng của pipeline (đích MySQL hoặc PG) | Dừng exit 10 (`foreign-key DDL ... checkpoint cannot pass this event`). Phải tạo pipeline mới từ một bản seed nhất quán lấy sau thay đổi |
| FK `ON DELETE`/`ON UPDATE` `CASCADE` hoặc `SET NULL` trong phạm vi (MySQL→MySQL) | Snapshot logic bị từ chối (`cascading foreign keys require a consistent initial copy`): dùng cách B/C, hoặc `bootstrap.auto_seed`. Khi có cascade, CDC áp theo đúng thứ tự commit của nguồn |
| Giá trị trong binlog không giải mã được (charset không hỗ trợ, giá trị sai charset của cột) | Dừng exit 3 (không tự restart vì event đó sẽ đọc lại mãi). Sửa cột, rồi snapshot lại bảng bằng `strand snapshot add` |
| Muốn thêm bảng có sẵn vào pipeline | `strand snapshot add --table app.t -c p.yaml` khi đang chạy, hoặc thêm vào `include` rồi khởi động lại |
| Muốn đọc từ replica, hoặc nguồn failover sang server khác | Không hỗ trợ ở chế độ vị trí binlog. Pipeline phải bắt đầu lại (A hoặc B) với server mới |
| `log_gap` (exit 5) | Binlog tại vị trí cần đọc đã bị xóa. Tăng `expire_logs_days`, nạp lại (A hoặc B) |
| `binlog positions are not monotonic (RESET MASTER or replaced binlog?)` | Có người `RESET MASTER` hoặc thay binlog trên nguồn. Bắt đầu lại pipeline |
| `checkpoint rewind` | Không có ở chế độ vị trí binlog |
| Manifest seed | Không chứa định danh server nguồn ở chế độ vị trí binlog. **Tự bảo đảm** dump lấy từ đúng server trong cấu hình |
| Tốc độ | Không có prefetch. Strict chậm hơn relaxed: nguồn MySQL ghi song song các batch không chung khóa rồi commit theo thứ tự nguồn (`target.strict_parallel: auto`, mặc định); khi có FK cascade ở đích MySQL thì một luồng ghi. Đích PG ở strict khoảng vài trăm giao dịch/giây |
| Exit code | 0 dừng sạch; 2 cấu hình; 3 bị từ chối; 4 bị instance khác thay; 5 dữ liệu/log; 10 cần quyết định của người vận hành (xem `docs/USAGE.md` 8.3) |

---

## 11. Checklist một trang

1. Nguồn: `log-bin`, `binlog_format=ROW`, `server-id`, `expire_logs_days` đủ dài. User `strand` có quyền ở mục 3.3.
2. Đích: MySQL 8.x hoặc PG đã chạy. Đã tạo database `strand` (MySQL). User `strand` có quyền.
3. Viết `legacy-app.yaml` (mục 5). Đặt `SRC_PW`, `DST_PW`.
4. `strand validate -c legacy-app.yaml` ra exit 0 (hoặc `strand doctor` không còn lỗi). `strand plan` ra ETA hợp lý.
5. Nạp ban đầu: chọn A (`sync`), B (mysqldump/mydumper + `seed plan` + `seed apply` + `sync --start-at seed`) hoặc C (`--start-at file:pos`).
6. Chờ `strand top` báo `synced`. Lag ổn định gần 0.
7. `strand verify -c legacy-app.yaml --mode full --require-complete`: exit 0, 0 mismatches.
8. Hẹn giờ cutover: `strand promote ...` (mục 9). Trỏ ứng dụng sang đích. Dừng `sync`. Tắt/khóa nguồn.

---

## 12. Chạy thường trực bằng systemd

Cài bằng gói (mục 0.2) thì unit `strand@.service` đã có. Cài binary tay (mục 0.1) thì chép unit và tạo user:

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin strand
sudo cp deploy/systemd/strand@.service /etc/systemd/system/   # unit gọi /usr/local/bin/strand
sudo install -d -m 0750 -o root -g strand /etc/strand
sudo systemctl daemon-reload
```

Mỗi pipeline một instance `strand@<name>`, đọc `/etc/strand/<name>.yaml` và `/etc/strand/<name>.env`:

```bash
sudo cp legacy-app.yaml /etc/strand/legacy-app.yaml
printf 'SRC_PW=srcpw\nDST_PW=dstpw\n' | sudo tee /etc/strand/legacy-app.env >/dev/null
sudo chown root:strand /etc/strand/legacy-app.*
sudo chmod 0640 /etc/strand/legacy-app.yaml; sudo chmod 0600 /etc/strand/legacy-app.env
sudo systemctl enable --now strand@legacy-app
journalctl -u strand@legacy-app -f        # xem log
strand top -c /etc/strand/legacy-app.yaml
```

Trong file cấu hình khi chạy bằng systemd, **phải** dùng đúng các đường dẫn mà unit cho phép ghi:

```yaml
resources:
  spool: { path: /var/lib/strand/legacy-app }              # StateDirectory
observability:
  admin_socket: /run/strand/legacy-app/admin.sock          # RuntimeDirectory
```

- Unit **không tự restart** khi exit 2, 3, 4, 5 hoặc 10 (lỗi cấu hình, bị từ chối hoặc giá trị binlog không giải mã được, bị instance khác thay, mất log, cần người quyết định, ví dụ DDL phá hủy ở mục A bước 9). Xử lý xong thì `sudo systemctl start strand@legacy-app`.
- Lỗi khác (mất mạng, DB restart): systemd tự chạy lại sau 10 giây; Strand đi tiếp từ checkpoint.
- Dừng: `sudo systemctl stop strand@legacy-app` (gửi SIGTERM, dừng sạch).
