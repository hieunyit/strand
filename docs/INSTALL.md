# Cài đặt và vận hành Strand (CLI + Web UI)

Cập nhật: 2026-11-29, ứng với nhánh `main` (commit d681703).

Hướng dẫn từng bước cho người vận hành cài Strand lên một máy Linux mới, tạo pipeline đầu tiên và bật Web UI. Đây là bản "làm theo", không lặp lại tham chiếu: mọi khóa cấu hình, lệnh, metric, exit code nằm ở [USAGE.md](USAGE.md); REST API ở [WEB-API.md](WEB-API.md).

Mục lục: Cài nhanh, 1 Yêu cầu và thành phần, 2 Cài đặt, 3 DB nguồn/đích, 4 Pipeline đầu tiên bằng CLI, 5 Cài Web UI, 6 Dùng Web UI, 7 Giám sát, 8 Nâng cấp, gỡ, sao lưu, 9 Sự cố thường gặp, 10 Chạy bằng docker compose (Web UI + PostgreSQL metadata).

## Cài nhanh

**Web UI chỉ chạy với PostgreSQL** (kho metadata, bắt buộc; không còn "chế độ file"). Mọi trạng thái của web (người dùng, vai trò và token, phiên đăng nhập, danh sách pipeline, nội dung cấu hình và `.env` mã hóa, trạng thái mong muốn, lịch sử và output job, wizard, cài đặt trên trang Settings, lịch sử số liệu 7 ngày, audit log chỉ-thêm) nằm trong DB: khởi động lại hay dựng lại máy không mất gì, sao lưu bằng `pg_dump` + khóa. File cấu hình pipeline trên đĩa chỉ là **bản vật chất hóa** cho tiến trình `strand` (web dựng lại từ DB lúc khởi động và trước mỗi lần chạy). Hai điều kiện bắt buộc: DSN (`database.dsn` trong `web.yaml` hoặc `STRAND_WEB_DATABASE_DSN`) và `STRAND_WEB_SECRET_KEY` (`openssl rand -hex 32`; bí mật của pipeline được mã hóa bằng khóa này). Thiếu một trong hai thì `strand web` từ chối khởi động và nói rõ phải làm gì. `web.yaml` chỉ còn giữ cấu hình khởi động: `listen`/TLS, `database`, `state_dir` (và `scan`/`pipelines:` như nguồn NHẬP một lần các file có sẵn vào DB).

```bash
# Container (PostgreSQL đi kèm), xem mục 10
cp .env.example .env    # đặt POSTGRES_PASSWORD và STRAND_WEB_SECRET_KEY (openssl rand -hex 32)
docker compose up -d --build
# Cài trên máy, PostgreSQL cục bộ do script cài (apt/dnf), khóa sinh vào /etc/strand/web.env
sudo scripts/install.sh --binary ./strand --with-web --with-postgres --generate-password
# Cài trên máy, DB có sẵn (DSN ghi vào web.yaml 0640; muốn giữ DSN ngoài file: đặt STRAND_WEB_DATABASE_DSN trong /etc/strand/web.env)
sudo scripts/install.sh --binary ./strand --with-web --database-dsn 'postgres://strand_web:PASS@db-host:5432/strand_web' --generate-password
```

Bản cài cũ đang chạy chế độ file (không có DB): bản này không khởi động được nữa cho tới khi chuyển sang PostgreSQL: mục 11.

Tạo DB bằng tay (nếu không dùng `--with-postgres`): `sudo -u postgres psql -c "CREATE ROLE strand_web LOGIN PASSWORD '<pw>'" -c "CREATE DATABASE strand_web OWNER strand_web"`.

`strand web init` mặc định nghe `127.0.0.1:8080` (chỉ máy chủ); `scripts/install.sh --with-web` mặc định mở `0.0.0.0:8080` bằng HTTP thường cho cả mạng và in cảnh báo `WARNING: the Web UI listens on 0.0.0.0:8080 over plain HTTP ...` ở cuối (xem dưới):

```bash
# Gói .deb / .rpm
sudo dpkg -i strand_<ver>_amd64.deb          # hoặc: sudo rpm -i strand-<ver>.x86_64.rpm
sudo strand web init --database-dsn 'postgres://strand_web:PASS@127.0.0.1:5432/strand_web' --enable   # gói đã sinh /etc/strand/web.env (khóa)

# Cài tay (không có gói): cần binary và repo/tarball phát hành
sudo scripts/install.sh --binary ./strand --with-web --with-postgres --generate-password
```

- `strand web init` tạo `/etc/strand/web.yaml` (root:strand 0640 khi chạy bằng root và có group `strand`; không thì 0600) và `/var/lib/strand-web` (strand:strand 0750), ghi `database.dsn` khi có `--database-dsn`, đặt tài khoản admin (`--admin-user <tên>`, mặc định `admin`) và mật khẩu admin trong DB, rồi với `--enable` chạy `systemctl enable --now strand-web` và chờ `/login` trả 200 (tối đa 30 giây). Mật khẩu (8 đến 72 ký tự): hỏi hai lần trên terminal (DB đã có admin thì không hỏi), `--password-stdin` (một dòng), hoặc `--generate-password` (in MỘT lần ra stdout, ghi lại ngay; không bị buộc đổi ở lần đăng nhập đầu). `--token` tạo thêm token API toàn cục kiểu cũ (cũng in một lần). `--if-no-admin`: chỉ đặt mật khẩu/token khi DB chưa có admin (entrypoint container dùng).
- Chạy lại an toàn: `web.yaml` có sẵn giữ nguyên `listen`/`state_dir`/`scan` (lệnh nói rõ điều này; thêm `--force` để ghi đè), chỉ mật khẩu/token được đặt lại; không đưa mật khẩu thì giữ hash cũ. Đổi mật khẩu sau này: `strand web passwd`.
- Các cờ khác: `--database-dsn`, `--listen`, `--state-dir`, `--scan` (lặp lại được; mặc định `/etc/strand/*.yaml`), `--tls-cert`/`--tls-key`, `--allow-plain-http`, `--secure-cookies`, `--trust-forwarded-for`, `--quiet`. `--listen` không phải loopback mà thiếu TLS (và không có `--allow-plain-http`) thì lệnh báo lỗi và không ghi gì.
- `scripts/install.sh` (chạy bằng root, idempotent) cài binary vào `--prefix` (mặc định `/usr/local/bin`), tạo user/group `strand`, `/etc/strand`, unit systemd vào `/etc/systemd/system` (ExecStart trỏ đúng binary), quy tắc polkit (nếu có `/etc/polkit-1/rules.d`) và ví dụ vào `/usr/local/share/doc/strand/examples`; `--with-web` cần `--database-dsn` hoặc `--with-postgres` (hoặc `database.dsn` có sẵn trong `web.yaml`, hoặc `STRAND_WEB_DATABASE_DSN`), sinh `STRAND_WEB_SECRET_KEY` một lần vào `/etc/strand/web.env` (root:strand 0640) rồi gọi tiếp `strand web init --enable` và chuyển nguyên `--listen`, `--state-dir`, `--scan`, `--database-dsn`, `--tls-cert`/`--tls-key`, `--secure-cookies`, `--trust-forwarded-for`, `--allow-plain-http`, `--generate-password`, `--password-stdin`, `--token`, `--force` (không có `--admin-user`). Thêm `--no-start` để không bật dịch vụ.
- `scripts/install.sh --with-web` mặc định: `--listen 0.0.0.0:8080 --allow-plain-http` (có `--tls-cert`/`--tls-key` thì HTTPS, không `--allow-plain-http`). Máy đã có `web.yaml` nghe loopback thì script tự chuyển sang `0.0.0.0:8080` (in dòng `listen ... -> 0.0.0.0:8080`, thêm `allow_plain_http: true` khi không có TLS). Khi không đưa `--listen` và không có TLS, script in cảnh báo cuối cùng: mật khẩu, cookie phiên và thông tin đăng nhập DB gõ vào web đi dạng rõ trên mạng; chỉ dùng trong mạng tin cậy, hoặc chạy lại với `--tls-cert`/`--tls-key`, hoặc `--listen 127.0.0.1:8080` sau proxy HTTPS. Chỉ cho máy chủ: `--listen 127.0.0.1:8080 --force`. Nhớ mở cổng 8080 trên tường lửa.
- Truy cập từ máy khác (khi nghe loopback): `ssh -L 8080:127.0.0.1:8080 user@strand-host`, mở `http://127.0.0.1:8080` (hoặc reverse proxy/TLS: mục 5.4).
- Mở thẳng cho mọi máy trong mạng nội bộ, không TLS: `sudo strand web init --listen 0.0.0.0:8080 --allow-plain-http --enable` (web.yaml có sẵn thì thêm `--force`; cài tay: `scripts/install.sh ... --with-web --listen 0.0.0.0:8080 --allow-plain-http`), rồi mở `http://<IP-máy-chủ>:8080` và mở cổng 8080 trên tường lửa. Mật khẩu, cookie phiên và token đi dạng rõ trên mạng: chỉ dùng trong mạng tin cậy; web in cảnh báo mỗi lần khởi động và trang đăng nhập cũng cảnh báo khi được mở qua HTTP thường. Có TLS thì dùng `--tls-cert`/`--tls-key` thay cho `--allow-plain-http`.

Triển khai bằng container (Web UI lưu trạng thái trong PostgreSQL, tự chạy lại pipeline khi container khởi động lại): mục 10, `cp .env.example .env && docker compose up -d --build`.

Phần dưới là cài từng bước (khi cần kiểm soát từng việc).

## 1. Yêu cầu và thành phần

- Linux có systemd (amd64 hoặc arm64). Binary tĩnh, không cần thư viện hay Internet. Web UI cũng nằm trong binary (không cần Node, CDN).
- Máy chạy Strand nối được tới source và target (mặc định MySQL 3306, PostgreSQL 5432). Strand không cần chạy trên máy DB.
- Build từ source cần Go 1.26 trở lên.
- Có `sudo` (hoặc root) để cài gói, tạo user, chép unit.

| Thành phần | Đường dẫn | Ghi chú |
| --- | --- | --- |
| Binary `strand` | `/usr/bin/strand` (gói) hoặc `/usr/local/bin/strand` (cài tay) | CLI và Web UI là cùng một binary (`strand web`) |
| Unit pipeline | `strand@<name>.service` | Một instance mỗi pipeline; đọc `/etc/strand/<name>.yaml` và `/etc/strand/<name>.env` |
| Unit Web UI | `strand-web.service` | Đọc `/etc/strand/web.yaml`; chạy `User=strand` |
| Cấu hình | `/etc/strand/` | `<name>.yaml`, `<name>.env`, `web.yaml` |
| State pipeline | `/var/lib/strand/<name>/` | systemd tạo (`StateDirectory`); spool, log chế độ nền |
| Socket quản trị | `/run/strand/<name>/admin.sock` | systemd tạo (`RuntimeDirectory`) |
| State Web UI | `/var/lib/strand-web/` | bản sao `audit.log`, file tạm của job đang chạy, `pipelines/` (spool của pipeline tạo từ web, và YAML của chúng nếu không ghi được `/etc/strand`). Trạng thái thật nằm trong PostgreSQL |
| Khóa Web UI | `/etc/strand/web.env` | `STRAND_WEB_SECRET_KEY` (root:strand 0640), nạp qua `EnvironmentFile` của `strand-web.service`; sao lưu riêng |

Checkpoint của pipeline nằm ở **target** (bảng `_strand_*`), nên mất `/var/lib/strand/<name>` không mất vị trí đồng bộ nhưng buộc snapshot lại phần local (xem mục 8).

## 2. Cài đặt

### 2a. Gói `.deb` / `.rpm`

Gói dựng bằng `VERSION=1.0.0 scripts/package.sh` (kết quả ở `dist/`: `.deb`, `.rpm`, tarball + SHA-256, cho amd64 và arm64).

```bash
sudo dpkg -i strand_<ver>_amd64.deb          # Debian/Ubuntu
sudo rpm -i strand-<ver>.x86_64.rpm          # RHEL/Rocky
strand version
```

Gói làm các việc sau (đối chiếu `packaging/scripts/*.sh`, `packaging/nfpm.yaml`):

- Tạo group và user hệ thống `strand` (home `/var/lib/strand`, shell `/usr/sbin/nologin`), không đổi user đã có.
- Tạo `/etc/strand` (root:strand, 0750) và, nếu chưa có, `/etc/strand/web.env` (root:strand 0640) chứa `STRAND_WEB_SECRET_KEY` sinh ngẫu nhiên; nâng cấp giữ nguyên file có sẵn. Gói in nhắc `sudo strand web init --database-dsn ... --enable`.
- Cài `/usr/bin/strand`, `strand@.service`, `strand-web.service` vào `/usr/lib/systemd/system/` rồi `systemctl daemon-reload`.
- Cài quy tắc polkit `/usr/share/polkit-1/rules.d/50-strand.rules`: user `strand` (Web UI) được start/stop/restart đúng các unit `strand@<name>.service`, không gì khác (mục 5.3).
- Chép tài liệu và ví dụ vào `/usr/share/doc/strand/`: `INSTALL.md`, `USAGE.md`, `examples/pipeline.yaml`, `examples/pipeline.env`, `examples/web.yaml`.
- **Không** bật pipeline hay Web UI nào.
- **Không** kéo theo công cụ backup native (mysqldump, pg_dump, ...): gói chỉ *Recommends* `postgresql-client` (deb) / `postgresql` (rpm) và *Suggests* các client khác. Backup/restore do Strand quản lý cần chúng, xem mục "Công cụ backup native" dưới đây.

#### Công cụ backup native (cài bằng gói)

Backup và restore quản lý (Web UI, `strand backup ...`) gọi công cụ của nhà cung cấp DB; thiếu thì job lỗi `tool_missing: native tool <tên> not found`. Cài client chính hãng, không dùng client mặc định của distro khi nó sai loại hoặc quá cũ:

| Method | Công cụ | Nguồn nên cài |
| --- | --- | --- |
| `mysqldump` (+ restore, PITR) | `mysqldump`, `mysql`, `mysqlbinlog` | Oracle MySQL client 8.4 LTS (repo.mysql.com). `default-mysql-client` của Debian là MariaDB, không dùng được cho MySQL 8. Server MySQL 8.0/8.1: thêm `mysqldump` của MySQL 8.0 dưới tên `mysqldump-8.0` |
| `mariadb-dump` | `mariadb-dump` (restore dùng `mysql`) | Gói `mariadb-client` của MariaDB |
| `mydumper` | `mydumper` (`myloader` để restore tay) | Bản phát hành GitHub của mydumper |
| `pg_dump`, `pg_basebackup` | `pg_dump`, `pg_restore`, `psql`, `pg_basebackup` | PGDG (apt.postgresql.org / yum.postgresql.org), major >= major của server. Server <= 16 với client 17+: thêm client 16 dưới tên `pg_dump-16`, `pg_restore-16` (pg_restore 17+ không restore được vào server <= 16) |
| `mongodump` | `mongodump`, `mongorestore` | MongoDB Database Tools |

Mặc định Strand tìm công cụ theo `PATH` của `strand-web.service`. Muốn chỉ định chính xác binary nào được chạy (ví dụ hai bản MySQL client, hoặc PostgreSQL major cụ thể thay cho `pg_wrapper`), gom chúng (file hoặc symlink) vào một thư mục và đặt `STRAND_BACKUP_TOOLS_DIR`; khi đã đặt, Strand **chỉ** tìm ở đó. File phải có quyền chạy và không được group/other ghi:

```bash
sudo install -d -m 0755 -o root -g root /opt/strand-tools
sudo ln -s /usr/bin/mysqldump /usr/bin/mysql /usr/bin/mysqlbinlog /opt/strand-tools/
sudo ln -s /usr/lib/postgresql/17/bin/{pg_dump,pg_restore,pg_basebackup,psql} /opt/strand-tools/
echo 'STRAND_BACKUP_TOOLS_DIR=/opt/strand-tools' | sudo tee -a /etc/strand/web.env
sudo systemctl restart strand-web
```

Bảng tương thích server và giới hạn đã biết (server MySQL 8.0 cần `mysqldump-8.0`; server PostgreSQL <= 16 cần `pg_dump-16` và `pg_restore-16` khi client mặc định là 17+): docs/CENTRAL-BACKUPS.md mục "Native tools". Image container (mục 10.7) có sẵn tất cả.

Lưu ý khi restore (chi tiết: docs/WEB-API.md mục "Retention, ghim khi đang đọc và các điều kiện an toàn của restore"):

- MySQL/MariaDB: restore ghi toàn bộ vào binlog của server đích, user restore không cần `SYSTEM_VARIABLES_ADMIN`. PITR chỉ nhận thời điểm giây chẵn và dừng nếu binlog có câu lệnh ghi ra ngoài database đích.
- PostgreSQL: PITR cần server 12 trở lên. Trên PG 12 trở xuống, để dọn database tạm, user cần quyền kết thúc phiên trên database đó (chủ database hoặc `pg_signal_backend`).
- Bản nâng cấp này thêm migration `024_backup_pins.sql` (bảng `backup_pins`). Web tự áp dụng lúc khởi động.

### 2b. Cài tay (binary hoặc build từ source)

```bash
git clone https://github.com/hieunyit/strand.git && cd strand
CGO_ENABLED=0 go build -trimpath -o strand ./cmd/strand
sudo install -m 0755 strand /usr/local/bin/strand

sudo groupadd --system strand
sudo useradd --system --gid strand --home-dir /var/lib/strand --no-create-home \
     --shell /usr/sbin/nologin --comment "Strand CDC" strand
sudo install -d -m 0750 -o root -g strand /etc/strand

sudo cp deploy/systemd/strand@.service deploy/systemd/strand-web.service /etc/systemd/system/
sudo cp packaging/polkit/50-strand.rules /etc/polkit-1/rules.d/     # cho Web UI start/stop strand@* (polkit >= 0.106)
sudo systemctl daemon-reload
```

Unit mẫu trong repo dùng `ExecStart=/usr/local/bin/strand ...` (khớp cách cài tay ở trên). Gói `.deb`/`.rpm` tự đổi thành `/usr/bin/strand`. Nếu để binary chỗ khác, sửa `ExecStart` trong hai unit.

## 3. Chuẩn bị DB nguồn và đích

Strand cần: user có quyền replication ở source (MySQL: `REPLICATION SLAVE, REPLICATION CLIENT`, binlog ROW, GTID khuyến nghị; PostgreSQL: `wal_level=logical` và quyền tạo slot/publication), user ghi được ở target, và (target MySQL) database metadata `strand` đã tồn tại:

```sql
CREATE DATABASE strand;
```

Chi tiết từng engine, quyền tối thiểu và các biến cần bật: [USAGE.md](USAGE.md) mục 4 (4.1 MySQL, 4.2 PostgreSQL, 4.3 Quyền) và mục 3 (chuẩn bị target). Chạy `strand validate` (mục 4) để Strand tự kiểm các điều kiện này.

## 4. Pipeline đầu tiên bằng CLI

### 4.1 Tạo file cấu hình và `.env`

```bash
sudo strand config init --from mysql --to postgres --name orders-sync \
     --source-host 10.0.0.11 --target-host 10.0.0.21 --database app \
     --systemd -o /etc/strand/orders-sync.yaml
```

`--systemd` đặt state ở `/var/lib/strand/<name>` và admin socket ở `/run/strand/<name>/admin.sock`, đúng với `StateDirectory`/`RuntimeDirectory` của `strand@.service`. Cờ khác (`--exclude`, `--snapshot-window`, `--max-parallel` — số bảng snapshot cùng lúc, `--metrics`...): [USAGE.md](USAGE.md) mục 7.0. Có thể chép `/usr/share/doc/strand/examples/pipeline.yaml` thay vì dùng `config init`. Mật khẩu không nằm trong YAML, mà đọc từ biến môi trường `SRC_PW` / `DST_PW`.

Tạo file `.env` (định dạng `KEY=VALUE` mỗi dòng, systemd nạp qua `EnvironmentFile`) và đặt quyền:

```bash
sudo cp /usr/share/doc/strand/examples/pipeline.env /etc/strand/orders-sync.env
sudoedit /etc/strand/orders-sync.env          # SRC_PW=..., DST_PW=...
sudo chown root:strand /etc/strand/orders-sync.yaml /etc/strand/orders-sync.env
sudo chmod 0640 /etc/strand/orders-sync.yaml
sudo chmod 0600 /etc/strand/orders-sync.env   # chỉ root đọc; systemd (root) nạp env rồi mới hạ xuống user strand
```

Lưu ý: `strand config init -o` ghi file mode 0600 cho chính người chạy; phải `chown`/`chmod` như trên để user `strand` đọc được YAML. Khi Web UI cần xem/sửa `.env` hoặc chạy pipeline chế độ nền với `env_file`, user `strand` phải đọc được `.env`: đổi thành `0640` (xem mục 5.3).

### 4.2 Validate và plan

Nạp `.env` vào môi trường rồi chạy (root đọc được `.env` 0600):

```bash
sudo bash -c 'set -a; . /etc/strand/orders-sync.env; set +a
  strand validate -c /etc/strand/orders-sync.yaml && strand plan -c /etc/strand/orders-sync.yaml'
```

`validate` kiểm kết nối, quyền, binlog/GTID hoặc `wal_level`, khóa hàng của bảng (PK, hoặc unique index NOT NULL; bảng thiếu khóa được in kèm lệnh `ALTER TABLE` gợi ý, xem [USAGE.md](USAGE.md) 5.1); `plan` ước lượng thời gian snapshot. Ý nghĩa kiểm tra và exit code: [USAGE.md](USAGE.md) 7.1, 7.2, 8.3.

### 4.3 Chạy

**Cách A, systemd (khuyến nghị cho production):**

```bash
sudo systemctl enable --now strand@orders-sync
systemctl status strand@orders-sync
journalctl -u strand@orders-sync -f
sudo -u strand strand top -c /etc/strand/orders-sync.yaml      # trạng thái, lag
```

Unit tự restart khi exit 1 (lỗi tạm) và **không** restart với exit 2, 3, 4, 5, 10 (cần người xử lý: sửa cấu hình, thiếu khóa hàng (`missing_pk`), đang bị khóa/fenced, `log_gap`, chờ quyết định promote); xem [USAGE.md](USAGE.md) 8.3.

**Cách B, chế độ nền (không cần unit, tiện cho thử nghiệm):**

```bash
set -a; . ./orders-sync.env; set +a
strand sync -c orders-sync.yaml --background      # hoặc -d
strand status -c orders-sync.yaml                 # còn chạy không + 5 dòng log cuối
strand stop   -c orders-sync.yaml                 # SIGTERM, chờ tối đa 150s (--timeout)
```

Log và file pid mặc định ở `<resources.spool.path>/strand.log` và `strand.pid` (đổi bằng `--log-file`, `--pid-file`). Chế độ nền **không tự restart** khi pipeline lỗi hoặc máy khởi động lại.

## 5. Cài Web UI (từng bước)

> Chỉ cần một lệnh: `sudo strand web init --enable` (xem "Cài nhanh"). Các mục 5.1 đến 5.4 là cách làm tay tương đương.

### 5.1 Tạo `web.yaml`

```bash
sudo cp /usr/share/doc/strand/examples/web.yaml /etc/strand/web.yaml     # cài tay: packaging/web.yaml.example
sudo chown root:strand /etc/strand/web.yaml; sudo chmod 0640 /etc/strand/web.yaml
```

Các khóa hay dùng (đầy đủ: [USAGE.md](USAGE.md) 7.15; file nhận khóa lạ là lỗi):

| Khóa | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `database` | (không; bắt buộc) | `dsn: postgres://...` của kho metadata (`STRAND_WEB_DATABASE_DSN` thắng); `audit: db\|file\|both` (mặc định `both`: DB và bản sao `audit.log`) |
| `listen` | `127.0.0.1:8080` | Không phải loopback (ví dụ `0.0.0.0:8080`) thì cần `tls_cert` + `tls_key`, hoặc `allow_plain_http: true` |
| `allow_plain_http` | `false` | Cho phép bind ngoài loopback bằng HTTP thường (không mã hoá; chỉ mạng tin cậy) |
| `state_dir` | `/var/lib/strand-web` | Bản sao `audit.log`, output tạm của job đang chạy (`jobs/`), spool của pipeline tạo từ web (`pipelines/`). Job, wizard, phiên... nằm trong DB |
| `scan` | (không) | Glob các file pipeline, ví dụ `/etc/strand/*.yaml`; tên pipeline = tên file bỏ `.yaml`; `<name>.env` cùng thư mục được nhận làm `env_file`; bản thân `web.yaml` bị bỏ qua. File thấy lần đầu được **nhập vào DB**; sau đó bản DB là nguồn sự thật |
| `pipelines` | (không) | Khai báo tường minh `name`, `config`, `env_file`, `systemd_unit`, `log_file`, `pid_file`; thắng `scan` cùng tên |
| `config_dir` | `/etc/strand` nếu ghi được, không thì `<state_dir>/pipelines` | Nơi ghi YAML của pipeline tạo từ web |
| `secure_cookies`, `trust_forwarded_for` | `false` | Dùng khi đứng sau reverse proxy TLS (mục 5.4) |

`scan`, `config_dir`, `secure_cookies`, `trust_forwarded_for`, `shutdown_stop_pipelines`, `sample_interval_sec`, các khóa `audit_*`, `environment_name`/`environment_tone`, `default_language` còn sửa được trên trang **Settings** (giá trị lưu trong DB thắng `web.yaml`; biến môi trường `STRAND_WEB_SECURE_COOKIES`/`STRAND_WEB_TRUST_FORWARDED_FOR` thắng cả hai). `listen`, TLS, `allow_plain_http`, `state_dir`, `database` chỉ đổi trong `web.yaml` rồi restart.

Cách quản lý một pipeline: có `systemd_unit` (hoặc, với `scan`, unit `strand@<name>` tồn tại: gói luôn cài template nên điều này thường đúng) thì dùng systemctl/journalctl; còn lại là chế độ nền (`strand sync --background`, pid/log trong spool).

### 5.2 Đặt mật khẩu, người dùng và token

Mật khẩu, người dùng và token nằm trong kho metadata PostgreSQL (không nằm trong `web.yaml`). Các lệnh dưới đọc DSN từ `web.yaml` (hoặc `STRAND_WEB_DATABASE_DSN`), nên chạy bằng user đọc được `web.yaml`:

```bash
sudo strand web passwd --config /etc/strand/web.yaml                 # admin; hỏi hai lần; 12 đến 72 ký tự, khác tên đăng nhập
sudo strand web passwd --config /etc/strand/web.yaml --user alice    # người dùng khác
sudo strand web user list --config /etc/strand/web.yaml              # add, list, disable, enable, set-role, reset-password
sudo strand web token  --config /etc/strand/web.yaml                 # tùy chọn: token API toàn cục kiểu cũ, in MỘT lần, lưu sha256
```

- Không có TTY: `echo 'mật-khẩu' | sudo strand web passwd --config /etc/strand/web.yaml`.
- Có nhiều người dùng với vai trò `admin`, `operator`, `viewer` (lệnh `strand web user ...` hoặc trang **Users**; quyền từng vai trò: [WEB-API.md](WEB-API.md) mục 2.2). Không có mật khẩu mặc định: DB chưa có mật khẩu admin thì `strand web` thoát exit 2 (`no admin password in the database ...`).
- `passwd` có hiệu lực ngay, đăng xuất mọi phiên của người dùng đó; không cần restart web. Mọi lỗi (đọc người dùng, ghi hash, hủy phiên) đều được báo và lệnh thoát khác 0.
- Token của `strand web token` có quyền admin, chỉ hiện một lần (chạy lại thì token cũ mất hiệu lực) và đã lỗi thời: phản hồi kèm header `Deprecation: true`. Nên dùng token theo người dùng tạo ở trang **My account** (`/account`), kế thừa vai trò của người tạo.

### 5.3 Quyền để web quản lý được pipeline

`strand-web.service` chạy `User=strand`, không phải root, không dùng polkit hay sudo. Vì vậy web chỉ quản lý được pipeline mà user `strand` có quyền:

| Cần | Cách |
| --- | --- |
| Đọc YAML pipeline | `/etc/strand/<name>.yaml` root:strand 0640 |
| Đọc `.env` của pipeline khai tay/quét (nhập vào DB dạng mã hóa, xem/sửa trên tab Config, nạp env cho `validate`, `verify`, chế độ nền) | Đổi `.env` thành root:strand `0640`. Pipeline tạo từ web không có `.env` trên đĩa: mật khẩu chỉ nằm mã hóa trong DB |
| Gọi admin socket | Pipeline phải chạy bằng user `strand` (unit mẫu đã vậy); socket 0700 của user khác thì web báo `unreachable`/`stopped` |
| Xem log systemd | `sudo usermod -aG systemd-journal strand`, rồi restart `strand-web` |
| Start/Stop/Restart pipeline systemd từ web | Quy tắc polkit `50-strand.rules` (gói cài sẵn; cài tay: mục 2b) cho user `strand` đúng ba động từ start/stop/restart trên `strand@<name>.service`. Unit khác, `daemon-reload` vẫn bị từ chối |
| Enable/Disable at boot từ web | **Không cấp**: quyền này (`manage-unit-files`) không giới hạn được theo unit. Web trả 502 kèm lệnh cần chạy: `sudo systemctl enable strand@<name>` |

Unit web đặt `ProtectSystem=strict`: web (và tiến trình con của nó) **chỉ ghi được** `/var/lib/strand-web` (và `/dev`, `/tmp`...), không ghi được `/etc`. Hệ quả:

- Tạo pipeline từ web: `config_dir` mặc định rơi về `/var/lib/strand-web/pipelines`; YAML (0640) nằm ở đó, spool ở `/var/lib/strand-web/pipelines/<name>/spool`. Mật khẩu/DSN không ghi ra file: chúng được mã hóa bằng `STRAND_WEB_SECRET_KEY` trong DB và đưa vào môi trường của tiến trình `strand` mỗi lần chạy. Danh sách pipeline nằm trong DB, nên còn nguyên sau khi `strand-web` restart; không cần ghi được `web.yaml`.
- Pipeline chế độ nền do web khởi động cũng chỉ ghi được dưới `/var/lib/strand-web`: spool/state của nó phải nằm ở đó (pipeline tạo từ web đã vậy). Pipeline khai tay mà spool ở chỗ khác (ví dụ `/var/lib/strand/<name>`) thì thêm drop-in `ReadWritePaths=` (dưới đây) hoặc chạy bằng `strand@<name>`.
- Sửa cấu hình trên tab Config (ghi `.bak.<timestamp>` và đổi tên file tạm trong cùng thư mục) với file ở `/etc/strand` sẽ thất bại. Muốn cho phép: tạo drop-in `sudo systemctl edit strand-web` với `[Service]` / `ReadWritePaths=/etc/strand`, và cho nhóm strand quyền ghi thư mục (`sudo chmod 0770 /etc/strand`). Đây là lựa chọn bảo mật của bạn: user `strand` khi đó sửa được mọi cấu hình pipeline. Khi lưu, file giữ mode và (nếu được) chủ sở hữu cũ; bản `.bak` không bao giờ thoáng quyền hơn bản gốc.

`strand-web.service` có `KillMode=process`: `systemctl restart|stop strand-web` chỉ dừng tiến trình web. Pipeline chế độ nền và job verify/repair/promote do web khởi động **vẫn chạy**, web mới nhận lại chúng qua pid file. Muốn dừng chúng: nút Stop trên web hoặc `strand stop -c <cfg>`. Gỡ gói thì tự `strand stop` các pipeline này (mục 8). Pipeline production vẫn nên chạy bằng `strand@<name>` (tự restart khi lỗi tạm).

### 5.4 Bật và truy cập

```bash
sudo systemctl enable --now strand-web
journalctl -u strand-web -n 20      # "strand web listening on http://127.0.0.1:8080 (audit log: ...)"
```

`strand web init` mặc định chỉ nghe loopback (`scripts/install.sh --with-web` thì mặc định cách d dưới đây). Các cách truy cập từ xa:

**a) SSH tunnel (đơn giản nhất, không cần TLS):**

```bash
ssh -L 8080:127.0.0.1:8080 user@strand-host      # rồi mở http://127.0.0.1:8080
```

**b) Reverse proxy TLS (khuyến nghị):** giữ `listen: 127.0.0.1:8080`, thêm vào `web.yaml`:

```yaml
secure_cookies: true        # cookie có cờ Secure, và web gửi Strict-Transport-Security (max-age 1 năm)
trust_forwarded_for: true   # lấy IP client là địa chỉ CUỐI của X-Forwarded-For, do proxy thêm vào (chỉ khi một proxy tin cậy đứng trước web)
```

Ví dụ nginx (TLS do nginx giữ):

```nginx
server {
    listen 443 ssl;
    server_name strand.example.internal;
    ssl_certificate     /etc/ssl/strand.crt;
    ssl_certificate_key /etc/ssl/strand.key;
    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_read_timeout 180s;      # thao tác stop/restart có thể chờ tới ~170 giây
    }
}
```

Với `trust_forwarded_for`, web lấy IP client là địa chỉ **cuối cùng** của `X-Forwarded-For` (các header lặp lại được nối lại): ghi đè bằng `$remote_addr` như trên hay nối thêm bằng `$proxy_add_x_forwarded_for` đều đúng, vì địa chỉ cuối do proxy thêm vào, client không chọn được. Điều kiện: proxy tin cậy đứng **ngay trước** web và web không nhận kết nối trực tiếp từ nơi khác (`listen` loopback); qua nhiều tầng proxy thì địa chỉ cuối là của tầng trước, mọi người dùng chung một IP khi tính giới hạn đăng nhập.

**c) TLS trực tiếp:** đặt `listen: 0.0.0.0:8443`, `tls_cert`, `tls_key` (cả hai, đọc được bởi user `strand`). Bind khác loopback mà thiếu TLS thì web từ chối khởi động (exit 2), trừ khi bật `allow_plain_http`.

**d) HTTP thường trên mọi interface (mạng nội bộ tin cậy):** `listen: 0.0.0.0:8080` và `allow_plain_http: true` (hoặc `strand web init --listen 0.0.0.0:8080 --allow-plain-http --force`). Mở `http://<IP-máy-chủ>:8080`. Không có mã hoá: mật khẩu admin, cookie phiên và token đi dạng rõ; web in cảnh báo khi khởi động và trang đăng nhập hiện cảnh báo. Giới hạn bằng tường lửa chỉ cho các máy cần vào.

## 6. Dùng Web UI

Mở URL, đăng nhập bằng tên và mật khẩu (tài khoản admin, hoặc người dùng do admin tạo). Phiên hết hạn sau 30 phút không thao tác hoặc 12 giờ; phiên nằm trong DB nên restart `strand-web` không đăng xuất ai. Giao diện tiếng Anh, chọn được tiếng Việt ở trang đăng nhập hoặc trang **My account**.

### 6.1 Điều hướng

- **Overview**: số pipeline theo trạng thái (`synced`, `bootstrapping`, `paused`, `starting`, `stopped`, `failed`, `unreachable`, `unknown`), lag lớn nhất, tổng rows/s; cảnh báo (tên pipeline không hợp lệ...) ở đầu trang.
- **Pipelines**: danh sách; **+ New pipeline**; **Jobs**: mọi job verify/repair/promote.
- Trang chi tiết một pipeline có các tab: **Graph** (Source, Assembler, Scheduler, Writer, Target kèm số liệu và biểu đồ, chọn 5 phút / 15 phút / 1 giờ, thêm 6 giờ / 24 giờ / 7 ngày từ lịch sử trong DB, điểm mới thêm trực tiếp; nút Start/Stop/Restart/Pause/Resume, Throttle), **Tables** (snapshot từng bảng, khung "Copying now" liệt kê mọi bảng đang chép song song; Snapshot add), **Checkpoint**, **Errors**, **Config**, **Logs** (bám đuôi trực tiếp, mặc định bật), **Jobs**, **Schema**, **Objects**, **Repair**, **Promote** (chỉ hiện tab hợp với cặp nguồn → đích, xem 6.4).
- Các thẻ trạng thái ở Overview bấm được (mở `/pipelines?state=failed`...). Danh sách Pipelines xếp pipeline cần chú ý lên đầu (failed, unreachable, paused...), có ô lọc theo tên/trạng thái và bấm tiêu đề cột (Name, State, Lag, Rows/s) để sắp xếp. Đầu mỗi trang có dòng cho biết chu kỳ lấy mẫu và giờ render trang (trang tĩnh: `Data as of HH:MM:SS <múi giờ>`); đầu trang pipeline có huy hiệu trạng thái, lý do (failed/paused/breaker), lag, và các nút xếp theo nhóm (Start/Resume, Pause/Restart, Stop màu đỏ); nút không áp dụng được ở trạng thái hiện tại bị mờ và có chú thích lý do. Tên tab trình duyệt: `<pipeline> · <Tab> · Strand`. Phím mũi tên chuyển giữa các tab; màn hình hẹp thì thanh điều hướng chuyển lên đầu trang.
- **Số liệu sống**: chỉ bộ lấy mẫu chạy nền của `strand web` hỏi admin socket và `/metrics` (mỗi 5 giây, mỗi pipeline một lần, có hạn giờ, lưu 1 giờ trong RAM, mất khi restart web); trang không bao giờ gọi socket nên luôn mở nhanh. Trình duyệt nhận mẫu mới qua Server-Sent Events (`/api/v1/stream`) và cập nhật số tại chỗ: không nhảy trang, không mất vị trí cuộn, ô đang gõ hay chữ đang bôi đen. Ô góc trên phải cho biết kết nối: **Live**, **Live (polling)** (SSE bị chặn, ví dụ proxy có buffering: hỏi JSON mỗi chu kỳ), **Reconnecting**, **No new data** (không có tin nào từ server quá 3 chu kỳ).
- Số ổn định: Rows/s là trung bình 30 giây (không phải tốc độ tức thời); lag hiển thị đơn vị cố định (`0.25 s`, `12.3 s`, `4m 05s`), đổi màu ở 30 s / 300 s và chỉ hết màu khi xuống dưới 80% ngưỡng; huy hiệu trạng thái chỉ đổi khi hai mẫu liên tiếp đồng ý (riêng `failed`, `stopped` đổi ngay). Khi một lần hỏi pipeline thất bại hoặc quá hạn (pipeline treo, socket bận), số cũ vẫn hiện nhưng mờ đi, kèm biểu tượng cảnh báo và "updated N s ago"; hai lần liên tiếp thì trạng thái thành `unreachable`.
- Sau reverse proxy (nginx...): tắt buffering cho `/api/v1/stream` (`proxy_buffering off;`, `proxy_read_timeout` > 15 s) để SSE chạy; không thì trang tự chuyển sang hỏi định kỳ.

### 6.2 Tạo pipeline mới từ web

`+ New pipeline` (`/pipelines/new`, chỉ admin) hoặc `POST /api/v1/pipelines` bằng JSON (trường: `name`, `from`, `to`, `source_host`, `target_host`, `source_user`, `target_user`, `source_password`, `target_password`, `source_sql_tls`, `target_sql_tls`, `database`/`databases`, `target_dsn`, `metrics`... xem [WEB-API.md](WEB-API.md)). Web:

1. Kiểm tên (`[A-Za-z0-9][A-Za-z0-9_.-]{0,62}`, không trùng) . Pipeline mới **không** có cổng `/metrics` riêng: web đọc metric qua admin socket. Chỉ khi gọi API với trường `metrics` thì cổng đó được ghi (trùng pipeline khác bị từ chối 409).
2. Lưu YAML vào DB và ghi `<config_dir>/<name>.yaml` (0640; YAML chỉ tham chiếu `password_env`, ví dụ `STRAND_PIPELINE_SOURCE_PASSWORD`). Mật khẩu (nguồn/đích PostgreSQL: cả DSN; MongoDB: URI) được mã hóa bằng `STRAND_WEB_SECRET_KEY` và chỉ lưu trong DB, **không** ghi file `.env` dạng rõ. Spool ở `<state_dir>/pipelines/<name>/spool`. Pipeline hoặc file đã tồn tại thì từ chối 409, trừ khi chọn **Overwrite** (pipeline đang chạy, hoặc pipeline systemd, vẫn bị từ chối).
3. Chạy `strand validate` và `strand plan` (mỗi lệnh có hạn giờ, nguồn/đích không trả lời thì output ghi rõ). Validate đạt thì trình duyệt **tự chuyển sang trang pipeline vừa tạo**. Validate lỗi thì pipeline vẫn được tạo (để sửa ở tab Config) nhưng kết quả là `ok: false`: trình duyệt ở lại trang tạo, hiện output validate/plan và nút **Fix in Config tab**, không có nút Start.
4. Nút **Start** ở đầu trang pipeline khởi động ở chế độ nền (`strand sync --background`), mật khẩu được giải mã từ DB vào môi trường của tiến trình. Muốn chạy bằng systemd: chép YAML về `/etc/strand/<name>.yaml`, tự tạo `/etc/strand/<name>.env` (dạng `KEY=VALUE` với đúng tên biến mà YAML tham chiếu; `strand web db export` ghi bản giải mã `pipelines/<name>.env` khi có `STRAND_WEB_SECRET_KEY`, mục 11), sửa `resources.spool.path`/`observability.admin_socket` về `/var/lib/strand/<name>` và `/run/strand/<name>/admin.sock`, rồi `systemctl enable --now strand@<name>`. Mật khẩu chứa ký tự xuống dòng bị từ chối (400).

Form có bốn bước (**Source**, **Target**, **Tables & options**, **Review**), chỉ hiện ô hợp với cặp engine đã chọn (PG chỉ sang PG, MariaDB chỉ sang MySQL; cổng tự đổi 3306/5432) và có dòng **Will copy** xem trước phạm vi:

- Bước 1 và 2 (nguồn, đích): host, cổng, user, mật khẩu, tùy chọn SSH tunnel, nút **Test source connection** / **Test target connection** (operator trở lên; qua SSH tunnel thì cần admin) và nút **List source databases**. Nguồn/đích MySQL, MariaDB, PostgreSQL có ô **TLS**: *Default* (MySQL không TLS, PostgreSQL `sslmode=prefer`), *Encrypt, don't check the certificate* (`require`), *Encrypt and check the certificate* (`verify-full`: chứng chỉ phải do CA mà máy này tin ký và khớp tên host). Lựa chọn này dùng cho cấu hình sinh ra, cho Test connection và List source databases. Nguồn PG có **Database** và **Schema** (thường `public`).
- Bước 2 (đích): đích PG có **Target database** (database PostgreSQL để chép vào; trống = cùng tên database nguồn; bắt buộc khi nguồn MySQL là `*`), phải tạo trước bằng `CREATE DATABASE`. Đích MySQL có **Strand metadata database** (`strand`, chỉ chứa checkpoint `_strand_*`, không phải dữ liệu), cũng phải tạo trước.
- Bước 3 (nguồn MySQL/MariaDB): **Databases** cần chép, cách nhau dấu phẩy, `*` = tất cả (bỏ database hệ thống). Mục "Only some tables?" (tùy chọn): **Include only** / **Skip** theo mẫu `db.bảng` (PG: `schema.bảng`), ví dụ `shop.orders` hay `shop.log_*`; để trống là lấy hết. **Tables without a usable row key**: đòi khóa hàng (mặc định) hoặc cho phép so khớp cả dòng (`keyless: full_row`); bảng không khóa cần bản chép ban đầu trên đích. Với MariaDB/MySQL → MySQL, chọn full-row và để trống **Start position** thì có thể bật tự chép bảng không khóa cùng nhóm khóa ngoại của chúng (`auto_seed`; cần bảng đích rỗng; chạy được cả với nguồn GTID lẫn binlog dạng file; nguồn MySQL cần thêm quyền `RELOAD`). **Start position of the restored copy** (tùy chọn): vị trí ghi trong bản backup đã khôi phục lên đích, Strand bắt đầu CDC ở đó và bỏ snapshot. MySQL → PostgreSQL có **MySQL zero dates** (dừng, ghi NULL, hoặc ghi 1970-01-01).
- Advanced (tùy chọn): commit order, số worker ở đích, thư mục spool.
- **Snapshot speed & safety** (tùy chọn, gập sẵn): giới hạn đọc source soft/hard (mặc định soft 600), chunk rows (mặc định tự chỉnh, 5000), **Tables in parallel** (`bootstrap.logical.max_parallel`, số bảng snapshot cùng lúc, mặc định 1; các bảng chia chung giới hạn đọc source, cần thêm RAM ≈ N × cỡ chunk và N kết nối target; bỏ qua với nguồn PostgreSQL), khung giờ snapshot (`22:00-06:00`), governor algorithm (`static|onoff|grace-v2`), lag SLO, ngưỡng breaker (tỉ lệ độ trễ query, replica lag max). Để trống là dùng mặc định. Snapshot chậm hoặc breaker mở trên source MariaDB/MySQL thì chỉnh ở đây (hoặc sau này ở tab Config).
- Bước 4 (**Review**): tóm tắt, ô **Overwrite if the pipeline already exists**, nút **Create and validate**.

Validate sẽ gợi ý `CREATE DATABASE` nếu database đích hoặc metadata chưa có, và với bảng không khóa thì gợi ý khôi phục bản backup rồi đặt `bootstrap.start_at`. Nơi lưu file và quyền ghi: mục 5.3.

### 6.3 Xem và sửa cấu hình

Tab **Config** là một **form**, không hiện và không sửa YAML. Thẻ **Settings** chia nhóm: **Source** / **Target** (host, port, user, TLS, server ID, database metadata, commit order, SSH tunnel chọn trong các SSH host đã lưu ở trang Tunnels; pipeline MongoDB: các database nguồn, database đích; nguồn/đích dùng connection string thì ghi chú chuỗi kết nối nằm mã hóa ở Pipeline credentials), **Tables** (include, exclude, đổi tên bảng ở đích mỗi dòng `app.orders = sales.orders`, bảng không khóa, FLOAT trong bảng keyless, zero date MySQL → PG), **Initial copy** (cách chép ban đầu, start position, auto-seed, tạo bảng thiếu, chunk rows, chunk timeout, số bảng song song, khung giờ, cách chép từng bảng `app.big = seed` cho `strand plan`), **Verification** (`verify.delta`, cửa sổ verify sau seed), **Speed & safety** (giới hạn đọc, governor, breaker, workers), **Logging** (log level). Mỗi ô hiện giá trị hiện có; để trống là về mặc định (hiện mờ). **Check changes** cho bảng Setting / Before / After và kết quả `strand validate`; **Save settings** chỉ gửi những ô bạn đã đổi (ô không đụng tới giữ nguyên cách viết trong file, ví dụ `tls: TRUE`, `commit_order: Strict` hiện thành lựa chọn "as written in the file"), kiểm từng ô (lỗi hiện ngay dưới ô; ký tự `$` bị từ chối vì cấu hình mở rộng biến môi trường; host không kèm cổng; user không chứa `: @ / ?`), từ chối (409) nếu cấu hình đã bị đổi từ lúc mở trang (tải lại trang rồi sửa lại), từ chối file có YAML anchor/alias hoặc nhiều document trên đường cần sửa, chạy `strand validate` với env của pipeline, giữ bản sao lưu `<file>.bak.<timestamp>`, ghi nguyên tử, giữ chú thích và các khóa khác; tùy chọn Restart. Validate lỗi thì không ghi (trừ khi chọn Save anyway). Khóa nâng cao mà form không có được liệt kê ở "Other settings in this pipeline" và giữ nguyên; sửa chúng bằng CLI hoặc API (`POST /api/v1/pipelines/{name}/config`). Nút **Download YAML** tải file (secret che `********`). Thẻ **Previous versions** (admin) liệt kê các bản `.bak` trên host này: **Compare** chạy `strand validate` và cho bảng thay đổi, **Restore** ghi lại bản đó qua cùng đường lưu (bản hiện tại thành một bản cũ mới; Pipeline credentials không đổi). `tables.mask` và `verify.full` chưa có tác dụng nên không có trên form. Viewer/operator thấy form ở chế độ chỉ đọc. Mật khẩu sửa ở thẻ **Pipeline credentials** (write-only). Mọi lần xem/sửa đều vào audit log. Đa số khóa chỉ có hiệu lực sau restart ([USAGE.md](USAGE.md) 8.1).

API của form: `GET/POST /api/v1/pipelines/{name}/tuning` ([WEB-API.md](WEB-API.md)); khóa mới của form: `source_host`, `source_port`, `source_user`, `source_tls`, `server_id`, `target_host`, `target_port`, `target_user`, `target_tls`, `target_database`, `commit_order`, `include`, `exclude`, `keyless`, `keyless_allow_float`, `zero_date`, `bootstrap_default`, `start_at`, `auto_seed`, `create_schema`, `chunk_timeout`, `log_level`, cùng các khóa tốc độ có sẵn. Kết quả có `changes` (nhóm, nhãn, trước/sau) và lỗi 400 có `fields` theo từng ô. Muốn đổi tốc độ đọc ngay thì dùng **Throttle** ở tab Graph (không ghi vào file; chỉ pipeline SQL, pipeline MongoDB không có Throttle: tốc độ copy chỉnh bằng `max_parallel` và `split_min_docs` rồi Restart, xem USAGE.md mục "Snapshot MongoDB chậm hoặc chạy ít luồng hơn `max_parallel`").

### 6.4 Thao tác

| Thao tác | Nơi | Ghi chú |
| --- | --- | --- |
| Start, Stop, Restart | đầu trang | Stop/Restart có hộp xác nhận. Chế độ systemd: `systemctl`; chế độ nền: `strand sync --background` / `strand stop` |
| Enable/Disable at boot | đầu trang | Chỉ chế độ systemd; không được polkit cấp cho web (mục 5.3), web chỉ ra lệnh `sudo systemctl ...` cần chạy |
| Pause, Resume | đầu trang | Qua admin socket |
| Pause snapshot, Resume (snapshot only), Snapshot add | tab Tables | Snapshot add: chọn bảng từ source (bảng cần PK) |
| Throttle (soft IOPS) | tab Graph | Chỉ tiến trình đang chạy, đổi ngay, không ghi vào file cấu hình. Muốn lưu lâu dài: thẻ Settings ở tab Config (6.3) |
| Checkpoint Rewind | tab Checkpoint | Chỉ MySQL → MySQL, đang chạy; gõ lại tên pipeline |
| Verify sample/full/delta | tab Jobs | Tiến trình con `strand verify ... --repair report`; mỗi pipeline tối đa **một** job (409 nếu bấm thêm); output trực tiếp ở `/jobs/<id>`, có Cancel. Pipeline MongoDB: chỉ full/sample, ô `database.collection` (trống = mọi collection) và số document mẫu |

Trang pipeline chỉ hiện tab dùng được cho cặp nguồn → đích: pipeline MongoDB chỉ có Graph, Tables, Checkpoint, Errors, Config, Logs, Jobs; **Objects** chỉ có ở MySQL → MySQL; **Repair** cần nguồn và đích cùng engine; Schema, Promote có ở mọi pipeline SQL (không còn wizard Seed: chạy `strand seed plan` / `strand seed apply` bằng CLI) (bảng đầy đủ: [USAGE.md](USAGE.md), "Tab theo loại pipeline"). Tab Jobs gồm Verify, Plan và lịch sử job.

Wizard **Repair** (bốn bước: chờ lag gần 0, Stop, Run repair, Start) và **Promote** (Check state, Promote, quyết định nếu exit 10, chuyển ứng dụng) chỉ gọi CLI `verify --repair fix` và `promote`; trạng thái lưu trong DB nên đóng trình duyệt hay restart web vẫn tiếp tục đúng bước. DSN target/fence của Promote nhập mỗi lần, không lưu, không vào audit. Đọc [USAGE.md](USAGE.md) 7.10 và 7.15 trước khi dùng trên production.

### 6.5 Tìm lỗi: Errors, Logs, trạng thái `failed`

- Tab **Errors**: WARN/ERROR gần nhất, exit code lần dừng gần nhất kèm cách xử lý (tra [USAGE.md](USAGE.md) 8.3).
- Trạng thái `failed`: pipeline đã dừng và lần chạy cuối kết thúc bằng lỗi. Với chế độ systemd lấy từ `systemctl show`; chế độ nền suy ra từ đuôi log (dòng `Error [code]: ...`, hoặc bản ghi ERROR `pipeline failed`). Trang hiện `last_exit` (mã và lý do). Đã kiểm chạy thật: pipeline chế độ nền trỏ vào MySQL không có thật báo `failed`, `exit_code: 1`, `last_error: read source gtid_mode: dial tcp ... connection refused`.
- Chế độ nền **không tự restart**: `failed` ở đây nghĩa là bạn phải sửa nguyên nhân rồi bấm **Start**.
- Tab **Logs**: `journalctl -u <unit>` (systemd) hoặc đuôi `<spool>/strand.log` (nền).

### 6.6 Audit log

Audit nằm trong bảng chỉ-thêm `audit_log` của DB, kèm bản sao `<state_dir>/audit.log` (JSON lines, 0600) khi `database.audit` là `both` (mặc định) hoặc `file`: đăng nhập (ok/denied, lý do như `bad_credentials`, `bad_password`, `rate_limited`, `account_locked`), đăng xuất, xem/sửa config, tạo pipeline và mọi thao tác ghi (dòng `started` trước khi chạy, rồi dòng kết quả kèm exit code). Không ghi được audit thì thao tác không chạy. Lưu giữ và lưu trữ: mục 12.1.

```bash
sudo tail -f /var/lib/strand-web/audit.log
```

### 6.7 Gọi API bằng token

```bash
TOKEN=...   # token tạo ở trang My account (hoặc token cũ in một lần bởi strand web token)
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/v1/overview
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/v1/pipelines
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/v1/pipelines/orders-sync/status
curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{}' \
     http://127.0.0.1:8080/api/v1/pipelines/orders-sync/actions/start
```

Token không cần cookie hay CSRF; token theo người dùng mang quyền của vai trò người tạo (viewer không Start được: 403). Đăng nhập bằng session (`GET /login` lấy cookie `strand_login`, rồi `POST /api/v1/login` với header `X-CSRF-Token` bằng giá trị cookie đó) và đầy đủ endpoint: [WEB-API.md](WEB-API.md).

## 7. Giám sát

- **Prometheus**: mỗi pipeline bật `observability.metrics: 127.0.0.1:9464` thì có `/metrics` và `/healthz` ở đó. **Mỗi pipeline một cổng riêng** (`config init` mặc định 9464 cho mọi pipeline nên pipeline thứ hai phải đổi, ví dụ 9465), nếu trùng thì pipeline thứ hai không khởi động được. Danh sách metric và ngưỡng cảnh báo gợi ý: [USAGE.md](USAGE.md) 8.2. Có web console thì không cần cổng từng pipeline: cho Prometheus scrape một chỗ là `GET /metrics` của web (gộp metric mọi pipeline và backup, xem USAGE 8.2); web đọc metric của pipeline qua admin socket, pipeline tạo từ web không còn dòng `metrics:`. Không dùng web thì bind loopback buộc Prometheus chạy cùng máy, hoặc đặt `0.0.0.0:<cổng>` kèm tường lửa.

```yaml
scrape_configs:
  - job_name: strand
    static_configs:
      - targets: ['10.0.0.5:9464', '10.0.0.5:9465']
```

- **Log**: pipeline systemd: `journalctl -u strand@<name>` (log JSON mặc định); chế độ nền: `<resources.spool.path>/strand.log`; Web UI: `journalctl -u strand-web`.
- Trạng thái nhanh: `strand top -c <cfg>` (chạy bằng user `strand`, hoặc user cùng quyền với socket quản trị), hoặc Web UI.

## 8. Nâng cấp, gỡ cài đặt, sao lưu

**Nâng cấp** (cài gói mới đè lên):

```bash
sudo dpkg -i strand_<ver_moi>_amd64.deb
sudo systemctl restart strand@orders-sync     # từng pipeline, khi thuận tiện
sudo systemctl restart strand-web
```

Pipeline đang chạy giữ binary cũ tới khi restart (an toàn nhờ checkpoint; gói in danh sách unit cần restart). `restart strand-web` không dừng các pipeline chế độ nền (mục 5.3); chúng dùng binary mới sau lần Restart kế tiếp. Cài tay: thay `/usr/local/bin/strand` rồi restart.

**Gỡ**: `sudo apt remove strand` / `sudo rpm -e strand`. Gói dừng và disable mọi `strand@*` và `strand-web`, và `strand stop` các pipeline chế độ nền (cấu hình trong `/etc/strand/*.yaml` và `/var/lib/strand-web/pipelines/*.yaml`). Gói **không** xóa `/etc/strand`, `/var/lib/strand`, `/var/lib/strand-web` hay user `strand`, kể cả khi purge. Xóa hẳn là việc của bạn:

```bash
sudo rm -rf /etc/strand /var/lib/strand /var/lib/strand-web
sudo userdel strand; sudo groupdel strand
```

Trước đó nên dừng pipeline êm (`systemctl stop strand@x`, tự ghi checkpoint) và dọn replication slot/publication ở source PG nếu không dùng nữa.

**Sao lưu** (cái cần giữ):

| Đường dẫn | Vì sao |
| --- | --- |
| Database metadata của web (`pg_dump`) | Người dùng, hash mật khẩu, token, pipeline (YAML và mật khẩu mã hóa), job, wizard, cài đặt, audit |
| `/etc/strand/web.env` | `STRAND_WEB_SECRET_KEY`: mất khóa thì mật khẩu pipeline trong DB không giải mã được; giữ ngoài bản sao lưu DB |
| `/etc/strand/*.yaml`, `*.env`, `web.yaml` | Cấu hình pipeline khai tay, mật khẩu DB (`*.env` là bí mật), cấu hình khởi động và DSN của web |
| `/var/lib/strand-web/` | Bản sao `audit.log`, spool của pipeline tạo từ web |
| `/var/lib/strand/<name>/` | State và spool cục bộ; mất thì pipeline phải snapshot lại phần local (checkpoint chính vẫn ở target) |

## 9. Xử lý sự cố thường gặp với web

| Triệu chứng | Nguyên nhân và cách xử lý |
| --- | --- |
| `strand-web` thoát ngay, log `no admin password in the database` (exit 2) | Chưa đặt mật khẩu: `sudo strand web passwd --config /etc/strand/web.yaml` (hoặc `strand web init`) |
| `strand-web` thoát ngay, log `strand web needs a PostgreSQL metadata database` | Thiếu `database.dsn`/`STRAND_WEB_DATABASE_DSN`: mục "Cài nhanh"; bản cài cũ: mục 11 |
| Log `read web config ... permission denied` | User `strand` không đọc được `web.yaml`: `sudo chown root:strand /etc/strand/web.yaml; sudo chmod 0640 /etc/strand/web.yaml` |
| `listen "0.0.0.0:..." is not a loopback address: TLS (tls_cert, tls_key) is required` | Bind khác loopback cần TLS: đặt cả `tls_cert` và `tls_key`; hoặc trong mạng tin cậy thêm `allow_plain_http: true` (`strand web init --listen 0.0.0.0:8080 --allow-plain-http --force`); hoặc dùng `127.0.0.1` + reverse proxy/SSH tunnel |
| `tls_cert and tls_key must be set together` | Thiếu một trong hai khóa |
| Pipeline hiện `unreachable` hoặc `stopped` dù đang chạy | Web (user `strand`) không đọc được YAML/`.env` hoặc không vào được admin socket vì pipeline chạy bằng user khác (ví dụ root). Chạy pipeline bằng user `strand`, kiểm quyền file; xem mục 5.3 |
| Trang chi tiết báo lỗi cấu hình (`config error`) | Web không đọc/parse được YAML pipeline; kiểm quyền và `strand validate -c` |
| Tab Logs báo lỗi `journalctl` | `sudo usermod -aG systemd-journal strand` rồi restart `strand-web` |
| Start/Stop trả 502 `Interactive authentication required` | Thiếu quy tắc polkit `50-strand.rules` (cài tay: mục 2b), hoặc polkit < 0.106 không đọc rules JS |
| Enable/Disable trả 502 | Đúng thiết kế (mục 5.3): chạy `sudo systemctl enable|disable strand@<name>` trên máy chủ |
| Lưu cấu hình lỗi `read-only file system`, hoặc pipeline nền do web khởi động lỗi ghi spool | `ProtectSystem=strict` của unit web: xem mục 5.3 (drop-in `ReadWritePaths`, hoặc đặt spool dưới `/var/lib/strand-web`) |
| `observability.admin_socket is too long: N bytes (Unix socket path limit is 107)` | Đường dẫn socket tối đa 107 byte. Đặt đường dẫn ngắn, ví dụ `/run/strand/<name>/admin.sock`. Pipeline tạo từ web tự chọn `<state_dir>/sock/<tên>.sock`, rồi `/run/strand/<tên>.sock`, rồi `<tmp>/strand-<tên>.sock` |
| Pipeline thứ hai thoát ngay với `start metrics server: listen on ...: address already in use` | Trùng cổng `observability.metrics` (lỗi này làm `sync` dừng hẳn). Mỗi pipeline một cổng; trên web, cổng trùng bị từ chối 409 |
| Đăng nhập sai nhiều lần ra `429` | Theo IP: 5 lần sai trong 1 phút thì khóa IP 1 phút, tái phạm gấp đôi (2, 4, ...), tối đa 15 phút (`too many failed attempts`; bộ đếm trong RAM, theo dõi tối đa 10.000 địa chỉ, đầy thì quên địa chỉ có lần sai cũ nhất). Theo tài khoản: mỗi 5 lần sai mật khẩu thì khóa tài khoản, lần sau gấp đôi: 1, 2, 4, 8, tối đa 15 phút (bộ đếm về 0 khi đăng nhập đúng hoặc sau 24 giờ không sai; `account is temporarily locked`, lưu trong DB, có hiệu lực ở mọi IP). Đợi hết `Retry-After` / `retry_after_s` (xem audit). Sau reverse proxy mà ai cũng bị khóa chung một IP: bật `trust_forwarded_for` (web lấy địa chỉ cuối của `X-Forwarded-For`, mục 5.4) |
| `403` khi đăng nhập/POST bằng curl | Thiếu token CSRF (mục 6.7); script nên dùng Bearer token |
| Trình duyệt báo `missing or invalid CSRF token` khi đăng nhập | Bản mới chấp nhận form đăng nhập khi trình duyệt xác nhận cùng origin (`Origin`/`Sec-Fetch-Site`), kể cả cookie `strand_login` thiếu hoặc cũ; vẫn gặp thì: tải lại trang, kiểm tra proxy giữ nguyên header `Host` (`proxy_set_header Host $host`), xem lý do trong `audit.log` (`login_csrf_rejected`, `reason`) |
| Quên mật khẩu | `sudo strand web passwd --config /etc/strand/web.yaml [--user <tên>]` (có hiệu lực ngay, mọi phiên của người dùng đó bị hủy), hoặc admin đặt lại trên trang Users / `strand web user reset-password`. Không có cách khôi phục mật khẩu cũ (chỉ lưu bcrypt hash) |
| Quên/lộ token | Token theo người dùng: thu hồi ở My account (admin: Users, "revoke tokens"). Token cũ của `strand web token`: chạy lại lệnh, token mới thay token cũ |
| Pipeline `failed` ở chế độ nền và không tự chạy lại | Đúng thiết kế: chế độ nền không có supervisor (`auto_restart=false`). Đọc `last_exit`/tab Errors, sửa nguyên nhân, bấm Start. Muốn tự restart khi lỗi tạm: dùng `strand@<name>` (`Restart=on-failure`) |
| `systemctl stop strand-web` nhưng pipeline nền vẫn chạy | Đúng thiết kế (`KillMode=process`): dừng bằng nút Stop hoặc `strand stop -c <cfg>` |

Sự cố của chính pipeline (lag, `log_gap`, `missing_pk`, exit code): [USAGE.md](USAGE.md) 8.3 và 10.2.

## 10. Chạy bằng docker compose

Triển khai thật bằng container: `compose.yaml` ở gốc repo chạy hai dịch vụ, `db` (PostgreSQL 17, lưu **metadata của Web UI**) và `web` (`strand web` + các pipeline chế độ nền chạy trong chính container này). Cần Docker Engine với Compose v2. Đây là kho metadata của web, **không** phải DB nguồn hay đích của pipeline.

### 10.1 Chạy nhanh (3 lệnh)

```bash
cp .env.example .env                       # đặt POSTGRES_PASSWORD (openssl rand -hex 24) và STRAND_WEB_SECRET_KEY (bắt buộc, openssl rand -hex 32)
docker compose up -d --build               # build image, db khỏe rồi mới chạy web
docker compose logs web | grep -A1 "GENERATED ADMIN PASSWORD"   # chỉ cần khi KHÔNG đặt STRAND_WEB_ADMIN_PASSWORD
```

Trên host, mở `http://127.0.0.1:8080` và đăng nhập bằng mật khẩu admin. Nếu `STRAND_WEB_ADMIN_PASSWORD` trống, entrypoint sinh mật khẩu ngẫu nhiên và in **một lần** ở lần khởi động đầu (khi database chưa có admin); các lần sau không in và không đổi gì. Kiểm tra: `docker compose ps` (cả hai `healthy`), `curl -s http://localhost:8080/healthz`.

### 10.2 Biến môi trường

Mọi biến nằm trong `.env.example` (kèm giải thích). Các biến chính:

| Biến | Ý nghĩa |
| --- | --- |
| `POSTGRES_PASSWORD` | Bắt buộc. Mật khẩu của `db`; nằm trong DSN dạng URL nên dùng chữ-số (`openssl rand -hex 24`). |
| `STRAND_WEB_DATABASE_DSN` | DSN metadata (compose tự dựng từ `POSTGRES_PASSWORD`). Thắng khóa `database.dsn` của `web.yaml`. Không bao giờ được ghi vào log; lỗi kết nối đã che mật khẩu. |
| `STRAND_WEB_SECRET_KEY` | **Bắt buộc.** Khóa AES-256-GCM (64 ký tự hex, hoặc base64 32 byte, hoặc passphrase từ 16 ký tự) để lưu `.env` của pipeline (mật khẩu nguồn/đích) **mã hóa** trong DB. Không đặt: compose báo lỗi ngay, web từ chối khởi động. Mất khóa thì `.env` trong DB không giải mã được: giữ khóa ngoài bản sao lưu DB. Khởi động với khóa **khác** khóa đã mã hóa các `.env` trong DB: web từ chối khởi động với lỗi nói rõ (không chạy tiếp với bản sao không giải mã được). |
| `STRAND_WEB_SECRET_KEY_PREVIOUS` | Chỉ khi **đổi khóa**: đặt khóa mới vào `STRAND_WEB_SECRET_KEY`, khóa cũ vào biến này, khởi động lại; web mã hóa lại mọi `.env` trong DB bằng khóa mới (log `re-encrypted ...`), sau đó xóa biến này. |
| `STRAND_WEB_ADMIN_USER` | Tên tài khoản admin khởi tạo (mặc định `admin`). |
| `STRAND_WEB_ADMIN_PASSWORD` hoặc `STRAND_WEB_ADMIN_PASSWORD_FILE` | Mật khẩu admin, chỉ dùng khi database chưa có admin (8 đến 72 ký tự). `_FILE` dành cho docker secrets (`/run/secrets/...`), tránh để mật khẩu lộ qua `docker inspect`. Đổi sau này: `docker compose exec web strand web passwd --user admin`; quản lý người dùng: `docker compose exec web strand web user add|list|disable|enable|set-role|reset-password`; token script: trang My account hoặc `strand web token`. |
| `STRAND_WEB_BIND`, `STRAND_WEB_PORT` | Địa chỉ/cổng publish trên host (mặc định `127.0.0.1:8080`). Bind ngoài loopback cần TLS hoặc `STRAND_WEB_ALLOW_PLAIN_HTTP=true` (10.5). |
| `STRAND_WEB_ALLOW_PLAIN_HTTP`, `STRAND_WEB_TLS_CERT`, `STRAND_WEB_TLS_KEY`, `STRAND_WEB_SECURE_COOKIES`, `STRAND_WEB_TRUST_FORWARDED_FOR` | Mạng và TLS, xem 10.5. `STRAND_WEB_SECURE_COOKIES`/`STRAND_WEB_TRUST_FORWARDED_FOR` để trống thì chỉnh trên trang Settings; đặt `true`/`false` thì biến thắng và ô trên Settings bị khóa. |
| `STRAND_WEB_SSH_KNOWN_HOSTS`, `STRAND_WEB_SSH_KEY_DIR` | SSH tunnel: file known_hosts (đường dẫn tuyệt đối; trống = `~/.ssh/known_hosts` của tài khoản chạy web) và thư mục được phép chứa khóa riêng (bắt buộc khi dùng `identity_file`), đường dẫn trong container; mount ví dụ `./ssh:/run/strand/ssh:ro`. |
| `WEB_CPUS`, `WEB_MEMORY`, `DB_CPUS`, `DB_MEMORY` | Giới hạn tài nguyên (mặc định web 2 CPU/2 GB, db 1 CPU/1 GB). Log container giới hạn 10 MB x 5 file. `WEB_MEMORY` dùng chung cho `strand web` và mọi pipeline chạy nền trong container; mỗi tiến trình tự đặt giới hạn bộ nhớ của Go bằng 70% mức này (hoặc theo `resources.memory` của pipeline), nên với nhiều pipeline có Txn cỡ MiB hãy tăng `WEB_MEMORY` (khoảng 1,2 GiB mỗi pipeline) hoặc đặt `resources.memory.soft` cho từng pipeline (USAGE 8.1). |

### 10.3 Dữ liệu nằm ở đâu (volume)

| Volume | Chứa | Ghi chú |
| --- | --- | --- |
| `pg_data` | PostgreSQL metadata: tài khoản admin (hash), phiên đăng nhập (chỉ sha256 id), danh sách pipeline + YAML cấu hình + mật khẩu/`.env` mã hóa + **trạng thái mong muốn** (running/stopped), lịch sử job, trạng thái wizard, audit log (bảng chỉ-thêm) | nguồn sự thật |
| `strand_config` (`/etc/strand`) | File cấu hình pipeline `<name>.yaml` (0640) và, với pipeline nhập từ file có `.env`, `<name>.env` (0600), được **dựng lại từ DB** trước khi validate/start nếu thiếu hoặc khác. Pipeline tạo từ web không có `.env` trên volume (mật khẩu chỉ nằm mã hóa trong DB) | thả thêm file YAML vào đây thì web tự quét (`scan`) và **đăng ký vào DB** ở lần quét đầu |
| `strand_state` (`/var/lib/strand-web`) | Spool, state, checkpoint cục bộ của pipeline, spool output job đang chạy (`jobs/<id>.log`, chuyển vào bảng `job_output` của DB rồi xóa khi job xong), bản sao `audit.log` | mất thì pipeline phải dựng lại phần local (checkpoint chính ở target) |

Pipeline chạy **trong container web** ở chế độ nền (không có systemd). Container dừng (`docker compose stop/restart`, `down`): web dừng êm các pipeline đang chạy (chờ ghi checkpoint, tối đa ~100 giây; `stop_grace_period: 120s`) mà **không đổi trạng thái mong muốn**; khi container chạy lại, web tự chạy lại mọi pipeline chế độ nền có trạng thái mong muốn `running` mà chưa chạy (audit `autostart`). Bấm Stop trên web đặt trạng thái `stopped` nên sẽ không tự chạy lại. Dừng **ngoài web** cũng vậy: `strand stop` (hoặc SIGTERM) từ CLI làm pipeline thoát êm ("pipeline stopped cleanly"), web active nhận ra (kể cả khi lúc đó web không chạy: kiểm lúc khởi động), đặt trạng thái mong muốn `stopped` (audit `desired.observed_stop`, trang ghi "stopped outside the web") và không tự chạy lại. Pipeline **chết** (thoát lỗi, bị kill/OOM) vẫn giữ `running` và được chạy lại. Phiên đăng nhập nằm trong DB nên khởi động lại web không đăng xuất ai (hạn idle 30 phút / tối đa 12 giờ như cũ).

Nguồn/đích ở máy khác: dùng IP/DNS của chúng trong cấu hình pipeline (container đi ra ngoài bình thường; MySQL nguồn phải cho phép kết nối từ host docker). Nguồn/đích là dịch vụ trên chính host docker: bỏ comment `extra_hosts: ["host.docker.internal:host-gateway"]` trong `compose.yaml` và dùng host `host.docker.internal`; hoặc `network_mode: host` cho `web` (khi đó bỏ `ports`, web nghe trực tiếp trên host, và `db` phải publish cổng 5432 cho web, DSN trỏ `127.0.0.1`). Nguồn/đích là container cùng máy: gắn `web` vào network của chúng (`networks:` ngoài) và dùng tên service.

### 10.4 Sao lưu, nâng cấp

**Sao lưu** = `pg_dump` của metadata + volume pipeline + khóa `STRAND_WEB_SECRET_KEY`:

```bash
docker compose exec -T db pg_dump -U strand -Fc strand > strand-web-$(date +%F).dump
docker run --rm -v strand_strand_config:/c -v strand_strand_state:/s -v "$PWD":/b debian:bookworm-slim \
  tar czf /b/strand-volumes-$(date +%F).tgz /c /s          # tên volume: <tên project>_<volume>, xem docker volume ls
# khôi phục metadata: docker compose exec -T db pg_restore -U strand -d strand --clean --if-exists < strand-web-XXXX.dump
```

**Nâng cấp**: `git pull && docker compose up -d --build`. Web mới áp dụng migration schema còn thiếu lúc khởi động (đánh số `NNN_tên.sql`, mỗi file một transaction, bảng `schema_migrations`, advisory lock nên hai instance khởi động cùng lúc vẫn an toàn). Pipeline được dừng êm khi container cũ dừng và tự chạy lại bằng binary mới. Nâng cấp major của PostgreSQL (17 lên 18) cần dump/restore, không đổi tag tại chỗ.

**Chuyển từ cài bằng gói (file) sang compose**: mount thư mục cũ của `state_dir` và `/etc/strand` vào đúng đường dẫn trong container; lần khởi động đầu với DSN web tự nhập trạng thái file đúng một lần (USAGE.md 7.15). Muốn xem trước và có báo cáo kiểm chứng: `docker compose run --rm web strand web db migrate --config <web.yaml cũ> --dry-run`, rồi bỏ `--dry-run` (mục 11).

### 10.5 TLS và cổng

Compose mặc định chỉ publish HTTP trên `127.0.0.1:8080` của host. Đặt `STRAND_WEB_BIND` ra ngoài loopback mà không có TLS thì container từ chối khởi động, trừ khi bạn chủ động đặt `STRAND_WEB_ALLOW_PLAIN_HTTP=true` (HTTP thường: mật khẩu và cookie không mã hóa, chỉ dùng trong mạng tin cậy). Để truy cập từ xa, dùng TLS:

- **Reverse proxy (khuyến nghị)**: đặt `STRAND_WEB_BIND=127.0.0.1`, `STRAND_WEB_SECURE_COOKIES=true`, `STRAND_WEB_TRUST_FORWARDED_FOR=true`, rồi proxy (nginx, Caddy, Traefik) kết thúc TLS và chuyển tới `127.0.0.1:8080` (mục 5.4).
- **TLS tại web**: mount chứng chỉ (`./certs:/certs:ro` trong `compose.yaml`) và đặt `STRAND_WEB_TLS_CERT=/certs/tls.crt`, `STRAND_WEB_TLS_KEY=/certs/tls.key`, `STRAND_WEB_ALLOW_PLAIN_HTTP=false`. Healthcheck tự chuyển sang HTTPS.

Nếu cần `web.yaml` riêng (ví dụ `pipelines:` khai báo tường minh), mount file vào container và đặt `STRAND_WEB_CONFIG=/etc/strand/web.yaml`: entrypoint khi đó không sinh file mà dùng file của bạn (vẫn đọc DSN và khóa từ biến môi trường).

### 10.6 Sự cố thường gặp (compose)

| Triệu chứng | Nguyên nhân / cách xử lý |
| --- | --- |
| `web` khởi động lại liên tục, log `connect to metadata database` | `db` chưa sẵn sàng hoặc sai `POSTGRES_PASSWORD` (đổi mật khẩu sau khi `pg_data` đã tạo thì không có hiệu lực: `ALTER USER strand PASSWORD '...'`, hoặc `docker compose down -v` nếu chưa có dữ liệu). Web tự thử lại tối đa 60 giây với backoff. |
| `/healthz` trả 503 | Mất kết nối DB; web vẫn chạy nhưng đăng nhập/thao tác ghi sẽ lỗi (audit từ chối thao tác ghi khi không ghi được). Pipeline đang chạy không bị ảnh hưởng. |
| `web` không khởi động, log `STRAND_WEB_SECRET_KEY does not match the key ...` | Khóa đã đổi so với lúc mã hóa `.env` trong DB. Dùng lại khóa cũ, hoặc đổi khóa đúng cách với `STRAND_WEB_SECRET_KEY_PREVIOUS` (10.2). |
| `web` không khởi động, log `STRAND_WEB_SECRET_KEY is required` | Đặt khóa trong `.env` (`openssl rand -hex 32`). Bản cài cũ chưa từng có khóa: đặt khóa mới, mọi `.env` trên volume được mã hóa vào DB ở lần lưu/nhập đầu tiên. |
| Sửa tay `/etc/strand/<name>.yaml`, bị thay bằng bản DB | DB là nguồn sự thật (mọi pipeline đã đăng ký, kể cả từ `scan`): bản sửa tay được cất thành `<name>.yaml.conflict-<thời gian>`, trang pipeline có banner **Adopt disk version** để dùng bản đó (USAGE.md 7.15 "Registry trong DB"). Nên sửa qua web (Config) hoặc API. |

### 10.7 Công cụ backup native trong image

Image `web` có sẵn mọi công cụ mà backup/restore quản lý gọi, lấy từ nguồn chính hãng, ghim phiên bản bằng `ARG` trong `Dockerfile` (repo apt xác thực bằng keyring có fingerprint ghim; file tải về kiểm SHA-256 ghim; tarball MySQL kiểm thêm chữ ký GPG của Oracle), cho cả amd64 và arm64:

| Công cụ | Phiên bản | Vị trí |
| --- | --- | --- |
| `mysqldump`, `mysql`, `mysqlbinlog` | Oracle MySQL 8.4.13 LTS | `/opt/mysql/bin`, symlink trong `/usr/local/bin` |
| `mysqldump-8.0` | Oracle MySQL 8.0.46 (chỉ mysqldump, Strand tự dùng cho server MySQL 8.0/8.1) | `/opt/mysql-8.0/bin` |
| `mariadb-dump`, `mariadb`, `mariadb-binlog` | MariaDB 12.3.4 LTS (repo MariaDB) | `/usr/bin` |
| `pg_dump`, `pg_restore`, `pg_basebackup`, `psql` | PostgreSQL 19.0 (PGDG) | `/usr/lib/postgresql/19/bin`, symlink trong `/usr/local/bin` |
| `pg_dump-16`, `pg_restore-16` | PostgreSQL 16.16 (PGDG; Strand tự dùng cho server PostgreSQL <= 16, kể cả restore/test restore) | `/usr/lib/postgresql/16/bin` |
| `mongodump`, `mongorestore` | MongoDB Database Tools 100.20.1 | `/usr/bin` |
| `mydumper`, `myloader` | mydumper 1.0.19-1 | `/usr/bin` |

Image không đặt `STRAND_BACKUP_TOOLS_DIR` (tìm theo `PATH`). Phiên bản nằm trong label `io.strand.tools.*` (`docker image inspect`). Kiểm tra image: `make image IMAGE=strand:local && make image-tools-test IMAGE=strand:local`; thêm dump/restore thật với MySQL 8.4/8.0/5.7, MariaDB, PostgreSQL, MongoDB trong container tạm: `make image-tools-smoke IMAGE=strand:local`. Nâng phiên bản: sửa `ARG` (và checksum) trong `Dockerfile` rồi chạy lại hai lệnh trên. Bảng tương thích server và giới hạn đã biết: docs/CENTRAL-BACKUPS.md mục "Native tools".

## 11. Nâng cấp bản cài chế độ file lên PostgreSQL (bắt buộc từ bản này)

Từ bản này `strand web` không còn chế độ file: bản cài cũ (web.yaml không có `database`) khởi động sẽ báo
`strand web needs a PostgreSQL metadata database ...`. Chuyển một lần như dưới; pipeline đang chạy không bị ảnh
hưởng (chúng không phụ thuộc web). Cách nhanh nhất: chỉ cần đặt DSN + khóa rồi khởi động web: lần khởi động đầu
web tự nhập `web.yaml` (hash mật khẩu, token, `pipelines:`/`scan`), `<state_dir>/pipelines.json`, job, wizard và
`audit.log` vào DB (idempotent). `strand web db migrate` làm cùng việc đó nhưng có `--dry-run`, báo cáo và kiểm
tra lại, nên dùng cho máy production. Nếu DB từng được migrate bởi bản dựng thử nghiệm `feat/web-db-first`
(migration 010 = `pipeline_config_json`), migration của bản này tự thay nó (cột `config_json` chưa từng được ghi).

Không xóa hay sửa file nào của bản cài file; chạy lại an toàn (dừng giữa chừng thì chạy lại sẽ tiếp tục).

```bash
# 0. Tạo database và user (trên máy PostgreSQL)
sudo -u postgres psql -c "CREATE USER strand_web PASSWORD '...'" -c "CREATE DATABASE strand_web OWNER strand_web"
export STRAND_WEB_DATABASE_DSN='postgres://strand_web:...@db-host:5432/strand_web'   # tránh để DSN lộ qua ps
export STRAND_WEB_SECRET_KEY=$(openssl rand -hex 32)   # để .env của pipeline được lưu (mã hóa) trong DB; giữ khóa này và dùng ĐÚNG khóa này cho strand-web
# (gói .deb/.rpm đã sinh sẵn một khóa trong /etc/strand/web.env: khi đó đặt biến bằng đúng khóa đó thay vì sinh mới)

# 1. Xem trước: không ghi gì vào DB (kể cả lược đồ)
sudo -E -u strand strand web db migrate --config /etc/strand/web.yaml --dry-run

# 2. Dừng web, nhập và kiểm chứng
sudo systemctl stop strand-web
sudo -E -u strand strand web db migrate --config /etc/strand/web.yaml

# 3. Bật chế độ DB: thêm database.dsn vào web.yaml (hoặc STRAND_WEB_DATABASE_DSN=... trong /etc/strand/web.env,
#    EnvironmentFile của strand-web.service, nơi đã có STRAND_WEB_SECRET_KEY), rồi
sudo systemctl start strand-web
```

Kế hoạch in theo loại (`admin`, `api_token`, `pipeline` gồm `pipelines.json`, `pipelines:` của web.yaml và file `scan`, `job`, `job_output`, `wizard`, `audit`) với số `new` / `present` / `conflict` / `skipped`; các dòng `conflict` (DB đã có giá trị khác; bản DB được giữ) và `skipped` (file không đọc được) được liệt kê. Sau khi nhập, lệnh lập lại kế hoạch trên DB để **kiểm chứng**: mọi mục `new` phải thành `present` (cấu hình so bằng sha256, job/wizard theo id, audit theo số dòng); có mục chưa đạt thì in `PROBLEM:` và thoát với mã khác 0. Cài đặt trong `web.yaml` (scan, config_dir, ...) không bị chép: chúng vẫn là giá trị của `web.yaml` cho tới khi được đổi trên trang Settings.

**Sao lưu dạng file / quay về bản cũ** (chỉ với binary bản trước, vẫn còn chế độ file):

```bash
sudo -E -u strand strand web db export --config /etc/strand/web.yaml --dir /var/backups/strand-web-$(date +%F)
```

Thư mục xuất ra có `web.yaml` (hash mật khẩu/token và cài đặt đã lưu trên trang Settings, không có mục `database`), `state/` (`pipelines.json`, `jobs/<id>.json|.log`, `wizards/`, `audit.log`) và `pipelines/<name>.yaml|.env` kèm `MANIFEST.json` (đường dẫn gốc; `.env` chỉ được giải mã khi có `STRAND_WEB_SECRET_KEY`). Quay lại: dừng web, chép `state/*` vào `state_dir`, chép cấu hình về đường dẫn trong `MANIFEST.json` nếu khác, dùng `web.yaml` vừa xuất (bỏ `STRAND_WEB_DATABASE_DSN`), khởi động web.

## 12. Vận hành chế độ PostgreSQL: lưu giữ audit, nhiều instance web

### 12.1 Lưu giữ audit

Bảng `audit_log` chỉ-thêm nên không tự nhỏ lại. Đặt thời gian giữ trên trang Settings (`audit_retention_days`, mặc định 365 ngày; 0 = giữ mãi), rồi định kỳ:

```bash
sudo -E -u strand strand web db audit-archive --config /etc/strand/web.yaml --dry-run       # xem trước
sudo -E -u strand strand web db audit-archive --config /etc/strand/web.yaml                 # mặc định: cũ hơn audit_retention_days
sudo -E -u strand strand web db audit-archive --config /etc/strand/web.yaml --before 2025-01-01 --out /backup/audit-2024.jsonl.gz
# compose: docker compose exec web strand web db audit-archive
```

Lệnh xuất các dòng cũ ra `.jsonl.gz` (mặc định trong `audit_archive_dir`, rỗng = `<state_dir>/audit-archive`), kiểm chứng file (số dòng, id, sha256), ghi `<file>.sha256` và `<file>.manifest.json`, rồi mới xóa đúng các dòng đó qua hàm `strand_audit_archive()`; dòng `audit.archive` (số dòng, khoảng thời gian, tên file, sha256) và bảng `audit_archives` giữ dấu vết vĩnh viễn. Có dòng mới chen vào khoảng đã xuất thì không xóa gì (chạy lại). Kiểm một file lưu trữ: `sha256sum -c audit-....jsonl.gz.sha256`; đọc: `zcat audit-....jsonl.gz | jq .`. Muốn web tự làm hằng ngày: bật `audit_archive_auto` (chỉ instance active chạy). Chép file lưu trữ ra nơi sao lưu: Strand không bao giờ xóa chúng.

Bản sao `audit.log` (khi `database.audit` là `both` hoặc `file`) tự xoay khi vượt `audit_rotate_mb` (mặc định 100 MiB) hoặc, nếu đặt, `audit_rotate_days` thành `audit-<thời điểm>.log.gz` + `.sha256` trong `state_dir`; `audit.log` mới bắt đầu bằng dòng `audit.rotate` chứa sha256 của file trước (WEB-API.md §5.1).

### 12.2 Hai (hoặc nhiều) instance web trên một database

Được hỗ trợ ở dạng **active / standby**: một instance giữ lease (bảng `web_lease`) và làm mọi việc ghi; instance khác chạy **standby chỉ đọc** (xem được, đăng nhập được, thao tác ghi trả 503 kèm địa chỉ instance active, có banner), và **tự tiếp quản** khi lease hết hạn (mặc định 30 s, `STRAND_WEB_LEASE_TTL`) hoặc ngay khi instance active dừng êm. Lý do chọn standby thay vì từ chối khởi động: nâng cấp không gián đoạn và có máy dự phòng nóng mà không bao giờ có hai instance cùng tự chạy lại pipeline, cùng ghi lịch sử số liệu hay đánh dấu job của nhau là `interrupted`. `/healthz` có `role` và `lease` (instance standby vẫn 200; load balancer nên gửi người dùng tới instance có `role: active`, hoặc dùng sticky session: đăng nhập dùng được ở cả hai).

Lưu ý: pipeline chế độ nền là tiến trình con **của instance đã khởi động nó** (trong container của nó). Standby ở container/máy khác không thấy chúng (hiển thị là không chạy). Khi tiếp quản, nó chạy các pipeline có trạng thái mong muốn `running` trên máy của nó; nếu instance cũ vẫn sống nhưng mất DB, pipeline cũ vẫn chạy và bản thứ hai bị khóa pipeline chặn (`pipeline_locked`, exit 5). Pipeline systemd không phụ thuộc instance web nào.

Kiểm tra nhanh: `curl -s http://web-a:8080/healthz | jq .role` và `... web-b ... | jq .role`; `SELECT holder, epoch, expires_at FROM web_lease; SELECT id, role, last_seen FROM web_instances;`.


## MongoDB pipelines

No extra package is needed: the `strand` binary includes the MongoDB driver. Source and
target must be replica sets (MongoDB 4.4–8.0). Create the least-privilege users, enlarge
the source oplog if needed and run `strand validate -c <config>` first; see
[mongodb-cdc.md](mongodb-cdc.md). The systemd unit `strand@<name>` runs MongoDB
pipelines unchanged (`strand sync -c /etc/strand/<name>.yaml`).
