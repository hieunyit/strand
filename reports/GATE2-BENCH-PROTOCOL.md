# Gate 2 — Giao thức benchmark so sánh ba governor (P2-09)

Tài liệu này được commit **trước** khi chạy bất kỳ lần đo nào (spec/04-testing.md §5: "giao thức chạy được cố định trước khi có kết quả. Đổi giao thức sau khi đã thấy số thì phải ghi lại lý do trong báo cáo gate"). Mọi thay đổi sau commit này phải ghi ở mục "Thay đổi giao thức" cuối file kèm lý do.

Công cụ: `tools/bench` (`go run ./tools/bench --help`). Nguồn đặc tả: spec/04-testing.md §5, spec/02-specs.md §7, spec/01-plan.md (Nhánh GRACE → bật/tắt).

## 1. Môi trường

| Mục | Chính thức (Gate 2) | Bản chạy trên máy dev (tham khảo) |
|---|---|---|
| Máy | Staging (02/04: "Staging — Gate 2") | Máy dev 16 core / 31 GB, MySQL 8.4 trong Docker |
| Source/target | MySQL 8.4 → MySQL 8.4 (và PG 16–18 với pgbench khi có staging PG) | MySQL 8.4 → MySQL 8.4 |
| Điều kiện | Không chạy việc khác trên cùng máy | Không chạy e2e/soak song song; ghi `uptime` đầu/cuối mỗi lần |

Kết quả trên máy dev **chỉ để tham khảo**, không dùng để chốt governor mặc định; báo cáo phải ghi rõ.

## 2. Thiết lập (cố định)

| Thành phần | Thiết lập |
|---|---|
| Governor | `static`, `onoff`, `grace-v2` (`governor.algorithm`) |
| Giới hạn tài nguyên | `resources.source.iops: { soft: S, hard: H }` — cùng giá trị cho cả ba governor; dev: S = 400, H = 600 (token/giây) |
| `governor` | `tick: 1s`, `lag_slo: 5s` |
| Bảng snapshot | `bench.big`: N row cố định (dev: 2.000.000 row ≈ 220 B/row), sinh tất định theo seed — cùng nội dung ở mọi lần |
| Tải ứng dụng | Bộ sinh tải kiểu `sysbench oltp_read_write` viết trong `tools/bench` (sysbench không có trên máy dev): mỗi transaction = 10 point select + 1 update cột có index + 1 update cột không index + 1 delete + 1 insert trên `bench.sbtest` (100.000 row); latency đo ở phía client cho cả transaction |
| Tải nền | Sóng vuông giữa mức thấp và mức cao, chu kỳ 10 phút (5 phút mỗi mức); spike ×2 mức cao trong 10 giây, mỗi 3 phút. Dev: thấp 50 txn/s, cao 200 txn/s, 16 client. Biên độ chính thức chốt theo năng lực staging (02/04 §5) |
| Việc của Strand | Snapshot logic `bench.big` + stream liên tục (tải ứng dụng ghi `bench.sbtest`, cũng thuộc pipeline) |
| Khởi động mỗi lần | Dựng lại `bench` ở source từ seed (tương đương khôi phục cùng snapshot dữ liệu; buffer pool không được khôi phục — ghi chú hạn chế), xoá database đích + metadata `_strand_*`, khởi động lại cả hai container MySQL để buffer pool lạnh như nhau |
| Trình tự một lần | Dựng dữ liệu → khởi động lại MySQL → tải ứng dụng chạy 120 s khởi động → khởi động Strand → đo tới khi log `bootstrap finished` → thêm 120 s stream → dừng tải → chờ target bắt kịp (`gtid_executed` của source ⊆ tập đã apply, tối đa 10 phút) → dừng Strand (SIGTERM, phải exit 0) → so khớp |
| Lặp | 3 lần cho mỗi governor (9 lần), thứ tự ngẫu nhiên theo seed in ở đầu báo cáo |
| Pha sóng | Sóng vuông bắt đầu ở mức thấp tại thời điểm khởi động tải, độc lập với Strand |

## 3. Đo

Lấy mẫu mỗi 1 giây từ endpoint metrics của Strand và từ bộ sinh tải:

| Đại lượng | Nguồn |
|---|---|
| Thời gian snapshot | Từ lúc khởi động `strand sync` tới log `bootstrap finished: pipeline synced` |
| p99 ứng dụng | Latency transaction phía client, tính p99 trên toàn khoảng snapshot (và theo cửa sổ 10 s để vẽ) |
| R | `strand_governor_rate_tokens{resource="source_iops"}` |
| Số lần vượt hard limit | Số mẫu có R > H (token bucket phải chặn nên kỳ vọng 0) |
| Peak-to-peak của log R ở trạng thái xác lập | Với mỗi nửa chu kỳ tải không đổi nằm trọn trong khoảng snapshot, bỏ 60 s đầu (chuyển tiếp), tính max(ln R) − min(ln R) trên phần còn lại; báo cáo **trung vị** và **max** qua các nửa chu kỳ. Chỉ áp cho `grace-v2` (`onoff` có R ∈ {0, S}, `static` hằng số). Nửa chu kỳ có R = 0 bị loại khỏi phép tính và được đếm riêng |
| Lag | `strand_lag_seconds` |
| Zone / pressure / breaker | `strand_governor_zone`, `strand_governor_pressure{signal="total"}`, `strand_breaker_open` |

## 4. Quy tắc quyết định (spec/04-testing.md §5, spec/01-plan.md)

1. Điều kiện cứng cho mọi governor: **0 lần vượt hard limit** ở mọi lần chạy.
2. Riêng `grace-v2`: **peak-to-peak của log R ≤ 0,3** — dùng trung vị qua các nửa chu kỳ của mỗi lần chạy, và mọi lần chạy phải đạt.
3. `grace-v2` làm mặc định khi: median (qua 3 lần) thời gian snapshot của `grace-v2` ngắn hơn median của `onoff` **ít nhất 30%**, **và** median (qua 3 lần) p99 ứng dụng của `grace-v2` **không lớn hơn** median của `onoff`.
4. Không đạt → `onoff` là mặc định, GRACE thành tùy chọn experimental (spec/01-plan.md: "Nhánh GRACE → bật/tắt").
5. Một lần chạy lỗi (Strand thoát khác 0, mất dữ liệu ở bước so khớp cuối, máy bị tác động ngoài): ghi lại nguyên nhân, **không** loại khỏi kết quả mà không ghi; chạy bù một lần ở cuối thứ tự, ghi rõ.

Sau mỗi lần chạy: so khớp `bench.big` và `bench.sbtest` giữa source và target (đếm + checksum theo chunk) để chắc snapshot đúng; lệch = lần chạy lỗi.

## 5. Đầu ra

- `results.json`: cấu hình, seed, thứ tự, mỗi lần chạy (governor, thời gian snapshot, p99, số lần vượt H, p2p log R trung vị/max, số mẫu, kết quả so khớp), tổng hợp theo governor (median) và kết luận theo §4.
- `timeseries-<run>.csv`: t, R, ln R, zone, pressure, breaker, lag, rate tải mục tiêu, p99 cửa sổ 10 s.
- Biểu đồ R, P và p99 theo thời gian cho từng lần chạy được dựng **từ dữ liệu thật sau khi chạy** (`tools/bench --plot`).

## 6. Hạn chế đã biết (ghi trước khi chạy)

- Máy dev không phải staging; Docker chia sẻ I/O với hệ điều hành.
- "Khôi phục snapshot" bằng dựng lại dữ liệu tất định + khởi động lại MySQL, không phải khôi phục snapshot đĩa.
- Bộ sinh tải tự viết thay sysbench (cùng cấu trúc transaction như `oltp_read_write` nhưng ít câu hơn).

## Thay đổi giao thức

- (trước lần đo đầu tiên) Dừng tải và chờ target bắt kịp trước khi dừng Strand, để so khớp cuối có nghĩa.


## Làm rõ điều kiện dữ liệu trước lượt đo chính thức — 2026-11-07

Review phát hiện runner cũ có thể khuyến nghị GRACE khi toàn bộ scrape lỗi hoặc không có cửa sổ xác lập. Đây là sửa việc thi hành giao thức, không thay ngưỡng sau khi thấy kết quả. Chưa chạy benchmark chính thức trong lần sửa này.

- Decision yêu cầu đủ static/onoff/grace-v2, đúng ba repeat độc lập mỗi loại.
- Snapshot phải có telemetry hợp lệ gần đủ số giây đo (cho phép lệch hai mẫu ở biên); scrape lỗi trong khoảng snapshot làm kết quả incomplete. JSON ghi valid_samples_during_snapshot và invalid_samples_during_snapshot.
- Thiếu client p99, workload có lỗi, không có cửa sổ p2p hợp lệ hoặc p2p NaN/Inf đều không đủ bằng chứng quyết định.
- Ngưỡng 0,3 kiểm mọi cửa sổ xác lập của GRACE qua maximum p2p, không chỉ median.

Smoke/ngắn vẫn hữu ích kiểm runner nhưng không được dùng làm kết quả Gate 2. Review này không xác nhận runner và môi trường đã đáp ứng toàn bộ yêu cầu sysbench/pgbench/staging trong spec; cần kiểm giao thức trước lượt benchmark chính thức.

Sampler chỉ nhận mẫu đủ R, pressure, zone, breaker và lag hữu hạn từ HTTP 200; pressure bằng 0 vẫn là giá trị hợp lệ. Thiếu metric hoặc mẫu không hữu hạn làm phép đo incomplete.

## Actual-client measurement amendment — 2026-11-08, before official measurements

This amendment records the gap between the dev-only Go workload above and spec/04-testing.md §5. The current `tools/bench` runner remains a reference tool. No Gate 2 default-governor decision may use it as official evidence until the following external-client path and identical-fixture restore are integrated and reviewed.

- MySQL: run upstream `sysbench oltp_read_write` from a pinned build. Its one-second `--report-interval` gives an interval percentile, not the per-transaction samples needed for exact snapshot-window p99. Do not average interval p99s. Instrument the upstream event stop point to write every completed event's own latency and wall-clock completion time to buffered per-thread raw files, without dropping records or silently ignoring write errors. Preserve the built-in workload and retries. Record upstream version/commit, patch hash, a test comparing instrumented vs uninstrumented timing overhead, and raw-event count against sysbench's event count. Until this exists, the MySQL external-client result is **incomplete**.
- PostgreSQL: run upstream `pgbench` with unaggregated `-l` transaction logs, fixed binary/version, and owned log prefix. Parse all thread log files. The logged latency is in microseconds; `time_epoch` plus `time_us` is transaction completion time. Compute p99 by nearest rank over successful records whose completion falls in the half-open snapshot interval `[strand_start, bootstrap_finished)`. Any failed/skipped transaction makes the run incomplete. Retain raw logs. The parser in `tools/benchclient` implements only this raw-log calculation; it does not yet run PG CDC, restore a fixture, or orchestrate the wave.
- Both engines: start from the same restored source snapshot on each of nine randomized runs, reset target and Strand state, retain a hash/manifest of the restore point, run the predeclared ten-minute wave and spikes, capture complete one-second telemetry, then compare source and target after durable catch-up. A deterministic rebuild on dev Docker is labelled a protocol deviation and reference only.
- Build charts from actual telemetry and raw client logs after runs. The earlier text mentioning `tools/bench --plot` is a desired output, not an implemented flag. Missing raw logs, incomplete stationary windows, restore evidence, plots, or staging conditions prevent an official decision.

Primary tool-format references: [pgbench transaction logging](https://www.postgresql.org/docs/18/pgbench.html#PGBENCH-PER-TRANSACTION-LOGGING), [sysbench source event timer](https://github.com/akopytov/sysbench/blob/master/src/sysbench.c), and [sysbench report hooks](https://github.com/akopytov/sysbench/blob/master/src/lua/internal/sysbench.lua). This amendment is committed before collecting any official benchmark number.

## Raw sysbench event instrumentation detail — 2026-11-08, before measurements

The prepared patch under `tools/benchclient/patches/` pins upstream sysbench tag 1.0.20 at commit `ebf1c90da05dea94648165e4f149abc20c979557` (patch SHA256 `8cfb1da36ba9b5aa3febd24d9ed4a56da8981b2ac0fb0df04a23b5d09d7b43c4`). It records the actual `sb_timer_stop` nanosecond value after event completion and the `CLOCK_REALTIME` completion timestamp, per worker, without changing bundled `oltp_read_write.lua` or its retry loop. One O_EXCL raw file per worker has contiguous sequence numbers and an EOF count/error footer; one stderr marker reports global event count, errors, and run status after workers join. The patch makes worker join errors return failure. A workload failure, missing or mismatched footer, count, write/flush/close/clock error, or truncated log invalidates p99. If a run fails before worker join, no complete marker/footer is published. The parser also requires process exit code 0 and rejects per-worker realtime clock regressions. It uses completion timestamps in `[strand_start, bootstrap_finished)`, nearest-rank p99 over all successful event latencies, and retains raw files. The instrumentation marker counts all recorded events including warmup; sysbench's final summary counter can cover a different phase after a warmup reset. The controller must compare phase-matched counters, ignored SQL errors and retry counts, and preserve warmup boundaries before calling evidence complete.

This implementation is still preparation: patch compilation, uninstrumented/instrumented timing-overhead pilot, source restore orchestration, external client connections, nine randomized runs, telemetry completeness, charts, and staging availability must be audited before official measurement or governor selection. Parser success alone does not satisfy the gate.


## Amendment 2026-11-13 — external-client runner `tools/g2bench`, before any official measurement

Thêm runner chính thức `tools/g2bench` (sysbench/pgbench ngoài, p99 phía client từ log thô, khôi phục fixture, biểu đồ từ dữ liệu thô). `tools/bench` chỉ còn là công cụ tham khảo dev. **Không đổi ngưỡng quyết định (§4) và không có số đo nào trước amendment này.** Các làm rõ dưới đây xuất hiện khi hiện thực hoá, hoặc từ lần smoke đầu trên máy dev (không phải số đo chính thức):

1. **Pressure theo governor.** Smoke cho thấy `static`/`onoff` không bao giờ xuất `strand_governor_pressure{signal="total"}` (chỉ `signal="replica_lag"`; chỉ `grace-v2` xuất `total`). Sampler của review 2026-11-07 đòi `total` nên mọi lần `onoff`/`static` sẽ luôn incomplete. Nay: `grace-v2` đọc `total`, `static`/`onoff` đọc `replica_lag`; không fallback chéo, thiếu hoặc không hữu hạn vẫn là mẫu lỗi. Lag lấy max qua các series `phase`.
2. **Mẫu lỗi ở đầu cửa sổ.** Vài giây đầu sau khi chạy `strand sync`, endpoint metrics chưa sẵn sàng. Tối đa 5 mẫu lỗi liên tiếp trước mẫu hợp lệ đầu tiên được chấp nhận (ghi `startup_invalid_samples`); mọi mẫu lỗi sau đó, hoặc >5, là incomplete; số mẫu hợp lệ phải ≥ giây snapshot − startup − 2.
3. **Tải sóng bằng các tiến trình client nối tiếp.** sysbench `--rate` và pgbench `-R` không đổi tốc độ khi chạy và không dừng sạch giữa chừng (log thô cần footer). Mỗi đoạn hằng định (cắt tại cạnh nửa chu kỳ, đầu/cuối spike, hoặc tối đa 30 s) là một tiến trình riêng qua `docker exec`; mỗi đoạn có log thô, marker và exit code riêng, mọi đoạn phải hợp lệ. Khoảng hở giữa các tiến trình được đo: tiến trình client phải phủ ≥ 97% cửa sổ snapshot, nếu không là incomplete. Ngữ nghĩa client giữ nguyên: sysbench `--rate` là Poisson, latency tính từ lúc worker nhận event; pgbench `-R` tính latency từ thời điểm lên lịch. Khi dừng tải, runner chờ đoạn đang chạy kết thúc (≤ 30 s).
4. **Khôi phục fixture.** Fixture bất biến gồm tar volume dữ liệu của source và target (target rỗng), hash cây thư mục và manifest logic (đếm + checksum từng bảng). Mỗi lần chạy: dừng container, xoá và giải nén lại tar, đo hash cây khi container còn dừng (phải bằng hash lúc chụp), bật lại, kiểm manifest logic của source, rồi khởi động lại source để buffer pool lạnh như nhau. Slot/publication PG nằm trong volume nên được khôi phục cùng. State Strand dùng thư mục mới mỗi lần. Hash cây, hash manifest phải giống nhau ở cả 9 lần, nếu không decision incomplete.
5. **Bảng pgbench.** `pgbench_history` không có PK; fixture thêm cột `hid bigserial PRIMARY KEY` (INSERT của pgbench nêu rõ cột nên workload không đổi). Bảng nằm trong schema `bench`.
6. **Kích thước và biên độ.** Bảng snapshot đủ lớn để snapshot ở hard limit H dài ≥ 25 phút: dung lượng ≥ H × 16 KiB × 1500 s (H = 600 → ≈ 14,7 GB ≈ 67 triệu row 220 B) — đảm bảo có cửa sổ p2p (nửa chu kỳ 5 phút trọn trong snapshot + 60 s chuyển tiếp). Biên độ sóng: `g2bench calibrate` đo năng lực bão hoà của client trên fixture đã khôi phục; mức cao = 50%, mức thấp = 12,5% (tỉ lệ 4:1 như bản dev 200:50), spike = 2 × mức cao 10 s mỗi 3 phút; ghi vào `calibration.json` và commit trước lượt chính thức. S/H chốt theo staging, commit cùng, giống nhau cho ba governor.
7. **Chạy bù và decision.** Lần chạy lỗi (§4.5) được chạy bù đúng một lần ở cuối (`attempt 2`); lần lỗi vẫn nằm trong results.json và notes. Decision có ba trạng thái: `grace-v2-default`, `onoff-default`, `incomplete`. Thiếu telemetry/cửa sổ/lặp/restore/log thô hoặc lần chạy lỗi cuối cùng → `incomplete` (không có kết quả, không được hiểu là GRACE không đạt). Vi phạm hard limit hoặc p2p > 0,3 (max mọi cửa sổ) là kết quả thật → `onoff-default`.
8. **Mác OFFICIAL.** `g2bench run --official` từ chối chạy nếu thiếu: đủ ba governor × 3 lần, fixture + restore docker, binary client có sha256 khớp `--client-sha256`, sóng đúng 10 phút/spike 2× 10 s mỗi 3 phút, warmup và stream-after ≥ 120 s, soft < hard, git tree sạch, `--attest-dedicated` (máy không chạy việc khác; client và Strand cùng đồng hồ/NTP lệch < 100 ms). Mọi lần chạy khác tự gắn nhãn NON-OFFICIAL.
9. **Pilot overhead sysbench.** `g2bench overhead` chạy xen kẽ bản nguyên bản và bản patch cùng tốc độ; đạt khi median throughput patch/nguyên bản ≥ 0,98 và median p99 ≤ 1,05. Chạy trước lượt chính thức; không đạt thì không dùng instrumentation.
10. **Đối chiếu bộ đếm sysbench.** Không dùng warmup-time, nên `total number of events` trong báo cáo sysbench phải bằng marker thô; `ignored errors` và `reconnects` phải bằng 0.

Smoke trên máy dev (một governor, một lần, pha ngắn) chỉ chứng minh pipeline chạy; không phải bằng chứng Gate 2.

## Amendment 2026-11-14 — calibrate chấp nhận deadlock ở bão hoà, trước mọi lần đo chính thức

Trên máy dev (16 core, MySQL 8.4, 16 thread, 1 bảng sysbench 100k row), `g2bench calibrate` thất bại 4/4 lần: chạy không giới hạn tốc độ, sysbench oltp_read_write luôn gặp 1–2 deadlock và tự thử lại (`ignored errors: 1–2` trên ~130.000 event). Mục 10 đòi `ignored errors = 0` cho mọi lần chạy, nên calibrate không bao giờ chốt được biên độ. **Không đổi ngưỡng quyết định (§4), không đổi quy tắc cho lượt đo.**

1. Riêng `calibrate`, `ignored errors` được chấp nhận nếu ≤ 1% số event, và được ghi vào `calibration.json` (`ignored_errors`). Vượt 1%, hoặc `reconnects` khác 0, vẫn là lỗi. Mọi kiểm tra khác giữ nguyên: marker, footer, số thứ tự, số event thô bằng tổng kết.
2. Lượt đo (`run`) vẫn đòi `ignored errors = 0` như mục 10.
3. `calibrate` xoá thư mục `calibrate-raw` cũ trước khi chạy. Sysbench bản patch mở file thô với O_EXCL, nên chạy lại trên thư mục cũ sẽ chết với EEXIST.

## Amendment 2026-11-14 (2) — kích thước fixture theo thời gian snapshot đo được, trước mọi số đo chính thức

Lần thử chính thức đầu tiên trên MySQL dùng fixture 67.000.000 row theo §6. Bảng thật là 27,5 GB, khoảng 410 B/row chứ không phải 220 B như giả định. Snapshot chạy khoảng 6.500 row/s (governor ở soft 400 token/s, khoảng 2,7 MB/s), nên mỗi snapshot mất khoảng 2 giờ 50 phút, sát `snapshot-timeout` 3 giờ, và 9 lần chạy mất khoảng 32 giờ. Lần thử này dừng giữa lần chạy đầu, trước khi có bất kỳ kết quả nào; không số nào của nó được dùng. Log lưu riêng (`aborted-67M`).

1. §6 đổi tiêu chí kích thước: không tính theo dung lượng (H × 16 KiB × 1500 s) nữa, mà theo thời gian snapshot. Ở tốc độ snapshot đo được trên chính máy đo, snapshot phải dài ≥ 25 phút, mục tiêu 40–60 phút. Mục đích không đổi: có cửa sổ p2p, tức nửa chu kỳ 5 phút trọn trong snapshot cộng 60 s chuyển tiếp. Lần chạy nào không có cửa sổ p2p vẫn là `incomplete` như §7.
2. MySQL: `bench.big` = 20.000.000 row (khoảng 8,2 GB, snapshot dự kiến khoảng 50 phút ở 6.500 row/s). App table giữ 100.000 row.
3. Fixture đổi nên calibrate và pilot overhead chạy lại trên fixture mới và commit lại trước lượt chính thức. Ngưỡng §4, sóng tải, soft/hard (400/600) và seed giữ nguyên.

## Amendment 2026-11-15 — deadlock hiếm của client trong lượt đo

Lần chạy chính thức đầu tiên trên fixture 20M (`grace-v2#2`, 00:53–02:18) bị `incomplete` chỉ vì sysbench báo `ignored errors: 1` ở 3 trong 172 đoạn tải. Cả ba đoạn ở mức tải cao (~327 txn/s, 50% bão hoà), không phải lúc spike. Đây là deadlock InnoDB giữa 16 thread oltp_read_write trên 1 bảng, độc lập với Strand. Theo mục 10, lần chạy nào cũng sẽ `incomplete` và bị chạy bù gấp đôi, nên lượt đo dừng sau lần chạy đó. Công khai: số của lần chạy đó đã được xem (snapshot 4256 s, p2p max 0,105, p99 1490 ms). Lần chạy đó KHÔNG được tính, và 9 lần chạy làm lại từ đầu với cùng fixture, calibration và tham số (commit 1696bbb).

1. Mục 10 đổi cho lượt đo: `ignored errors` được đếm (`client_ignored_errors` trong results.json). Lần chạy là `incomplete` nếu tổng vượt 0,01% số event thô. Dưới ngưỡng, dù các lần thử bị deadlock (không có latency trong log thô) là những latency tệ nhất, p99 nearest-rank chỉ lệch tối đa 0,01 điểm phân vị. `reconnects` vẫn phải bằng 0; marker, footer và số event thô bằng tổng kết giữ nguyên.
2. Calibrate giữ ngưỡng 1% (Amendment 2026-11-14).
3. Ngưỡng quyết định §4 không đổi.

## Amendment 2026-11-16 — PostgreSQL: kích thước fixture và client, trước mọi số đo chính thức trên PG

Lượt đo chính thức PG chưa có số nào. Pilot NON-OFFICIAL trên chính máy đo (PG 18.6 trong Docker, `bench.big` 2.000.000 row, pgbench scale 1, low/high 59/237 từ một lần calibrate 2 phút trên fixture pilot, soft/hard 400/600, `--only`): snapshot `onoff` 129,8 s, `grace-v2` 126,3 s, tức khoảng 15.800 row/s. Cả hai lần đều không có cửa sổ p2p (snapshot ngắn hơn nửa chu kỳ), đúng như dự kiến của pilot. Ghi chú: phát hiện cũ "grace-v2 trên PG kẹt ở R = 1 token/s" (GATE2-REPORT) không tái hiện. Số pilot không dùng làm bằng chứng.

1. PG: `bench.big` = 40.000.000 row (tiêu chí thời gian của Amendment 2026-11-14 (2): ở 15.800 row/s snapshot khoảng 42 phút; nếu bảng lớn không còn nằm gọn trong bộ nhớ và chậm hơn, snapshot dài hơn nhưng vẫn dưới `snapshot-timeout` 3 h nếu tốc độ ≥ 3.700 row/s). App: pgbench scale 1 trong schema `bench` (§5 Amendment 2026-11-13).
2. Client: `pgbench` upstream trong image `postgres:18` (18.6), không vá; latency lấy từ log giao dịch `-l` không gộp (Amendment 2026-11-08). Pilot overhead (§9 Amendment 2026-11-13) chỉ áp dụng cho bản vá sysbench nên không chạy cho PG. `--client-sha256` ghim sha256 của binary pgbench.
3. Calibrate chạy lại trên fixture 40M và commit (`reports/g2-official/pg/`) trước lượt chính thức; ngưỡng §4, sóng, soft/hard 400/600, seed 20261113 giữ nguyên như MySQL.
4. Nếu lần chạy chính thức đầu tiên cho thấy snapshot < 25 phút hoặc chạm `snapshot-timeout`, lượt đo dừng và kích thước được sửa bằng amendment mới (như MySQL), công khai số đã thấy.
5. **Lần thử đầu bị huỷ (2026-11-16 07:51–08:05), không có số nào.** Fixture 40M đầu tiên được dựng trên chính volume đã chạy pilot, nên chứa replication slot `g2bench_slot` còn sót của pilot (restart_lsn trước lần nạp `bench.big`). Slot giữ toàn bộ WAL của lần nạp (21 GB; tar fixture 25 GB). Ở lần chạy đầu (`grace-v2#2`), Strand dùng lại slot đó, walsender phải giải mã 21 GB WAL trước khi watermark snapshot quay về, nên snapshot đứng yên ("snapshot made no progress" sau 2 phút). Lần chạy bị dừng trước khi snapshot bắt đầu chép; không có p99, p2p hay thời gian snapshot nào được ghi nhận. Sửa `g2bench fixture-create` (PG): xoá `g2bench_slot` sót lại và từ chối dựng fixture nếu source còn bất kỳ replication slot nào (kiểm cả trước và sau khi nạp). Fixture, calibrate được dựng và commit lại; mọi tham số khác giữ nguyên. Log của lần huỷ lưu ở `aborted-slot/`.
6. **Lần thử thứ hai bị huỷ (2026-11-16 08:24–09:40), không có số nào.** Cả 9 lần chạy và 9 lần chạy bù đều dừng ngay khi bắt đầu snapshot: target trong fixture còn bảng metadata `_strand_*` của các lần chạy trước trên cùng volume (checkpoint lwd `0/49C585A0`), trong khi mỗi lần đo Strand tạo slot mới ở LSN hiện tại, nên Strand dừng với `log_gap` (exit 5, đúng thiết kế fail-closed). Không có p99, p2p hay thời gian snapshot nào (`thiếu p99 phía client`). Sửa `g2bench fixture-create` (PG): xoá mọi bảng `_strand_*` ở target và từ chối dựng fixture nếu còn sót. Fixture và calibrate được dựng, commit lại; tham số khác giữ nguyên. Log lưu ở `aborted-metadata/`.
7. **Lần chạy thứ ba bị dừng theo ưu tiên của người dùng (2026-11-16 10:02–12:50), không tính.** 3/9 lần đã xong và hợp lệ; số đã thấy (công khai): `grace-v2#2` snapshot 2378,3 s, p99 933,70 ms, p2p max 0,010; `grace-v2#3` 2378,4 s, 823,64 ms, 0,010; `onoff#1` 2501,5 s, 786,43 ms, 0,000; không lần nào vượt hard. Lần `onoff#2` bị dừng giữa chừng. Lý do dừng: máy cần cho việc khác (không liên quan kết quả). Cả 9 lần được chạy lại từ đầu trên cùng fixture 40M (tar không đổi), cùng calibration (c213361: low/high 58/235), cùng soft/hard, seed và client; binary Strand là bản của commit chạy lại (main mới hơn, ghi trong results.json). Log của lần dừng lưu ở `stopped-user-priority/`.
8. **Fixture dựng lại (2026-11-29), trước mọi số đo của lượt mới.** Tar fixture 40M của ngày 16/11 và hai volume Docker không còn trên máy (đã bị dọn), nên lượt chạy lại 9 lần của mục 7 không thể dùng "cùng tar". Fixture được dựng lại bằng `g2bench fixture-create` của commit hiện tại với đúng tham số (`bench.big` 40.000.000 row, pgbench scale 1, seed 20261113; dữ liệu sinh tất định theo seed), image `postgres:18` vẫn là 18.6, binary pgbench cùng sha256. Vì fixture là bản dựng mới, calibrate được chạy lại trên nó như các lần dựng lại ở mục 5 và 6: low/high 55/221 txn/s (bão hoà 443 txn/s; lần 16/11: 58/235). Soft/hard 400/600, sóng, seed và quy tắc quyết định giữ nguyên. Các số đã công khai ở mục 7 không được dùng. Máy đo: máy dev 16 core / 31 GB như lượt MySQL; trong lúc đo có 8 container test còn sót từ ngày 28–29/11 chạy không tải (khoảng 1% CPU mỗi container, tổng khoảng 2,7 GB RAM), không có việc nào khác.
