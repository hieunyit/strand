package main

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"strand/internal/admin"
	"strand/internal/config"
)

var adminSocketPath string

func newTopCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "top",
		Short: "TUI hiển thị lag, throughput, zone, tiến độ, ETA (spec/02 §10)",
		RunE: func(cmd *cobra.Command, args []string) error {
			sock, serr := resolveAdminSocket()
			if serr != nil {
				return serr
			}
			cli := admin.NewClient(sock)
			top, err := cli.Top(cmd.Context())
			if err != nil {
				return fmt.Errorf("strand top failed: %w", err)
			}

			printTop(top)
			return nil
		},
	}
	cmd.Flags().StringVar(&adminSocketPath, "socket", "", "Đường dẫn admin socket UNIX")
	return cmd
}

// resolveAdminSocket: --socket, else the admin socket of the -c pipeline, else the default socket.
// A -c file that cannot be read is an error: falling back to the default socket would send the command
// (pause, throttle, checkpoint rewind...) to whatever pipeline listens there.
func resolveAdminSocket() (string, error) {
	if adminSocketPath != "" {
		return adminSocketPath, nil
	}
	if cfgPath != "" {
		// Chỉ cần đường dẫn socket: không đòi biến môi trường mật khẩu (trước đây phải thêm --socket).
		cfg, err := config.LoadFileForPaths(cfgPath)
		if err != nil {
			return "", fmt.Errorf("read the admin socket path from %s: %w (or pass --socket)", cfgPath, err)
		}
		if cfg.Observability.AdminSocket == "" {
			return "", fmt.Errorf("%s sets no observability.admin_socket; pass --socket", cfgPath)
		}
		return cfg.Observability.AdminSocket, nil
	}
	return "/run/strand/default.sock", nil
}

func printTop(top *admin.TopInfo) {
	fmt.Printf("Pipeline:   %s\n", top.PipelineID)
	fmt.Printf("Trạng thái: %s\n", top.State)
	if top.StartupStep != "" {
		fmt.Printf("Đang khởi động: %s (%.0fs)\n", top.StartupStep, top.StartupSeconds)
	}
	fmt.Printf("Lag:        %.3f s\n", top.LagSeconds)
	if top.CDCState != "" {
		fmt.Printf("CDC: %s\n", top.CDCState)
	}
	if v := top.Verification; v != nil {
		fmt.Printf("Đối soát:   %s", v.Status)
		if !v.CheckedAt.IsZero() {
			fmt.Printf(" (%s, bằng chứng tại mốc kiểm)", v.CheckedAt.Format(time.RFC3339))
		}
		fmt.Println()
		if v.EndCheckpoint != "" {
			fmt.Printf("  Checkpoint cuối lượt kiểm: %s\n", v.EndCheckpoint)
		}
		if v.Reason != "" {
			fmt.Printf("  %s\n", v.Reason)
		}
		if pr := v.Progress; pr != nil {
			step := map[string]string{
				"waiting_catch_up": "chờ đích bắt kịp nguồn",
				"sampling":         "bước 1/3: kiểm mẫu ~1% mỗi bảng",
				"window":           "bước 2/3: chờ hết cửa sổ tới " + pr.WindowEndsAt.Local().Format(time.RFC3339),
				"changed_keys":     "bước 3/3: kiểm các khóa đã đổi",
			}[pr.Phase]
			if step == "" {
				step = pr.Phase
			}
			fmt.Printf("  Verify sau seed đang chạy: %s", step)
			if pr.Total > 0 {
				fmt.Printf(", bảng %d/%d %s", pr.Done, pr.Total, pr.Table)
			}
			fmt.Printf(" (từ %s)\n", pr.Since.Local().Format(time.RFC3339))
		}
		for _, table := range v.Tables {
			fmt.Printf("  %s: %s %s %s %s\n", table.Table, table.Status, table.Method, table.Position, table.Reason)
		}
	}
	fmt.Printf("Tốc độ:     %.1f rows/s (stream)\n", top.Throughput)
	fmt.Printf("Vùng (Zone):%s\n", top.Zone)
	if top.BreakerOpen {
		fmt.Printf("Breaker:    MỞ (snapshot tạm dừng để bảo vệ nguồn): %s\n", top.BreakerReason)
	}
	if top.TablesTotal > 0 {
		fmt.Printf("Snapshot:   %d/%d bảng", top.TablesDone, top.TablesTotal)
		if top.SnapshotTable != "" {
			fmt.Printf(", đang chạy %s", top.SnapshotTable)
		}
		fmt.Println()
		fmt.Printf("Đã chép:    %d / ~%d rows, %.0f rows/s\n", top.SnapshotRows, top.SnapshotRowsTotal, top.SnapshotRate)
	}
	fmt.Printf("Tiến độ:    %.1f %%\n", top.Progress)
	fmt.Printf("ETA:        %s\n", fmtETA(top.ETASeconds))
}

func fmtETA(s float64) string {
	if s <= 0 {
		return "-"
	}
	d := time.Duration(s * float64(time.Second)).Round(time.Second)
	return d.String()
}
