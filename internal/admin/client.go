package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// Client kết nối tới admin socket server để gửi lệnh vận hành.
type Client struct {
	socketPath string
}

// NewClient khởi tạo Client với đường dẫn socket.
func NewClient(socketPath string) *Client {
	return &Client{socketPath: socketPath}
}

// MaxResponseBytes bounds one reply read from a socket (metrics of a pipeline with many tables are the
// largest), so a misbehaving peer cannot make the caller hold an unbounded reply in memory.
const MaxResponseBytes = 64 << 20

// Call gửi một Request qua socket và nhận Response.
func (c *Client) Call(ctx context.Context, req Request) (*Response, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", c.socketPath)
	if err != nil {
		return nil, fmt.Errorf("connect to admin socket %s: %w", c.socketPath, err)
	}
	defer conn.Close()

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(5 * time.Second)
	}
	_ = conn.SetDeadline(deadline)

	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return nil, fmt.Errorf("send request: %w", err)
	}

	var resp Response
	if err := json.NewDecoder(io.LimitReader(conn, MaxResponseBytes)).Decode(&resp); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}

	if !resp.OK {
		return nil, errors.New(resp.Error)
	}

	return &resp, nil
}

// Top lấy thông tin trạng thái pipeline qua socket.
func (c *Client) Top(ctx context.Context) (*TopInfo, error) {
	resp, err := c.Call(ctx, Request{Command: CmdTop})
	if err != nil {
		return nil, err
	}
	if resp.Top == nil {
		return nil, errors.New("empty top info returned")
	}
	return resp.Top, nil
}

// Metrics returns the pipeline's Prometheus metrics in the text format.
func (c *Client) Metrics(ctx context.Context) (string, error) {
	resp, err := c.Call(ctx, Request{Command: CmdMetrics})
	if err != nil {
		return "", err
	}
	return resp.Metrics, nil
}

// Pause tạm dừng pipeline qua socket.
func (c *Client) Pause(ctx context.Context) (*PauseResult, error) {
	resp, err := c.Call(ctx, Request{Command: CmdPause})
	if err != nil {
		return nil, err
	}
	if resp.PauseResult == nil {
		return nil, errors.New("empty pause result returned")
	}
	return resp.PauseResult, nil
}

// PauseSnapshot chỉ tạm dừng phần snapshot logic qua socket, giữ stream CDC chạy.
func (c *Client) PauseSnapshot(ctx context.Context) (*PauseResult, error) {
	resp, err := c.Call(ctx, Request{Command: CmdPauseSnapshot})
	if err != nil {
		return nil, err
	}
	if resp.PauseResult == nil {
		return nil, errors.New("empty pause result returned")
	}
	return resp.PauseResult, nil
}

// Resume tiếp tục pipeline qua socket.
func (c *Client) Resume(ctx context.Context, snapshotOnly bool) (*ResumeResult, error) {
	resp, err := c.Call(ctx, Request{Command: CmdResume, SnapshotOnly: snapshotOnly})
	if err != nil {
		return nil, err
	}
	if resp.ResumeResult == nil {
		return nil, errors.New("empty resume result returned")
	}
	return resp.ResumeResult, nil
}

// ThrottleSet thay đổi giới hạn tài nguyên động qua socket.
func (c *Client) ThrottleSet(ctx context.Context, sourceIOPS, targetIOPS int, soft bool) (*ThrottleResult, error) {
	resp, err := c.Call(ctx, Request{
		Command:    CmdThrottleSet,
		SourceIOPS: sourceIOPS,
		TargetIOPS: targetIOPS,
		Soft:       soft,
	})
	if err != nil {
		return nil, err
	}
	if resp.ThrottleResult == nil {
		return nil, errors.New("empty throttle result returned")
	}
	return resp.ThrottleResult, nil
}

// CheckpointShow lấy thông tin checkpoint hiện tại qua socket.
func (c *Client) CheckpointShow(ctx context.Context) (*CheckpointResult, error) {
	resp, err := c.Call(ctx, Request{Command: CmdCheckpointShow})
	if err != nil {
		return nil, err
	}
	if resp.CheckpointResult == nil {
		return nil, errors.New("empty checkpoint result returned")
	}
	return resp.CheckpointResult, nil
}

// CheckpointRewind tua lại checkpoint vị trí qua socket.
func (c *Client) CheckpointRewind(ctx context.Context, to string) (*CheckpointResult, error) {
	resp, err := c.Call(ctx, Request{Command: CmdCheckpointRewind, RewindTo: to})
	if err != nil {
		return nil, err
	}
	if resp.CheckpointResult == nil {
		return nil, errors.New("empty checkpoint result returned")
	}
	return resp.CheckpointResult, nil
}

// SnapshotAdd yêu cầu pipeline đang chạy snapshot thêm một bảng.
func (c *Client) SnapshotAdd(ctx context.Context, table string) error {
	resp, err := c.Call(ctx, Request{Command: CmdSnapshotAdd, Table: table})
	if err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("%s", resp.Error)
	}
	return nil
}

// VerifyDelta yêu cầu pipeline verify các khóa CDC đã chạm.
func (c *Client) VerifyDelta(ctx context.Context) (string, error) {
	resp, err := c.Call(ctx, Request{Command: CmdVerifyDelta})
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// VerifyFullBegin asks the pipeline for the token of a full verify starting now ("" with an error when
// no post-seed verification is pending).
func (c *Client) VerifyFullBegin(ctx context.Context) (string, error) {
	resp, err := c.Call(ctx, Request{Command: CmdVerifyFullBegin})
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// VerifyFullDone reports a full verify that found every listed table equal.
func (c *Client) VerifyFullDone(ctx context.Context, token string, tables []string) (string, error) {
	resp, err := c.Call(ctx, Request{Command: CmdVerifyFullDone, Token: token, VerifiedTables: tables})
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// Status lấy thông tin tĩnh của lần chạy (epoch, uptime, governor...). Chỉ quan sát.
func (c *Client) Status(ctx context.Context) (*StatusInfo, error) {
	resp, err := c.Call(ctx, Request{Command: CmdStatus})
	if err != nil {
		return nil, err
	}
	if resp.Status == nil {
		return nil, errors.New("empty status returned")
	}
	return resp.Status, nil
}

// Tables lấy trạng thái snapshot từng bảng. Chỉ quan sát.
func (c *Client) Tables(ctx context.Context) ([]TableInfo, error) {
	resp, err := c.Call(ctx, Request{Command: CmdTables})
	if err != nil {
		return nil, err
	}
	return resp.Tables, nil
}

// Events lấy ring buffer các bản ghi WARN/ERROR gần nhất (cũ → mới). Chỉ quan sát.
func (c *Client) Events(ctx context.Context) ([]EventRecord, error) {
	resp, err := c.Call(ctx, Request{Command: CmdEvents})
	if err != nil {
		return nil, err
	}
	return resp.Events, nil
}

// SourceTables liệt kê bảng của source (kèm cờ đã thuộc pipeline). Chỉ đọc.
func (c *Client) SourceTables(ctx context.Context) ([]SourceTable, error) {
	resp, err := c.Call(ctx, Request{Command: CmdSourceTables})
	if err != nil {
		return nil, err
	}
	return resp.SourceTables, nil
}
