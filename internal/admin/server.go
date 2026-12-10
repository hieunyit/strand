package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strand/internal/config"
	"sync"
	"syscall"
	"time"
)

// Server lắng nghe lệnh vận hành qua UNIX domain socket theo spec/02 §10.
type Server struct {
	socketPath string
	handler    PipelineAdminHandler
	logger     *slog.Logger
	listener   net.Listener
	mu         sync.Mutex
	closed     bool
	wg         sync.WaitGroup
	// base is the parent of every request context; Close cancels it so a long request (verify delta,
	// up to 30 minutes) does not hold shutdown.
	base       context.Context
	cancelBase context.CancelFunc
	// lock: flock on <socket>.lock, held from Start to Close. Only its holder removes a stale socket file,
	// binds or unlinks the path, so two processes starting at once cannot both bind (one on an unlinked
	// inode) and the one that exits cannot remove the other's socket.
	lock *os.File
}

// NewServer khởi tạo Server.
func NewServer(socketPath string, handler PipelineAdminHandler, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	base, cancel := context.WithCancel(context.Background())
	return &Server{
		socketPath: socketPath,
		handler:    handler,
		logger:     logger,
		base:       base,
		cancelBase: cancel,
	}
}

// Start bắt đầu lắng nghe trên UNIX socket.
// ErrSocketInUse: another live process answers on the socket path.
var ErrSocketInUse = errors.New("already in use by a live server")

func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.listener != nil {
		return errors.New("server already started")
	}

	// Đảm bảo thư mục chứa socket tồn tại với quyền 0700 (spec: 03 §4, §7).
	// Nếu thư mục đã tồn tại trước đó thì không tự đổi quyền của thư mục có sẵn.
	dir := filepath.Dir(s.socketPath)
	_, dirStatErr := os.Stat(dir)
	dirCreated := errors.Is(dirStatErr, os.ErrNotExist)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("create socket dir: %w", err)
	}
	if dirCreated {
		if err := os.Chmod(dir, 0700); err != nil {
			return fmt.Errorf("chmod socket dir: %w", err)
		}
	}

	if max := config.MaxUnixSocketPath(); len(s.socketPath) > max {
		return fmt.Errorf("admin socket path is too long (%d bytes, limit %d): %s; set observability.admin_socket to a shorter path", len(s.socketPath), max, s.socketPath)
	}
	lf, err := os.OpenFile(s.socketPath+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("admin socket lock %s.lock: %w", s.socketPath, err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lf.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("admin socket %s: %w", s.socketPath, ErrSocketInUse)
		}
		return fmt.Errorf("admin socket lock %s.lock: %w", s.socketPath, err)
	}
	locked := false
	defer func() {
		if !locked {
			_ = lf.Close() // releases the flock
		}
	}()

	// Nếu đường dẫn socket đã tồn tại, thử kết nối trước khi xóa: nếu kết nối thành công
	// thì đang có một instance sống lắng nghe trên socket này (một bản cũ không giữ lock).
	if _, err := os.Lstat(s.socketPath); err == nil {
		conn, dialErr := net.DialTimeout("unix", s.socketPath, 500*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return fmt.Errorf("admin socket %s: %w", s.socketPath, ErrSocketInUse)
		}
		if err := os.Remove(s.socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove stale socket %s: %w", s.socketPath, err)
		}
	}

	ln, err := net.Listen("unix", s.socketPath)
	if err != nil {
		return fmt.Errorf("listen unix socket %s: %w", s.socketPath, err)
	}
	// spec: 03 §4, §7 — Unix socket 0700 (chạy Chmod sau Listen để không phụ thuộc umask).
	if err := os.Chmod(s.socketPath, 0700); err != nil {
		_ = ln.Close()
		_ = os.Remove(s.socketPath)
		return fmt.Errorf("chmod unix socket %s: %w", s.socketPath, err)
	}

	s.listener = ln
	s.closed = false
	s.lock, locked = lf, true

	s.wg.Add(1)
	go s.acceptLoop(ln)

	s.logger.Info("admin socket server started", "path", s.socketPath)
	return nil
}

func (s *Server) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
	for {
		conn, err := ln.Accept() // không đọc s.listener: Close() đặt nó về nil
		if err != nil {
			s.mu.Lock()
			isClosed := s.closed
			s.mu.Unlock()
			if isClosed {
				return
			}
			s.logger.Warn("admin socket accept error", "error", err)
			continue
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer c.Close()
			s.handleConn(c)
		}(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	var req Request
	if err := decoder.Decode(&req); err != nil {
		if !errors.Is(err, io.EOF) {
			_ = encoder.Encode(Response{OK: false, Error: fmt.Sprintf("invalid request JSON: %v", err)})
		}
		return
	}

	// Verify delta có thể chạy lâu (đọc range ở cả hai phía): cho phép tới 30 phút.
	timeout := 10 * time.Second
	if req.Command == CmdVerifyDelta {
		timeout = 30 * time.Minute
	}
	_ = conn.SetDeadline(time.Now().Add(timeout))
	base := s.base
	if base == nil {
		base = context.Background()
	}
	ctx, cancel := context.WithTimeout(base, timeout)
	defer cancel()

	resp := s.safeDispatch(ctx, req)
	_ = encoder.Encode(resp)
}

// safeDispatch: panic trong handler (vd lệnh tới khi pipeline chưa dựng xong) chỉ làm hỏng một
// request, không giết cả process (review R12).
func (s *Server) safeDispatch(ctx context.Context, req Request) (resp Response) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("admin command panicked", "command", req.Command, "panic", fmt.Sprint(r))
			resp = Response{OK: false, Error: fmt.Sprintf("internal error handling %s: %v", req.Command, r)}
		}
	}()
	return s.dispatch(ctx, req)
}

func (s *Server) dispatch(ctx context.Context, req Request) Response {
	if s.handler == nil {
		return Response{OK: false, Error: "no handler registered"}
	}

	switch req.Command {
	case CmdMetrics:
		me, ok := s.handler.(MetricsExporter)
		if !ok {
			return Response{OK: false, Error: fmt.Sprintf("unknown command: %s", req.Command)}
		}
		text, err := me.Metrics(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, Metrics: text}

	case CmdTop:
		top, err := s.handler.Top(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, Top: top}

	case CmdPause:
		res, err := s.handler.Pause(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, PauseResult: res}

	case CmdPauseSnapshot:
		sp, ok := s.handler.(SnapshotPauser)
		if !ok {
			return Response{OK: false, Error: "pause snapshot is not supported by this pipeline"}
		}
		res, err := sp.PauseSnapshot(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, PauseResult: res}

	case CmdResume:
		res, err := s.handler.Resume(ctx, req.SnapshotOnly)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, ResumeResult: res}

	case CmdThrottleSet:
		res, err := s.handler.ThrottleSet(ctx, req)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, ThrottleResult: res}

	case CmdCheckpointShow:
		res, err := s.handler.CheckpointShow(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, CheckpointResult: res}

	case CmdCheckpointRewind:
		res, err := s.handler.CheckpointRewind(ctx, req.RewindTo)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, CheckpointResult: res}

	case CmdVerifyFullBegin, CmdVerifyFullDone:
		fl, ok := s.handler.(FullVerifyListener)
		if !ok {
			return Response{OK: false, Error: "this pipeline does not take full verify results"}
		}
		var msg string
		var err error
		if req.Command == CmdVerifyFullBegin {
			msg, err = fl.VerifyFullBegin(ctx)
		} else {
			msg, err = fl.VerifyFullDone(ctx, req.Token, req.VerifiedTables)
		}
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, Message: msg}

	case CmdVerifyDelta:
		dv, ok := s.handler.(DeltaVerifier)
		if !ok {
			return Response{OK: false, Error: "verify delta is not supported by this pipeline"}
		}
		msg, err := dv.VerifyDelta(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, Message: msg}

	case CmdSnapshotAdd:
		sa, ok := s.handler.(SnapshotAdder)
		if !ok {
			return Response{OK: false, Error: "snapshot add is not supported by this pipeline"}
		}
		if err := sa.SnapshotAdd(ctx, req.Table); err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true}

	case CmdStatus:
		sp, ok := s.handler.(StatusProvider)
		if !ok {
			return Response{OK: false, Error: "status is not supported by this pipeline"}
		}
		st, err := sp.Status(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, Status: st}

	case CmdTables:
		tp, ok := s.handler.(TablesProvider)
		if !ok {
			return Response{OK: false, Error: "tables is not supported by this pipeline"}
		}
		ts, err := tp.Tables(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, Tables: ts}

	case CmdEvents:
		ep, ok := s.handler.(EventsProvider)
		if !ok {
			return Response{OK: false, Error: "events is not supported by this pipeline"}
		}
		ev, err := ep.Events(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, Events: ev}

	case CmdSourceTables:
		sp, ok := s.handler.(SourceTablesProvider)
		if !ok {
			return Response{OK: false, Error: "source_tables is not supported by this pipeline"}
		}
		ts, err := sp.SourceTables(ctx)
		if err != nil {
			return Response{OK: false, Error: err.Error()}
		}
		return Response{OK: true, SourceTables: ts}

	default:
		return Response{OK: false, Error: fmt.Sprintf("unknown command: %s", req.Command)}
	}
}

// Close đóng listener và dọn dẹp file socket.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.cancelBase != nil {
		s.cancelBase()
	}
	var err error
	hadListener := s.listener != nil
	if hadListener {
		err = s.listener.Close()
		s.listener = nil
	}
	s.mu.Unlock()

	s.wg.Wait()
	if hadListener {
		_ = os.Remove(s.socketPath)
	}
	s.mu.Lock()
	if s.lock != nil {
		_ = s.lock.Close() // releases the flock after the path is gone
		s.lock = nil
	}
	s.mu.Unlock()
	return err
}
