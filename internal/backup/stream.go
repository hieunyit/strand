package backup

// Strand backup stream format "SBK1": optional streaming compression (zstd or gzip) and optional client-side
// AES-256-GCM encryption of a backup payload. Raw payloads (neither option) are stored byte-for-byte
// without a header so native tools can read them directly, and so are gzip-compressed payloads that are not
// encrypted (format "gzip": a standard .gz file, dump.sql.gz or base.tar.gz, that gunzip and tar -xzf read).
//
//	header  := magic "STRNDBK1" | flags u8 | chunk u32 BE | keyIDLen u8 | keyID | [salt 32 | keycheck 8]
//	flags   := bit 0 zstd | bit 1 AES-256-GCM | bit 2 gzip (at most one compression bit)
//	body    := compress(plaintext)                   when only compressed (zstd or gzip stream)
//	         | frame* (last frame flagged)           when encrypted (of the compressed bytes if compressed)
//	frame   := len u32 BE | AES-256-GCM(streamKey, nonce = counter u88 BE | last u8, aad = header)
//
// streamKey = HKDF-SHA256(masterKey, salt, "strand-backup-v1 aes-256-gcm"): a fresh random salt per
// stream gives every backup its own key, so counter nonces never repeat under one key. The flagged last
// frame (STREAM construction) makes truncation and frame reordering detectable; data after it is
// rejected. keycheck = HMAC-SHA256(streamKey, "strand-backup-keycheck")[:8] gives a clear "wrong key"
// error before any frame is decrypted.

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"runtime"
	"strings"

	"github.com/klauspost/compress/zstd"
	"github.com/klauspost/pgzip"
)

const (
	streamMagic   = "STRNDBK1"
	flagZstd      = 1 << 0
	flagAESGCM    = 1 << 1
	flagGzip      = 1 << 2
	flagsCompress = flagZstd | flagGzip
	defaultChunk  = 1 << 20
	maxChunk      = 16 << 20
	saltLen       = 32
	keyCheckLen   = 8
	hkdfInfo      = "strand-backup-v1 aes-256-gcm"
	keyCheckLabel = "strand-backup-keycheck"
	FormatRaw     = "raw"
	FormatSBK1    = "sbk1"
	// FormatGzip is a standard gzip file (compressed with gzip, not encrypted).
	FormatGzip      = "gzip"
	CompressionZstd = "zstd"
	CompressionGzip = "gzip"
)

// Compressions are the compression algorithms of a backup payload (CompressionZstd is the default).
var Compressions = []string{CompressionZstd, CompressionGzip}

// ValidCompression reports whether name is a supported algorithm ("" means the default, zstd).
func ValidCompression(name string) bool {
	if name == "" {
		return true
	}
	for _, c := range Compressions {
		if c == name {
			return true
		}
	}
	return false
}

// CompressionName is the algorithm a payload is compressed with when compression is on: name, or zstd.
func CompressionName(name string) string {
	if name = strings.ToLower(strings.TrimSpace(name)); name == "" {
		return CompressionZstd
	}
	return name
}

func compressionFlag(name string) (byte, error) {
	switch CompressionName(name) {
	case CompressionZstd:
		return flagZstd, nil
	case CompressionGzip:
		return flagGzip, nil
	}
	return 0, fmt.Errorf("backup stream: unsupported compression %q (use %s)", name, strings.Join(Compressions, ", "))
}

var (
	ErrWrongKey     = errors.New("backup stream: wrong encryption key")
	ErrUnknownKey   = errors.New("backup stream: encryption key is not configured")
	ErrCorrupt      = errors.New("backup stream: corrupt or tampered data")
	ErrTruncated    = errors.New("backup stream: truncated (final frame missing)")
	ErrNotEncrypted = errors.New("backup stream: not an SBK1 stream")
)

// EncodeOptions selects the transformations applied by NewEncoder.
type EncodeOptions struct {
	Compress bool
	// Algorithm is the compression algorithm when Compress is set: zstd (default) or gzip.
	Algorithm string
	// Level is the compression level (1 fastest .. 4 best; 0 = default 2), mapped to each algorithm's own
	// levels: zstd fastest/default/better/best, gzip 1/6/7/9.
	Level int
	// Key encrypts the stream when non-nil.
	Key *Key
	// ChunkSize is the encrypted frame size (default 1 MiB).
	ChunkSize int
}

// Compression is the catalog compression of the options ("" when not compressed).
func (o EncodeOptions) Compression() string {
	if !o.Compress {
		return ""
	}
	return CompressionName(o.Algorithm)
}

// FormatExt is the object name suffix of a payload format: .sbk for SBK1, .gz for gzip, none for raw.
func FormatExt(format string) string {
	switch format {
	case FormatSBK1:
		return ".sbk"
	case FormatGzip:
		return ".gz"
	}
	return ""
}

// Format reports the catalog format for the options.
func (o EncodeOptions) Format() string {
	if o.Key == nil && o.Compression() == CompressionGzip {
		return FormatGzip
	}
	if o.Compress || o.Key != nil {
		return FormatSBK1
	}
	return FormatRaw
}

// StreamStats describes the plaintext seen by an encoder or decoder.
type StreamStats struct {
	PlainBytes  int64
	PlainSHA256 string
}

// Encoder transforms plaintext written to it into the stored representation written to dst.
type Encoder struct {
	dst     io.Writer
	plain   hash.Hash
	n       int64
	zw      io.WriteCloser
	enc     *frameWriter
	sink    io.Writer // where (possibly compressed) bytes go
	closed  bool
	raw     bool
	errLast error
}

// NewEncoder writes the stream header (unless raw) and returns a plaintext writer. Close must be called
// to flush the final frame; it does not close dst.
func NewEncoder(dst io.Writer, opt EncodeOptions) (*Encoder, error) {
	e := &Encoder{dst: dst, plain: sha256.New()}
	if !opt.Compress && opt.Key == nil {
		e.raw, e.sink = true, dst
		return e, nil
	}
	if opt.Format() == FormatGzip {
		zw, err := newCompressor(dst, flagGzip, opt.Level)
		if err != nil {
			return nil, err
		}
		e.raw, e.sink, e.zw = true, dst, zw
		return e, nil
	}
	chunk := opt.ChunkSize
	if chunk <= 0 {
		chunk = defaultChunk
	}
	if chunk > maxChunk {
		return nil, fmt.Errorf("backup stream: chunk size %d exceeds %d", chunk, maxChunk)
	}
	var flags byte
	if opt.Compress {
		f, err := compressionFlag(opt.Algorithm)
		if err != nil {
			return nil, err
		}
		flags |= f
	}
	header := new(bytes.Buffer)
	header.WriteString(streamMagic)
	var streamKey []byte
	if opt.Key != nil {
		if err := opt.Key.validate(); err != nil {
			return nil, err
		}
		flags |= flagAESGCM
	}
	header.WriteByte(flags)
	_ = binary.Write(header, binary.BigEndian, uint32(chunk))
	keyID := ""
	if opt.Key != nil {
		keyID = opt.Key.ID
	}
	header.WriteByte(byte(len(keyID)))
	header.WriteString(keyID)
	if opt.Key != nil {
		salt := make([]byte, saltLen)
		if _, err := rand.Read(salt); err != nil {
			return nil, err
		}
		var err error
		streamKey, err = deriveStreamKey(opt.Key.Secret, salt)
		if err != nil {
			return nil, err
		}
		header.Write(salt)
		header.Write(keyCheck(streamKey))
	}
	if _, err := dst.Write(header.Bytes()); err != nil {
		return nil, err
	}
	e.sink = dst
	if opt.Key != nil {
		fw, err := newFrameWriter(dst, streamKey, header.Bytes(), chunk)
		if err != nil {
			return nil, err
		}
		e.enc, e.sink = fw, fw
	}
	if opt.Compress {
		zw, err := newCompressor(e.sink, flags&flagsCompress, opt.Level)
		if err != nil {
			return nil, err
		}
		e.zw = zw
	}
	return e, nil
}

// newCompressor returns the writer of one compression flag at a level 1 (fastest) .. 4 (best), 0 = 2.
func newCompressor(dst io.Writer, flag byte, level int) (io.WriteCloser, error) {
	if level < 0 || level > 4 {
		return nil, fmt.Errorf("backup stream: compression level %d is outside 0-4", level)
	}
	procs := runtime.GOMAXPROCS(0)
	switch flag {
	case flagZstd:
		l := zstd.SpeedDefault
		switch level {
		case 1:
			l = zstd.SpeedFastest
		case 3:
			l = zstd.SpeedBetterCompression
		case 4:
			l = zstd.SpeedBestCompression
		}
		return zstd.NewWriter(dst, zstd.WithEncoderLevel(l), zstd.WithEncoderConcurrency(procs))
	case flagGzip:
		l := [...]int{6, 1, 6, 7, 9}[level]
		zw, err := pgzip.NewWriterLevel(dst, l)
		if err != nil {
			return nil, err
		}
		if err := zw.SetConcurrency(1<<20, procs); err != nil {
			return nil, err
		}
		return zw, nil
	}
	return nil, fmt.Errorf("backup stream: unknown compression flag %#x", flag)
}

func (e *Encoder) Write(p []byte) (int, error) {
	if e.closed {
		return 0, errors.New("backup stream: write after close")
	}
	e.plain.Write(p)
	e.n += int64(len(p))
	if e.zw != nil {
		return e.zw.Write(p)
	}
	return e.sink.Write(p)
}

// Close flushes compression and writes the final authenticated frame.
func (e *Encoder) Close() error {
	if e.closed {
		return e.errLast
	}
	e.closed = true
	if e.zw != nil {
		if err := e.zw.Close(); err != nil {
			e.errLast = err
			return err
		}
	}
	if e.enc != nil {
		e.errLast = e.enc.finish()
	}
	return e.errLast
}

// Stats returns the plaintext size and SHA-256 (valid after Close).
func (e *Encoder) Stats() StreamStats {
	return StreamStats{PlainBytes: e.n, PlainSHA256: hex.EncodeToString(e.plain.Sum(nil))}
}

// StreamHeader is the parsed SBK1 header.
type StreamHeader struct {
	Compressed bool
	// Compression is the algorithm of a compressed stream (zstd or gzip).
	Compression string
	Encrypted   bool
	KeyID       string
	ChunkSize   int
}

// Decoder reads the plaintext of a stored stream and verifies it while reading.
type Decoder struct {
	Header StreamHeader
	r      io.Reader
	zr     io.Closer
	plain  hash.Hash
	n      int64
	want   string
	wantN  int64
	done   bool
}

// DecodeOptions controls NewDecoder. Format "raw" passes bytes through.
type DecodeOptions struct {
	Format string
	Keys   *Keyring
	// PlainSHA256/PlainBytes, when set, are verified at EOF (the final Read returns an error instead of EOF).
	PlainSHA256 string
	PlainBytes  int64
}

// NewDecoder wraps src. For SBK1 it parses the header, checks the key and returns a plaintext reader.
func NewDecoder(src io.Reader, opt DecodeOptions) (*Decoder, error) {
	d := &Decoder{plain: sha256.New(), want: opt.PlainSHA256, wantN: -1}
	if opt.PlainSHA256 != "" {
		d.wantN = opt.PlainBytes
	}
	if opt.Format == "" || opt.Format == FormatRaw {
		d.r = src
		return d, nil
	}
	if opt.Format == FormatGzip {
		zr, err := pgzip.NewReader(src)
		if err != nil {
			return nil, fmt.Errorf("%w: gzip: %v", ErrCorrupt, err)
		}
		d.Header = StreamHeader{Compressed: true, Compression: CompressionGzip}
		d.zr, d.r = zr, zr
		return d, nil
	}
	if opt.Format != FormatSBK1 {
		return nil, fmt.Errorf("backup stream: unsupported format %q", opt.Format)
	}
	br := bufio.NewReaderSize(src, 64<<10)
	header := new(bytes.Buffer)
	fixed := make([]byte, len(streamMagic)+1+4+1)
	if _, err := io.ReadFull(br, fixed); err != nil {
		return nil, fmt.Errorf("%w: header: %v", ErrCorrupt, err)
	}
	header.Write(fixed)
	if string(fixed[:len(streamMagic)]) != streamMagic {
		return nil, ErrNotEncrypted
	}
	flags := fixed[len(streamMagic)]
	if flags&^(flagsCompress|flagAESGCM) != 0 {
		return nil, fmt.Errorf("%w: unknown flags %#x", ErrCorrupt, flags)
	}
	comp := flags & flagsCompress
	if comp&(comp-1) != 0 {
		return nil, fmt.Errorf("%w: more than one compression flag %#x", ErrCorrupt, flags)
	}
	chunk := int(binary.BigEndian.Uint32(fixed[len(streamMagic)+1:]))
	keyIDLen := int(fixed[len(fixed)-1])
	keyID := make([]byte, keyIDLen)
	if _, err := io.ReadFull(br, keyID); err != nil {
		return nil, fmt.Errorf("%w: key id: %v", ErrCorrupt, err)
	}
	header.Write(keyID)
	d.Header = StreamHeader{Compressed: comp != 0, Compression: map[byte]string{flagZstd: CompressionZstd, flagGzip: CompressionGzip}[comp], Encrypted: flags&flagAESGCM != 0, KeyID: string(keyID), ChunkSize: chunk}
	var body io.Reader = br
	if d.Header.Encrypted {
		if chunk <= 0 || chunk > maxChunk {
			return nil, fmt.Errorf("%w: invalid chunk size", ErrCorrupt)
		}
		tail := make([]byte, saltLen+keyCheckLen)
		if _, err := io.ReadFull(br, tail); err != nil {
			return nil, fmt.Errorf("%w: salt: %v", ErrCorrupt, err)
		}
		header.Write(tail)
		if opt.Keys == nil {
			return nil, fmt.Errorf("%w: backup is encrypted with key %q; configure STRAND_BACKUP_ENCRYPTION_KEYS", ErrUnknownKey, d.Header.KeyID)
		}
		k, ok := opt.Keys.Get(d.Header.KeyID)
		if !ok {
			return nil, fmt.Errorf("%w: backup is encrypted with key %q; configure STRAND_BACKUP_ENCRYPTION_KEYS", ErrUnknownKey, d.Header.KeyID)
		}
		streamKey, err := deriveStreamKey(k.Secret, tail[:saltLen])
		if err != nil {
			return nil, err
		}
		if !hmac.Equal(keyCheck(streamKey), tail[saltLen:]) {
			return nil, fmt.Errorf("%w for key id %q", ErrWrongKey, d.Header.KeyID)
		}
		fr, err := newFrameReader(br, streamKey, header.Bytes(), chunk)
		if err != nil {
			return nil, err
		}
		body = fr
	} else if keyIDLen != 0 {
		return nil, fmt.Errorf("%w: key id on an unencrypted stream", ErrCorrupt)
	}
	compressed := body
	switch comp {
	case flagZstd:
		zr, err := zstd.NewReader(body, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxWindow(1<<30))
		if err != nil {
			return nil, err
		}
		d.zr, body = zr.IOReadCloser(), zr
	case flagGzip:
		zr, err := pgzip.NewReader(body)
		if err != nil {
			return nil, fmt.Errorf("%w: gzip: %v", ErrCorrupt, err)
		}
		d.zr, body = zr, zr
	}
	if comp != 0 {
		body = &endChecked{r: body, src: compressed}
	}
	d.r = body
	return d, nil
}

// endChecked reports bytes left after the compressed stream ends as corruption, and reads the source to
// its end so an encrypted stream's final frame is always checked.
type endChecked struct {
	r, src io.Reader
}

func (c *endChecked) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if !errors.Is(err, io.EOF) {
		return n, err
	}
	var one [1]byte
	m, serr := io.ReadFull(c.src, one[:])
	if m > 0 {
		return n, fmt.Errorf("%w: data after the end of the compressed stream", ErrCorrupt)
	}
	if serr != nil && !errors.Is(serr, io.EOF) {
		return n, serr
	}
	return n, io.EOF
}

func (d *Decoder) Read(p []byte) (int, error) {
	n, err := d.r.Read(p)
	if n > 0 {
		d.plain.Write(p[:n])
		d.n += int64(n)
	}
	if errors.Is(err, io.EOF) && !d.done {
		d.done = true
		if d.want != "" {
			if d.wantN >= 0 && d.n != d.wantN {
				return n, fmt.Errorf("%w: plaintext size %d, catalog says %d", ErrCorrupt, d.n, d.wantN)
			}
			if got := hex.EncodeToString(d.plain.Sum(nil)); got != d.want {
				return n, fmt.Errorf("%w: plaintext SHA-256 differs from the catalog", ErrCorrupt)
			}
		}
	}
	return n, err
}

// Close releases decoder resources (not the source).
func (d *Decoder) Close() error {
	if d.zr != nil {
		d.zr.Close()
	}
	return nil
}

// Stats returns plaintext bytes and SHA-256 read so far.
func (d *Decoder) Stats() StreamStats {
	return StreamStats{PlainBytes: d.n, PlainSHA256: hex.EncodeToString(d.plain.Sum(nil))}
}

func deriveStreamKey(master, salt []byte) ([]byte, error) {
	return hkdf.Key(sha256.New, master, salt, hkdfInfo, 32)
}

func keyCheck(streamKey []byte) []byte {
	m := hmac.New(sha256.New, streamKey)
	m.Write([]byte(keyCheckLabel))
	return m.Sum(nil)[:keyCheckLen]
}

func nonceFor(counter uint64, last bool) []byte {
	n := make([]byte, 12)
	binary.BigEndian.PutUint64(n[3:11], counter)
	if last {
		n[11] = 1
	}
	return n
}

type frameWriter struct {
	dst     io.Writer
	aead    cipher.AEAD
	aad     []byte
	buf     []byte
	chunk   int
	counter uint64
	out     []byte
}

func newFrameWriter(dst io.Writer, key, aad []byte, chunk int) (*frameWriter, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &frameWriter{dst: dst, aead: aead, aad: append([]byte(nil), aad...), chunk: chunk, buf: make([]byte, 0, chunk)}, nil
}

func (w *frameWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		// A full buffer is sealed only when more data arrives, so the final frame is never empty unless
		// the whole stream is empty and the last frame is always flagged.
		if len(w.buf) == w.chunk {
			if err := w.seal(false); err != nil {
				return total - len(p), err
			}
		}
		n := copy(w.buf[len(w.buf):w.chunk], p)
		w.buf = w.buf[:len(w.buf)+n]
		p = p[n:]
	}
	return total, nil
}

func (w *frameWriter) seal(last bool) error {
	if w.counter == 1<<64-1 {
		return errors.New("backup stream: too many frames")
	}
	w.out = w.aead.Seal(w.out[:0], nonceFor(w.counter, last), w.buf, w.aad)
	w.counter++
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(w.out)))
	if _, err := w.dst.Write(l[:]); err != nil {
		return err
	}
	_, err := w.dst.Write(w.out)
	w.buf = w.buf[:0]
	return err
}

func (w *frameWriter) finish() error { return w.seal(true) }

type frameReader struct {
	src     io.Reader
	aead    cipher.AEAD
	aad     []byte
	chunk   int
	counter uint64
	plain   []byte
	pos     int
	ct      []byte
	last    bool
}

func newFrameReader(src io.Reader, key, aad []byte, chunk int) (*frameReader, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &frameReader{src: src, aead: aead, aad: append([]byte(nil), aad...), chunk: chunk}, nil
}

func (r *frameReader) Read(p []byte) (int, error) {
	for r.pos >= len(r.plain) {
		if r.last {
			// Nothing may follow the final frame.
			var one [1]byte
			if n, _ := io.ReadFull(r.src, one[:]); n != 0 {
				return 0, fmt.Errorf("%w: data after the final frame", ErrCorrupt)
			}
			return 0, io.EOF
		}
		if err := r.next(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.plain[r.pos:])
	r.pos += n
	return n, nil
}

func (r *frameReader) next() error {
	var l [4]byte
	if _, err := io.ReadFull(r.src, l[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return ErrTruncated
		}
		return err
	}
	size := int(binary.BigEndian.Uint32(l[:]))
	if size < r.aead.Overhead() || size > r.chunk+r.aead.Overhead() {
		return fmt.Errorf("%w: invalid frame length", ErrCorrupt)
	}
	if cap(r.ct) < size {
		r.ct = make([]byte, size)
	}
	r.ct = r.ct[:size]
	if _, err := io.ReadFull(r.src, r.ct); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return ErrTruncated
		}
		return err
	}
	plain, err := r.aead.Open(r.plain[:0], nonceFor(r.counter, false), r.ct, r.aad)
	if err != nil {
		plain, err = r.aead.Open(r.plain[:0], nonceFor(r.counter, true), r.ct, r.aad)
		if err != nil {
			return fmt.Errorf("%w: frame %d failed authentication", ErrCorrupt, r.counter)
		}
		r.last = true
	}
	r.counter++
	r.plain, r.pos = plain, 0
	return nil
}
