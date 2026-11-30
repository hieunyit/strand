package backup

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
)

func encodeAll(t *testing.T, opt EncodeOptions, plain []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	enc, err := NewEncoder(&out, opt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Write(plain); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func decodeStored(stored []byte, opt DecodeOptions) ([]byte, error) {
	dec, err := NewDecoder(bytes.NewReader(stored), opt)
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	return io.ReadAll(dec)
}

// Compression was zstd inside Strand's own sbk1 container only, so a compressed backup could not be opened
// without Strand. gzip without encryption is now a standard .gz file (gunzip, tar -xzf); with encryption it
// is gzip inside sbk1.
func TestGzipCompression(t *testing.T) {
	plain := bytes.Repeat([]byte("INSERT INTO t VALUES (1,'abc');\n"), 50000)
	for level := 0; level <= 4; level++ {
		opt := EncodeOptions{Compress: true, Algorithm: CompressionGzip, Level: level}
		if opt.Format() != FormatGzip || opt.Compression() != CompressionGzip || FormatExt(opt.Format()) != ".gz" {
			t.Fatalf("level %d: format %q compression %q", level, opt.Format(), opt.Compression())
		}
		stored := encodeAll(t, opt, plain)
		if len(stored) >= len(plain)/10 {
			t.Errorf("level %d: %d bytes stored for %d", level, len(stored), len(plain))
		}
		// A standard gzip reader opens it.
		zr, err := gzip.NewReader(bytes.NewReader(stored))
		if err != nil {
			t.Fatalf("level %d: not a gzip file: %v", level, err)
		}
		got, err := io.ReadAll(zr)
		if err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("level %d: gunzip: %v", level, err)
		}
		// And so does Strand, checking the catalog digest.
		h := sha256.Sum256(plain)
		sum := hex.EncodeToString(h[:])
		got, err = decodeStored(stored, DecodeOptions{Format: FormatGzip, PlainSHA256: sum, PlainBytes: int64(len(plain))})
		if err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("level %d: decode: %v", level, err)
		}
		if err := validateMeta(Meta{Format: FormatGzip, Compression: CompressionGzip}); err != nil {
			t.Fatal(err)
		}
	}

	// Truncated or with trailing bytes: refused.
	stored := encodeAll(t, EncodeOptions{Compress: true, Algorithm: CompressionGzip}, plain)
	if _, err := decodeStored(stored[:len(stored)-20], DecodeOptions{Format: FormatGzip}); err == nil {
		t.Error("truncated gzip accepted")
	}
	if _, err := decodeStored(append(append([]byte(nil), stored...), "junk"...), DecodeOptions{Format: FormatGzip}); err == nil {
		t.Error("gzip with trailing bytes accepted")
	}

	// Encrypted: gzip inside sbk1, which a wrong key cannot open.
	k := testKey(t, "k1")
	ring, _ := NewKeyring(k)
	opt := EncodeOptions{Compress: true, Algorithm: CompressionGzip, Key: &k}
	if opt.Format() != FormatSBK1 || opt.Compression() != CompressionGzip {
		t.Fatalf("encrypted gzip: format %q compression %q", opt.Format(), opt.Compression())
	}
	stored = encodeAll(t, opt, plain)
	if bytes.Contains(stored, []byte("INSERT INTO")) {
		t.Fatal("plaintext in an encrypted stream")
	}
	dec, err := NewDecoder(bytes.NewReader(stored), DecodeOptions{Format: FormatSBK1, Keys: ring})
	if err != nil {
		t.Fatal(err)
	}
	if !dec.Header.Encrypted || dec.Header.Compression != CompressionGzip {
		t.Errorf("header = %+v", dec.Header)
	}
	if got, err := io.ReadAll(dec); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("encrypted gzip: %v", err)
	}
	other, _ := NewKeyring(testKey(t, "k1"))
	if _, err := decodeStored(stored, DecodeOptions{Format: FormatSBK1, Keys: other}); !errors.Is(err, ErrWrongKey) {
		t.Errorf("wrong key: %v", err)
	}

	// zstd stays the default; unknown algorithms are refused everywhere.
	if (EncodeOptions{Compress: true}).Compression() != CompressionZstd || (EncodeOptions{Compress: true}).Format() != FormatSBK1 {
		t.Error("default compression is not zstd in sbk1")
	}
	if _, err := NewEncoder(io.Discard, EncodeOptions{Compress: true, Algorithm: "bzip2"}); err == nil {
		t.Error("bzip2 accepted")
	}
	if err := validateMeta(Meta{Format: FormatGzip, Compression: CompressionGzip, KeyID: "k1"}); err == nil {
		t.Error("encrypted payload with format gzip accepted")
	}
	if err := validateMeta(Meta{Format: FormatSBK1, Compression: "lz4"}); err == nil || !strings.Contains(err.Error(), "compression") {
		t.Errorf("lz4 meta: %v", err)
	}
}
