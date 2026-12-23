package store

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

var (
	ErrUnsafePath = errors.New("unsafe database path")
	ErrAbsent     = errors.New("database absent; run adminctl init offline")
	ErrHeader     = errors.New("expected SQLite format 3 WAL database")
)

func regular(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && info.Mode().IsRegular() && st.Nlink == 1 && int(st.Uid) == os.Geteuid() && info.Mode().Perm()&0022 == 0
}

// The operator owns the private directory and excludes concurrent replacement
// throughout this handoff. Turso accepts a filename, not an open descriptor.
func localPath(ctx context.Context, path string, fresh bool) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if path == "" || path != filepath.Clean(path) || path != strings.TrimSpace(path) || strings.ContainsAny(path, "?#:\x00") || path == "." || path == ".." || strings.HasPrefix(path, "../") {
		return "", ErrUnsafePath
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if strings.HasSuffix(abs, suffix) {
			return "", ErrUnsafePath
		}
	}
	parent := filepath.Dir(abs)
	for dir := parent; ; dir = filepath.Dir(dir) {
		info, err := os.Lstat(dir)
		if err != nil {
			return "", err
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !info.IsDir() || !ok || int(st.Uid) != os.Geteuid() && (dir == parent || st.Uid != 0) || info.Mode().Perm()&0022 != 0 && (dir == parent || info.Mode()&os.ModeSticky == 0) {
			return "", ErrUnsafePath
		}
		if dir == filepath.Dir(dir) {
			break
		}
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		info, err := os.Lstat(abs + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		if fresh || suffix == "-journal" || !regular(info) {
			return "", ErrUnsafePath
		}
	}
	return abs, nil
}

func existingPath(ctx context.Context, path string) (resolved string, err error) {
	abs, err := localPath(ctx, path, false)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(abs)
	if errors.Is(err, os.ErrNotExist) {
		return "", errors.Join(ErrAbsent, err)
	}
	if err != nil {
		return "", err
	}
	if !regular(info) {
		return "", ErrUnsafePath
	}
	if info.Size() < 100 {
		return "", ErrHeader
	}
	file, err := os.OpenFile(abs, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	opened, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !os.SameFile(info, opened) {
		return "", ErrUnsafePath
	}
	var header [100]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return "", err
	}
	if string(header[:16]) != "SQLite format 3\x00" || header[18] != 2 || header[19] != 2 {
		return "", ErrHeader
	}
	now, err := os.Lstat(abs)
	if err != nil {
		return "", err
	}
	if !regular(now) || !os.SameFile(info, now) {
		return "", ErrUnsafePath
	}
	return abs, ctx.Err()
}
