package svitloauth

import (
	"errors"
	"io"
	"os"
	"syscall"
)

// testAfterOpenStat lets package tests simulate a descriptor or metadata
// change between the initial trust check and the final post-read check.
var testAfterOpenStat func(path string)

type fileIdentity struct {
	dev   uint64
	ino   uint64
	uid   uint32
	gid   uint32
	mode  uint32
	size  int64
	nlink uint64
	mtime int64
	ctime int64
}

func readTrustedManifest(path string) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, ErrUnsafeManifestFile
		}
		return nil, ErrUnreadableManifest
	}
	defer file.Close()

	beforeInfo, err := file.Stat()
	if err != nil {
		return nil, ErrUnreadableManifest
	}
	before, err := identityOf(beforeInfo)
	if err != nil {
		return nil, err
	}
	if err := checkTrustedFile(before, uint32(os.Geteuid())); err != nil {
		return nil, err
	}
	if before.size > MaxManifestBytes {
		return nil, ErrManifestTooLarge
	}
	if testAfterOpenStat != nil {
		testAfterOpenStat(path)
	}
	data, err := io.ReadAll(io.LimitReader(file, MaxManifestBytes+1))
	if err != nil {
		return nil, ErrUnreadableManifest
	}
	if len(data) > MaxManifestBytes {
		return nil, ErrManifestTooLarge
	}
	afterInfo, err := file.Stat()
	if err != nil {
		return nil, ErrUnreadableManifest
	}
	after, err := identityOf(afterInfo)
	if err != nil {
		return nil, err
	}
	if after != before {
		return nil, ErrManifestChanged
	}
	return data, nil
}

func identityOf(info os.FileInfo) (fileIdentity, error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileIdentity{}, ErrUnsafeManifestFile
	}
	return fileIdentity{
		dev:   uint64(stat.Dev),
		ino:   stat.Ino,
		uid:   stat.Uid,
		gid:   stat.Gid,
		mode:  stat.Mode,
		size:  stat.Size,
		nlink: uint64(stat.Nlink),
		mtime: stat.Mtim.Sec*1_000_000_000 + stat.Mtim.Nsec,
		ctime: stat.Ctim.Sec*1_000_000_000 + stat.Ctim.Nsec,
	}, nil
}

// checkTrustedFile verifies that the opened descriptor is a regular, singly
// linked file owned by root or the deployment operator, that untrusted
// principals cannot write it, and that the service identity cannot write it.
func checkTrustedFile(identity fileIdentity, euid uint32) error {
	if identity.mode&uint32(syscall.S_IFMT) != uint32(syscall.S_IFREG) {
		return ErrUnsafeManifestFile
	}
	if identity.nlink != 1 {
		return ErrUnsafeManifestFile
	}
	if identity.uid != 0 && identity.uid != euid {
		return ErrUnsafeManifestFile
	}
	perm := identity.mode & 0o7777
	if perm&0o7000 != 0 {
		return ErrUnsafeManifestFile
	}
	if perm&0o002 != 0 || perm&0o020 != 0 {
		return ErrUnsafeManifestFile
	}
	if identity.uid == euid && perm&0o200 != 0 {
		return ErrUnsafeManifestFile
	}
	return nil
}
