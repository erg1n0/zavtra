package svitloauth

import (
	"os"
	"syscall"
	"testing"
)

func TestCheckTrustedFileOwnerAndMode(t *testing.T) {
	const euid = 1000
	const egid = 1000
	regular := uint32(0400) | uint32(syscall.S_IFREG)
	tests := []struct {
		name  string
		ident fileIdentity
		euid  uint32
		valid bool
	}{
		{"root owned read only", fileIdentity{uid: 0, gid: 0, mode: regular, nlink: 1}, euid, true},
		{"operator owned read only", fileIdentity{uid: euid, gid: egid, mode: regular, nlink: 1}, euid, true},
		{"root owned owner writable", fileIdentity{uid: 0, gid: 0, mode: uint32(0600) | uint32(syscall.S_IFREG), nlink: 1}, euid, true},
		{"wrong owner", fileIdentity{uid: 1500, gid: egid, mode: regular, nlink: 1}, euid, false},
		{"service identity writable", fileIdentity{uid: euid, gid: egid, mode: uint32(0600) | uint32(syscall.S_IFREG), nlink: 1}, euid, false},
		{"group writable", fileIdentity{uid: euid, gid: egid, mode: uint32(0420) | uint32(syscall.S_IFREG), nlink: 1}, euid, false},
		{"world writable", fileIdentity{uid: euid, gid: egid, mode: uint32(0402) | uint32(syscall.S_IFREG), nlink: 1}, euid, false},
		{"non regular", fileIdentity{uid: euid, gid: egid, mode: uint32(0400) | uint32(syscall.S_IFDIR), nlink: 1}, euid, false},
		{"hard linked", fileIdentity{uid: euid, gid: egid, mode: regular, nlink: 2}, euid, false},
		{"setuid bit", fileIdentity{uid: euid, gid: egid, mode: uint32(04400) | uint32(syscall.S_IFREG), nlink: 1}, euid, false},
		{"root service writable", fileIdentity{uid: 0, gid: 0, mode: uint32(0600) | uint32(syscall.S_IFREG), nlink: 1}, 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := checkTrustedFile(tc.ident, tc.euid)
			if tc.valid && err != nil {
				t.Fatalf("checkTrustedFile error = %v, want valid", err)
			}
			if !tc.valid && err == nil {
				t.Fatal("checkTrustedFile accepted unsafe identity")
			}
		})
	}
}

func TestReadTrustedManifestRejectsIdentityChangeDuringRead(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/manifest.json"
	if err := os.WriteFile(path, []byte(`{"version":1}`), 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	previous := testAfterOpenStat
	testAfterOpenStat = func(path string) {
		_ = os.Chmod(path, 0444)
	}
	defer func() { testAfterOpenStat = previous }()

	if _, err := readTrustedManifest(path); err != ErrManifestChanged {
		t.Fatalf("error = %v, want ErrManifestChanged", err)
	}
}

func TestReadTrustedManifestRejectsUnreadable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses permission bits")
	}
	dir := t.TempDir()
	path := dir + "/manifest.json"
	if err := os.WriteFile(path, []byte(`{"version":1}`), 0000); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0000); err != nil {
		t.Fatal(err)
	}
	if _, err := readTrustedManifest(path); err != ErrUnreadableManifest {
		t.Fatalf("error = %v, want ErrUnreadableManifest", err)
	}
}
