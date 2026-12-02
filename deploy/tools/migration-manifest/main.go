// Command migration-manifest extracts the exact contents of the migrations
// embedded with //go:embed in a stripped Go ELF binary.
//
// Go stores an embed.FS as a static []file table: one 48-byte entry per file
// holding the name string (pointer, length), the data string (pointer,
// length), and a 16-byte compiler hash. The table is preceded by its slice
// header (data pointer, length, capacity). The data pointer is the table
// address plus the 24-byte header, so the table can be found without symbol
// information even in a -s -w binary. This command reads that table directly,
// hashes exactly the stored number of content bytes, and never executes the
// binary or opens a database.
//
// Usage:
//
//	migration-manifest [-prefix migrations/] BINARY
//		print one "<base>\t<sha256>" line per embedded file under prefix
//
//	migration-manifest -check DIR [-prefix migrations/] BINARY
//		exit 0 only when the embedded set under prefix exactly equals the
//		.sql files in DIR and every SHA-256 matches
package main

import (
	"bytes"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const (
	// embed.file is name string + data string + 16-byte hash.
	entrySize  = 48
	headerSize = 24 // slice data pointer, length, capacity
	maxNameLen = 4096
	maxDataLen = 64 << 20
	maxEntries = 1 << 20
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "migration-manifest: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("migration-manifest", flag.ExitOnError)
	checkDir := fs.String("check", "", "directory of repository .sql migrations to compare against")
	prefix := fs.String("prefix", "migrations/", "embedded name prefix to select")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: migration-manifest [-check DIR] [-prefix migrations/] BINARY")
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("exactly one binary argument is required")
	}

	embedded, err := embeddedMigrations(fs.Arg(0), *prefix)
	if err != nil {
		return err
	}
	if *checkDir == "" {
		names := make([]string, 0, len(embedded))
		for name := range embedded {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			fmt.Printf("%s\t%s\n", name, embedded[name])
		}
		return nil
	}
	return checkAgainstDir(*checkDir, embedded)
}

// region maps a file range to load addresses.
type region struct {
	addr uint64
	off  uint64
	size uint64
}

func (r region) vaddr(off uint64) uint64 { return r.addr + (off - r.off) }

func allocRegions(f *elf.File, fileLen uint64) ([]region, error) {
	var regions []region
	for _, s := range f.Sections {
		if s.Type == elf.SHT_NOBITS || s.Flags&elf.SHF_ALLOC == 0 || s.Addr == 0 || s.Size == 0 {
			continue
		}
		if s.Offset > fileLen || s.Size > fileLen-s.Offset {
			continue
		}
		regions = append(regions, region{addr: s.Addr, off: s.Offset, size: s.Size})
	}
	if len(regions) == 0 {
		return nil, errors.New("no allocatable sections")
	}
	return regions, nil
}

func vaddrToOffset(regions []region, vaddr uint64) (uint64, bool) {
	for _, r := range regions {
		if vaddr >= r.addr && vaddr < r.addr+r.size {
			return r.off + (vaddr - r.addr), true
		}
	}
	return 0, false
}

// embeddedMigrations returns base name to SHA-256 for every embedded regular
// file whose full name starts with prefix.
func embeddedMigrations(path, prefix string) (map[string]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	f, err := elf.NewFile(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("parse elf %s: %w", path, err)
	}
	regions, err := allocRegions(f, uint64(len(raw)))
	if err != nil {
		return nil, fmt.Errorf("parse elf %s: %w", path, err)
	}

	embedded := make(map[string]string)
	found := false
	for _, r := range regions {
		// The slice header holds pointers, so the compiler/linker aligns it to
		// the pointer size. Scan only those offsets.
		start := r.off
		for r.vaddr(start)%8 != 0 {
			start++
		}
		for off := start; off+headerSize <= r.off+r.size; off += 8 {
			vaddr := r.vaddr(off)
			dataPtr := f.ByteOrder.Uint64(raw[off : off+8])
			n := f.ByteOrder.Uint64(raw[off+8 : off+16])
			cap := f.ByteOrder.Uint64(raw[off+16 : off+24])
			if n == 0 || n != cap || n > maxEntries || dataPtr != vaddr+headerSize {
				continue
			}
			entries, err := parseEmbedTable(f, raw, regions, off+headerSize, n)
			if err != nil {
				continue
			}
			found = true
			for _, e := range entries {
				if !strings.HasPrefix(e.name, prefix) {
					continue
				}
				if prev, ok := embedded[e.base]; ok && prev != e.hash {
					return nil, fmt.Errorf("conflicting embedded contents for %s", e.base)
				}
				embedded[e.base] = e.hash
			}
		}
	}
	if !found {
		return nil, fmt.Errorf("no embedded file table found in %s", path)
	}
	if len(embedded) == 0 {
		return nil, fmt.Errorf("no embedded migrations under %q in %s", prefix, path)
	}
	return embedded, nil
}

type embedFile struct {
	name string
	base string
	hash string
}

// parseEmbedTable validates and hashes every entry of one embed.FS table.
func parseEmbedTable(f *elf.File, raw []byte, regions []region, tableOff, n uint64) ([]embedFile, error) {
	var out []embedFile
	for i := uint64(0); i < n; i++ {
		off := tableOff + i*entrySize
		if off+entrySize > uint64(len(raw)) {
			return nil, errors.New("entry outside file")
		}
		namePtr := f.ByteOrder.Uint64(raw[off : off+8])
		nameLen := f.ByteOrder.Uint64(raw[off+8 : off+16])
		dataPtr := f.ByteOrder.Uint64(raw[off+16 : off+24])
		dataLen := f.ByteOrder.Uint64(raw[off+24 : off+32])
		if nameLen == 0 || nameLen > maxNameLen {
			return nil, errors.New("invalid name length")
		}
		nameOff, ok := vaddrToOffset(regions, namePtr)
		if !ok || nameOff+nameLen > uint64(len(raw)) {
			return nil, errors.New("invalid name pointer")
		}
		nameBytes := raw[nameOff : nameOff+nameLen]
		if bytes.IndexByte(nameBytes, 0) >= 0 {
			return nil, errors.New("NUL in name")
		}
		name := string(nameBytes)
		isDir := strings.HasSuffix(name, "/")
		if dataPtr == 0 && dataLen == 0 {
			if !isDir {
				return nil, errors.New("empty file entry")
			}
			continue
		}
		if isDir || dataPtr == 0 || dataLen == 0 || dataLen > maxDataLen {
			return nil, errors.New("invalid data string")
		}
		dataOff, ok := vaddrToOffset(regions, dataPtr)
		if !ok || dataOff+dataLen > uint64(len(raw)) {
			return nil, errors.New("invalid data pointer")
		}
		sum := sha256.Sum256(raw[dataOff : dataOff+dataLen])
		out = append(out, embedFile{
			name: name,
			base: filepath.Base(name),
			hash: hex.EncodeToString(sum[:]),
		})
	}
	return out, nil
}

func checkAgainstDir(dir string, embedded map[string]string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read migration directory %s: %w", dir, err)
	}
	repo := make(map[string]string)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		sum := sha256.Sum256(body)
		repo[entry.Name()] = hex.EncodeToString(sum[:])
	}
	if len(repo) == 0 {
		return fmt.Errorf("no .sql migrations in %s", dir)
	}

	var errs []error
	for name, want := range repo {
		got, ok := embedded[name]
		if !ok {
			errs = append(errs, fmt.Errorf("missing embedded migration: %s", name))
			continue
		}
		if got != want {
			errs = append(errs, fmt.Errorf("embedded migration body differs: %s (binary %s, repository %s)", name, got, want))
		}
	}
	for name := range embedded {
		if _, ok := repo[name]; !ok {
			errs = append(errs, fmt.Errorf("embedded migration not in repository: %s", name))
		}
	}
	return errors.Join(errs...)
}
