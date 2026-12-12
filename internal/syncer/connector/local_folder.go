//
// Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

package connector

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"github.com/zeebo/xxh3"
	"ragflow/internal/common"
	"ragflow/internal/utility"
)

// LocalFolderSource identifies an operator-provisioned, read-only folder.
const LocalFolderSource = "local_folder"

const (
	localFolderRootsEnv  = "RAGFLOW_LOCAL_FOLDER_ROOTS"
	localFolderMarker    = ".ragflow-source"
	localFolderBatchSize = 32
)

var (
	localFolderAliasPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	errLocalFolderTooLarge  = errors.New("file exceeds the document upload limit")
)

// LocalFolderConnector reads a named export provisioned for one tenant.
type LocalFolderConnector struct {
	alias            string
	dir              string
	limit            int64
	syncDeletedFiles bool
}

// NewLocalFolderConnector resolves an alias using the trusted tenant from the caller.
func NewLocalFolderConnector(tenantID string, config map[string]any) (*LocalFolderConnector, error) {
	alias, _ := config["root_alias"].(string)
	if !localFolderAliasPattern.MatchString(alias) {
		return nil, fmt.Errorf("invalid local folder root_alias")
	}
	var syncDeletedFiles bool
	for key, value := range config {
		switch key {
		case "root_alias":
		case "sync_deleted_files":
			var ok bool
			if syncDeletedFiles, ok = value.(bool); !ok {
				return nil, errors.New("local folder sync_deleted_files must be a boolean")
			}
		default:
			return nil, fmt.Errorf("unsupported local folder setting %q", key)
		}
	}
	var roots map[string]map[string]string
	if raw := os.Getenv(localFolderRootsEnv); raw != "" {
		if err := json.Unmarshal([]byte(raw), &roots); err != nil {
			return nil, fmt.Errorf("invalid %s configuration", localFolderRootsEnv)
		}
	}
	dir := roots[tenantID][alias]
	if tenantID == "" || !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("local folder alias is unavailable for this tenant")
	}
	return &LocalFolderConnector{alias: alias, dir: dir, limit: common.GetMaxDocumentUploadBytes(), syncDeletedFiles: syncDeletedFiles}, nil
}

// Validate checks export availability without traversing or reading any documents.
func (c *LocalFolderConnector) Validate(ctx context.Context) error {
	root, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return localFolderReadError(".", err)
	}
	defer dir.Close()
	if _, err := dir.ReadDir(1); err != nil && err != io.EOF {
		return localFolderReadError(".", err)
	}
	return ctx.Err()
}

func (c *LocalFolderConnector) open(ctx context.Context) (*os.Root, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(c.dir)
	if err != nil {
		return nil, localFolderReadError(".", err)
	}
	if err := c.checkMount(root); err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

// An unavailable mount may expose a real, empty directory at the same path.
// Check both the open directory's identity and a marker on the exported filesystem.
func (c *LocalFolderConnector) checkMount(root *os.Root) error {
	current, err := os.Stat(c.dir)
	if err != nil {
		return localFolderReadError(".", err)
	}
	opened, err := root.Stat(".")
	if err != nil {
		return localFolderReadError(".", err)
	}
	if !os.SameFile(current, opened) {
		return errors.New("local folder mount changed during scan")
	}
	info, err := root.Lstat(localFolderMarker)
	if err != nil {
		return localFolderReadError(localFolderMarker, err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("local folder marker must be a regular file")
	}
	marker, err := root.OpenFile(localFolderMarker, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return localFolderReadError(localFolderMarker, err)
	}
	defer marker.Close()
	openedMarker, err := marker.Stat()
	if err != nil {
		return localFolderReadError(localFolderMarker, err)
	}
	if !os.SameFile(info, openedMarker) {
		return errors.New("local folder marker changed during scan")
	}
	data, err := io.ReadAll(io.LimitReader(marker, int64(len(c.alias)+3)))
	if err != nil {
		return localFolderReadError(localFolderMarker, err)
	}
	switch string(data) {
	case c.alias, c.alias + "\n", c.alias + "\r\n":
		return nil
	}
	return errors.New("local folder marker does not match the selected alias")
}

// Return the export-relative name in task logs, including for OS errors that carry a host path.
func localFolderReadError(name string, err error) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		err = pathErr.Err
	}
	return fmt.Errorf("read local folder %q: %w", name, err)
}

type localFolderScan struct {
	*LocalFolderConnector
	root    *os.Root
	next    func() (string, error, bool)
	stop    func()
	failure error
}

func (c *LocalFolderConnector) scan(ctx context.Context) (*localFolderScan, error) {
	root, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	scan := &localFolderScan{LocalFolderConnector: c, root: root}
	// WalkDir visits entries in a deterministic order and does not follow symlinks.
	// Pull one entry at a time instead of materializing the whole tree in memory.
	scan.next, scan.stop = iter.Pull2(func(yield func(string, error) bool) {
		err := fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return localFolderReadError(name, err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if entry.Type().IsRegular() && name != localFolderMarker && utility.FilenameType(entry.Name()) != utility.FileTypeOTHER {
				if !yield(name, nil) {
					return fs.SkipAll
				}
			}
			return nil
		})
		if err != nil {
			yield("", err)
		}
	})
	return scan, nil
}

func (s *localFolderScan) nextPath(ctx context.Context) (string, error) {
	if s.failure != nil {
		return "", s.failure
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name, err, ok := s.next()
	if ok {
		s.failure = err
		return name, err
	}
	// The prune runner treats EOF as permission to delete everything outside the
	// retain set. Recheck the live mount immediately before handing it that EOF.
	if err := s.checkMount(s.root); err != nil {
		s.failure = err
		return "", err
	}
	return "", io.EOF
}

func (s *localFolderScan) sourceID(name string) string {
	return LocalFolderSource + ":" + s.alias + ":" + name
}

func (s *localFolderScan) Close() error {
	s.stop()
	return s.root.Close()
}

type localFolderSync struct {
	*localFolderScan
}

// OpenSync enumerates source content irrespective of mtime. Copied files can
// legitimately preserve a timestamp older than the last successful poll.
func (c *LocalFolderConnector) OpenSync(ctx context.Context, request SyncRequest) (SyncSession, error) {
	scan, err := c.scan(ctx)
	if err != nil {
		return nil, err
	}
	if request.Resume != nil {
		for {
			name, err := scan.nextPath(ctx)
			if err != nil {
				scan.Close()
				if err == io.EOF {
					return nil, ErrSyncResumeInvalid
				}
				return nil, err
			}
			if scan.sourceID(name) == request.Resume.SourceID {
				break
			}
		}
	}
	return &localFolderSync{scan}, nil
}

func (s *localFolderSync) NextBatch(ctx context.Context) (SyncBatch, error) {
	var batch SyncBatch
	for len(batch.Documents) < localFolderBatchSize {
		name, err := s.nextPath(ctx)
		if err == io.EOF && len(batch.Documents) > 0 {
			return batch, nil
		}
		if err != nil {
			return SyncBatch{}, err
		}
		digest := xxh3.New128()
		info, err := s.readInto(ctx, name, digest)
		if errors.Is(err, errLocalFolderTooLarge) {
			continue
		}
		if err != nil {
			return SyncBatch{}, err
		}
		fingerprint := hex.EncodeToString(digest.Sum(nil))
		id := s.sourceID(name)
		batch.Documents = append(batch.Documents, SourceDocument{
			SourceID:           id,
			SemanticIdentifier: name,
			Extension:          path.Ext(name),
			UpdatedAt:          info.ModTime().UTC(),
			SizeBytes:          info.Size(),
			Fingerprint:        fingerprint,
			FetchRef:           &FetchReference{Key: fingerprint + ":" + name, SizeHint: info.Size()},
		})
		batch.Checkpoint = &SyncCheckpoint{SourceID: id}
	}
	// A full batch does not reach nextPath's EOF check. Don't advance the
	// checkpoint if the export disappeared while we were hashing files.
	if err := s.checkMount(s.root); err != nil {
		s.failure = err
		return SyncBatch{}, err
	}
	return batch, nil
}

// Fetch runs only if the syncer needs to write this revision. Check the bytes
// against the revision observed by NextBatch before returning them to the sink.
func (s *localFolderSync) Fetch(ctx context.Context, ref FetchReference) ([]byte, error) {
	fingerprint, name, ok := strings.Cut(ref.Key, ":")
	if !ok || len(fingerprint) != 32 || !fs.ValidPath(name) {
		return nil, errors.New("invalid local folder fetch reference")
	}
	var buf bytes.Buffer
	if _, err := s.readInto(ctx, name, &buf); err != nil {
		return nil, err
	}
	if contentFingerprint(buf.Bytes()) != fingerprint {
		return nil, fmt.Errorf("local folder file %q changed after listing", name)
	}
	// An open root can still serve the listed bytes after its replacement.
	if err := s.checkMount(s.root); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Hashing and fetching use the same bounded file read. Comparing both the open
// descriptor and the path catches a publisher replacing a document mid-read.
func (s *localFolderScan) readInto(ctx context.Context, name string, dst io.Writer) (fs.FileInfo, error) {
	info, err := s.root.Lstat(name)
	if err != nil {
		return nil, localFolderReadError(name, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("local folder file %q is no longer a regular file", name)
	}
	if info.Size() > s.limit {
		return nil, errLocalFolderTooLarge
	}
	// A regular entry may become a pipe between Lstat and OpenFile.
	f, err := s.root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, localFolderReadError(name, err)
	}
	defer f.Close()
	start, err := f.Stat()
	if err != nil {
		return nil, localFolderReadError(name, err)
	}
	if !os.SameFile(info, start) {
		return nil, fmt.Errorf("local folder file %q changed before reading", name)
	}
	if start.Size() > s.limit {
		return nil, errLocalFolderTooLarge
	}
	reader := localFolderReader{ctx: ctx, reader: f}
	n, err := io.Copy(dst, io.LimitReader(reader, start.Size()))
	if err != nil {
		return nil, localFolderReadError(name, err)
	}
	finish, err := s.root.Lstat(name)
	if err != nil {
		return nil, localFolderReadError(name, err)
	}
	if !os.SameFile(start, finish) || n != start.Size() || finish.Size() != n || !start.ModTime().Equal(finish.ModTime()) {
		return nil, fmt.Errorf("local folder file %q changed while reading", name)
	}
	return finish, ctx.Err()
}

type localFolderReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r localFolderReader) Read(buf []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(buf)
}

type localFolderPrune struct {
	*localFolderScan
}

func (c *LocalFolderConnector) OpenPrune(ctx context.Context, _ PruneRequest) (PruneSession, error) {
	// A prune job can outlive the configuration that scheduled it.
	if !c.syncDeletedFiles {
		return nil, ErrPruneUnsupported
	}
	scan, err := c.scan(ctx)
	if err != nil {
		return nil, err
	}
	return &localFolderPrune{scan}, nil
}

func (s *localFolderPrune) NextBatch(ctx context.Context) (PruneBatch, error) {
	var batch PruneBatch
	for len(batch.Documents) < localFolderBatchSize {
		name, err := s.nextPath(ctx)
		if err == io.EOF && len(batch.Documents) > 0 {
			break
		}
		if err != nil {
			return PruneBatch{}, err
		}
		// The file still exists even when it currently exceeds the ingestion limit.
		batch.Documents = append(batch.Documents, SlimDocument{SourceID: s.sourceID(name)})
	}
	return batch, nil
}
