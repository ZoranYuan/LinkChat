package file

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"IM_backend/core/application/ports/objectstorage"
	df "IM_backend/core/domain/file"
	"gorm.io/gorm"
)

type testFiles struct {
	df.FileRepository
	existing *df.File
	conflict bool
}

func (f *testFiles) WithTx(any) df.FileRepository { return f }
func (f *testFiles) FindFileByHash(_ context.Context, hash string) (*df.File, error) {
	if f.existing != nil && f.existing.FileHash == hash && f.existing.Status == df.FileStatusUploaded {
		return f.existing, nil
	}
	return nil, nil
}
func (f *testFiles) FindFileByID(context.Context, string) (*df.File, error) { return f.existing, nil }
func (f *testFiles) LockUploaded(_ context.Context, ids ...string) (bool, error) {
	return f.existing != nil && f.existing.Status == "uploaded" && f.existing.FileID == ids[0], nil
}
func (f *testFiles) CreateFile(context.Context, *df.File) error {
	if f.conflict {
		return ErrFileHashConflict
	}
	return nil
}

type testUploads struct {
	df.FileUploadRepository
	row, winner *df.Upload
	replaced    bool
}

func (u *testUploads) WithTx(any) df.FileUploadRepository { return u }
func (u *testUploads) FindFileUploadByID(_ context.Context, id string) (*df.Upload, error) {
	if u.row != nil && u.row.UploadID == id {
		return u.row, nil
	}
	return nil, nil
}
func (u *testUploads) FindFileUploadByUploaderAndHash(_ context.Context, user, hash string) (*df.Upload, error) {
	if u.row != nil && u.row.UploaderID == user && u.row.FileHash == hash {
		return u.row, nil
	}
	return nil, nil
}
func (u *testUploads) CreateFileUpload(_ context.Context, row df.Upload) error {
	if u.winner != nil {
		u.row = u.winner
		return gorm.ErrDuplicatedKey
	}
	u.row = &row
	return nil
}
func (u *testUploads) ReplaceUpload(_ context.Context, old, next df.Upload) (bool, error) {
	if *u.row != old {
		return false, nil
	}
	u.row = &next
	u.replaced = true
	return true, nil
}
func (u *testUploads) MarkCompleted(_ context.Context, id, file string, _ int64) (bool, error) {
	if id != u.row.UploadID {
		return false, nil
	}
	u.row.Status = "completed"
	u.row.FileID = file
	return true, nil
}
func (u *testUploads) CancelUpload(_ context.Context, id, user string, _ int64) (bool, error) {
	if id != u.row.UploadID || user != u.row.UploaderID {
		return false, nil
	}
	u.row.Status = "canceled"
	return true, nil
}

type testStorage struct {
	objectstorage.ObjectStorage
	aborted      []string
	created, seq int
}

func (s *testStorage) Generate() (string, error)                                     { s.seq++; return strconv.Itoa(s.seq), nil }
func (s *testStorage) WithinTransaction(_ context.Context, fn func(any) error) error { return fn(nil) }
func (s *testStorage) CreateMultipartUpload(context.Context, string, string) (string, error) {
	s.created++
	return "new", nil
}
func (s *testStorage) AbortMultipartUpload(_ context.Context, _, id string) error {
	s.aborted = append(s.aborted, id)
	return nil
}
func (s *testStorage) ListMultipartParts(context.Context, string, string) ([]objectstorage.MultipartPart, error) {
	return []objectstorage.MultipartPart{{PartNumber: 1, ETag: "etag", Size: 5}}, nil
}
func (s *testStorage) PresignMultipartPart(context.Context, string, string, int, time.Duration) (string, error) {
	return "signed", nil
}

func uploadFixture() (*FileApplication, *testFiles, *testUploads, *testStorage, InitiateMultipartUploadReqDTO) {
	f, u, s := &testFiles{}, &testUploads{}, &testStorage{}
	a := &FileApplication{fileRepository: f, fileUploadRepository: u, storage: s, idGenerator: s, txManager: s}
	cfg := &a.config.Storage.MinIO
	cfg.MaxFileSizeBytes = 1024
	cfg.MultipartTTL = 3600
	cfg.AllowedContentTypes = []string{"text/plain", uploadTypes[".docx"], uploadTypes[".pptx"], uploadTypes[".xlsx"]}
	return a, f, u, s, InitiateMultipartUploadReqDTO{UploaderID: "8", Name: "8/a.txt", FileHash: "abc", Size: 5, ContentType: "text/plain"}
}
func activeUpload() *df.Upload {
	return &df.Upload{UploadID: "10", UploaderID: "8", FileHash: "abc", FileID: "9", ExpectedSize: 5, Status: "uploading", UploadMode: "multipart", StorageUploadID: "old", ObjectKey: "oldKey", ExpiresAt: time.Now().Add(time.Hour).UnixMilli(), ChunkSize: defaultPartSize, TotalChunks: 1}
}

func TestResumeAndConcurrentInsert(t *testing.T) {
	for _, race := range []bool{false, true} {
		a, _, u, s, dto := uploadFixture()
		if race {
			u.winner = activeUpload()
		} else {
			u.row = activeUpload()
		}
		res, err := a.InitiateMultipartUpload(t.Context(), dto)
		if err != nil || res.UploadID != "10" || len(res.UploadedParts) != 1 || res.UploadedParts[0] != 1 {
			t.Fatalf("resume %+v %v", res, err)
		}
		if race && (s.created != 1 || len(s.aborted) != 1 || s.aborted[0] != "new") {
			t.Fatal("losing multipart leaked")
		}
		if !race && (s.created != 0 || len(s.aborted) != 0) {
			t.Fatal("active task replaced")
		}
	}
}
func TestResetUpload(t *testing.T) {
	for _, state := range []string{"expired", "canceled", "missing", "deleting"} {
		t.Run(state, func(t *testing.T) {
			a, f, u, s, dto := uploadFixture()
			old := activeUpload()
			u.row = old
			switch state {
			case "expired":
				old.ExpiresAt = time.Now().UnixMilli()
			case "canceled":
				old.Status = "canceled"
			default:
				old.Status = "completed"
				if state == "deleting" {
					f.existing = &df.File{FileID: "9", FileHash: "abc", Status: "deleting"}
				}
			}
			_, err := a.InitiateMultipartUpload(t.Context(), dto)
			if err != nil || !u.replaced || u.row.UploadID == old.UploadID || u.row.FileID == old.FileID || u.row.ObjectKey == old.ObjectKey || u.row.StorageUploadID != "new" || u.row.Status != "uploading" || u.row.ExpiresAt <= time.Now().UnixMilli() {
				t.Fatalf("reset %+v %v", u.row, err)
			}
			if state == "expired" && (len(s.aborted) != 1 || s.aborted[0] != "old") {
				t.Fatal("expired task leaked")
			}
		})
	}
}
func TestInstantAndHashConflict(t *testing.T) {
	a, f, u, s, dto := uploadFixture()
	f.existing = &df.File{FileID: "88", FileHash: "abc", UploaderID: "7", Status: "uploaded", Size: 5}
	res, err := a.InitiateMultipartUpload(t.Context(), dto)
	if err != nil || res.FileID != "88" || s.created != 0 || u.row.UploaderID != "8" || u.row.Status != "completed" || u.row.UploadMode != "instant" {
		t.Fatalf("instant %+v %v", u.row, err)
	}
	f.conflict = true
	u.row = activeUpload()
	got, err := a.persistCompletedFile(t.Context(), "10", &df.File{FileID: "9", FileHash: "abc"})
	if err != nil || got != f.existing || u.row.FileID != "88" || u.row.Status != "completed" {
		t.Fatalf("conflict %+v %v", u.row, err)
	}
}
func TestForceSignAndAbort(t *testing.T) {
	a, _, u, s, _ := uploadFixture()
	u.row = activeUpload()
	for _, force := range []bool{false, true} {
		parts, err := a.AuthSign(t.Context(), "10", "8", []int{1, 1}, force)
		if err != nil || len(parts) > 1 || (len(parts) == 1) != force {
			t.Fatalf("force=%v %+v %v", force, parts, err)
		}
	}
	if err := a.AbortMultipartUpload(t.Context(), "10", "7"); !errors.Is(err, ErrUploadUnauthorized) || len(s.aborted) != 0 {
		t.Fatal("unauthorized abort")
	}
	if err := a.AbortMultipartUpload(t.Context(), "10", "8"); err != nil || u.row.Status != "canceled" || len(s.aborted) != 1 {
		t.Fatal(err)
	}
}
func TestUploadMIME(t *testing.T) {
	a, _, _, _, _ := uploadFixture()
	for _, ext := range []string{".docx", ".pptx", ".xlsx"} {
		if got, err := a.uploadMIME("a"+ext, "application/zip"); err != nil || got != uploadTypes[ext] {
			t.Fatal(ext, got, err)
		}
	}
	if _, err := a.uploadMIME("a.txt", "application/octet-stream"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.uploadMIME("a.exe", "application/octet-stream"); err == nil {
		t.Fatal("unsupported extension")
	}
}
