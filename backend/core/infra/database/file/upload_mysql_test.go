package infrafile_test

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	df "IM_backend/core/domain/file"
	dbfile "IM_backend/core/infra/database/file"
	dbmessage "IM_backend/core/infra/database/message"
	driver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 只对新建的独立测试库执行迁移及删除，禁止写入业务库。
func TestUploadMySQL(t *testing.T) {
	dsn := os.Getenv("LINKCHAT_UPLOAD_TEST_DSN")
	if dsn == "" {
		t.Skip("requires MySQL 8 with CREATE DATABASE")
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	open := func() *gorm.DB {
		db, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
		if err != nil {
			t.Fatal(err)
		}
		pool, err := db.DB()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { pool.Close() })
		return db
	}
	admin := open()
	name := fmt.Sprintf("linkchat_upload_test_%d", time.Now().UnixNano())
	if err := admin.Exec("CREATE DATABASE " + name).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := admin.Exec("DROP DATABASE " + name).Error; err != nil {
			t.Error(err)
		}
	})
	cfg.DBName = name
	db := open()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	exec := func(q string) { t.Helper(); must(db.Exec(q).Error) }
	must(db.AutoMigrate(&dbfile.FileModel{}, &dbfile.FileUploadModel{}))
	exec("ALTER TABLE file_uploads DROP INDEX uk_file_upload_hash_uploader,DROP INDEX idx_file_upload_file, ADD INDEX idx_file_upload_hash_status_created (uploader_id,file_hash,status,created_at)")
	exec("CREATE TABLE message_attachments (file_id BIGINT,expire_at BIGINT)")
	ctx := t.Context()
	files := dbfile.NewFileRepository(db)
	uploads := dbfile.NewFileUploadRepository(db)
	attachments := dbmessage.NewMessageAttachmentRepository(db)
	f := df.NewFile("11", "7", "bucket", "a", "a.txt", "text/plain", 5)
	f.FileHash = "hash"
	must(files.CreateFile(ctx, f))
	old := df.Upload{UploadID: "1", FileID: "11", UploaderID: "8", FileHash: "hash", ObjectKey: "instant/1", UploadMode: "instant", Status: "completed", UpdatedAt: 1}
	must(uploads.CreateFileUpload(ctx, old))
	dupe := old
	dupe.UploadID = "2"
	dupe.ObjectKey = "b"
	dupe.Status = "canceled"
	dupe.UpdatedAt = 2
	must(uploads.CreateFileUpload(ctx, dupe))
	script, err := os.ReadFile("../migration/20261217_file_uploads.sql")
	must(err)
	for _, stmt := range strings.Split(string(script), ";") {
		if strings.TrimSpace(stmt) != "" {
			exec(stmt)
		}
	}
	got, err := uploads.FindFileUploadByUploaderAndHash(ctx, "8", "hash")
	must(err)
	if got == nil || got.UploadID != "1" || !db.Migrator().HasIndex(&dbfile.FileUploadModel{}, "uk_file_upload_hash_uploader") {
		t.Fatal("dedup", got)
	}
	check := func(user string, want bool) {
		t.Helper()
		ok, err := attachments.CanReference(ctx, user, "11")
		must(err)
		if ok != want {
			t.Fatal("reference", user, ok)
		}
	}
	must(db.Transaction(func(tx *gorm.DB) error {
		ok, err := files.WithTx(tx).LockUploaded(ctx, "11")
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("uploaded file rejected")
		}
		// 独立连接无法在附件事务提交前拿到清理需要的排他锁。
		var mysqlErr *driver.MySQLError
		err = db.Raw("SELECT file_id FROM files WHERE file_id=11 FOR UPDATE NOWAIT").Scan(&[]int64{}).Error
		if !errors.As(err, &mysqlErr) || mysqlErr.Number != 3572 {
			return fmt.Errorf("expected lock conflict, got %v", err)
		}
		return nil
	}))
	// 原始上传者也必须持有该文件的 completed 记录。
	check("7", false)
	original := df.Upload{UploadID: "3", FileID: "11", UploaderID: "7", FileHash: "hash", ObjectKey: "a", UploadMode: "multipart", Status: "uploading"}
	must(uploads.CreateFileUpload(ctx, original))
	check("7", false)
	completed, err := uploads.MarkCompleted(ctx, "3", "11", 3)
	must(err)
	if !completed {
		t.Fatal("original upload not completed")
	}
	check("7", true)
	check("8", true)
	check("9", false)
	next := dupe
	next.Status = "uploading"
	next.FileID = "12"
	next.StorageUploadID = "storage"
	next.ExpiresAt = 99
	ok, err := uploads.ReplaceUpload(ctx, old, next)
	must(err)
	if !ok {
		t.Fatal("reset")
	}
	ok, err = uploads.ReplaceUpload(ctx, old, next)
	must(err)
	if ok {
		t.Fatal("stale CAS")
	}
	check("8", false)
	ok, err = uploads.MarkCompleted(ctx, "2", "11", 3)
	must(err)
	if !ok {
		t.Fatal("completion")
	}
	check("8", true)
	exec("INSERT INTO message_attachments VALUES (11,100)")
	before := f.CreatedAt + 1
	ok, err = files.MarkFileAsDeletingIfEligible(ctx, "11", before, 50)
	must(err)
	if ok {
		t.Fatal("active attachment deleted")
	}
	ok, err = files.MarkFileAsDeletingIfEligible(ctx, "11", before, 101)
	must(err)
	if !ok {
		t.Fatal("not marked")
	}
	check("7", false)
	check("8", false)
	ok, err = files.LockUploaded(ctx, "11")
	must(err)
	if ok {
		t.Fatal("deleting file accepted")
	}
	// 模拟清理持有记录失败，确认 files 删除也会回滚。
	exec("CREATE TRIGGER fail_cleanup BEFORE DELETE ON file_uploads FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback test'")
	if deleted, e := files.DeleteFileIfMarkedDeleting(ctx, "11"); deleted || e == nil {
		t.Fatal("expected failed cleanup")
	}
	remaining, err := files.FindFileByID(ctx, "11")
	must(err)
	if remaining == nil || remaining.Status != "deleting" {
		t.Fatal("cleanup did not roll back")
	}
	exec("DROP TRIGGER fail_cleanup")
	ok, err = files.DeleteFileIfMarkedDeleting(ctx, "11")
	must(err)
	if !ok {
		t.Fatal("not removed")
	}
	got, err = uploads.FindFileUploadByID(ctx, "2")
	must(err)
	if got != nil {
		t.Fatal("stale holder")
	}
}
