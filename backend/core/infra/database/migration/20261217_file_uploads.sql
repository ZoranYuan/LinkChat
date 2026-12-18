-- MySQL 8，升级旧表时暂停上传写入。优先保留有效持有记录，其次为可续传任务。
DELETE u FROM file_uploads u JOIN (
 SELECT a.upload_id, ROW_NUMBER() OVER (
   PARTITION BY a.file_hash, a.uploader_id
   ORDER BY CASE
     WHEN a.status='completed' AND f.status='uploaded' AND f.file_hash=a.file_hash THEN 0
     WHEN a.status='uploading' AND a.expires_at>UNIX_TIMESTAMP(NOW(3))*1000 THEN 1
     ELSE 2 END, a.updated_at DESC, a.upload_id DESC
 ) AS rn
 FROM file_uploads a LEFT JOIN files f ON f.file_id=a.file_id
 WHERE a.file_hash IS NOT NULL
) ranked ON ranked.upload_id=u.upload_id WHERE ranked.rn>1;

ALTER TABLE file_uploads
 ADD UNIQUE KEY uk_file_upload_hash_uploader (file_hash,uploader_id),
 ADD KEY idx_file_upload_file (file_id),
 DROP INDEX idx_file_upload_hash_status_created;
