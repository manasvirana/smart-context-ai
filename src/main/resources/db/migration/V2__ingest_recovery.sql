ALTER TABLE documents ADD COLUMN attempt INTEGER NOT NULL DEFAULT 0;
ALTER TABLE documents ADD COLUMN recovery_requested_at TIMESTAMPTZ;

ALTER TABLE chunks ADD CONSTRAINT chunks_document_position_key UNIQUE (document_id, chunk_index);

CREATE INDEX documents_in_progress_idx ON documents (updated_at) WHERE status IN ('CHUNKING', 'EMBEDDING');
