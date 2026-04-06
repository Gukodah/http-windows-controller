'use strict';

const fs = require('fs/promises');
const path = require('path');

const { open } = require('sqlite');
const sqlite3 = require('sqlite3');

const { JOB_DB_PATH } = require('./config');

let dbPromise;
let writeQueue = Promise.resolve();

async function initializeDatabase() {
  return getDb();
}

async function getDb() {
  if (!dbPromise) {
    dbPromise = openDatabase();
  }

  return dbPromise;
}

async function openDatabase() {
  await fs.mkdir(path.dirname(JOB_DB_PATH), { recursive: true });

  const db = await open({
    filename: JOB_DB_PATH,
    driver: sqlite3.Database
  });

  await db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA foreign_keys = ON;
    PRAGMA busy_timeout = 5000;

    CREATE TABLE IF NOT EXISTS jobs (
      job_id TEXT PRIMARY KEY,
      owner_id TEXT NOT NULL,
      status TEXT NOT NULL,
      script TEXT NOT NULL,
      cwd TEXT,
      env_json TEXT NOT NULL,
      timeout_ms INTEGER NOT NULL,
      created_at TEXT NOT NULL,
      started_at TEXT,
      finished_at TEXT,
      exit_code INTEGER,
      timed_out INTEGER NOT NULL DEFAULT 0,
      cancel_requested INTEGER NOT NULL DEFAULT 0,
      worker_id TEXT,
      error_message TEXT,
      stdout_line_count INTEGER NOT NULL DEFAULT 0,
      stderr_line_count INTEGER NOT NULL DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS job_files (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      job_id TEXT NOT NULL,
      field_name TEXT NOT NULL,
      original_name TEXT NOT NULL,
      temp_path TEXT NOT NULL,
      mime_type TEXT,
      size INTEGER NOT NULL,
      FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS job_logs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      job_id TEXT NOT NULL,
      stream TEXT NOT NULL,
      line_index INTEGER NOT NULL,
      line TEXT NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE,
      UNIQUE(job_id, stream, line_index)
    );

    CREATE TABLE IF NOT EXISTS job_idempotency_keys (
      owner_id TEXT NOT NULL,
      idempotency_key TEXT NOT NULL,
      request_hash TEXT NOT NULL,
      job_id TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (owner_id, idempotency_key),
      FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS worker_heartbeats (
      worker_id TEXT PRIMARY KEY,
      pid INTEGER NOT NULL,
      hostname TEXT NOT NULL,
      status TEXT NOT NULL,
      started_at TEXT NOT NULL,
      last_seen_at TEXT NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_jobs_status_created_at ON jobs(status, created_at);
    CREATE INDEX IF NOT EXISTS idx_job_files_job_id ON job_files(job_id);
    CREATE INDEX IF NOT EXISTS idx_job_logs_lookup ON job_logs(job_id, stream, line_index);
    CREATE INDEX IF NOT EXISTS idx_job_idempotency_job_id ON job_idempotency_keys(job_id);
    CREATE INDEX IF NOT EXISTS idx_worker_heartbeats_last_seen_at ON worker_heartbeats(last_seen_at);
  `);

  return db;
}

async function createJob({
  jobId,
  ownerId,
  script,
  timeoutMs,
  cwd,
  env,
  uploadedFiles,
  idempotencyKey,
  requestHash
}) {
  const createdAt = nowIso();

  const transactionResult = await withImmediateTransaction(async (db) => {
    if (idempotencyKey) {
      const existingKey = await db.get(
        `
          SELECT job_id, request_hash
          FROM job_idempotency_keys
          WHERE owner_id = ? AND idempotency_key = ?
        `,
        ownerId,
        idempotencyKey
      );

      if (existingKey) {
        if (existingKey.request_hash !== requestHash) {
          throw createError(
            409,
            'IDEMPOTENCY_KEY_CONFLICT',
            'Idempotency-Key ja foi usado com outro payload.',
            {
              idempotencyKey
            }
          );
        }

        return {
          job: await getJobDetails(existingKey.job_id),
          reused: true
        };
      }
    }

    await db.run(
      `
        INSERT INTO jobs (
          job_id,
          owner_id,
          status,
          script,
          cwd,
          env_json,
          timeout_ms,
          created_at
        ) VALUES (?, ?, 'queued', ?, ?, ?, ?, ?)
      `,
      jobId,
      ownerId,
      script,
      cwd || null,
      JSON.stringify(env || {}),
      timeoutMs,
      createdAt
    );

    for (const file of uploadedFiles) {
      await db.run(
        `
          INSERT INTO job_files (
            job_id,
            field_name,
            original_name,
            temp_path,
            mime_type,
            size
          ) VALUES (?, ?, ?, ?, ?, ?)
        `,
        jobId,
        file.fieldName,
        file.originalName,
        file.tempPath,
        file.mimeType || null,
        file.size
      );
    }

    if (idempotencyKey) {
      await db.run(
        `
          INSERT INTO job_idempotency_keys (
            owner_id,
            idempotency_key,
            request_hash,
            job_id,
            created_at
          ) VALUES (?, ?, ?, ?, ?)
        `,
        ownerId,
        idempotencyKey,
        requestHash,
        jobId,
        createdAt
      );
    }
  });

  if (transactionResult) {
    return transactionResult;
  }

  return {
    job: await getJobDetails(jobId),
    reused: false
  };
}

async function getJobDetails(jobId) {
  const job = await getJobById(jobId);

  if (!job) {
    return null;
  }

  return {
    ...job,
    uploadedFiles: summarizeFiles(await listJobFiles(jobId))
  };
}

async function getJobById(jobId) {
  const db = await getDb();
  const row = await db.get('SELECT * FROM jobs WHERE job_id = ?', jobId);
  return mapJobRow(row);
}

async function listJobFiles(jobId) {
  const db = await getDb();
  const rows = await db.all(
    `
      SELECT
        field_name,
        original_name,
        temp_path,
        mime_type,
        size
      FROM job_files
      WHERE job_id = ?
      ORDER BY id ASC
    `,
    jobId
  );

  return rows.map((row) => ({
    fieldName: row.field_name,
    originalName: row.original_name,
    tempPath: row.temp_path,
    mimeType: row.mime_type,
    size: row.size
  }));
}

async function claimNextQueuedJob(workerId) {
  for (let attempt = 0; attempt < 5; attempt += 1) {
    const queuedJobId = await withImmediateTransaction(async (db) => {
      const queuedJob = await db.get(
        `
          SELECT job_id
          FROM jobs
          WHERE status = 'queued'
          ORDER BY created_at ASC
          LIMIT 1
        `
      );

      if (!queuedJob) {
        return null;
      }

      const startedAt = nowIso();
      const updateResult = await db.run(
        `
          UPDATE jobs
          SET
            status = 'running',
            started_at = ?,
            worker_id = ?
          WHERE job_id = ? AND status = 'queued'
        `,
        startedAt,
        workerId,
        queuedJob.job_id
      );

      if (!updateResult.changes) {
        return undefined;
      }

      return queuedJob.job_id;
    });

    if (queuedJobId === null) {
      return null;
    }

    if (queuedJobId) {
      return getJobExecutionDetails(queuedJobId);
    }
  }

  return null;
}

async function getJobExecutionDetails(jobId) {
  const job = await getJobById(jobId);

  if (!job) {
    return null;
  }

  return {
    ...job,
    uploadedFiles: await listJobFiles(jobId)
  };
}

async function appendJobLogLines(jobId, stream, lines) {
  if (!lines.length) {
    return;
  }

  const counterColumn = stream === 'stdout' ? 'stdout_line_count' : 'stderr_line_count';

  await withImmediateTransaction(async (db) => {
    const job = await db.get(
      `
        SELECT stdout_line_count, stderr_line_count
        FROM jobs
        WHERE job_id = ?
      `,
      jobId
    );

    if (!job) {
      return;
    }

    const startingOffset = job[counterColumn];
    const createdAt = nowIso();
    const statement = await db.prepare(
      `
        INSERT INTO job_logs (job_id, stream, line_index, line, created_at)
        VALUES (?, ?, ?, ?, ?)
      `
    );

    try {
      for (let index = 0; index < lines.length; index += 1) {
        await statement.run(jobId, stream, startingOffset + index, lines[index], createdAt);
      }
    } finally {
      await statement.finalize();
    }

    await db.run(
      `UPDATE jobs SET ${counterColumn} = ? WHERE job_id = ?`,
      startingOffset + lines.length,
      jobId
    );
  });
}

async function getJobLogsPage(jobId, stream, offset, limit) {
  const db = await getDb();
  const job = await getJobById(jobId);

  if (!job) {
    return null;
  }

  const total = stream === 'stdout' ? job.stdoutLineCount : job.stderrLineCount;
  const rows = await db.all(
    `
      SELECT line
      FROM job_logs
      WHERE job_id = ? AND stream = ? AND line_index >= ?
      ORDER BY line_index ASC
      LIMIT ?
    `,
    jobId,
    stream,
    offset,
    limit
  );

  const lines = rows.map((row) => row.line);
  const nextOffset = Math.min(offset + lines.length, total);

  return {
    hasMore: nextOffset < total,
    limit,
    lines,
    nextOffset,
    offset,
    stream
  };
}

async function cancelJob(jobId) {
  const current = await getJobById(jobId);

  if (!current) {
    return null;
  }

  if (isTerminalStatus(current.status)) {
    return current;
  }

  await withWriteLock(async (db) => {
    if (current.status === 'queued') {
      await db.run(
        `
          UPDATE jobs
          SET
            status = 'canceled',
            cancel_requested = 1,
            finished_at = ?
          WHERE job_id = ?
        `,
        nowIso(),
        jobId
      );
    } else {
      await db.run(
        `
          UPDATE jobs
          SET
            status = 'canceled',
            cancel_requested = 1
          WHERE job_id = ?
        `,
        jobId
      );
    }
  });

  return getJobById(jobId);
}

async function isJobCancellationRequested(jobId) {
  const db = await getDb();
  const row = await db.get(
    `
      SELECT cancel_requested, status
      FROM jobs
      WHERE job_id = ?
    `,
    jobId
  );

  if (!row) {
    return false;
  }

  return Boolean(row.cancel_requested) || row.status === 'canceled';
}

async function finishJob(jobId, result) {
  await withWriteLock(async (db) => {
    await db.run(
      `
        UPDATE jobs
        SET
          status = ?,
          exit_code = ?,
          timed_out = ?,
          finished_at = ?,
          error_message = COALESCE(?, error_message),
          cancel_requested = CASE WHEN ? = 'canceled' THEN 1 ELSE cancel_requested END
        WHERE job_id = ?
      `,
      result.status,
      result.exitCode,
      result.timedOut ? 1 : 0,
      nowIso(),
      result.errorMessage || null,
      result.status,
      jobId
    );
  });

  return getJobById(jobId);
}

async function upsertWorkerHeartbeat({
  workerId,
  pid,
  hostname,
  status,
  startedAt,
  lastSeenAt
}) {
  await withWriteLock(async (db) => {
    await db.run(
      `
        INSERT INTO worker_heartbeats (
          worker_id,
          pid,
          hostname,
          status,
          started_at,
          last_seen_at
        ) VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(worker_id) DO UPDATE SET
          pid = excluded.pid,
          hostname = excluded.hostname,
          status = excluded.status,
          started_at = excluded.started_at,
          last_seen_at = excluded.last_seen_at
      `,
      workerId,
      pid,
      hostname,
      status,
      startedAt,
      lastSeenAt
    );
  });
}

async function markWorkerStopped(workerId) {
  await withWriteLock(async (db) => {
    await db.run(
      `
        UPDATE worker_heartbeats
        SET
          status = 'stopped',
          last_seen_at = ?
        WHERE worker_id = ?
      `,
      nowIso(),
      workerId
    );
  });
}

async function markInFlightJobsAfterWorkerRestart() {
  const finishedAt = nowIso();

  await withWriteLock(async (db) => {
    await db.run(
      `
        UPDATE jobs
        SET
          status = CASE
            WHEN cancel_requested = 1 OR status = 'canceled' THEN 'canceled'
            ELSE 'failed'
          END,
          finished_at = ?,
          error_message = CASE
            WHEN cancel_requested = 1 OR status = 'canceled' THEN error_message
            ELSE COALESCE(error_message, 'Worker reiniciado durante a execucao.')
          END
        WHERE finished_at IS NULL AND started_at IS NOT NULL AND status IN ('running', 'canceled')
      `,
      finishedAt
    );
  });
}

async function getJobStatusCounts() {
  const db = await getDb();
  const rows = await db.all(
    `
      SELECT status, COUNT(*) AS total
      FROM jobs
      GROUP BY status
    `
  );

  return rows.reduce(
    (counts, row) => ({
      ...counts,
      [row.status]: row.total
    }),
    {
      queued: 0,
      running: 0,
      succeeded: 0,
      failed: 0,
      timed_out: 0,
      canceled: 0
    }
  );
}

async function getOldestQueuedJobCreatedAt() {
  const db = await getDb();
  const row = await db.get(
    `
      SELECT created_at
      FROM jobs
      WHERE status = 'queued'
      ORDER BY created_at ASC
      LIMIT 1
    `
  );

  return row ? row.created_at : null;
}

async function listWorkerHeartbeats() {
  const db = await getDb();
  const rows = await db.all(
    `
      SELECT
        wh.worker_id,
        wh.pid,
        wh.hostname,
        wh.status,
        wh.started_at,
        wh.last_seen_at,
        COALESCE(r.running_job_count, 0) AS running_job_count
      FROM worker_heartbeats wh
      LEFT JOIN (
        SELECT worker_id, COUNT(*) AS running_job_count
        FROM jobs
        WHERE status = 'running' AND worker_id IS NOT NULL
        GROUP BY worker_id
      ) r
        ON r.worker_id = wh.worker_id
      ORDER BY wh.last_seen_at DESC
    `
  );

  return rows.map((row) => ({
    workerId: row.worker_id,
    pid: row.pid,
    hostname: row.hostname,
    status: row.status,
    startedAt: row.started_at,
    lastSeenAt: row.last_seen_at,
    runningJobCount: row.running_job_count
  }));
}

function isTerminalStatus(status) {
  return ['succeeded', 'failed', 'timed_out', 'canceled'].includes(status);
}

function summarizeFiles(files) {
  return files.map(({ fieldName, originalName, mimeType, size }) => ({
    fieldName,
    originalName,
    mimeType,
    size
  }));
}

function mapJobRow(row) {
  if (!row) {
    return null;
  }

  return {
    jobId: row.job_id,
    ownerId: row.owner_id,
    status: row.status,
    script: row.script,
    cwd: row.cwd,
    env: safeParseJson(row.env_json, {}),
    timeoutMs: row.timeout_ms,
    createdAt: row.created_at,
    startedAt: row.started_at,
    finishedAt: row.finished_at,
    exitCode: row.exit_code,
    timedOut: Boolean(row.timed_out),
    cancelRequested: Boolean(row.cancel_requested),
    workerId: row.worker_id,
    errorMessage: row.error_message,
    stdoutLineCount: row.stdout_line_count,
    stderrLineCount: row.stderr_line_count
  };
}

function safeParseJson(input, fallback) {
  try {
    return JSON.parse(input);
  } catch {
    return fallback;
  }
}

async function rollback(db) {
  try {
    await db.exec('ROLLBACK');
  } catch {
    // Ignore rollback failures after aborted transactions.
  }
}

function withWriteLock(callback) {
  const operation = writeQueue.then(async () => {
    const db = await getDb();
    return callback(db);
  });

  writeQueue = operation.catch(() => {});
  return operation;
}

function withImmediateTransaction(callback) {
  return withWriteLock(async (db) => {
    await db.exec('BEGIN IMMEDIATE TRANSACTION');

    try {
      const result = await callback(db);
      await db.exec('COMMIT');
      return result;
    } catch (error) {
      await rollback(db);
      throw error;
    }
  });
}

function nowIso() {
  return new Date().toISOString();
}

function createError(statusCode, errorCode, message, details) {
  const error = new Error(message);
  error.statusCode = statusCode;
  error.errorCode = errorCode;
  error.details = details || {};
  return error;
}

module.exports = {
  appendJobLogLines,
  cancelJob,
  claimNextQueuedJob,
  createJob,
  finishJob,
  getJobStatusCounts,
  getJobById,
  getJobDetails,
  getJobExecutionDetails,
  getJobLogsPage,
  getOldestQueuedJobCreatedAt,
  initializeDatabase,
  isJobCancellationRequested,
  isTerminalStatus,
  listJobFiles,
  listWorkerHeartbeats,
  markWorkerStopped,
  markInFlightJobsAfterWorkerRestart,
  upsertWorkerHeartbeat
};
