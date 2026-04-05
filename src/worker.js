'use strict';

const { randomUUID } = require('crypto');
const os = require('os');

const {
  WORKER_CANCEL_POLL_INTERVAL_MS,
  WORKER_CONCURRENCY,
  WORKER_POLL_INTERVAL_MS
} = require('./config');
const {
  appendJobLogLines,
  claimNextQueuedJob,
  finishJob,
  initializeDatabase,
  isJobCancellationRequested,
  markWorkerStopped,
  markInFlightJobsAfterWorkerRestart,
  upsertWorkerHeartbeat
} = require('./db');
const { runPowerShellJob } = require('./powershell');
const { cleanupUploadedFiles } = require('./uploads');

const workerId = `worker-${randomUUID()}`;
const workerStartedAt = new Date().toISOString();
const activeChildren = new Map();
let shuttingDown = false;
let pumpInFlight = false;
let heartbeatInFlight = false;

startWorker().catch((error) => {
  console.error('Falha ao iniciar o worker.', error);
  process.exit(1);
});

async function startWorker() {
  await initializeDatabase();
  await markInFlightJobsAfterWorkerRestart();
  await refreshHeartbeat('idle');

  console.log(
    `[${workerId}] iniciado pid=${process.pid} hostname=${os.hostname()} concorrencia=${WORKER_CONCURRENCY}`
  );

  const queueInterval = setInterval(() => {
    void pumpQueue();
  }, WORKER_POLL_INTERVAL_MS);

  const heartbeatInterval = setInterval(() => {
    void refreshHeartbeat(activeChildren.size ? 'busy' : 'idle');
  }, WORKER_POLL_INTERVAL_MS);

  registerShutdownHandlers(queueInterval, heartbeatInterval);
  await pumpQueue();
}

async function pumpQueue() {
  if (pumpInFlight || shuttingDown) {
    return;
  }

  pumpInFlight = true;

  try {
    while (activeChildren.size < WORKER_CONCURRENCY) {
      const job = await claimNextQueuedJob(workerId);

      if (!job) {
        break;
      }

      console.log(`[${workerId}] job reivindicado ${job.jobId}`);
      void executeJob(job);
    }
  } catch (error) {
    console.error('Falha ao consumir a fila.', error);
  } finally {
    pumpInFlight = false;
  }
}

async function executeJob(job) {
  activeChildren.set(job.jobId, null);
  const executionStartedAt = Date.now();
  console.log(
    `[${workerId}] iniciando job ${job.jobId} timeoutMs=${job.timeoutMs}${job.cwd ? ` cwd=${job.cwd}` : ''}`
  );
  void refreshHeartbeat('busy');

  try {
    const result = await runPowerShellJob({
      cwd: job.cwd || undefined,
      env: job.env || {},
      onSpawn(child) {
        activeChildren.set(job.jobId, child);
      },
      onStdoutLines(lines) {
        return appendJobLogLines(job.jobId, 'stdout', lines);
      },
      onStderrLines(lines) {
        return appendJobLogLines(job.jobId, 'stderr', lines);
      },
      script: job.script,
      shouldCancel() {
        return isJobCancellationRequested(job.jobId);
      },
      timeoutMs: job.timeoutMs,
      uploadedFiles: job.uploadedFiles,
      cancelPollIntervalMs: WORKER_CANCEL_POLL_INTERVAL_MS
    });

    await finishJob(job.jobId, result);
    console.log(
      `[${workerId}] job finalizado ${job.jobId} status=${result.status} exitCode=${formatExitCode(
        result.exitCode
      )} timedOut=${result.timedOut} durationMs=${Date.now() - executionStartedAt}`
    );
  } catch (error) {
    console.error(`[${workerId}] job falhou ${job.jobId}: ${error.message}`);
    await appendJobLogLines(job.jobId, 'stderr', [error.message]);
    await finishJob(job.jobId, {
      status: 'failed',
      exitCode: null,
      timedOut: false,
      errorMessage: error.message
    });
  } finally {
    await cleanupUploadedFiles(job.uploadedFiles);
    activeChildren.delete(job.jobId);
    void refreshHeartbeat(activeChildren.size ? 'busy' : 'idle');

    if (!shuttingDown) {
      void pumpQueue();
    }
  }
}

async function refreshHeartbeat(status) {
  if (heartbeatInFlight) {
    return;
  }

  heartbeatInFlight = true;

  try {
    await upsertWorkerHeartbeat({
      workerId,
      pid: process.pid,
      hostname: os.hostname(),
      status,
      startedAt: workerStartedAt,
      lastSeenAt: new Date().toISOString()
    });
  } catch (error) {
    console.error(`[${workerId}] falha ao atualizar heartbeat: ${error.message}`);
  } finally {
    heartbeatInFlight = false;
  }
}

function registerShutdownHandlers(queueInterval, heartbeatInterval) {
  const shutdown = async (signal) => {
    if (shuttingDown) {
      return;
    }

    shuttingDown = true;
    clearInterval(queueInterval);
    clearInterval(heartbeatInterval);
    console.log(`[${workerId}] recebido ${signal}. Encerrando worker...`);
    await refreshHeartbeat('stopping');

    for (const child of activeChildren.values()) {
      if (child && !child.killed) {
        child.kill();
      }
    }

    if (!activeChildren.size) {
      await markWorkerStopped(workerId);
      process.exit(0);
      return;
    }

    setTimeout(() => {
      void markWorkerStopped(workerId)
        .catch((error) => {
          console.error(`[${workerId}] falha ao marcar worker como parado: ${error.message}`);
        })
        .finally(() => {
          process.exit(0);
        });
    }, 1_000).unref();
  };

  process.on('SIGINT', () => {
    void shutdown('SIGINT');
  });

  process.on('SIGTERM', () => {
    void shutdown('SIGTERM');
  });
}

function formatExitCode(exitCode) {
  return exitCode === null || exitCode === undefined ? 'null' : String(exitCode);
}
