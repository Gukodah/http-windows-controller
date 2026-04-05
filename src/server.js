'use strict';

const crypto = require('crypto');

const express = require('express');
const { v7: uuidv7 } = require('uuid');

const {
  API_TOKEN,
  DEFAULT_LOG_LIMIT,
  HEALTH_ROUTE_PATH,
  HEALTH_WORKER_STALE_MS,
  HOST,
  JOBS_ROUTE_PATH,
  JSON_BODY_LIMIT,
  MAX_LOG_LIMIT,
  MAX_TIMEOUT_MS,
  PORT,
  PUBLIC_BASE_URL,
  ROUTE_PATH,
  SCREENSHOT_CAPTURE_ROUTE_PATH,
  SCREENSHOT_DIR,
  SCREENSHOT_FILES_ROUTE_PATH
} = require('./config');
const {
  cancelJob,
  createJob,
  getJobStatusCounts,
  getJobDetails,
  getJobLogsPage,
  getOldestQueuedJobCreatedAt,
  initializeDatabase,
  listWorkerHeartbeats
} = require('./db');
const { captureWindowsScreenshot } = require('./screenshot');

if (!Number.isInteger(PORT) || PORT < 1 || PORT > 65535) {
  console.error('PORT invalida. Use um numero entre 1 e 65535.');
  process.exit(1);
}

const app = express();
const serverStartedAt = Date.now();

app.disable('x-powered-by');
app.use(express.json({ limit: JSON_BODY_LIMIT, type: 'application/json' }));

app.get(HEALTH_ROUTE_PATH, authenticateRequest, async (request, response, next) => {
  try {
    const checkedAtMs = Date.now();
    const checkedAt = new Date(checkedAtMs).toISOString();
    const [jobStatusCounts, oldestQueuedJobCreatedAt, workers] = await Promise.all([
      getJobStatusCounts(),
      getOldestQueuedJobCreatedAt(),
      listWorkerHeartbeats()
    ]);
    const workersWithHealth = workers.map((worker) => mapWorkerHealth(worker, checkedAtMs));
    const activeWorkers = workersWithHealth.filter((worker) => !worker.isStale && worker.status !== 'stopped');
    const totalJobs =
      jobStatusCounts.queued +
      jobStatusCounts.running +
      jobStatusCounts.succeeded +
      jobStatusCounts.failed +
      jobStatusCounts.timed_out +
      jobStatusCounts.canceled;
    const queueBlocked = jobStatusCounts.queued > 0 && activeWorkers.length === 0;
    const runningWithoutWorker = jobStatusCounts.running > 0 && activeWorkers.length === 0;

    response.json({
      ok: true,
      status: queueBlocked || runningWithoutWorker ? 'degraded' : 'ok',
      checkedAt,
      api: {
        pid: process.pid,
        uptimeSeconds: Math.floor((Date.now() - serverStartedAt) / 1000),
        host: HOST,
        port: PORT
      },
      queue: {
        totalJobs,
        queued: jobStatusCounts.queued,
        running: jobStatusCounts.running,
        terminal:
          jobStatusCounts.succeeded +
          jobStatusCounts.failed +
          jobStatusCounts.timed_out +
          jobStatusCounts.canceled,
        oldestQueuedJobCreatedAt,
        oldestQueuedJobAgeMs: oldestQueuedJobCreatedAt
          ? Math.max(0, Date.now() - Date.parse(oldestQueuedJobCreatedAt))
          : null,
        byStatus: {
          queued: jobStatusCounts.queued,
          running: jobStatusCounts.running,
          succeeded: jobStatusCounts.succeeded,
          failed: jobStatusCounts.failed,
          timedOut: jobStatusCounts.timed_out,
          canceled: jobStatusCounts.canceled
        }
      },
      workers: {
        staleAfterMs: HEALTH_WORKER_STALE_MS,
        total: workersWithHealth.length,
        active: activeWorkers.length,
        items: workersWithHealth
      },
      diagnostics: {
        workerAvailable: activeWorkers.length > 0,
        queueBlocked,
        runningWithoutWorker,
        summary: buildHealthSummary({
          activeWorkerCount: activeWorkers.length,
          queuedJobCount: jobStatusCounts.queued,
          runningJobCount: jobStatusCounts.running
        })
      }
    });
  } catch (error) {
    next(error);
  }
});

app.post([JOBS_ROUTE_PATH, ROUTE_PATH], authenticateRequest, requireJsonRequest, async (request, response, next) => {
  try {
    const payload = request.body && typeof request.body === 'object' ? request.body : {};
    const script = normalizeScript(payload.script);

    if (!script) {
      sendError(response, 400, 'VALIDATION_ERROR', 'script deve ser uma string nao vazia.', {
        field: 'script'
      });
      return;
    }

    const timeoutMs = normalizeTimeoutMs(payload.timeoutMs);

    if (timeoutMs === MISSING_TIMEOUT) {
      sendError(response, 400, 'TIMEOUT_REQUIRED', 'timeoutMs e obrigatorio.', {
        field: 'timeoutMs'
      });
      return;
    }

    if (timeoutMs === INVALID_TIMEOUT) {
      sendError(response, 400, 'INVALID_TIMEOUT', `timeoutMs deve ser um inteiro entre 1 e ${MAX_TIMEOUT_MS}.`, {
        field: 'timeoutMs',
        maxTimeoutMs: MAX_TIMEOUT_MS
      });
      return;
    }

    const cwd = normalizeCwd(payload.cwd);

    if (cwd === INVALID_CWD) {
      sendError(response, 400, 'VALIDATION_ERROR', 'cwd deve ser uma string nao vazia quando informado.', {
        field: 'cwd'
      });
      return;
    }

    const env = normalizeEnv(payload.env);

    if (env === INVALID_ENV) {
      sendError(response, 400, 'VALIDATION_ERROR', 'env deve ser um objeto JSON simples com valores primitivos.', {
        field: 'env'
      });
      return;
    }

    const idempotencyKey = normalizeIdempotencyKey(request.get('idempotency-key'));

    if (idempotencyKey === INVALID_IDEMPOTENCY_KEY) {
      sendError(response, 400, 'INVALID_IDEMPOTENCY_KEY', 'Idempotency-Key deve ser uma string nao vazia.', {
        header: 'Idempotency-Key'
      });
      return;
    }

    const requestHash = idempotencyKey
      ? buildRequestHash({
          script,
          timeoutMs,
          cwd: cwd || null,
          env
        })
      : null;

    const creationResult = await createJob({
      jobId: uuidv7(),
      ownerId: request.ownerId,
      script,
      timeoutMs,
      cwd,
      env,
      uploadedFiles: [],
      idempotencyKey,
      requestHash
    });

    const job = creationResult.job;
    response.status(creationResult.reused ? 200 : 202).json({
      ok: true,
      jobId: job.jobId,
      status: job.status,
      createdAt: job.createdAt
    });
  } catch (error) {
    next(error);
  }
});

app.get(`${JOBS_ROUTE_PATH}/:jobId`, authenticateRequest, async (request, response, next) => {
  try {
    const job = await getAccessibleJob(request.params.jobId, request.ownerId);

    if (!job) {
      sendError(response, 404, 'JOB_NOT_FOUND', 'Job nao encontrado.', {
        jobId: request.params.jobId
      });
      return;
    }

    response.json({
      ok: true,
      jobId: job.jobId,
      status: job.status,
      exitCode: job.exitCode,
      timedOut: job.timedOut,
      createdAt: job.createdAt,
      startedAt: job.startedAt,
      finishedAt: job.finishedAt
    });
  } catch (error) {
    next(error);
  }
});

app.get(`${JOBS_ROUTE_PATH}/:jobId/logs`, authenticateRequest, async (request, response, next) => {
  try {
    const job = await getAccessibleJob(request.params.jobId, request.ownerId);

    if (!job) {
      sendError(response, 404, 'JOB_NOT_FOUND', 'Job nao encontrado.', {
        jobId: request.params.jobId
      });
      return;
    }

    const stream = normalizeLogStream(request.query.stream);

    if (!stream) {
      sendError(response, 400, 'INVALID_STREAM', 'stream deve ser stdout ou stderr.', {
        field: 'stream'
      });
      return;
    }

    const offset = normalizeOffset(request.query.offset);
    const limit = normalizeLimit(request.query.limit);

    if (offset === INVALID_OFFSET || limit === INVALID_LIMIT) {
      sendError(
        response,
        400,
        'INVALID_PAGINATION',
        `offset deve ser >= 0 e limit deve estar entre 1 e ${MAX_LOG_LIMIT}.`,
        {
          offset: request.query.offset,
          limit: request.query.limit,
          maxLogLimit: MAX_LOG_LIMIT
        }
      );
      return;
    }

    const logsPage = await getJobLogsPage(job.jobId, stream, offset, limit);

    response.json({
      ok: true,
      jobId: job.jobId,
      stream,
      offset: logsPage.offset,
      limit: logsPage.limit,
      nextOffset: logsPage.nextOffset,
      hasMore: logsPage.hasMore,
      lines: logsPage.lines
    });
  } catch (error) {
    next(error);
  }
});

app.post(`${JOBS_ROUTE_PATH}/:jobId/cancel`, authenticateRequest, async (request, response, next) => {
  try {
    const job = await getAccessibleJob(request.params.jobId, request.ownerId);

    if (!job) {
      sendError(response, 404, 'JOB_NOT_FOUND', 'Job nao encontrado.', {
        jobId: request.params.jobId
      });
      return;
    }

    const canceledJob = await cancelJob(job.jobId);

    response.json({
      ok: true,
      jobId: canceledJob.jobId,
      status: canceledJob.status
    });
  } catch (error) {
    next(error);
  }
});

app.post(SCREENSHOT_CAPTURE_ROUTE_PATH, authenticateRequest, async (request, response, next) => {
  try {
    const screenshot = await captureWindowsScreenshot({
      outputDir: SCREENSHOT_DIR
    });
    const imagePath = `${SCREENSHOT_FILES_ROUTE_PATH}/${encodeURIComponent(screenshot.fileName)}`;

    response.status(201).json({
      ok: true,
      fileName: screenshot.fileName,
      imagePath,
      imageUrl: buildPublicUrl(imagePath)
    });
  } catch (error) {
    next(error);
  }
});

app.use(
  SCREENSHOT_FILES_ROUTE_PATH,
  express.static(SCREENSHOT_DIR, {
    fallthrough: true,
    index: false
  })
);

app.use((request, response) => {
  sendError(response, 404, 'ROUTE_NOT_FOUND', 'Rota nao encontrada.', {
    method: request.method,
    path: request.path
  });
});

app.use((error, request, response, next) => {
  if (error instanceof SyntaxError && error.type === 'entity.parse.failed') {
    sendError(response, 400, 'INVALID_JSON', 'JSON invalido.', {});
    return;
  }

  if (error.type === 'entity.too.large') {
    sendError(response, 413, 'PAYLOAD_TOO_LARGE', `Payload JSON excede o limite configurado (${JSON_BODY_LIMIT}).`, {
      limit: JSON_BODY_LIMIT
    });
    return;
  }

  sendError(
    response,
    error.statusCode || 500,
    error.errorCode || 'INTERNAL_ERROR',
    error.statusCode ? error.message : 'Erro interno.',
    error.details || (error.statusCode ? {} : { message: error.message })
  );
});

startServer().catch((error) => {
  console.error('Falha ao iniciar a API.', error);
  process.exit(1);
});

async function startServer() {
  await initializeDatabase();
  validatePublicBaseUrl();

  app.listen(PORT, HOST, () => {
    console.log(`API ouvindo em http://${HOST}:${PORT}${JOBS_ROUTE_PATH}`);
    console.log(`Saude: GET http://${HOST}:${PORT}${HEALTH_ROUTE_PATH}`);
    console.log(`Alias legado de criacao: http://${HOST}:${PORT}${ROUTE_PATH}`);
    console.log(`Captura de tela: POST http://${HOST}:${PORT}${SCREENSHOT_CAPTURE_ROUTE_PATH}`);
    console.log(`Arquivos de screenshot: GET http://${HOST}:${PORT}${SCREENSHOT_FILES_ROUTE_PATH}/<arquivo>`);
    console.log(`JSON body limit: ${JSON_BODY_LIMIT}`);
  });
}

function authenticateRequest(request, response, next) {
  if (API_TOKEN) {
    const authorization = request.get('authorization');

    if (authorization !== `Bearer ${API_TOKEN}`) {
      sendError(response, 401, 'UNAUTHORIZED', 'Authorization Bearer invalido.', {});
      return;
    }

    request.ownerId = 'authorized';
    next();
    return;
  }

  request.ownerId = 'anonymous';
  next();
}

function requireJsonRequest(request, response, next) {
  if (!request.is('application/json')) {
    sendError(response, 415, 'UNSUPPORTED_MEDIA_TYPE', 'Use Content-Type: application/json.', {
      contentType: request.get('content-type') || null
    });
    return;
  }

  next();
}

async function getAccessibleJob(jobId, ownerId) {
  const job = await getJobDetails(jobId);

  if (!job) {
    return null;
  }

  return job.ownerId === ownerId ? job : null;
}

function normalizeScript(input) {
  return typeof input === 'string' && input.trim() ? input : '';
}

function normalizeTimeoutMs(input) {
  if (input === undefined || input === null || input === '') {
    return MISSING_TIMEOUT;
  }

  const parsed = typeof input === 'string' ? Number(input) : input;

  if (!Number.isInteger(parsed) || parsed < 1 || parsed > MAX_TIMEOUT_MS) {
    return INVALID_TIMEOUT;
  }

  return parsed;
}

function normalizeCwd(input) {
  if (input === undefined || input === null || input === '') {
    return undefined;
  }

  return typeof input === 'string' && input.trim() ? input.trim() : INVALID_CWD;
}

function normalizeEnv(input) {
  if (input === undefined || input === null || input === '') {
    return {};
  }

  if (!input || typeof input !== 'object' || Array.isArray(input)) {
    return INVALID_ENV;
  }

  const normalizedEnv = {};

  for (const [key, value] of Object.entries(input)) {
    if (typeof key !== 'string' || !key.trim()) {
      return INVALID_ENV;
    }

    if (value === null) {
      normalizedEnv[key] = '';
      continue;
    }

    if (['string', 'number', 'boolean'].includes(typeof value)) {
      normalizedEnv[key] = String(value);
      continue;
    }

    return INVALID_ENV;
  }

  return normalizedEnv;
}

function normalizeLogStream(input) {
  return input === 'stdout' || input === 'stderr' ? input : null;
}

function normalizeOffset(input) {
  if (input === undefined) {
    return 0;
  }

  const parsed = Number(input);
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : INVALID_OFFSET;
}

function normalizeLimit(input) {
  if (input === undefined) {
    return DEFAULT_LOG_LIMIT;
  }

  const parsed = Number(input);
  return Number.isInteger(parsed) && parsed >= 1 && parsed <= MAX_LOG_LIMIT ? parsed : INVALID_LIMIT;
}

function normalizeIdempotencyKey(input) {
  if (input === undefined || input === null) {
    return null;
  }

  if (typeof input !== 'string' || !input.trim()) {
    return INVALID_IDEMPOTENCY_KEY;
  }

  return input.trim();
}

function buildRequestHash(payload) {
  return crypto.createHash('sha256').update(stableStringify(payload)).digest('hex');
}

function stableStringify(value) {
  if (Array.isArray(value)) {
    return `[${value.map((item) => stableStringify(item)).join(',')}]`;
  }

  if (value && typeof value === 'object') {
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${stableStringify(value[key])}`)
      .join(',')}}`;
  }

  return JSON.stringify(value);
}

function buildPublicUrl(relativePath) {
  const normalizedBaseUrl = PUBLIC_BASE_URL.endsWith('/') ? PUBLIC_BASE_URL : `${PUBLIC_BASE_URL}/`;
  return new URL(relativePath.replace(/^\/+/, ''), normalizedBaseUrl).toString();
}

function validatePublicBaseUrl() {
  try {
    buildPublicUrl('/');
  } catch (error) {
    console.error(`PUBLIC_BASE_URL invalida: ${PUBLIC_BASE_URL}`);
    process.exit(1);
  }
}

function mapWorkerHealth(worker, checkedAtMs) {
  const ageMs = Math.max(0, checkedAtMs - Date.parse(worker.lastSeenAt));

  return {
    workerId: worker.workerId,
    pid: worker.pid,
    hostname: worker.hostname,
    status: worker.status,
    startedAt: worker.startedAt,
    lastSeenAt: worker.lastSeenAt,
    lastSeenAgeMs: ageMs,
    runningJobCount: worker.runningJobCount,
    isStale: ageMs > HEALTH_WORKER_STALE_MS
  };
}

function buildHealthSummary({ activeWorkerCount, queuedJobCount, runningJobCount }) {
  if (queuedJobCount > 0 && activeWorkerCount === 0) {
    return 'Ha jobs enfileirados, mas nenhum worker ativo recente.';
  }

  if (runningJobCount > 0 && activeWorkerCount === 0) {
    return 'Ha jobs em running, mas nenhum heartbeat recente de worker.';
  }

  if (activeWorkerCount > 0 && queuedJobCount > 0) {
    return 'Fila com backlog e worker ativo processando.';
  }

  if (activeWorkerCount > 0) {
    return 'API e worker com heartbeat recente.';
  }

  return 'API ativa e fila sem worker ativo recente.';
}

function sendError(response, statusCode, errorCode, message, details) {
  response.status(statusCode).json({
    ok: false,
    error: errorCode,
    message,
    details: details || {}
  });
}

const INVALID_CWD = Symbol('INVALID_CWD');
const INVALID_ENV = Symbol('INVALID_ENV');
const INVALID_IDEMPOTENCY_KEY = Symbol('INVALID_IDEMPOTENCY_KEY');
const INVALID_LIMIT = Symbol('INVALID_LIMIT');
const INVALID_OFFSET = Symbol('INVALID_OFFSET');
const INVALID_TIMEOUT = Symbol('INVALID_TIMEOUT');
const MISSING_TIMEOUT = Symbol('MISSING_TIMEOUT');
