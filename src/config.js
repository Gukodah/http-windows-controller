'use strict';

require('dotenv').config({ quiet: true });

const path = require('path');

const ROUTE_PATH = '/run-on-powersheel-admin';
const JOBS_ROUTE_PATH = '/jobs';
const HEALTH_ROUTE_PATH = process.env.HEALTH_ROUTE_PATH || '/health';
const HOST = process.env.HOST || '0.0.0.0';
const PORT = Number(process.env.PORT || 8769);
const MAX_TIMEOUT_MS = 14_400_000;
const JSON_BODY_LIMIT = process.env.JSON_BODY_LIMIT || '16mb';
const MAX_UPLOAD_FILE_SIZE = parsePositiveInteger(
  process.env.MAX_UPLOAD_FILE_SIZE_BYTES,
  2 * 1024 * 1024 * 1024
);
const MAX_MULTIPART_FIELD_SIZE = parsePositiveInteger(
  process.env.MAX_MULTIPART_FIELD_SIZE_BYTES,
  10 * 1024 * 1024
);
const MAX_UPLOAD_FILE_COUNT = parsePositiveInteger(process.env.MAX_UPLOAD_FILE_COUNT, 10);
const JOB_DB_PATH = path.resolve(process.env.JOB_DB_PATH || path.join(process.cwd(), 'data', 'jobs.sqlite'));
const JOB_FILES_DIR = path.resolve(process.env.JOB_FILES_DIR || path.join(process.cwd(), 'data', 'job-files'));
const API_TOKEN = process.env.API_TOKEN || '';
const DEFAULT_LOG_LIMIT = parsePositiveInteger(process.env.DEFAULT_LOG_LIMIT, 200);
const MAX_LOG_LIMIT = parsePositiveInteger(process.env.MAX_LOG_LIMIT, 1000);
const WORKER_CONCURRENCY = parsePositiveInteger(process.env.WORKER_CONCURRENCY, 2);
const WORKER_POLL_INTERVAL_MS = parsePositiveInteger(process.env.WORKER_POLL_INTERVAL_MS, 1000);
const WORKER_CANCEL_POLL_INTERVAL_MS = parsePositiveInteger(
  process.env.WORKER_CANCEL_POLL_INTERVAL_MS,
  500
);
const HEALTH_WORKER_STALE_MS = parsePositiveInteger(
  process.env.HEALTH_WORKER_STALE_MS,
  Math.max(WORKER_POLL_INTERVAL_MS * 3, 5000)
);
const SCREENSHOT_CAPTURE_ROUTE_PATH = process.env.SCREENSHOT_CAPTURE_ROUTE_PATH || '/screenshots/capture';
const SCREENSHOT_FILES_ROUTE_PATH = process.env.SCREENSHOT_FILES_ROUTE_PATH || '/screenshots/files';
const SCREENSHOT_DIR = path.resolve(process.env.SCREENSHOT_DIR || path.join(process.cwd(), 'data', 'screenshots'));
const PUBLIC_BASE_URL =
  process.env.PUBLIC_BASE_URL || 'https://dfda-2804-5f4-c032-865b-b039-90d7-6459-ffae.ngrok-free.app';

function parsePositiveInteger(input, fallback) {
  if (input === undefined) {
    return fallback;
  }

  const parsed = Number(input);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : fallback;
}

module.exports = {
  API_TOKEN,
  DEFAULT_LOG_LIMIT,
  HEALTH_ROUTE_PATH,
  HEALTH_WORKER_STALE_MS,
  HOST,
  JOB_DB_PATH,
  JOB_FILES_DIR,
  JOBS_ROUTE_PATH,
  JSON_BODY_LIMIT,
  MAX_LOG_LIMIT,
  MAX_MULTIPART_FIELD_SIZE,
  MAX_TIMEOUT_MS,
  MAX_UPLOAD_FILE_COUNT,
  MAX_UPLOAD_FILE_SIZE,
  PORT,
  PUBLIC_BASE_URL,
  ROUTE_PATH,
  SCREENSHOT_CAPTURE_ROUTE_PATH,
  SCREENSHOT_DIR,
  SCREENSHOT_FILES_ROUTE_PATH,
  WORKER_CANCEL_POLL_INTERVAL_MS,
  WORKER_CONCURRENCY,
  WORKER_POLL_INTERVAL_MS
};
