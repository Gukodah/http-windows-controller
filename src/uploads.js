'use strict';

const express = require('express');
const multer = require('multer');
const fs = require('fs/promises');
const path = require('path');
const { randomUUID } = require('crypto');

const {
  JOB_FILES_DIR,
  JSON_BODY_LIMIT,
  MAX_MULTIPART_FIELD_SIZE,
  MAX_UPLOAD_FILE_COUNT,
  MAX_UPLOAD_FILE_SIZE
} = require('./config');

const jsonParser = express.json({ limit: JSON_BODY_LIMIT });

const upload = multer({
  storage: multer.diskStorage({
    destination(request, file, callback) {
      fs.mkdir(JOB_FILES_DIR, { recursive: true })
        .then(() => callback(null, JOB_FILES_DIR))
        .catch((error) => callback(error));
    },
    filename(request, file, callback) {
      callback(null, `${Date.now()}-${randomUUID()}${path.extname(file.originalname || '')}`);
    }
  }),
  limits: {
    fileSize: MAX_UPLOAD_FILE_SIZE,
    fieldSize: MAX_MULTIPART_FIELD_SIZE,
    files: MAX_UPLOAD_FILE_COUNT,
    parts: MAX_UPLOAD_FILE_COUNT + 20,
    fields: 20
  }
});

function parseCreateJobBody(request, response, next) {
  if (request.is('multipart/form-data')) {
    upload.any()(request, response, next);
    return;
  }

  if (request.is('application/json')) {
    jsonParser(request, response, next);
    return;
  }

  next();
}

async function resolveScript(payload, files) {
  if (typeof payload.script === 'string' && payload.script.trim()) {
    return payload.script;
  }

  const scriptFile = files.find((file) => file.fieldname === 'scriptFile');

  if (!scriptFile) {
    return '';
  }

  return fs.readFile(scriptFile.path, 'utf8');
}

function buildUploadedFileMetadata(files) {
  return files
    .filter((file) => file.fieldname !== 'scriptFile')
    .map((file) => ({
      fieldName: file.fieldname,
      originalName: file.originalname,
      tempPath: file.path,
      mimeType: file.mimetype,
      size: file.size
    }));
}

function summarizeUploadedFiles(uploadedFiles) {
  return uploadedFiles.map(({ fieldName, originalName, mimeType, size }) => ({
    fieldName,
    originalName,
    mimeType,
    size
  }));
}

async function cleanupUploadedFiles(files) {
  if (!files.length) {
    return;
  }

  await Promise.allSettled(
    files.map((file) => fs.unlink(file.tempPath || file.path).catch(ignoreMissingFile))
  );
}

function mapMulterError(error) {
  switch (error.code) {
    case 'LIMIT_FILE_SIZE':
      return `Arquivo excede o limite de ${MAX_UPLOAD_FILE_SIZE} bytes.`;
    case 'LIMIT_FILE_COUNT':
      return `Numero de arquivos excede o limite de ${MAX_UPLOAD_FILE_COUNT}.`;
    case 'LIMIT_FIELD_VALUE':
      return `Campo multipart excede o limite de ${MAX_MULTIPART_FIELD_SIZE} bytes.`;
    case 'LIMIT_PART_COUNT':
      return 'Quantidade de partes multipart excede o limite configurado.';
    default:
      return error.message;
  }
}

async function ignoreMissingFile(error) {
  if (error.code !== 'ENOENT') {
    throw error;
  }
}

module.exports = {
  buildUploadedFileMetadata,
  cleanupUploadedFiles,
  mapMulterError,
  parseCreateJobBody,
  resolveScript,
  summarizeUploadedFiles
};
