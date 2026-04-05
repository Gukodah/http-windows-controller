'use strict';

const { randomUUID } = require('crypto');
const fs = require('fs/promises');
const path = require('path');
const { spawn } = require('child_process');

async function captureWindowsScreenshot({ outputDir }) {
  if (process.platform !== 'win32') {
    const error = new Error('Captura de tela suportada apenas no Windows.');
    error.statusCode = 501;
    error.errorCode = 'SCREENSHOT_UNSUPPORTED_PLATFORM';
    error.details = {
      platform: process.platform
    };
    throw error;
  }

  await fs.mkdir(outputDir, { recursive: true });

  const fileName = `${Date.now()}-${randomUUID()}.png`;
  const outputPath = path.join(outputDir, fileName);

  await runPowerShellScript(buildCaptureScript(outputPath));
  await fs.access(outputPath);

  return {
    fileName,
    outputPath
  };
}

function runPowerShellScript(script) {
  return new Promise((resolve, reject) => {
    const child = spawn(
      'powershell.exe',
      ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-Command', script],
      {
        windowsHide: true
      }
    );

    let stderr = '';

    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString('utf8');
    });

    child.on('error', (error) => {
      reject(wrapScreenshotError(error.message));
    });

    child.on('close', (exitCode) => {
      if (exitCode === 0) {
        resolve();
        return;
      }

      reject(wrapScreenshotError(stderr.trim() || `powershell.exe retornou codigo ${exitCode}.`));
    });

  });
}

function buildCaptureScript(outputPath) {
  return [
    "$ErrorActionPreference = 'Stop'",
    'Add-Type -AssemblyName System.Windows.Forms',
    'Add-Type -AssemblyName System.Drawing',
    `$outputPath = ${toPowerShellStringLiteral(outputPath)}`,
    '$bounds = [System.Windows.Forms.SystemInformation]::VirtualScreen',
    '$bitmap = New-Object System.Drawing.Bitmap $bounds.Width, $bounds.Height',
    '$graphics = [System.Drawing.Graphics]::FromImage($bitmap)',
    'try {',
    '  $graphics.CopyFromScreen($bounds.Left, $bounds.Top, 0, 0, $bitmap.Size)',
    '  $bitmap.Save($outputPath, [System.Drawing.Imaging.ImageFormat]::Png)',
    '} finally {',
    '  if ($graphics) { $graphics.Dispose() }',
    '  if ($bitmap) { $bitmap.Dispose() }',
    '}'
  ].join('\n');
}

function wrapScreenshotError(message) {
  const error = new Error(message || 'Falha ao capturar a tela.');
  error.statusCode = 500;
  error.errorCode = 'SCREENSHOT_CAPTURE_FAILED';
  error.details = {
    message: message || 'Falha ao capturar a tela.'
  };
  return error;
}

function toPowerShellStringLiteral(value) {
  return `'${String(value).replace(/'/g, "''")}'`;
}

module.exports = {
  captureWindowsScreenshot
};
