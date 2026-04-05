'use strict';

const { spawn } = require('child_process');
const { StringDecoder } = require('string_decoder');

function runPowerShellJob({
  cwd,
  env,
  onSpawn,
  onStderrLines,
  onStdoutLines,
  script,
  shouldCancel,
  timeoutMs,
  uploadedFiles,
  cancelPollIntervalMs
}) {
  return new Promise((resolve) => {
    const child = spawn(
      'powershell.exe',
      ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-Command', '-'],
      {
        cwd: cwd || process.cwd(),
        env: {
          ...process.env,
          ...env
        },
        windowsHide: true
      }
    );

    if (typeof onSpawn === 'function') {
      onSpawn(child);
    }

    const stdoutStream = createLineWriter(onStdoutLines);
    const stderrStream = createLineWriter(onStderrLines);
    let resolved = false;
    let timedOut = false;
    let canceled = false;
    let finalExitCode = null;
    let finalErrorMessage = null;

    const finish = async (result) => {
      if (resolved) {
        return;
      }

      resolved = true;
      clearTimeout(timeoutTimer);
      clearInterval(cancelTimer);
      await stdoutStream.flush();
      await stderrStream.flush();

      resolve({
        ...result,
        exitCode: finalExitCode,
        errorMessage: finalErrorMessage
      });
    };

    const timeoutTimer = setTimeout(() => {
      timedOut = true;
      child.kill();
    }, timeoutMs);

    const cancelTimer = setInterval(async () => {
      if (timedOut || canceled || typeof shouldCancel !== 'function') {
        return;
      }

      try {
        if (await shouldCancel()) {
          canceled = true;
          child.kill();
        }
      } catch (error) {
        finalErrorMessage = error.message;
      }
    }, cancelPollIntervalMs);

    child.stdout.on('data', (chunk) => {
      stdoutStream.push(chunk);
    });

    child.stderr.on('data', (chunk) => {
      stderrStream.push(chunk);
    });

    child.stdin.on('error', () => {
      // The child can exit before stdin fully flushes.
    });

    child.on('error', async (error) => {
      finalErrorMessage = error.message;
      await stderrStream.pushString(error.message);
      await finish({
        status: 'failed',
        timedOut: false
      });
    });

    child.on('close', async (exitCode) => {
      finalExitCode = exitCode;

      if (timedOut) {
        await finish({
          status: 'timed_out',
          timedOut: true
        });
        return;
      }

      if (canceled) {
        await finish({
          status: 'canceled',
          timedOut: false
        });
        return;
      }

      await finish({
        status: exitCode === 0 ? 'succeeded' : 'failed',
        timedOut: false
      });
    });

    child.stdin.end(buildPowerShellInput(script, uploadedFiles), 'utf8');
  });
}

function buildPowerShellInput(script, uploadedFiles) {
  const uploadedFilesJson = JSON.stringify(uploadedFiles);
  const normalizedScript = script.endsWith('\n') ? script : `${script}\n`;

  return [
    '$utf8NoBom = New-Object System.Text.UTF8Encoding($false)',
    '[Console]::InputEncoding = $utf8NoBom',
    '[Console]::OutputEncoding = $utf8NoBom',
    '$OutputEncoding = $utf8NoBom',
    "$ErrorActionPreference = 'Stop'",
    `$UploadedFilesJson = ${toPowerShellStringLiteral(uploadedFilesJson)}`,
    "$UploadedFiles = if ([string]::IsNullOrWhiteSpace($UploadedFilesJson)) { @() } else { @($UploadedFilesJson | ConvertFrom-Json) }",
    "$UploadedFile = if ($UploadedFiles.Count -gt 0) { $UploadedFiles[0] } else { $null }",
    normalizedScript
  ].join('\n');
}

function toPowerShellStringLiteral(value) {
  return `'${String(value).replace(/'/g, "''")}'`;
}

function createLineWriter(onLines) {
  const decoder = new StringDecoder('utf8');
  let remainder = '';
  let writes = Promise.resolve();
  let writeError = null;

  const queueLines = async (lines) => {
    if (!lines.length || typeof onLines !== 'function') {
      return;
    }

    writes = writes.then(() => onLines(lines));
    writes.catch((error) => {
      writeError = error;
    });
  };

  return {
    push(chunk) {
      const text = decoder.write(chunk);
      queueDecodedText(text);
    },
    pushString(text) {
      queueDecodedText(text);
    },
    async flush() {
      const text = decoder.end();

      if (text) {
        await queueDecodedText(text);
      }

      if (remainder) {
        await queueLines([remainder]);
        remainder = '';
      }

      await writes;

      if (writeError) {
        throw writeError;
      }
    }
  };

  async function queueDecodedText(text) {
    if (!text) {
      return;
    }

    remainder += text;
    const normalized = remainder.replace(/\r\n/g, '\n');
    const parts = normalized.split('\n');
    remainder = parts.pop();
    await queueLines(parts);
  }
}

module.exports = {
  runPowerShellJob
};
