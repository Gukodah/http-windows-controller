'use strict';

const { spawn } = require('child_process');

const children = [
  spawn(process.execPath, ['src/server.js'], { stdio: 'inherit' }),
  spawn(process.execPath, ['src/worker.js'], { stdio: 'inherit' })
];

let shuttingDown = false;

for (const child of children) {
  child.on('close', (code) => {
    if (!shuttingDown) {
      shutdownChildren(child);
      process.exit(code || 0);
    }
  });
}

process.on('SIGINT', () => {
  shutdownChildren();
});

process.on('SIGTERM', () => {
  shutdownChildren();
});

function shutdownChildren(exceptChild) {
  if (shuttingDown) {
    return;
  }

  shuttingDown = true;

  for (const child of children) {
    if (child !== exceptChild && !child.killed) {
      child.kill();
    }
  }
}
