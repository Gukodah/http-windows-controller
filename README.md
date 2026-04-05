# http-windows-controller

API HTTP local em Node.js para executar scripts em background no Windows com fila de jobs, polling por `jobId` e logs paginados. O transporte publico e somente HTTP JSON.

## Contrato

Endpoints suportados:

- `GET /health`
- `POST /jobs`
- `GET /jobs/{jobId}`
- `GET /jobs/{jobId}/logs?stream=stdout|stderr&offset=0&limit=200`
- `POST /jobs/{jobId}/cancel`
- `POST /screenshots/capture`
- `GET /screenshots/files/{arquivo}.png`

Estados de job:

- `queued`
- `running`
- `succeeded`
- `failed`
- `timed_out`
- `canceled`

## Execucao

```powershell
npm install
npm start
```

`npm start` sobe API e worker em processos separados.

Tambem existem:

- `npm run start:api`
- `npm run start:worker`

## Configuracao

Exemplo de `.env`:

```dotenv
HOST=0.0.0.0
PORT=8769
JSON_BODY_LIMIT=16mb
JOB_DB_PATH=.\data\jobs.sqlite
JOB_FILES_DIR=.\data\job-files
WORKER_CONCURRENCY=2
WORKER_POLL_INTERVAL_MS=1000
WORKER_CANCEL_POLL_INTERVAL_MS=500
DEFAULT_LOG_LIMIT=200
MAX_LOG_LIMIT=1000
API_TOKEN=
HEALTH_ROUTE_PATH=/health
HEALTH_WORKER_STALE_MS=5000
SCREENSHOT_CAPTURE_ROUTE_PATH=/screenshots/capture
SCREENSHOT_FILES_ROUTE_PATH=/screenshots/files
SCREENSHOT_DIR=.\data\screenshots
PUBLIC_BASE_URL=https://dfda-2804-5f4-c032-865b-b039-90d7-6459-ffae.ngrok-free.app
```

Notas:

- `API_TOKEN` e opcional. Se definido, a API exige `Authorization: Bearer <token>`.
- `WORKER_CONCURRENCY` controla quantos jobs rodam em paralelo.
- `timeoutMs` e obrigatorio em todo `POST /jobs`.
- `PUBLIC_BASE_URL` define a base usada no `imageUrl` devolvido pela rota de screenshot.
- As imagens sao salvas primeiro em disco em `SCREENSHOT_DIR` e depois servidas por HTTP em `SCREENSHOT_FILES_ROUTE_PATH`.
- `HEALTH_WORKER_STALE_MS` define em quantos milissegundos um heartbeat de worker passa a ser considerado antigo no `/health`.

## Saude

`GET /health`

Se `API_TOKEN` estiver configurado, a rota usa o mesmo `Authorization: Bearer <token>` das demais.

Resposta de exemplo quando API e worker estao saudaveis:

```json
{
  "ok": true,
  "status": "ok",
  "checkedAt": "2026-04-05T08:15:32.683Z",
  "api": {
    "pid": 29944,
    "uptimeSeconds": 46,
    "host": "0.0.0.0",
    "port": 8871
  },
  "queue": {
    "totalJobs": 1,
    "queued": 0,
    "running": 0,
    "terminal": 1,
    "oldestQueuedJobCreatedAt": null,
    "oldestQueuedJobAgeMs": null,
    "byStatus": {
      "queued": 0,
      "running": 0,
      "succeeded": 1,
      "failed": 0,
      "timedOut": 0,
      "canceled": 0
    }
  },
  "workers": {
    "staleAfterMs": 5000,
    "total": 1,
    "active": 1,
    "items": [
      {
        "workerId": "worker-aff0c75f-64d0-42aa-acc2-78f90b3b5586",
        "pid": 21656,
        "hostname": "DESKTOP-OSFSE3I",
        "status": "idle",
        "startedAt": "2026-04-05T08:14:48.713Z",
        "lastSeenAt": "2026-04-05T08:15:32.188Z",
        "lastSeenAgeMs": 495,
        "runningJobCount": 0,
        "isStale": false
      }
    ]
  },
  "diagnostics": {
    "workerAvailable": true,
    "queueBlocked": false,
    "runningWithoutWorker": false,
    "summary": "API e worker com heartbeat recente."
  }
}
```

Quando houver jobs em `queued` e nenhum worker ativo recente, o campo `status` passa para `degraded` e `diagnostics.queueBlocked` vira `true`.

## Criar Job

`POST /jobs`

Headers:

- `Content-Type: application/json`
- `Authorization: Bearer <token>` quando `API_TOKEN` estiver configurado
- `Idempotency-Key: <valor>` opcional, mas recomendado para evitar execucao duplicada em retries

Body:

```json
{
  "script": "Write-Output 'hello'",
  "timeoutMs": 120000,
  "cwd": "C:\\work\\repo",
  "env": {
    "NODE_ENV": "test"
  }
}
```

Resposta nova criacao:

```json
{
  "ok": true,
  "jobId": "019d5c63-b51c-7255-9a35-47cd3ea65193",
  "status": "queued",
  "createdAt": "2026-04-05T06:45:31.548Z"
}
```

Se o mesmo `Idempotency-Key` chegar de novo com o mesmo payload, a API retorna o mesmo `jobId` em vez de criar outro job.

Se o mesmo `Idempotency-Key` for reutilizado com payload diferente, a API responde `409`:

```json
{
  "ok": false,
  "error": "IDEMPOTENCY_KEY_CONFLICT",
  "message": "Idempotency-Key ja foi usado com outro payload.",
  "details": {
    "idempotencyKey": "same-request"
  }
}
```

## Consultar Status

`GET /jobs/{jobId}`

Resposta:

```json
{
  "ok": true,
  "jobId": "019d5c63-b51c-7255-9a35-47cd3ea65193",
  "status": "running",
  "exitCode": null,
  "timedOut": false,
  "createdAt": "2026-04-05T06:45:31.548Z",
  "startedAt": "2026-04-05T06:45:31.864Z",
  "finishedAt": null
}
```

## Ler Logs

`GET /jobs/{jobId}/logs?stream=stdout&offset=0&limit=200`

Resposta:

```json
{
  "ok": true,
  "jobId": "019d5c63-b51c-7255-9a35-47cd3ea65193",
  "stream": "stdout",
  "offset": 0,
  "limit": 200,
  "nextOffset": 57,
  "hasMore": false,
  "lines": [
    "linha 1",
    "linha 2"
  ]
}
```

## Cancelar

`POST /jobs/{jobId}/cancel`

Resposta:

```json
{
  "ok": true,
  "jobId": "019d5c63-b51c-7255-9a35-47cd3ea65193",
  "status": "canceled"
}
```

## Capturar Screenshot

`POST /screenshots/capture`

Headers:

- `Authorization: Bearer <token>` quando `API_TOKEN` estiver configurado

Resposta:

```json
{
  "ok": true,
  "fileName": "1743825328123-1c8b77b2-3e76-4b38-a212-875e33522697.png",
  "imagePath": "/screenshots/files/1743825328123-1c8b77b2-3e76-4b38-a212-875e33522697.png",
  "imageUrl": "https://dfda-2804-5f4-c032-865b-b039-90d7-6459-ffae.ngrok-free.app/screenshots/files/1743825328123-1c8b77b2-3e76-4b38-a212-875e33522697.png"
}
```

Fluxo:

1. a rota captura a tela atual do Windows
2. salva o PNG em disco
3. responde somente depois de o arquivo existir
4. o `imageUrl` aponta para o arquivo servido pela propria API

## Envelope de Erro

Todos os erros seguem este formato:

```json
{
  "ok": false,
  "error": "CODE",
  "message": "texto",
  "details": {}
}
```

Codigos comuns:

- `UNAUTHORIZED`
- `UNSUPPORTED_MEDIA_TYPE`
- `INVALID_JSON`
- `PAYLOAD_TOO_LARGE`
- `VALIDATION_ERROR`
- `TIMEOUT_REQUIRED`
- `INVALID_TIMEOUT`
- `INVALID_STREAM`
- `INVALID_PAGINATION`
- `JOB_NOT_FOUND`
- `IDEMPOTENCY_KEY_CONFLICT`
- `SCREENSHOT_CAPTURE_FAILED`
- `SCREENSHOT_UNSUPPORTED_PLATFORM`
- `INTERNAL_ERROR`

## Exemplo de Polling

1. `POST /jobs`
2. `GET /jobs/{jobId}` a cada 1-2 segundos
3. `GET /jobs/{jobId}/logs` com `offset` incremental
4. parar quando o `status` for terminal
5. se necessario, `POST /jobs/{jobId}/cancel`

## Compatibilidade

O endpoint legado `POST /run-on-powersheel-admin` continua aceito como alias de criacao de job, mas a resposta continua assicrona com `jobId`.

## Logs do Worker

O worker agora registra no stdout:

- inicializacao com `workerId`, `pid` e concorrencia
- reivindicacao de job
- inicio do job com `jobId`
- fim do job com `status`, `exitCode`, `timedOut` e `durationMs`
