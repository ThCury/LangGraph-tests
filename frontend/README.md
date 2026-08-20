# Frontend da plataforma de pipelines

Interface React + TypeScript para iniciar, acompanhar, cancelar e auditar execuções de pipelines.

## Desenvolvimento

```powershell
npm install
$env:VITE_API_URL = "http://localhost:8000/api"
npm run dev
```

Sem `VITE_API_URL`, o cliente usa `/api`. O servidor Vite encaminha esse caminho para
`http://localhost:8000`; no Docker, o Nginx encaminha para o serviço `api`.

## Contrato HTTP usado pela interface

| Método | Caminho | Uso |
| --- | --- | --- |
| `GET` | `/api/pipelines?partition_id=...` | Lista versões publicadas. |
| `POST` | `/api/runs` | Inicia uma execução com `Idempotency-Key`. |
| `GET` | `/api/runs?partition_id=...&...` | Histórico e filtros. |
| `GET` | `/api/runs/{id}?partition_id=...` | Resumo/estado atual. |
| `GET` | `/api/runs/{id}/nodes?partition_id=...` | Tentativas, prompts e respostas. |
| `POST` | `/api/runs/{id}/cancel?partition_id=...` | Cancelamento idempotente. |
| `GET` | `/api/runs/{id}/events?partition_id=...` | Stream SSE. |

O stream envia o cursor persistido no header `Last-Event-ID` e também no parâmetro `cursor`. O
cliente reconecta com backoff de 1 a 15 segundos e mantém os 500 eventos mais recentes no browser
para preservar a timeline durante um reload. O servidor continua sendo a fonte de verdade.

As listas podem ser retornadas como um array ou como `{ "items": [...] }`. Os contratos TypeScript
completos ficam em `src/types.ts`.

## Formato esperado de evento SSE

```text
id: 0:12:uuid
event: node_completed
data: {"event_id":"0:12:uuid","type":"node_completed","occurred_at":"2026-08-20T18:12:04.930Z","pipeline_run_id":"uuid","node_id":"gruk_node","data":{}}
```

## Build

```powershell
npm run typecheck
npm run build
```

O `Dockerfile` produz os assets com Node e os serve por Nginx, incluindo proxy sem buffering para
SSE e fallback de rotas para `index.html`.
