# Plataforma de pipelines LangGraph

Plataforma para configurar e executar pipelines de agentes com uma LLM diferente por estado,
respostas JSON validadas, auditoria de prompts/tokens/horários e acompanhamento em tempo real.

**Para criar agentes e pipelines, comece pelo [INSTRUCTIONS.md](INSTRUCTIONS.md)** — este README
cobre arquitetura e operação.

O primeiro exemplo é a pipeline `caveman_pipeline`: ela usa o Ollama com `qwen3:8b` e o agente
Gruk. A pipeline `caveman_anthropic_pipeline` executa exatamente o mesmo agente e contrato com
o Claude Haiku 4.5 pela API da Anthropic. A entrada é guardada na auditoria, mas nunca é enviada
ao modelo; Gruk responde somente com três a seis vocalizações permitidas pelo JSON Schema.
Também há a `review_chain`, com duas LLMs fake determinísticas, para testar o fluxo completo sem
baixar um modelo nem consumir uma API paga.

## Arquitetura implementada

```text
React/Nginx -- REST + SSE --> FastAPI --> Cassandra
                                  |
                                  +--> RabbitMQ --> worker --> LangGraph --> Ollama / Anthropic
```

- Python, LangChain e LangGraph para domínio, agents, nodes e pipelines.
- FastAPI para REST, cancelamento, histórico e SSE retomável.
- Worker separado com comandos duráveis no RabbitMQ.
- Cassandra como fonte de verdade de versões, runs, tentativas, eventos e checkpoints.
- React + TypeScript para executar e acompanhar o grafo.
- Prometheus, Grafana e OpenTelemetry em um Compose opcional.

As definições são versionadas e uma run preserva um snapshot imutável. `partition_id` é a
fronteira lógica dos dados (por exemplo, uma organização ou ambiente) e participa de todas as
chaves de partição do Cassandra.

## Subir com Docker

Pré-requisitos: Docker Desktop com Docker Compose e memória suficiente para Cassandra +
`qwen3:8b`. Na primeira inicialização o download do modelo pode demorar.

```powershell
Copy-Item .env.example .env
# Substitua CLAUDE_API_KEY no .env pela chave gerada antes de usar a pipeline Anthropic.
docker compose --env-file .env -f code/docker/compose.yaml up --build
```

Depois que os healthchecks concluírem:

- interface: http://localhost:3000
- API/OpenAPI: http://localhost:8000/docs
- health: http://localhost:8000/health/ready
- métricas: http://localhost:8000/metrics
- RabbitMQ: http://localhost:15672 (`app` e a senha definida no `.env`)
- Ollama: http://localhost:11434

Para acompanhar a subida:

```powershell
docker compose --env-file .env -f code/docker/compose.yaml ps
docker compose --env-file .env -f code/docker/compose.yaml `
  logs -f cassandra-migrate ollama-init api worker
```

Para usar uma GPU NVIDIA compatível:

```powershell
docker compose --env-file .env `
  -f code/docker/compose.yaml `
  -f code/docker/compose.gpu.yaml `
  up --build
```

Para adicionar Prometheus, Grafana e o collector OpenTelemetry:

Defina `OTEL_ENABLED=true` no `.env` e execute:

```powershell
docker compose --env-file .env -f code/docker/compose.yaml `
  --profile observability up --build
```

Parar sem apagar os volumes:

```powershell
docker compose --env-file .env -f code/docker/compose.yaml down
```

Não acrescente `-v` ao comando de encerramento se quiser preservar Cassandra, modelos e filas.

## Executar Gruk

Na interface, escolha `Pipeline do homem das cavernas` para Ollama ou
`Pipeline do homem das cavernas (Anthropic)` para Claude, informe qualquer texto e clique em
executar. Uma resposta válida tem este formato:

```json
{
  "sounds": ["UGA", "GRR", "HMM"]
}
```

O mesmo fluxo pela API, em PowerShell:

```powershell
$headers = @{
  "Idempotency-Key" = [guid]::NewGuid().ToString()
  "X-User-ID" = "thiago"
}
$body = @{
  partition_id = "default"
  pipeline_id = "caveman_pipeline"
  pipeline_version = 2
  input = @{ prompt = "Explique computação quântica" }
} | ConvertTo-Json -Depth 5

$run = Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:8000/api/runs" `
  -Headers $headers `
  -ContentType "application/json" `
  -Body $body

$run
```

Para executar a variante Anthropic, use `caveman_anthropic_pipeline` no campo `pipeline_id` do
mesmo corpo. A chave é lida de `CLAUDE_API_KEY` pelo `credential_ref`; ela não é armazenada no
YAML, no Cassandra nem no snapshot da execução.

Consultar resumo e tentativas:

```powershell
$id = $run.pipeline_run_id
Invoke-RestMethod "http://localhost:8000/api/runs/$id`?partition_id=default"
Invoke-RestMethod "http://localhost:8000/api/runs/$id/nodes`?partition_id=default"
```

Acompanhar eventos persistidos por SSE:

```powershell
curl.exe -N "http://localhost:8000/api/runs/$id/events?partition_id=default"
```

Cancelar de forma idempotente:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:8000/api/runs/$id/cancel?partition_id=default" `
  -Headers @{ "X-User-ID" = "thiago" }
```

## Testar sem Ollama

A pipeline `review_chain` usa dois providers fake com tokens conhecidos. Ela permite validar chain,
persistência, SSE e interface sem depender do Ollama. Para os testes automatizados:

```powershell
python -m venv code/backend/.venv
.\code\backend\.venv\Scripts\Activate.ps1
python -m pip install -e ".\code\backend[dev]"
python -m pytest code/backend/tests -p no:cacheprovider
python -m ruff check code/backend/app code/backend/tests

Set-Location code/frontend
npm ci
npm run typecheck
npm run build
```

Os testes de Cassandra real e Ollama dependem dos serviços Docker. O Compose consolidado fica
em `code/docker/compose.yaml`; API, worker, migrations e inicializador reutilizam a mesma imagem
`agent-pipeline-platform-backend:local`.

## Estrutura

```text
code/
  backend/app/
    agents/          identidade, prompts extras e JSON Schema
    orchestrator/    registry de providers e construção das LLMs
    authoring/       compila o YAML de autoria nos modelos de domínio
    expressions/     gramática restrita das expressões de transição
    state/           canais de estado declarados e seus reducers
    routing/         decisão de transição compartilhada pelo grafo e pelo worker
    node/            chamada, timeout, retry, tokens e auditoria
    pipeline/        montagem e validação do grafo LangGraph
    application/     casos de uso, snapshot e portas
    infrastructure/  Cassandra e RabbitMQ
    api/             REST, SSE e lifecycle
    worker/          lease, fencing, execução e checkpoints
  frontend/          aplicação React/TypeScript
  config/
    agents/          um arquivo por agente (LLM, prompts e schema de saída juntos)
    pipelines/       um arquivo por pipeline (estados, canais e transições)
  docker/            Compose consolidado, GPU e observabilidade
documentation/       requisitos, plano, ADRs e runbooks
examples/            exemplos de uso
```

Adicionar um provider não exige alterar agentes nem pipelines: implemente um builder de
`BaseChatModel` e registre-o em `LLMFactory`.

O YAML de autoria é traduzido por `app/authoring/` para os modelos versionados de domínio, que
continuam sendo o que o worker executa e o que o snapshot imutável serializa. Só
`app/application/configuration/catalog.py` importa dessa camada — a fronteira é verificada por
`tests/unit/test_layer_boundary.py`.

## Segurança e produção

- Não grave chaves no YAML ou Cassandra; use `credential_ref` e um secret manager.
- Troque todas as senhas de exemplo antes de expor qualquer porta.
- O frontend nunca acessa Cassandra nem RabbitMQ diretamente.
- Prompts e respostas podem conter dados sensíveis; defina retenção e autorização antes de
  produção.
- O identificador `partition_id` organiza e isola consultas, mas não substitui autenticação.
  Coloque a API atrás de um provedor de identidade/gateway e valide o acesso à partção.
- O Compose local usa Cassandra single-node (`RF=1`); produção deve usar
  `NetworkTopologyStrategy`, `RF>=3`, TLS e `LOCAL_QUORUM`.

Consulte [requisitos](documentation/requisitos.md),
[plano de execução](documentation/plano-execucao.md),
[ADRs](documentation/adr/) e [runbooks](documentation/runbooks/).

## Visão futura do produto

A plataforma foi iniciada para permitir fluxos mais amplos, como PO → Dev → QA, com aprovação
humana, limites de custo e artefatos versionados. A base atual generaliza essa ideia: agents são
independentes de provider, nodes escolhem a LLM, e pipelines descrevem a conversa como um grafo
auditável.
