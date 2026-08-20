# Plataforma de pipelines LangGraph

Plataforma para configurar e executar pipelines de agentes com uma LLM diferente por node,
respostas JSON validadas, auditoria de prompts/tokens/horários e acompanhamento em tempo real.

O primeiro exemplo é a pipeline `caveman_pipeline`: ela usa o Ollama com `qwen3:8b` e o agente
Gruk. A entrada é guardada na auditoria, mas nunca é enviada ao modelo; Gruk responde somente
com três a seis vocalizações permitidas pelo JSON Schema. Também há a `review_chain`, com dois
nodes e duas LLMs fake determinísticas, para testar o fluxo completo sem baixar um modelo.

## Arquitetura implementada

```text
React/Nginx -- REST + SSE --> FastAPI --> Cassandra
                                  |
                                  +--> RabbitMQ --> worker --> LangGraph --> Ollama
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
docker compose up --build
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
docker compose ps
docker compose logs -f cassandra-migrate ollama-init api worker
```

Para usar uma GPU NVIDIA compatível:

```powershell
docker compose -f compose.yaml -f compose.gpu.yaml up --build
```

Para adicionar Prometheus, Grafana e o collector OpenTelemetry:

```powershell
docker compose -f compose.yaml -f compose.observability.yaml up --build
```

Parar sem apagar os volumes:

```powershell
docker compose down
```

Não use `docker compose down -v` se quiser preservar Cassandra, modelos e filas.

## Executar Gruk

Na interface, escolha `Pipeline do homem das cavernas`, informe qualquer texto e clique em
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
  pipeline_version = 1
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
python -m venv backend/.venv
.\backend\.venv\Scripts\Activate.ps1
python -m pip install -e ".\backend[dev]"
python -m pytest backend/tests -p no:cacheprovider
python -m ruff check backend/app backend/tests

Set-Location frontend
npm ci
npm run typecheck
npm run build
```

Os testes de Cassandra real e Ollama dependem dos serviços Docker. O ambiente em que esta
implementação foi validada não possui o comando `docker`; por isso foram executados testes
unitários/mockados, build React e validações estáticas, mas não o Compose completo.

## Estrutura

```text
backend/app/
  agents/          identidade, prompts extras e JSON Schema
  orchestrator/    registry de providers e construção das LLMs
  node/            chamada, timeout, retry, tokens e auditoria
  pipeline/        node único, chain e graph LangGraph
  application/     casos de uso, snapshot e portas
  infrastructure/  Cassandra e RabbitMQ
  api/             REST, SSE e lifecycle
  worker/          lease, fencing, execução e checkpoints
frontend/          aplicação React/TypeScript
config/            seeds versionados de LLMs, agents, nodes e pipelines
documentation/     requisitos, plano, ADRs e runbooks
examples/          exemplos de uso
```

Adicionar um provider não exige alterar agents, nodes ou pipelines: implemente um builder de
`BaseChatModel` e registre-o em `LLMFactory`. Cada `NodeVersion` referencia explicitamente uma
versão de agent e uma versão de configuração de LLM.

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

O exemplo simples de prompt no terminal continua em `code/` para experimentações isoladas.
