# Requisitos da plataforma de pipelines de agentes

## 1. Objetivo

Construir uma plataforma para configurar, executar e acompanhar pipelines de agentes de IA.
Cada pipeline poderá combinar nodes com agentes e modelos diferentes, preservar todo o histórico
de execução e apresentar o andamento em uma interface web.

## 2. Tecnologias obrigatórias

- Backend e orquestração em Python, LangChain e LangGraph.
- Persistência em Apache Cassandra quando houver necessidade de banco de dados.
- Frontend em React.
- Comunicação em tempo real por Server-Sent Events (SSE) ou WebSocket.
- Respostas dos agentes em JSON validado por schema.

O frontend não deverá acessar o Cassandra diretamente. Todo acesso será realizado por uma API do
backend.

## 3. Conceitos do domínio

| Conceito | Responsabilidade |
| --- | --- |
| Configuração de LLM | Define provedor, modelo e parâmetros de inferência. |
| Agente | Define identidade, pre-prompts, instruções e schema da resposta. |
| Node | Combina um agente com uma configuração de LLM e executa uma etapa. |
| Pipeline | Define o grafo direcionado, suas entradas, conexões e condições de saída. |
| Execução da pipeline | Representa uma execução específica e imutável de uma versão da pipeline. |
| Execução do node | Registra uma passagem por um node, inclusive repetições e tentativas. |
| Evento | Registra mudanças de estado para auditoria e atualização da interface. |

Um agente poderá ser reutilizado por diversos nodes. Cada versão de um node deverá apontar para
uma versão específica de agente e uma versão específica de configuração de LLM. Alterações deverão
gerar novas versões e nunca modificar o histórico de uma execução já iniciada.

## 4. Requisitos funcionais

### 4.1. Configuração de LLMs

- **RF-LLM-001:** Permitir cadastrar diversas configurações de LLM.
- **RF-LLM-002:** Cada configuração deverá registrar um nome, provedor, modelo e parâmetros como
  temperatura, limite de tokens, timeout e URL do provedor, quando aplicável.
- **RF-LLM-003:** Permitir que nodes diferentes da mesma pipeline utilizem LLMs diferentes.
- **RF-LLM-004:** O node deverá depender da interface comum de chat model do LangChain, sem
  implementar regras específicas de Ollama, OpenAI, Anthropic ou outro provedor.
- **RF-LLM-005:** A integração de cada provedor ficará isolada no orchestrator. Adicionar um novo
  provedor não deverá exigir alterações nos agentes, nodes ou pipelines existentes.
- **RF-LLM-006:** Chaves e credenciais não poderão ser armazenadas junto da definição da pipeline
  nem aparecer em logs, prompts ou respostas.
- **RF-LLM-007:** A configuração persistida deverá referenciar apenas o identificador seguro da
  credencial utilizada.

### 4.2. Agentes e prompts

- **RF-AGT-001:** Permitir criar agentes independentes de uma LLM específica.
- **RF-AGT-002:** Cada agente deverá possuir nome, descrição, pre-prompt principal e zero ou mais
  prompts adicionais ordenados.
- **RF-AGT-003:** Permitir definir um JSON Schema para a resposta de cada agente.
- **RF-AGT-004:** O backend deverá validar a resposta da LLM contra o schema configurado.
- **RF-AGT-005:** Uma resposta inválida deverá ser registrada como inválida, preservando o conteúdo
  original e o erro de validação.
- **RF-AGT-006:** Retentativas para corrigir uma resposta inválida deverão ser configuráveis e cada
  tentativa deverá ser auditada separadamente.
- **RF-AGT-007:** O prompt efetivamente enviado deverá ser formado, em ordem, pelos prompts do
  agente, contexto do node, mensagens anteriores permitidas e entrada da execução.
- **RF-AGT-008:** O sistema deverá armazenar a versão e o conteúdo do prompt efetivamente enviado
  em cada tentativa.

### 4.3. Nodes

- **RF-NOD-001:** Permitir criar um node associando um agente a uma configuração de LLM.
- **RF-NOD-002:** Cada node deverá possuir um identificador único dentro da versão da pipeline.
- **RF-NOD-003:** Um node poderá usar a saída de nodes anteriores como parte de sua entrada.
- **RF-NOD-004:** O node deverá produzir uma mensagem para o estado do grafo e um envelope JSON
  de auditoria.
- **RF-NOD-005:** O node deverá registrar cada execução, inclusive quando for visitado mais de uma
  vez por causa de ciclos no grafo.
- **RF-NOD-006:** O histórico deverá diferenciar o número da execução da pipeline, a sequência do
  node e o número da tentativa daquele node.
- **RF-NOD-007:** O node deverá respeitar solicitações de cancelamento antes de iniciar uma nova
  chamada de LLM e após concluir uma chamada em andamento.

### 4.4. Pipelines

- **RF-PIP-001:** Permitir pipelines contendo um único node.
- **RF-PIP-002:** Permitir chains, nas quais os nodes executam em uma sequência definida.
- **RF-PIP-003:** Permitir grafos com ramificações, junções, roteamento condicional e ciclos.
- **RF-PIP-004:** Ciclos deverão possuir condição de saída e limite configurável de iterações.
- **RF-PIP-005:** Permitir que nodes troquem mensagens por meio do estado compartilhado da
  pipeline.
- **RF-PIP-006:** A pipeline deverá declarar nodes iniciais, nodes finais, conexões e regras de
  roteamento.
- **RF-PIP-007:** Antes da execução, o backend deverá rejeitar grafos inválidos, nodes inexistentes,
  nomes duplicados e ciclos sem proteção contra repetição infinita.
- **RF-PIP-008:** Publicar uma alteração deverá criar uma nova versão imutável da pipeline.
- **RF-PIP-009:** Cada execução deverá armazenar um snapshot da versão da pipeline, seus nodes,
  agentes, prompts, schemas e configurações de LLM.

### 4.5. Execução e auditoria

- **RF-EXE-001:** Cada execução deverá possuir `pipeline_run_id` globalmente único e número
  sequencial dentro da pipeline.
- **RF-EXE-002:** Registrar usuário ou serviço solicitante, entrada original, versão da pipeline,
  status, data de criação, início, término e duração total.
- **RF-EXE-003:** Para cada execução de node, registrar:

  - pipeline, versão e `pipeline_run_id`;
  - posição ou sequência da execução;
  - node e versão;
  - agente e versão;
  - provedor, modelo e versão ou identificador retornado pelo provedor;
  - prompt efetivamente enviado;
  - resposta original e resposta JSON validada;
  - tokens de entrada, saída e total;
  - origem da contagem de tokens: informada pelo provedor ou estimada;
  - horário de entrada na fila, início, primeiro token e término, quando disponíveis;
  - latência e duração;
  - status, número da tentativa, erro e identificador da requisição no provedor;
  - custo estimado, moeda e tabela de preços utilizada, quando conhecidos.

- **RF-EXE-004:** Retentativas deverão somar seus tokens ao consumo total, mesmo quando falharem.
- **RF-EXE-005:** A execução deverá agregar tokens de entrada, saída e total de todos os nodes e
  tentativas.
- **RF-EXE-006:** Todos os horários deverão ser persistidos em UTC e apresentados na interface no
  fuso horário do usuário.
- **RF-EXE-007:** O histórico deverá permitir responder, no mínimo:

  - quanto tempo uma execução de pipeline levou;
  - qual node está ou estava em execução;
  - qual agente e modelo foram utilizados pelo node;
  - qual prompt foi enviado e qual resposta foi recebida;
  - quantos tokens foram consumidos por tentativa, node, agente, modelo e pipeline;
  - quando cada evento aconteceu;
  - por que uma tentativa ou execução falhou ou foi cancelada.

### 4.6. Cancelamento

- **RF-CAN-001:** Permitir solicitar o cancelamento de uma pipeline em execução pela interface e
  pela API.
- **RF-CAN-002:** O cancelamento deverá ser idempotente.
- **RF-CAN-003:** O status deverá mudar imediatamente para `cancelling` e, após a interrupção
  segura, para `cancelled`.
- **RF-CAN-004:** Chamadas externas que não possam ser interrompidas deverão ter seu resultado
  descartado, mas seus tokens e sua duração deverão ser registrados quando disponíveis.
- **RF-CAN-005:** Nenhum novo node poderá iniciar após a confirmação da solicitação de
  cancelamento.

### 4.7. Interface React

- **RF-UI-001:** Exibir a lista de pipelines e suas versões publicadas.
- **RF-UI-002:** Permitir informar a entrada e iniciar uma execução.
- **RF-UI-003:** Exibir visualmente os nodes e as conexões do grafo.
- **RF-UI-004:** Destacar em tempo real o node atual e os estados de cada node.
- **RF-UI-005:** Exibir respostas já calculadas sem esperar a conclusão de toda a pipeline.
- **RF-UI-006:** Exibir tokens por execução de node e o total acumulado da pipeline.
- **RF-UI-007:** Exibir horários, duração, modelo, agente, tentativa, prompts, respostas e erros.
- **RF-UI-008:** Disponibilizar uma ação de cancelamento com confirmação visual.
- **RF-UI-009:** Reconectar ao acompanhamento de uma execução sem perder eventos quando a página
  for recarregada.
- **RF-UI-010:** Permitir consultar execuções anteriores e filtrar por pipeline, status, período,
  modelo e agente.

## 5. Contratos JSON

### 5.1. Resposta de uma execução de node

```json
{
  "node_execution_id": "uuid",
  "node": "revisor",
  "agent": "qa_reviewer",
  "provider": "ollama",
  "model": "qwen3:8b",
  "attempt": 1,
  "answer": {
    "approved": true,
    "observations": []
  },
  "usage": {
    "input_tokens": 820,
    "output_tokens": 146,
    "total_tokens": 966,
    "source": "provider"
  },
  "started_at": "2026-08-20T15:10:05.120Z",
  "finished_at": "2026-08-20T15:10:09.480Z",
  "duration_ms": 4360,
  "status": "completed"
}
```

O campo `answer` seguirá o JSON Schema do agente. O restante é um envelope controlado pela
plataforma e não dependerá da capacidade da LLM de obedecer ao formato.

### 5.2. Resumo de uma execução de pipeline

```json
{
  "pipeline_run_id": "uuid",
  "pipeline_id": "product_flow",
  "pipeline_version": 3,
  "run_number": 18,
  "status": "running",
  "current_nodes": ["revisor"],
  "usage": {
    "input_tokens": 2420,
    "output_tokens": 631,
    "total_tokens": 3051
  },
  "started_at": "2026-08-20T15:09:40.000Z",
  "finished_at": null,
  "duration_ms": 29480
}
```

## 6. Estados de execução

### 6.1. Pipeline

```text
queued → running → completed
                 → failed
                 → cancelling → cancelled
```

### 6.2. Node e tentativa

```text
pending → running → completed
                  → invalid_response
                  → failed
                  → cancelled
                  → skipped
```

Cada mudança de estado deverá gerar um evento persistido antes de ser enviada à interface.

## 7. Persistência com Cassandra

O modelo de dados deverá ser orientado às consultas da aplicação e poderá duplicar dados de forma
controlada. Não deverá depender de joins ou consultas com `ALLOW FILTERING`.

### 7.1. Entidades lógicas mínimas

- Configurações e versões de LLM.
- Agentes e versões de prompts e schemas.
- Pipelines e versões do grafo.
- Execuções de pipeline.
- Execuções e tentativas de nodes.
- Eventos ordenados de execução.

### 7.2. Tabelas de consulta sugeridas

| Tabela lógica | Chave de partição | Finalidade |
| --- | --- | --- |
| `llm_config_by_id` | `llm_config_id` | Consultar versões de uma configuração. |
| `agent_by_id` | `agent_id` | Consultar versões, prompts e schemas do agente. |
| `pipeline_by_id` | `pipeline_id` | Consultar versões e snapshots do grafo. |
| `pipeline_run_by_id` | `pipeline_run_id` | Consultar o resumo de uma execução. |
| `pipeline_runs_by_pipeline` | `pipeline_id`, bucket temporal | Listar execuções recentes de uma pipeline. |
| `pipeline_runs_by_status` | `status`, bucket temporal | Listar execuções por status sem varrer o banco. |
| `node_executions_by_run` | `pipeline_run_id` | Listar nodes e tentativas na ordem da execução. |
| `events_by_run` | `pipeline_run_id` | Retomar o streaming e reconstruir a linha do tempo. |

- **RF-DB-001:** As tabelas e consultas deverão ser versionadas por migrations.
- **RF-DB-002:** Partições potencialmente ilimitadas deverão usar bucket temporal ou outra
  estratégia documentada.
- **RF-DB-003:** Eventos deverão usar ordenação monotônica, como `timeuuid`, dentro da execução.
- **RF-DB-004:** Atualizações de status deverão definir e documentar o nível de consistência.
- **RF-DB-005:** Dados grandes poderão ser armazenados fora do Cassandra no futuro, mas o banco
  deverá manter referência, hash, tamanho e metadados do conteúdo.
- **RF-DB-006:** A política de retenção e eventual TTL deverá ser configurável por tipo de dado.

## 8. API e atualização em tempo real

A API deverá oferecer, no mínimo:

- iniciar uma execução de pipeline;
- consultar resumo e estado atual;
- listar execuções e aplicar filtros;
- consultar nodes, tentativas, prompts e respostas;
- solicitar cancelamento;
- acompanhar eventos em tempo real;
- retomar eventos a partir do último identificador recebido.

O canal em tempo real deverá transmitir eventos como `pipeline_started`, `node_started`,
`node_completed`, `usage_updated`, `pipeline_completed`, `pipeline_failed` e
`pipeline_cancelled`.

## 9. Requisitos não funcionais

### 9.1. Segurança

- **RNF-SEC-001:** Segredos deverão vir de variáveis de ambiente ou gerenciador de segredos.
- **RNF-SEC-002:** Logs e respostas deverão mascarar credenciais e dados sensíveis configurados.
- **RNF-SEC-003:** O acesso a prompts, respostas e execuções deverá ser autorizado por usuário ou
  organização.
- **RNF-SEC-004:** Toda ação de criação, publicação, execução e cancelamento deverá ser auditável.

### 9.2. Confiabilidade

- **RNF-REL-001:** Repetir uma requisição de início com a mesma chave de idempotência não poderá
  criar duas execuções.
- **RNF-REL-002:** Reiniciar o backend não poderá apagar o histórico nem deixar uma execução em
  estado indefinido.
- **RNF-REL-003:** Falhas do stream não deverão interromper a execução da pipeline.
- **RNF-REL-004:** Timeouts, retentativas e limites de iteração deverão ser configuráveis.

### 9.3. Observabilidade

- **RNF-OBS-001:** Logs deverão ser estruturados e conter `pipeline_run_id`, `node_execution_id`,
  node, agente, modelo e tentativa.
- **RNF-OBS-002:** O sistema deverá produzir métricas de duração, falhas, cancelamentos, tokens e
  execuções por provedor e modelo.
- **RNF-OBS-003:** O sistema deverá distinguir contagem real de tokens de contagem estimada.
- **RNF-OBS-004:** O tracing deverá correlacionar API, pipeline, node e chamada ao provedor.

## 10. Critérios de aceite do primeiro incremento

1. Cadastrar duas configurações locais de LLM e associá-las a nodes diferentes.
2. Criar dois agentes com prompts e schemas JSON diferentes.
3. Criar uma chain em que o segundo node receba a resposta do primeiro.
4. Executar a pipeline e persistir a execução, os dois prompts, respostas, modelos, horários e
   tokens no Cassandra.
5. Consultar o histórico completo usando apenas o `pipeline_run_id`.
6. Visualizar no React o grafo, o node atual, as respostas concluídas e os tokens acumulados.
7. Recarregar a página e retomar o acompanhamento da mesma execução.
8. Cancelar uma execução antes que o próximo node comece.
9. Receber respostas dos agentes em JSON validado e visualizar erros de validação.
10. Alterar um agente ou pipeline, criar uma nova versão e ainda reproduzir o histórico da versão
    anterior.

## 11. Fora do primeiro incremento

- Editor visual completo de pipelines.
- Treinamento ou fine-tuning de modelos.
- Cobrança automática de usuários.
- Execução de código arbitrário gerado pelos agentes.
- Armazenamento de segredos diretamente no Cassandra.

## 12. Decisões ainda necessárias

- Definir a política de aprovação e publicação de versões de agentes e pipelines.
- Definir o tempo de retenção de prompts, respostas e eventos.
- Definir quais dados deverão ser criptografados no nível da aplicação.
- Escolher SSE ou WebSocket conforme a necessidade de comunicação bidirecional.
- Definir se o cancelamento deverá tentar interromper chamadas de provedores que ofereçam essa
  capacidade.
- Definir limites padrão de tokens, duração, tentativas e iterações por pipeline.
