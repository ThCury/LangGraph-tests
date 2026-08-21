# Plano de refatoração para a fábrica de pipelines

O [plano de execução](plano-execucao.md) descreve **como construir** a plataforma. Este documento
descreve **o que precisa mudar nas abstrações** para que a pipeline final não exija código novo.

A pipeline final é um squad autônomo de agentes — PO, Dev e QA — que recebe um briefing, se
organiza em tarefas, escreve o código e entrega uma aplicação funcional. Ela não é o produto deste
repositório: o produto é a fábrica capaz de descrevê-la como configuração versionada.

## 1. Princípios

1. **Plataforma é mecanismo; pipeline é configuração.** Nenhuma etapa do squad poderá exigir
   alteração no núcleo da plataforma.
2. **Ordem por irreversibilidade, não por conforto.** Schema versionado, snapshot e chaves de
   partição do Cassandra mudam primeiro, porque migrar dados depois custa muito mais do que
   escrever o campo agora.
3. **Todo comportamento novo entra como tipo, não como caso especial.** Um `if node.name == "dev"`
   em qualquer lugar do núcleo é uma falha de projeto.
4. **O que não é expressável no YAML da seção 3 não está pronto.** Aquele arquivo é a régua.
5. **Refatorar sem parar de testar.** As fases abaixo preservam o exemplo do Gruk funcionando em
   todos os passos.

## 2. Critérios de generalização

Estes são os critérios que o plano atual não atende. Recebem identificadores para permitir
rastreamento em relação às fases.

| ID | Critério | Motivo | Fase |
| --- | --- | --- | --- |
| CG-01 | O node deverá possuir um tipo (`node_kind`) e não ser sempre uma chamada de LLM. | Teste, aprovação humana e roteamento não são agentes. | R0, R4 |
| CG-02 | Os canais do estado deverão ser declarados pela pipeline, com reducer nomeado. | O squad precisa de `backlog`, `artifacts` e `qa_findings`; hoje o estado é fixo. | R0, R1 |
| CG-03 | O grafo deverá suportar fan-out dinâmico sobre uma lista de tempo de execução. | "Organizar-se em tarefas" só é conhecido durante a execução. | R0, R5 |
| CG-04 | O roteamento condicional deverá usar expressão serializável no snapshot. | Predicado Python registrado por nome quebra a configuração declarativa. | R0, R4 |
| CG-05 | Uma pipeline deverá poder ser usada como node de outra. | "Implementar uma tarefa" é reutilizável por tarefa. | R0, R5 |
| CG-06 | Os prompts deverão ser templates com entradas declaradas. | Sem isso não existe "implemente a tarefa X segundo o documento Y". | R0, R3 |
| CG-07 | A política de contexto deverá ser uma estratégia nomeada e versionada. | Enviar o histórico completo estoura a janela do modelo no terceiro node. | R0, R3 |
| CG-08 | Os parâmetros de LLM deverão ser normalizados antes do adapter. | RF-LLM-004 e RF-LLM-005 já estão violados pelo repasse de kwargs. | R2 |
| CG-09 | A plataforma deverá possuir registro de ferramentas com permissão por agente. | Menor privilégio: o QA não pode escrever em `src/`. | R0, R6 |
| CG-10 | Workspace e artefato deverão ser entidades de primeira classe. | Qualquer pipeline que produza algo além de texto depende disso. | R0, R6 |
| CG-11 | O orçamento deverá ser aninhável, com ação definida ao ser excedido. | Uma tarefa problemática não pode consumir o orçamento das demais. | R0, R5 |
| CG-12 | A pipeline deverá declarar o schema da sua entrada. | O briefing tem campos; a interface renderiza o formulário pelo schema. | R0, R1 |
| CG-13 | A execução deverá poder pausar aguardando decisão humana e ser retomada. | O fluxo do squad possui cinco portões de aprovação. | R4 |
| CG-14 | A stack da aplicação gerada deverá ser um recurso versionado. | "Web" e "mobile" precisam ser configuração, não ramificação de código. | R7 |

## 3. Régua de aceite

Este arquivo não precisa executar antes da fase R7, mas precisa **validar** ao final da fase R0.
Qualquer decisão de plataforma que torne este YAML inexpressável está errada.

```yaml
id: squad_autonomo
version: 1
input_schema:
  type: object
  required: [objetivo, plataforma]
  properties:
    objetivo: { type: string, minLength: 20 }
    plataforma: { type: string, enum: [web, mobile] }
    restricoes: { type: array, items: { type: string } }

stack_profile_ref: web_react_ts@1

state:
  channels:
    - { name: messages,    type: messages, reducer: append }
    - { name: spec,        type: object,   reducer: replace }
    - { name: backlog,     type: array,    reducer: replace }
    - { name: artifacts,   type: array,    reducer: append }
    - { name: qa_findings, type: array,    reducer: replace }

budget:
  max_duration_seconds: 7200
  max_total_tokens: 400000
  on_exceeded: escalate_to_human

nodes:
  - id: provisiona_workspace
    kind: tool
    tool_ref: workspace.scaffold@1

  - id: po_descoberta
    kind: agent
    agent_ref: po@1
    llm_ref: qwen_grande@1
    inputs: [briefing]
    produces_artifact: { name: spec.md, channel: spec }

  - id: aprova_spec
    kind: human_approval
    prompt: Aprovar a especificação e os critérios de aceite?
    on_reject: { goto: po_descoberta, carry: feedback }

  - id: po_backlog
    kind: agent
    agent_ref: po@1
    llm_ref: qwen_grande@1
    inputs: [spec]
    writes_channel: backlog

  - id: qa_escreve_testes
    kind: agent
    agent_ref: qa@1
    llm_ref: qwen_grande@1
    inputs: [spec, backlog]
    allowed_tools: [fs.write_file, vcs.diff]

  - id: verifica_vermelho
    kind: tool
    tool_ref: stack.test@1
    expect: failure

  - id: aprova_plano
    kind: human_approval
    prompt: Aprovar backlog e suíte de testes antes da implementação?

  - id: implementa_tarefas
    kind: map
    over: $.backlog
    as: task
    concurrency: 1
    subpipeline_ref: implementa_tarefa@1
    join: { policy: all, on_item_failure: continue }
    budget:
      max_attempts: 3
      max_total_tokens: 30000
      on_exceeded: escalate_to_human

  - id: suite_completa
    kind: tool
    tool_ref: stack.verify_all@1

  - id: qa_relatorio
    kind: agent
    agent_ref: qa@1
    llm_ref: qwen_grande@1
    inputs: [spec, qa_findings, artifacts]

  - id: aprova_entrega
    kind: human_approval
    prompt: Aprovar a entrega? A publicação será solicitada separadamente.

edges:
  - [provisiona_workspace, po_descoberta]
  - [po_descoberta, aprova_spec]
  - [aprova_spec, po_backlog]
  - [po_backlog, qa_escreve_testes]
  - [qa_escreve_testes, verifica_vermelho]
  - [verifica_vermelho, aprova_plano]
  - [aprova_plano, implementa_tarefas]
  - [implementa_tarefas, suite_completa]
  - [suite_completa, qa_relatorio]
  - [qa_relatorio, aprova_entrega]

entry_nodes: [provisiona_workspace]
finish_nodes: [aprova_entrega]
```

A subpipeline referenciada acima concentra o ciclo de correção:

```yaml
id: implementa_tarefa
version: 1
input_schema:
  type: object
  required: [task]

nodes:
  - id: dev_patch
    kind: agent
    agent_ref: dev@1
    llm_ref: qwen_grande@1
    inputs: [task, spec, ultimo_erro]
    allowed_tools: [fs.read_file, fs.apply_patch, vcs.diff]
    context_policy: { strategy: only_nodes, nodes: [dev_patch, verifica] }

  - id: verifica
    kind: tool
    tool_ref: stack.verify@1

  - id: decide
    kind: router
    expression: "$.verifica.exit_code == 0"
    outputs:
      "true": { goto: FINISH }
      "false": { goto: dev_patch, carry: [verifica.stdout, verifica.stderr] }

entry_nodes: [dev_patch]
edges:
  - [dev_patch, verifica]
  - [verifica, decide]
```

## 4. Fases da refatoração

Cada fase termina com testes e com o exemplo do Gruk continuando a funcionar. As fases R0 a R3 não
dependem de Cassandra, RabbitMQ nem interface, e podem ser executadas em paralelo aos testes
manuais atuais.

### R0 — Congelar os contratos de extensão

Esta é a única fase que precisa terminar **antes** das migrations da Fase 2 do plano de execução.
Ela não implementa comportamento: define o vocabulário que ficará gravado no snapshot imutável.

Entregas:

- União discriminada de nodes em Pydantic, com `kind` entre `agent`, `tool`, `human_approval`,
  `router`, `map` e `subpipeline`. Somente `agent` terá implementação nesta fase.
- Declaração de canais de estado, com registro de reducers nomeados: `append`, `replace`,
  `merge`, `sum` e `max`.
- `input_schema` por pipeline e `budget` aninhável com `on_exceeded` entre `fail`, `skip` e
  `escalate_to_human`.
- ADR escolhendo a linguagem de expressão do `router`, com subconjunto explícito e proibição de
  execução arbitrária.
- Declaração de `inputs` por node e de `context_policy` como estratégia nomeada.
- Modelos de `Tool`, `Workspace`, `Artifact` e `StackProfile`, ainda sem implementação.
- Campos reservados nas migrations, detalhados na seção 5.

Critério de saída: os dois arquivos da seção 3 são carregados e validados pelos modelos Pydantic,
com erro claro para cada tipo de node ainda não implementado. Nenhuma migration é escrita sem os
campos reservados.

### R1 — Estado declarável e montagem dinâmica do grafo

Entregas:

- `StateFactory` que constrói o estado do LangGraph a partir dos canais declarados, substituindo
  o `NodeState` fixo de `code/backend/app/node/node_factory.py`.
- `messages`, `responses` e `usage` passam a ser canais padrão injetados, não o universo do
  estado.
- `PipelineFactory` deixa de receber objetos `Node` já construídos e passa a receber uma
  especificação validada, compilando o grafo a partir dela.
- Validação do grafo movida para a especificação: referências quebradas, nomes duplicados,
  canais inexistentes e ciclos sem limite.
- Formulário de execução renderizado a partir do `input_schema`, ainda em versão mínima.

Critério de saída: duas pipelines com conjuntos de canais diferentes executam no mesmo processo,
sem que exista qualquer definição de estado escrita à mão em Python.

### R2 — Normalizar a porta de LLM

Entregas:

- `LLMSpec` tipada com `model`, `temperature`, `top_p`, `max_tokens`, `timeout_seconds` e
  `response_schema`. O adapter traduz para os parâmetros do provedor.
- Remoção do repasse de `**options` diretamente ao `ChatOllama` em
  `code/backend/app/orchestrator/llm_factory.py`.
- Remoção do parsing de `prompt_eval_count` e `eval_count` de dentro do node. O adapter devolve
  `Usage` normalizado com `source` entre `provider`, `estimated` e `unavailable`.
- Adapter `fake` determinístico, com tokens e latência configuráveis, para uso na CI.
- Saída estruturada portátil no nível do agente, mantendo a validação obrigatória no backend
  independentemente do provedor.
- Declaração explícita de que o total de tokens do histórico vem das tentativas persistidas; o
  valor agregado no estado do grafo é conveniência descartável.

Critério de saída: trocar o provedor de `ollama` para `fake` não altera uma linha de node, agente
ou pipeline, e o exemplo do Gruk roda determinístico na CI.

### R3 — Templating de prompt e política de contexto

Entregas:

- Renderizador de template restrito, sem execução de código, com as entradas declaradas em
  `inputs`. Referência a entrada não declarada é erro de validação, não string vazia.
- Estratégias de contexto implementadas: `all`, `last_n`, `only_nodes`, `artifacts_only` e
  `summary`.
- `input_policy` do plano de execução passa a ser um caso da política de contexto, e não um campo
  paralelo.
- Persistência do prompt efetivo renderizado por tentativa, com hash do template e hash do
  resultado.

Critério de saída: um node cuja política é `only_nodes` recebe comprovadamente menos contexto que
um node `all` na mesma execução, e o teste falha se o template referenciar entrada não declarada.

### R4 — Novos tipos de node e pausa para decisão humana

Entregas:

- Node `tool`, executando comando declarado e capturando `exit_code`, `stdout`, `stderr` e
  duração como saída estruturada. Sem chamada de LLM.
- Node `router`, avaliando a expressão da fase R0 sobre o estado e escolhendo a saída nomeada.
- Node `human_approval`, com estado `waiting_approval` na máquina de estados, tabela
  `approvals_by_run`, evento `approval_required` e endpoint de retomada idempotente.
- Liberação do lease do worker ao pausar, com republicação de comando na retomada. Uma execução
  parada por dias não pode manter lease nem heartbeat.
- Registro de quem aprovou, quando, com qual decisão e qual edição de conteúdo.

Critério de saída: uma pipeline pausa aguardando aprovação, o worker é reiniciado, a aprovação é
enviada horas depois e a execução retoma do checkpoint sem repetir nodes concluídos.

### R5 — Fan-out dinâmico, subpipeline e orçamento aninhado

Entregas:

- Node `map`, instanciando uma execução por item da lista apontada em `over`, com `concurrency`
  configurável.
- Política de junção `all`, `any` e `first_failure`, com tratamento de falha por item.
- Node `subpipeline`, compilando outra versão publicada como subgrafo, com o próprio orçamento.
- `branch_key` propagado para a identidade da execução do node, conforme a seção 5.
- Fiscalização de orçamento por escopo, com `escalate_to_human` produzindo pausa em vez de falha.

Critério de saída: uma pipeline com três itens no `backlog` produz três ramos auditáveis
separadamente, um ramo pode falhar sem derrubar os outros, e o estouro de orçamento de um ramo não
consome o orçamento dos demais.

### R6 — Ferramentas, workspace e artefatos

Entregas:

- Registro de ferramentas com schema de entrada e saída, indicação de mutação do workspace e
  necessidade de aprovação.
- `allowed_tools` por agente, com negação por padrão.
- Workspace isolado por execução, descartável, sem rede por padrão e com caminhos editáveis
  declarados.
- Ferramentas mínimas: `fs.read_file`, `fs.write_file`, `fs.apply_patch`, `vcs.diff`,
  `stack.test`, `stack.verify` e `workspace.scaffold`.
- Armazenamento de artefatos fora do Cassandra, com referência, SHA-256, MIME type e tamanho no
  banco. Limite inline reduzido para 64 KiB.
- Auditoria de cada chamada de ferramenta ligada à tentativa que a originou.

Critério de saída: um agente sem `fs.write_file` no seu `allowed_tools` recebe erro auditado ao
tentar escrever, e um artefato maior que o limite inline é gravado no armazenamento externo sem
que a execução seja rejeitada.

### R7 — Perfis de stack e a pipeline do squad

Entregas:

- `StackProfile` versionado, contendo scaffold, comandos de instalação, verificação de tipos,
  lint, teste, build e execução, além de caminhos editáveis e proibidos.
- Dois perfis iniciais: `web_react_ts` e `mobile_expo_ts`.
- Documento de convenções por perfil, referenciado pelos prompts do Dev.
- Publicação da pipeline `implementa_tarefa` e da pipeline `squad_autonomo` como configuração.
- Conjunto de avaliação medindo taxa de conclusão, custo e aderência ao briefing.

Critério de saída: o YAML da seção 3 executa de ponta a ponta e entrega uma aplicação que
instala, passa na verificação de tipos, passa nos testes escritos pelo QA e constrói. Trocar
`web_react_ts` por `mobile_expo_ts` não altera código de plataforma nem prompts do Dev além do
documento de convenções.

## 5. Impacto no modelo de dados

Os campos abaixo devem entrar nas migrations da Fase 2 do plano de execução **mesmo sem uso
imediato**. Todos são baratos agora e exigem migração de dados depois.

| Tabela | Mudança | Fase que consome |
| --- | --- | --- |
| `node_versions_by_id` | `node_kind`, `inputs`, `context_policy`, `allowed_tools`, `tool_ref`, `expression`, `subpipeline_ref`. | R0, R4, R5 |
| `pipeline_versions_by_id` | `input_schema`, `state_channels`, `budget`, `stack_profile_ref`. | R0, R1, R7 |
| `node_attempts_by_run_bucket` | Clustering passa a `(execution_seq, branch_key, attempt_no, node_execution_id)`. | R5 |
| `node_attempts_by_run_bucket` | `template_hash`, `context_policy_applied`, `tool_calls_count`. | R3, R6 |
| `pipeline_run_by_id` | `waiting_since`, `pending_approval_id`, `workspace_ref`, `stack_profile_ref`. | R4, R6, R7 |
| `approvals_by_run` | Tabela nova: decisão, autor, momento, conteúdo editado e node de origem. | R4 |
| `tool_calls_by_attempt` | Tabela nova: ferramenta, entrada, saída, código de saída, duração e mutação. | R6 |
| `artifacts_by_run` | Tabela nova: nome, versão, referência externa, SHA-256, tamanho e produtor. | R6 |
| `stack_profile_versions_by_id` | Tabela nova, versionada como as demais definições. | R7 |

O `branch_key` é o item mais importante da lista. Sem ele na chave de clustering, a fase R5 exige
reescrever a partição de tentativas de todo o histórico existente. Com ele, o valor padrão é
`root` e nada muda até o primeiro `map`.

A máquina de estados da execução passa a ser:

```text
queued → running → completed
                 → failed
                 → waiting_approval → running
                 → cancelling → cancelled
```

## 6. Relação com o plano de execução

| Fase do plano de execução | Absorve |
| --- | --- |
| Fase 0 — Contratos e decisões | R0 integralmente. |
| Fase 2 — Cassandra e repositórios | Campos reservados da seção 5. |
| Fase 3 — LLMs, agentes e respostas | R2 e R3. |
| Fase 4 — Pipeline e LangGraph | R1 e R5. |
| Fase 5 — API, broker e worker | Retomada e liberação de lease de R4. |
| Fase 6 — Eventos, SSE e cancelamento | Evento `approval_required` de R4. |
| Fase 7 — Frontend React | Formulário por `input_schema` e tela de aprovação. |
| Fase 8 — Segurança | Permissões de ferramenta e isolamento de workspace de R6. |
| Fase 9 — Testes e operação | Conjunto de avaliação de R7. |

A seção 9 do plano de execução deve marcar o exemplo do Gruk como exemplo mínimo — node único, sem
ferramenta e sem estado próprio — e referenciar a seção 3 deste documento como contrato-alvo da
fábrica.

## 7. Decisões de projeto da pipeline final

Estas decisões não pertencem à plataforma, mas orientam o que a plataforma precisa suportar.

- **A stack é fixada pelo perfil, não escolhida pelo agente.** Um toolchain conhecido é o que
  permite à plataforma executar testes e interpretar o resultado.
- **TypeScript nos dois perfis.** Web com Vite, React e Vitest; mobile com Expo e Jest. A
  verificação de tipos passa a ser um gate objetivo adicional e praticamente gratuito.
- **O scaffold já compila e já passa em um teste trivial.** O agente preenche funcionalidades em
  vez de criar o projeto do zero, que é onde modelos pequenos falham mais.
- **O QA escreve os testes antes do Dev implementar.** Cada critério de aceite vira um teste que
  falha, e o gate do ciclo é `typecheck && lint && test`.
- **O Dev não escreve em `tests/` nem em arquivos de configuração.** Sem essa restrição, o
  comportamento observado é apagar o teste que falha.
- **Uma tarefa por vez, edição por patch com diff obrigatório.**
- **Julgamento por modelo apenas onde teste não alcança**, como aderência ao briefing e
  experiência de uso. Nunca como gate principal.

## 8. Fora deste plano

- Editor visual de pipelines.
- Escolha de linguagem pelos agentes.
- Merge e publicação automáticos.
- Execução de ferramentas sem workspace isolado.
- Substituição do gate objetivo de testes por julgamento de LLM.
