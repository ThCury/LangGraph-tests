# Como usar a plataforma

Manual prático. Para arquitetura e decisões, veja o [README](README.md) e
[`documentation/`](documentation/).

Duas regras que explicam tudo o resto:

1. **Um agente = um arquivo.** Em `code/config/agents/`. Ele traz a LLM, os prompts e o
   formato da resposta.
2. **Uma pipeline = um arquivo.** Em `code/config/pipelines/`. Ela traz os estados, quem
   roda em cada estado e para onde ir depois.

Não existe mais `llms/`, `nodes/` nem `schemas/`. Se sobrou algum desses diretórios, a API
recusa subir e diz o que fazer.

---

## 1. Subir

```powershell
Copy-Item .env.example .env
docker compose --env-file .env -f code/docker/compose.yaml up --build
```

Interface em http://localhost:3000. API em http://localhost:8000/docs.

No primeiro boot o download do `qwen3:8b` demora. Para não esperar, use as pipelines com
`provedor: fake` (seção 7).

---

## 2. Criar um agente

Crie `code/config/agents/meu-avaliador.yaml`:

```yaml
agente: meu_avaliador          # id usado nas pipelines
versao: 1
nome: Meu avaliador
descricao: Diz se o texto recebido está bom.

llm:
  provedor: anthropic          # anthropic | ollama | fake
  modelo: claude-haiku-4-5-20251001
  credencial: env://CLAUDE_API_KEY
  temperatura: 0.2
  tokens_maximos: 400
  timeout_segundos: 60

instrucoes: |                  # o prompt de sistema
  Você avalia textos com rigor.
  Recuse se faltar qualquer requisito.

instrucoes_extra:              # prompts adicionais, opcional
  - Retorne somente JSON.

saida:                         # o formato da resposta (vira JSON Schema)
  aprovado: booleano
  motivo: texto

tentativas:
  maximo: 2
  repetir_em: [json_invalido, schema_invalido]
```

Pronto. Esse é o arquivo inteiro.

**A chave de API nunca vai no YAML.** Use `credencial: env://NOME_DA_VARIAVEL` e ponha o
valor no `.env`. Se você escrever o segredo direto, a API recusa subir.

### Provedores

| `provedor` | Quando usar | Campos |
|---|---|---|
| `anthropic` | Claude | `modelo`, `credencial: env://CLAUDE_API_KEY` |
| `ollama` | modelo local | `modelo`, `endpoint: http://ollama:11434` |
| `fake` | teste sem gastar nada | `modelo`, `parametros.responses: [...]` |

### O bloco `saida:`

Três formas, da mais simples para a mais poderosa.

**Simples** — o valor é o tipo, e todo campo é obrigatório:

```yaml
saida:
  aprovado: booleano
  motivo: texto
```

Tipos: `texto`, `numero`, `inteiro`, `booleano`, `objeto`, `lista`.

**Com restrições** — o valor é um mapa:

```yaml
saida:
  titulo: {tipo: texto, min_tamanho: 3, max_tamanho: 80}
  nota:   {tipo: inteiro, min_valor: 0, max_valor: 10}
  observacao: {tipo: texto, opcional: true}
  sons:
    tipo: lista
    de: texto
    valores: [UGA, GRR, HMM]     # lista fechada de valores permitidos
    min_itens: 3
    max_itens: 6
  produto:
    tipo: objeto
    campos:
      titulo: texto
      itens: {tipo: lista, de: texto, min_itens: 1}
```

Cada restrição vale para um tipo só: `min_itens`/`max_itens` para lista,
`min_tamanho`/`max_tamanho` para texto, `min_valor`/`max_valor` para número. Se você
trocar, a mensagem de erro sugere a certa.

**JSON Schema cru** — quando o resto não cobre:

```yaml
saida_json_schema:
  type: object
  additionalProperties: false
  properties:
    qualquer_coisa: {type: string}
  required: [qualquer_coisa]
```

---

## 3. Montar uma pipeline com estados

Uma pipeline é uma máquina de estados. Cada estado tem um nome, um tipo e para onde ir.

```
inicial ─→ monta_produto ─→ avalia_produto ─→ decide ─┬─ aprovado (fim)
                 ▲                                    │
                 └────────── recusado ────────────────┘
                        (até 3 voltas, depois: recusado)
```

O arquivo que faz exatamente isso está em
[`code/config/pipelines/monta-produto.yaml`](code/config/pipelines/monta-produto.yaml):

```yaml
pipeline: monta_produto
versao: 1
nome: Montagem e avaliação de produto

# O formulário da interface é gerado daqui.
entrada:
  campos:
    briefing: {tipo: texto, min_tamanho: 20}

# CANAIS DE ESTADO: os dados que os estados trocam entre si.
estado:
  produto: {tipo: objeto, reducer: substitui}
  parecer: {tipo: objeto, reducer: substitui}
  decisao: {tipo: objeto, reducer: substitui}

orcamento:
  duracao_maxima_segundos: 300
  tokens_maximos: 20000
  passos_maximos: 30        # disjuntor de segurança, não regra de negócio

inicial: monta_produto

estados:
  - estado: monta_produto
    tipo: agente
    agente: montador_de_produto@1
    le: [entrada, parecer]   # o que este estado vê
    escreve: produto         # onde a resposta é guardada
    visitas_maximas: 3
    ao_exceder_visitas:
      ir_para: recusado
      porque: Não convergiu em três tentativas.
    vai_para: avalia_produto

  - estado: avalia_produto
    tipo: agente
    agente: avaliador_de_produto@1
    le: [entrada, produto]
    escreve: parecer
    vai_para: decide

  - estado: decide
    tipo: verificacao        # sem LLM, custo zero
    expressao: "parecer.aprovado == true"
    escreve: decisao
    saidas:
      verdadeiro: {ir_para: aprovado}
      falso: {ir_para: monta_produto}   # a volta

  - estado: aprovado
    tipo: final
    desfecho: aprovado
    mensagem: Produto aprovado pelo avaliador.

  - estado: recusado
    tipo: final
    desfecho: recusado
```

### Os canais de estado (o bloco `estado:`)

Um canal é uma caixa nomeada onde os estados guardam dados. Quem escreve declara
`escreve:`, quem lê declara `le:`.

O `reducer` decide o que acontece quando o mesmo canal é escrito de novo:

| `reducer` | Tipo | O que faz |
|---|---|---|
| `substitui` | qualquer | o valor novo troca o antigo (padrão) |
| `acumula` | `lista` | acrescenta ao fim da lista |
| `mescla` | `objeto` | junta as chaves |
| `soma` | `numero`/`inteiro` | soma |
| `maximo` | `numero`/`inteiro` | mantém o maior |

**Por que `le:` importa.** Sem ele, cada estado recebe o histórico inteiro de mensagens —
então numa volta de ciclo o prompt cresce, e na terceira volta você estoura a janela do
modelo e o orçamento de tokens. Com `le:`, o estado recebe **apenas** os canais que pediu,
e o tamanho do prompt para de depender do número de voltas.

Para um canal `acumula` que cresce, limite a leitura:

```yaml
le: [entrada, criticas:ultimos_2]     # só as duas últimas críticas
```

### As transições (`vai_para:` e `saidas:`)

Destino único:

```yaml
vai_para: proximo_estado
```

Com condição — a primeira que casar ganha, e `senao` é o resto:

```yaml
vai_para:
  - se: "parecer.aprovado == true"
    para: aprovado
  - se: "parecer.nota < 3"
    para: recusado
  - senao: revisar
```

Atalho de um estado `verificacao`:

```yaml
saidas:
  verdadeiro: {ir_para: aprovado}
  falso: {ir_para: recusado}
```

### O que pode ir numa expressão

Operadores: `==`, `!=`, `>`, `>=`, `<`, `<=`, `in`, `not in`, `and`, `or`, `not`, parênteses.

Do que você pode falar:

| Raiz | É |
|---|---|
| qualquer canal que você declarou | `produto.titulo`, `parecer.aprovado` |
| `entrada` | o que o usuário enviou |
| `resposta` | resposta de um estado: `resposta.avalia_produto.motivo` |
| `visitas` | quantas vezes um estado rodou: `visitas.monta_produto >= 2` |
| `uso` | tokens: `uso.total_tokens > 5000` |

Extras: `.length` (ou `.tamanho`) dá o tamanho de lista/texto, e `itens[0]` acessa por
índice.

```yaml
expressao: "parecer.aprovado == true and produto.itens.length >= 3"
```

Não há chamada de função, aritmética nem acesso a nada fora dessas raízes — a expressão é
verificada quando a API sobe, então um erro de sintaxe nunca chega à execução.

Se um campo não existir, a comparação vale **falso** em vez de explodir, e o caminho que
faltou fica registrado na auditoria.

### Limite de tentativas: três coisas diferentes

| Onde | O quê |
|---|---|
| `tentativas.maximo` (no agente) | repergunta à mesma LLM quando o JSON vem inválido |
| `visitas_maximas` (no estado) | quantas vezes a máquina entra naquele estado — **é isto que limita um ciclo** |
| `orcamento.passos_maximos` | disjuntor global; se disparar, a execução falha |

`visitas_maximas` exige `ao_exceder_visitas`. Esgotar o limite leva ao estado que você
nomeou, e a execução termina **concluída com desfecho `recusado`** — não como erro. É a
diferença entre "o produto não foi aprovado" e "a plataforma quebrou".

---

## 4. Os quatro tipos de estado

| `tipo` | Chama LLM? | Para quê | Campos próprios |
|---|---|---|---|
| `agente` | sim | pensar, escrever, avaliar | `agente`, `le`, `escreve`, `llm` (override) |
| `verificacao` | **não** | decidir por regra, sem gastar token | `expressao`, `escreve` |
| `final` | não | terminar com um desfecho nomeado | `desfecho`, `mensagem` |
| `aprovacao_humana` | não | pausar e esperar uma pessoa | *(ainda não implementado)* |

Prefira `verificacao` a um agente quando a decisão é uma regra. Ela aparece na linha do
tempo como qualquer outro estado, com duração e resultado auditáveis, e custa zero token.

### Usar o mesmo agente com outra LLM

O estado pode sobrescrever o bloco `llm:` do agente — assim o prompt não é duplicado:

```yaml
- estado: gruk_fala
  tipo: agente
  agente: gruk@2
  llm:
    provedor: anthropic
    modelo: claude-haiku-4-5-20251001
    credencial: env://CLAUDE_API_KEY
```

É o que [`caveman-anthropic.yaml`](code/config/pipelines/caveman-anthropic.yaml) faz.

---

## 5. Rodar e acompanhar

Pela interface: http://localhost:3000, escolha a pipeline, preencha e execute.

Pela API:

```powershell
$corpo = @{
  partition_id = "default"
  pipeline_id  = "monta_produto"
  pipeline_version = 1
  input = @{ briefing = "Quero um seguro de vida simples para autonomos" }
} | ConvertTo-Json

$run = Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/runs `
  -Headers @{ "Idempotency-Key" = [guid]::NewGuid().ToString() } `
  -ContentType "application/json" -Body $corpo

$run.pipeline_run_id
```

Consultar:

```powershell
Invoke-RestMethod "http://localhost:8000/api/runs/$($run.pipeline_run_id)?partition_id=default"
Invoke-RestMethod "http://localhost:8000/api/runs/$($run.pipeline_run_id)/nodes?partition_id=default"
```

`Idempotency-Key` é obrigatório: repetir a mesma chave devolve a mesma execução, não uma
nova. É o que torna seguro tentar de novo quando a rede falha.

---

## 6. Testar sem gastar nada

Use `provedor: fake` com respostas fixas:

```yaml
llm:
  provedor: fake
  modelo: fake-1
  parametros:
    responses:
      - '{"aprovado":false,"motivo":"faltou publico-alvo"}'
      - '{"aprovado":true,"motivo":"ok"}'
    input_tokens: 10
    output_tokens: 5
```

Cada execução consome a próxima resposta da lista — dá para exercitar recusa e aprovação
na mesma pipeline, e o resultado é determinístico.

A suíte:

```bash
cd code/backend && python -m pytest
```

---

## 7. Mudei um YAML e a API não sobe

**Definição publicada é imutável.** A plataforma calcula um checksum de cada agente e
pipeline; se você editar um que já foi publicado, o checksum muda, e o arranque para com
uma mensagem parecida com:

```
A versão imutável agent gruk@2 já existe com outro checksum
```

Isso é proteção, não bug: uma execução antiga tem de continuar significando a mesma coisa.
Você tem três saídas.

**Suba a versão** (o certo para algo que já rodou em produção):

```yaml
agente: gruk
versao: 3        # era 2
```

E aponte as pipelines para `gruk@3`.

**Limpe o banco** (o certo enquanto você está experimentando):

```bash
docker compose -f code/docker/compose.yaml exec cassandra cqlsh -e "DROP KEYSPACE agent_platform;"
docker compose -f code/docker/compose.yaml up cassandra-migrate
docker compose -f code/docker/compose.yaml restart api worker
```

**Desligue o seed** enquanto edita muito:

```env
SEED_CATALOG_ON_STARTUP=false
```

---

## 8. Erros comuns

| Mensagem | O que aconteceu | Correção |
|---|---|---|
| `diretório do formato antigo ainda existe` | sobrou `llms/`, `nodes/` ou `schemas/` | apague o diretório |
| `agente 'x@1' não encontrado` | a pipeline aponta para um agente que não existe | confira o `agente:` e a `versao:` do arquivo em `agents/` |
| `canal 'produto' não foi declarado` | `le:`/`escreve:` usa um canal ausente | declare no bloco `estado:` |
| `declara visitas_maximas sem ao_exceder_visitas` | ciclo sem saída nomeada | adicione `ao_exceder_visitas: {ir_para: ...}` |
| `Expressão referencia X, que não existe` | raiz inválida numa expressão | use um canal, `entrada`, `resposta`, `visitas` ou `uso` |
| `chamada de função não é permitida` | usou `len(...)` numa expressão | use `.length` |
| `parameters da LLM não podem conter segredo` | chave de API no YAML | use `credencial: env://...` |
| `já existe com outro checksum` | editou definição publicada | seção 7 |
| `Execução salva como queued, mas o broker está indisponível` | RabbitMQ fora | suba o RabbitMQ e repita com a **mesma** `Idempotency-Key` |
| execução fica em `queued` e não anda | worker não está rodando | `docker compose ps worker` e veja os logs |
| `Expressão referencia campo ausente` | a verificação apontou para um campo que o agente não devolveu | confira o `saida:` do agente e o caminho da expressão |

---

## 9. Referência rápida

**Agente** (`code/config/agents/*.yaml`)

| Campo | Obrigatório | O quê |
|---|---|---|
| `agente`, `versao` | sim | identidade |
| `nome`, `descricao` | não | exibição |
| `llm` | sim | `provedor`, `modelo`, `credencial`, `temperatura`, `tokens_maximos`, `timeout_segundos`, `parametros` |
| `instrucoes` | sim | prompt de sistema |
| `instrucoes_extra` | não | prompts adicionais |
| `saida` / `saida_json_schema` | um dos dois | formato da resposta |
| `tentativas` | não | `maximo`, `repetir_em` |

**Pipeline** (`code/config/pipelines/*.yaml`)

| Campo | Obrigatório | O quê |
|---|---|---|
| `pipeline`, `versao` | sim | identidade |
| `nome`, `descricao` | não | exibição |
| `entrada.campos` | não | schema do formulário |
| `estado` | não | canais e seus reducers |
| `orcamento` | não | `duracao_maxima_segundos`, `tokens_maximos`, `passos_maximos` |
| `inicial` | não | estado inicial (padrão: o primeiro) |
| `estados` | sim | a máquina de estados |

**Estado** (item de `estados`)

| Campo | Vale para | O quê |
|---|---|---|
| `estado`, `tipo` | todos | nome e tipo |
| `agente` | `agente` | `nome@versao` |
| `llm` | `agente` | sobrescreve a LLM do agente |
| `le`, `escreve` | `agente`, `verificacao` | canais lidos e canal escrito |
| `contexto`, `gatilho_fixo` | `agente` | prompt extra do estado, mensagem fixa |
| `ignora_entrada_do_usuario` | `agente` | não envia a entrada ao modelo |
| `timeout_segundos` | `agente` | limite da chamada |
| `expressao` | `verificacao` | o predicado |
| `desfecho`, `mensagem` | `final` | resultado nomeado |
| `visitas_maximas`, `ao_exceder_visitas` | `agente`, `verificacao` | limite de voltas |
| `vai_para`, `saidas` | menos `final` | transições |
