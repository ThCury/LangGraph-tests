# Pipelines Gruk

O exemplo possui duas pipelines equivalentes:

- `caveman_pipeline` usa `qwen3:8b` no Ollama;
- `caveman_anthropic_pipeline` usa `claude-haiku-4-5-20251001` na API da Anthropic e lê a chave
  pela referência `env://CLAUDE_API_KEY`.

Ambas reutilizam o agente Gruk — a versão Anthropic sobrescreve apenas o bloco `llm:` no
estado —, ignoram o conteúdo enviado pelo usuário e validam o mesmo JSON Schema. A entrada original é auditada, mas o node envia à LLM somente os prompts versionados do
agente e um gatilho constante.

Resposta válida:

```json
{
  "sounds": ["UGA", "GRR", "HMM"]
}
```

As configurações estão em dois arquivos por pipeline:

- o agente, com a sua LLM e o schema de saída, em `code/config/agents/gruk.yaml`;
- as pipelines, com os seus estados, em `code/config/pipelines/caveman.yaml` e
  `code/config/pipelines/caveman-anthropic.yaml`.

Veja o [INSTRUCTIONS.md](../../INSTRUCTIONS.md) para o formato.
