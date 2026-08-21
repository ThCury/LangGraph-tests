# Pipelines Gruk

O exemplo possui duas pipelines equivalentes:

- `caveman_pipeline` usa `qwen3:8b` no Ollama;
- `caveman_anthropic_pipeline` usa `claude-haiku-4-5-20251001` na API da Anthropic e lê a chave
  pela referência `env://CLAUDE_API_KEY`.

Ambas reutilizam o agente Gruk, ignoram o conteúdo enviado pelo usuário e validam o mesmo JSON
Schema. A entrada original é auditada, mas o node envia à LLM somente os prompts versionados do
agente e um gatilho constante.

Resposta válida:

```json
{
  "sounds": ["UGA", "GRR", "HMM"]
}
```

As configurações estão em `code/config/llms`, `code/config/agents`, `code/config/nodes`,
`code/config/pipelines` e `code/config/schemas`.
