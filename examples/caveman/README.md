# Pipeline Gruk

O exemplo usa `qwen3:8b` no Ollama e ignora o conteúdo enviado pelo usuário. A entrada original é
auditada, mas o node envia à LLM somente os prompts versionados do agente e um gatilho constante.

Resposta válida:

```json
{
  "sounds": ["UGA", "GRR", "HMM"]
}
```

As configurações estão em `config/llms`, `config/agents`, `config/nodes`, `config/pipelines` e
`config/schemas`.
