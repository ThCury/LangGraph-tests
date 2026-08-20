# ADR 0004 — Snapshot imutável por execução

## Status

Aceito.

## Decisão

Cada run armazenará um snapshot das versões de pipeline, nodes, agentes, prompts, schemas e LLMs.
Segredos serão representados apenas por referências.

## Consequências

- Publicações novas não alteram runs ativas ou históricas.
- Checkpoints incluem uma versão de schema de estado.
- Retomada exige código compatível ou migração explícita do checkpoint.
