# ADR 0001 — Cassandra como fonte de verdade

## Status

Aceito.

## Decisão

Configurações versionadas, snapshots, runs, tentativas, checkpoints e eventos serão persistidos no
Cassandra. As tabelas serão orientadas às consultas e usarão `partition_id` nas chaves.

RabbitMQ transportará comandos, mas não será usado para reconstruir o estado de negócio.

## Consequências

- Projeções serão desnormalizadas e atualizadas de forma idempotente.
- Não serão usados joins, `ALLOW FILTERING` ou counters para tokens.
- Um reconciliador republicará runs enfileiradas quando necessário.
