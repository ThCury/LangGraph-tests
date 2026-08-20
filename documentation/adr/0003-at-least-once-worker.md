# ADR 0003 — Worker com entrega pelo menos uma vez

## Status

Aceito.

## Decisão

RabbitMQ entregará comandos de execução pelo menos uma vez. O worker usará IDs idempotentes,
checkpoints, lease e fence token para impedir repetição de efeitos já confirmados.

## Consequências

- “Exactly once” não será prometido.
- Redelivery não poderá duplicar tokens ou tentativas persistidas.
- Falhas definitivas serão direcionadas para uma dead-letter queue.
