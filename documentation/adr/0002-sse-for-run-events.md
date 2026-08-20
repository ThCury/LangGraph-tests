# ADR 0002 — SSE para eventos de execução

## Status

Aceito.

## Decisão

Eventos serão persistidos no Cassandra antes da transmissão. A API entregará eventos ao React por
SSE, com heartbeat e retomada por `Last-Event-ID`. Comandos, inclusive cancelamento, continuarão em
REST.

## Consequências

- O proxy deverá desabilitar buffering para a rota de eventos.
- O cursor conterá bucket, sequência e identificador do evento.
- Uma reconexão relerá eventos persistidos antes de acompanhar os novos.
