# Falhas e recuperação

## Cassandra indisponível

Sintomas: readiness `cassandra=false`, API 503, worker sem conseguir persistir evento/tentativa.

```powershell
docker compose --env-file .env -f code/docker/compose.yaml ps cassandra cassandra-migrate
docker compose --env-file .env -f code/docker/compose.yaml `
  logs --tail 300 cassandra cassandra-migrate
docker compose --env-file .env -f code/docker/compose.yaml exec cassandra nodetool status
docker compose --env-file .env -f code/docker/compose.yaml `
  exec cassandra cqlsh -e "DESCRIBE KEYSPACES"
```

Não force uma run a `completed` manualmente. Recupere o banco e reinicie o worker; lease,
fence token e checkpoint devem impedir um escritor antigo de alterar a projeção atual.

## RabbitMQ indisponível

Uma run já persistida pode permanecer `queued`. Reenvie o mesmo POST com a mesma
`Idempotency-Key` para obter/republicar a mesma run; não crie outra chave como primeira ação.

```powershell
docker compose --env-file .env -f code/docker/compose.yaml `
  logs --tail 300 rabbitmq api worker
docker compose --env-file .env -f code/docker/compose.yaml `
  exec rabbitmq rabbitmq-diagnostics -q ping
docker compose --env-file .env -f code/docker/compose.yaml restart rabbitmq worker
```

Inspecione a dead-letter queue antes de reprocessar. Mensagens devem ser tratadas pelo
`pipeline_run_id`, nunca como uma autorização para criar outra execução.

## Worker interrompido

O novo worker só assume depois do lease expirar e recebe um fence token maior. Verifique o último
checkpoint e os eventos antes de qualquer intervenção manual.

```powershell
docker compose --env-file .env -f code/docker/compose.yaml logs --tail 300 worker
docker compose --env-file .env -f code/docker/compose.yaml restart worker
```

Se uma run não avançar apó o tempo do lease, preserve logs e as linhas de `pipeline_run_by_id`,
`run_lease_by_id`, `graph_checkpoints_by_run` e `events_by_run_bucket` para diagnóstico.

## Ollama/modelo indisponível

```powershell
docker compose --env-file .env -f code/docker/compose.yaml exec ollama ollama list
docker compose --env-file .env -f code/docker/compose.yaml run --rm ollama-init
docker compose --env-file .env -f code/docker/compose.yaml `
  logs --tail 300 ollama ollama-init worker
```

Confirme se `ollama-init` concluiu o download de todos os modelos declarados no catálogo. Erro
404 significa normalmente que o
modelo ainda não foi baixado. Um timeout gera uma tentativa auditável; aumentar timeout sem medir
memória/CPU pode apenas esconder falta de recurso.

## SSE desconectado

A queda do stream não interrompe a run. O frontend reconecta enviando o cursor persistido. Em
proxy reverso, desabilite buffering e preserve `Last-Event-ID`.

```powershell
curl.exe -N -H "Last-Event-ID: 0:12:UUID" `
  "http://localhost:8000/api/runs/RUN_ID/events?partition_id=default"
```

## Run presa em cancelling

Cancelamento é cooperativo. Aguarde pelo menos o timeout do node e o intervalo de heartbeat do
worker. A chamada externa pode continuar no provider, mas sua resposta deve ser descartada. Não
apague a tentativa: tokens e duração continuam sendo evidência de auditoria.
