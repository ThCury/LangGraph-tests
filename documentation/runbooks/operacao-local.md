# Operação local

## Primeira inicialização

```powershell
Copy-Item .env.example .env
docker compose config --quiet
docker compose up --build
```

O `cassandra-migrate` espera o banco ficar saudável, aplica CQL por checksum e termina. O
`ollama-init` lê o catálogo YAML e baixa exatamente todos os modelos Ollama publicados; o
worker só inicia depois disso. Para trocar de modelo, publique uma nova versão em `config/llms`,
em vez de alterar uma variável que possa divergir do snapshot.

Verificação:

```powershell
docker compose ps
Invoke-RestMethod http://localhost:8000/health/live
Invoke-RestMethod http://localhost:8000/health/ready
Invoke-RestMethod "http://localhost:8000/api/pipelines?partition_id=default"
```

Todos os horários persistidos são UTC. O React converte para o fuso do navegador.

## Logs e métricas

```powershell
docker compose logs -f api worker
docker compose logs --tail 200 cassandra rabbitmq ollama
Invoke-WebRequest http://localhost:8000/metrics
```

Use `pipeline_run_id`, `node_execution_id` e o correlation ID para acompanhar uma mesma chamada.
Nunca cole logs de prompts/respostas em canais não autorizados.

## Migrações

Migrations aplicadas são imutáveis. Para alterar schema, crie o próximo arquivo numerado em
`backend/migrations`; não edite um checksum já aplicado.

```powershell
docker compose run --rm cassandra-migrate
```

Faça backup antes de uma migration em produção. Backend e worker devem usar uma versão de
aplicação compatível com o schema durante o rollout.

## Atualização

```powershell
docker compose build api worker frontend cassandra-migrate
docker compose up -d cassandra rabbitmq ollama
docker compose run --rm cassandra-migrate
docker compose up -d api worker frontend
docker compose ps
```

Não remova volumes durante uma atualização. Em produção, fixe imagens por digest, revise
changelogs e use rollout gradual.

## Encerramento

`docker compose down` preserva volumes. `docker compose down -v` apaga banco, filas e modelos e
só deve ser usado conscientemente em um ambiente descartável.
