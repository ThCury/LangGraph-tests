# Segurança

## Antes de expor o ambiente

- Troque credenciais de RabbitMQ, Cassandra e Grafana; não use defaults do `.env.example`.
- Não exponha portas 9042, 5672, 11434, 9090 ou 3001 diretamente à internet.
- Termine TLS em um gateway confiável e use TLS também nas conexões internas de produção.
- Integre a API a OIDC/OAuth2 e derive `requested_by` da identidade verificada, nunca de um header
  aceito diretamente da internet.
- Autorize cada chamada para o `partition_id` solicitado. O campo sozinho não é controle de
  acesso.
- Use um secret manager. Cassandra guarda apenas `credential_ref`, nunca o segredo.

O Compose é um ambiente de desenvolvimento e não implementa sozinho uma fronteira de segurança
produtiva.

## Dados sensíveis

Prompts e respostas podem conter PII ou segredo. Antes de produção, defina:

- campos mascarados antes de logar;
- quem pode ver prompt/resposta brutos;
- criptografia em trânsito e em repouso;
- TTL por tipo de dado e obrigações legais de retenção/exclusão;
- limite inline e armazenamento externo aprovado para payloads grandes;
- trilha de auditoria de leitura, execução, cancelamento e publicação.

Configurações publicadas e snapshots não recebem TTL automático. Eventos, detalhes e checkpoints
podem usar retenção configurável, desde que a política preserve a auditoria exigida.

## Resposta a incidente

1. Isole o gateway sem apagar volumes ou logs.
2. Revogue/rotacione credenciais e tokens comprometidos.
3. Preserve eventos, correlation IDs, snapshots e hashes em armazenamento somente leitura.
4. Determine os `partition_id` e intervalos afetados.
5. Restaure serviços somente apó corrigir a causa e validar migrações/imagens.
6. Registre decisões e notificações conforme a política da organização.
