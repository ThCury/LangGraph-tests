# ADR 0006 — `partition_id` e autorização

## Status

Aceito para desenvolvimento; autenticação produtiva permanece uma integração obrigatória.

## Decisão

`partition_id` substitui o nome anterior `tenant_id` e identifica a fronteira lógica de dados.
Ele faz parte de toda chave de partição Cassandra e de todos os contratos de run.

O valor não será tratado como credencial. Em produção, um gateway/provedor OIDC autenticará o
solicitante e a API validará que a identidade pode acessar a partição antes de consultar ou
alterar dados. O Compose local pode operar com a partição `default` sem provedor externo.

## Consequências

- Consultas nunca varrem dados sem delimitar uma partição.
- Um header ou parâmetro informado pelo cliente não concede acesso por si só.
- Logs de auditoria registram identidade verificada e partição.
- Ambientes expostos precisam de autenticação, TLS e política de autorização antes do go-live.
