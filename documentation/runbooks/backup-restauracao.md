# Backup e restauração do Cassandra

O volume Docker não substitui uma política de backup. Em produção, use snapshots coordenados,
armazenamento externo, criptografia, retenção e testes periódicos de restauração.

## Snapshot lógico do ambiente local

Pause novas execuções e espere os workers terminarem ou cancele-as com segurança. Depois:

```powershell
$tag = "agent-platform-$(Get-Date -Format yyyyMMdd-HHmmss)"
docker compose --env-file .env -f code/docker/compose.yaml `
  exec cassandra nodetool flush agent_platform
docker compose --env-file .env -f code/docker/compose.yaml `
  exec cassandra nodetool snapshot -t $tag agent_platform
docker compose --env-file .env -f code/docker/compose.yaml exec cassandra nodetool listsnapshots
```

Copie os arquivos do snapshot para armazenamento fora do volume, registrando tag, versão das
migrations, imagens da aplicação e checksums. Um snapshot deixado somente no mesmo volume será
perdido junto com ele.

## Restauração

1. Crie um cluster de destino compatível e aplique somente o schema exigido.
2. Pare API e workers de destino para impedir escrita concorrente.
3. Restaure SSTables com a ferramenta e o procedimento compatíveis com a versão do Cassandra.
4. Execute `nodetool refresh`/procedimento oficial da distribuição.
5. Valide contagens, checksums amostrados, runs, tentativas, eventos e ponteiros publicados.
6. Inicie primeiro a API em modo de leitura; libere workers somente apó a validação.

Nunca teste restauração sobre o único cluster que contém os dados originais. A recuperação
de RabbitMQ não substitui Cassandra: o broker transporta comandos, enquanto o banco é a fonte de
verdade.
