# ADR 0005 — Idempotência, leases e cancelamento cooperativo

## Status

Aceito.

## Decisão

`POST /runs` exige `Idempotency-Key`. A chave e o hash canônico da requisição reservam um
`pipeline_run_id`; a mesma chave com o mesmo hash retorna a run existente, enquanto payload
diferente retorna conflito.

Um worker precisa adquirir lease via LWT antes de executar. Cada tomada de lease incrementa um
fence token. Eventos, checkpoints e projeções só podem avançar quando o fence token ainda é o
vigente. IDs de tentativa são UUIDv5 de run, node, visita e tentativa.

Cancelamento é idempotente e cooperativo. O status muda para `cancelling`; o worker verifica o
sinal antes, durante e depois da chamada externa. Se o provider não puder ser interrompido, a
resposta tardia não entra no estado da pipeline, mas sua tentativa continua auditável quando os
metadados estiverem disponíveis.

## Consequências

- Números sequenciais podem conter lacunas, mas nunca retrocedem.
- Redelivery pode repetir transporte, não efeitos confirmados.
- Cassandra counters não são usados para tokens.
- Lease expirado não autoriza um worker antigo a finalizar a run.
- Timeout/cancelamento não prometem encerrar imediatamente um processo remoto do provider.
