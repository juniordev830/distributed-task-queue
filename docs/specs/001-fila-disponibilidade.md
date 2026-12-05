# 001: disponibilidade operacional da fila local

Separar tarefas disponíveis agora de tarefas aguardando agenda ou retry,
sem publicar dados individuais no diagnóstico.

## Aceitação

- Expirar leases e TTLs com a mesma regra das consultas existentes.
  Separar tarefas que podem ser retiradas agora, tarefas agendadas
  e tarefas que vencerão antes de ficar disponíveis (após retry).
- Informar o primeiro horário agendado elegível, ou nulo quando não
  houver. Uma tarefa já disponível conta em `claimable`, não na agenda.
- Não reservar tarefas, gastar tentativas ou expor IDs, payloads,
  erros ou tokens. Manter JSON, métricas e APIs anteriores.
- Testar agendamento, fronteira exata, lease e retry com relógio fixo.
