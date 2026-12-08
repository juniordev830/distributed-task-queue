# Prazo informado pelo lease inicial

`claim()` e `claimBatch()` informam o mais cedo entre o fim do período de
visibilidade e o TTL da tarefa. Assim o trabalhador não recebe um prazo
posterior ao instante em que o token deixa de valer.

- Sem TTL, ou com TTL mais distante, vale o prazo de visibilidade.
- Tarefas atrasadas usam o TTL restante, não um novo TTL na reserva.
- A confirmação é aceita antes do vencimento e recusada no instante de
  vencimento. A classificação como expiração por TTL permanece igual.
- Não há mudança nas tentativas, prioridade nem execução do handler.
