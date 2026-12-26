# Prazo informado pelo lease inicial

`claim()` e `claimBatch()` informam o mais cedo entre o fim do período de
visibilidade e o TTL da tarefa. Assim o trabalhador não recebe um prazo
posterior ao instante em que o token deixa de valer.

- Sem TTL, ou com TTL mais distante, vale o prazo de visibilidade.
- Tarefas atrasadas usam o TTL restante, não um novo TTL na reserva.
- A confirmação é aceita antes do vencimento e recusada no instante de
  vencimento. A classificação como expiração por TTL permanece igual.
- Não há mudança nas tentativas, prioridade nem execução do handler.

## Ajustes do relógio

O maior instante observado pela instância é mantido sob o monitor da fila.
Se o relógio voltar após um worker observar a expiração, o token permanece
inválido: um ACK tardio não transforma a tarefa em concluída. Uma tarefa já
disponível também não precisa esperar novamente após o ajuste para trás;
os eventos mantêm instantes não decrescentes. Esse comportamento não
compensa saltos para frente, nem garante progresso temporal enquanto o
relógio de parede estiver abaixo do maior instante observado.
