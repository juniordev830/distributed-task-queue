# Respeitar interrupção cooperativa do worker

- Se o handler lançar InterruptedException, a tarefa iniciada segue a mesma
  política de falha (retry/dead letter/expiração). O worker restaura a flag de
  interrupção do thread que executou o handler.
- drain encerra o lote antes de reservar outro trabalho se o thread estiver
  interrompido, inclusive se já começar assim. As tentativas concluídas
  continuam no resultado; tarefas não reservadas permanecem prontas.
- Não cancela código em execução nem altera o executor, lease ou contrato de
  retry. Outra execução sem interrupção pode continuar a processar a fila.
