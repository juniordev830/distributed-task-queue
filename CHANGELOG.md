# Histórico de mudanças

## Não lançado

- Acrescenta resumo de prazos de leases ativos por horizonte inclusivo, com JSON agregado e próximo prazo, sem identificação das tarefas.

- Impede reserva e execução por `processOne` quando a thread já está interrompida; retorna `NO_JOB` e preserva a flag.

- Impede a reserva de tarefas por um chamador de execução paralela já interrompido.

- Adiciona snapshot operacional agregado e JSON, com estatísticas e disponibilidade no mesmo instante observado.

- Propaga falha de infraestrutura durante a confirmação de um callback concluído, sem registrá-la como falha do handler nem reagendar imediatamente a tarefa. A recuperação pelo lease continua aplicável.

- Evita executar o mesmo callback duas vezes pelo adaptador com o mesmo lease, inclusive com chamadas concorrentes; novas reservas após retry continuam disponíveis.

- Limita e higieniza o diagnóstico retornado pelo worker com a mesma regra da fila, evitando separadores de linha e corte inválido de pares Unicode.

## 0.1.1

- Impede que o relógio da fila confiável retroceda após observar um instante.
  Leases observados como vencidos não voltam a aceitar ACK, e agendamentos
  disponíveis não retornam ao passado com um ajuste do relógio.

- Limita registros ativos e terminais da fila confiável sem descartar IDs
  silenciosamente; rejeita novos IDs no teto e permite liberar registros
  por retenção explícita.

- Valida os dados imutáveis de uma reserva antes de invocar o callback do
  worker. Um lease reconstruído com payload ou tentativa divergente é
  recusado sem reconhecer a tarefa original; extensões legítimas continuam
  funcionando.
- Reduz o risco de fórmulas em planilhas exportadas: reconhece marcadores
  após espaços e BOM e variantes de largura inteira, tanto em linhas de
  tarefas quanto em eventos.
- Acrescenta testes de regressão, exemplo de consumidor versionado e
  verificação de embalagem JAR reproduzível na CI.

## 0.1.0

- Fila local original e API confiável: capacidade, prioridade, agendamento,
  TTL, leases, retries, relatórios de diagnóstico e processamento de callbacks.
- Estado volátil em processo único; não é um broker distribuído.
