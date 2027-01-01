# Guia de validação — Distributed Task Queue

## Estado e abrangência

Fila Java 17 em memória e em processo único; o nome não implica distribuição entre servidores.

## Fontes para revisão

`pom.xml`, `src/main/java/dev/juniordev/TaskQueue.java` e `src/test/java/dev/juniordev/TaskQueueTest.java`.

## Comandos de verificação

`mvn -B test` com JDK 17.

Os testes automatizados devem ser revisados junto do código. Caso não tenham sido executados, registrar essa limitação no PR.

## Matriz de regressão

Verificar retentativas, exceções de worker, estado DEAD_LETTER, concorrência no enqueue e métricas que não contam tarefa já em execução como pendente.

Reproduzir o limite de registros com capacidade ativa 1 e histórico 2:
submeter e cancelar três IDs distintos, confirmar que o quarto é rejeitado
sem mudar os contadores, que IDs repetidos ainda retornam falso e que
`purgeTerminal(Duration.ZERO)` libera vagas. Com teto explícito de 1,
confirmar que um registro morto pode ser reprocessado sem alocar novo
registro. A validação não representa uma cota em bytes nem persistência.

## Próximo incremento fundamentado

Antes de distribuir a fila, projetar durabilidade, idempotência de consumidores e visibilidade/lease de tarefas.

## Critérios de contribuição

- [ ] Alteração atende comportamento verificável.
- [ ] Foi criada evidência de teste ou procedimento reproduzível.
- [ ] Nenhuma credencial ou dado pessoal foi versionado.
- [ ] O PR identifica claramente o que mudou e o que ainda falta.

## Validação adicional da versão 0.1.1

```bash
mvn -B -ntp clean package
java -cp target/distributed-task-queue-0.1.1.jar examples/QueueDemo.java
java -cp target/distributed-task-queue-0.1.1.jar examples/QueueBenchmark.java
```

O primeiro exemplo testa a biblioteca compilada a partir do JAR, sem broker
ou acesso à rede durante a execução. A CI compara dois JARs de builds limpos
no mesmo ambiente, além de executar a suíte. A segunda demonstração mede uma
fila fictícia em memória, com relógio fixo, handler vazio e uma rodada de
aquecimento antes de três medições por tamanho. Não use os tempos como
estimativa de produção.

Medições locais em 25/12/2026, JDK Temurin 17.0.21.1, Linux amd64, um
consumidor sequencial, JAR compilado diretamente por javac, capacidade
igual ao número de tarefas e histórico limitado a 100 entradas. Tempos em
milissegundos (mediana das três execuções):

| Tarefas | Submissão | Processamento e confirmação |
| ---: | ---: | ---: |
| 100 | 2,091 | 3,074 |
| 1.000 | 4,696 | 18,071 |
| 5.000 | 143,778 | 505,524 |

As medições não incluem aplicação consumidora real, rede, I/O ou operações
de persistência. A varredura linear dos registros torna lotes maiores
significativamente mais caros; não se deve inferir vazão distribuída.

## Falha e consistência do relógio

Os testes usam um relógio fictício que aceita uma única leitura por operação.
Submissão, reserva em lote, expiração, retry, cancelamento, confirmação, replay
e expurgo compartilham o instante com a auditoria; falha da primeira leitura
não altera a fila. Isso não simula falhas fatais da JVM nem persistência.

Regressão do worker: use relógio que falha uma vez, imediatamente após
o retorno normal do handler e antes do ACK. Confirme que a exceção é
propagada, o lease mantém a tentativa em andamento sem retry nem erro de
handler registrado, a mesma reserva não executa outro callback e o ACK
pode ser repetido com o token ainda válido. A expiração normal permanece
ativa; não se trata de garantia de execução exatamente uma vez.

Valide o snapshot operacional com um relógio que avança a cada leitura:
submissão de tarefa para dois segundos no futuro, consulta após um segundo
e nova consulta no limite de disponibilidade. Cada consulta deve ler o relógio
uma única vez, manter as estatísticas e readiness coerentes e não expor
payloads ou identificadores no JSON. Verifique também expiração de TTL e
timeout de lease, com retry agendado além do TTL.


Valide também o panorama de prazos de reserva: use duas tarefas fictícias
com leases limitados a três e dez segundos. No horizonte de três segundos,
uma deve aparecer dentro do horizonte e uma depois; ao atingir o primeiro
prazo, a varredura deve excluir a reserva expirada. Verifique horizonte
negativo (rejeitado antes da leitura do relógio), zero, horizonte máximo,
ausência de reservas e ausência de detalhes individuais na serialização.
