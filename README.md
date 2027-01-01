# Distributed Task Queue

**Navegação** · [Estado](#estado) · [Como executar e testar](#como-executar-e-testar) · [Concorrência e comportamento](#concorrência-e-comportamento) · [Código e estudo](docs/ENGENHARIA_REVERSA.md)

Fila de tarefas em Java 17 com política de tentativas, estados `SUCCESS`, `RETRYING` e `DEAD_LETTER` e validação de entradas. **MVP em memória e em processo único**: ainda não implementa distribuição entre serviços.

## Estado

**MVP funcional / projeto inicial de portfólio.** Implementa o núcleo descrito abaixo, mas não é produto pronto para produção.

<!-- mapa-arquitetura: referencia-2026-12-17 -->
## Mapa de arquitetura

```mermaid
flowchart TD
    subgraph MAPA["Fluxo do projeto"]
        subgraph APP["Aplicação Java consumidora"]
            caller("Código chamador<br/>submete e consulta")
            handler("Callback do chamador<br/>executa a tarefa")
        end
        subgraph API["Biblioteca · APIs independentes"]
            legacy("Fila original<br/>TaskQueue.java")
            queue("Fila confiável · tempo não regressivo<br/>ReliableTaskQueue.java")
            worker("Adaptador de execução · guarda pré-reserva e despacho<br/>TaskQueueWorker.java")
            reports("Exportação de consultas · snapshot e prazos de leases<br/>TaskQueueReports.java")
        end
        subgraph MEM["Estado em memória · mesmo processo"]
            basic("Prontas e falhas<br/>filas do módulo original")
            reliable("Tarefas ativas e terminais limitadas<br/>reservas e histórico circular")
        end
        caller -->|"usa a API original"| legacy
        caller -->|"submete, agenda e consulta"| queue
        caller -->|"processa uma tarefa ou lote"| worker
        caller -->|"solicita relatório"| reports
        worker -->|"reserva · inicia uma vez por lease · confirma/falha"| queue
        worker -->|"chama o handler fora da trava"| handler
        reports -->|"lê listagens, histórico, snapshot e prazos agregados"| queue
        legacy -->|"mantém prontas e falhas"| basic
        queue -->|"mantém estados e histórico"| reliable

    end
    classDef app fill:#DFECFA,stroke:#47698A,color:#17304A
    classDef api fill:#DDEFE5,stroke:#426C54,color:#18372B
    classDef mem fill:#F5E9D9,stroke:#806444,color:#3B2C19
    class caller,handler app
    class legacy,queue,worker,reports api
    class basic,reliable mem
    style MAPA fill:#e4e8fb,stroke:#9b8cba,color:#232642
    style APP fill:#eef3ff,stroke:#8b80ad,color:#222440
    style API fill:#e9f4ef,stroke:#82a993,color:#20362b
    style MEM fill:#faf0e5,stroke:#ad8c70,color:#392a1d
```

Código: [API original](src/main/java/dev/juniordev/TaskQueue.java) · [fila confiável](src/main/java/dev/juniordev/ReliableTaskQueue.java) · [worker](src/main/java/dev/juniordev/TaskQueueWorker.java) · [relatórios](src/main/java/dev/juniordev/TaskQueueReports.java).

A fila original e a confiável não compartilham tarefas. As limitações sobre tentativas sem backoff na fila original não se aplicam à API confiável, que já agenda novas tentativas. Ambas continuam locais e em memória: o nome do projeto não indica suporte atual a múltiplos processos, durabilidade ou a um broker externo.

## Como executar e testar

Requer um JDK 17 e Maven. A fila é uma biblioteca, não um servidor nem
um processo de segundo plano. Para ver uma tarefa passar de pronta a concluída,
execute a [demonstração local abaixo](#primeira-tarefa-local).

```bash
mvn -B test
```

O GitHub Actions executa os testes, valida o JAR com o exemplo de consumo e compara o SHA-256 de dois builds limpos em pushes e pull requests. O JAR não inclui JUnit, que é somente ferramenta de teste.

## Concorrência e comportamento

- A fila protege suas estruturas internas com sincronização, mas executa o `worker` **fora do bloqueio**. Uma tarefa lenta não impede novas submissões ou consultas.
- `pending()` conta apenas tarefas aguardando processamento, não as tarefas em execução.
- Se uma tarefa falhar, ela é recolocada no fim da fila, ou enviada à fila de falhas quando esgota as tentativas.
- Com múltiplos consumidores, a ordem de **conclusão** pode ser diferente da ordem de entrada. Não há garantia de processamento exatamente uma vez.
- Os testes incluem concorrência de submissões durante execução lenta de uma tarefa.

## Segurança e limitações

Na fila original, não há persistência, timeout imposto ao worker, retries com backoff ou entrega entre processos. Workers executam código do chamador e podem bloquear indefinidamente; não use código não confiável. A fila é apenas uma demonstração local.

## Evolução planejada

Trocar armazenamento por RabbitMQ e PostgreSQL, adicionar workers separados, idempotência, retry com backoff e métricas.

---

Projeto de Engenharia de Software mantido na conta [juniordev830](https://github.com/juniordev830).

## Fila confiável (API adicional)

A classe original `TaskQueue` permanece compatível. Para novos consumidores,
`ReliableTaskQueue` acrescenta controle de capacidade, prioridade, agendamento,
expiração por TTL, identificadores idempotentes, tentativas com backoff exponencial,
leases com tokens exclusivos, confirmação, cancelamento e reprocessamento manual de
dead letters. O relógio é injetável para testes determinísticos.

### Primeira tarefa local

Na raiz do repositório, execute a demonstração versionada em
[`examples/QueueDemo.java`](examples/QueueDemo.java). O Maven produz o JAR
da biblioteca, que é usado no classpath do consumidor; não há servidor
ou dependências de execução externas.

```bash
mvn -B -ntp clean package
java -cp target/distributed-task-queue-0.1.1.jar examples/QueueDemo.java
```

Se estiver sem Maven, o mesmo exemplo funciona somente com JDK 17, compilando
as classes em um diretório temporário:

```bash
(
  set -e
  demo_dir=$(mktemp -d)
  trap 'rm -rf -- "$demo_dir"' EXIT
  javac --release 17 -d "$demo_dir" src/main/java/dev/juniordev/*.java
  java -cp "$demo_dir" examples/QueueDemo.java
)
```

Saída esperada:

```text
Prontas antes: 1
gerar-relatorio-ficticio
Resultado: SUCCEEDED
Concluídas: 1
```

O worker executa somente o callback de impressão. Rodar o bloco novamente não
acumula tarefas: cada execução cria uma fila nova em memória.

### Semântica das operações

| Operação | Efeito |
| --- | --- |
| `submit(request)` | Insere uma tarefa válida se o ID ainda não existe; rejeita capacidade ativa ou total de registros excedida. |
| `claim()` | Seleciona a maior prioridade disponível, depois FIFO, e cria lease com token. |
| `acknowledge(id, token)` | Finaliza somente se o token ainda é válido. |
| `fail(id, token, reason)` | Agenda retry exponencial ou envia para dead letter. |
| `extendLease(id, token, duration)` | Estende o lease enquanto ele estiver válido. |
| `cancel(id)` | Cancela uma tarefa pronta ou em execução e invalida o token. |
| `replayDeadLetter(id)` | Reabre uma tarefa morta, reiniciando suas tentativas. |
| `sweep()` | Expira TTLs e leases vencidos; também é executado nas operações da fila. |
| `maxRetainedEntries()` | Informa o teto total de registros ativos e terminais. |
| `purgeTerminal(duration)` | Remove registros terminais antigos e libera seus IDs para reutilização. |
| `claimBatch(limit)` | Reserva várias tarefas em uma operação. |
| `list()`, `stats()`, `history()` | Fornecem snapshots imutáveis para diagnóstico. |

O backoff é limitado por `maxBackoff` e não cria threads de espera.
Tarefas atrasadas ficam disponíveis quando um consumidor chama `claim`.
O prazo devolvido em `Lease.deadlineMillis()` é o menor entre o fim da
visibilidade e o TTL restante da tarefa, inclusive em `claimBatch()`.
A expiração de leases é detectada em `sweep` ou na próxima operação; não
há processo em segundo plano. Antes de chamar o handler, o worker confere
se o lease ainda é válido e se seus payload e número da tentativa correspondem
à reserva original. Se o lease estiver adulterado, vencido, cancelado ou reatribuído,
retorna `STALE` sem executar o handler. Uma extensão legítima continua válida.
O início pelo adaptador `TaskQueueWorker` é reservado atomicamente: uma segunda chamada
com o mesmo lease recebe `STALE`, mesmo enquanto o primeiro callback está em execução.
Uma nova reserva válida após retry pode executar novamente. A fila não impede que o lease se
torne inválido após a verificação nem interrompe um handler em andamento:
o ACK será recusado e efeitos externos precisam continuar idempotentes.

Se o chamador de `processOne` já estiver interrompido, retorna `NO_JOB` sem
reservar uma tarefa, alterar o contador de entregas ou chamar o handler. A flag
permanece ativa; `NO_JOB` também representa ausência de tarefa, portanto consulte
a flag para distinguir interrupção.

`TaskQueueWorker.drain` executa um lote sequencial e para de reservar tarefas
quando a thread é interrompida. Se o handler lançar `InterruptedException`,
a tentativa segue a política normal de falha e a flag de interrupção é
restaurada depois. Se o chamador de `parallel` já estiver interrompido,
o método lança `InterruptedException` sem reservar tarefas e mantém a flag.
Uma interrupção depois do despacho não cancela automaticamente os callbacks.
`parallel` usa um
`ExecutorService` fornecido pelo chamador. Se o executor lançar `RejectedExecutionException`, os trabalhos que ele não aceitou voltam à fila sem gastar uma tentativa, respeitando a validade original. Os já aceitos continuam, e a exceção é reportada ao chamador. O executor deve sinalizar rejeição em vez de descartar tarefas silenciosamente. Nenhum handler é executado sob
o lock interno da fila. Uma exceção da própria fila ao confirmar um handler
que retornou normalmente (por exemplo, falha de leitura do relógio) é
propagada, não tratada como falha de processamento. Não há retry imediato
nem diagnóstico de handler gravado por essa exceção; o lease continua
sujeito às regras normais de validade e expiração. Se o chamador detiver o
lease de `execute`, poderá tentar confirmar novamente enquanto válido,
sem executar o callback outra vez. Em `processOne` ou `drain`, a expiração
normal recupera a reserva se não houver confirmação. O executor paralelo
reporta a falha de infraestrutura como exceção, sem cancelar automaticamente
os demais trabalhos aceitos. A recuperação por expiração pode repetir efeitos
externos; handlers ainda precisam ser idempotentes. `TaskQueueReports` exporta CSV com proteção contra
fórmulas de planilha, inclusive após espaços ou BOM, JSON com escaping, trilha de auditoria e métricas
compatíveis com Prometheus.

### Limitações e uso seguro

- **Não é uma fila distribuída:** não há RabbitMQ, persistência, transações,
  replicação, entrega entre processos ou recuperação após reinicialização.
- A semântica é **at-least-once** durante retries/expiração de leases. Use
  idempotência nas integrações externas; não confie em execução exatamente uma vez.
- O limite `capacity` conta apenas tarefas ativas; a fila confiável também
  limita o total de registros ativos e terminais. Os construtores anteriores
  usam `capacity + historyLimit` (3.000 na configuração padrão). Use
  `new ReliableTaskQueue(config, clock, maxRetainedEntries)` para definir o
  teto explicitamente, entre `capacity` e 200.000. Ao atingir esse teto,
  novos IDs são rejeitados com `IllegalStateException`, mesmo sem tarefas
  ativas; IDs duplicados ainda retornam `false`. Não há descarte automático
  de terminais nem perda silenciosa da deduplicação. O replay de um registro
  morto continua possível quando há capacidade ativa, pois não insere registro.
  Configure retenção explícita por `purgeTerminal` e não exponha esse método
  a operadores não autorizados. A fila original não tem limite de capacidade.
  O teto limita quantidade de registros, não bytes nem duração de callbacks.
- A fila usa varredura linear dos registros para expiração, capacidade e seleção.
  O custo de processar lotes cresce com o número de registros retidos: escolha
  capacidade/retenção conforme medições do consumidor, não use como broker de alta vazão.
- O histórico é circular e limitado por `historyLimit`; não substitui
  armazenamento permanente de auditoria.
- Não armazene segredos nos payloads nem nas mensagens de erro: os relatórios incluem seus valores. O diagnóstico retornado pelo worker e o armazenado na fila usam a mesma limpeza de caracteres Unicode de controle/formatação e separadores de linha/parágrafo, limitados a 160 unidades UTF-16 sem cortar pares substitutos. A limpeza não anonimiza a mensagem. A proteção CSV reduz o risco de fórmulas, mas não garante o comportamento de todos os importadores; importe campos não confiáveis como texto.
  O serviço não fornece autenticação nem autorização de operadores.
- O runner não interrompe automaticamente callbacks bloqueados; controle
  timeouts de rede e recursos dentro do handler.
- TTL e atraso são calculados em milissegundos a partir do relógio injetado.
  Cada operação sincronizada lê o relógio uma vez antes de alterar a fila;
  reservas em lote, expirações e eventos de auditoria usam esse mesmo instante.
  Se essa leitura falhar, não há mutações naquela operação. Para evitar que
  um ajuste para trás revalide um lease já observado como vencido ou desfaça
  a disponibilidade de uma tarefa, a fila usa o maior instante observado
  desde sua criação. Após um salto para trás, esse instante fica congelado
  até o relógio alcançá-lo; saltos para frente ainda podem antecipar
  vencimentos. Não é um relógio monotônico de duração real nem uma garantia
  de recuperação durável.
- Para produção, utilize broker durável, monitoramento, controle de acesso,
  armazenamento seguro e testes de recuperação sob falhas reais.

### Testes da expansão

```bash
mvn -B -ntp test
```

A suíte cobre retries, limites, TTL, prioridade, ordenação, concorrência,
expiração e renovação de leases, replay de dead letters, snapshots,
métricas, exportações CSV/JSON e segurança de dados de relatórios.

## Guia para contribuir

Veja o [roteiro de testes, medições sintéticas e manutenção](docs/GUIA_DE_VALIDACAO.md) para validar mudanças com comandos e cenários específicos deste projeto.

## Código e roteiro de estudo

Como evitar que um resultado atrasado conclua uma tarefa já atribuída a outro processamento? O [guia de engenharia reversa](docs/ENGENHARIA_REVERSA.md) reúne o mapa dos módulos e uma pergunta técnica baseada no projeto.


## Disponibilidade operacional

`queue.readiness()` separa tarefas que `claim()` pode retirar **agora** (`claimable`), tarefas agendadas (`scheduled`) e tarefas cujo
TTL terminará antes que o retry fique disponível
(`expiringBeforeAvailable`). `nextAvailableAtMillis` é o próximo horário
elegível entre tarefas agendadas, em UTC epoch ms, ou `null` quando não há.

`TaskQueueReports.readinessJson(queue.readiness())` retorna apenas esses
totais e o horário, sem IDs, payloads, erros ou tokens. A leitura aplica
a expiração normal da fila, mas não reserva tarefas. Se houver outras
operações depois da leitura, o resultado pode ficar desatualizado.
Veja a [especificação](docs/specs/001-fila-disponibilidade.md).


## Versão e distribuição

A versão `0.1.1` preserva as APIs públicas de `0.1.0` e corrige a validação
de leases reconstruídos e a sanitização de CSV. Consulte o
[histórico de mudanças](CHANGELOG.md). Para validar a mesma versão, registre
o commit, JDK/Maven e o SHA-256 do JAR gerado; para reverter, use a versão
anterior do código e reconstrua o JAR (o estado da fila é sempre volátil).

O repositório não contém licença de distribuição autoral explícita. A
visibilidade pública do código não equivale a autorização de redistribuição
comercial. O JAR é preparado para validação técnica; a distribuição depende
da decisão do proprietário sobre os direitos de uso. Não há release comercial
publicada.

### Diagnóstico operacional consistente

Use uma única leitura para apresentar simultaneamente os contadores e a
disponibilidade da fila, sem expor identificadores, payloads, tokens ou erros:

```java
var snapshot = queue.operationalSnapshot();
System.out.println(TaskQueueReports.operationalJson(snapshot));
```

O instante observado em milissegundos, as estatísticas e a disponibilidade
pertencem à mesma operação sincronizada. Assim, uma expiração ou o timeout de
um lease não pode ocorrer entre os dois conjuntos de contadores. A consulta
executa a varredura normal da fila; pode registrar transições de expiração e
retry, mas não reserva tarefas nem executa callbacks. O retrato imutável
continua válido como registro daquele instante; não representa uma fila
distribuída nem um histórico durável. Totais podem revelar volume operacional,
portanto compartilhe somente com destinatários autorizados.

### Panorama de prazos das reservas

```java
var deadlines = queue.leaseDeadlineSummary(5_000);
System.out.println(TaskQueueReports.leaseDeadlineJson(deadlines));
```

O horizonte em milissegundos é não negativo e inclusivo. A consulta observa
o relógio uma vez, executa a varredura normal e conta somente reservas ainda
ativas, separando as que atingem o prazo até o horizonte e as posteriores.
O próximo prazo é nulo quando não há reservas. O prazo considera o menor
entre o timeout de visibilidade e o TTL; não é previsão de conclusão do
handler. A soma de horizonte com instante satura no maior long representável.
Não cria reservas nem executa trabalho; transições normais de expiração e
retry podem ocorrer durante a varredura. O JSON não inclui identificadores,
payloads, tokens ou erros. Totais e prazos ainda podem revelar informações
operacionais; a agregação não garante anonimização.
