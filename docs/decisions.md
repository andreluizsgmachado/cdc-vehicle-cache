# Registro de decisões — CDC Vehicle Cache

> Documento de trabalho: base para o ADR final. Cada decisão traz **o que**, **por quê** e **o que foi descartado**.
> Status: ✅ implementado e testado · 🕓 decidido, ainda não implementado.
> ⚠️ = decisão com alta chance de ser questionada na entrevista.

## 1. A ideia central de correção

| Decisão | Escolha | Por quê | Descartado | Status |
|---|---|---|---|---|
| ⚠️ Modelo de gravação | Cada grupo de campos (estado, posição) guarda uma versão. Só grava se a versão nova for **estritamente maior** ("a última escrita vence", com ordem total). | "Ficar com o máximo" dá o mesmo resultado em **qualquer ordem e com qualquer repetição**. Resolve fora de ordem, duplicados, restart e replay com o mesmo mecanismo. | Gravar sem condição (`SET` cego): passa na demo e corrompe o cache com eventos atrasados | ✅ |
| Atomicidade | Scripts Lua no Valkey: comparar e gravar viram uma operação só, sempre numa única chave | Sem corrida entre ler a versão e gravar. Compatível com Valkey em cluster. | `WATCH/MULTI` (exige retry, mais frágil) | ✅ |
| Formato da versão | Texto com zeros à esquerda e largura fixa, comparado como texto | Números no Lua são `double` e perdem precisão acima de 2⁵³ (LSN de 64 bits, timestamp em µs) | Comparar como número no Lua | ✅ |

Código: `src/VehicleCache.Core/Versions.cs`, `src/VehicleCache.Core/Valkey/LuaScripts.cs`

## 2. O que significa "mais novo"

| Decisão | Escolha | Por quê | Descartado | Status |
|---|---|---|---|---|
| ⚠️ Ordem do estado | `(fase, LSN)`: fase 0 = snapshot (`op=r`), fase 1 = streaming | O cache espelha a **ordem de commit do banco**. Para a mesma linha, o lock de linha do Postgres garante que o LSN cresce na ordem de commit. | `updated_at` (dado de negócio, pode andar para trás); `ts_ms` (resolução de ms, empata; no snapshot marca a hora da leitura) | ✅ |
| ⚠️ Por que a fase existe | Qualquer evento de streaming vence qualquer evento do snapshot | Uma transação pode escrever no WAL **antes** do ponto do snapshot e fazer commit **depois**: o evento chega com LSN menor que o do snapshot. Comparando só o LSN, a mudança real seria descartada. | Usar só o LSN | ✅ |
| ⚠️ Ordem da posição | `(recordedAt, LSN)` | "Onde está agora" é uma pergunta sobre a hora do registro. O LSN só desempata, para o replay ser determinístico. | Ordem de chegada ou só o LSN (uma posição antiga inserida depois venceria) | ✅ |
| "Updates fora de ordem" | Interpretação: o `updated_at` anda para trás, mas o banco grava a mudança por último. **O cache segue o banco.** | O Postgres é a fonte da verdade; o cache não deve discordar dele | Ordenar por `updated_at` | ✅ |

## 3. Deletes, corridas e casos de borda

| Decisão | Escolha | Por quê | Descartado | Status |
|---|---|---|---|---|
| ⚠️ Delete é definitivo | Apaga todos os campos e deixa só `{deleted: "1"}`. Depois disso, qualquer evento daquele veículo é ignorado. | "Posição e depois delete" e "delete e depois posição" terminam no mesmo hash | `DEL` (posição atrasada recria o veículo); TTL no marcador (mesmo problema depois que expira); recriar o veículo comparando LSNs entre tabelas (o resultado depende da ordem) | ✅ |
| ⚠️ Premissa: IDs nunca são reutilizados | UUID na tabela `vehicles` | É o que torna o delete definitivo seguro | — (limitação documentada) | ✅ |
| Posição antes do veículo | Grava a posição; o estado fica ausente | A posição tem valor por si só; o evento do veículo chega depois | Guardar pendências em memória no worker (se perdem no restart e quebram o replay) | ✅ |
| `DECOMMISSIONED` | É só mais um estado, não um delete | Veículo desativado continua existindo no banco | Tratar como delete | ✅ |
| Relógio de dispositivo no futuro | Ignora posição com `recordedAt` mais de 5 min depois da hora do commit (`source.ts_ms`) | Evita "travar" a posição para sempre. Usa dados do próprio evento, então continua determinístico. | Comparar com o relógio do worker (quebra o replay) | ✅ |
| Nada vem do relógio do worker | `state_updated_at` vem do evento | Replay idêntico exige que o cache seja função só dos eventos | Gravar a hora do processamento | ✅ |

## 4. Configuração do CDC e do Kafka

| Decisão | Escolha | Por quê | Status |
|---|---|---|---|
| Versões | Kafka 4.4.0 (KRaft, sem ZooKeeper) e Debezium 3.7.1.Final (imagem oficial em quay.io), as mais recentes estáveis | Escolhidas consultando os registros de imagens, não de memória | ✅ |
| Envelope | Envelope completo do Debezium (sem o SMT que desembrulha), JSON com `schemas.enable=false` | O worker precisa de `op`, `source.lsn` e `source.snapshot` | ✅ |
| Tombstones do Kafka | `tombstones.on.delete=false`; o worker usa o evento `op=d` (e ignora tombstones, por segurança) | Uma mensagem com valor nulo não carrega LSN | ✅ |
| ⚠️ Retenção dos tópicos | Criados explicitamente com `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1` | Log compaction quebra o replay: o veículo apagado some do tópico, e o cache reconstruído não teria o marcador `deleted` | ✅ |
| ⚠️ Kafka não cria tópicos sozinho | `auto.create.topics.enable=false` | Se o Debezium tentasse escrever num tópico inesperado, ele nasceria com a retenção padrão. Assim o erro aparece na hora. | ✅ |
| Chave das mensagens | `message.key.columns=public.positions:vehicle_id` | Posições do mesmo veículo caem na mesma partição (localidade). A correção **não depende** disso. | ✅ |
| Senha fora do JSON do conector | `${env:FLEET_DB_PASSWORD}`, resolvida pelo `EnvVarConfigProvider` do Kafka a partir do Secret | O arquivo do conector vai para o git sem segredo | ✅ |
| Registro idempotente do conector | `PUT /connectors/fleet-cdc/config` e espera conector e task em `RUNNING` | Rodar `just cdc` de novo não duplica nada; se a task falhar, o erro é mostrado | ✅ |
| Update/delete em positions, truncate | Ignorados | A tabela é só-inserção por definição | ✅ |

**Validado com eventos reais** (fixture em `tests/VehicleCache.Tests/Fixtures/debezium-3.7.1-postgres17.jsonl`, coberta por teste de contrato):

| Fato observado | Consequência |
|---|---|
| Todos os registros do snapshot têm **o mesmo** `source.lsn` (o ponto consistente) | Confirma que a fase (snapshot × streaming) é necessária na versão do estado |
| Timestamps chegam como texto ISO com microssegundos; coordenadas como número JSON | O parser estava certo |
| ⚠️ No delete, o `before` traz só a chave primária de verdade: as colunas `NOT NULL` vêm preenchidas com valores falsos (`""`, `1970-01-01`) por causa do `REPLICA IDENTITY DEFAULT` | **Nunca confiar em nada do `before` de um delete além da chave primária.** O parser só lê o `id`. |
| Update vem com `before: null` | O parser usa só o `after` |

## 4.1 Ambiente local

| Decisão | Escolha | Por quê | Status |
|---|---|---|---|
| ⚠️ Política de memória do Valkey | `maxmemory-policy noeviction`, explícito | Se o Valkey descartasse um marcador `{deleted:1}`, uma posição atrasada **ressuscitaria** o veículo apagado. Se descartasse um campo de versão, eventos velhos voltariam a vencer. Sem memória, é melhor o Valkey recusar a gravação (o worker tenta de novo) do que corromper o cache em silêncio. | ✅ |
| Valkey sem persistência | `--save ""`, `--appendonly no` | O cache é só uma projeção; quem o reconstrói é o replay do CDC, não o disco | ✅ |
| Postgres efêmero | Dados em `emptyDir` | Cada `just up` começa de um estado limpo e reproduzível | ✅ |
| Schema numa fonte só | O ConfigMap do Postgres é gerado a partir de `db/schema.sql` | O mesmo arquivo serve aos testes e ao cluster, sem cópia que possa divergir | ✅ |
| ⚠️ Contexto do kubectl explícito | Todo `kubectl` do justfile usa `--context kind-cdc-vehicle-cache` | Nunca encosta em outro cluster que a máquina acesse, mesmo que o contexto atual do usuário mude | ✅ |
| Build e deploy da aplicação | DevSpace gera as 3 imagens .NET com o Docker local, carrega no nó do `kind` (sem registry) e aplica os manifests trocando a tag | É a ferramenta pedida pelo case. Tags aleatórias a cada build forçam o Kubernetes a trocar o pod quando o código muda. | ✅ |
| Writers e verificador como pods "de prontidão" | Ficam parados (`sleep infinity`); o justfile dispara os comandos com `kubectl exec` | O `exec` mantém a saída padrão (dados do `dump`) separada da saída de erro (progresso). Cada um aparece como container próprio no C4. | ✅ |
| ⚠️ O worker não tem credencial do banco | O manifest do worker só recebe endereços do Kafka e do Valkey | Torna a restrição "só a partir do CDC" **estrutural**: o worker não conseguiria consultar o Postgres nem se quisesse | ✅ |
| Usuário do Debezium | No ambiente local, o Debezium usa o mesmo usuário `fleet` (superusuário da imagem) | Simplicidade num cluster descartável. **Em produção:** um usuário dedicado com permissão de replicação e uma publication criada pelo dono das tabelas. | ✅ (local) |
| Dimensionamento | Limites de memória em cada componente; alvo de ~3,5 GB para a stack inteira | Cabe nos 7 GB do WSL e em máquinas de avaliadores com 8 GB | ✅ Medido com a stack completa (incluindo worker, writers e verificador): **2,6 GB** no nó do `kind`. Abaixo do alvo. |

## 5. O worker

| Decisão | Escolha | Por quê | Trade-off aceito | Status |
|---|---|---|---|---|
| ⚠️ Garantia de entrega | At-least-once: `EnableAutoOffsetStore=false`, e `StoreOffset` só **depois** que o Valkey confirma | Nunca perde evento; reprocessar é inofensivo porque tudo é idempotente | Exactly-once entre Kafka e Valkey exigiria transação distribuída, e não é necessário | ✅ |
| ⚠️ Falha no Valkey | Tenta de novo indefinidamente, com espera crescente até 5 s | Nunca pula um evento válido | A partição para enquanto o Valkey estiver fora, e o atraso cresce | ✅ |
| ⚠️ Mensagem malformada | Grava a mensagem original (chave e valor intactos) no tópico `fleet.dlq`, com tópico/partição/offset de origem e o erro em headers, e **só depois** guarda o offset | Não trava a partição e não perde nada: o evento fica guardado para análise e reprocessamento. Se o Kafka recusar a gravação na DLQ, tenta de novo com espera crescente, como no Valkey. | Na DLQ também vale at-least-once: um crash depois do ack pode duplicar a mensagem. Nada reprocessa a DLQ automaticamente. Descartado: pular (perde o evento) e travar a partição (um único evento ruim para todo o cache). | ✅ |
| Concorrência | Um consumer para os 2 tópicos, um evento por vez | Simples; vazão não é requisito do case | Daria para paralelizar por partição com segurança | ✅ |
| CQRS | No nível da arquitetura, sim (Postgres = escrita, Valkey = leitura, worker = projetor). Sem framework dentro do worker. | O worker não tem commands nem queries | — | ✅ |
| Bibliotecas | Confluent.Kafka 2.16 (oficial, sobre librdkafka) e StackExchange.Redis 2.8 (madura, compatível com Valkey) | Estáveis e conhecidas | Não migrei para a StackExchange.Redis 3.x (major nova, não testada aqui) | ✅ |

Código: `src/VehicleCache.Worker/CdcProjectionWorker.cs`

> Não é Event Sourcing: a fonte da verdade são as tabelas do Postgres; os eventos CDC são mudanças de linha, não eventos de domínio. É um **modelo de leitura materializado alimentado por CDC**.

## 6. Modelo de dados

| Decisão | Escolha | Por quê | Status |
|---|---|---|---|
| Um hash por veículo | `vehicle:{id}` com estado e posição juntos | Uma leitura responde as duas perguntas | ✅ |
| Versões dentro do hash | `state_ver` e `pos_ver` ficam visíveis ao leitor | Cada script mexe numa chave só; a alternativa exige scripts com várias chaves | ✅ |
| ⚠️ Sem chave estrangeira de `positions` para `vehicles` | Permite posição antes do veículo; delete em cascata geraria eventos de delete numa tabela só-inserção | — | ✅ |
| Coluna `plate` | Existe, mas não vai para o cache | Mostra que o worker ignora colunas que não interessam | ✅ |

**Como o leitor interpreta o hash:**

| Conteúdo | Significado |
|---|---|
| Vazio | Veículo desconhecido |
| `deleted=1` | Veículo não existe mais |
| Tem `lat`/`lng`, sem `state` | Posição chegou antes do cadastro |

Código: `db/schema.sql`, `src/VehicleCache.Core/Valkey/ViewSchema.cs`

## 7. Testes e e2e

| Decisão | Escolha | Por quê | Status |
|---|---|---|---|
| ⚠️ Teste de convergência | Valkey real, 200 ordens aleatórias, cada evento entregue 2 vezes | Mais forte que a garantia do Kafka (ordem só dentro da partição). Checagem de mutação: trocar a gravação por `SET` cego faz o teste falhar. | ✅ |
| ⚠️ Gabarito independente | `VehicleCache.Scenario` **não usa** o código do worker | Um bug compartilhado passaria nos dois | ✅ |
| Cenário por seed | Writer e verificador regeneram o mesmo cenário | Nenhum arquivo precisa ser passado entre pods | ✅ |
| ⚠️ Quando o `verify` pode parar | Consulta o Valkey até cada veículo bater com o gabarito | Cada campo só avança até o valor final (versão máxima). Uma vez que tudo bate, **nenhum evento posterior desfaz**: o "match" é estável, sem precisar medir o lag do consumer. | ✅ |
| Formatação independente no verificador | Timestamps e coordenadas esperados são formatados pelo próprio verificador, sem usar o código do worker | Um bug de representação no worker (precisão, arredondamento) também é pego. Só os nomes de chave e campos são compartilhados, porque são o contrato com os leitores. | ✅ |
| Escopo do `verify` | Compara só os veículos da seed atual e ignora `state_ver`/`pos_ver` | Funciona num ambiente que já tem execuções anteriores. As versões são detalhe interno. | ✅ |
| ⚠️ Checagem de replay | `dump` antes; depois do replay, `replay-check` consulta até o SHA-256 do cache canônico ficar idêntico | "Idêntico" é medido byte a byte, versões incluídas. Pela mesma propriedade de convergência, igualdade final é a condição de parada. | ✅ verificador / 🕓 orquestração no `just` |
| Saída do verificador | Dados vão para a saída padrão; progresso e diagnóstico vão para a saída de erro | Dá para rodar dentro do cluster via `kubectl exec -i` e redirecionar o dump para um arquivo local | ✅ |
| Simulação do Debezium em teste | As operações do cenário viram eventos CDC em memória (posição na sequência = LSN), embaralhados e entregues 2 vezes | Testa o caminho inteiro (cenário → projeção → Valkey → verificador) sem Kafka. Há também testes negativos: evento perdido e veículo ausente são acusados. | ✅ |
| Uma seed nova por execução do e2e | IDs únicos a cada rodada | Consequência da premissa "IDs nunca são reutilizados" | 🕓 |
| Writer sequencial | Uma transação por operação | A ordem de commit fica igual à ordem do cenário; o gabarito fica exato | ✅ |
| Hora base fixa (2026-01-01) | Dados determinísticos | E nunca "no futuro" em relação ao commit | ✅ |

Código: `tests/VehicleCache.Tests/`, `src/VehicleCache.Scenario/`, `src/VehicleCache.Verifier/`

## 8. Pontos fracos conhecidos (admitir antes de perguntarem)

1. **Reuso de ID** depois de um delete quebra o modelo (premissa documentada).
2. **Novo snapshot depois de perder eventos:** os eventos do snapshot têm fase 0 e perdem para dados velhos do streaming. Saída: reconstruir o cache do zero.
3. **A DLQ não tem alerta nem reprocessamento automático.** A mensagem fica guardada, mas alguém precisa olhar o `fleet.dlq`.
4. **Marcadores de delete crescem para sempre.** Falta uma limpeza offline.
5. **Retenção infinita no Kafka** não é viável em produção; lá, o replay partiria de um snapshot.
6. **O writer não testa transações concorrentes** (grava uma coisa de cada vez).

## 9. Em aberto (revisar antes da entrega)

- [x] Pular mensagem malformada ou travar a partição e alertar? → **Nenhum dos dois: DLQ** (`fleet.dlq`). Ver seção 5.
- [x] Confirmar a interpretação de "updates fora de ordem" → **Confirmado: o cache segue a ordem de commit do banco**, não o `updated_at`. Ver seção 2.
- [x] Expor `state_ver`/`pos_ver` ao leitor ou isolar em outra estrutura? → **Ficam no hash**, documentados como internos. Isolar exigiria scripts com várias chaves (e hash tag no cluster) sem ganho para o leitor. Ver seção 6.
- [x] Validar no ambiente real: qual `lsn` o Debezium usa nos eventos do snapshot e o formato dos timestamps no JSON. → Snapshot usa um LSN único (o ponto consistente); timestamps em ISO com µs. Ver seção 4.
