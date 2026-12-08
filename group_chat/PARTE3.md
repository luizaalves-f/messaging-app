# Parte 3 — Ordenação total e consistência entre réplicas de base de dados

Partindo da Parte 2 (`group_chat/`), esta parte formaliza o **mecanismo de coordenação por ordenação total de mensagens** (Cap. 5) e mede se ele é suficiente para manter **réplicas de base de dados** consistentes.

Cada peer deixa de ser só um processo com estado em memória: após aplicar um comando, ele **persiste o efeito em SQLite**. A consistência entre arquivos `ana.sqlite3`, `bruno.sqlite3` e `carla.sqlite3` é a evidência pedida pelo enunciado.

![Arquitetura: painel, três peers com SQLite e barramento UDP](docs/arquitetura-parte3.svg)

## Problema

Em um sistema replicado, cada nó aplica *writes* localmente. Se a ordem de aplicação diverge, o estado final diverge — mesmo que todos recebam o mesmo conjunto de operações.

Com apenas **FIFO por remetente** (garantia da Parte 1):

- a ordem entre autores distintos não é global;
- uma resposta pode ser aplicada antes da pergunta;
- os digests das réplicas SQLite **divergem**.

Com **ordenação total** (sequenciador fixo):

- existe uma única sequência `global_seq = 1, 2, 3, …`;
- todas as réplicas aplicam o mesmo prefixo na mesma ordem;
- memória e SQLite convergem para o **mesmo digest SHA-256**.

## Mecanismo de coordenação (Cap. 5)

Adotamos o **algoritmo do sequenciador**, clássico para *totally ordered multicast*:

1. O autor envia `PROPOSE(command)` ao sequenciador (unicast confiável).
2. O sequenciador (primeiro membro da configuração, tipicamente Ana) atribui o próximo `global_seq` e faz multicast de `ORDER(global_seq, command)`.
3. Cada peer entrega `ORDER` em ordem contínua (`expected_global`) e só então aplica o comando no modelo e no SQLite.

![Diagrama de sequência PROPOSE → ORDER → persistência](docs/sequencia-ordem-total.svg)

```text
Autor ── PROPOSE(command) ──► Sequenciador
Sequenciador atribui global_seq
Sequenciador ── ORDER(global_seq, command) ──► Todos os peers
Cada peer: apply(command) → INSERT/UPDATE no SQLite local
```

Propriedades relevantes:

| Propriedade | Como é obtida |
| --- | --- |
| Entrega confiável | ACK + retransmissão no transporte UDP (`transport.py`) |
| FIFO por fluxo | Buffer de mensagens adiantadas no transporte |
| Ordem total | Um único sequenciador numera todos os comandos de aplicação |
| Determinismo | `Conversation.apply` não usa relógio nem aleatoriedade |
| Persistência | `ReplicaStore` grava o mesmo efeito que a memória |

O sequenciador **não** usa relógio de parede. A ordem é a ordem de atribuição de `global_seq`. Propostas retransmitidas pelo transporte são deduplicadas por ID de comando, para não consumir duas posições.

### O que a ordem total garante (e o que não garante)

**Garante (após estabilizar):** se todas as réplicas vivas processaram o mesmo conjunto de `ORDER` até `n`, então:

- a sequência de eventos é idêntica;
- o conteúdo das tabelas `messages` / `events` é idêntico;
- os digests SHA-256 (memória e SQLite) coincidem.

Isso corresponde a **consistência forte do estado replicado** sob a hipótese de que o sequenciador está disponível e a rede eventualmente entrega os datagramas (modelo de falhas do laboratório).

**Não garante:**

- disponibilidade se o sequenciador cair (ponto único de falha; sem eleição);
- progresso sob partição permanente;
- causalidade em protocolos arbitrários — aqui a causalidade de *replies* é reforçada pela regra da aplicação (“só responder a mensagem já aplicada”) + ordem total;
- snapshot distribuído atômico via HTTP: a comparação do painel deve ser lida com as réplicas ociosas.

## Réplica de base de dados

Implementação em [`store.py`](store.py):

```text
meta(epoch, peer_id)
messages(id, author, text, reply_to, edited, deleted, global_seq, position)
events(position, command_id, author, kind, command_json, accepted, reason, global_seq)
causal_violations(message_id, missing, position)
```

Fluxo no peer ([`node.py`](node.py)):

1. chega `ORDER` (ou `FIFO` no modo de contraste);
2. `Conversation.apply` decide aceitar/rejeitar;
3. `ReplicaStore.persist_apply` grava o efeito na mesma seção crítica;
4. `/state` expõe `digest` (memória) e `database.digest` (SQLite).

O painel só declara **sincronizado** quando memória e bases coincidem entre todos os peers.

## Experimentos e evidência

Script reproduzível:

```bash
python3 -m group_chat experiment --trials 5
```

Gera em [`docs/experiments/`](docs/experiments/):

- `results.json` / `results.csv` — cada trial;
- `summary.md` — tabela agregada.

### Resultados obtidos (5 trials por célula)

![Gráfico: FIFO 0/5 vs ordem total 5/5 nos três cenários](docs/consistencia-experimentos.svg)

| Cenário | Modo | BD consistente | Memória consistente | Violações causais (média) | Tempo médio (ms) | Retransmissões (média) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| concurrent | fifo | **0/5** | 0/5 | 0.0 | ~110 | 0 |
| concurrent | total | **5/5** | 5/5 | 0.0 | ~163 | 0 |
| causal | fifo | **0/5** | 0/5 | 1.0 | ~370 | 0 |
| causal | total | **5/5** | 5/5 | 0.0 | ~395 | 0 |
| lossy_burst | fifo | **0/5** | 0/5 | 0.0 | ~457 | ~66 |
| lossy_burst | total | **5/5** | 5/5 | 0.0 | ~517 | ~74 |

Leitura:

1. **concurrent:** 18 writes simultâneos com atrasos assimétricos. Em FIFO as ordens de intercalação diferem → bases divergem em 100% dos trials. Em ordem total, 100% de convergência (custo: um pouco mais de latência pelo hop do sequenciador).
2. **causal:** pergunta de Ana atrasada até Carla; Bruno responde assim que aplica a pergunta. Em FIFO, Carla registra violação causal e o digest final diverge. Em ordem total, pergunta sempre precede resposta.
3. **lossy_burst:** 15 writes com ~35% de perda de DATA/ACK. A retransmissão recupera pacotes; só a ordem total faz as bases ficarem iguais. FIFO retransmite, mas ainda diverge na ordem entre autores.

Conclusão experimental: **a ordenação total é eficaz para garantir consistência entre as réplicas SQLite** neste desenho; FIFO confiável **não** basta.

## Como executar

Mesmos comandos da Parte 2. O painel agora mostra o prefixo do digest da base (`bd …`) em cada coluna.

```bash
# Demonstração interativa (3 peers + painel)
python3 -m group_chat

# Experimentos de consistência (Parte 3)
python3 -m group_chat experiment --trials 5

# Peer com diretório explícito da réplica
python3 -m group_chat peer --config group_chat/example-config.json --id ana \
  --data-dir /tmp/replicas/ana
```

Testes (inclui persistência):

```bash
python3 -m unittest discover -s group_chat/tests -v
```

## Arquivos novos / alterados na Parte 3

| Arquivo | Papel |
| --- | --- |
| `store.py` | Réplica SQLite (schema, persistência, digest) |
| `experiment.py` | Harness FIFO vs total com métricas |
| `node.py` | Integra apply → persist; expõe `database` no snapshot |
| `dashboard.py` | Compara digests de memória e BD; passa `--data-dir` |
| `__main__.py` | Subcomando `experiment` e `--data-dir` no peer |
| `docs/*.svg` | Arquitetura, sequência e gráfico de eficácia |
| `docs/experiments/` | CSV/JSON/Markdown dos trials |
| `tests/test_store.py` | Persistência e convergência das bases |

## Limites (herdados e explícitos)

- Sequenciador único, sem failover.
- Grupo fixo; sem consenso Paxos/Raft.
- Persistência local por peer; não há *catch-up* automático após crash no meio da sessão (nova sessão limpa o epoch).
- Laboratório educacional: sem autenticação, TLS ou controle de fluxo de produção.

Esses limites não invalidam a evidência: **quando o protocolo de ordem total completa a entrega, as réplicas de BD são indistinguíveis pelo digest.**
