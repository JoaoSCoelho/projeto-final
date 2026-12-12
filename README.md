# Sistema Distribuído de Troca de Mensagens com Relógios Lógicos

**Universidade Federal da Bahia (UFBA) — DCI/IC**  
**Disciplina:** Fundamentos de Sistemas Distribuídos (2026.2)  
**Docente:** Prof. Raimundo J. de A. Macêdo

## Equipe

- Integrante 1 — *(preencher nome completo)*
- Integrante 2 — *(preencher nome completo)*
- Integrante 3 — *(preencher nome completo)*

---

## 1. Visão Geral e Arquitetura

Este projeto implementa um sistema distribuído baseado em **microsserviços isolados** que simulam um ambiente de **Monitoramento e Controle IoT**, realizando troca assíncrona de mensagens via protocolo **MQTT** utilizando o broker público **Eclipse Mosquitto** (`test.mosquitto.org:1883`), contando ainda com contingência automática (`MQTT_FALLBACK_HOST=broker.emqx.io`) caso o servidor público do Mosquitto esteja temporariamente indisponível ou sobrecarregado.

Cada processo mantém simultaneamente em memória local (sem qualquer compartilhamento de memória física) um **Relógio Escalar de Lamport ($L_i$)** e um **Relógio Vetorial ($V_i[1..3]$)**.

### Estrutura dos 3 Projetos no Repositório

```text
projeto-final/
├── backend-python/      # Projeto 1: Microsserviço Backend em Python 3.12 (paho-mqtt)
│   ├── clocks.py        # Regras formais de Lamport e Vetorial (thread-safe com Lock)
│   ├── main.py          # Eventos internos, envios/recebimentos MQTT e delays aleatórios
│   ├── requirements.txt
│   └── Dockerfile
├── backend-express/     # Projeto 2: Microsserviço Backend em Express + TypeScript (mqtt)
│   ├── src/
│   │   ├── clocks.ts    # Regras formais de Lamport e Vetorial em TypeScript
│   │   ├── types.ts     # Contratos de mensagens e logs de eventos
│   │   └── index.ts     # Processo P3 no MQTT + API REST e SSE para observabilidade
│   ├── package.json
│   ├── tsconfig.json
│   └── Dockerfile
├── frontend/            # Projeto 3: Front-end Web Simples em TypeScript + Vite
│   ├── src/
│   │   ├── causality.ts # Verificador matemático de causalidade (a -> b) vs concorrência (a || b)
│   │   ├── main.ts      # Atualização em tempo real (SSE) e controles de simulação
│   │   ├── style.css
│   │   └── types.ts
│   ├── index.html
│   ├── nginx.conf
│   └── Dockerfile
├── docker-compose.yml   # Orquestração dos contêineres isolados (P1, P2, P3 + Frontend)
└── .env.example
```

### Processos Independentes em Execução (`docker-compose.yml`)

O sistema executa **3 processos distribuídos independentes** ($P_1, P_2, P_3$) em contêineres próprios, além do contêiner do painel web:

| Processo | Contêiner | Projeto / Stack | Papel no Domínio IoT | Posição no Vetor |
| :--- | :--- | :--- | :--- | :---: |
| **$P_1$** | `sisdis-p1-python` | `backend-python` (Python 3.12) | **Sensor Ambiental** (mede temperatura/umidade e emite alertas) | `V[0]` |
| **$P_2$** | `sisdis-p2-python` | `backend-python` (Python 3.12) | **Atuador de Controle** (verifica válvulas/ventilação e confirma atuação) | `V[1]` |
| **$P_3$** | `sisdis-p3-express` | `backend-express` (Express + TS) | **Controlador Central** (avalia regras, troca mensagens MQTT e expõe SSE) | `V[2]` |
| **UI** | `sisdis-frontend` | `frontend` (TypeScript + Nginx) | **Painel Web Unificado** (observabilidade em tempo real e testes) | — |

```mermaid
flowchart LR
    P1["P1: Sensor Ambiental<br/>(Contêiner Python)"] <-->|"MQTT TCP 1883<br/>(L_m, V_m)"| MQ(("Broker Público<br/>test.mosquitto.org"))
    P2["P2: Atuador de Controle<br/>(Contêiner Python)"] <-->|"MQTT TCP 1883<br/>(L_m, V_m)"| MQ
    P3["P3: Controlador Central<br/>(Contêiner Express/TS)"] <-->|"MQTT TCP 1883<br/>(L_m, V_m)"| MQ
    P3 <-->|"HTTP REST + SSE<br/>(Tempo Real)"| FE["Painel Web Unificado<br/>(Contêiner TypeScript)"]
```

---

## 2. Regras dos Relógios Lógicos Implementadas

As regras formais estão isoladas em `backend-python/clocks.py` e `backend-express/src/clocks.ts`:

1. **Evento Interno** (processamento local sem comunicação externa):
   - **Lamport:** $L_i \leftarrow L_i + 1$
   - **Vetorial:** $V_i[i] \leftarrow V_i[i] + 1$
2. **Envio de Mensagem** (unicast para $P_j$ ou multicast para `ALL`):
   - **Lamport:** $L_i \leftarrow L_i + 1$ (antes do envio)
   - **Vetorial:** $V_i[i] \leftarrow V_i[i] + 1$ (antes do envio)
   - A mensagem MQTT carrega `lamportTimestamp = L_i` e `vectorTimestamp = V_i`.
3. **Recebimento de Mensagem** com $(L_m, V_m)$ após atraso variável de rede (`400ms` a `2200ms`):
   - **Lamport:** $L_i \leftarrow \max(L_i, L_m) + 1$
   - **Vetorial:** $\forall k \in \{0..n-1\}, \ V_i[k] \leftarrow \max(V_i[k], V_m[k])$ e, em seguida, $V_i[i] \leftarrow V_i[i] + 1$

> **Prevenção de Condições de Corrida:**
> - Em Python (`backend-python/clocks.py` e `main.py`), todas as transições de relógio e emissões utilizam `threading.Lock()`, evitando concorrência entre a thread de rede do `paho-mqtt`, os `threading.Timer` de atraso de rede e a thread de eventos periódicos.
> - Em TypeScript (`backend-express/src/clocks.ts`), todas as atualizações de relógio são síncronas e atômicas no *event loop* single-thread do Node.js.
> - Mensagens auxiliares de telemetria/observabilidade trafegam em tópicos separados (`.../telemetry/*`) e **nunca** alteram os relógios lógicos dos processos.

---

## 3. Como Executar o Ambiente

### Opção A: Via Docker Compose (Recomendado / Entrega Oficial)

Pré-requisitos: **Docker**, **Docker Compose** e acesso à internet (para conexão ao `test.mosquitto.org:1883`).

1. Na raiz do repositório, suba todos os contêineres:
   ```bash
   docker compose up --build
   ```
2. Acompanhe os logs estruturados diretamente no terminal ou acesse o **Painel Web Unificado** no navegador:
   - **Painel Web (Front-end TypeScript):** `http://localhost:3000`
   - **API / Healthcheck do Processo P3 (Express):** `http://localhost:3001/api/health`
3. Para encerrar os contêineres:
   ```bash
   docker compose down
   ```

### Opção B: Execução Local sem Docker (Desenvolvimento)

Caso deseje testar localmente com Python 3.11+ e Node.js 20+:

1. **Terminal 1 — Processo P3 (`backend-express`):**
   ```bash
   cd backend-express
   npm install
   npm run dev
   ```
2. **Terminal 2 — Processo P1 (`backend-python`):**
   ```bash
   cd backend-python
   pip install -r requirements.txt
   PROCESS_ID=P1 PROCESS_INDEX=0 python main.py
   ```
3. **Terminal 3 — Processo P2 (`backend-python`):**
   ```bash
   cd backend-python
   PROCESS_ID=P2 PROCESS_INDEX=1 python main.py
   ```
   *(No Windows PowerShell, defina `$env:PROCESS_ID="P2"; $env:PROCESS_INDEX="1"; python main.py`)*
4. **Terminal 4 — Front-end (`frontend`):**
   ```bash
   cd frontend
   npm install
   npm run dev
   ```
   Acesse `http://localhost:3000`.

---

## 4. Exemplos da Saída Esperada

### 4.1. Logs Estruturados no Terminal

Cada evento registra o **ID do processo**, **tipo de evento**, **ID/conteúdo da mensagem**, **Lamport antes/depois** e **Relógio Vetorial antes/depois**:

```text
[P1 | INTERNO    ] Local | "Calibração interna do sensor de temperatura" | Lamport: 0 -> 1 | Vetorial: [0, 0, 0] -> [1, 0, 0]
[P1 | ENVIO      ] P1 -> P3 | [msg-8f3a1c] "[Causal 1/2] Alerta do Sensor: Temperatura atingiu 31.4°C" | Lamport: 1 -> 2 | Vetorial: [1, 0, 0] -> [2, 0, 0]
[P2 | INTERNO    ] Local | "Verificação interna de pressão da válvula" | Lamport: 0 -> 1 | Vetorial: [0, 0, 0] -> [0, 1, 0]
[P3 | RECEBIMENTO] De P1 -> P3 | [msg-8f3a1c] "[Causal 1/2] Alerta do Sensor: Temperatura atingiu 31.4°C" | Lamport: 0 -> 3 | Vetorial: [0, 0, 0] -> [2, 0, 1] | msg_clock=(L=2, V=[2, 0, 0]) | delay=300ms
[P3 | ENVIO      ] P3 -> P2 | [msg-4d91b0] "[Causal 2/2] Ordem da Central: Acionar ventilação máxima" | Lamport: 3 -> 4 | Vetorial: [2, 0, 1] -> [2, 0, 2]
[P2 | RECEBIMENTO] De P3 -> P2 | [msg-4d91b0] "[Causal 2/2] Ordem da Central: Acionar ventilação máxima" | Lamport: 1 -> 5 | Vetorial: [0, 1, 0] -> [2, 2, 2] | msg_clock=(L=4, V=[2, 0, 2]) | delay=300ms
```

### 4.2. Comprovação de Causalidade ($a \to b$) vs. Concorrência ($a \parallel b$)

A partir do exemplo acima (que também pode ser reproduzido com 1 clique nos botões **"Gerar Relação Causal"** e **"Gerar Eventos Concorrentes"** do Painel Web):

- **Caso de Relação Causal ($a \to b$):**
  - Seja $a$ o `ENVIO` em $P_1$ com $V(a) = [2, 0, 0]$ e $L(a) = 2$.
  - Seja $b$ o `RECEBIMENTO` final em $P_2$ com $V(b) = [2, 2, 2]$ e $L(b) = 5$.
  - Comparando posição a posição: $2 \le 2$, $0 \le 2$ e $0 \le 2$, com desigualdade estrita nas posições de $P_2$ e $P_3$. Logo, **$V(a) < V(b) \iff a \to b$** (transitividade causal de $P_1 \to P_3 \to P_2$).

- **Caso de Eventos Concorrentes ($a \parallel b$):**
  - Seja $a$ o `ENVIO` em $P_1$ com $V(a) = [2, 0, 0]$ e $L(a) = 2$.
  - Seja $c$ o `INTERNO` em $P_2$ com $V(c) = [0, 1, 0]$ e $L(c) = 1$.
  - Observe que $L(c) = 1 < L(a) = 2$, porém **Lamport não garante causalidade reversa**.
  - Pelos Relógios Vetoriais: na posição 0 temos $V(a)[0] = 2 > V(c)[0] = 0$, mas na posição 1 temos $V(a)[1] = 0 < V(c)[1] = 1$. Como nenhum vetor é menor ou igual ao outro em todas as posições ($V(a) \not\le V(c)$ e $V(c) \not\le V(a)$), comprova-se formalmente que **$a \parallel c$ (eventos concorrentes)**.

---

## 5. Declaração de Integridade Acadêmica

Em conformidade com a Seção 5 da especificação do projeto prático (*Regras de Integridade Acadêmica*), declaramos que ferramentas de IA generativa foram utilizadas como apoio na estruturação inicial do código, configuração dos contêineres Docker e documentação, tendo todos os integrantes da equipe revisado, validado e estudado integralmente a implementação das regras dos Relógios de Lamport e Vetoriais, comunicação MQTT e análise de causalidade/concorrência.
