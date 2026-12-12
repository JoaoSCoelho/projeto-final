import { analyzeCausality } from "./causality";
import { ClockEventLog, InitialStatePayload, ProcessStatus } from "./types";

const API_BASE = (import.meta as any).env?.VITE_API_BASE || "/api";

// Estado local da interface
const processMap = new Map<string, ProcessStatus>();
let events: ClockEventLog[] = [];
let autoEnabled = true;
let filterProcess = "ALL";
let selectedEventA: ClockEventLog | null = null;
let selectedEventB: ClockEventLog | null = null;

// Elementos do DOM
const brokerLabelEl = document.getElementById("broker-label")!;
const connectionBadgeEl = document.getElementById("connection-badge")!;
const btnToggleAuto = document.getElementById("btn-toggle-auto") as HTMLButtonElement;
const btnReset = document.getElementById("btn-reset") as HTMLButtonElement;
const processCardsEl = document.getElementById("process-cards")!;
const sendForm = document.getElementById("send-form") as HTMLFormElement;
const selectFrom = document.getElementById("select-from") as HTMLSelectElement;
const selectTo = document.getElementById("select-to") as HTMLSelectElement;
const inputContent = document.getElementById("input-content") as HTMLInputElement;
const btnScenarioCausal = document.getElementById("btn-scenario-causal") as HTMLButtonElement;
const btnScenarioConcurrent = document.getElementById("btn-scenario-concurrent") as HTMLButtonElement;
const scenarioFeedbackEl = document.getElementById("scenario-feedback")!;
const btnClearSelection = document.getElementById("btn-clear-selection") as HTMLButtonElement;
const causalityResultEl = document.getElementById("causality-result")!;
const filterProcessEl = document.getElementById("filter-process") as HTMLSelectElement;
const eventCountEl = document.getElementById("event-count")!;
const eventsTbodyEl = document.getElementById("events-tbody")!;

function escapeHtml(text: string): string {
  return text
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function formatTime(iso: string): string {
  try {
    return new Date(iso).toLocaleTimeString("pt-BR", {
      hour12: false,
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  } catch {
    return iso;
  }
}

function formatVectorHtml(vec: number[], highlightIndex?: number): string {
  const cells = vec.map((val, idx) =>
    idx === highlightIndex
      ? `<strong class="vec-own">${val}</strong>`
      : `<span>${val}</span>`
  );
  return `[${cells.join(", ")}]`;
}

function processIndexOf(processId: string): number {
  const num = Number(processId.replace("P", ""));
  return Number.isNaN(num) ? -1 : num - 1;
}

// ---------------------------------------------------------------------------
// Renderização da Interface
// ---------------------------------------------------------------------------
function renderAutoButton(): void {
  btnToggleAuto.textContent = autoEnabled
    ? "Automático: Ativo (Pausar)"
    : "Automático: Pausado (Retomar)";
  btnToggleAuto.className = autoEnabled
    ? "btn btn-secondary"
    : "btn btn-warning";
}

function renderProcessCards(): void {
  const orderedIds = ["P1", "P2", "P3"];
  const html = orderedIds
    .map((pid) => {
      const proc = processMap.get(pid);
      if (!proc) {
        return "";
      }
      const pIdx = processIndexOf(pid);
      const statusDot = proc.connected ? "dot-online" : "dot-offline";
      const statusLabel = proc.connected ? "MQTT Conectado" : "Aguardando...";

      return `
        <div class="process-card card-${pid.toLowerCase()}">
          <div class="card-top">
            <div>
              <span class="process-pill pill-${pid.toLowerCase()}">${escapeHtml(proc.processId)}</span>
              <span class="lang-tag">${escapeHtml(proc.language)}</span>
            </div>
            <span class="conn-indicator">
              <span class="dot ${statusDot}"></span>${statusLabel}
            </span>
          </div>
          <h3 class="card-name">${escapeHtml(proc.processName)}</h3>
          <div class="clocks-display">
            <div class="clock-metric">
              <span class="metric-label">Lamport (L<sub>${pIdx + 1}</sub>)</span>
              <span class="metric-value">${proc.lamport}</span>
            </div>
            <div class="clock-metric">
              <span class="metric-label">Vetorial (V<sub>${pIdx + 1}</sub>[1..3])</span>
              <span class="metric-value mono">${formatVectorHtml(proc.vector, pIdx)}</span>
            </div>
          </div>
          <button class="btn btn-outline btn-internal" data-pid="${escapeHtml(proc.processId)}">
            + Evento Interno em ${escapeHtml(proc.processId)}
          </button>
        </div>
      `;
    })
    .join("");

  processCardsEl.innerHTML = html;

  processCardsEl
    .querySelectorAll<HTMLButtonElement>(".btn-internal")
    .forEach((btn) => {
      btn.addEventListener("click", async () => {
        const pid = btn.dataset.pid;
        if (pid) {
          await apiPost("/actions/internal", { processId: pid });
        }
      });
    });
}

function renderCausalityAnalyzer(): void {
  if (!selectedEventA && !selectedEventB) {
    causalityResultEl.className = "causality-box";
    causalityResultEl.innerHTML =
      "Selecione dois eventos (<strong>[A]</strong> e <strong>[B]</strong>) na tabela abaixo para comparar seus Relógios de Lamport e Vetoriais.";
    return;
  }

  if (!selectedEventA || !selectedEventB) {
    const partial = selectedEventA || selectedEventB!;
    const slot = selectedEventA ? "A" : "B";
    const missing = selectedEventA ? "B" : "A";
    causalityResultEl.className = "causality-box";
    causalityResultEl.innerHTML = `
      <div>
        Evento <strong>${slot}</strong> selecionado:
        <code>${escapeHtml(partial.eventId)}</code> (${escapeHtml(partial.processId)} - ${partial.eventType},
        L=${partial.lamportAfter}, V=[${partial.vectorAfter.join(", ")}]).
        Agora selecione o evento <strong>${missing}</strong> na tabela.
      </div>
    `;
    return;
  }

  const analysis = analyzeCausality(selectedEventA, selectedEventB);
  const relationClass =
    analysis.relation === "CONCURRENT"
      ? "causality-concurrent"
      : analysis.relation === "SAME"
      ? ""
      : "causality-causal";

  causalityResultEl.className = `causality-box ${relationClass}`;
  causalityResultEl.innerHTML = `
    <div class="analysis-summary">
      <div class="analysis-events">
        <div>
          <strong>Evento A:</strong> <code>${escapeHtml(selectedEventA.eventId)}</code>
          (${escapeHtml(selectedEventA.processId)} | ${selectedEventA.eventType}) &mdash;
          L(a) = <strong>${selectedEventA.lamportAfter}</strong>,
          V(a) = <strong class="mono">[${selectedEventA.vectorAfter.join(", ")}]</strong>
        </div>
        <div>
          <strong>Evento B:</strong> <code>${escapeHtml(selectedEventB.eventId)}</code>
          (${escapeHtml(selectedEventB.processId)} | ${selectedEventB.eventType}) &mdash;
          L(b) = <strong>${selectedEventB.lamportAfter}</strong>,
          V(b) = <strong class="mono">[${selectedEventB.vectorAfter.join(", ")}]</strong>
        </div>
      </div>
      <div class="analysis-verdict">
        <h3>${escapeHtml(analysis.headline)}</h3>
        <p>${escapeHtml(analysis.explanation)}</p>
        <div class="vector-diff-pills">
          ${analysis.positionComparisons
            .map((cmp) => `<span class="diff-pill mono">${escapeHtml(cmp)}</span>`)
            .join("")}
        </div>
        <p class="lamport-note">${escapeHtml(analysis.lamportObservation)}</p>
      </div>
    </div>
  `;
}

function renderEventsTable(): void {
  const filtered =
    filterProcess === "ALL"
      ? events
      : events.filter((ev) => ev.processId === filterProcess);

  eventCountEl.textContent = String(filtered.length);

  if (filtered.length === 0) {
    eventsTbodyEl.innerHTML = `
      <tr>
        <td colspan="7" class="empty-row">Nenhum evento registrado até o momento.</td>
      </tr>
    `;
    return;
  }

  // Exibe os eventos mais recentes no topo
  const reversed = [...filtered].reverse();

  eventsTbodyEl.innerHTML = reversed
    .map((ev) => {
      const pIdx = processIndexOf(ev.processId);
      const isA = selectedEventA?.eventId === ev.eventId;
      const isB = selectedEventB?.eventId === ev.eventId;
      const rowClass = isA ? "row-selected-a" : isB ? "row-selected-b" : "";

      const msgBadge = ev.messageId
        ? `<code class="msg-id">${escapeHtml(ev.messageId)}</code> `
        : "";
      const rxDetails =
        ev.eventType === "RECEBIMENTO" && ev.receivedVector
          ? `<div class="rx-meta">Recebido: L<sub>m</sub>=${ev.receivedLamport}, V<sub>m</sub>=[${ev.receivedVector.join(", ")}] | Atraso rede: ${ev.delayMs}ms</div>`
          : "";

      return `
        <tr class="${rowClass}">
          <td class="compare-cell">
            <button class="btn-pick ${isA ? "picked-a" : ""}" data-pick="A" data-id="${escapeHtml(ev.eventId)}">A</button>
            <button class="btn-pick ${isB ? "picked-b" : ""}" data-pick="B" data-id="${escapeHtml(ev.eventId)}">B</button>
          </td>
          <td class="mono">
            <div class="evt-id">${escapeHtml(ev.eventId)}</div>
            <div class="evt-time">${formatTime(ev.timestampIso)}</div>
          </td>
          <td>
            <span class="process-pill pill-${ev.processId.toLowerCase()}">${escapeHtml(ev.processId)}</span>
            <div class="peer-sub">${escapeHtml(ev.peerInfo)}</div>
          </td>
          <td>
            <span class="type-badge type-${ev.eventType.toLowerCase()}">${ev.eventType}</span>
          </td>
          <td>
            <div>${msgBadge}${escapeHtml(ev.content)}</div>
            ${rxDetails}
          </td>
          <td class="mono">
            <span class="clock-before">${ev.lamportBefore}</span>
            &rarr;
            <strong class="clock-after">${ev.lamportAfter}</strong>
          </td>
          <td class="mono">
            <span class="clock-before">[${ev.vectorBefore.join(", ")}]</span>
            &rarr;
            <span class="clock-after">${formatVectorHtml(ev.vectorAfter, pIdx)}</span>
          </td>
        </tr>
      `;
    })
    .join("");

  eventsTbodyEl
    .querySelectorAll<HTMLButtonElement>(".btn-pick")
    .forEach((btn) => {
      btn.addEventListener("click", () => {
        const slot = btn.dataset.pick;
        const id = btn.dataset.id;
        const found = events.find((e) => e.eventId === id) || null;
        if (slot === "A") {
          selectedEventA = found;
        } else {
          selectedEventB = found;
        }
        renderCausalityAnalyzer();
        renderEventsTable();
      });
    });
}

// ---------------------------------------------------------------------------
// Chamadas HTTP e Stream SSE em Tempo Real
// ---------------------------------------------------------------------------
async function apiPost(path: string, body: Record<string, unknown> = {}): Promise<any> {
  const response = await fetch(`${API_BASE}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await response.json();
  if (!response.ok) {
    throw new Error(data?.error || "Erro na requisição");
  }
  return data;
}

function connectSse(): void {
  const source = new EventSource(`${API_BASE}/stream`);

  source.onopen = () => {
    connectionBadgeEl.textContent = "Tempo Real Conectado (SSE)";
    connectionBadgeEl.className = "badge badge-online";
  };

  source.onerror = () => {
    connectionBadgeEl.textContent = "Reconectando ao Backend...";
    connectionBadgeEl.className = "badge badge-offline";
  };

  source.onmessage = (msg) => {
    let payload: any;
    try {
      payload = JSON.parse(msg.data);
    } catch {
      return;
    }

    if (payload.type === "init") {
      const initData = payload.data as InitialStatePayload;
      brokerLabelEl.textContent = initData.brokerUrl;
      autoEnabled = initData.autoEnabled;
      processMap.clear();
      for (const p of initData.processes) {
        processMap.set(p.processId, p);
      }
      events = initData.events || [];
      renderAutoButton();
      renderProcessCards();
      renderEventsTable();
      renderCausalityAnalyzer();
      return;
    }

    if (payload.type === "status") {
      const status = payload.data as ProcessStatus;
      processMap.set(status.processId, status);
      if (status.processId === "P3") {
        autoEnabled = status.autoEnabled;
        renderAutoButton();
      }
      renderProcessCards();
      return;
    }

    if (payload.type === "event") {
      const ev = payload.data as ClockEventLog;
      if (!events.some((existing) => existing.eventId === ev.eventId)) {
        events.push(ev);
        renderEventsTable();
      }
      return;
    }

    if (payload.type === "broker" && payload.data?.brokerUrl) {
      brokerLabelEl.textContent = payload.data.brokerUrl;
      return;
    }

    if (payload.type === "reset") {
      events = [];
      selectedEventA = null;
      selectedEventB = null;
      renderEventsTable();
      renderCausalityAnalyzer();
    }
  };
}

// ---------------------------------------------------------------------------
// Eventos de Interação do Usuário
// ---------------------------------------------------------------------------
selectFrom.addEventListener("change", () => {
  if (selectTo.value === selectFrom.value) {
    const fallback = ["P1", "P2", "P3"].find((id) => id !== selectFrom.value);
    if (fallback) {
      selectTo.value = fallback;
    }
  }
});

sendForm.addEventListener("submit", async (e) => {
  e.preventDefault();
  const fromId = selectFrom.value;
  const targetId = selectTo.value;
  if (fromId === targetId) {
    alert("Escolha um processo de destino diferente do processo de origem.");
    return;
  }
  const content = inputContent.value.trim() || undefined;
  await apiPost("/actions/send", { fromId, targetId, content });
  inputContent.value = "";
});

btnToggleAuto.addEventListener("click", async () => {
  await apiPost("/actions/auto", { enabled: !autoEnabled });
});

btnReset.addEventListener("click", async () => {
  await apiPost("/actions/reset");
  scenarioFeedbackEl.textContent = "Relógios reiniciados para 0 em todos os processos.";
});

btnScenarioCausal.addEventListener("click", async () => {
  const res = await apiPost("/scenarios/causal");
  scenarioFeedbackEl.textContent =
    res.description ||
    "Cenário causal disparado! Selecione o ENVIO de P1 como [A] e o RECEBIMENTO em P3 ou P2 como [B].";
});

btnScenarioConcurrent.addEventListener("click", async () => {
  const res = await apiPost("/scenarios/concurrent");
  scenarioFeedbackEl.textContent =
    res.description +
    " Selecione os eventos [Concorrente A] em P1 e [Concorrente B] em P2 como [A] e [B]!";
});

btnClearSelection.addEventListener("click", () => {
  selectedEventA = null;
  selectedEventB = null;
  renderCausalityAnalyzer();
  renderEventsTable();
});

filterProcessEl.addEventListener("change", () => {
  filterProcess = filterProcessEl.value;
  renderEventsTable();
});

// Inicializa conexão SSE
connectSse();
