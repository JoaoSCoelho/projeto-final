import { analyzeCausality } from "./causality";
import { renderSpaceTimeDiagram } from "./diagram";
import { ClockEventLog, InitialStatePayload, ProcessStatus } from "./types";

const API_BASE =
  (import.meta as unknown as { env?: { VITE_API_BASE?: string } }).env?.VITE_API_BASE ||
  "/api";
const MAX_FRONTEND_EVENTS = 300;
const THEME_STORAGE_KEY = "sisdis-ui-theme";

// Estado local da interface
const processMap = new Map<string, ProcessStatus>();
let events: ClockEventLog[] = [];
let autoEnabled = true;
let currentEpoch = 0;
let filterProcess = "ALL";
let filterEventType = "ALL";
let filterSearch = "";
let selectedEventA: ClockEventLog | null = null;
let selectedEventB: ClockEventLog | null = null;
let nextDiagramSlot: "A" | "B" = "A";
let pendingScenarioAutoPick: "causal" | "concurrent" | null = null;
let latestEventId: string | null = null;

// Elementos do DOM
const brokerLabelEl = document.getElementById("broker-label")!;
const connectionBadgeEl = document.getElementById("connection-badge")!;
const connectionBadgeTextEl = document.getElementById("connection-badge-text")!;
const btnTheme = document.getElementById("btn-theme") as HTMLButtonElement;
const btnToggleAuto = document.getElementById("btn-toggle-auto") as HTMLButtonElement;
const btnExport = document.getElementById("btn-export") as HTMLButtonElement;
const btnReset = document.getElementById("btn-reset") as HTMLButtonElement;
const kpiTotalEl = document.getElementById("kpi-total")!;
const kpiInternoEl = document.getElementById("kpi-interno")!;
const kpiEnvioEl = document.getElementById("kpi-envio")!;
const kpiRecebimentoEl = document.getElementById("kpi-recebimento")!;
const kpiNodesEl = document.getElementById("kpi-nodes")!;
const kpiEpochEl = document.getElementById("kpi-epoch")!;
const processCardsEl = document.getElementById("process-cards")!;
const sendForm = document.getElementById("send-form") as HTMLFormElement;
const selectFrom = document.getElementById("select-from") as HTMLSelectElement;
const selectTo = document.getElementById("select-to") as HTMLSelectElement;
const inputDelay = document.getElementById("input-delay") as HTMLInputElement;
const inputContent = document.getElementById("input-content") as HTMLInputElement;
const btnScenarioCausal = document.getElementById("btn-scenario-causal") as HTMLButtonElement;
const btnScenarioConcurrent = document.getElementById("btn-scenario-concurrent") as HTMLButtonElement;
const scenarioFeedbackEl = document.getElementById("scenario-feedback")!;
const spacetimeDiagramEl = document.getElementById("spacetime-diagram")!;
const btnClearSelection = document.getElementById("btn-clear-selection") as HTMLButtonElement;
const causalityResultEl = document.getElementById("causality-result")!;
const filterSearchEl = document.getElementById("filter-search") as HTMLInputElement;
const filterProcessEl = document.getElementById("filter-process") as HTMLSelectElement;
const filterTypeEl = document.getElementById("filter-type") as HTMLSelectElement;
const eventCountEl = document.getElementById("event-count")!;
const eventsTbodyEl = document.getElementById("events-tbody")!;
const toastContainerEl = document.getElementById("toast-container")!;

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
      ? `<span class="vec-own" title="Posição local V[${idx}]">${val}</span>`
      : `<span>${val}</span>`
  );
  return `[${cells.join(", ")}]`;
}

function processIndexOf(processId: string): number {
  const num = Number(processId.replace("P", ""));
  return Number.isNaN(num) ? -1 : num - 1;
}

function roleIconSvg(pid: string): string {
  if (pid === "P1") {
    return `<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 14.76V3.5a2.5 2.5 0 0 0-5 0v11.26a4.5 4.5 0 1 0 5 0z"></path></svg>`;
  }
  if (pid === "P2") {
    return `<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3"></circle><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09a1.65 1.65 0 0 0-1-1.51 1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09a1.65 1.65 0 0 0 1.51-1 1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33h.01a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51h.01a1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82v.01a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"></path></svg>`;
  }
  return `<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="4" y="4" width="16" height="16" rx="2"></rect><rect x="9" y="9" width="6" height="6"></rect><path d="M9 1v3M15 1v3M9 20v3M15 20v3M20 9h3M20 14h3M1 9h3M1 14h3"></path></svg>`;
}

function showToast(message: string, variant: "info" | "success" | "error" = "info"): void {
  const toast = document.createElement("div");
  toast.className = `toast toast-${variant}`;
  toast.textContent = message;
  toastContainerEl.appendChild(toast);
  window.setTimeout(() => {
    toast.classList.add("toast-hide");
    window.setTimeout(() => toast.remove(), 220);
  }, 3200);
}

function setFeedback(message: string, isError = false): void {
  scenarioFeedbackEl.textContent = message;
  scenarioFeedbackEl.className = isError
    ? "scenario-feedback feedback-error"
    : "scenario-feedback";
}

function applyTheme(theme: "dark" | "light"): void {
  document.documentElement.setAttribute("data-theme", theme);
  btnTheme.textContent = theme === "dark" ? "Tema Claro" : "Tema Escuro";
  try {
    localStorage.setItem(THEME_STORAGE_KEY, theme);
  } catch {
    // ignora restrição de storage
  }
}

function initTheme(): void {
  let initial: "dark" | "light" = "dark";
  try {
    const saved = localStorage.getItem(THEME_STORAGE_KEY);
    if (saved === "light" || saved === "dark") {
      initial = saved;
    }
  } catch {
    // usa padrão escuro
  }
  applyTheme(initial);
}

function syncTargetOptions(): void {
  const fromVal = selectFrom.value;
  Array.from(selectTo.options).forEach((opt) => {
    opt.disabled = opt.value === fromVal;
  });
  if (selectTo.value === fromVal) {
    const fallback = ["P3", "P2", "P1"].find((id) => id !== fromVal);
    if (fallback) {
      selectTo.value = fallback;
    }
  }
}

function flashProcessCard(processId: string): void {
  const card = processCardsEl.querySelector<HTMLElement>(
    `.process-card[data-card-pid="${processId}"]`
  );
  if (!card) {
    return;
  }
  card.classList.remove("card-pulse");
  void card.offsetWidth;
  card.classList.add("card-pulse");
}

// ---------------------------------------------------------------------------
// Seleção e Auto-seleção de Cenários Guiados
// ---------------------------------------------------------------------------
function handleDiagramNodeClick(eventId: string): void {
  const found = events.find((e) => e.eventId === eventId) || null;
  if (!found) {
    return;
  }
  pendingScenarioAutoPick = null;

  if (nextDiagramSlot === "A") {
    selectedEventA = found;
    nextDiagramSlot = "B";
  } else {
    selectedEventB = found;
    nextDiagramSlot = "A";
  }
  renderAllViews();
}

function tryAutoSelectScenarioPair(): void {
  if (!pendingScenarioAutoPick) {
    return;
  }

  if (pendingScenarioAutoPick === "causal") {
    const startEvt = [...events]
      .reverse()
      .find(
        (ev) =>
          ev.processId === "P1" &&
          ev.eventType === "ENVIO" &&
          ev.content.startsWith("[Causal 1/2]")
      );
    const endEvt = [...events]
      .reverse()
      .find(
        (ev) =>
          ev.processId === "P2" &&
          ev.eventType === "RECEBIMENTO" &&
          ev.content.startsWith("[Causal 2/2]")
      );

    if (startEvt && endEvt) {
      selectedEventA = startEvt;
      selectedEventB = endEvt;
      pendingScenarioAutoPick = null;
      const msg = `Cadeia causal concluída! Par [${startEvt.eventId} → ${endEvt.eventId}] selecionado automaticamente.`;
      setFeedback(msg);
      showToast("Relação causal comprovada e selecionada!", "success");
      renderAllViews();
    }
    return;
  }

  if (pendingScenarioAutoPick === "concurrent") {
    const evtA = [...events]
      .reverse()
      .find(
        (ev) =>
          ev.processId === "P1" &&
          ev.eventType === "ENVIO" &&
          ev.content.startsWith("[Concorrente A]")
      );
    const evtB = [...events]
      .reverse()
      .find(
        (ev) =>
          ev.processId === "P2" &&
          ev.eventType === "ENVIO" &&
          ev.content.startsWith("[Concorrente B]")
      );

    if (evtA && evtB) {
      selectedEventA = evtA;
      selectedEventB = evtB;
      pendingScenarioAutoPick = null;
      const msg = `Eventos concorrentes capturados! Par [${evtA.eventId} ∥ ${evtB.eventId}] selecionado automaticamente.`;
      setFeedback(msg);
      showToast("Eventos concorrentes capturados e comparados!", "success");
      renderAllViews();
    }
  }
}

// ---------------------------------------------------------------------------
// Renderização da Interface
// ---------------------------------------------------------------------------
function renderKpis(): void {
  let internos = 0;
  let envios = 0;
  let recebimentos = 0;
  for (const ev of events) {
    if (ev.eventType === "INTERNO") internos += 1;
    else if (ev.eventType === "ENVIO") envios += 1;
    else if (ev.eventType === "RECEBIMENTO") recebimentos += 1;
  }

  const onlineNodes = Array.from(processMap.values()).filter((p) => p.connected).length;
  const totalNodes = Math.max(processMap.size, 3);

  kpiTotalEl.textContent = String(events.length);
  kpiInternoEl.textContent = String(internos);
  kpiEnvioEl.textContent = String(envios);
  kpiRecebimentoEl.textContent = String(recebimentos);
  kpiNodesEl.textContent = `${onlineNodes}/${totalNodes}`;
  kpiEpochEl.textContent = `Ep #${currentEpoch}`;
}

function renderAllViews(): void {
  renderKpis();
  renderSpaceTimeDiagram(
    spacetimeDiagramEl,
    events,
    selectedEventA,
    selectedEventB,
    handleDiagramNodeClick
  );
  renderCausalityAnalyzer();
  renderEventsTable();
}

function renderAutoButton(): void {
  btnToggleAuto.textContent = autoEnabled
    ? "Automático: Ativo"
    : "Automático: Pausado";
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
      const statusLabel = proc.connected ? "Online" : "Conectando...";

      return `
        <div class="process-card card-${pid.toLowerCase()}" data-card-pid="${escapeHtml(proc.processId)}">
          <div class="card-top">
            <div class="card-id-group">
              <span class="role-icon icon-${pid.toLowerCase()}" aria-hidden="true">${roleIconSvg(pid)}</span>
              <span class="process-pill pill-${pid.toLowerCase()}">${escapeHtml(proc.processId)}</span>
              <span class="lang-tag">${escapeHtml(proc.language)}</span>
            </div>
            <span class="conn-indicator ${proc.connected ? "conn-on" : "conn-off"}">
              <span class="dot ${statusDot}"></span>${statusLabel}
            </span>
          </div>
          <h3 class="card-name">${escapeHtml(proc.processName)}</h3>
          <div class="clocks-display">
            <div class="clock-metric">
              <span class="metric-label">Lamport L<sub>${pIdx + 1}</sub></span>
              <span class="metric-value mono">${proc.lamport}</span>
            </div>
            <div class="clock-metric">
              <span class="metric-label">Vetorial V<sub>${pIdx + 1}</sub>[1..3]</span>
              <span class="metric-value metric-vector mono">${formatVectorHtml(proc.vector, pIdx)}</span>
            </div>
          </div>
          <div class="card-footer">
            <span class="vector-slot-hint mono">Posição própria: V[${pIdx}]</span>
            <button class="btn btn-outline btn-internal" data-pid="${escapeHtml(proc.processId)}">
              + Evento Interno
            </button>
          </div>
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
        if (!pid) return;
        try {
          await apiPost("/actions/internal", { processId: pid });
        } catch (err) {
          const msg = err instanceof Error ? err.message : "Erro ao disparar evento interno.";
          setFeedback(msg, true);
          showToast(msg, "error");
        }
      });
    });

  renderKpis();
}

function renderCausalityAnalyzer(): void {
  if (!selectedEventA && !selectedEventB) {
    causalityResultEl.className = "causality-box";
    causalityResultEl.innerHTML = `
      <div class="causality-placeholder">
        Selecione dois eventos (<strong>[A]</strong> e <strong>[B]</strong>) no <strong>Diagrama Espaço-Tempo</strong> ou na tabela abaixo para comprovar formalmente se <code>a &rarr; b</code> ou <code>a &#8741; b</code>.
      </div>
    `;
    return;
  }

  if (!selectedEventA || !selectedEventB) {
    const partial = selectedEventA || selectedEventB!;
    const slot = selectedEventA ? "A" : "B";
    const missing = selectedEventA ? "B" : "A";
    causalityResultEl.className = "causality-box";
    causalityResultEl.innerHTML = `
      <div class="causality-placeholder">
        <span class="slot-chip slot-${slot.toLowerCase()}">Evento ${slot}</span>
        <code>${escapeHtml(partial.eventId)}</code>
        (${escapeHtml(partial.processId)} &middot; ${partial.eventType},
        <span class="mono">L=${partial.lamportAfter}</span>,
        <span class="mono">V=[${partial.vectorAfter.join(", ")}]</span>).
        Agora selecione o evento <strong>[${missing}]</strong> no diagrama ou na tabela.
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

  const verdictBadge =
    analysis.relation === "CONCURRENT"
      ? `<span class="verdict-tag tag-concurrent">CONCORRENTES (a &#8741; b)</span>`
      : analysis.relation === "SAME"
      ? `<span class="verdict-tag tag-neutral">MESMO EVENTO</span>`
      : `<span class="verdict-tag tag-causal">RELAÇÃO CAUSAL (a &rarr; b)</span>`;

  causalityResultEl.className = `causality-box ${relationClass}`;
  causalityResultEl.innerHTML = `
    <div class="analysis-summary">
      <div class="analysis-pair-grid">
        <div class="selected-event-card sel-a">
          <div class="sel-head">
            <span class="slot-chip slot-a">A</span>
            <code class="mono">${escapeHtml(selectedEventA.eventId)}</code>
            <span class="process-pill pill-${selectedEventA.processId.toLowerCase()}">${escapeHtml(selectedEventA.processId)}</span>
            <span class="type-badge type-${selectedEventA.eventType.toLowerCase()}">${selectedEventA.eventType}</span>
          </div>
          <div class="sel-clocks mono">
            <span>L(a) = <strong>${selectedEventA.lamportAfter}</strong></span>
            <span>V(a) = <strong>[${selectedEventA.vectorAfter.join(", ")}]</strong></span>
          </div>
        </div>
        <div class="selected-event-card sel-b">
          <div class="sel-head">
            <span class="slot-chip slot-b">B</span>
            <code class="mono">${escapeHtml(selectedEventB.eventId)}</code>
            <span class="process-pill pill-${selectedEventB.processId.toLowerCase()}">${escapeHtml(selectedEventB.processId)}</span>
            <span class="type-badge type-${selectedEventB.eventType.toLowerCase()}">${selectedEventB.eventType}</span>
          </div>
          <div class="sel-clocks mono">
            <span>L(b) = <strong>${selectedEventB.lamportAfter}</strong></span>
            <span>V(b) = <strong>[${selectedEventB.vectorAfter.join(", ")}]</strong></span>
          </div>
        </div>
      </div>

      <div class="analysis-verdict">
        <div class="verdict-title-row">
          ${verdictBadge}
          <h3>${escapeHtml(analysis.headline)}</h3>
        </div>
        <p class="verdict-desc">${escapeHtml(analysis.explanation)}</p>
        <div class="vector-diff-pills">
          ${analysis.positionComparisons
            .map((cmp) => {
              const cls =
                cmp.sign === "<"
                  ? "diff-lt"
                  : cmp.sign === ">"
                  ? "diff-gt"
                  : "diff-eq";
              return `<span class="diff-pill ${cls} mono">${escapeHtml(cmp.text)}</span>`;
            })
            .join("")}
        </div>
        <div class="lamport-callout">${escapeHtml(analysis.lamportObservation)}</div>
      </div>
    </div>
  `;
}

function renderEventsTable(): void {
  const query = filterSearch.trim().toLowerCase();
  const filtered = events.filter((ev) => {
    const matchesProcess = filterProcess === "ALL" || ev.processId === filterProcess;
    const matchesType = filterEventType === "ALL" || ev.eventType === filterEventType;
    const matchesQuery =
      !query ||
      ev.eventId.toLowerCase().includes(query) ||
      ev.content.toLowerCase().includes(query) ||
      ev.peerInfo.toLowerCase().includes(query) ||
      (ev.messageId ? ev.messageId.toLowerCase().includes(query) : false);
    return matchesProcess && matchesType && matchesQuery;
  });

  eventCountEl.textContent = String(filtered.length);

  if (filtered.length === 0) {
    eventsTbodyEl.innerHTML = `
      <tr>
        <td colspan="7" class="empty-row">Nenhum evento registrado para o filtro atual.</td>
      </tr>
    `;
    return;
  }

  const reversed = [...filtered].reverse();

  eventsTbodyEl.innerHTML = reversed
    .map((ev) => {
      const pIdx = processIndexOf(ev.processId);
      const isA = selectedEventA?.eventId === ev.eventId;
      const isB = selectedEventB?.eventId === ev.eventId;
      const isNew = latestEventId === ev.eventId;
      const classes = [
        isA ? "row-selected-a" : "",
        isB ? "row-selected-b" : "",
        isNew ? "row-new" : "",
      ]
        .filter(Boolean)
        .join(" ");

      const msgBadge = ev.messageId
        ? `<code class="msg-id">${escapeHtml(ev.messageId)}</code> `
        : "";
      const rxDetails =
        ev.eventType === "RECEBIMENTO" && ev.receivedVector
          ? `<div class="rx-meta mono">msg=(L=${ev.receivedLamport}, V=[${ev.receivedVector.join(", ")}]) &middot; delay ${ev.delayMs}ms</div>`
          : "";

      return `
        <tr class="${classes}">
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
            <div class="msg-content">${msgBadge}${escapeHtml(ev.content)}</div>
            ${rxDetails}
          </td>
          <td class="mono clock-cell">
            <span class="clock-before">${ev.lamportBefore}</span>
            <span class="arrow-sep">&rarr;</span>
            <strong class="clock-after">${ev.lamportAfter}</strong>
          </td>
          <td class="mono clock-cell">
            <span class="clock-before">[${ev.vectorBefore.join(", ")}]</span>
            <span class="arrow-sep">&rarr;</span>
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
        pendingScenarioAutoPick = null;
        if (slot === "A") {
          selectedEventA = found;
          nextDiagramSlot = "B";
        } else {
          selectedEventB = found;
          nextDiagramSlot = "A";
        }
        renderAllViews();
      });
    });
}

// ---------------------------------------------------------------------------
// Chamadas HTTP e Stream SSE em Tempo Real
// ---------------------------------------------------------------------------
async function apiPost(
  path: string,
  body: Record<string, unknown> = {}
): Promise<Record<string, unknown>> {
  const response = await fetch(`${API_BASE}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = (await response.json()) as Record<string, unknown>;
  if (!response.ok) {
    throw new Error(typeof data.error === "string" ? data.error : "Erro na requisição");
  }
  return data;
}

function connectSse(): void {
  const source = new EventSource(`${API_BASE}/stream`);

  source.onopen = () => {
    connectionBadgeTextEl.textContent = "SSE Conectado";
    connectionBadgeEl.className = "badge badge-online";
  };

  source.onerror = () => {
    connectionBadgeTextEl.textContent = "Reconectando...";
    connectionBadgeEl.className = "badge badge-offline";
  };

  source.onmessage = (msg) => {
    let payload: { type: string; data: unknown };
    try {
      payload = JSON.parse(msg.data) as { type: string; data: unknown };
    } catch {
      return;
    }

    if (payload.type === "init") {
      const initData = payload.data as InitialStatePayload;
      brokerLabelEl.textContent = initData.brokerUrl;
      autoEnabled = initData.autoEnabled;
      currentEpoch = typeof initData.epoch === "number" ? initData.epoch : 0;
      processMap.clear();
      for (const p of initData.processes) {
        processMap.set(p.processId, p);
      }
      events = (initData.events || []).slice(-MAX_FRONTEND_EVENTS);
      latestEventId = null;
      renderAutoButton();
      renderProcessCards();
      renderAllViews();
      return;
    }

    if (payload.type === "status") {
      const status = payload.data as ProcessStatus;
      const prev = processMap.get(status.processId);
      processMap.set(status.processId, status);
      if (typeof status.epoch === "number" && status.epoch > currentEpoch) {
        currentEpoch = status.epoch;
      }
      if (status.processId === "P3") {
        autoEnabled = status.autoEnabled;
        renderAutoButton();
      }
      renderProcessCards();
      if (prev && prev.lamport !== status.lamport) {
        flashProcessCard(status.processId);
      }
      return;
    }

    if (payload.type === "event") {
      const ev = payload.data as ClockEventLog;
      const alreadyExists = events.some(
        (existing) => existing.eventId === ev.eventId && existing.epoch === ev.epoch
      );
      if (!alreadyExists) {
        events.push(ev);
        if (events.length > MAX_FRONTEND_EVENTS) {
          events.shift();
        }
        latestEventId = ev.eventId;
        renderAllViews();
        tryAutoSelectScenarioPair();
      }
      return;
    }

    if (payload.type === "broker") {
      const brokerData = payload.data as { brokerUrl?: string };
      if (brokerData?.brokerUrl) {
        brokerLabelEl.textContent = brokerData.brokerUrl;
      }
      return;
    }

    if (payload.type === "reset") {
      const resetData = payload.data as { epoch?: number };
      if (typeof resetData?.epoch === "number") {
        currentEpoch = resetData.epoch;
      }
      events = [];
      latestEventId = null;
      selectedEventA = null;
      selectedEventB = null;
      nextDiagramSlot = "A";
      pendingScenarioAutoPick = null;
      renderAllViews();
    }
  };
}

// ---------------------------------------------------------------------------
// Eventos de Interação do Usuário
// ---------------------------------------------------------------------------
btnTheme.addEventListener("click", () => {
  const current = document.documentElement.getAttribute("data-theme") === "light" ? "light" : "dark";
  applyTheme(current === "dark" ? "light" : "dark");
});

selectFrom.addEventListener("change", syncTargetOptions);

sendForm.addEventListener("submit", async (e) => {
  e.preventDefault();
  const fromId = selectFrom.value;
  const targetId = selectTo.value;
  if (fromId === targetId) {
    const msg = "Escolha um processo de destino diferente do processo de origem.";
    setFeedback(msg, true);
    showToast(msg, "error");
    return;
  }
  const content = inputContent.value.trim() || undefined;
  const rawDelay = inputDelay.value.trim();
  const simulatedDelayMs = rawDelay === "" ? undefined : Number(rawDelay);

  try {
    await apiPost("/actions/send", { fromId, targetId, content, simulatedDelayMs });
    inputContent.value = "";
    const msg = `Mensagem MQTT disparada: ${fromId} → ${targetId === "ALL" ? "TODOS" : targetId}.`;
    setFeedback(msg);
    showToast(msg, "info");
  } catch (err) {
    const msg = err instanceof Error ? err.message : "Falha ao enviar mensagem MQTT.";
    setFeedback(msg, true);
    showToast(msg, "error");
  }
});

btnToggleAuto.addEventListener("click", async () => {
  try {
    await apiPost("/actions/auto", { enabled: !autoEnabled });
    showToast(!autoEnabled ? "Simulação automática retomada." : "Simulação automática pausada.", "info");
  } catch (err) {
    const msg = err instanceof Error ? err.message : "Falha ao alternar simulação automática.";
    setFeedback(msg, true);
    showToast(msg, "error");
  }
});

btnExport.addEventListener("click", () => {
  const trace = {
    exportedAtIso: new Date().toISOString(),
    broker: brokerLabelEl.textContent,
    epoch: currentEpoch,
    processes: Array.from(processMap.values()),
    events,
  };
  const blob = new Blob([JSON.stringify(trace, null, 2)], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `trace-relogios-logicos-${Date.now()}.json`;
  a.click();
  URL.revokeObjectURL(url);
  showToast(`Trace exportado (${events.length} eventos).`, "success");
});

btnReset.addEventListener("click", async () => {
  try {
    await apiPost("/actions/reset");
    const msg = "Relógios reiniciados para 0 em todos os processos e timers pendentes cancelados.";
    setFeedback(msg);
    showToast("Relógios zerados em P1, P2 e P3.", "info");
  } catch (err) {
    const msg = err instanceof Error ? err.message : "Falha ao reiniciar relógios.";
    setFeedback(msg, true);
    showToast(msg, "error");
  }
});

btnScenarioCausal.addEventListener("click", async () => {
  try {
    pendingScenarioAutoPick = "causal";
    const res = await apiPost("/scenarios/causal");
    setFeedback(
      (typeof res.description === "string" && res.description) ||
        "Cenário causal disparado! Aguardando chegada em P2..."
    );
    showToast("Cadeia causal P1 → P3 → P2 iniciada.", "info");
  } catch (err) {
    pendingScenarioAutoPick = null;
    const msg = err instanceof Error ? err.message : "Falha ao iniciar cenário causal.";
    setFeedback(msg, true);
    showToast(msg, "error");
  }
});

btnScenarioConcurrent.addEventListener("click", async () => {
  try {
    pendingScenarioAutoPick = "concurrent";
    const res = await apiPost("/scenarios/concurrent");
    setFeedback(
      (typeof res.description === "string" && res.description) ||
        "Eventos concorrentes disparados! Aguardando captura de P1 e P2..."
    );
    showToast("Cenário concorrente (P1 ∥ P2) iniciado.", "info");
  } catch (err) {
    pendingScenarioAutoPick = null;
    const msg = err instanceof Error ? err.message : "Falha ao iniciar cenário concorrente.";
    setFeedback(msg, true);
    showToast(msg, "error");
  }
});

btnClearSelection.addEventListener("click", () => {
  selectedEventA = null;
  selectedEventB = null;
  nextDiagramSlot = "A";
  pendingScenarioAutoPick = null;
  renderAllViews();
});

filterSearchEl.addEventListener("input", () => {
  filterSearch = filterSearchEl.value;
  renderEventsTable();
});

filterProcessEl.addEventListener("change", () => {
  filterProcess = filterProcessEl.value;
  renderEventsTable();
});

filterTypeEl.addEventListener("change", () => {
  filterEventType = filterTypeEl.value;
  renderEventsTable();
});

// Inicialização
initTheme();
syncTargetOptions();
connectSse();
