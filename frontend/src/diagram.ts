import { ClockEventLog } from "./types";

const MAX_DIAGRAM_EVENTS = 24;

const LANE_CONFIG: Array<{
  id: string;
  label: string;
  sublabel: string;
  color: string;
  y: number;
}> = [
  { id: "P1", label: "P1", sublabel: "Sensor", color: "#38bdf8", y: 74 },
  { id: "P2", label: "P2", sublabel: "Atuador", color: "#a78bfa", y: 180 },
  { id: "P3", label: "P3", sublabel: "Central", color: "#34d399", y: 286 },
];

const EVENT_COLORS: Record<ClockEventLog["eventType"], string> = {
  INTERNO: "#f59e0b",
  ENVIO: "#3b82f6",
  RECEBIMENTO: "#10b981",
};

function escapeXml(text: string): string {
  return text
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

export function renderSpaceTimeDiagram(
  container: HTMLElement,
  events: ClockEventLog[],
  selectedA: ClockEventLog | null,
  selectedB: ClockEventLog | null,
  onSelectNode: (eventId: string) => void
): void {
  if (events.length === 0) {
    container.innerHTML = `
      <div class="diagram-empty">
        <div class="diagram-empty-icon" aria-hidden="true">
          <svg width="28" height="28" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <circle cx="5" cy="6" r="2.5"></circle>
            <circle cx="19" cy="12" r="2.5"></circle>
            <circle cx="12" cy="18" r="2.5"></circle>
            <path d="M7.3 7l9.4 4"></path>
            <path d="M17.2 13.8l-3.4 2.8"></path>
          </svg>
        </div>
        <span>Aguardando eventos dos microsserviços para traçar o Diagrama Espaço-Tempo...</span>
      </div>
    `;
    return;
  }

  const visible = events.slice(-MAX_DIAGRAM_EVENTS);
  const leftMargin = 148;
  const stepX = 104;
  const rightPadding = 76;
  const svgWidth = Math.max(840, leftMargin + visible.length * stepX + rightPadding);
  const svgHeight = 362;
  const nodeRadius = 13;

  const laneY = new Map<string, number>();
  for (const lane of LANE_CONFIG) {
    laneY.set(lane.id, lane.y);
  }

  interface PositionedEvent {
    ev: ClockEventLog;
    x: number;
    y: number;
  }

  const positioned: PositionedEvent[] = [];
  const sendByMsgId = new Map<string, PositionedEvent>();

  visible.forEach((ev, idx) => {
    const y = laneY.get(ev.processId) ?? 180;
    const x = leftMargin + idx * stepX;
    const item: PositionedEvent = { ev, x, y };
    positioned.push(item);
    if (ev.eventType === "ENVIO" && ev.messageId) {
      sendByMsgId.set(ev.messageId, item);
    }
  });

  // Grade vertical discreta para leitura temporal
  const gridSvg = positioned
    .map(
      ({ x }) =>
        `<line x1="${x}" y1="24" x2="${x}" y2="${svgHeight - 24}" stroke="var(--diagram-grid)" stroke-width="1" />`
    )
    .join("");

  // Raias horizontais de cada processo
  const lanesSvg = LANE_CONFIG.map((lane) => {
    return `
      <g class="st-lane">
        <line x1="${leftMargin - 18}" y1="${lane.y}" x2="${svgWidth - 22}" y2="${lane.y}"
              stroke="${lane.color}" stroke-opacity="0.32" stroke-width="2" stroke-dasharray="5 5" />
        <rect x="14" y="${lane.y - 20}" width="110" height="40" rx="10"
              fill="var(--diagram-pill-bg)" stroke="${lane.color}" stroke-opacity="0.55" stroke-width="1.4" />
        <circle cx="32" cy="${lane.y}" r="4.5" fill="${lane.color}" />
        <text x="44" y="${lane.y - 2}" fill="var(--text)" font-size="12" font-weight="700">${escapeXml(lane.label)}</text>
        <text x="44" y="${lane.y + 12}" fill="var(--muted)" font-size="10">${escapeXml(lane.sublabel)}</text>
      </g>
    `;
  }).join("");

  // Setas de mensagens MQTT (ENVIO -> RECEBIMENTO) com rótulo de latência
  const arrowsSvg = positioned
    .filter((item) => item.ev.eventType === "RECEBIMENTO" && item.ev.messageId)
    .map((rxItem) => {
      const txItem = rxItem.ev.messageId ? sendByMsgId.get(rxItem.ev.messageId) : undefined;
      if (!txItem) {
        return "";
      }

      const dx = rxItem.x - txItem.x;
      const dy = rxItem.y - txItem.y;
      const dist = Math.hypot(dx, dy) || 1;
      const ux = dx / dist;
      const uy = dy / dist;

      const x1 = txItem.x + ux * (nodeRadius + 3);
      const y1 = txItem.y + uy * (nodeRadius + 3);
      const x2 = rxItem.x - ux * (nodeRadius + 7);
      const y2 = rxItem.y - uy * (nodeRadius + 7);

      const isHighlighted =
        (selectedA?.eventId === txItem.ev.eventId && selectedB?.eventId === rxItem.ev.eventId) ||
        (selectedB?.eventId === txItem.ev.eventId && selectedA?.eventId === rxItem.ev.eventId);

      const strokeColor = isHighlighted ? "#fbbf24" : "#60a5fa";
      const strokeOpacity = isHighlighted ? "1" : "0.72";
      const strokeWidth = isHighlighted ? "2.8" : "1.9";
      const markerId = isHighlighted ? "url(#arrow-highlight)" : "url(#arrow-msg)";

      const crossesMiddle = Math.abs(rxItem.y - txItem.y) > 130;
      const ctrlX = (x1 + x2) / 2 + 28;
      const ctrlY = (y1 + y2) / 2;
      const pathD = crossesMiddle
        ? `M ${x1.toFixed(1)} ${y1.toFixed(1)} Q ${ctrlX.toFixed(1)} ${ctrlY.toFixed(1)} ${x2.toFixed(1)} ${y2.toFixed(1)}`
        : `M ${x1.toFixed(1)} ${y1.toFixed(1)} L ${x2.toFixed(1)} ${y2.toFixed(1)}`;

      const labelX = crossesMiddle ? (x1 + 2 * ctrlX + x2) / 4 : (x1 + x2) / 2;
      const labelY = crossesMiddle ? (y1 + 2 * ctrlY + y2) / 4 : (y1 + y2) / 2;
      const delayTag = rxItem.ev.delayMs > 0 ? `${rxItem.ev.delayMs}ms` : "";
      const tooltip = `${rxItem.ev.messageId}: ${txItem.ev.processId} -> ${rxItem.ev.processId} (atraso ${rxItem.ev.delayMs}ms)`;

      const delayPill = delayTag
        ? `
          <rect x="${(labelX - 22).toFixed(1)}" y="${(labelY - 9).toFixed(1)}" width="44" height="16" rx="8"
                fill="var(--diagram-pill-bg)" stroke="${strokeColor}" stroke-opacity="0.5" stroke-width="1" />
          <text x="${labelX.toFixed(1)}" y="${(labelY + 2.5).toFixed(1)}" text-anchor="middle"
                fill="var(--muted)" font-size="9" class="mono">${escapeXml(delayTag)}</text>
        `
        : "";

      return `
        <g class="st-arrow">
          <path d="${pathD}" fill="none" stroke="${strokeColor}" stroke-opacity="${strokeOpacity}"
                stroke-width="${strokeWidth}" marker-end="${markerId}">
            <title>${escapeXml(tooltip)}</title>
          </path>
          ${delayPill}
        </g>
      `;
    })
    .join("");

  // Nós clicáveis com Lamport e Vetor
  const nodesSvg = positioned
    .map(({ ev, x, y }) => {
      const fill = EVENT_COLORS[ev.eventType];
      const isA = selectedA?.eventId === ev.eventId;
      const isB = selectedB?.eventId === ev.eventId;

      const selectionRing = isA
        ? `<circle cx="${x}" cy="${y}" r="${nodeRadius + 6}" fill="rgba(59,130,246,0.18)" stroke="#3b82f6" stroke-width="2.6" />`
        : isB
        ? `<circle cx="${x}" cy="${y}" r="${nodeRadius + 6}" fill="rgba(168,85,247,0.18)" stroke="#a855f7" stroke-width="2.6" />`
        : "";

      const tagBadge = isA
        ? `
          <rect x="${x + 12}" y="${y - 24}" width="18" height="16" rx="5" fill="#2563eb" />
          <text x="${x + 21}" y="${y - 12.5}" text-anchor="middle" fill="#ffffff" font-size="10" font-weight="800">A</text>
        `
        : isB
        ? `
          <rect x="${x + 12}" y="${y - 24}" width="18" height="16" rx="5" fill="#9333ea" />
          <text x="${x + 21}" y="${y - 12.5}" text-anchor="middle" fill="#ffffff" font-size="10" font-weight="800">B</text>
        `
        : "";

      const shortType =
        ev.eventType === "INTERNO" ? "I" : ev.eventType === "ENVIO" ? "E" : "R";

      const tooltip = [
        `${ev.eventId} (${ev.processId} | ${ev.eventType})`,
        ev.messageId ? `Mensagem: ${ev.messageId}` : null,
        `Conteúdo: ${ev.content}`,
        `Lamport: ${ev.lamportBefore} -> ${ev.lamportAfter}`,
        `Vetorial: [${ev.vectorBefore.join(", ")}] -> [${ev.vectorAfter.join(", ")}]`,
      ]
        .filter(Boolean)
        .join("\n");

      return `
        <g class="st-node" data-id="${escapeXml(ev.eventId)}">
          <title>${escapeXml(tooltip)}</title>
          ${selectionRing}
          <circle class="st-node-circle" cx="${x}" cy="${y}" r="${nodeRadius}" fill="${fill}" stroke="var(--diagram-node-stroke)" stroke-width="2.2" />
          <text x="${x}" y="${y + 4}" text-anchor="middle" fill="#090d16" font-size="11" font-weight="800">${shortType}</text>
          <text x="${x}" y="${y - 21}" text-anchor="middle" fill="var(--text)" font-size="10.5" font-weight="700" class="mono">L=${ev.lamportAfter}</text>
          <text x="${x}" y="${y + 30}" text-anchor="middle" fill="var(--muted)" font-size="10" class="mono">[${ev.vectorAfter.join(",")}]</text>
          ${tagBadge}
        </g>
      `;
    })
    .join("");

  container.innerHTML = `
    <svg class="st-svg" width="${svgWidth}" height="${svgHeight}" viewBox="0 0 ${svgWidth} ${svgHeight}" xmlns="http://www.w3.org/2000/svg">
      <defs>
        <marker id="arrow-msg" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
          <path d="M 0 1 L 10 5 L 0 9 z" fill="#60a5fa" />
        </marker>
        <marker id="arrow-highlight" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7.5" markerHeight="7.5" orient="auto-start-reverse">
          <path d="M 0 1 L 10 5 L 0 9 z" fill="#fbbf24" />
        </marker>
      </defs>
      ${gridSvg}
      ${lanesSvg}
      ${arrowsSvg}
      ${nodesSvg}
    </svg>
  `;

  container.querySelectorAll<SVGGElement>(".st-node").forEach((nodeEl) => {
    nodeEl.addEventListener("click", () => {
      const id = nodeEl.dataset.id;
      if (id) {
        onSelectNode(id);
      }
    });
  });

  container.scrollLeft = container.scrollWidth;
}
