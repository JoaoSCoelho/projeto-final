import cors from "cors";
import crypto from "crypto";
import express, { Request, Response } from "express";
import mqtt, { MqttClient } from "mqtt";
import { LogicalClocks } from "./clocks";
import {
  ClockEventLog,
  ClockTransition,
  EventType,
  ProcessStatus,
  ProtocolMessage,
} from "./types";

// ---------------------------------------------------------------------------
// Configurações via Variáveis de Ambiente
// ---------------------------------------------------------------------------
const PORT = Number(process.env.PORT || 3001);
const PROCESS_ID = (process.env.PROCESS_ID || "P3").trim().toUpperCase();
const TOTAL_PROCESSES = Number(process.env.TOTAL_PROCESSES || 3);
const DEFAULT_INDEX =
  PROCESS_ID.startsWith("P") && !Number.isNaN(Number(PROCESS_ID.slice(1)))
    ? Number(PROCESS_ID.slice(1)) - 1
    : 2;
const PROCESS_INDEX = Number(process.env.PROCESS_INDEX ?? DEFAULT_INDEX);
const PROCESS_NAME =
  process.env.PROCESS_NAME || "Controlador Central (Express/TS)";

const MQTT_BROKER_HOST = (process.env.MQTT_BROKER_HOST || "test.mosquitto.org").trim();
const MQTT_FALLBACK_HOST = (process.env.MQTT_FALLBACK_HOST || "").trim();
const MQTT_BROKER_PORT = Number(process.env.MQTT_BROKER_PORT || 1883);
let activeBrokerUrl = `mqtt://${MQTT_BROKER_HOST}:${MQTT_BROKER_PORT}`;
let activeBrokerLabel = activeBrokerUrl;
const MQTT_TOPIC_PREFIX = (
  process.env.MQTT_TOPIC_PREFIX || "ufba/sisdis/2026-2/relogios-logicos-iot"
).replace(/\/+$/, "");

let autoEnabled =
  (process.env.AUTO_EVENTS_ENABLED || "true").toLowerCase() === "true";
const AUTO_MIN_MS = Number(process.env.AUTO_INTERVAL_MIN_MS || 6000);
const AUTO_MAX_MS = Number(process.env.AUTO_INTERVAL_MAX_MS || 11000);
const DELAY_MIN_MS = Number(process.env.NETWORK_DELAY_MIN_MS || 400);
const DELAY_MAX_MS = Number(process.env.NETWORK_DELAY_MAX_MS || 2200);

const ALL_PROCESS_IDS = Array.from(
  { length: TOTAL_PROCESSES },
  (_, idx) => `P${idx + 1}`
);
const OTHER_PROCESS_IDS = ALL_PROCESS_IDS.filter((id) => id !== PROCESS_ID);

// Tópicos MQTT
const TOPIC_UNICAST = `${MQTT_TOPIC_PREFIX}/msg/${PROCESS_ID}`;
const TOPIC_BROADCAST = `${MQTT_TOPIC_PREFIX}/msg/ALL`;
const TOPIC_CONTROL_SELF = `${MQTT_TOPIC_PREFIX}/control/${PROCESS_ID}`;
const TOPIC_CONTROL_ALL = `${MQTT_TOPIC_PREFIX}/control/ALL`;
const TOPIC_TELEMETRY_EVENT = `${MQTT_TOPIC_PREFIX}/telemetry/event`;
const TOPIC_TELEMETRY_STATUS = `${MQTT_TOPIC_PREFIX}/telemetry/status`;

// ---------------------------------------------------------------------------
// Estado Local do Processo P3 (Relógios Lógicos) + Agregador de Observabilidade
// ---------------------------------------------------------------------------
const clocks = new LogicalClocks(PROCESS_INDEX, TOTAL_PROCESSES);

const MAX_EVENT_HISTORY = 300;
const eventHistory: ClockEventLog[] = [];
const seenEventKeys = new Set<string>();
const pendingTimers = new Set<NodeJS.Timeout>();
let clockEpoch = 0;
let autoLoopTimer: NodeJS.Timeout | null = null;
let isShuttingDown = false;

const DEFAULT_META: Record<string, { name: string; language: string }> = {
  P1: { name: "Sensor Ambiental (Python)", language: "Python" },
  P2: { name: "Atuador de Controle (Python)", language: "Python" },
  P3: { name: PROCESS_NAME, language: "TypeScript (Express)" },
};

const processStatuses = new Map<string, ProcessStatus>();
for (const pid of ALL_PROCESS_IDS) {
  const meta = DEFAULT_META[pid] || {
    name: `Nó ${pid}`,
    language: pid === PROCESS_ID ? "TypeScript (Express)" : "Python",
  };
  processStatuses.set(pid, {
    processId: pid,
    processName: pid === PROCESS_ID ? PROCESS_NAME : meta.name,
    language: pid === PROCESS_ID ? "TypeScript (Express)" : meta.language,
    lamport: 0,
    vector: new Array<number>(TOTAL_PROCESSES).fill(0),
    autoEnabled,
    connected: false,
    epoch: clockEpoch,
    updatedAtIso: new Date().toISOString(),
  });
}

// Clientes SSE conectados no Front-end
const sseClients = new Set<Response>();

function broadcastSse(type: string, data: unknown): void {
  const frame = `data: ${JSON.stringify({ type, data })}\n\n`;
  for (const res of Array.from(sseClients)) {
    try {
      res.write(frame);
    } catch {
      sseClients.delete(res);
    }
  }
}

function scheduleManagedTimer(fn: () => void, delayMs: number): NodeJS.Timeout {
  const timer = setTimeout(() => {
    pendingTimers.delete(timer);
    if (!isShuttingDown) {
      fn();
    }
  }, delayMs);
  pendingTimers.add(timer);
  return timer;
}

function cancelAllPendingTimers(): void {
  for (const timer of pendingTimers) {
    clearTimeout(timer);
  }
  pendingTimers.clear();
}

function randomInt(min: number, max: number): number {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

function randomChoice<T>(items: T[]): T {
  return items[Math.floor(Math.random() * items.length)];
}

// ---------------------------------------------------------------------------
// Conexão com o Broker MQTT (Local no Docker ou Público com Contingência)
// ---------------------------------------------------------------------------
const clientId = `sisdis-${PROCESS_ID.toLowerCase()}-${crypto.randomBytes(4).toString("hex")}`;
let mqttClient: MqttClient | null = null;
let mqttConnected = false;

function probeBroker(url: string, timeoutMs = 4000): Promise<boolean> {
  return new Promise((resolve) => {
    let settled = false;
    const probe = mqtt.connect(url, {
      clientId: `sisdis-probe-${PROCESS_ID.toLowerCase()}-${crypto.randomBytes(3).toString("hex")}`,
      clean: true,
      reconnectPeriod: 0,
      connectTimeout: timeoutMs,
    });

    const finish = (ok: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      probe.end(true);
      resolve(ok);
    };

    const timer = setTimeout(() => finish(false), timeoutMs);
    probe.on("connect", () => finish(true));
    probe.on("error", () => finish(false));
    probe.on("close", () => finish(false));
  });
}

async function resolveBrokerUrl(): Promise<string> {
  const primaryUrl = `mqtt://${MQTT_BROKER_HOST}:${MQTT_BROKER_PORT}`;
  if (!MQTT_FALLBACK_HOST || MQTT_FALLBACK_HOST === MQTT_BROKER_HOST) {
    activeBrokerUrl = primaryUrl;
    activeBrokerLabel = primaryUrl;
    return primaryUrl;
  }

  if (await probeBroker(primaryUrl)) {
    activeBrokerUrl = primaryUrl;
    activeBrokerLabel = primaryUrl;
    return primaryUrl;
  }

  const fallbackUrl = `mqtt://${MQTT_FALLBACK_HOST}:${MQTT_BROKER_PORT}`;
  console.warn(
    `[${PROCESS_ID}] Aviso: Broker primário ${primaryUrl} indisponível/sobrecarregado no momento. ` +
      `Alternando para broker MQTT de contingência: ${fallbackUrl}`
  );
  if (await probeBroker(fallbackUrl)) {
    activeBrokerUrl = fallbackUrl;
    activeBrokerLabel = `${fallbackUrl} (contingência de ${MQTT_BROKER_HOST})`;
    return fallbackUrl;
  }

  activeBrokerUrl = primaryUrl;
  activeBrokerLabel = primaryUrl;
  return primaryUrl;
}

function publishMqtt(topic: string, payload: unknown): boolean {
  if (!mqttClient || !mqttConnected) {
    return false;
  }
  mqttClient.publish(topic, JSON.stringify(payload), { qos: 1 });
  return true;
}

function updateOwnStatus(): void {
  const snap = clocks.snapshot();
  const ownStatus: ProcessStatus = {
    processId: PROCESS_ID,
    processName: PROCESS_NAME,
    language: "TypeScript (Express)",
    lamport: snap.lamport,
    vector: snap.vector,
    autoEnabled,
    connected: mqttConnected,
    epoch: clockEpoch,
    updatedAtIso: new Date().toISOString(),
  };
  processStatuses.set(PROCESS_ID, ownStatus);
  broadcastSse("status", ownStatus);

  if (mqttConnected) {
    publishMqtt(TOPIC_TELEMETRY_STATUS, ownStatus);
  }
}

function recordTelemetryEvent(eventLog: ClockEventLog): void {
  const eventEpoch = typeof eventLog.epoch === "number" ? eventLog.epoch : clockEpoch;
  if (eventEpoch < clockEpoch) {
    return;
  }

  const dedupeKey = `${eventEpoch}:${eventLog.eventId}`;
  if (seenEventKeys.has(dedupeKey)) {
    return;
  }
  seenEventKeys.add(dedupeKey);

  const normalizedLog: ClockEventLog = {
    ...eventLog,
    epoch: eventEpoch,
  };
  eventHistory.push(normalizedLog);
  if (eventHistory.length > MAX_EVENT_HISTORY) {
    const removed = eventHistory.shift();
    if (removed) {
      seenEventKeys.delete(`${removed.epoch}:${removed.eventId}`);
    }
  }
  broadcastSse("event", normalizedLog);
}

function formatAndEmitOwnEvent(
  transition: ClockTransition,
  eventType: EventType,
  messageId: string | null,
  peerInfo: string,
  content: string,
  receivedLamport: number | null = null,
  receivedVector: number[] | null = null,
  delayMs = 0
): ClockEventLog {
  const eventLog: ClockEventLog = {
    eventId: `evt-${PROCESS_ID}-${String(transition.eventNumber).padStart(4, "0")}`,
    epoch: clockEpoch,
    processId: PROCESS_ID,
    processName: PROCESS_NAME,
    eventType,
    messageId,
    peerInfo,
    content,
    lamportBefore: transition.lamportBefore,
    lamportAfter: transition.lamportAfter,
    vectorBefore: transition.vectorBefore,
    vectorAfter: transition.vectorAfter,
    receivedLamport,
    receivedVector,
    delayMs,
    timestampIso: new Date().toISOString(),
  };

  const msgTag = messageId ? `[${messageId}] ` : "";
  const rxExtra =
    eventType === "RECEBIMENTO"
      ? ` | msg_clock=(L=${receivedLamport}, V=[${receivedVector?.join(", ")}]) | delay=${delayMs}ms`
      : "";

  console.log(
    `[${PROCESS_ID} | ${eventType.padEnd(11)}] ${peerInfo} | ${msgTag}"${content}" | ` +
      `Lamport: ${eventLog.lamportBefore} -> ${eventLog.lamportAfter} | ` +
      `Vetorial: [${eventLog.vectorBefore.join(", ")}] -> [${eventLog.vectorAfter.join(", ")}]${rxExtra}`
  );

  recordTelemetryEvent(eventLog);
  updateOwnStatus();

  if (mqttConnected) {
    publishMqtt(TOPIC_TELEMETRY_EVENT, eventLog);
  }

  return eventLog;
}

// ---------------------------------------------------------------------------
// Os 3 Eventos Clássicos no Processo P3: INTERNO, ENVIO e RECEBIMENTO
// ---------------------------------------------------------------------------
function sampleInternalDescription(): string {
  return randomChoice([
    "Consolidação local de regras de alarme IoT",
    "Verificação interna de limites operacionais",
    "Auditoria local de latência dos sensores",
    "Atualização interna de janela de monitoramento",
  ]);
}

function sampleOutgoingContent(targetId: string): string {
  return randomChoice([
    `Solicitação de status operacional para ${targetId}`,
    `Ajuste de setpoint térmico enviado a ${targetId}`,
    `Sincronização de parâmetros de controle (${targetId})`,
  ]);
}

function executeInternalEvent(customContent?: string): ClockEventLog {
  const content = customContent?.trim() || sampleInternalDescription();
  const transition = clocks.onInternalEvent();
  return formatAndEmitOwnEvent(transition, "INTERNO", null, "Local", content);
}

function executeSendEvent(
  targetId?: string,
  customContent?: string,
  simulatedDelayMs?: number | null
): ClockEventLog | null {
  if (!mqttConnected) {
    console.warn(`[${PROCESS_ID}] Envio ignorado: cliente MQTT desconectado.`);
    return null;
  }

  const resolvedTarget = (
    targetId || randomChoice([...OTHER_PROCESS_IDS, "ALL"])
  ).toUpperCase();
  if (resolvedTarget === PROCESS_ID) {
    return null;
  }

  const content =
    customContent?.trim() || sampleOutgoingContent(resolvedTarget);
  const messageId = `msg-${crypto.randomBytes(3).toString("hex")}`;

  const topic =
    resolvedTarget === "ALL"
      ? TOPIC_BROADCAST
      : `${MQTT_TOPIC_PREFIX}/msg/${resolvedTarget}`;
  const peerInfo =
    resolvedTarget === "ALL"
      ? `${PROCESS_ID} -> TODOS`
      : `${PROCESS_ID} -> ${resolvedTarget}`;

  const transition = clocks.onSendEvent();

  const payload: ProtocolMessage = {
    messageId,
    senderId: PROCESS_ID,
    targetId: resolvedTarget,
    content,
    lamportTimestamp: transition.lamportAfter,
    vectorTimestamp: transition.vectorAfter,
    simulatedDelayMs: simulatedDelayMs ?? null,
    epoch: clockEpoch,
    sentAtIso: new Date().toISOString(),
  };

  publishMqtt(topic, payload);

  return formatAndEmitOwnEvent(
    transition,
    "ENVIO",
    messageId,
    peerInfo,
    content
  );
}

function scheduleReceiveWithDelay(payload: ProtocolMessage): void {
  const senderId = String(payload.senderId || "").toUpperCase();
  if (!senderId || senderId === PROCESS_ID) {
    return;
  }

  if (typeof payload.epoch === "number" && payload.epoch < clockEpoch) {
    return;
  }

  const scheduledEpoch = clockEpoch;
  const delayMs =
    typeof payload.simulatedDelayMs === "number" &&
    Number.isFinite(payload.simulatedDelayMs) &&
    payload.simulatedDelayMs >= 0
      ? Math.min(Math.floor(payload.simulatedDelayMs), 10000)
      : randomInt(DELAY_MIN_MS, DELAY_MAX_MS);

  // Simula atraso variável de rede antes da entrega ao processo local P3
  scheduleManagedTimer(() => {
    deliverReceivedMessage(payload, delayMs, scheduledEpoch);
  }, delayMs);
}

function deliverReceivedMessage(
  payload: ProtocolMessage,
  delayMs: number,
  scheduledEpoch: number
): void {
  // Descarta entregas pendentes de épocas anteriores a um reset
  if (scheduledEpoch !== clockEpoch) {
    return;
  }
  if (typeof payload.epoch === "number" && payload.epoch < clockEpoch) {
    return;
  }

  if (
    typeof payload.lamportTimestamp !== "number" ||
    !Array.isArray(payload.vectorTimestamp)
  ) {
    return;
  }

  const senderId = String(payload.senderId).toUpperCase();
  const targetId = String(payload.targetId || PROCESS_ID).toUpperCase();
  const peerInfo =
    targetId === "ALL"
      ? `De ${senderId} -> TODOS (${PROCESS_ID})`
      : `De ${senderId} -> ${PROCESS_ID}`;

  let transition: ClockTransition;
  try {
    transition = clocks.onReceiveEvent(
      payload.lamportTimestamp,
      payload.vectorTimestamp.map(Number)
    );
  } catch (err) {
    console.warn(
      `[${PROCESS_ID}] Mensagem MQTT com timestamp inválido ignorada (${payload.messageId}):`,
      err instanceof Error ? err.message : String(err)
    );
    return;
  }

  formatAndEmitOwnEvent(
    transition,
    "RECEBIMENTO",
    payload.messageId || "msg-sem-id",
    peerInfo,
    payload.content || "",
    payload.lamportTimestamp,
    payload.vectorTimestamp.map(Number),
    delayMs
  );

  // Caso possua encadeamento causal explícito (ex.: cenário guiado P1 -> P3 -> P2)
  const chain = payload.chainAction;
  if (chain && typeof chain.targetId === "string" && typeof chain.content === "string") {
    const chainDelay =
      typeof chain.afterReceiveDelayMs === "number" && chain.afterReceiveDelayMs >= 0
        ? Math.min(chain.afterReceiveDelayMs, 5000)
        : 250;
    const expectedEpoch = clockEpoch;
    scheduleManagedTimer(() => {
      if (expectedEpoch === clockEpoch) {
        executeSendEvent(
          chain.targetId,
          chain.content,
          chain.simulatedDelayMs ?? 350
        );
      }
    }, chainDelay);
  }
}

// ---------------------------------------------------------------------------
// Inicialização e Eventos do Cliente MQTT
// ---------------------------------------------------------------------------
async function initMqtt(): Promise<void> {
  const chosenUrl = await resolveBrokerUrl();
  const client = mqtt.connect(chosenUrl, {
    clientId,
    clean: true,
    reconnectPeriod: 2000,
    connectTimeout: 10000,
  });
  mqttClient = client;

  client.on("connect", () => {
    mqttConnected = true;
    console.log(`[${PROCESS_ID}] Conectado ao broker MQTT ${activeBrokerUrl}`);

    client.subscribe(
      [
        TOPIC_UNICAST,
        TOPIC_BROADCAST,
        TOPIC_CONTROL_SELF,
        TOPIC_CONTROL_ALL,
        TOPIC_TELEMETRY_EVENT,
        TOPIC_TELEMETRY_STATUS,
      ],
      { qos: 1 },
      (err) => {
        if (err) {
          console.error(`[${PROCESS_ID}] Erro ao assinar tópicos MQTT:`, err);
          return;
        }
        updateOwnStatus();
        broadcastSse("broker", { brokerUrl: activeBrokerLabel });
        // Solicita que P1 e P2 publiquem seus status atuais e sincronizem a época
        publishMqtt(TOPIC_CONTROL_ALL, {
          action: "SYNC_STATUS",
          epoch: clockEpoch,
          originProcessId: PROCESS_ID,
        });
      }
    );
  });

  client.on("reconnect", () => {
    console.log(`[${PROCESS_ID}] Reconectando ao broker MQTT...`);
  });

  client.on("close", () => {
    mqttConnected = false;
    updateOwnStatus();
  });

  client.on("error", (err) => {
    console.error(`[${PROCESS_ID}] Erro MQTT:`, err.message);
  });

  client.on("message", (topic: string, rawBuffer: Buffer) => {
    let parsed: Record<string, unknown>;
    try {
      const candidate = JSON.parse(rawBuffer.toString("utf-8"));
      if (!candidate || typeof candidate !== "object") {
        return;
      }
      parsed = candidate as Record<string, unknown>;
    } catch {
      return;
    }

    if (topic === TOPIC_UNICAST || topic === TOPIC_BROADCAST) {
      scheduleReceiveWithDelay(parsed as unknown as ProtocolMessage);
      return;
    }

    if (topic === TOPIC_TELEMETRY_EVENT) {
      if (typeof parsed.eventId === "string") {
        recordTelemetryEvent(parsed as unknown as ClockEventLog);
      }
      return;
    }

    if (topic === TOPIC_TELEMETRY_STATUS) {
      if (typeof parsed.processId === "string") {
        const status = parsed as unknown as ProcessStatus;
        if (typeof status.epoch === "number" && status.epoch < clockEpoch) {
          return;
        }
        processStatuses.set(status.processId, status);
        broadcastSse("status", status);
      }
      return;
    }

    if (topic === TOPIC_CONTROL_SELF || topic === TOPIC_CONTROL_ALL) {
      handleControlCommand(parsed);
    }
  });
}

void initMqtt();

function handleControlCommand(cmd: Record<string, unknown>): void {
  // Evita reprocessar comandos em broadcast originados pelo próprio P3
  if (cmd.originProcessId === PROCESS_ID) {
    return;
  }

  const action = String(cmd.action || "").toUpperCase();
  if (action === "INTERNAL_EVENT") {
    executeInternalEvent(
      typeof cmd.content === "string" ? cmd.content : undefined
    );
  } else if (action === "SEND_MESSAGE") {
    executeSendEvent(
      typeof cmd.targetId === "string" ? cmd.targetId : undefined,
      typeof cmd.content === "string" ? cmd.content : undefined,
      typeof cmd.simulatedDelayMs === "number" ? cmd.simulatedDelayMs : undefined
    );
  } else if (action === "SET_AUTO") {
    autoEnabled = Boolean(cmd.enabled);
    updateOwnStatus();
  } else if (action === "RESET_CLOCK") {
    cancelAllPendingTimers();
    const reqEpoch = typeof cmd.epoch === "number" ? cmd.epoch : clockEpoch + 1;
    clockEpoch = Math.max(clockEpoch + 1, reqEpoch);
    clocks.reset();
    updateOwnStatus();
  } else if (action === "SYNC_STATUS") {
    updateOwnStatus();
  }
}

// Loop automático periódico de P3
function scheduleNextAutoTick(): void {
  if (isShuttingDown) {
    return;
  }
  const waitMs = randomInt(AUTO_MIN_MS, AUTO_MAX_MS);
  autoLoopTimer = setTimeout(() => {
    if (autoEnabled && mqttConnected && !isShuttingDown) {
      if (Math.random() < 0.45) {
        executeInternalEvent();
      } else {
        executeSendEvent();
      }
    }
    scheduleNextAutoTick();
  }, waitMs);
}

autoLoopTimer = setTimeout(() => {
  scheduleNextAutoTick();
}, 3500);

// ---------------------------------------------------------------------------
// API HTTP + SSE (Express) para o Painel Web em TypeScript
// ---------------------------------------------------------------------------
const app = express();
app.use(cors());
app.use(express.json());

app.get("/api/health", (_req: Request, res: Response) => {
  res.json({
    ok: true,
    processId: PROCESS_ID,
    mqttConnected,
    broker: activeBrokerLabel,
    epoch: clockEpoch,
  });
});

app.get("/api/state", (_req: Request, res: Response) => {
  const processes = ALL_PROCESS_IDS.map((id) => processStatuses.get(id)).filter(
    Boolean
  );
  res.json({
    brokerUrl: activeBrokerLabel,
    topicPrefix: MQTT_TOPIC_PREFIX,
    autoEnabled,
    epoch: clockEpoch,
    processes,
    events: eventHistory,
  });
});

app.get("/api/stream", (req: Request, res: Response) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders?.();

  sseClients.add(res);

  // Envia snapshot inicial imediatamente ao conectar
  res.write(
    `data: ${JSON.stringify({
      type: "init",
      data: {
        brokerUrl: activeBrokerLabel,
        topicPrefix: MQTT_TOPIC_PREFIX,
        autoEnabled,
        epoch: clockEpoch,
        processes: ALL_PROCESS_IDS.map((id) => processStatuses.get(id)).filter(
          Boolean
        ),
        events: eventHistory,
      },
    })}\n\n`
  );

  const heartbeat = setInterval(() => {
    try {
      res.write(": ping\n\n");
    } catch {
      clearInterval(heartbeat);
      sseClients.delete(res);
    }
  }, 15000);

  req.on("close", () => {
    clearInterval(heartbeat);
    sseClients.delete(res);
  });
});

// Dispara Evento Interno em P1, P2 ou P3
app.post("/api/actions/internal", (req: Request, res: Response) => {
  const targetProcess = String(req.body?.processId || PROCESS_ID).toUpperCase();
  const content =
    typeof req.body?.content === "string" ? req.body.content : undefined;

  if (!ALL_PROCESS_IDS.includes(targetProcess)) {
    res.status(400).json({ error: `Processo inválido: ${targetProcess}` });
    return;
  }

  if (targetProcess === PROCESS_ID) {
    const event = executeInternalEvent(content);
    res.json({ ok: true, event });
    return;
  }

  if (!mqttConnected) {
    res
      .status(503)
      .json({ error: "Broker MQTT ainda não conectado. Aguarde alguns segundos." });
    return;
  }

  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/${targetProcess}`, {
    action: "INTERNAL_EVENT",
    content,
    originProcessId: PROCESS_ID,
  });
  res.json({ ok: true, dispatchedTo: targetProcess });
});

// Dispara Envio de Mensagem de qualquer processo para outro (ou ALL)
app.post("/api/actions/send", (req: Request, res: Response) => {
  const fromId = String(req.body?.fromId || PROCESS_ID).toUpperCase();
  const targetId = String(req.body?.targetId || "ALL").toUpperCase();
  const content =
    typeof req.body?.content === "string" ? req.body.content : undefined;

  let simulatedDelayMs: number | undefined;
  if (
    req.body?.simulatedDelayMs !== undefined &&
    req.body?.simulatedDelayMs !== null &&
    req.body?.simulatedDelayMs !== ""
  ) {
    const parsedDelay = Number(req.body.simulatedDelayMs);
    if (!Number.isFinite(parsedDelay) || parsedDelay < 0 || parsedDelay > 10000) {
      res
        .status(400)
        .json({ error: "Atraso simulado deve estar entre 0 e 10000 ms." });
      return;
    }
    simulatedDelayMs = Math.floor(parsedDelay);
  }

  if (!ALL_PROCESS_IDS.includes(fromId)) {
    res.status(400).json({ error: `Processo de origem inválido: ${fromId}` });
    return;
  }
  if (targetId !== "ALL" && !ALL_PROCESS_IDS.includes(targetId)) {
    res.status(400).json({ error: `Destino inválido: ${targetId}` });
    return;
  }
  if (fromId === targetId) {
    res
      .status(400)
      .json({ error: "Origem e destino devem ser processos distintos." });
    return;
  }
  if (!mqttConnected) {
    res
      .status(503)
      .json({ error: "Broker MQTT ainda não conectado. Aguarde alguns segundos." });
    return;
  }

  if (fromId === PROCESS_ID) {
    const event = executeSendEvent(targetId, content, simulatedDelayMs);
    res.json({ ok: true, event });
    return;
  }

  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/${fromId}`, {
    action: "SEND_MESSAGE",
    targetId,
    content,
    simulatedDelayMs,
    originProcessId: PROCESS_ID,
  });
  res.json({ ok: true, dispatchedFrom: fromId, targetId });
});

// Ativa ou pausa o envio periódico automático em todos os microsserviços
app.post("/api/actions/auto", (req: Request, res: Response) => {
  const enabled = Boolean(req.body?.enabled);
  autoEnabled = enabled;
  publishMqtt(TOPIC_CONTROL_ALL, {
    action: "SET_AUTO",
    enabled,
    originProcessId: PROCESS_ID,
  });
  updateOwnStatus();
  res.json({ ok: true, autoEnabled });
});

// Reinicia relógios de todos os processos, cancela timers pendentes e limpa histórico
app.post("/api/actions/reset", (_req: Request, res: Response) => {
  cancelAllPendingTimers();
  clockEpoch += 1;
  eventHistory.length = 0;
  seenEventKeys.clear();
  clocks.reset();

  // Zera imediatamente o estado em cache de todos os nós para feedback instantâneo na UI
  for (const pid of ALL_PROCESS_IDS) {
    const current = processStatuses.get(pid);
    if (current) {
      const zeroed: ProcessStatus = {
        ...current,
        lamport: 0,
        vector: new Array<number>(TOTAL_PROCESSES).fill(0),
        epoch: clockEpoch,
        updatedAtIso: new Date().toISOString(),
      };
      processStatuses.set(pid, zeroed);
      broadcastSse("status", zeroed);
    }
  }

  publishMqtt(TOPIC_CONTROL_ALL, {
    action: "RESET_CLOCK",
    epoch: clockEpoch,
    originProcessId: PROCESS_ID,
  });
  broadcastSse("reset", { epoch: clockEpoch });
  res.json({ ok: true, epoch: clockEpoch });
});

// Cenário Guiado 1: Demonstração de Relação Causal (P1 -> P3 -> P2)
app.post("/api/scenarios/causal", (_req: Request, res: Response) => {
  if (!mqttConnected) {
    res
      .status(503)
      .json({ error: "Broker MQTT ainda não conectado. Aguarde alguns segundos." });
    return;
  }

  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/P1`, {
    action: "SEND_MESSAGE",
    targetId: PROCESS_ID,
    content: "[Causal 1/2] Alerta do Sensor: Temperatura atingiu 31.4°C",
    simulatedDelayMs: 350,
    originProcessId: PROCESS_ID,
    chainAction: {
      targetId: "P2",
      content: "[Causal 2/2] Ordem da Central: Acionar ventilação máxima",
      simulatedDelayMs: 350,
      afterReceiveDelayMs: 250,
    },
  });
  res.json({
    ok: true,
    scenario: "causal",
    description:
      "Cadeia causal iniciada: P1 envia alerta a P3 -> P3 recebe e envia comando a P2 -> P2 recebe (a -> b).",
  });
});

// Cenário Guiado 2: Demonstração de Eventos Concorrentes (a || b) com L(a) != L(b)
app.post("/api/scenarios/concurrent", (_req: Request, res: Response) => {
  if (!mqttConnected) {
    res
      .status(503)
      .json({ error: "Broker MQTT ainda não conectado. Aguarde alguns segundos." });
    return;
  }

  // P1 executa um evento interno antes de enviar para que L(A) != L(B) mesmo logo após um reset,
  // evidenciando a limitação de Lamport enquanto os Relógios Vetoriais comprovam A || B.
  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/P1`, {
    action: "INTERNAL_THEN_SEND",
    internalContent: "[Concorrente Prep] Calibração prévia local no Sensor P1",
    targetId: PROCESS_ID,
    content: "[Concorrente A] Amostra independente do Sensor P1",
    simulatedDelayMs: 2200,
    originProcessId: PROCESS_ID,
  });
  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/P2`, {
    action: "SEND_MESSAGE",
    targetId: PROCESS_ID,
    content: "[Concorrente B] Diagnóstico independente do Atuador P2",
    simulatedDelayMs: 2200,
    originProcessId: PROCESS_ID,
  });
  res.json({
    ok: true,
    scenario: "concurrent",
    description:
      "Eventos concorrentes disparados em P1 (interno + envio) e P2 (envio) com atraso de 2200ms.",
  });
});

const server = app.listen(PORT, "0.0.0.0", () => {
  console.log(
    `=== Iniciando Microsserviço Express/TS [${PROCESS_ID}] - ${PROCESS_NAME} ===`
  );
  console.log(
    `[${PROCESS_ID}] API HTTP/SSE escutando em http://0.0.0.0:${PORT} | Broker primário: mqtt://${MQTT_BROKER_HOST}:${MQTT_BROKER_PORT}`
  );
});

function gracefulShutdown(signalName: string): void {
  if (isShuttingDown) {
    return;
  }
  isShuttingDown = true;
  console.log(`[${PROCESS_ID}] Recebido ${signalName}. Encerrando com segurança...`);
  if (autoLoopTimer) {
    clearTimeout(autoLoopTimer);
  }
  cancelAllPendingTimers();
  for (const res of sseClients) {
    try {
      res.end();
    } catch {
      // ignora erro ao encerrar stream
    }
  }
  sseClients.clear();
  mqttClient?.end(true);
  server.close(() => {
    process.exit(0);
  });
  setTimeout(() => process.exit(0), 2000).unref();
}

process.on("SIGINT", () => gracefulShutdown("SIGINT"));
process.on("SIGTERM", () => gracefulShutdown("SIGTERM"));
