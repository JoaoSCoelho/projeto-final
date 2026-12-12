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

const MQTT_BROKER_HOST = process.env.MQTT_BROKER_HOST || "test.mosquitto.org";
const MQTT_FALLBACK_HOST = process.env.MQTT_FALLBACK_HOST || "broker.emqx.io";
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
const seenEventIds = new Set<string>();

const processStatuses = new Map<string, ProcessStatus>([
  [
    "P1",
    {
      processId: "P1",
      processName: "Sensor Ambiental (Python)",
      language: "Python",
      lamport: 0,
      vector: new Array<number>(TOTAL_PROCESSES).fill(0),
      autoEnabled,
      connected: false,
      updatedAtIso: new Date().toISOString(),
    },
  ],
  [
    "P2",
    {
      processId: "P2",
      processName: "Atuador de Controle (Python)",
      language: "Python",
      lamport: 0,
      vector: new Array<number>(TOTAL_PROCESSES).fill(0),
      autoEnabled,
      connected: false,
      updatedAtIso: new Date().toISOString(),
    },
  ],
  [
    PROCESS_ID,
    {
      processId: PROCESS_ID,
      processName: PROCESS_NAME,
      language: "TypeScript (Express)",
      lamport: 0,
      vector: new Array<number>(TOTAL_PROCESSES).fill(0),
      autoEnabled,
      connected: false,
      updatedAtIso: new Date().toISOString(),
    },
  ],
]);

// Clientes SSE conectados no Front-end
const sseClients = new Set<Response>();

function broadcastSse(type: string, data: unknown): void {
  const frame = `data: ${JSON.stringify({ type, data })}\n\n`;
  for (const res of sseClients) {
    res.write(frame);
  }
}

function randomInt(min: number, max: number): number {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

function randomChoice<T>(items: T[]): T {
  return items[Math.floor(Math.random() * items.length)];
}

// ---------------------------------------------------------------------------
// Conexão com o Broker MQTT Público (Eclipse Mosquitto + Contingência)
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
  if (await probeBroker(primaryUrl)) {
    activeBrokerUrl = primaryUrl;
    activeBrokerLabel = primaryUrl;
    return primaryUrl;
  }

  if (MQTT_FALLBACK_HOST && MQTT_FALLBACK_HOST !== MQTT_BROKER_HOST) {
    const fallbackUrl = `mqtt://${MQTT_FALLBACK_HOST}:${MQTT_BROKER_PORT}`;
    console.warn(
      `[${PROCESS_ID}] Aviso: Broker primário ${primaryUrl} indisponível/sobrecarregado no momento. ` +
        `Alternando para broker MQTT público de contingência: ${fallbackUrl}`
    );
    if (await probeBroker(fallbackUrl)) {
      activeBrokerUrl = fallbackUrl;
      activeBrokerLabel = `${fallbackUrl} (contingência de ${MQTT_BROKER_HOST})`;
      return fallbackUrl;
    }
  }

  activeBrokerUrl = primaryUrl;
  activeBrokerLabel = primaryUrl;
  return primaryUrl;
}

function publishMqtt(topic: string, payload: unknown): void {
  if (mqttClient) {
    mqttClient.publish(topic, JSON.stringify(payload), { qos: 1 });
  }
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
    updatedAtIso: new Date().toISOString(),
  };
  processStatuses.set(PROCESS_ID, ownStatus);
  broadcastSse("status", ownStatus);

  if (mqttConnected) {
    publishMqtt(TOPIC_TELEMETRY_STATUS, ownStatus);
  }
}

function recordTelemetryEvent(eventLog: ClockEventLog): void {
  if (seenEventIds.has(eventLog.eventId)) {
    return;
  }
  seenEventIds.add(eventLog.eventId);
  eventHistory.push(eventLog);
  if (eventHistory.length > MAX_EVENT_HISTORY) {
    const removed = eventHistory.shift();
    if (removed) {
      seenEventIds.delete(removed.eventId);
    }
  }
  broadcastSse("event", eventLog);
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
): ClockEventLog {
  const resolvedTarget = (
    targetId || randomChoice([...OTHER_PROCESS_IDS, "ALL"])
  ).toUpperCase();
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

  const delayMs =
    typeof payload.simulatedDelayMs === "number" && payload.simulatedDelayMs >= 0
      ? Math.floor(payload.simulatedDelayMs)
      : randomInt(DELAY_MIN_MS, DELAY_MAX_MS);

  // Simula atraso variável de rede antes da entrega ao processo local P3
  setTimeout(() => {
    deliverReceivedMessage(payload, delayMs);
  }, delayMs);
}

function deliverReceivedMessage(
  payload: ProtocolMessage,
  delayMs: number
): void {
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

  const transition = clocks.onReceiveEvent(
    payload.lamportTimestamp,
    payload.vectorTimestamp.map(Number)
  );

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

  // Caso faça parte do cenário guiado de causalidade (P1 -> P3 -> P2), encadeia envio a P2
  if (String(payload.content || "").startsWith("[Causal 1/2]")) {
    setTimeout(() => {
      executeSendEvent(
        "P2",
        "[Causal 2/2] Ordem da Central: Acionar ventilação máxima",
        300
      );
    }, 250);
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
    console.log(
      `[${PROCESS_ID}] Conectado ao broker MQTT público ${activeBrokerUrl}`
    );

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
        // Solicita que P1 e P2 publiquem seus status atuais
        publishMqtt(TOPIC_CONTROL_ALL, { action: "SYNC_STATUS" });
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
    let parsed: any;
    try {
      parsed = JSON.parse(rawBuffer.toString("utf-8"));
    } catch {
      return;
    }

    if (topic === TOPIC_UNICAST || topic === TOPIC_BROADCAST) {
      scheduleReceiveWithDelay(parsed as ProtocolMessage);
      return;
    }

    if (topic === TOPIC_TELEMETRY_EVENT) {
      if (parsed && typeof parsed.eventId === "string") {
        recordTelemetryEvent(parsed as ClockEventLog);
      }
      return;
    }

    if (topic === TOPIC_TELEMETRY_STATUS) {
      if (parsed && typeof parsed.processId === "string") {
        const status = parsed as ProcessStatus;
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

function handleControlCommand(cmd: Record<string, any>): void {
  const action = String(cmd?.action || "").toUpperCase();
  if (action === "INTERNAL_EVENT") {
    executeInternalEvent(cmd.content);
  } else if (action === "SEND_MESSAGE") {
    executeSendEvent(cmd.targetId, cmd.content, cmd.simulatedDelayMs);
  } else if (action === "SET_AUTO") {
    autoEnabled = Boolean(cmd.enabled);
    updateOwnStatus();
  } else if (action === "RESET_CLOCK") {
    clocks.reset();
    updateOwnStatus();
  } else if (action === "SYNC_STATUS") {
    updateOwnStatus();
  }
}

// Loop automático periódico de P3
function scheduleNextAutoTick(): void {
  const waitMs = randomInt(AUTO_MIN_MS, AUTO_MAX_MS);
  setTimeout(() => {
    if (autoEnabled && mqttConnected) {
      if (Math.random() < 0.45) {
        executeInternalEvent();
      } else {
        executeSendEvent();
      }
    }
    scheduleNextAutoTick();
  }, waitMs);
}

setTimeout(() => {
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
        processes: ALL_PROCESS_IDS.map((id) => processStatuses.get(id)).filter(
          Boolean
        ),
        events: eventHistory,
      },
    })}\n\n`
  );

  const heartbeat = setInterval(() => {
    res.write(": ping\n\n");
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

  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/${targetProcess}`, {
    action: "INTERNAL_EVENT",
    content,
  });
  res.json({ ok: true, dispatchedTo: targetProcess });
});

// Dispara Envio de Mensagem de qualquer processo para outro (ou ALL)
app.post("/api/actions/send", (req: Request, res: Response) => {
  const fromId = String(req.body?.fromId || PROCESS_ID).toUpperCase();
  const targetId = String(req.body?.targetId || "ALL").toUpperCase();
  const content =
    typeof req.body?.content === "string" ? req.body.content : undefined;
  const simulatedDelayMs =
    typeof req.body?.simulatedDelayMs === "number"
      ? req.body.simulatedDelayMs
      : undefined;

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
  });
  res.json({ ok: true, dispatchedFrom: fromId, targetId });
});

// Ativa ou pausa o envio periódico automático em todos os microsserviços
app.post("/api/actions/auto", (req: Request, res: Response) => {
  const enabled = Boolean(req.body?.enabled);
  autoEnabled = enabled;
  publishMqtt(TOPIC_CONTROL_ALL, { action: "SET_AUTO", enabled });
  updateOwnStatus();
  res.json({ ok: true, autoEnabled });
});

// Reinicia relógios de todos os processos e limpa histórico visual
app.post("/api/actions/reset", (_req: Request, res: Response) => {
  eventHistory.length = 0;
  seenEventIds.clear();
  clocks.reset();
  publishMqtt(TOPIC_CONTROL_ALL, { action: "RESET_CLOCK" });
  updateOwnStatus();
  broadcastSse("reset", {});
  res.json({ ok: true });
});

// Cenário Guiado 1: Demonstração de Relação Causal (a -> b -> c -> d)
app.post("/api/scenarios/causal", (_req: Request, res: Response) => {
  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/P1`, {
    action: "SEND_MESSAGE",
    targetId: PROCESS_ID,
    content: "[Causal 1/2] Alerta do Sensor: Temperatura atingiu 31.4°C",
    simulatedDelayMs: 300,
  });
  res.json({
    ok: true,
    description:
      "Cadeia causal iniciada: P1 envia alerta a P3 -> P3 recebe e envia comando a P2 -> P2 recebe.",
  });
});

// Cenário Guiado 2: Demonstração de Eventos Concorrentes (a || b)
app.post("/api/scenarios/concurrent", (_req: Request, res: Response) => {
  // Dispara simultaneamente envios independentes em P1 e P2 com atraso de rede alto (2400ms)
  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/P1`, {
    action: "SEND_MESSAGE",
    targetId: PROCESS_ID,
    content: "[Concorrente A] Amostra independente do Sensor P1",
    simulatedDelayMs: 2400,
  });
  publishMqtt(`${MQTT_TOPIC_PREFIX}/control/P2`, {
    action: "SEND_MESSAGE",
    targetId: PROCESS_ID,
    content: "[Concorrente B] Diagnóstico independente do Atuador P2",
    simulatedDelayMs: 2400,
  });
  res.json({
    ok: true,
    description:
      "Eventos concorrentes disparados simultaneamente em P1 e P2 com delay de rede de 2400ms.",
  });
});

app.listen(PORT, "0.0.0.0", () => {
  console.log(
    `=== Iniciando Microsserviço Express/TS [${PROCESS_ID}] - ${PROCESS_NAME} ===`
  );
  console.log(
    `[${PROCESS_ID}] API HTTP/SSE escutando em http://0.0.0.0:${PORT} | Broker primário: mqtt://${MQTT_BROKER_HOST}:${MQTT_BROKER_PORT}`
  );
});
