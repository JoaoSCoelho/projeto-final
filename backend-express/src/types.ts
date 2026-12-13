export type EventType = "INTERNO" | "ENVIO" | "RECEBIMENTO";

export interface ClockTransition {
  eventNumber: number;
  lamportBefore: number;
  lamportAfter: number;
  vectorBefore: number[];
  vectorAfter: number[];
}

export interface ChainAction {
  targetId: string;
  content: string;
  simulatedDelayMs?: number;
  afterReceiveDelayMs?: number;
}

export interface ProtocolMessage {
  messageId: string;
  senderId: string;
  targetId: string;
  content: string;
  lamportTimestamp: number;
  vectorTimestamp: number[];
  simulatedDelayMs?: number | null;
  epoch?: number;
  chainAction?: ChainAction;
  sentAtIso: string;
}

export interface ClockEventLog {
  eventId: string;
  epoch: number;
  processId: string;
  processName: string;
  eventType: EventType;
  messageId: string | null;
  peerInfo: string;
  content: string;
  lamportBefore: number;
  lamportAfter: number;
  vectorBefore: number[];
  vectorAfter: number[];
  receivedLamport: number | null;
  receivedVector: number[] | null;
  delayMs: number;
  timestampIso: string;
}

export interface ProcessStatus {
  processId: string;
  processName: string;
  language: string;
  lamport: number;
  vector: number[];
  autoEnabled: boolean;
  connected: boolean;
  epoch?: number;
  // Identificador da execução do contêiner (P1/P2), usado para detectar reinícios
  instanceId?: string;
  updatedAtIso: string;
}
