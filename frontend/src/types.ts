export type EventType = "INTERNO" | "ENVIO" | "RECEBIMENTO";

export interface ClockEventLog {
  eventId: string;
  epoch?: number;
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
  updatedAtIso: string;
}

export interface InitialStatePayload {
  brokerUrl: string;
  topicPrefix: string;
  autoEnabled: boolean;
  epoch?: number;
  processes: ProcessStatus[];
  events: ClockEventLog[];
}
