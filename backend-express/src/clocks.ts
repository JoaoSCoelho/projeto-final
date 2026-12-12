import { ClockTransition } from "./types";

function assertNonNegativeInt(value: unknown, fieldName: string): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
    throw new Error(
      `${fieldName} deve ser um inteiro não negativo (recebido: ${String(value)})`
    );
  }
  return value;
}

/**
 * Implementação dos Relógios Lógicos de Lamport e Vetoriais em TypeScript.
 *
 * Regras formais:
 * - Evento Interno / Envio:
 *     L_i = L_i + 1
 *     V_i[i] = V_i[i] + 1
 * - Recebimento de mensagem (L_m, V_m):
 *     L_i = max(L_i, L_m) + 1
 *     V_i[k] = max(V_i[k], V_m[k]) para todo k
 *     V_i[i] = V_i[i] + 1
 *
 * No event loop single-thread do Node.js, todos os métodos abaixo são
 * puramente síncronos (sem `await` intermediário), garantindo execução
 * atômica sem condições de corrida no estado local.
 */
export class LogicalClocks {
  private lamport = 0;
  private vector: number[];
  private eventCounter = 0;

  constructor(
    private readonly processIndex: number,
    private readonly totalProcesses: number = 3
  ) {
    if (!Number.isInteger(totalProcesses) || totalProcesses < 1) {
      throw new Error(`totalProcesses (${totalProcesses}) deve ser >= 1`);
    }
    if (
      !Number.isInteger(processIndex) ||
      processIndex < 0 ||
      processIndex >= totalProcesses
    ) {
      throw new Error(
        `processIndex (${processIndex}) inválido para totalProcesses=${totalProcesses}`
      );
    }
    this.vector = new Array<number>(totalProcesses).fill(0);
  }

  public snapshot(): { lamport: number; vector: number[] } {
    return {
      lamport: this.lamport,
      vector: [...this.vector],
    };
  }

  public reset(): { lamport: number; vector: number[] } {
    this.lamport = 0;
    this.vector = new Array<number>(this.totalProcesses).fill(0);
    this.eventCounter = 0;
    return this.snapshot();
  }

  public onInternalEvent(): ClockTransition {
    const lamportBefore = this.lamport;
    const vectorBefore = [...this.vector];

    // Regra de Lamport: L_i = L_i + 1
    this.lamport += 1;
    // Regra Vetorial: V_i[i] = V_i[i] + 1
    this.vector[this.processIndex] += 1;
    this.eventCounter += 1;

    return {
      eventNumber: this.eventCounter,
      lamportBefore,
      lamportAfter: this.lamport,
      vectorBefore,
      vectorAfter: [...this.vector],
    };
  }

  public onSendEvent(): ClockTransition {
    const lamportBefore = this.lamport;
    const vectorBefore = [...this.vector];

    // Regra de Lamport antes do envio: L_i = L_i + 1
    this.lamport += 1;
    // Regra Vetorial antes do envio: V_i[i] = V_i[i] + 1
    this.vector[this.processIndex] += 1;
    this.eventCounter += 1;

    return {
      eventNumber: this.eventCounter,
      lamportBefore,
      lamportAfter: this.lamport,
      vectorBefore,
      vectorAfter: [...this.vector],
    };
  }

  public onReceiveEvent(
    receivedLamport: number,
    receivedVector: number[]
  ): ClockTransition {
    const validatedLamport = assertNonNegativeInt(
      receivedLamport,
      "receivedLamport"
    );
    if (!Array.isArray(receivedVector) || receivedVector.length !== this.totalProcesses) {
      throw new Error(
        `Tamanho do vetor recebido (${Array.isArray(receivedVector) ? receivedVector.length : "inválido"}) difere de ${this.totalProcesses}`
      );
    }
    const validatedVector = receivedVector.map((v, idx) =>
      assertNonNegativeInt(v, `receivedVector[${idx}]`)
    );

    const lamportBefore = this.lamport;
    const vectorBefore = [...this.vector];

    // Regra de Lamport: L_i = max(L_i, L_m) + 1
    this.lamport = Math.max(this.lamport, validatedLamport) + 1;

    // Regra Vetorial: V_i[k] = max(V_i[k], V_m[k]) para todo k
    for (let k = 0; k < this.totalProcesses; k++) {
      this.vector[k] = Math.max(this.vector[k], validatedVector[k]);
    }

    // Incrementa a própria posição: V_i[i] = V_i[i] + 1
    this.vector[this.processIndex] += 1;
    this.eventCounter += 1;

    return {
      eventNumber: this.eventCounter,
      lamportBefore,
      lamportAfter: this.lamport,
      vectorBefore,
      vectorAfter: [...this.vector],
    };
  }
}
