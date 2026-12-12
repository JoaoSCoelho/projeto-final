import { ClockTransition } from "./types";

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
    if (processIndex < 0 || processIndex >= totalProcesses) {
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
    if (receivedVector.length !== this.totalProcesses) {
      throw new Error(
        `Tamanho do vetor recebido (${receivedVector.length}) difere de ${this.totalProcesses}`
      );
    }

    const lamportBefore = this.lamport;
    const vectorBefore = [...this.vector];

    // Regra de Lamport: L_i = max(L_i, L_m) + 1
    this.lamport = Math.max(this.lamport, receivedLamport) + 1;

    // Regra Vetorial: V_i[k] = max(V_i[k], V_m[k]) para todo k
    for (let k = 0; k < this.totalProcesses; k++) {
      this.vector[k] = Math.max(this.vector[k], Number(receivedVector[k]));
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
