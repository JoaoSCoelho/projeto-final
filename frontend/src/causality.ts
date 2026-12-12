import { ClockEventLog } from "./types";

export type CausalRelation = "A_BEFORE_B" | "B_BEFORE_A" | "CONCURRENT" | "SAME";

export interface CausalityAnalysis {
  relation: CausalRelation;
  headline: string;
  explanation: string;
  lamportObservation: string;
  positionComparisons: string[];
}

/**
 * Retorna true se e somente se V1 < V2:
 *   - Para todo k: V1[k] <= V2[k]
 *   - Existe ao menos um k: V1[k] < V2[k]
 */
export function isVectorStrictlyLess(v1: number[], v2: number[]): boolean {
  if (v1.length !== v2.length) {
    return false;
  }
  const allLessOrEqual = v1.every((val, k) => val <= v2[k]);
  const someStrictlyLess = v1.some((val, k) => val < v2[k]);
  return allLessOrEqual && someStrictlyLess;
}

export function analyzeCausality(
  a: ClockEventLog,
  b: ClockEventLog
): CausalityAnalysis {
  const va = a.vectorAfter;
  const vb = b.vectorAfter;

  const positionComparisons = va.map((valA, k) => {
    const valB = vb[k];
    const sign = valA < valB ? "<" : valA > valB ? ">" : "=";
    return `P${k + 1}: ${valA} ${sign} ${valB}`;
  });

  if (a.eventId === b.eventId) {
    return {
      relation: "SAME",
      headline: "Mesmo Evento Selecionado",
      explanation: "Selecione dois eventos distintos para comparar seus vetores.",
      lamportObservation: `L(a) = L(b) = ${a.lamportAfter}`,
      positionComparisons,
    };
  }

  if (isVectorStrictlyLess(va, vb)) {
    return {
      relation: "A_BEFORE_B",
      headline: `Relação Causal Comprovada: ${a.eventId} → ${b.eventId} (a aconteceu antes de b)`,
      explanation: `Para toda posição k, V(a)[k] ≤ V(b)[k] ([${va.join(", ")}] ≤ [${vb.join(", ")}]) com pelo menos uma desigualdade estrita. Logo, há caminho causal de A até B.`,
      lamportObservation: `Consistente com Lamport: L(a) = ${a.lamportAfter} < L(b) = ${b.lamportAfter} (pois a → b implica L(a) < L(b)).`,
      positionComparisons,
    };
  }

  if (isVectorStrictlyLess(vb, va)) {
    return {
      relation: "B_BEFORE_A",
      headline: `Relação Causal Comprovada: ${b.eventId} → ${a.eventId} (b aconteceu antes de a)`,
      explanation: `Para toda posição k, V(b)[k] ≤ V(a)[k] ([${vb.join(", ")}] ≤ [${va.join(", ")}]) com pelo menos uma desigualdade estrita. Logo, B precedeu causalmente A.`,
      lamportObservation: `Consistente com Lamport: L(b) = ${b.lamportAfter} < L(a) = ${a.lamportAfter} (pois b → a implica L(b) < L(a)).`,
      positionComparisons,
    };
  }

  return {
    relation: "CONCURRENT",
    headline: `Eventos Concorrentes: ${a.eventId} ∥ ${b.eventId} (sem relação causal)`,
    explanation: `Nem V(a) ≤ V(b) nem V(b) ≤ V(a) ([${va.join(", ")}] vs [${vb.join(", ")}]): existem posições onde V(a) > V(b) e outras onde V(a) < V(b). Os eventos ocorreram de forma independente!`,
    lamportObservation:
      a.lamportAfter === b.lamportAfter
        ? `Lamport: L(a) = ${a.lamportAfter} e L(b) = ${b.lamportAfter}.`
        : `Observe a limitação de Lamport: L(a) = ${a.lamportAfter} ≠ L(b) = ${b.lamportAfter}, mas L(x) < L(y) NÃO implica causalidade — somente o Relógio Vetorial comprova a concorrência!`,
    positionComparisons,
  };
}
