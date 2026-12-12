import { ClockEventLog } from "./types";

export type CausalRelation = "A_BEFORE_B" | "B_BEFORE_A" | "CONCURRENT" | "SAME";

export interface VectorPositionComparison {
  processLabel: string;
  valA: number;
  valB: number;
  sign: "<" | ">" | "=";
  text: string;
}

export interface CausalityAnalysis {
  relation: CausalRelation;
  headline: string;
  explanation: string;
  lamportObservation: string;
  positionComparisons: VectorPositionComparison[];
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

  const positionComparisons: VectorPositionComparison[] = va.map((valA, k) => {
    const valB = vb[k];
    const sign: "<" | ">" | "=" = valA < valB ? "<" : valA > valB ? ">" : "=";
    const processLabel = `P${k + 1}`;
    return {
      processLabel,
      valA,
      valB,
      sign,
      text: `${processLabel}: ${valA} ${sign} ${valB}`,
    };
  });

  if (a.eventId === b.eventId && a.epoch === b.epoch) {
    return {
      relation: "SAME",
      headline: "Mesmo Evento Selecionado",
      explanation: "Selecione dois eventos distintos para comparar seus vetores.",
      lamportObservation: `L(a) = L(b) = ${a.lamportAfter}`,
      positionComparisons,
    };
  }

  if (va.length === vb.length && va.every((val, k) => val === vb[k])) {
    return {
      relation: "SAME",
      headline: "Vetores Idênticos Detectados",
      explanation: `V(a) = V(b) = [${va.join(", ")}]. Em uma execução válida de relógios vetoriais, eventos distintos possuem timestamps vetoriais distintos.`,
      lamportObservation: `L(a) = ${a.lamportAfter}, L(b) = ${b.lamportAfter}.`,
      positionComparisons,
    };
  }

  if (isVectorStrictlyLess(va, vb)) {
    return {
      relation: "A_BEFORE_B",
      headline: `Relação Causal Comprovada: ${a.eventId} → ${b.eventId}`,
      explanation: `Para toda posição k, V(a)[k] ≤ V(b)[k] ([${va.join(", ")}] ≤ [${vb.join(", ")}]) com pelo menos uma desigualdade estrita. Logo, existe caminho causal de A até B (a aconteceu antes de b).`,
      lamportObservation: `Consistente com Lamport: L(a) = ${a.lamportAfter} < L(b) = ${b.lamportAfter} (pois a → b implica L(a) < L(b)).`,
      positionComparisons,
    };
  }

  if (isVectorStrictlyLess(vb, va)) {
    return {
      relation: "B_BEFORE_A",
      headline: `Relação Causal Comprovada: ${b.eventId} → ${a.eventId}`,
      explanation: `Para toda posição k, V(b)[k] ≤ V(a)[k] ([${vb.join(", ")}] ≤ [${va.join(", ")}]) com pelo menos uma desigualdade estrita. Logo, B precedeu causalmente A (b aconteceu antes de a).`,
      lamportObservation: `Consistente com Lamport: L(b) = ${b.lamportAfter} < L(a) = ${a.lamportAfter} (pois b → a implica L(b) < L(a)).`,
      positionComparisons,
    };
  }

  const smallerLabel = a.lamportAfter < b.lamportAfter ? "L(a) < L(b)" : "L(b) < L(a)";

  return {
    relation: "CONCURRENT",
    headline: `Eventos Concorrentes: ${a.eventId} ∥ ${b.eventId}`,
    explanation: `Nem V(a) ≤ V(b) nem V(b) ≤ V(a) ([${va.join(", ")}] vs [${vb.join(", ")}]): existem posições onde V(a) > V(b) e outras onde V(a) < V(b). Os eventos ocorreram de forma independente!`,
    lamportObservation:
      a.lamportAfter === b.lamportAfter
        ? `Lamport: L(a) = ${a.lamportAfter} e L(b) = ${b.lamportAfter}.`
        : `Limitação de Lamport evidenciada: ${smallerLabel} (L(a)=${a.lamportAfter}, L(b)=${b.lamportAfter}), porém L(x) < L(y) NÃO implica causalidade — somente o Relógio Vetorial comprova a concorrência!`,
    positionComparisons,
  };
}
