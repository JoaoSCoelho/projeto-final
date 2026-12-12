import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { LogicalClocks } from "./clocks";

function isVectorStrictlyLess(v1: number[], v2: number[]): boolean {
  return (
    v1.length === v2.length &&
    v1.every((val, k) => val <= v2[k]) &&
    v1.some((val, k) => val < v2[k])
  );
}

describe("LogicalClocks (Lamport & Vetorial)", () => {
  it("aplica corretamente as regras de evento interno e envio", () => {
    const p3 = new LogicalClocks(2, 3);

    const t1 = p3.onInternalEvent();
    assert.equal(t1.lamportBefore, 0);
    assert.equal(t1.lamportAfter, 1);
    assert.deepEqual(t1.vectorBefore, [0, 0, 0]);
    assert.deepEqual(t1.vectorAfter, [0, 0, 1]);

    const t2 = p3.onSendEvent();
    assert.equal(t2.lamportBefore, 1);
    assert.equal(t2.lamportAfter, 2);
    assert.deepEqual(t2.vectorBefore, [0, 0, 1]);
    assert.deepEqual(t2.vectorAfter, [0, 0, 2]);
  });

  it("comprova transitividade causal (P1 -> P3 -> P2) e concorrência (a || c)", () => {
    const p1 = new LogicalClocks(0, 3);
    const p2 = new LogicalClocks(1, 3);
    const p3 = new LogicalClocks(2, 3);

    p1.onInternalEvent();
    const eSendP1 = p1.onSendEvent();      // L=2, V=[2,0,0]
    const eIntP2 = p2.onInternalEvent();   // L=1, V=[0,1,0]

    const eRxP3 = p3.onReceiveEvent(eSendP1.lamportAfter, eSendP1.vectorAfter);
    assert.equal(eRxP3.lamportAfter, 3);
    assert.deepEqual(eRxP3.vectorAfter, [2, 0, 1]);

    const eSendP3 = p3.onSendEvent();
    assert.equal(eSendP3.lamportAfter, 4);
    assert.deepEqual(eSendP3.vectorAfter, [2, 0, 2]);

    const eRxP2 = p2.onReceiveEvent(eSendP3.lamportAfter, eSendP3.vectorAfter);
    assert.equal(eRxP2.lamportAfter, 5);
    assert.deepEqual(eRxP2.vectorAfter, [2, 2, 2]);

    assert.equal(isVectorStrictlyLess(eSendP1.vectorAfter, eRxP2.vectorAfter), true);
    assert.equal(isVectorStrictlyLess(eSendP1.vectorAfter, eIntP2.vectorAfter), false);
    assert.equal(isVectorStrictlyLess(eIntP2.vectorAfter, eSendP1.vectorAfter), false);
  });

  it("rejeita timestamps inválidos sem corromper o estado", () => {
    const p3 = new LogicalClocks(2, 3);
    assert.throws(() => p3.onReceiveEvent(Number.NaN, [0, 0, 0]));
    assert.throws(() => p3.onReceiveEvent(-1, [0, 0, 0]));
    assert.throws(() => p3.onReceiveEvent(1, [0, -1, 0]));
    assert.throws(() => p3.onReceiveEvent(1, [0, 0]));
    assert.deepEqual(p3.snapshot(), { lamport: 0, vector: [0, 0, 0] });
  });
});
