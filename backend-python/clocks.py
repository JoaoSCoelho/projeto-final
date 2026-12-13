"""
Implementação dos Relógios Lógicos de Lamport e Relógios Vetoriais.

Regras formais implementadas (conforme especificação da disciplina):
1. Evento Interno ou Envio:
   - Lamport:  L_i = L_i + 1
   - Vetorial: V_i[i] = V_i[i] + 1
2. Recebimento de mensagem com (L_m, V_m):
   - Lamport:  L_i = max(L_i, L_m) + 1
   - Vetorial: V_i[k] = max(V_i[k], V_m[k]) para todo k, e depois V_i[i] = V_i[i] + 1

Utiliza threading.Lock para garantir atomicidade e evitar condições de corrida
entre threads de rede MQTT, timers de atraso simulado e loop automático.
"""

from dataclasses import dataclass
import threading
from typing import List, Sequence, Tuple


def _validate_non_negative_int(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(
            f"{field_name} deve ser um inteiro não negativo (recebido: {value!r})"
        )
    return value


@dataclass(frozen=True)
class ClockTransition:
    event_number: int
    lamport_before: int
    lamport_after: int
    # Tuplas (e não listas) para que a transição seja de fato imutável:
    # frozen=True só impede reatribuir o campo, não alterar o conteúdo de uma lista
    vector_before: Tuple[int, ...]
    vector_after: Tuple[int, ...]


class LogicalClocks:
    def __init__(self, process_index: int, total_processes: int = 3) -> None:
        if total_processes < 1:
            raise ValueError(f"total_processes ({total_processes}) deve ser >= 1")
        if not (0 <= process_index < total_processes):
            raise ValueError(
                f"process_index ({process_index}) deve estar entre 0 e {total_processes - 1}"
            )
        self.process_index = process_index
        self.total_processes = total_processes
        self._lamport: int = 0
        self._vector: List[int] = [0] * total_processes
        self._event_counter: int = 0
        self._lock = threading.Lock()

    def snapshot(self) -> Tuple[int, List[int]]:
        """Retorna uma cópia segura do estado atual (Lamport, Vetor)."""
        with self._lock:
            return self._lamport, list(self._vector)

    def reset(self) -> Tuple[int, List[int]]:
        """Reinicia os relógios lógicos em memória para zero."""
        with self._lock:
            self._lamport = 0
            self._vector = [0] * self.total_processes
            self._event_counter = 0
            return self._lamport, list(self._vector)

    def on_internal_event(self) -> ClockTransition:
        """Atualiza os relógios para um evento local (interno)."""
        with self._lock:
            lamport_before = self._lamport
            vector_before = tuple(self._vector)

            # Regra de Lamport: L_i = L_i + 1
            self._lamport += 1
            # Regra Vetorial: V_i[i] = V_i[i] + 1
            self._vector[self.process_index] += 1
            self._event_counter += 1

            return ClockTransition(
                event_number=self._event_counter,
                lamport_before=lamport_before,
                lamport_after=self._lamport,
                vector_before=vector_before,
                vector_after=tuple(self._vector),
            )

    def on_send_event(self) -> ClockTransition:
        """
        Atualiza os relógios antes do envio de uma mensagem.
        Os valores `lamport_after` e `vector_after` devem ser acoplados à mensagem enviada.
        """
        with self._lock:
            lamport_before = self._lamport
            vector_before = tuple(self._vector)

            # Regra de Lamport: L_i = L_i + 1 antes do envio
            self._lamport += 1
            # Regra Vetorial: V_i[i] = V_i[i] + 1 antes do envio
            self._vector[self.process_index] += 1
            self._event_counter += 1

            return ClockTransition(
                event_number=self._event_counter,
                lamport_before=lamport_before,
                lamport_after=self._lamport,
                vector_before=vector_before,
                vector_after=tuple(self._vector),
            )

    def on_receive_event(
        self, received_lamport: int, received_vector: Sequence[int]
    ) -> ClockTransition:
        """Atualiza os relógios no processamento de uma mensagem recebida."""
        validated_lamport = _validate_non_negative_int(
            received_lamport, "received_lamport"
        )
        if len(received_vector) != self.total_processes:
            raise ValueError(
                f"Tamanho do vetor recebido ({len(received_vector)}) difere de {self.total_processes}"
            )
        validated_vector = [
            _validate_non_negative_int(v, f"received_vector[{idx}]")
            for idx, v in enumerate(received_vector)
        ]

        with self._lock:
            lamport_before = self._lamport
            vector_before = tuple(self._vector)

            # Regra de Lamport: L_i = max(L_i, L_m) + 1
            self._lamport = max(self._lamport, validated_lamport) + 1

            # Regra Vetorial: V_i[k] = max(V_i[k], V_m[k]) para todo k
            for k in range(self.total_processes):
                self._vector[k] = max(self._vector[k], validated_vector[k])

            # Incrementa a própria posição: V_i[i] = V_i[i] + 1
            self._vector[self.process_index] += 1
            self._event_counter += 1

            return ClockTransition(
                event_number=self._event_counter,
                lamport_before=lamport_before,
                lamport_after=self._lamport,
                vector_before=vector_before,
                vector_after=tuple(self._vector),
            )
