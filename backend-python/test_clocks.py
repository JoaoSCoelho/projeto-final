"""
Testes unitários formais para Relógios de Lamport e Relógios Vetoriais.

Execução:
    python -m unittest discover -s backend-python -v
"""

import sys
import threading
import unittest

from clocks import LogicalClocks


def is_vector_strictly_less(v1, v2) -> bool:
    return all(a <= b for a, b in zip(v1, v2)) and any(a < b for a, b in zip(v1, v2))


class TestLogicalClocks(unittest.TestCase):
    def test_internal_and_send_rules(self) -> None:
        p1 = LogicalClocks(process_index=0, total_processes=3)

        t1 = p1.on_internal_event()
        self.assertEqual(t1.lamport_before, 0)
        self.assertEqual(t1.lamport_after, 1)
        self.assertEqual(t1.vector_before, (0, 0, 0))
        self.assertEqual(t1.vector_after, (1, 0, 0))
        # Transições são imutáveis: vetores armazenados como tuplas
        self.assertIsInstance(t1.vector_after, tuple)

        t2 = p1.on_send_event()
        self.assertEqual(t2.lamport_before, 1)
        self.assertEqual(t2.lamport_after, 2)
        self.assertEqual(t2.vector_before, (1, 0, 0))
        self.assertEqual(t2.vector_after, (2, 0, 0))

    def test_causal_transitivity_p1_p3_p2(self) -> None:
        p1 = LogicalClocks(0, 3)
        p2 = LogicalClocks(1, 3)
        p3 = LogicalClocks(2, 3)

        p1.on_internal_event()              # L=1, V=[1,0,0]
        e_send_p1 = p1.on_send_event()      # L=2, V=[2,0,0]
        e_int_p2 = p2.on_internal_event()   # L=1, V=[0,1,0]

        # P3 recebe de P1
        e_rx_p3 = p3.on_receive_event(e_send_p1.lamport_after, e_send_p1.vector_after)
        self.assertEqual(e_rx_p3.lamport_after, 3)
        self.assertEqual(e_rx_p3.vector_after, (2, 0, 1))

        # P3 envia para P2
        e_send_p3 = p3.on_send_event()
        self.assertEqual(e_send_p3.lamport_after, 4)
        self.assertEqual(e_send_p3.vector_after, (2, 0, 2))

        # P2 recebe de P3
        e_rx_p2 = p2.on_receive_event(e_send_p3.lamport_after, e_send_p3.vector_after)
        self.assertEqual(e_rx_p2.lamport_after, 5)
        self.assertEqual(e_rx_p2.vector_after, (2, 2, 2))

        # Transitividade causal: e_send_p1 -> e_rx_p2
        self.assertTrue(is_vector_strictly_less(e_send_p1.vector_after, e_rx_p2.vector_after))
        self.assertLess(e_send_p1.lamport_after, e_rx_p2.lamport_after)

        # Concorrência: e_send_p1 || e_int_p2, mesmo com L(e_int_p2) < L(e_send_p1)
        self.assertLess(e_int_p2.lamport_after, e_send_p1.lamport_after)
        self.assertFalse(is_vector_strictly_less(e_send_p1.vector_after, e_int_p2.vector_after))
        self.assertFalse(is_vector_strictly_less(e_int_p2.vector_after, e_send_p1.vector_after))

    def test_validation_rejects_invalid_inputs(self) -> None:
        p1 = LogicalClocks(0, 3)
        with self.assertRaises(ValueError):
            p1.on_receive_event(-1, [0, 0, 0])
        with self.assertRaises(ValueError):
            p1.on_receive_event(1, [0, 0])
        with self.assertRaises(ValueError):
            p1.on_receive_event(1, [0, -2, 0])
        with self.assertRaises(ValueError):
            p1.on_receive_event(True, [0, 0, 0])  # type: ignore[arg-type]

    def test_thread_safety_under_concurrent_increments(self) -> None:
        """
        Verifica que o Lock torna atômica a leitura-modificação-escrita de L e V.

        O GIL não torna `L += 1` nem `V[i] += 1` atômicos: cada um são vários
        bytecodes (ler, somar, gravar), e a thread pode ser preemptada no meio.
        Porém, com o intervalo de troca padrão do CPython (5 ms), as threads quase
        nunca são interrompidas no meio de uma atualização, e o teste passaria
        mesmo sem o Lock. Por isso reduzimos o intervalo para 1 µs durante o
        teste, forçando trocas frequentes e expondo condições de corrida.
        """
        original_interval = sys.getswitchinterval()
        sys.setswitchinterval(1e-6)
        self.addCleanup(sys.setswitchinterval, original_interval)

        num_threads = 8
        iterations = 2000
        p1 = LogicalClocks(0, 3)
        barrier = threading.Barrier(num_threads)
        failures = [0] * num_threads

        def worker(idx: int) -> None:
            barrier.wait()  # todas as threads começam juntas
            bad = 0
            for n in range(iterations):
                t = p1.on_internal_event() if n % 2 == 0 else p1.on_send_event()
                # Cada transição deve ser exatamente +1 (detecta before/after "rasgados")
                if (
                    t.lamport_after != t.lamport_before + 1
                    or t.vector_after[0] != t.vector_before[0] + 1
                ):
                    bad += 1
            failures[idx] = bad

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        lamport, vector = p1.snapshot()
        expected = num_threads * iterations
        self.assertEqual(failures, [0] * num_threads, "transições inconsistentes por thread")
        self.assertEqual(lamport, expected)
        self.assertEqual(vector, [expected, 0, 0])

if __name__ == "__main__":
    unittest.main()
