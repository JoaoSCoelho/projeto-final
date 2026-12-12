"""
Microsserviço Distribuído em Python com MQTT (Eclipse Mosquitto)
e Relógios Lógicos (Lamport + Vetorial).

Pode atuar como qualquer processo P_i (ex.: P1 = Sensor Ambiental, P2 = Atuador de Controle),
configurado inteiramente por variáveis de ambiente para isolamento em contêineres Docker.
"""

from datetime import datetime, timezone
import json
import os
import random
import signal
import threading
from typing import Any, Dict, List, Optional, Set
import uuid

import paho.mqtt.client as mqtt

from clocks import ClockTransition, LogicalClocks


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class DistributedPythonNode:
    def __init__(self) -> None:
        self.process_id: str = os.getenv("PROCESS_ID", "P1").strip().upper()
        self.total_processes: int = int(os.getenv("TOTAL_PROCESSES", "3"))

        # Determina o índice 0-based a partir de PROCESS_INDEX ou do sufixo de PROCESS_ID (P1 -> 0)
        default_index = 0
        if self.process_id.startswith("P") and self.process_id[1:].isdigit():
            default_index = int(self.process_id[1:]) - 1
        self.process_index: int = int(os.getenv("PROCESS_INDEX", str(default_index)))

        default_names = {
            "P1": "Sensor Ambiental (Python)",
            "P2": "Atuador de Controle (Python)",
        }
        self.process_name: str = os.getenv(
            "PROCESS_NAME", default_names.get(self.process_id, f"Nó {self.process_id} (Python)")
        )

        self.broker_host: str = os.getenv("MQTT_BROKER_HOST", "test.mosquitto.org").strip()
        self.fallback_broker_host: str = os.getenv("MQTT_FALLBACK_HOST", "").strip()
        self.broker_port: int = int(os.getenv("MQTT_BROKER_PORT", "1883"))
        self.active_broker_host: str = self.broker_host
        self.topic_prefix: str = os.getenv(
            "MQTT_TOPIC_PREFIX", "ufba/sisdis/2026-2/relogios-logicos-iot"
        ).rstrip("/")

        self.auto_enabled: bool = os.getenv("AUTO_EVENTS_ENABLED", "true").lower() == "true"
        self.auto_min_ms: int = int(os.getenv("AUTO_INTERVAL_MIN_MS", "6000"))
        self.auto_max_ms: int = int(os.getenv("AUTO_INTERVAL_MAX_MS", "11000"))
        self.delay_min_ms: int = int(os.getenv("NETWORK_DELAY_MIN_MS", "400"))
        self.delay_max_ms: int = int(os.getenv("NETWORK_DELAY_MAX_MS", "2200"))

        self.all_process_ids: List[str] = [f"P{i + 1}" for i in range(self.total_processes)]
        self.other_process_ids: List[str] = [
            pid for pid in self.all_process_ids if pid != self.process_id
        ]

        # Estruturas de tempo lógico em memória (Lamport + Vetorial)
        self.clocks = LogicalClocks(
            process_index=self.process_index,
            total_processes=self.total_processes,
        )
        # Lock de operação para serializar atualização do relógio + publicação/log
        self._op_lock = threading.Lock()
        self._timers_lock = threading.Lock()
        self._pending_timers: Set[threading.Timer] = set()
        self._epoch: int = 0
        self._stop_event = threading.Event()
        self._connected = False

        # Tópicos MQTT
        self.topic_unicast = f"{self.topic_prefix}/msg/{self.process_id}"
        self.topic_broadcast = f"{self.topic_prefix}/msg/ALL"
        self.topic_control_self = f"{self.topic_prefix}/control/{self.process_id}"
        self.topic_control_all = f"{self.topic_prefix}/control/ALL"
        self.topic_telemetry_event = f"{self.topic_prefix}/telemetry/event"
        self.topic_telemetry_status = f"{self.topic_prefix}/telemetry/status"

        client_uid = f"sisdis-{self.process_id.lower()}-{uuid.uuid4().hex[:8]}"
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_uid,
            clean_session=True,
        )
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

    # -------------------------------------------------------------------------
    # Gerenciamento de Timers Pendentes (evita vazamento pós-reset)
    # -------------------------------------------------------------------------
    def _cancel_pending_timers(self) -> None:
        with self._timers_lock:
            for timer in list(self._pending_timers):
                timer.cancel()
            self._pending_timers.clear()

    def _register_timer(self, delay_sec: float, fn: Any, args: tuple) -> None:
        timer_holder: Dict[str, Optional[threading.Timer]] = {"timer": None}

        def wrapped() -> None:
            with self._timers_lock:
                t = timer_holder["timer"]
                if t is not None:
                    self._pending_timers.discard(t)
            fn(*args)

        timer = threading.Timer(delay_sec, wrapped)
        timer.daemon = True
        timer_holder["timer"] = timer
        with self._timers_lock:
            self._pending_timers.add(timer)
        timer.start()

    # -------------------------------------------------------------------------
    # Geração de mensagens temáticas simples de IoT para facilitar entendimento
    # -------------------------------------------------------------------------
    def _sample_internal_description(self) -> str:
        if self.process_id == "P1":
            samples = [
                "Calibração interna do sensor de temperatura",
                "Leitura local de ruído elétrico na placa",
                "Cálculo local de média móvel térmica",
                "Autoteste de bateria do nó sensor",
            ]
        elif self.process_id == "P2":
            samples = [
                "Verificação interna de pressão da válvula",
                "Checagem de temperatura do motor atuador",
                "Diagnóstico local dos relés de potência",
                "Ajuste interno de fim de curso do atuador",
            ]
        else:
            samples = [
                f"Processamento interno de rotina em {self.process_id}",
                f"Verificação local de integridade em {self.process_id}",
            ]
        return random.choice(samples)

    def _sample_message_content(self, target_id: str) -> str:
        if self.process_id == "P1":
            temp = round(random.uniform(22.0, 31.5), 1)
            umid = random.randint(45, 82)
            samples = [
                f"Medição ambiental: {temp}°C e {umid}% UR",
                f"Alerta térmico preventivo ({temp}°C) para {target_id}",
                f"Amostra periódica de sensor: {temp}°C",
            ]
        elif self.process_id == "P2":
            rpm = random.choice([900, 1200, 1500, 1800])
            samples = [
                f"Status do atuador: ventilação ativa ({rpm} RPM)",
                f"Confirmação de abertura de válvula enviada a {target_id}",
                f"Ciclo de resfriamento concluído ({rpm} RPM)",
            ]
        else:
            samples = [f"Mensagem de sincronização IoT para {target_id}"]
        return random.choice(samples)

    # -------------------------------------------------------------------------
    # Os 3 Eventos Clássicos: INTERNO, ENVIO e RECEBIMENTO
    # -------------------------------------------------------------------------
    def execute_internal_event(self, description: Optional[str] = None) -> Dict[str, Any]:
        """1. Evento Interno: processamento local sem comunicação externa."""
        content = (description or "").strip() or self._sample_internal_description()
        with self._op_lock:
            transition = self.clocks.on_internal_event()
            event_log = self._build_event_record(
                transition=transition,
                event_type="INTERNO",
                message_id=None,
                peer_info="Local",
                content=content,
            )
            self._log_and_publish_telemetry(event_log)
            return event_log

    def execute_send_event(
        self,
        target_id: Optional[str] = None,
        content: Optional[str] = None,
        simulated_delay_ms: Optional[int] = None,
        chain_action: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """2. Envio de Mensagem: unicast (para P_j) ou multicast (ALL)."""
        if not self._connected:
            print(
                f"[{self.process_id}] Envio ignorado: cliente MQTT desconectado.",
                flush=True,
            )
            return None

        resolved_target = (target_id or random.choice(self.other_process_ids + ["ALL"])).upper()
        if resolved_target == self.process_id:
            print(
                f"[{self.process_id}] Envio ignorado: origem e destino iguais ({resolved_target}).",
                flush=True,
            )
            return None
        if resolved_target != "ALL" and resolved_target not in self.all_process_ids:
            print(
                f"[{self.process_id}] Envio ignorado: destino inválido ({resolved_target}).",
                flush=True,
            )
            return None

        resolved_content = (content or "").strip() or self._sample_message_content(resolved_target)
        message_id = f"msg-{uuid.uuid4().hex[:6]}"

        topic = (
            self.topic_broadcast
            if resolved_target == "ALL"
            else f"{self.topic_prefix}/msg/{resolved_target}"
        )
        peer_label = (
            f"{self.process_id} -> TODOS"
            if resolved_target == "ALL"
            else f"{self.process_id} -> {resolved_target}"
        )

        with self._op_lock:
            transition = self.clocks.on_send_event()

            payload: Dict[str, Any] = {
                "messageId": message_id,
                "senderId": self.process_id,
                "targetId": resolved_target,
                "content": resolved_content,
                "lamportTimestamp": transition.lamport_after,
                "vectorTimestamp": transition.vector_after,
                "simulatedDelayMs": simulated_delay_ms,
                "epoch": self._epoch,
                "sentAtIso": now_iso(),
            }
            if chain_action:
                payload["chainAction"] = chain_action

            self.client.publish(topic, json.dumps(payload), qos=1)

            event_log = self._build_event_record(
                transition=transition,
                event_type="ENVIO",
                message_id=message_id,
                peer_info=peer_label,
                content=resolved_content,
            )
            self._log_and_publish_telemetry(event_log)
            return event_log

    def _schedule_receive_with_delay(self, payload: Dict[str, Any]) -> None:
        """
        Simula atraso variável de rede/processamento antes de entregar a mensagem
        ao processo local, permitindo evidenciar concorrência entre eventos.
        """
        sender_id = str(payload.get("senderId", "")).upper()
        if not sender_id or sender_id == self.process_id:
            return

        msg_epoch = payload.get("epoch")
        with self._op_lock:
            current_epoch = self._epoch
        if isinstance(msg_epoch, int) and msg_epoch < current_epoch:
            return

        custom_delay = payload.get("simulatedDelayMs")
        if (
            isinstance(custom_delay, (int, float))
            and not isinstance(custom_delay, bool)
            and custom_delay >= 0
        ):
            delay_ms = min(int(custom_delay), 10000)
        else:
            delay_ms = random.randint(self.delay_min_ms, self.delay_max_ms)

        self._register_timer(
            delay_ms / 1000.0,
            self._deliver_received_message,
            (payload, delay_ms, current_epoch),
        )

    def _deliver_received_message(
        self, payload: Dict[str, Any], delay_ms: int, scheduled_epoch: int
    ) -> None:
        """3. Recebimento de Mensagem: atualiza Lamport e Vetorial na entrega."""
        if self._stop_event.is_set():
            return

        try:
            sender_id = str(payload["senderId"]).upper()
            target_id = str(payload.get("targetId", self.process_id)).upper()
            message_id = str(payload.get("messageId", "msg-desconhecida"))
            content = str(payload.get("content", ""))
            received_lamport = payload["lamportTimestamp"]
            received_vector = payload["vectorTimestamp"]
            if not isinstance(received_vector, list):
                raise ValueError("vectorTimestamp deve ser uma lista")
        except (KeyError, TypeError, ValueError) as exc:
            print(f"[{self.process_id}] Mensagem MQTT inválida ignorada: {exc}", flush=True)
            return

        peer_label = (
            f"De {sender_id} -> TODOS ({self.process_id})"
            if target_id == "ALL"
            else f"De {sender_id} -> {self.process_id}"
        )

        with self._op_lock:
            # Descarta mensagens em trânsito que pertenciam a uma época anterior ao reset
            if scheduled_epoch != self._epoch:
                return
            msg_epoch = payload.get("epoch")
            if isinstance(msg_epoch, int) and msg_epoch < self._epoch:
                return

            try:
                transition = self.clocks.on_receive_event(received_lamport, received_vector)
            except ValueError as exc:
                print(
                    f"[{self.process_id}] Timestamp inválido ignorado ({message_id}): {exc}",
                    flush=True,
                )
                return

            event_log = self._build_event_record(
                transition=transition,
                event_type="RECEBIMENTO",
                message_id=message_id,
                peer_info=peer_label,
                content=content,
                received_lamport=int(received_lamport),
                received_vector=[int(v) for v in received_vector],
                delay_ms=delay_ms,
            )
            self._log_and_publish_telemetry(event_log)

    # -------------------------------------------------------------------------
    # Registro estruturado no terminal e publicação de telemetria
    # -------------------------------------------------------------------------
    def _build_event_record(
        self,
        transition: ClockTransition,
        event_type: str,
        message_id: Optional[str],
        peer_info: str,
        content: str,
        received_lamport: Optional[int] = None,
        received_vector: Optional[List[int]] = None,
        delay_ms: int = 0,
    ) -> Dict[str, Any]:
        return {
            "eventId": f"evt-{self.process_id}-{transition.event_number:04d}",
            "epoch": self._epoch,
            "processId": self.process_id,
            "processName": self.process_name,
            "eventType": event_type,
            "messageId": message_id,
            "peerInfo": peer_info,
            "content": content,
            "lamportBefore": transition.lamport_before,
            "lamportAfter": transition.lamport_after,
            "vectorBefore": transition.vector_before,
            "vectorAfter": transition.vector_after,
            "receivedLamport": received_lamport,
            "receivedVector": received_vector,
            "delayMs": delay_ms,
            "timestampIso": now_iso(),
        }

    def _log_and_publish_telemetry(self, event_log: Dict[str, Any]) -> None:
        msg_tag = f"[{event_log['messageId']}] " if event_log["messageId"] else ""
        rx_extra = ""
        if event_log["eventType"] == "RECEBIMENTO":
            rx_extra = (
                f" | msg_clock=(L={event_log['receivedLamport']}, V={event_log['receivedVector']})"
                f" | delay={event_log['delayMs']}ms"
            )

        print(
            f"[{self.process_id} | {event_log['eventType']:<11}] "
            f"{event_log['peerInfo']} | {msg_tag}\"{event_log['content']}\" | "
            f"Lamport: {event_log['lamportBefore']} -> {event_log['lamportAfter']} | "
            f"Vetorial: {event_log['vectorBefore']} -> {event_log['vectorAfter']}"
            f"{rx_extra}",
            flush=True,
        )

        if self._connected:
            self.client.publish(self.topic_telemetry_event, json.dumps(event_log), qos=1)
            self._publish_status_unlocked(
                lamport=event_log["lamportAfter"],
                vector=event_log["vectorAfter"],
            )

    def publish_status(self) -> None:
        lamport, vector = self.clocks.snapshot()
        self._publish_status_unlocked(lamport, vector)

    def _publish_status_unlocked(self, lamport: int, vector: List[int]) -> None:
        if not self._connected:
            return
        status_payload = {
            "processId": self.process_id,
            "processName": self.process_name,
            "language": "Python",
            "lamport": lamport,
            "vector": vector,
            "autoEnabled": self.auto_enabled,
            "connected": True,
            "epoch": self._epoch,
            "updatedAtIso": now_iso(),
        }
        self.client.publish(self.topic_telemetry_status, json.dumps(status_payload), qos=1)

    # -------------------------------------------------------------------------
    # Callbacks MQTT e Comandos de Controle
    # -------------------------------------------------------------------------
    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        is_failure = bool(getattr(reason_code, "is_failure", False)) or (
            isinstance(reason_code, int) and reason_code != 0
        )
        if is_failure:
            self._connected = False
            print(
                f"[{self.process_id}] Falha na conexão com o broker MQTT "
                f"{self.active_broker_host}:{self.broker_port} (reason={reason_code})",
                flush=True,
            )
            return

        self._connected = True
        print(
            f"[{self.process_id}] Conectado ao broker MQTT {self.active_broker_host}:{self.broker_port} "
            f"(reason={reason_code})",
            flush=True,
        )
        client.subscribe(
            [
                (self.topic_unicast, 1),
                (self.topic_broadcast, 1),
                (self.topic_control_self, 1),
                (self.topic_control_all, 1),
            ]
        )
        self.publish_status()

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        self._connected = False
        if not self._stop_event.is_set():
            print(
                f"[{self.process_id}] Desconectado do broker MQTT (reason={reason_code}). "
                "Tentando reconectar automaticamente...",
                flush=True,
            )

    def _on_message(
        self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage
    ) -> None:
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return

        if not isinstance(payload, dict):
            return

        if msg.topic in (self.topic_unicast, self.topic_broadcast):
            self._schedule_receive_with_delay(payload)
        elif msg.topic in (self.topic_control_self, self.topic_control_all):
            self._handle_control_command(payload)

    def _handle_control_command(self, cmd: Dict[str, Any]) -> None:
        action = str(cmd.get("action", "")).upper()
        if action == "INTERNAL_EVENT":
            self.execute_internal_event(cmd.get("content"))
        elif action == "SEND_MESSAGE":
            self.execute_send_event(
                target_id=cmd.get("targetId"),
                content=cmd.get("content"),
                simulated_delay_ms=cmd.get("simulatedDelayMs"),
                chain_action=cmd.get("chainAction"),
            )
        elif action == "INTERNAL_THEN_SEND":
            # Executa um evento interno antes do envio para evidenciar L(a) != L(b) com a || b
            self.execute_internal_event(cmd.get("internalContent"))
            self.execute_send_event(
                target_id=cmd.get("targetId"),
                content=cmd.get("content"),
                simulated_delay_ms=cmd.get("simulatedDelayMs"),
                chain_action=cmd.get("chainAction"),
            )
        elif action == "SET_AUTO":
            self.auto_enabled = bool(cmd.get("enabled", True))
            print(
                f"[{self.process_id}] Simulação automática alterada para: {self.auto_enabled}",
                flush=True,
            )
            self.publish_status()
        elif action == "RESET_CLOCK":
            self._cancel_pending_timers()
            with self._op_lock:
                requested_epoch = cmd.get("epoch")
                if isinstance(requested_epoch, int) and requested_epoch > self._epoch:
                    self._epoch = requested_epoch
                else:
                    self._epoch += 1
                self.clocks.reset()
                print(
                    f"[{self.process_id}] Relógios lógicos reiniciados para 0 (época={self._epoch}).",
                    flush=True,
                )
                self._publish_status_unlocked(0, [0] * self.total_processes)
        elif action == "SYNC_STATUS":
            requested_epoch = cmd.get("epoch")
            with self._op_lock:
                if isinstance(requested_epoch, int) and requested_epoch > self._epoch:
                    self._epoch = requested_epoch
            self.publish_status()

    # -------------------------------------------------------------------------
    # Ciclo de Vida e Loop Automático
    # -------------------------------------------------------------------------
    def _auto_loop(self) -> None:
        # Pequeno atraso inicial escalonado para que todos os contêineres subam antes do 1º envio
        initial_wait = 2.0 + self.process_index * 1.2
        if self._stop_event.wait(initial_wait):
            return

        while not self._stop_event.is_set():
            interval_sec = random.randint(self.auto_min_ms, self.auto_max_ms) / 1000.0
            if self._stop_event.wait(interval_sec):
                break

            if not self.auto_enabled or not self._connected:
                continue

            # Alterna entre eventos internos (45%) e envios de mensagem (55%)
            if random.random() < 0.45:
                self.execute_internal_event()
            else:
                target = random.choice(self.other_process_ids + ["ALL"])
                self.execute_send_event(target_id=target)

    def _probe_broker(self, host: str, port: int, timeout_sec: float = 4.0) -> bool:
        """Testa handshake MQTT (CONNACK) rapidamente antes de fixar o broker ativo."""
        done = threading.Event()
        result = {"ok": False}

        probe = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"sisdis-probe-{self.process_id.lower()}-{uuid.uuid4().hex[:6]}",
            clean_session=True,
        )

        def on_conn(cl: Any, ud: Any, fl: Any, rc: Any, pr: Any = None) -> None:
            is_failure = bool(getattr(rc, "is_failure", False)) or (
                isinstance(rc, int) and rc != 0
            )
            result["ok"] = not is_failure
            done.set()

        def on_disc(cl: Any, ud: Any, df: Any, rc: Any, pr: Any = None) -> None:
            if not result["ok"]:
                done.set()

        probe.on_connect = on_conn
        probe.on_disconnect = on_disc
        try:
            probe.connect(host, port, keepalive=15)
            probe.loop_start()
            done.wait(timeout_sec)
        except Exception:
            result["ok"] = False
        finally:
            try:
                probe.loop_stop()
                probe.disconnect()
            except Exception:
                pass
        return result["ok"]

    def _select_broker_host(self) -> str:
        # Se não há fallback configurado (ex.: broker local no Docker Compose), conecta direto
        if not self.fallback_broker_host or self.fallback_broker_host == self.broker_host:
            return self.broker_host

        if self._probe_broker(self.broker_host, self.broker_port):
            return self.broker_host

        print(
            f"[{self.process_id}] Aviso: Broker primário {self.broker_host}:{self.broker_port} "
            f"indisponível/sobrecarregado no momento. Alternando para broker MQTT "
            f"de contingência: {self.fallback_broker_host}:{self.broker_port}",
            flush=True,
        )
        if self._probe_broker(self.fallback_broker_host, self.broker_port):
            return self.fallback_broker_host

        return self.broker_host

    def run(self) -> None:
        print(
            f"=== Iniciando Microsserviço Python [{self.process_id}] - {self.process_name} ===",
            flush=True,
        )
        print(
            f"[{self.process_id}] Broker MQTT primário: {self.broker_host}:{self.broker_port} | "
            f"Prefixo: {self.topic_prefix}",
            flush=True,
        )

        while not self._stop_event.is_set():
            try:
                self.active_broker_host = self._select_broker_host()
                self.client.connect(self.active_broker_host, self.broker_port, keepalive=45)
                break
            except Exception as exc:
                print(
                    f"[{self.process_id}] Falha ao conectar em {self.active_broker_host}:{self.broker_port} "
                    f"({exc}). Nova tentativa em 3s...",
                    flush=True,
                )
                if self._stop_event.wait(3.0):
                    return

        self.client.loop_start()
        worker = threading.Thread(target=self._auto_loop, daemon=True)
        worker.start()

        try:
            while not self._stop_event.is_set():
                self._stop_event.wait(1.0)
        finally:
            self._cancel_pending_timers()
            self.client.loop_stop()
            self.client.disconnect()
            print(f"[{self.process_id}] Processo encerrado.", flush=True)

    def stop(self) -> None:
        self._stop_event.set()


def main() -> None:
    node = DistributedPythonNode()

    def handle_signal(signum: int, frame: Any) -> None:
        node.stop()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    node.run()


if __name__ == "__main__":
    main()
