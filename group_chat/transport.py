"""Multicast de aplicação confiável e FIFO sobre UDP.

Evolução do protocolo da parte 1 (ACK, retransmissão e buffer de mensagens adiantadas),
com JSON, fila de entrega, endereços configuráveis e ciclo de vida contínuo. Cada fluxo
é identificado por (epoch, remetente, destino): envios unicast não deixam lacunas nos
multicasts. ACK significa recebimento em memória, não execução na aplicação nem
gravação em disco.
"""

import json
import queue
import random
import socket
import threading
import time
from collections import Counter
from dataclasses import dataclass

from .config import Config

MAX_PACKET = 16384


@dataclass
class Pending:
    packet: bytes
    release_at: float
    last_sent: float | None = None


class ReliableFifoTransport:
    def __init__(self, config: Config, peer_id: str, bind_host=None):
        self.config = config
        self.peer_id = peer_id
        self.addresses = {m.id: (socket.gethostbyname(m.host), m.udp_port)
                          for m in config.members}
        member = config.member(peer_id)
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self.socket.bind((bind_host or member.host, member.udp_port))
        except BaseException:
            self.socket.close()
            raise
        self.socket.settimeout(min(config.rto / 4, 0.04))
        self.deliveries = queue.Queue()
        self.lock = threading.RLock()
        self.closed = threading.Event()
        self.next_seq = Counter()
        self.expected = Counter()
        self.buffers = {m.id: {} for m in config.members}
        self.pending = {}
        self.loss = config.loss
        self.delays = {}
        self.random = random.Random()
        self.stats = Counter()
        self.error = None
        self.thread = threading.Thread(target=self._run, name=f"udp-{peer_id}", daemon=True)
        self.thread.start()

    def send(self, destination, payload):
        with self.lock:
            if self.closed.is_set():
                raise RuntimeError("Transporte encerrado.")
            if destination not in self.addresses:
                raise ValueError("Destino desconhecido.")
            seq = self.next_seq[destination]
            packet = json.dumps({"kind": "DATA", "epoch": self.config.epoch,
                                 "sender": self.peer_id, "destination": destination,
                                 "seq": seq, "payload": payload},
                                ensure_ascii=False, separators=(",", ":")).encode()
            if len(packet) > MAX_PACKET:
                raise ValueError("Comando excede o tamanho máximo do datagrama.")
            self.next_seq[destination] += 1
            self.pending[destination, seq] = Pending(
                packet, time.monotonic() + self.delays.get(destination, 0) / 1000)
            return seq

    def multicast(self, payload):
        # Inclui o próprio peer: comandos locais seguem exatamente o mesmo caminho de entrega.
        with self.lock:
            for destination in self.addresses:
                self.send(destination, payload)

    def configure_network(self, loss=None, delays=None):
        with self.lock:
            if loss is not None:
                if type(loss) not in (int, float) or not 0 <= loss <= 0.8:
                    raise ValueError("Perda deve estar entre 0 e 0.8.")
            if delays is not None:
                if not isinstance(delays, dict):
                    raise ValueError("Atrasos devem ser um objeto {participante: ms}.")
                for dest, ms in delays.items():
                    if dest not in self.addresses:
                        raise ValueError(f"Participante desconhecido nos atrasos: {dest}.")
                    if type(ms) not in (int, float) or not 0 <= ms <= 10000:
                        raise ValueError("Atrasos devem estar entre 0 e 10000 ms.")
            if loss is not None:
                self.loss = float(loss)
            if delays is not None:
                self.delays = dict(delays)

    def snapshot(self):
        with self.lock:
            return {**dict(self.stats), "pending_acks": len(self.pending),
                    "buffered": sum(len(b) for b in self.buffers.values()),
                    "queued_deliveries": self.deliveries.unfinished_tasks,
                    "expected": dict(self.expected), "loss": self.loss,
                    "delays": dict(self.delays), "error": self.error}

    def close(self):
        self.closed.set()
        self.thread.join(timeout=2)
        self.socket.close()

    def _run(self):
        try:
            while not self.closed.is_set():
                try:
                    raw, _ = self.socket.recvfrom(MAX_PACKET + 1)
                except (socket.timeout, ConnectionResetError):
                    pass
                else:
                    with self.lock:
                        if self.random.random() < self.loss:
                            self.stats["dropped"] += 1
                        else:
                            self._receive(raw)
                self._flush()
        except OSError as exc:
            if not self.closed.is_set():
                self.error = str(exc)

    def _parse(self, raw):
        """Devolve o pacote como dict, ou None se ele for malformado ou não for para este peer."""
        if len(raw) > MAX_PACKET:
            return None
        try:
            msg = json.loads(raw)
        except (ValueError, UnicodeDecodeError, RecursionError):
            return None
        if not isinstance(msg, dict):
            return None
        # Pacotes de outra sessão ou endereçados a outro peer são descartados.
        if msg.get("epoch") != self.config.epoch or msg.get("destination") != self.peer_id:
            return None
        sender = msg.get("sender")
        if not isinstance(sender, str) or sender not in self.addresses:
            return None
        seq = msg.get("seq")
        if type(seq) is not int or seq < 0:
            return None
        if msg.get("kind") == "ACK":
            return msg
        if msg.get("kind") == "DATA" and isinstance(msg.get("payload"), dict):
            return msg
        return None

    def _receive(self, raw):
        msg = self._parse(raw)
        if msg is None:
            self.stats["invalid"] += 1
            return
        sender, seq = msg["sender"], msg["seq"]
        if msg["kind"] == "ACK":
            self.pending.pop((sender, seq), None)
            self.stats["acks_received"] += 1
            return
        ack ={"kind": "ACK", "epoch": self.config.epoch, "sender": self.peer_id,
               "destination": sender, "seq": seq}
        try:
            self.socket.sendto(json.dumps(ack).encode(), self.addresses[sender])
        except OSError:
            pass
        self.stats["received"] += 1
        if seq < self.expected[sender] or seq in self.buffers[sender]:
            self.stats["duplicates"] += 1
            return
        self.buffers[sender][seq] = msg["payload"]
        while self.expected[sender] in self.buffers[sender]:
            payload = self.buffers[sender].pop(self.expected[sender])
            self.deliveries.put((sender, self.expected[sender], payload))
            self.expected[sender] += 1
            self.stats["delivered"] += 1

    def _flush(self):
        now = time.monotonic()
        with self.lock:
            for (dest, _), pending in self.pending.items():
                if now < pending.release_at:
                    continue
                if pending.last_sent is not None:
                    if now - pending.last_sent < self.config.rto:
                        continue
                    self.stats["retransmitted"] += 1
                try:
                    self.socket.sendto(pending.packet, self.addresses[dest])
                except OSError:
                    pass
                pending.last_sent = now
                self.stats["sent"] += 1
