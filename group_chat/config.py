"""Grupo fixo e explícito, compartilhado pelo painel e pelos processos independentes dos peers."""

import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path

ID_PATTERN = r"[a-z][a-z0-9_-]{0,39}"


@dataclass(frozen=True)
class Member:
    id: str
    name: str
    host: str
    udp_port: int
    http_port: int


@dataclass(frozen=True)
class Config:
    epoch: str
    mode: str
    members: tuple[Member, ...]
    loss: float = 0.0
    rto: float = 0.15

    def __post_init__(self):
        if self.mode not in {"fifo", "total"}:
            raise ValueError("Modo deve ser fifo ou total.")
        if not isinstance(self.epoch, str) or not self.epoch:
            raise ValueError("A sessão precisa de um epoch não vazio.")
        if not 2 <= len(self.members) <= 10:
            raise ValueError("Configure de 2 a 10 participantes.")
        if not 0 <= self.loss <= 0.8:
            raise ValueError("Perda deve estar entre 0 e 0.8.")
        if not 0.02 <= self.rto <= 5:
            raise ValueError("RTO deve estar entre 0.02 e 5 s.")

        ids = [m.id for m in self.members]
        for peer_id in ids:
            if not isinstance(peer_id, str) or not re.fullmatch(ID_PATTERN, peer_id):
                raise ValueError(f"ID inválido: {peer_id!r}. Use letra minúscula seguida de "
                                 "letras, números, '_' ou '-' (até 40 caracteres).")
        if len(set(ids)) != len(ids):
            raise ValueError("IDs dos participantes devem ser únicos.")

        udp_addresses = [(m.host, m.udp_port) for m in self.members]
        if len(set(udp_addresses)) != len(udp_addresses):
            raise ValueError("Cada participante precisa de um endereço UDP distinto.")
        http_addresses = [(m.host, m.http_port) for m in self.members]
        if len(set(http_addresses)) != len(http_addresses):
            raise ValueError("Cada participante precisa de um endereço HTTP distinto.")

        for m in self.members:
            if not m.host or not m.name:
                raise ValueError(f"Participante {m.id} precisa de nome e endereço.")
            for port in (m.udp_port, m.http_port):
                if type(port) is not int or not 1 <= port <= 65535:
                    raise ValueError(f"Porta inválida para {m.id}: {port!r}.")

    @property
    def sequencer(self):
        return self.members[0].id

    def member(self, peer_id):
        return next(m for m in self.members if m.id == peer_id)

    def to_dict(self):
        return asdict(self)

    @classmethod
    def load(cls, path):
        try:
            data = json.loads(Path(path).read_text(encoding="utf-8"))
            data["members"] = tuple(Member(**m) for m in data["members"])
            return cls(**data)
        except (KeyError, TypeError) as exc:
            raise ValueError(f"Arquivo de configuração inválido: {exc}") from exc
