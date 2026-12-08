"""Parte 3 — experimentos que medem consistência entre réplicas de base de dados.

Compara FIFO (só por remetente) com ordem total (sequenciador) sob concorrência,
atrasos e perda de pacotes. Cada peer grava em SQLite; a evidência é o digest
do estado persistido, não apenas a memória do processo.
"""

from __future__ import annotations

import csv
import json
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path

import socket
import uuid

from .config import Config, Member
from .node import ChatNode


def _config(mode="total", loss=0.0, count=3):
    sockets = []
    ports = []
    try:
        for _ in range(count):
            pair = []
            for kind in (socket.SOCK_DGRAM, socket.SOCK_STREAM):
                sock = socket.socket(socket.AF_INET, kind)
                sock.bind(("127.0.0.1", 0))
                sockets.append(sock)
                pair.append(sock.getsockname()[1])
            ports.append(pair)
        return Config(uuid.uuid4().hex, mode, tuple(
            Member(name, name.title(), "127.0.0.1", *ports[i])
            for i, name in enumerate(("ana", "bruno", "carla")[:count])), loss, 0.05)
    finally:
        for sock in sockets:
            sock.close()


def _wait_for(predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.015)
    raise TimeoutError("Condição do experimento não atingida antes do timeout")


@dataclass
class TrialResult:
    scenario: str
    mode: str
    trial: int
    consistent_memory: bool
    consistent_database: bool
    memory_db_aligned: bool
    causal_violations: int
    events: int
    elapsed_ms: float
    retransmitted: int
    digests_memory: list
    digests_database: list
    notes: str = ""


SCENARIOS = ("concurrent", "causal", "lossy_burst")


def _close_nodes(nodes):
    for node in nodes:
        node.close()


def _states(nodes):
    return [n.snapshot() for n in nodes]


def _consistency(states):
    mem = {s["digest"] for s in states}
    db = {s["database"]["digest"] for s in states}
    aligned = all(s["digest"] == s["database"]["digest"] for s in states)
    return {
        "consistent_memory": len(mem) == 1,
        "consistent_database": len(db) == 1,
        "memory_db_aligned": aligned,
        "digests_memory": sorted(mem),
        "digests_database": sorted(db),
        "causal_violations": sum(len(s["causal_violations"]) for s in states),
        "events": states[0]["events"] and len(states[0]["events"]) or 0,
        "retransmitted": sum(s["network"].get("retransmitted", 0) for s in states),
    }


def run_concurrent(mode, messages_per_peer=6, loss=0.0):
    """Vários autores enviam ao mesmo tempo; a ordem relativa pode divergir em FIFO."""
    cfg = _config(mode=mode, loss=loss)
    nodes = [ChatNode(cfg, m.id) for m in cfg.members]
    try:
        for node in nodes:
            node.transport.configure_network(
                delays={"ana": 40, "bruno": 80, "carla": 20})
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            def burst(node):
                for i in range(messages_per_peer):
                    node.submit({"text": f"{node.peer_id}-{i}"})
            list(pool.map(burst, nodes))
        expected = messages_per_peer * len(nodes)
        _wait_for(lambda: all(len(n.snapshot()["events"]) == expected and n.snapshot()["idle"]
                              for n in nodes), timeout=20)
        elapsed = (time.perf_counter() - started) * 1000
        stats = _consistency(_states(nodes))
        stats["elapsed_ms"] = elapsed
        stats["notes"] = f"{expected} writes concorrentes"
        return stats
    finally:
        _close_nodes(nodes)


def run_causal(mode, loss=0.0):
    """Resposta pode cruzar a pergunta em FIFO; ordem total preserva o contexto."""
    cfg = _config(mode=mode, loss=loss)
    a, b, c = [ChatNode(cfg, m.id) for m in cfg.members]
    nodes = [a, b, c]
    try:
        a.transport.configure_network(delays={"carla": 350})
        started = time.perf_counter()
        question = a.submit({"text": "Podemos apagar o banco de testes?"})
        _wait_for(lambda: question["id"] in b.snapshot()["event_ids"], timeout=10)
        reply = b.submit({"text": "Sim, pode apagar.", "reply_to": question["id"]})
        _wait_for(lambda: all(len(n.snapshot()["events"]) == 2 and n.snapshot()["idle"]
                              for n in nodes), timeout=15)
        elapsed = (time.perf_counter() - started) * 1000
        stats = _consistency(_states(nodes))
        # Em FIFO, Carla costuma ver a resposta antes da pergunta.
        carla_order = c.snapshot()["event_ids"]
        note = f"ordem_carla={carla_order}"
        if mode == "fifo" and carla_order and carla_order[0] == reply["id"]:
            note += "; resposta_antes_da_pergunta"
        stats["elapsed_ms"] = elapsed
        stats["notes"] = note
        return stats
    finally:
        _close_nodes(nodes)


def run_lossy_burst(mode, messages_per_peer=5, loss=0.35):
    """Rajada sob perda alta de DATA/ACK — ordem total deve continuar convergindo."""
    cfg = _config(mode=mode, loss=loss)
    nodes = [ChatNode(cfg, m.id) for m in cfg.members]
    try:
        for node in nodes:
            node.transport.configure_network(
                delays={"ana": 25, "bruno": 55, "carla": 15})
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            def burst(node):
                for i in range(messages_per_peer):
                    node.submit({"text": f"loss-{node.peer_id}-{i}"})
            list(pool.map(burst, nodes))
        expected = messages_per_peer * len(nodes)
        _wait_for(lambda: all(len(n.snapshot()["events"]) == expected and n.snapshot()["idle"]
                              for n in nodes), timeout=25)
        elapsed = (time.perf_counter() - started) * 1000
        stats = _consistency(_states(nodes))
        stats["elapsed_ms"] = elapsed
        stats["notes"] = f"loss={loss}; {expected} writes"
        return stats
    finally:
        _close_nodes(nodes)


RUNNERS = {
    "concurrent": lambda mode: run_concurrent(mode, loss=0.0),
    "causal": lambda mode: run_causal(mode, loss=0.0),
    "lossy_burst": lambda mode: run_lossy_burst(mode),
}


def run_experiments(output_dir, trials=5, modes=("fifo", "total")):
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    results = []
    print(f"Parte 3 · experimentos de consistência → {output}", flush=True)
    for scenario in SCENARIOS:
        for mode in modes:
            for trial in range(1, trials + 1):
                print(f"  [{scenario}/{mode}] trial {trial}/{trials}…", flush=True)
                stats = RUNNERS[scenario](mode)
                results.append(TrialResult(
                    scenario=scenario, mode=mode, trial=trial,
                    consistent_memory=stats["consistent_memory"],
                    consistent_database=stats["consistent_database"],
                    memory_db_aligned=stats["memory_db_aligned"],
                    causal_violations=stats["causal_violations"],
                    events=stats["events"],
                    elapsed_ms=round(stats["elapsed_ms"], 1),
                    retransmitted=stats["retransmitted"],
                    digests_memory=stats["digests_memory"],
                    digests_database=stats["digests_database"],
                    notes=stats["notes"],
                ))

    rows = [asdict(r) for r in results]
    (output / "results.json").write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")

    with (output / "results.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=[
            "scenario", "mode", "trial", "consistent_memory", "consistent_database",
            "memory_db_aligned", "causal_violations", "events", "elapsed_ms",
            "retransmitted", "notes"])
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row[k] for k in writer.fieldnames})

    summary = _summarize(results)
    (output / "summary.md").write_text(summary, encoding="utf-8")
    return summary


def _summarize(results: list[TrialResult]) -> str:
    lines = [
        "# Resultados dos experimentos — Parte 3",
        "",
        "Cada trial usa 3 peers locais (Ana, Bruno, Carla), cada um com réplica SQLite.",
        "Consistência = mesmo digest SHA-256 do estado persistido em todas as réplicas,",
        "após ociosidade (sem ACKs pendentes nem buffer FIFO).",
        "",
        "| Cenário | Modo | Trials | BD consistente | Memória consistente | Violações causais (média) | Tempo médio (ms) | Retransmissões (média) |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for scenario in SCENARIOS:
        for mode in ("fifo", "total"):
            subset = [r for r in results if r.scenario == scenario and r.mode == mode]
            if not subset:
                continue
            db_ok = sum(1 for r in subset if r.consistent_database)
            mem_ok = sum(1 for r in subset if r.consistent_memory)
            lines.append(
                f"| {scenario} | {mode} | {len(subset)} | "
                f"{db_ok}/{len(subset)} | {mem_ok}/{len(subset)} | "
                f"{statistics.mean(r.causal_violations for r in subset):.1f} | "
                f"{statistics.mean(r.elapsed_ms for r in subset):.0f} | "
                f"{statistics.mean(r.retransmitted for r in subset):.1f} |")
    lines.extend([
        "",
        "## Leitura",
        "",
        "- **concurrent / fifo:** as réplicas recebem o mesmo conjunto de comandos, mas",
        "  em ordens diferentes → digests divergem (inconsistência).",
        "- **concurrent / total:** o sequenciador impõe uma única sequência global →",
        "  digests idênticos na memória e no SQLite.",
        "- **causal / fifo:** a resposta pode ser aplicada antes da pergunta em alguma",
        "  réplica → violação causal registrada e estados finais diferentes.",
        "- **causal / total:** a pergunta recebe `global_seq` menor que a resposta;",
        "  todas as réplicas aplicam nessa ordem.",
        "- **lossy_burst / total:** mesmo com ~35% de perda de DATA/ACK, a retransmissão",
        "  + ordem total mantêm as bases idênticas após estabilizar.",
        "",
        "Arquivos gerados: `results.json`, `results.csv`, `summary.md`.",
        "",
    ])
    return "\n".join(lines)
