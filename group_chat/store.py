"""Réplica persistente da conversa em SQLite — a “base de dados” da Parte 3.

Cada peer mantém o próprio arquivo. A consistência entre réplicas não vem do SQLite
(não há replicação nativa): vem da ordenação total dos comandos aplicados.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    author TEXT NOT NULL,
    text TEXT NOT NULL,
    reply_to TEXT,
    edited INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0,
    global_seq INTEGER,
    position INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    position INTEGER PRIMARY KEY,
    command_id TEXT NOT NULL UNIQUE,
    author TEXT NOT NULL,
    kind TEXT NOT NULL,
    command_json TEXT NOT NULL,
    accepted INTEGER NOT NULL,
    reason TEXT,
    global_seq INTEGER
);
CREATE TABLE IF NOT EXISTS causal_violations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL,
    missing TEXT NOT NULL,
    position INTEGER NOT NULL
);
"""


class ReplicaStore:
    """Persistência append-only alinhada ao modelo determinístico em memória."""

    def __init__(self, data_dir, peer_id, epoch):
        self.peer_id = peer_id
        self.epoch = epoch
        self.path = Path(data_dir) / f"{peer_id}.sqlite3"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path, check_same_thread=False,
                                    isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)
        self._ensure_epoch(epoch)

    def close(self):
        self.conn.close()

    def _ensure_epoch(self, epoch):
        row = self.conn.execute("SELECT value FROM meta WHERE key='epoch'").fetchone()
        if row is None:
            self.conn.execute("INSERT INTO meta(key, value) VALUES('epoch', ?)", (epoch,))
            self.conn.execute(
                "INSERT INTO meta(key, value) VALUES('peer_id', ?)", (self.peer_id,))
            return
        if row[0] != epoch:
            # Nova sessão: limpa a réplica local e grava o novo epoch.
            self.conn.executescript(
                "DELETE FROM messages; DELETE FROM events; "
                "DELETE FROM causal_violations; DELETE FROM meta;")
            self.conn.execute("INSERT INTO meta(key, value) VALUES('epoch', ?)", (epoch,))
            self.conn.execute(
                "INSERT INTO meta(key, value) VALUES('peer_id', ?)", (self.peer_id,))

    def persist_apply(self, command, result, message=None, violation=None):
        """Grava o efeito de um comando já aceito/rejeitado pelo modelo em memória."""
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self.conn.execute(
                "SELECT 1 FROM events WHERE command_id=?", (command["id"],)).fetchone()
            if existing:
                self.conn.execute("COMMIT")
                return
            self.conn.execute(
                "INSERT INTO events(position, command_id, author, kind, command_json, "
                "accepted, reason, global_seq) VALUES(?,?,?,?,?,?,?,?)",
                (result["position"], command["id"], command["author"], command["kind"],
                 json.dumps(command, sort_keys=True, ensure_ascii=False),
                 int(result["accepted"]), result.get("reason"), result.get("global_seq")))
            if command["kind"] == "send" and result["accepted"]:
                self.conn.execute(
                    "INSERT INTO messages(id, author, text, reply_to, edited, deleted, "
                    "global_seq, position) VALUES(?,?,?,?,0,0,?,?)",
                    (command["id"], command["author"], command["text"], command["reply_to"],
                     result.get("global_seq"), result["position"]))
            elif command["kind"] == "edit" and result["accepted"] and message is not None:
                self.conn.execute(
                    "UPDATE messages SET text=?, edited=1 WHERE id=?",
                    (message["text"], command["message_id"]))
            elif command["kind"] == "delete" and result["accepted"]:
                self.conn.execute(
                    "UPDATE messages SET text='', deleted=1 WHERE id=?",
                    (command["message_id"],))
            if violation is not None:
                self.conn.execute(
                    "INSERT INTO causal_violations(message_id, missing, position) "
                    "VALUES(?,?,?)",
                    (violation["message_id"], violation["missing"], violation["position"]))
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def row_count(self):
        messages = self.conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        events = self.conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        return {"messages": messages, "events": events}

    def snapshot(self):
        """Estado canônico lido do disco — usado para comparar réplicas de BD."""
        messages = [
            {"id": r[0], "author": r[1], "text": r[2], "reply_to": r[3],
             "edited": bool(r[4]), "deleted": bool(r[5]), "global_seq": r[6]}
            for r in self.conn.execute(
                "SELECT id, author, text, reply_to, edited, deleted, global_seq "
                "FROM messages ORDER BY position")]
        events = [
            {"position": r[0], "id": r[1], "author": r[2], "kind": r[3],
             "command": json.loads(r[4]), "accepted": bool(r[5]), "reason": r[6],
             "global_seq": r[7]}
            for r in self.conn.execute(
                "SELECT position, command_id, author, kind, command_json, accepted, "
                "reason, global_seq FROM events ORDER BY position")]
        violations = [
            {"message_id": r[0], "missing": r[1], "position": r[2]}
            for r in self.conn.execute(
                "SELECT message_id, missing, position FROM causal_violations "
                "ORDER BY id")]
        canonical = {"messages": messages, "events": [
            {"position": e["position"], "command": e["command"], "id": e["id"],
             "accepted": e["accepted"], "reason": e["reason"],
             "global_seq": e["global_seq"]} for e in events],
            "causal_violations": violations}
        digest = hashlib.sha256(
            json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode()
        ).hexdigest()
        return {
            "path": str(self.path),
            "epoch": self.epoch,
            "peer_id": self.peer_id,
            "messages": messages,
            "events": events,
            "causal_violations": violations,
            "event_ids": [e["id"] for e in events],
            "digest": digest,
            "counts": {"messages": len(messages), "events": len(events),
                       "causal_violations": len(violations)},
        }
