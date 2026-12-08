import tempfile
import unittest
from pathlib import Path

from group_chat.model import Conversation
from group_chat.node import ChatNode
from group_chat.store import ReplicaStore
from group_chat.tests.helpers import config, wait_for


class ReplicaStoreTests(unittest.TestCase):
    def test_persist_matches_memory_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ReplicaStore(tmp, "ana", "epoch-1")
            self.addCleanup(store.close)
            conversation = Conversation(["ana", "bruno"])
            commands = [
                {"kind": "send", "id": "ana:1", "author": "ana", "text": "Olá",
                 "reply_to": None},
                {"kind": "send", "id": "bruno:1", "author": "bruno", "text": "Oi",
                 "reply_to": "ana:1"},
                {"kind": "edit", "id": "ana:2", "author": "ana", "message_id": "ana:1",
                 "text": "Olá, grupo!"},
            ]
            for seq, command in enumerate(commands, 1):
                before = len(conversation.causal_violations)
                result = conversation.apply(command, seq)
                message = conversation.messages.get(
                    command.get("message_id", command["id"]))
                violation = (conversation.causal_violations[-1]
                             if len(conversation.causal_violations) > before else None)
                store.persist_apply(command, result, message=message, violation=violation)
            self.assertEqual(conversation.snapshot()["digest"], store.snapshot()["digest"])
            self.assertEqual(store.row_count()["events"], 3)

    def test_epoch_change_clears_replica(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ReplicaStore(tmp, "ana", "epoch-a")
            conversation = Conversation(["ana"])
            command = {"kind": "send", "id": "ana:1", "author": "ana", "text": "x",
                       "reply_to": None}
            result = conversation.apply(command, 1)
            store.persist_apply(command, result, message=conversation.messages["ana:1"])
            store.close()
            store2 = ReplicaStore(tmp, "ana", "epoch-b")
            self.addCleanup(store2.close)
            self.assertEqual(store2.row_count()["events"], 0)
            self.assertEqual(store2.snapshot()["epoch"], "epoch-b")

    def test_total_order_keeps_sqlite_replicas_identical(self):
        cfg = config("total")
        data = Path(tempfile.mkdtemp())
        nodes = [ChatNode(cfg, m.id, data_dir=data / m.id) for m in cfg.members]
        for node in nodes:
            self.addCleanup(node.close)
        for node in nodes:
            node.transport.configure_network(delays={"ana": 30, "bruno": 50, "carla": 10})
        for i in range(4):
            nodes[i % 3].submit({"text": f"msg-{i}"})
        wait_for(lambda: all(len(n.snapshot()["events"]) == 4 and n.snapshot()["idle"]
                             for n in nodes))
        states = [n.snapshot() for n in nodes]
        self.assertEqual(len({s["digest"] for s in states}), 1)
        self.assertEqual(len({s["database"]["digest"] for s in states}), 1)
        self.assertTrue(all(s["digest"] == s["database"]["digest"] for s in states))
        self.assertTrue(all(Path(s["database"]["path"]).exists() for s in states))


if __name__ == "__main__":
    unittest.main()
