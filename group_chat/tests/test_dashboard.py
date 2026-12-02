import threading
import time
import unittest

from group_chat.dashboard import Runtime
from group_chat.http_api import request_json
from group_chat.tests.helpers import config, wait_for


class DashboardIntegrationTests(unittest.TestCase):
    def test_real_processes_demonstrate_divergence_and_total_order_with_loss(self):
        runtime = Runtime(config("fifo"))
        self.addCleanup(runtime.close)
        runtime.start()
        for mode, scenario, expected in [
            ("fifo", "concurrent", "diverged"),
            ("fifo", "causal", "diverged"),
            ("total", "concurrent", "synchronized"),
            ("total", "causal", "synchronized"),
        ]:
            with self.subTest(mode=mode, scenario=scenario):
                runtime.reset(mode, loss=0.3 if mode == "total" else 0)
                runtime.demo(scenario)
                wait_for(lambda: not runtime.snapshot()["demo"]["running"], timeout=25)
                state = runtime.snapshot()
                self.assertNotIn("interrompida", state["demo"]["note"])
                self.assertEqual(state["comparison"]["status"], expected)
                self.assertTrue(all(len(s["events"]) == 2 for s in state["states"]))
                self.assertTrue(all(s["network"]["delays"] == {} for s in state["states"]))
                if mode == "total":
                    self.assertTrue(all(not s["causal_violations"] for s in state["states"]))
                elif scenario == "causal":
                    self.assertEqual(len(state["states"][2]["causal_violations"]), 1)

    def test_http_rejects_bad_commands_and_repeated_text_creates_new_messages(self):
        runtime = Runtime(config())
        self.addCleanup(runtime.close)
        runtime.start()
        url = runtime.url("ana", "/command")
        for data in [{"text": ""}, {"kind": []}, {"id": "ana:1", "text": "ID vem do peer"},
                     {"text": "ok", "author": "bruno"}, {"kind": "edit", "message_id": "missing", "text": "oi"}]:
            with self.assertRaises(ValueError):
                request_json(url, data)
        first = request_json(url, {"text": "ok"})
        second = request_json(url, {"text": "ok"})
        self.assertNotEqual(first["id"], second["id"])
        wait_for(lambda: runtime.snapshot()["comparison"]["status"] == "synchronized")
        self.assertTrue(all(len(s["messages"]) == 2 for s in runtime.snapshot()["states"]))

    def test_network_applies_loss_to_reachable_peers_when_one_is_down(self):
        runtime = Runtime(config())
        self.addCleanup(runtime.close)
        runtime.start()
        # Encerra Bruno, o segundo peer, para que o primeiro e o último continuem alcançáveis.
        process = runtime.processes[1][0]
        process.terminate()
        process.wait(5)
        with self.assertRaisesRegex(ConnectionError, "Bruno"):
            runtime.network(0.3)
        states = runtime.snapshot()["states"]
        self.assertEqual([states[0]["network"]["loss"], states[2]["network"]["loss"]], [0.3, 0.3])
        self.assertEqual(runtime.config.loss, 0.3)

    def test_snapshot_does_not_wait_for_lock_held_by_slow_operation(self):
        runtime = Runtime(config())
        self.addCleanup(runtime.close)
        runtime.start()
        # Simula um reset ou cenário segurando o lock em outra thread.
        holding, release = threading.Event(), threading.Event()

        def hold_lock():
            with runtime.lock:
                holding.set()
                release.wait(10)

        holder = threading.Thread(target=hold_lock)
        holder.start()
        self.addCleanup(holder.join)
        self.addCleanup(release.set)
        holding.wait(5)
        started = time.monotonic()
        state = runtime.snapshot()
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual(state["comparison"]["status"], "empty")
