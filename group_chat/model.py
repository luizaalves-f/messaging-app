"""Conversa replicada determinística: sem sockets, relógio ou aleatoriedade local."""

import copy
import hashlib
import json


COMMAND_FIELDS = {
    "send": {"id", "author", "kind", "text", "reply_to"},
    "edit": {"id", "author", "kind", "text", "message_id"},
    "delete": {"id", "author", "kind", "message_id"},
}
MAX_ID_LENGTH = 80
MAX_TEXT_LENGTH = 1000


def is_valid_id(value):
    return isinstance(value, str) and 1 <= len(value) <= MAX_ID_LENGTH


def validate_command(command, members):
    if not isinstance(command, dict):
        raise ValueError("Comando deve ser um objeto.")

    kind = command.get("kind")
    if not isinstance(kind, str) or kind not in COMMAND_FIELDS:
        raise ValueError("Tipo de comando inválido.")
    if set(command) != COMMAND_FIELDS[kind]:
        raise ValueError("Campos do comando inválidos.")

    author = command["author"]
    if not isinstance(author, str) or author not in members:
        raise ValueError("Autor desconhecido.")

    if not is_valid_id(command["id"]):
        raise ValueError("Identificador do comando inválido.")
    if not command["id"].startswith(author + ":"):
        raise ValueError("O ID do comando deve identificar seu autor.")

    if "message_id" in command and not is_valid_id(command["message_id"]):
        raise ValueError("Identificador da mensagem inválido.")

    if "text" in command:
        text = command["text"]
        if not isinstance(text, str):
            raise ValueError("Texto deve ser uma string.")
        if not text.strip() or len(text) > MAX_TEXT_LENGTH:
            raise ValueError("Texto deve ter entre 1 e 1000 caracteres.")

    reply_to = command.get("reply_to")
    if reply_to is not None:
        if not is_valid_id(reply_to):
            raise ValueError("Referência de resposta inválida.")
        if reply_to == command["id"]:
            raise ValueError("Uma mensagem não pode responder a si mesma.")


class Conversation:
    def __init__(self, members):
        self.members = set(members)
        self.messages = {}
        self.order = []
        self.events = []
        self.results = {}
        self.causal_violations = []

    def apply(self, command, global_seq=None):
        validate_command(command, self.members)
        command_id = command["id"]
        if command_id in self.results:
            return self.results[command_id]
        accepted, reason = True, None
        kind = command["kind"]
        if kind == "send":
            reply_to = command["reply_to"]
            if reply_to and reply_to not in self.messages:
                self.causal_violations.append({"message_id": command_id,
                                               "missing": reply_to,
                                               "position": len(self.events) + 1})
            self.messages[command_id] = {
                "id": command_id, "author": command["author"], "text": command["text"],
                "reply_to": reply_to, "edited": False, "deleted": False,
                "global_seq": global_seq,
            }
            self.order.append(command_id)
        else:
            message = self.messages.get(command["message_id"])
            if message is None:
                accepted, reason = False, "Mensagem ainda não existe nesta réplica."
            elif message["author"] != command["author"]:
                accepted, reason = False, "Somente o autor pode alterar a mensagem."
            elif message["deleted"]:
                accepted, reason = False, "Mensagem já foi apagada."
            elif kind == "edit":
                message.update(text=command["text"], edited=True)
            else:
                message.update(text="", deleted=True)
        position = len(self.events) + 1
        result = {"id": command_id, "accepted": accepted, "reason": reason,
                  "global_seq": global_seq, "position": position}
        self.results[command_id] = result
        self.events.append({"position": position, "command": copy.deepcopy(command),
                            **result})
        return result

    def snapshot(self):
        messages = [copy.deepcopy(self.messages[i]) for i in self.order]
        # Inclui a ordem E as decisões; textos iguais, sozinhos, não bastam.
        canonical = {"messages": messages, "events": self.events,
                     "causal_violations": self.causal_violations}
        digest = hashlib.sha256(json.dumps(canonical, sort_keys=True,
                                          ensure_ascii=False).encode()).hexdigest()
        return {**copy.deepcopy(canonical), "digest": digest,
                "event_ids": [e["id"] for e in self.events]}
