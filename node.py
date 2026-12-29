import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from urllib.parse import unquote
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport_clock = 0
vector_clock = {NODE_ID: 0}

messages = []
pending_messages = []
seen_ids = set()

kv_store = {}
kv_seen_ids = set()
kv_counters = {}

state_lock = threading.Lock()

send_queues = {
    peer: queue.Queue()
    for peer in PEERS
}

kv_send_queues = {
    peer: queue.Queue()
    for peer in PEERS
}


# PART 1: Lamport Clock

def send_messages(peer, message_queue):
    url = f"http://{peer}/deliver"

    while True:
        message = message_queue.get()

        while True:
            try:
                data = json.dumps(message).encode()

                request = urllib.request.Request(
                    url,
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urllib.request.urlopen(request, timeout=1) as response:
                    response.read()

                break

            except Exception:
                time.sleep(0.5)

        message_queue.task_done()


# PART 4: Background replication

def send_kv_updates(peer, update_queue):
    url = f"http://{peer}/kv-deliver"

    while True:
        update = update_queue.get()

        while True:
            try:
                data = json.dumps(update).encode()

                request = urllib.request.Request(
                    url,
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urllib.request.urlopen(request, timeout=1) as response:
                    response.read()

                break

            except Exception:
                time.sleep(0.5)

        update_queue.task_done()


# PART 3: Causal Order

def get_message_counts():
    counts = {}

    for message in messages:
        sender = message["from"]
        counts[sender] = counts.get(sender, 0) + 1

    return counts


def can_deliver(message):
    counts = get_message_counts()

    for sender, required in message["seen"].items():
        if counts.get(sender, 0) < required:
            return False

    return True


def process_pending_messages():
    global lamport_clock

    changed = True

    while changed:
        changed = False

        for message in list(pending_messages):

            if can_deliver(message):

                lamport_clock = max(
                    lamport_clock,
                    message["lamport"]
                ) + 1

                for node, value in message["vc"].items():
                    vector_clock[node] = max(
                        vector_clock.get(node, 0),
                        value
                    )

                vector_clock[NODE_ID] += 1

                messages.append({
                    "text": message["text"],
                    "from": message["from"],
                    "lamport": message["lamport"],
                    "vc": dict(message["vc"]),
                    "seen": dict(message["seen"])
                })

                pending_messages.remove(message)
                changed = True


def receive_message(message):
    message_id = message["id"]

    with state_lock:

        if message_id in seen_ids:
            return

        seen_ids.add(message_id)
        pending_messages.append(message)

        process_pending_messages()


# PART 4: Vector Clock comparison

def vector_leq(x, y):
    nodes = x.keys() | y.keys()

    return all(
        x.get(node, 0) <= y.get(node, 0)
        for node in nodes
    )


def add_kv_version(key, version):
    # This function is called while state_lock is held.

    version_id = version["id"]

    if version_id in kv_seen_ids:
        return

    kv_seen_ids.add(version_id)

    incoming_vc = dict(version["vc"])

    # Remember the largest counter used by this node for this key.
    kv_counters[key] = max(
        kv_counters.get(key, 0),
        incoming_vc.get(NODE_ID, 0)
    )

    current = kv_store.setdefault(key, [])

    # If an existing version is equal to or newer than this one,
    # the incoming version is obsolete.
    if any(
        vector_leq(incoming_vc, old["vc"])
        for old in current
    ):
        return

    # Remove old versions that are before the incoming version.
    # Concurrent versions are preserved.
    current[:] = [
        old for old in current
        if not vector_leq(old["vc"], incoming_vc)
    ]

    current.append({
        "id": version_id,
        "value": version["value"],
        "vc": incoming_vc
    })


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()

        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()

        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or "{}")

    def do_GET(self):

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with state_lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        # PART 4: Read key-value versions
        path = self.path.split("?", 1)[0]

        if path.startswith("/kv/"):
            key = unquote(path[len("/kv/"):])

            with state_lock:
                versions = [
                    {
                        "value": version["value"],
                        "vc": dict(version["vc"])
                    }
                    for version in kv_store.get(key, [])
                ]

            return self.reply(200, {"versions": versions})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport_clock

        try:
            data = self.body()
        except Exception:
            return self.reply(400, {"error": "invalid JSON"})

        if self.path == "/say":

            if "text" not in data:
                return self.reply(400, {"error": "text is required"})

            with state_lock:
                lamport_clock += 1
                vector_clock[NODE_ID] += 1

                seen = get_message_counts()

                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": dict(vector_clock),
                    "seen": dict(seen)
                }

                seen_ids.add(message["id"])

                messages.append({
                    "text": message["text"],
                    "from": message["from"],
                    "lamport": message["lamport"],
                    "vc": dict(message["vc"]),
                    "seen": dict(message["seen"])
                })

            for message_queue in send_queues.values():
                message_queue.put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/deliver":

            required = ("id", "text", "from", "lamport", "vc", "seen")

            if not all(key in data for key in required):
                return self.reply(400, {"error": "invalid message"})

            receive_message(data)

            return self.reply(200, {"ok": True})

        # PART 4: Receive a replicated version
        if self.path == "/kv-deliver":

            required = ("id", "key", "value", "vc")

            if not all(key in data for key in required):
                return self.reply(400, {"error": "invalid version"})

            if not isinstance(data["vc"], dict):
                return self.reply(400, {"error": "invalid vector clock"})

            with state_lock:
                add_kv_version(data["key"], data)

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):

        # PART 4: Create a new key-value version
        path = self.path.split("?", 1)[0]

        if path.startswith("/kv/"):
            key = unquote(path[len("/kv/"):])

            if not key:
                return self.reply(400, {"error": "key is required"})

            try:
                data = self.body()
            except Exception:
                return self.reply(400, {"error": "invalid JSON"})

            if "value" not in data:
                return self.reply(400, {"error": "value is required"})

            context = data.get("context", {})

            if not isinstance(context, dict):
                return self.reply(400, {"error": "context must be an object"})

            with state_lock:

                # Never reuse this node's counter for the same key.
                own_counter = max(
                    kv_counters.get(key, 0),
                    context.get(NODE_ID, 0)
                ) + 1

                version_vc = dict(context)
                version_vc[NODE_ID] = own_counter

                version = {
                    "id": str(uuid.uuid4()),
                    "key": key,
                    "value": data["value"],
                    "vc": version_vc
                }

                add_kv_version(key, version)

            # Replication happens in the background.
            for update_queue in kv_send_queues.values():
                update_queue.put(dict(version))

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


# Start background workers for chat messages.
for peer, message_queue in send_queues.items():
    thread = threading.Thread(
        target=send_messages,
        args=(peer, message_queue),
        daemon=True
    )
    thread.start()


# Start background workers for key-value replication.
for peer, update_queue in kv_send_queues.items():
    thread = threading.Thread(
        target=send_kv_updates,
        args=(peer, update_queue),
        daemon=True
    )
    thread.start()


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
