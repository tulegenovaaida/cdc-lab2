import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport_clock = 0
vector_clock = {NODE_ID: 0}

messages = []
pending_messages = []
seen_ids = set()

state_lock = threading.Lock()

send_queues = {
    peer: queue.Queue()
    for peer in PEERS
}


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

                # Update Lamport clock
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

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        return self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer, message_queue in send_queues.items():
    thread = threading.Thread(
        target=send_messages,
        args=(peer, message_queue),
        daemon=True
    )
    thread.start()


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
