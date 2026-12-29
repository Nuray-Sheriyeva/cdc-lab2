"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import json
import os
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
CLOCK = 0                                       # Lamport clock
VC = {}                                         # vector clock: node name -> counter
LOG = []                                        # messages that are shown
WAITING = []                                    # arrived, but not shown yet
LOCK = threading.Lock()
OUTBOX = {peer: [] for peer in PEERS}           # messages still to be sent

def sender(peer):
    while True:
        if OUTBOX[peer]:
            message = OUTBOX[peer][0]           # the oldest
            try:
                url = f"http://{peer}/receive"
                urllib.request.urlopen(url, data=json.dumps(message).encode(), timeout=1)
                OUTBOX[peer].pop(0)             # remove only after it succeeded
            except OSError:
                pass                            # retry later
        time.sleep(0.05)

def count_seen():                               # how many shown messages from each node
    counts = {}
    for m in LOG:
        counts[m["from"]] = counts.get(m["from"], 0) + 1
    return counts

def can_show(message):                          # do we have everything the sender had?
    have = count_seen()
    for node, needed in message["seen"].items():
        if have.get(node, 0) < needed:
            return False
    return True

def show(message):                              # this is the moment it counts as received
    global CLOCK
    for node, count in message["vc"].items():
        VC[node] = max(VC.get(node, 0), count)
    VC[NODE_ID] = VC.get(NODE_ID, 0) + 1
    CLOCK = max(CLOCK, message["lamport"]) + 1
    LOG.append(message)

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        elif self.path == "/log":       # TODO: /kv/<key> (Part 4)
            return self.reply(200, {"messages": LOG})
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global CLOCK
        if self.path == "/say":
            text = self.body()["text"]
            with LOCK:
                CLOCK += 1
                VC[NODE_ID] = VC.get(NODE_ID, 0) + 1
                message = {"text": text, "from": NODE_ID, "lamport": CLOCK,
                           "vc": dict(VC), "seen": count_seen()}
                LOG.append(message)
                for peer in PEERS:
                    OUTBOX[peer].append(message)
            return self.reply(200, {"ok": True})

        elif self.path == "/receive":
            message = self.body()
            with LOCK:
                for old in LOG + WAITING:       # a waiting message can be a duplicate too
                    if old["from"] == message["from"] and old["lamport"] == message["lamport"]:
                        return self.reply(200, {"ok": True})
                WAITING.append(message)
                progress = True
                while progress:                 # showing one may unlock another
                    progress = False
                    for m in WAITING:
                        if can_show(m):
                            WAITING.remove(m)
                            show(m)
                            progress = True
                            break               # start over, the list changed
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass

for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()