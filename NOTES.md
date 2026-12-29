# Notes

Team: Sheriyeva Nuray

**How to run my image:**

```bash
DOCKER_DEFAULT_PLATFORM=linux/amd64 IMAGE=ghcr.io/nuray-sheriyeva/cdc-lab2:6efacb0f7845855bcfe2b7f7e054d4067ec50ac5 docker compose up -d
```

This starts node-a, node-b and node-c on ports 8001, 8002 and 8003.

**One design decision and why:**

Each node keeps one outgoing queue per peer. A background thread removes a message only after the peer
accepts it, so the client gets an answer immediately and nothing is lost while the network is cut.
A retry can deliver a message twice, so the receiver ignores duplicates.

**One bug I had, how I found it, and a link to the commit that fixed it:**

In Part 2 I used the Lamport number as the key of the vector clock instead of the node name. The Part 2
test showed `{'1': 1}` where it expected `{'node-c': 1}`. I changed the key to `NODE_ID`. I fixed it before
committing, so the fix is part of this commit: https://github.com/nuray-sheriyeva/cdc-lab2/commit/d56ed8e0b5e221837035b84f1182ae0146fad185