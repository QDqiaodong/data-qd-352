# Telemetry receipt cutover

A gateway accepts `(id, reading)` telemetry receipts. Repeating the same identity and value acknowledges the existing receipt, while changing the value returns conflict. An operator can mirror the primary to a spare, observe a dual-write phase, then promote the spare once both stores agree. This trusted private demo serializes phase transitions with admissions. Redis runs in memory, so the baseline does not guarantee recovery after losing a container.

Requirements are Docker Compose, local `redis:7.0.12` and `solo-lite-verifier:20261126-v3`. Run `sh check.sh`. It starts two real Redis containers, the gateway and a four-writer load generator on an internal network with no published ports. The load generator checks stage transitions, all 145 unique acknowledged receipts, identical replay and conflicting replay. Compose cleans up the isolated environment at exit.
