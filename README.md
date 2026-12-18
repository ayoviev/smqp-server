# SMQP Message Broker & DNS Server

A multi-threaded **message broker** and a **DNS server** written in Java 21. The broker implements **SMQP**
(Simple Message Queuing Protocol, an AMQP-inspired text protocol over TCP) and registers itself with the DNS
server, which speaks **SDP** (Simple DNS Protocol).

Originally written as part of a Distributed Systems course at TU Wien. A companion
[SMQP client](https://github.com/ayoviev/smqp-client) is available in a separate repository.

## Features

- **Message broker** handling many concurrent clients via a thread pool
- Exchange types: `default`, `direct`, `fanout` and `topic` (topic routing implemented with a thread-safe trie)
- Named queues, bindings, publish and subscribe
- **DNS server** with `register`, `resolve` and `unregister`, backed by a concurrent registry
- Brokers register their domain with the DNS server on startup
- Multiple broker instances (`broker-0`, `broker-1`, `broker-2`), each configured through a `.properties` file

## Architecture

| Package | Responsibility |
|---|---|
| `dslab.broker` | `Broker` (server loop, command handling), `Exchange` (routing strategies), `BQueue` |
| `dslab.dns` | `DNSServer` (SDP implementation) |
| `dslab.config` | Configuration loading and parsing |
| `dslab` | `ComponentFactory`, `IServer` |

## Build and run

Requires JDK 21 and Maven.

```bash
mvn compile
mvn exec:java@dns-0        # start the DNS server first (port 18000)
mvn exec:java@broker-0     # broker on port 20000 (also broker-1: 20010, broker-2: 20020)
```

## SMQP commands (broker)

| Command | Description |
|---|---|
| `exchange <type> <name>` | Declare an exchange (`default`, `direct`, `fanout`, `topic`) |
| `queue <name>` | Declare a queue |
| `bind <binding-key>` | Bind the current exchange and queue |
| `publish <routing-key> <message>` | Publish to matching queues |
| `subscribe` | Receive the messages of the current queue |
| `exit` | Close the connection |

## SDP commands (DNS server)

| Command | Description |
|---|---|
| `register <name> <ip:port>` | Register a domain |
| `resolve <name>` | Look up `ip:port` for a domain |
| `unregister <name>` | Remove a domain |

You can try both with `telnet localhost 20000` (broker) or `telnet localhost 18000` (DNS).

## Tech

Java 21, Maven, `java.net` sockets, `java.util.concurrent`, SLF4J, Lombok.

## Note

The test suite used during the course belongs to the course and is not included.
