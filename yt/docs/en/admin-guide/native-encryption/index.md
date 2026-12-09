---
metadata:
    - property: 'og:title'
      content: 'How encryption works'
    - property: 'og:description'
      content: 'How {{product-name}} cluster components negotiate TLS encryption for internal traffic.'
    - property: 'og:type'
      content: 'article'
    - property: 'og:url'
      content: 'https://ytsaurus.tech/docs/en/admin-guide/native-encryption/'
    - property: 'article:tag'
      content: 'admin-guide/native-encryption'
    - property: 'article:modified_time'
      content: '2026-03-30T17:00:00+03:00'
    - property: 'article:author'
      content: 'Zakhar Telukh'
---

# How encryption works

{{product-name}} supports encryption of internal traffic between cluster components using TLS. For setup instructions, see [Enable encryption](enable.md).

## Overview {#overview}

All components in a {{product-name}} cluster — master servers, data nodes, proxies, and schedulers — communicate over the internal native RPC protocol. By default, data is transmitted in plaintext, which is acceptable as long as the network is trusted. However, if your cluster operates in a public network, or if you need to protect sensitive data, you should enable traffic encryption.

{{product-name}} supports [two connection security modes](configuration.md#configuration-examples):

- [Mutual authentication (mTLS)](configuration.md#example-mtls) — both sides verify each other's certificates.
- [One-way encryption](configuration.md#example-one-way) — the client verifies the server's identity.

With certificate rotation, you can update certificates without service interruptions. When deploying on Kubernetes, you can use cert-manager for [automatic certificate rotation](enable.md#k8s-cert-rotation).

{% note info %}

Native protocol encryption is available starting with {{product-name}} version 25.2.

{% endnote %}

## Encryption architecture {#architecture}

To configure encryption correctly, it's important to understand how components interact within a {{product-name}} cluster. Below, we explain the transport-layer architecture and the process of establishing a secure connection.

### What is the bus layer {#what-is-bus-layer}

The `bus` is the transport layer in {{product-name}} that handles message delivery between components such as schedulers, proxies, data nodes, and others. The `bus` works with messages, which makes their size clearly defined — unlike standard TCP, which operates on a byte stream.

<div class="mermaid-diagram-compact">

```mermaid
%%{init: {'theme':'base', 'themeVariables': { 'fontSize': '11px', 'fontFamily': 'Arial', 'primaryColor': '#fff3e0', 'primaryTextColor': '#000', 'primaryBorderColor': '#000', 'lineColor': '#000', 'secondaryColor': '#e8f5e8', 'tertiaryColor': '#f3e5f5' }, 'sequence': { 'autonumber': false } }}%%
sequenceDiagram
    participant RPC as RPC
    participant Bus as Bus
    participant TCP as TCP

    Note over RPC: Creates a Protobuf message
    rect rgb(255, 243, 224)
    RPC->>Bus: Sends the message as a sequence of bytes
    end
    rect rgb(232, 245, 232)
    Bus->>Bus: Determines the message size
    end
    rect rgb(232, 245, 232)
    Bus->>TCP: Sends bytes over TCP
    end
    rect rgb(232, 245, 232)
    TCP->>TCP: Network transmission
    end
    rect rgb(232, 245, 232)
    TCP->>Bus: Receives bytes
    end
    rect rgb(232, 245, 232)
    Bus->>Bus: Waits for the full message<br/>based on the known size
    end
    rect rgb(255, 243, 224)
    Bus->>RPC: Sends the assembled message
    end
    Note over RPC: Processes the Protobuf message
```

</div>

The RPC layer operates above the `bus` layer, assembling Protobuf messages from the transmitted bytes. The TCP layer, which handles network data transmission, sits below the `bus` layer. The `bus` layer knows the exact size of each message and waits for all bytes to arrive before passing the message upward.


The diagram below shows how {{product-name}} cluster components interact with one another and with external clients. Traffic encryption is configured and applied only within the cluster — between its components such as HTTP proxies, master servers, and data nodes. The type of external client doesn't affect encryption: it can be a regular HTTP client, CHYT, SPYT, or any other service. For the full list of components that support encryption, see [Components for configuration](configuration.md#components-list).


![](../../../_images/encryption-diagram-en.svg)

Each component (master server, scheduler, data node, and others) performs two roles at once:

- `bus_client` — initiates outgoing connections to other components.
- `bus_server` — accepts incoming connections from other components.

For example, when an HTTP proxy requests data from a master server:

- The HTTP proxy acts as a `bus_client` (connection initiator).
- The master server acts as a `bus_server` (recipient).

At the same time, the master server can also act as a `bus_client` when communicating with other cluster components.

### Establishing a secure connection {#secure-connection-process}

Establishing an encrypted connection between components happens in several stages:

1. **TCP connection setup** — the client and server establish a standard TCP connection.
2. **Handshake exchange** — the client sends its handshake to the server, and the server then sends its handshake to the client.
3. **Encryption decision** — each side determines, based on the peer's handshake, whether an SSL connection should be established.
4. **SslAck exchange** — if encryption is required, the client and server exchange fixed-size SslAck packets.
5. **Switching to SSL mode** — after exchanging SslAck, both sides switch to using the SSL library.

<div class="mermaid-diagram-compact">

```mermaid
%%{init: {'theme':'base', 'themeVariables': { 'fontSize': '5px', 'fontFamily': 'Arial', 'primaryColor': '#fff3e0', 'primaryTextColor': '#000', 'primaryBorderColor': '#000', 'lineColor': '#000', 'secondaryColor': '#e8f5e8', 'tertiaryColor': '#f3e5f5' }, 'sequence': { 'autonumber': false } }}%%
sequenceDiagram
    participant C as Client<br/>(bus_client)
    participant S as Server<br/>(bus_server)

    Note over C,S: TCP setup
    rect rgb(255, 243, 224)
    C->>S: TCP connection
    end

    Note over C,S: Handshake exchange
    rect rgb(255, 243, 224)
    C->>S: Client handshake
    end
    rect rgb(255, 243, 224)
    S->>C: Server handshake
    end

    Note over C,S: Encryption decision
    rect rgb(232, 245, 232)
    C->>C: Server handshake analysis
    end
    rect rgb(232, 245, 232)
    S->>S: Client handshake analysis
    end

    Note over C,S: SslAck exchange
    rect rgb(255, 243, 224)
    C->>S: SslAck
    end
    rect rgb(255, 243, 224)
    S->>C: SslAck
    end

    Note over C,S: SSL mode
    rect rgb(255, 243, 224)
    C->>S: Data over TLS
    end
    rect rgb(255, 243, 224)
    S->>C: Data over TLS
    end
```

</div>


**Handshake** is a Protobuf message exchanged by components immediately after a TCP connection is established. It includes:

- `encryption_mode` — the encryption requirements (`disabled`/`optional`/`required`).
- `verification_mode` — the certificate verification requirements (`none`/`ca`/`full`).

Key properties of a handshake:

- **Variable size** — because it's a Protobuf message, its size may change when new fields are added.
- **Defined sequence** — the client sends its handshake first, the server receives it and then sends its own.
- **Decision point** — each side analyzes the peer's handshake and its own configuration to determine whether an encryption should be established.

### Encryption decision {#encryption-decision}

Each component decides whether to establish encryption based on:

- Its own configuration (`encryption_mode`, `verification_mode`).
- The peer's configuration (as provided in the handshake).

If one side is configured as `required` and the other as `disabled`, the connection won't be established. For other combinations, see the [mode compatibility table](configuration.md#encryption-modes-compatibility).

## Performance {#performance}

Encryption increases CPU load and may slightly reduce performance. Based on test results:

- CPU load increases by 5–15%, depending on the operation type.
- Throughput decreases by 3–10%.
- Latency increases by 1–5 ms.

<style>
.mermaid-diagram {
  max-width: 800px !important;
  margin: 20px auto !important;
  text-align: center !important;
  display: block !important;
}

.mermaid-diagram svg {
  max-width: 120% !important;
  height: auto !important;
  display: block !important;
  margin: 0 auto !important;
  font-family: Arial, sans-serif !important;
}

.mermaid-diagram-compact {
  max-width: 800px !important;
  margin: 20px auto !important;
  text-align: center !important;
  display: block !important;
}

.mermaid-diagram-compact svg {
  max-width: 140% !important;
  max-height: 700px !important;
  height: auto !important;
  display: block !important;
  margin: 0 auto !important;
  font-family: Arial, sans-serif !important;
  transform: scaleX(1) scaleY(1);
  transform-origin: center;
}

.mermaid-diagram-small {
  max-width: 700px !important;
  margin: 20px auto !important;
  text-align: center !important;
  display: block !important;
}

.mermaid-diagram-small svg {
  max-width: 100% !important;
  height: auto !important;
  display: block !important;
  margin: 0 auto !important;
  font-family: Arial, sans-serif !important;
  transform: scale(1);
  transform-origin: center;
}
</style>
