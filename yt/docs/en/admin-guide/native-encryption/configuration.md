---
metadata:
    - property: 'og:title'
      content: 'TLS settings and configuration examples'
    - property: 'og:description'
      content: 'TLS settings for {{product-name}} cluster components and the Kubernetes operator, mode compatibility, and configuration examples.'
    - property: 'og:type'
      content: 'article'
    - property: 'og:url'
      content: 'https://ytsaurus.tech/docs/en/admin-guide/native-encryption/configuration'
    - property: 'article:tag'
      content: 'admin-guide/native-encryption'
    - property: 'article:modified_time'
      content: '2026-03-30T17:00:00+03:00'
    - property: 'article:author'
      content: 'Zakhar Telukh'
---

# TLS settings and configuration examples

To enable encryption, configure the appropriate parameters in the cluster component settings. Below is an overview of the available parameters and their usage scenarios.

## Configuration parameters {#configuration-parameters}

Encryption is enabled via the `bus_client` and `bus_server` parameters in each component's configuration:

#|
||::{halign="center" valign="center"} **Parameter**|::{halign="center" valign="center"} **Description**||
|| `encryption_mode` {#encryption_mod}| Encryption mode:
- `disabled` — encryption is turned off. If the other side requires encryption (`required`), the connection won't be established.
- `optional` — encryption is used only if requested. The connection will be encrypted if the peer's mode is `required`.
- `required` — encryption is mandatory. If the peer's mode is `disabled`, the connection will fail. ||
|| `verification_mode` | Certificate verification mode:
- `none` — no peer authentication is performed.
- `ca` — the peer is authenticated using a CA file (the certificate must be signed by a trusted CA).
- `full` — the peer is authenticated using both the CA and hostname verification against the certificate (strictest mode). ||
|| `cipher_list` | A list of cipher suites separated by colons. Example: `"AES128-GCM-SHA256:PSK-AES128-GCM-SHA256"`. ||
|| `ca` | A CA certificate or a path to the certificate file. Example: `{ "file_name" = "/etc/yt/certs/ca.pem" }`. ||
|| `cert_chain` | A certificate or a path to the certificate file. Example: `{ "file_name" = "/etc/yt/certs/cert.pem" }`. ||
|| `private_key` | A private key or a path to the key file. Example: `{ "file_name" = "/etc/yt/certs/key.pem" }`. ||
|| `load_certs_from_bus_certs_directory` | Load certificates from the `bus` certificates directory. When set to `true`, the `ca`, `cert_chain`, and `private_key` parameters are treated as file names rather than full paths. Convenient when working with external clusters. ||
|#

## Encryption mode compatibility {#encryption-modes-compatibility}

When establishing a connection, the [client and server negotiate encryption](index.md#encryption-decision). The result depends on the combination of [`encryption_mode`](#configuration-parameters) settings for `bus_client` and `bus_server`:

#|
||::{halign="center" valign="center"} **Client**|::{halign="center" valign="center"} **Server**|::{halign="center" valign="center"} **Result**||
|| `disabled` | `disabled` | Unencrypted connection ||
|| `disabled` | `optional` | Unencrypted connection ||
|| `disabled` | `required` | Connection error ||
|| `optional` | `disabled` | Unencrypted connection ||
|| `optional` | `optional` | Unencrypted connection ||
|| `optional` | `required` | Encrypted connection ||
|| `required` | `disabled` | Connection error ||
|| `required` | `optional` | Encrypted connection ||
|| `required` | `required` | Encrypted connection ||
|#

## Components for configuration {#components-list}

You can configure encryption for the following cluster components:

- controller_agent
- data_node
- discovery
- exec_node
- master
- master_cache
- proxy
- rpc_proxy
- scheduler
- tablet_node
- timestamp_provider
- clock_provider
- qt
- yql_agent

You can also enable encryption when working with external cluster components such as SPYT and CHYT.

{% note info %}

To use TLS with CHYT, you need:

- CHYT version 2.17 or later.

- Strawberry version 0.0.14 or later.

{% endnote %}


### Integration with CHYT

Unlike other components, CHYT runs inside a {{product-name}} [vanilla operation](../../user-guide/data-processing/operations/vanilla.md), so certificates are passed in a specific way:

- Strawberry reads certificates from the files specified in its configuration.
- The `cluster-connection` configuration with `bus_client`/`bus_server` parameters is taken from Cypress to determine the encryption mode and connection settings for cluster components.
- The operation receives all security settings, including certificates and encryption parameters, via a [secure_vault](*secure_vault).
- When certificates change, Strawberry recalculates the hash of the updated configuration data. If either side detects that the hash has changed, Strawberry automatically restarts the operation to apply the new settings.

The `secure_vault` allows you to pass certificates and keys to operations securely, without exposing them in plaintext. The `cluster-connection` configuration includes all the necessary settings for establishing secure connections between CHYT and other cluster components, including encryption modes (`encryption_mode`) and certificate verification modes (`verification_mode`).

## Kubernetes operator settings

### TLS parameters in the operator specification {#k8s-tls-parameters}

#|
||::{halign="center" valign="center"} **Parameter**|::{halign="center" valign="center"} **Description**||
|| `caBundle` | Reference to the secret containing the CA certificate for verification. ||
|| `tlsSecret` | Secret with the server certificate (type kubernetes.io/tls). ||
|| `tlsClientSecret` | Secret with the client certificate for mTLS. ||
|| `tlsRequired` | Require mandatory encryption (`true`/`false`). ||
|| `tlsInsecure` | Disable verification of client certificates (`true`/`false`). ||
|| `tlsPeerAlternativeHostName` | Hostname that should be checked in the certificate. ||
|#

### TLS operation modes {#k8s-tls-modes}

Different TLS operation modes are formed based on the values of `tlsRequired` and `tlsInsecure`:

#|
|| **tlsRequired** | **tlsInsecure** | **Description** | **server** | **client** ||
|| `false` | `true` | Encryption is disabled, components communicate in plaintext. | `EO-VN` | `EO-VN` ||
|| `false` | `false` | TLS is enabled but not required. The client verifies the server's certificate, but the server doesn't require TLS. | `EO-VN` | `ER-VF` ||
|| `true` | `true` | Encryption is enabled, but the server doesn't verify the client's certificate (one-way encryption). | `ER-VN` | `ER-VF` ||
|| `true` | `false` | Encryption is enabled, both sides verify each other's certificates (mutual verification). | `ER-VF` | `ER-VF` ||
|#

**Legend:**
- `EO` – Encryption Optional
- `ER` – Encryption Required
- `VN` – Verification None
- `VF` – Verification Full

## Configuration examples {#configuration-examples}

The examples below show TLS configurations for mutual and one-way certificate verification. To apply them to {{product-name}} cluster components, see [Enable encryption](enable.md).

### Mutual certificate verification (mTLS) {#example-mtls}

Configuration for the highest security level with certificate verification on both sides:

{% cut "mTLS configuration example" %}

```yaml
# Client side
bus_client:
  encryption_mode: required
  verification_mode: full
  ca:
    file_name: /etc/yt/certs/ca.pem
  cert_chain:
    file_name: /etc/yt/certs/client.pem
  private_key:
    file_name: /etc/yt/certs/client.key

# Server side
bus_server:
  encryption_mode: required
  verification_mode: full
  ca:
    file_name: /etc/yt/certs/ca.pem
  cert_chain:
    file_name: /etc/yt/certs/server.pem
  private_key:
    file_name: /etc/yt/certs/server.key
```

{% endcut %}

### One-way encryption {#example-one-way}

Configuration where only the client verifies the server's certificate:

{% cut "One-way verification example" %}

```yaml
# Client side
bus_client:
  encryption_mode: required
  verification_mode: ca
  ca:
    file_name: /etc/yt/certs/ca.pem

# Server side
bus_server:
  encryption_mode: required
  verification_mode: none
  cert_chain:
    file_name: /etc/yt/certs/server.pem
  private_key:
    file_name: /etc/yt/certs/server.key
```

{% endcut %}

[*secure_vault]: Secure vault for operation secrets.
