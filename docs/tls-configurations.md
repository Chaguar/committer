<!--
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
-->
# TLS Configuration for Committer Services and their Monitoring service
This guide explains how to configure Transport Layer Security (TLS) for Committer services. TLS ensures secure communication whether a service operates as a **server** (accepting incoming connections) or as a **client** (initiating outbound connections).

## Configuration Structure
Each service configuration may include a `tls` section. This section defines the TLS mode and the filesystem paths to the required certificate files.

### Parameters
> Note: In this document, “CA certificates” refer to TLS root CA certificates used to verify the TLS certificate of a component (e.g., sidecar, coordinator, verifier, committer, query) acting as a server or client.

| Field | Type | Description                                                                                                                                                    |
| :--- | :--- |:---------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **`mode`** | String | TLS operation mode: `none`, `tls`, `mtls`. Determines how credentials are built and enforced.                                                                  |
| **`cert-path`** | String | Path to the server/client TLS certificate (public key).                                                                                                        |
| **`key-path`** | String | Path to the server/client TLS private key.                                                                                                                     |
| **`ca-cert-paths`** | List | Paths to **TLS root CA certificates** used to verify the server's certificate (when acting as a client) or the client's certificate (when acting as a server). |

### Modes explanation

| Mode       | Description                                                                                                                                                                             |
|:-----------|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **`none`** | Starts the server with insecure.NewCredentials().                                                                                                                                       |
| **`tls`**  | Requires only the server certificate and its private key. The client has to verify the server's certificate using the root CA that issued it (client doesn't present any certificates).|
| **`mtls`** | Both sides of the connection must present valid certificates. The component's certificate is verified against the trusted CAs defined in ca-cert-paths.                                 |


## Configuration Examples

### Server Configuration
Use this configuration when the service is acting as a server (accepting incoming secure connections).

```yaml
tls:
  # starts the service with mutual tls.
  mode: mtls
  # the public certificate presented to the client to establish identity.
  cert-path: /server-certs/public-key.pem
  # the private key used to sign the handshake, proving ownership of the certificate.
  key-path: /server-certs/private-key.pem
  # the root CA certificates that verify the client's credentials.
  ca-cert-paths:
    - /server-certs/ca-certificate.pem
```

### Client Configuration
Use this configuration when the service is acting as a client (initiating secure connections to another service).

```yaml
tls:
  # client starts with mutual tls.
  mode: mtls
  # the public certificate presented to the server to establish identity.
  cert-path: /client-certs/public-key.pem
  # the private key used to sign the handshake, proving ownership of the certificate.
  key-path: /client-certs/private-key.pem
  # the root CA certificates that verify the server's credentials.
  ca-cert-paths:
    - /client-certs/ca-certificate.pem
```

### Monitoring Configuration
When configuring TLS for the monitoring service, it operates as a server (accepting incoming connections from monitoring clients). Therefore, the TLS configuration includes the identity of the service (certificate and private key), and CA certificates used to verify client credentials in demand.

```yaml 
monitoring:
  endpoint: :2117
  tls:
    mode: mtls
    cert-path: /server-certs/public-key.pem
    key-path: /server-certs/private-key.pem
    ca-cert-paths:
      - /server-certs/ca-certificate.pem
```

## Orderer Client TLS

When a service connects to the ordering service, it acts as a **TLS client**. In this case, the configuration includes both:
1. Client-side TLS credentials under `orderer.tls`, and
2. Per-organization orderer connection details under `orderer.organizations`.

`orderer.organizations` maps **organization MSP IDs** to their orderer endpoints and the **TLS root CAs** used to verify those orderers’ TLS certificates. This supports multi-organization deployments where each org can define its own orderers and trust roots.

| Field | Type | Description |
| :--- | :--- | :--- |
| **`orderer.organizations`** | Map | Maps organization MSP IDs to their orderer connection details (endpoints + TLS root CAs). |
| **`orderer.organizations.<mspid>.endpoints`** | List | Orderer endpoints for the organization (e.g., `id=0,broadcast,deliver,orderer:7050`). |
| **`orderer.organizations.<mspid>.ca-cert-paths`** | List | Paths to **TLS root CA certificates** used to verify that org’s orderers’ TLS certificates. |
| **`orderer.tls.mode`** | String | TLS operation mode for the client connection to orderers: `none`, `tls`, `mtls`. |
| **`orderer.tls.cert-path`** | String | Path to the **client TLS certificate** (public key). Required for `mtls`. |
| **`orderer.tls.key-path`** | String | Path to the **client TLS private key**. Required for `mtls`. |
| **`orderer.tls.common-ca-cert-paths`** | List | Paths to shared **TLS root CA certificates** used to verify orderer TLS certificates across organizations. |

### Orderer client configuration example

```yaml
orderer:
  channel-id: mychannel

  # organizations maps organization MSP IDs to their orderer connection details.
  # Each org can define its own orderer endpoints and TLS root CAs used to verify orderer TLS certificates.
  organizations:
    org0:
      endpoints:
        - id=0,broadcast,deliver,orderer:7050
      # TLS root CA certificates used to verify the orderer's TLS certificate.
      ca-cert-paths:
        - /client-certs/ca-certificate.pem

  # Client-side TLS credentials used when connecting to orderers.
  tls:
    # TLS mode for the client connection: none, tls, mtls.
    mode: mtls

    # Client certificate/key (required for mtls).
    cert-path: /client-certs/public-key.pem
    key-path: /client-certs/private-key.pem

    # Additional TLS root CA certificates shared across orgs (used to verify orderer TLS certificates).
    common-ca-cert-paths:
      - /client-certs/ca-certificate.pem
```



## Database TLS

Database connections use the same TLS settings in VC, Query, Snapshot Hasher, and the database initialization command.

| Field | Description |
| :--- | :--- |
| `tls.mode` | `none` disables TLS. `tls` verifies the database certificate and hostname. `mtls` also presents a client certificate to the database. |
| `tls.ca-cert-path` | Path to the CA certificate used to verify the database certificate. Required for `mtls`. |
| `tls.cert-path` | Path to the client certificate (PEM). Required for `mtls`. |
| `tls.key-path` | Path to the client private key (PEM). Required for `mtls`. |

### Mutual TLS configuration example

```yaml
database:
  tls:
    mode: mtls
    ca-cert-path: /server-certs/ca.pem
    cert-path: /client-certs/client.crt
    key-path: /client-certs/client.key
```

The database must trust the CA that issued the client certificate and require a client certificate for the configured database role. For PostgreSQL, set `ssl_ca_file` and add a `hostssl` rule in `pg_hba.conf`. For YugabyteDB YSQL, configure client-to-server TLS with the client CA in `certs_for_client_dir` and set the corresponding `hostssl` rule in `ysql_hba_conf_csv`.

For example, this rule requires both a SCRAM password and a trusted client certificate whose common name matches the `vc` database role:

```text
hostssl state_db vc 192.0.2.0/24 scram-sha-256 clientcert=verify-full
```

Replace the database name, role, and client network with your deployment values. Place the rule before any broader matching rule, and do not allow a plaintext fallback for that role. For ML-DSA certificates, both the service and the database TLS stack must support ML-DSA with TLS 1.3.
