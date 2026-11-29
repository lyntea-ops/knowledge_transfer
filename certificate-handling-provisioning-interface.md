# Certificate Handling on the Provisioning Interface (TLS / mTLS)

## Scope

This document describes how TLS and mutual TLS (mTLS) are handled on the SDL Provisioning Gateway (PGW) provisioning interface in the CNF (OpenShift) deployment. It covers which certificate each component uses, how the client certificate is verified, how the certificates are generated and provisioned into the cluster, and how to verify and rotate them.

The provisioning interface is the single point where an operator's provisioning system (CRM, SoapUI, hosted UI) writes subscriber data into SDL. Two interfaces are exposed through the same ingress:

- **JSON over HTTP/2** — port `9443` (TLS) / `9081` (non-TLS)
- **SPML over SOAP/HTTP(S)** — port `443` (HTTPS) / `8081` (HTTP)

Both interfaces rely on the same certificate rules: the JSON specification states that all certificate restrictions applicable to SPML also apply to JSON, and JSON adds no extra certificate functionality.

## Where the certificates sit

| Component | Role | Certificate / key files | Kubernetes secret |
| --- | --- | --- | --- |
| PGW CITM (ingress) | Terminates TLS for both SOAP and JSON clients | CA cert (`ca_client.crt`), server cert (`server_pgwcitm.crt`), server key (`server_pgwcitm.key`) | `istio.tls-citm-cert` (`root-cert.pem`, `cert-chain.pem`, `key.pem`) |
| PGW Core / PGW LI | Presents its client certificate to the server side (e.g. ARPF for AuC re-encryption) | CA cert, client cert (`client_pgwclient.crt`), client key (`client_pgwclient.key`) | `manual-certs-pgw` / `manual-certs-pgwli` (`ca.crt`, `tls.crt`, `tls.key`) |
| PGW Core (trust store) | Verifies incoming client certificates | CA bundle at `/opt/nokia/signed-cabundle/ca.crt`; JKS stores at `/etc/provgw/JKS/` | `secret-certbundle` (`ca.crt`) |
| Tomcat hosted UI (SDLA) | mTLS client to PGW | server root CA in `3gpphssTrustedStore.keystore`, client cert + key in `3gpphssGui.keystore` | `tomcat-certs` |
| SoapUI (external client) | mTLS client to PGW | server root CA in `rootserver.keystore`, client cert + key in `pgwclient.keystore` | local files |

Two root CAs are used, with different subjects:

- `CN=SDLRootCA_Client` — signs client certificates (`ca_client.crt` / `ca_client.key`)
- `CN=SDLRootCA_Server` — signs server certificates (`ca_server.crt` / `ca_server.key`)

In the CNF, the SSL server certificate is deployed on **CITM** (in the VNF deployment it was on the Apache load balancer). The digital-signature related certificates remain on the PGW Tomcat side.

## How mTLS works on the provisioning interface

### Server authentication (TLS)

The provisioning client connects to the CITM virtual IP over the OAM network. The server certificate stored on CITM is presented to the client; the client validates it against its own trusted server root CA (`ca_server.crt` / `rootserver.keystore` / `3gpphssTrustedStore.keystore`).

### Client authentication (mTLS)

Client authentication is controlled by `enableSecurity`:

- **JSON interface**: `enableSecurity = true` in `/etc/provgw/globalConfig.properties`, enabled by default on the Provisioning pods. The CNF-level parameter is `globalSettings_enableSecurity` in configmap `commoninfra`.
- **SPML interface**: `enableSecurity=true` enables SOAP security.

When security is off, no client certificate is required and the request is processed as the default (unsecured) PGW user. When security is on, PGW performs a two-step check on the incoming client certificate:

1. **Certificate chain check** — extract the TLS client certificate from the handshake and verify it against the root CA configured on the Provisioning pod (`ca_client.crt` in the trust store). The certificate must be derived from that CA; otherwise the request is rejected.
2. **Identity check** — read the CN from the certificate. The expected format is `username.postfix`. The part before the last dot is matched against a PGW user in user management; the part after the last dot is matched against the configured `permitted-cn-postfix` list. PGW provides `ProvGW` and `Carmen` as default postfixes. A match accepts the request; otherwise it is rejected.

**Example**: certificate CN `pgwclient.qd4ls.com` with `permitted-cn-postfix` set to `com` resolves to SOAP user `pgwclient.qd4ls`.

### Authentication methods by interface

| Method | SPML / SOAP | JSON / HTTP2 |
| --- | --- | --- |
| Server-side TLS | Yes (HTTPS) | Yes (port 9443) |
| TLS client certificate (mTLS) | Yes, over HTTPS | Yes, this is the only client authentication method |
| XML digital signature (X.509) | Yes | No |
| Username / password | Yes (`authSOAPUsrPwdClientIP`, `authSOAPUsrMethod`) | No |
| CN format | `prefix.postfix` | `username.postfix` |

If both an XML signature certificate and an SSL client certificate are present on an SPML request, the XML signature certificate takes precedence for extracting the user, and the response is signed as well.

### enhancedSecurity (SPML)

When `enhancedSecurity` is enabled, the `prefix.postfix` check is replaced by a direct field match:

- `user-identity-certificate-field` selects `CN` and/or `SAN_DNS` (comma separated, tried in order). If the first configured field exists but matches no user, the request is rejected with HTTP 403 — later fields are not tried.
- `security-level=STRICT` requires an exact match of the whole string against a configured SOAP user.
- `security-level=MIGRATION` falls back to the `prefix.postfix` check when the exact match fails.

### Protocol and cipher constraints

- SPML HTTPS uses TLS 1.2 (SSL v2/v3 are supported in the specification but should not be used). The server-side cipher list includes DHE_RSA / ECDHE_RSA / ECDHE_ECDSA with AES-GCM and AES-CBC SHA256/384 suites.
- JSON requires HTTP/2, which mandates a minimum of **TLS 1.2**. The PGW supports TLS 1.2 for JSON by default and provides **no script to change the TLS version**. The TLS 1.2 hardening script that weakens security on the Provisioning bulk pod does not affect the JSON ports.
- All ciphers denied by RFC 7540 Appendix A are rejected on the JSON interface. If the client offers only denied ciphers, the connection is not established.
- Certificate Revocation Lists (CRL) are not supported by the SPML interface specification.

## Prerequisites

- `oc` / `kubectl` access to the PGW namespace, with permission to create and edit secrets and configmaps.
- OpenSSL and Java `keytool` on the jump host where the CA files are kept.
- `oam-cli` access on the PGW CAS pod for the PGW configuration commands.
- The original CA private keys (`ca_client.key`, `ca_server.key`) used during the SDL / PGW / SDLA deployment.
- The CITM virtual IP and FQDN, and the provisioning client IP and FQDN, to put into the certificate SANs.

## Step 1 — Generate the two root CAs

CA for signing client certificates:

**Command**
```bash
openssl req -x509 -newkey rsa:2048 -keyout ca_client.key -out ca_client.crt -days 3650 -nodes -subj "/CN=SDLRootCA_Client"
```

CA for signing server certificates:

**Command**
```bash
openssl req -x509 -newkey rsa:2048 -keyout ca_server.key -out ca_server.crt -days 3650 -nodes -subj "/CN=SDLRootCA_Server"
```

An alternative is `openssl genrsa -des3` followed by `openssl req -x509 -new -key`, which password-protects the CA private key.

## Step 2 — Create the certificate extension files

Server certificate: `IP.1` is the CITM VIP and `DNS.1` is the CITM FQDN.

**File content**
```
authorityKeyIdentifier = keyid,issuer
basicConstraints= CA:FALSE
keyUsage = digitalSignature,nonRepudiation,keyEncipherment,dataEncipherment
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = IP.1:10.67.25.135,DNS.1:pcrpgw.qd4ls.com
```

Client certificate: `IP.1` is the provisioning client IP and `DNS.1` is its FQDN.

**File content**
```
authorityKeyIdentifier = keyid,issuer
basicConstraints= CA:FALSE
keyUsage = digitalSignature,nonRepudiation,keyEncipherment,dataEncipherment
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = IP.1:10.67.23.173,DNS.1:pgwclient.qd4ls.com
```

## Step 3 — Generate and sign the server certificate

**Command**
```bash
openssl req -out server_pgwcitm.csr -new -newkey rsa:2048 -keyout server_pgwcitm.key \
  -subj "/CN=pcrpgw.qd4ls.com/OU=CNS/O=Nokia/L=Qingdao/ST=Shangdong/C=CN" -nodes
openssl x509 -req -in server_pgwcitm.csr -CA ca_server.crt -CAkey ca_server.key \
  -CAcreateserial -out server_pgwcitm.crt -days 3650 -sha256 -extfile server.ext
openssl verify -CAfile ca_server.crt server_pgwcitm.crt
```

**Output**
```
server_pgwcitm.crt: OK
```

## Step 4 — Generate and sign the client certificate

**Command**
```bash
openssl req -out client_pgwclient.csr -new -newkey rsa:2048 -keyout client_pgwclient.key \
  -subj "/CN=pgwclient.qd4ls.com/OU=CNS/O=Nokia/L=Qingdao/ST=Shangdong/C=CN" -nodes
openssl x509 -req -in client_pgwclient.csr -CA ca_client.crt -CAkey ca_client.key \
  -CAcreateserial -out client_pgwclient.crt -days 3650 -sha256 -extfile client.ext
openssl verify -CAfile ca_client.crt client_pgwclient.crt
```

**Output**
```
client_pgwclient.crt: OK
```

## Step 5 — Provision the server certificate on PGW CITM

The secret maps the CITM fields: `root-cert.pem` is the CA certificate, `cert-chain.pem` the server certificate, `key.pem` the server private key.

**Command**
```bash
oc create secret -n pcrpgw01-ns generic istio.tls-citm-cert \
  --from-file=root-cert.pem=ca_client.crt \
  --from-file=key.pem=server_pgwcitm.key \
  --from-file=cert-chain.pem=server_pgwcitm.crt \
  --dry-run=client -o yaml | oc apply -f -
```

**Output**
```
secret/istio.tls-citm-cert configured
```

CITM does not read the CA from `istio.tls-citm-cert`; the CA must also be present in `secret-certbundle` as `ca.crt`. A manually created CITM secret must carry the label `signed-cert: "true"`.

## Step 6 — Provision the client trust CA on PGW Core

`secret-certbundle` supplies the CA that the Provisioning pod uses to verify incoming client certificates. It is mounted into PGW Core at `/opt/nokia/signed-cabundle/ca.crt`.

**Command**
```bash
oc create secret -n pcrpgw01-ns generic secret-certbundle \
  --from-file=ca.crt=ca_client.crt \
  --dry-run=client -o yaml | oc apply -f -
```

**Output**
```
secret/secret-certbundle configured
```

Restart the PGW pods after changing this secret so they reload the trust store:

**Command**
```bash
oc delete pod pcrpgw01-pgw-0 pcrpgw01-pgw-1 -n pcrpgw01-ns
```

## Step 7 — Provision the client certificate on PGW Core / LI

PGW uses this certificate when it acts as a client, for example to ARPF in the AuC re-encryption interface.

**Command**
```bash
oc create secret -n pcrpgw01-ns generic manual-certs-pgw \
  --from-file=ca.crt=ca_client.crt \
  --from-file=tls.key=client_pgwclient.key \
  --from-file=tls.crt=client_pgwclient.crt \
  --dry-run=client -o yaml | oc apply -f -
```

The PGW LI and CAS equivalents use `manual-certs-pgwli` and `manual-certs-pgwcas` with the same `ca.crt` / `tls.crt` / `tls.key` fields.

## Step 8 — Configure PGW

Set the permitted CN postfix, create the SOAP user that the certificate CN maps to, and keep the username/password-with-client-IP feature disabled (see Notes).

**Command**
```bash
oc exec -it pcrpgw01-pgwcas-658f6bb496-cwwk4 -- bash
set pgw config service-config provisioning security permitted-cn-postfix com
set pgw config service-config provisioning user-management spml-users pgwclient \
  ldap-user pgwOperDEFAULT no-trigger-ldap-user noTrgOpDEFAULT \
  authorisation-group-list [ pgwDefaultGroup pgwSoapSpmlGroupDEFAULT ] \
  language en_en_en request-priority-profile globalSPMLPriorityProfile \
  tenant-name DEFAULT soap-user-name pgwclient.qd4ls
set pgw config service-config provisioning features \
  feature-list authSOAPUsrPwdClientIP feature-active false
commit
```

**Output**
```
Commit complete.
```

Verify the security switch on the Provisioning pod:

**Command**
```bash
oc exec -it pcrpgw01-pgw-0 -- bash
grep enableSecurity /etc/provgw/globalConfig.properties
```

**Output**
```
# A flag whether security on SOAP interfaces is enabled or disabled (default disabled)
globalSettings.enableSecurity=True
```

## Step 9 — Provision the keystores for the Tomcat hosted UI

The hosted UI uses a trust store containing the server root CA and a GUI keystore containing its client certificate and key.

**Command**
```bash
keytool -import -trustcacerts -alias rootserver \
  -keystore 3gpphssTrustedStore.keystore -file ca_server.crt
openssl pkcs12 -export -in client_pgwclient.crt -inkey client_pgwclient.key \
  -name pgwclient.qd4ls.com -out pgwclient.p12
keytool -importkeystore -deststorepass <password> \
  -destkeystore 3gpphssGui.keystore -srckeystore pgwclient.p12 -srcstoretype PKCS12
oc create secret generic tomcat-certs \
  --from-file=3gpphssGui.keystore --from-file=3gpphssTrustedStore.keystore \
  -n pcrsdla01-ns
```

The secret is mounted at `/var/lib/hosted_ui/data/certs`. Enable it in the SDLA input JSON:

**File content**
```json
"certs": {
  "tomcat_certs_mount_path": "/var/lib/hosted_ui/data/certs",
  "enabled": true
}
```

Update SDLA through NCOM after changing the input JSON.

## Step 10 — Provision the keystores for SoapUI

SoapUI needs a trust store for the server certificate and a keystore for its client certificate.

**Command**
```bash
keytool -import -trustcacerts -alias rootserver \
  -keystore rootserver.keystore -file ca_server.crt
keytool -import -trustcacerts -alias pgwclient \
  -keystore pgwclient.keystore -file client_pgwclient.crt
```

Import both keystores into SoapUI, then select `pgwclient.keystore` in the SSL settings of the request properties. If SoapUI reports an error after importing generated files, regenerate the keystores on the CA host and copy them over.

## Step 11 — Verify the provisioned certificates

In CITM:

**Command**
```bash
oc exec -it citm-instance1-5d79f99954-z2cvt -c citm-instance1-controller -- bash
openssl x509 -noout -text -in /nginx-config/ssl/ca-pcrpgw01-ns-secret-certbundle.pem
```

Check that the subject and issuer are the expected root CA.

In PGW Core:

**Command**
```bash
oc exec -it pcrpgw01-pgw-0 -- bash
cd /opt/nokia/signed-cabundle
openssl x509 -noout -text -in ca.crt
keytool -list -keystore /etc/provgw/JKS/CACert.keystore -v
```

**Output**

The keystore contains the trusted CA entries, for example `ca` (`CN=SDLRootCA`) and `pgw_notification-ca-0` (`CN=SDLRootCA_Client`).

## Step 12 — Renew or replace a certificate

In the manual certificate framework, certificates must be updated before expiry. Base64-encode the new certificate and edit the corresponding key of the secret:

**Command**
```bash
base64 -w0 server_pgwcitm.crt
oc edit secret istio.tls-citm-cert -n pcrpgw01-ns
```

**Output**

The container picks up the new certificate within roughly 60-120 seconds. Only **new** TLS connections use the new certificate; existing connections are neither terminated nor updated.

In the CMP framework, adjust configmap `cmpclient-common-cert-config` (`duration`, `renewalBefore`, `rotationPolicy`, `algorithm`, `size`, `batchSize`, `cmpConnectionTimeout`) and trigger the rotation job:

**Command**
```bash
kubectl create job --from=cronjob/cmpclient-cronjob cmpclient-manual-<date> -n <namespace>
```

## Notes

- **Client IP authentication is not supported in CNF.** Enabling `authSOAPUsrPwdClientIP` with `authentication-method optPwdWithClientIP` produces `Client IP Authentication Failed for SPML request` and `Authentication unsuccessful for the scheme : optPwdWithClientIP`. Use certificate-based or password-only authentication instead.
- **CNF uses a single CA bundle per PGW CNF** in `ca.crt`; PGW cannot tell which interface a CA certificate belongs to, so the same certificate may appear under several aliases in the keystore.
- **AuC re-encryption is not certificate re-signing.** It is a separate PGW-to-AuC/ARPF interface controlled by `reencryption-enabled`, `send-cert-chain`, and the `aucsubca` mTLS alias. It needs its own client/server certificates but does not change the provisioning interface certificates.
- **CRL handling differs by layer**: the SPML interface specification says CRL is not supported, while PGW operations and maintenance documents provide a CRL framework at the platform level.
- **Security can only be disabled globally** via `globalSettings_enableSecurity` in configmap `commoninfra`; it cannot be disabled for the Provisioning or LI pod alone, and a pod restart is required. Disabling it is not recommended.

## References

- `sdl_25_7_json_provisioning_interface_specification_cnf.md` — sections 3, 4, 5, 5.1
- `sdl_25_7_prov_spml_interface_cnf.md` — sections 4.8.1, 4.8.3, 4.8.4
- `sdl_25_7_provisioning_gateway_description_CNF.md` — section 4.1
- `sdl_25_7_pgw_operations_and_maintenance_CNF.md` — sections 12.1, 12.2, 12.5.3, 12.19, 12.20
- `sdl_25_7_sdl_security_hardening_specification_cnf.md` — sections 7.1, 7.2
- Local exercise notes: `Steps for Perfectum.pdf`, `1_Certificate Files.pdf`, `2`-`11` certificate PDFs
