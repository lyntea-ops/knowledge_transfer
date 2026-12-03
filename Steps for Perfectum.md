1.Create extension file used for signing the server certificate. The IP.1, DNS.1 should be set as CITM VIP and FQDN.
```
cat > server.ext <<EOF
authorityKeyIdentifier = keyid,issuer
basicConstraints= CA:FALSE
keyUsage = digitalSignature,nonRepudiation,keyEncipherment,dataEncipherment
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = IP.1:10.67.25.135,DNS.1:pcrpgw.qd4ls.com
EOF
```
2.Create extension file used for signing the client certificate. The IP.1, DNS.1 should be set as client IP and FQDN.
```
cat > client.ext <<EOF
authorityKeyIdentifier = keyid,issuer
basicConstraints= CA:FALSE
keyUsage = digitalSignature,nonRepudiation,keyEncipherment,dataEncipherment
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = IP.1:10.67.23.173,DNS.1:pgwclient.qd4ls.com
EOF
```
3.Generate the certificate request file for server certificate.
```
openssl req -out server_pgwcitm.csr -new -newkey rsa:2048 -keyout server_pgwcitm.key -subj "/CN=pcrpgw.qd4ls.com/OU=CNS/O=Nokia/L=Qingdao/ST=Shangdong/C=CN" -nodes
```
4.Sign the server certificate with the ca.crt and ca.key used during SDL,PGW,SDLA deployment.
```
openssl x509 -req -in server_pgwcitm.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out server_pgwcitm.crt -days 3650 -sha256 -extfile server.ext
```
5.Generate the certificate request file for client certificate.
openssl req -out client_pgwclient.csr -new -newkey rsa:2048 -keyout client_pgwclient.key -subj "/CN=pgwclient.qd4ls.com/OU=CNS/O=Nokia/L=Qingdao/ST=Shangdong/C=CN" -nodes
Sign the client certificate with the ca.crt and ca.key used during SDL,PGW,SDLA deployment.
6.
openssl x509 -req -in client_pgwclient.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out client_pgwclient.crt -days 3650 -sha256 -extfile client.ext
Provision the server certificate in PGW CITM
7.
oc create secret -n pcrpgw01-ns generic istio.tls-citm-cert \
--from-file=root-cert.pem=ca.crt \
--from-file=key.pem=server_pgwcitm.key \
--from-file=cert-chain.pem=server_pgwcitm.crt \
--dry-run=client -o yaml | oc apply -f -
Provision the client certificate in PGWCore
8.
oc create secret generic manual-certs-pgw --from-file=ca.crt=ca.crt --from-file=tls.crt=client_pgwclient.crt --from-file=tls.key=client_pgwclient.key --namespace pcrpgw01-ns
PGW Configuration
9.
set pgw config service-config provisioning security permitted-cn-postfix com
set pgw config service-config provisioning user-management spml-users pgwclient ldap-user pgwOperDEFAULT no-trigger-ldap-user noTrgOpDEFAULT authorisation-group-list [ pgwDefaultGroup pgwSoapSpmlGroupDEFAULT ] language en_en_en request-priority-profile globalSPMLPriorityProfile tenant-name DEFAULT soap-user-name pgwclient.qd4ls
set pgw config service-config provisioning features feature-list authSOAPUsrPwdClientIP feature-active false
Tomcat hostedui certificate provisioning
10.
keytool -import -trustcacerts -alias rootserver -keystore 3gpphssTrustedStore.keystore -file ca.crt
openssl pkcs12 -export -in client_pgwclient.crt -inkey client_pgwclient.key -name pgwclient.qd4ls.com -out pgwclient.p12
keytool -importkeystore -deststorepass provgw -destkeystore 3gpphssGui.keystore -srckeystore pgwclient.p12 -srcstoretype PKCS12
oc create secret generic tomcat-certs --from-file=3gpphssGui.keystore --from-file=3gpphssTrustedStore.keystore -n pcrsdla01-ns
Change the parameter in SDLA's input json file and update the SDLA via NCOM.
11.
"certs": {
"tomcat_certs_mount_path": "/var/lib/hosted_ui/data/certs",
"enabled": true
},
Modify the parameters in PGW GUI.
12.
Steps for Perfectum
2025年2月21日
12:47
CBIS2_
