# Signing topology transactions offline

A topology transaction that a node can't authorize on its own is written to `<name>.tx` (the serialized transaction),
together with its hash as hexadecimal text in `<name>.hash`. The key signs it where the key is, and the process goes
on with the signed transaction:

1. `sign-topology-transaction.sh` signs `<name>.tx` with an encrypted key file and writes `<name>.sig`. For a key in a
   signing provider, `convert-signature.sh` writes `<name>.sig` from the signature that the provider made (see below).
2. `assemble-signed-transaction.sh` makes `<name>.signed` of the transaction and its signature. Pass `--proposal`
   if a node still has to sign.
3. The node loads `<name>.signed`. For the replication of a party, only `replicate-external-parties-complete.canton` loads it (see
   "Replicating parties" below): its hosting must not take effect while the new node is connected.

```
KEY_PASSWORD=... ./sign-topology-transaction.sh --transaction <name>.tx --private-key key.pem.enc \
  --expect-hash <hash of the transaction, as the online machine shows it> --output <name>
./assemble-signed-transaction.sh --transaction <name>.tx --signature <name>.sig --output <name> --proposal
```

The key that signs is the root key of the old node for a local party (`export-root-key.canton` writes it), and the
namespace key of the party for an external party.

`--yes` skips the confirmation and needs `--expect-hash`: without a person reading the transaction, its hash is the
only check. Take the hash from another channel than the files: `$(cat <name>.hash)` checks a file against a file that
the same person may have replaced, and protects against nothing. Without `--yes`, the script shows the transaction and
asks for `yes`; it needs a terminal for that. The hash in `<name>.hash` is hexadecimal text, unlike the `.hash` file
that `offline-root-key/prepare-cert.sh` writes.

Signing needs OpenSSL 3 or later, not LibreSSL (the default on macOS). Without `KEY_PASSWORD`, openssl asks for the
password of the key twice.

The signing script refuses a key that the transaction doesn't mention (a key that is only delegated to is refused as
well), and checks its own signature before it writes it. The assembler can't check a signature, as it doesn't know the public key: it checks that a signature is complete,

The signing scripts, `sign-topology-transaction.sh` and `convert-signature.sh`, refuse a key that the transaction doesn't
mention, and check the signature before they write it. The assembler can't check a signature, as it doesn't know the public key: it checks that a signature is complete,
that no key signed twice, and that the transaction decodes. A signature of another transaction is rejected by the
node that loads the result. Both write their output in full or not at all.

## Replicating parties

`replicate-local-parties.canton` needs no offline signing: the old node holds the namespace key of its local parties.
External parties are replicated with two scripts, with the offline signing above in between:

1. `replicate-external-parties-propose.canton` proposes the hosting of each external party on the new node. For each
   party it writes `<party>.replication.tx` (the transaction to sign) and `<party>.replication.hash` to `WORK_DIR`.
   In these file names, `<party>` is the party id with `::` replaced by `__`.
2. Sign and assemble each transaction as shown above, so that `<party>.replication.signed` ends up in `WORK_DIR`.
   `replicate-external-parties-complete.canton` then replicates the parties.

`upgrade-party-to-submission.canton` raises the permission of a node (`NODE`) for the parties that it hosts to
Submission. It initially writes `<party>.upgrade.tx` and `<party>.upgrade.hash` to `WORK_DIR`. That transaction must be signed with the party's key as described above (or its root key, for a local party migrated from the old node). Running again with `SUBMIT=yes` then submits `<party>.upgrade.signed`.

The scripts import the `.sc` files of their directory, so keep all the files in the same directory.

## What is signed

The 34 bytes of `<name>.hash` (in hexadecimal), as the message: `0x12 0x20` and the SHA-256 of the hash purpose (11)
and the transaction. Ed25519 and ML-DSA sign them as they are. ECDSA signs their SHA-256 (P-256, secp256k1) or
SHA-384 (P-384) digest.

| `--signature-algorithm` | Key | Signature | Format in Canton |
|---|---|---|---|
| `ed25519` | Ed25519 | 64 bytes `R \|\| S` (RFC 8032) | `SIGNATURE_FORMAT_CONCAT` |
| `ecdsa256` | P-256, secp256k1 | DER `SEQUENCE { r, s }` (RFC 3279) | `SIGNATURE_FORMAT_DER` |
| `ecdsa384` | P-384 | the same DER | `SIGNATURE_FORMAT_DER` |
| `mldsa65` | ML-DSA-65 (openssl 3.5 or later) | ML-DSA-65 signature (FIPS 204) | `SIGNATURE_FORMAT_CONCAT` |

Public keys are X.509 SubjectPublicKeyInfo in DER format. Private keys are PKCS#8 in PEM format and must be encrypted.
A node verifies the signatures of Ed25519 and ECDSA by default, but those of ML-DSA-65 only if it is configured to.

## A key in a signing provider

The key of an external party may stay in its provider (an HSM or a KMS). The provider signs the 34 bytes that the
hexadecimal `<name>.hash` encodes, as the message. `convert-signature.sh` checks the signature it returned against the
public key of the party, as exported from the provider in DER format, and writes `<name>.sig` for
`assemble-signed-transaction.sh`:

```
./convert-signature.sh --transaction <name>.tx --public-key key.der --raw-signature signature.bin \
  --signature-algorithm ecdsa256 [--signature-format p1363] --output <name>
```

A provider that takes a digest and not a message (Google Cloud KMS, Azure Key Vault, PKCS#11 `CKM_ECDSA`) needs the digest
that ECDSA signs of the message, SHA-256 for P-256 and secp256k1 and SHA-384 for P-384, which gives the same signature:

```
xxd -r -p <name>.hash | openssl dgst -sha256 -binary
```

That is for ECDSA only: an Ed25519 or ML-DSA-65 key signs the message itself.

`--signature-format p1363` is for ECDSA signatures in the form `r || s` that PKCS#11 and Azure Key Vault return (64
bytes for P-256 and secp256k1, 96 for P-384). The script converts them to the DER that Canton expects, which AWS KMS,
Google Cloud KMS and openssl return as they are.
