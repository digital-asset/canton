#!/usr/bin/env bash

# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

source "$(dirname "$0")/../offline-root-key/utils.sh"

usage() {
  cat <<USAGE
Usage: $0 --transaction <path> --public-key <path> --raw-signature <path> --signature-algorithm <ed25519|ecdsa256|ecdsa384|mldsa65> --output <prefix> [--signature-format <der|p1363>]

Turns the signature that a signing provider (an HSM or a KMS) made of a transaction hash into the signature file that
assemble-signed-transaction.sh reads. Use it for a key that isn't a file: the provider signs the transaction hash that a
migration script wrote to <name>.hash (see README.md), and this script checks the signature before it writes it. It runs
anywhere, with no connection to any node. For a key that is a file, use sign-topology-transaction.sh instead.

Arguments:
  --transaction <path>            The serialized transaction that was signed (required).
  --public-key <path>             The public key of the signing key, exported from the provider as X.509 SubjectPublicKeyInfo
                                  in DER format (required). Its fingerprint is what the signature says it is signed by.
  --raw-signature <path>          The signature as the provider returned it, as bytes in a file (required).
  --signature-algorithm <value>   (required)
                                    ed25519    Ed25519 key.
                                    ecdsa256   P-256 or secp256k1 key. ECDSA with SHA-256.
                                    ecdsa384   P-384 key. ECDSA with SHA-384.
                                    mldsa65    ML-DSA-65 key.
  --signature-format <value>      For ecdsa256 and ecdsa384, how the provider encodes the signature (default: der).
                                    der        ASN.1 DER SEQUENCE of r and s. This is the format that Canton expects.
                                    p1363      The concatenation r || s. The script converts it to der.
                                  See README.md for the signature formats of the providers.
  --output <prefix>               Writes <prefix>.sig (required).
USAGE
  exit 1
}

TRANSACTION=""
PUBLIC_KEY=""
RAW_SIGNATURE=""
ALGORITHM=""
# not SIGNATURE_FORMAT, which resolve_signature_algorithm sets
INPUT_FORMAT="der"
OUTPUT=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --transaction) require_value "$1" "$#"; TRANSACTION="$2"; shift 2 ;;
    --public-key) require_value "$1" "$#"; PUBLIC_KEY="$2"; shift 2 ;;
    --raw-signature) require_value "$1" "$#"; RAW_SIGNATURE="$2"; shift 2 ;;
    --signature-algorithm) require_value "$1" "$#"; ALGORITHM="$2"; shift 2 ;;
    --signature-format) require_value "$1" "$#"; INPUT_FORMAT="$2"; shift 2 ;;
    --output) require_value "$1" "$#"; OUTPUT="$2"; shift 2 ;;
    *) echo "Error: Unknown argument '$1'."; usage ;;
  esac
done

if [[ -z "$TRANSACTION" || -z "$PUBLIC_KEY" || -z "$RAW_SIGNATURE" || -z "$ALGORITHM" || -z "$OUTPUT" ]]; then
  echo "Error: Missing required arguments."
  usage
fi
require_output_directory "$OUTPUT"
[[ -f "$TRANSACTION" ]] || { echo "Error: --transaction file '$TRANSACTION' does not exist."; exit 1; }
[[ -f "$PUBLIC_KEY" ]] || { echo "Error: --public-key file '$PUBLIC_KEY' does not exist."; exit 1; }
[[ -f "$RAW_SIGNATURE" ]] || { echo "Error: --raw-signature file '$RAW_SIGNATURE' does not exist."; exit 1; }
case "$INPUT_FORMAT" in
  der) ;;
  p1363)
    if [[ "$ALGORITHM" != "ecdsa256" && "$ALGORITHM" != "ecdsa384" ]]; then
      echo "Error: --signature-format p1363 is for ecdsa256 and ecdsa384 signatures, not $ALGORITHM."
      exit 1
    fi
    ;;
  *) echo "Error: Invalid value for --signature-format. Valid values are: der, p1363."; exit 1 ;;
esac
WORK_DIR=$(mktemp -d)
trap 'rm -rf "$WORK_DIR" "$OUTPUT.sig.tmp"' EXIT

echo "== Tool Versions =="
check_tool "openssl" "openssl version"
check_tool "buf" "buf --version"
check_tool "jq" "jq --version"
echo ""

# One copy of what is verified and what is written, which nothing can change in between. The key is written again,
# so that what the provider exported is exactly one public key, and the fingerprint is the one of the key that verifies.
if ! openssl pkey -pubin -inform DER -in "$PUBLIC_KEY" -outform DER -out "$WORK_DIR/public.der" &> /dev/null; then
  echo "Error: --public-key '$PUBLIC_KEY' is not a DER file. Export the public key from the provider as X.509 SubjectPublicKeyInfo in DER format."
  exit 1
fi
cp "$RAW_SIGNATURE" "$WORK_DIR/raw.sig"
RAW_SIGNATURE_NAME="$RAW_SIGNATURE"
PUBLIC_KEY="$WORK_DIR/public.der"
RAW_SIGNATURE="$WORK_DIR/raw.sig"

load_transaction_to_sign "$TRANSACTION" "$WORK_DIR"

echo ""
echo "== Signing key =="
check_signing_key "$PUBLIC_KEY" "$ALGORITHM"

echo ""
echo "== Signature =="
SIGNATURE_FILE="$RAW_SIGNATURE"
if [[ "$INPUT_FORMAT" == "p1363" ]]; then
  # r || s, of the same size each, as ASN.1 DER SEQUENCE { INTEGER r, INTEGER s }
  SIZE=$(wc -c < "$RAW_SIGNATURE" | tr -d ' ')
  EXPECTED_SIZE=64
  [[ "$ALGORITHM" == "ecdsa384" ]] && EXPECTED_SIZE=96
  if [[ "$SIZE" != "$EXPECTED_SIZE" ]]; then
    echo "Error: a p1363 signature for $ALGORITHM has $EXPECTED_SIZE bytes, but '$RAW_SIGNATURE_NAME' has $SIZE."
    exit 1
  fi
  HALF=$((SIZE / 2))
  R_HEX=$(head -c "$HALF" "$RAW_SIGNATURE" | encode_to_hex)
  S_HEX=$(tail -c "$HALF" "$RAW_SIGNATURE" | encode_to_hex)
  printf 'asn1=SEQUENCE:signature\n[signature]\nr=INTEGER:0x%s\ns=INTEGER:0x%s\n' "$R_HEX" "$S_HEX" > "$WORK_DIR/signature.conf"
  openssl asn1parse -genconf "$WORK_DIR/signature.conf" -noout -out "$WORK_DIR/signature.der"
  SIGNATURE_FILE="$WORK_DIR/signature.der"
  echo "Converted the p1363 signature to der"
fi
# Checks the signature with the public key before handing it out
write_canton_signature "$ALGORITHM" "$PUBLIC_KEY" "$SIGNATURE_FILE" "$OUTPUT.sig"
echo "Signature written to $OUTPUT.sig"
