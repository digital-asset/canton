#!/usr/bin/env bash

# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail  # Exit on error, prevent unset vars, fail pipeline on first error

CURRENT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" > /dev/null && pwd)
BUF_PROTO_IMAGE=${BUF_PROTO_IMAGE:="${CURRENT_DIR}/root_namespace_buf_image.json.gz"}

# Source the transaction utility script
source "$CURRENT_DIR/../topology/topology_util.sh"

# Fails with a message if an option has no value, instead of a failure on an unset variable.
# Arguments:
#   $1 - the option
#   $2 - the number of arguments left, including the option
require_value() {
  if [[ "$2" -lt 2 ]]; then
    echo "Error: Option '$1' needs a value."
    exit 1
  fi
}

# Fails with a message if the directory of an output prefix doesn't exist.
# Arguments:
#   $1 - the output prefix
require_output_directory() {
  if [[ ! -d "$(dirname "$1")" ]]; then
    echo "Error: the directory of --output '$1' does not exist."
    exit 1
  fi
}

# Check for required tools and print their versions
check_tool() {
  local tool="$1"
  local version_command="$2"
  if ! command -v "$tool" &>/dev/null; then
    echo "Error: Required tool '$tool' is not installed."
    exit 1
  fi
  version=$(eval "$version_command" 2>&1 | head -n 1)
  echo "$tool version: $version"
}

# Function to detect key spec automatically from the public key
detect_key_spec() {
  local der_file="$1"
  local curve

  local output

  output=$(openssl pkey -pubin -inform DER -in "$der_file" -text -noout 2>/dev/null)

  # Check for ML-DSA-65 first (OID: 2.16.840.1.101.3.4.3.17)
  # Here-strings, not a pipe: grep -q stops at the first match, and echo then dies of SIGPIPE, which pipefail
  # reports as a failure, whenever the output is longer than the pipe buffer
  if grep -qi "ml-dsa-65\|mldsa-65\|2.16.840.1.101.3.4.3.17" <<< "$output"; then
    echo "SIGNING_KEY_SPEC_ML_DSA_65"
    return
  fi

  # Check for ED25519
  if grep -qi "ED25519" <<< "$output"; then
    echo "SIGNING_KEY_SPEC_EC_CURVE25519"
    return
  fi

  # Extract ASN1 OID for elliptic curves
  curve=$(grep 'ASN1 OID' <<< "$output" | awk -F': ' '{print $2}' || true)

  case "$curve" in
    prime256v1)
      echo "SIGNING_KEY_SPEC_EC_P256"
      ;;
    secp384r1)
      echo "SIGNING_KEY_SPEC_EC_P384"
      ;;
    secp256k1)
      echo "SIGNING_KEY_SPEC_EC_SECP256K1"
      ;;
    *)
      echo "UNKNOWN"
      ;;
  esac
}

# Maps the value of a --signature-algorithm argument to the Canton signature algorithm specification
# and signature format. Sets SIGNATURE_ALGORITHM_SPEC and SIGNATURE_FORMAT, and fails if the value is unknown.
# Arguments:
#   $1 - ed25519, ecdsa256, ecdsa384 or mldsa65
resolve_signature_algorithm() {
  case "$1" in
    # [start-doc-entry: algo spec]
    ed25519)
      SIGNATURE_ALGORITHM_SPEC="SIGNING_ALGORITHM_SPEC_ED25519"
      SIGNATURE_FORMAT="SIGNATURE_FORMAT_CONCAT"
      ;;
    ecdsa256)
      SIGNATURE_ALGORITHM_SPEC="SIGNING_ALGORITHM_SPEC_EC_DSA_SHA_256"
      SIGNATURE_FORMAT="SIGNATURE_FORMAT_DER"
      ;;
    ecdsa384)
      SIGNATURE_ALGORITHM_SPEC="SIGNING_ALGORITHM_SPEC_EC_DSA_SHA_384"
      SIGNATURE_FORMAT="SIGNATURE_FORMAT_DER"
      ;;
    mldsa65)
      SIGNATURE_ALGORITHM_SPEC="SIGNING_ALGORITHM_SPEC_ML_DSA_65"
      SIGNATURE_FORMAT="SIGNATURE_FORMAT_CONCAT"
      ;;
    # [end-doc-entry: algo spec]
    *)
      return 1
      ;;
  esac
}

# The signing key specs, as detect_key_spec returns them, that a signature algorithm (as in --signature-algorithm) works with.
# Arguments:
#   $1 - ed25519, ecdsa256, ecdsa384 or mldsa65
# Prints the key specs separated by spaces; fails if the algorithm is unknown.
signature_algorithm_key_specs() {
  case "$1" in
    ed25519) echo "SIGNING_KEY_SPEC_EC_CURVE25519" ;;
    ecdsa256) echo "SIGNING_KEY_SPEC_EC_P256 SIGNING_KEY_SPEC_EC_SECP256K1" ;;
    ecdsa384) echo "SIGNING_KEY_SPEC_EC_P384" ;;
    mldsa65) echo "SIGNING_KEY_SPEC_ML_DSA_65" ;;
    *) return 1 ;;
  esac
}

# The signature algorithm that goes with a key, the other way around: the first of signature_algorithm_key_specs.
# Arguments:
#   $1 - key spec, as detect_key_spec returns it
algorithm_for_key_spec() {
  case "$1" in
    SIGNING_KEY_SPEC_EC_CURVE25519) echo "ed25519" ;;
    SIGNING_KEY_SPEC_EC_P256 | SIGNING_KEY_SPEC_EC_SECP256K1) echo "ecdsa256" ;;
    SIGNING_KEY_SPEC_EC_P384) echo "ecdsa384" ;;
    SIGNING_KEY_SPEC_ML_DSA_65) echo "mldsa65" ;;
    *) return 1 ;;
  esac
}

# The openssl options that go with a signature algorithm, to sign or verify the transaction hash as a message:
# ECDSA hashes the message with SHA-256 or SHA-384, Ed25519 and ML-DSA sign it as it is.
# Sets OPENSSL_DIGEST_OPTIONS (possibly empty).
# Arguments:
#   $1 - ed25519, ecdsa256, ecdsa384 or mldsa65
openssl_digest_options() {
  case "$1" in
    ecdsa256) OPENSSL_DIGEST_OPTIONS=(-digest sha256) ;;
    ecdsa384) OPENSSL_DIGEST_OPTIONS=(-digest sha384) ;;
    *) OPENSSL_DIGEST_OPTIONS=() ;;
  esac
}

# Decodes a serialized topology transaction, prints it with its hash, and optionally checks the hash.
# Arguments:
#   $1 - the serialized transaction file
#   $2 - a directory to write the hash to, as `hash`
#   $3 - optional hash in hexadecimal that the transaction must have
# Sets TOPOLOGY_TRANSACTION (JSON), HASH_FILE (the bytes that are signed) and HASH_HEX.
load_transaction_to_sign() {
  local transaction="$1"
  local work_dir="$2"
  local expected_hash="${3:-}"
  # What is decoded, shown, hashed and signed is one copy of the file, which can't change in between
  cp "$transaction" "$work_dir/transaction"
  echo "== Transaction to sign =="
  if ! TOPOLOGY_TRANSACTION=$(versioned_topology_transaction_to_json < "$work_dir/transaction"); then
    echo "Error: Failed to decode the transaction: $transaction"
    return 1
  fi
  echo "$TOPOLOGY_TRANSACTION" | jq .
  HASH_FILE="$work_dir/hash"
  if ! compute_topology_transaction_hash < "$work_dir/transaction" > "$HASH_FILE"; then
    rm -f "$HASH_FILE"
    echo "Error: Failed to compute the hash of the transaction: $transaction"
    return 1
  fi
  HASH_HEX=$(encode_to_hex < "$HASH_FILE")
  echo "Transaction hash: $HASH_HEX"
  # An expected hash that was given has to match: the case of hexadecimal digits and the whitespace around it don't
  # matter, but a value that is nothing but whitespace is no hash, and must not turn into "no check"
  if [[ -n "$expected_hash" ]]; then
    expected_hash=$(printf '%s' "$expected_hash" | tr -d '[:space:]' | tr '[:upper:]' '[:lower:]')
    if [[ -z "$expected_hash" ]]; then
      echo "Error: the expected transaction hash is empty."
      return 1
    fi
    if [[ "$expected_hash" != "$HASH_HEX" ]]; then
      echo "Error: the transaction hash is not the expected $expected_hash"
      return 1
    fi
  fi
}

# Checks that a public key can sign the loaded transaction with a signature algorithm: the algorithm supports its
# key spec, and the transaction mentions the key (as the namespace of a party, or as a key listed in a mapping),
# or else the signature is most likely for the wrong key. A key that only a delegation authorizes is refused as well.
# The fingerprint has to be a whole value (the namespace of a mapping), or the
# namespace of an identifier (after the "::"): the same characters in a name of something else are no match.
# Needs load_transaction_to_sign first.
# Arguments:
#   $1 - the public key, X.509 SubjectPublicKeyInfo DER file
#   $2 - ed25519, ecdsa256, ecdsa384 or mldsa65
# Sets KEY_SPEC and FINGERPRINT.
check_signing_key() {
  local public_der="$1"
  local algorithm="$2"
  local key_specs
  : "${TOPOLOGY_TRANSACTION:?check_signing_key needs load_transaction_to_sign to run first}"
  key_specs=$(signature_algorithm_key_specs "$algorithm") || {
    echo "Error: Invalid value for --signature-algorithm '$algorithm'. Valid values are: ed25519, ecdsa256, ecdsa384, mldsa65."
    return 1
  }
  KEY_SPEC=$(detect_key_spec "$public_der")
  if [[ " $key_specs " != *" $KEY_SPEC "* ]]; then
    echo "Error: the key is of type $KEY_SPEC, which doesn't match --signature-algorithm $algorithm (it needs: $key_specs)"
    return 1
  fi
  # An empty fingerprint or key would match any empty or "::"-terminated value of the transaction below
  if ! FINGERPRINT=$(public_key_fingerprint "$public_der" "$KEY_SPEC") || [[ -z "$FINGERPRINT" ]]; then
    echo "Error: Failed to compute the fingerprint of the key '$public_der'."
    return 1
  fi
  echo "Key fingerprint: $FINGERPRINT"
  local public_key_base64
  if ! public_key_base64=$(encode_to_base64 < "$public_der") || [[ -z "$public_key_base64" ]]; then
    echo "Error: Failed to read the public key '$public_der'."
    return 1
  fi
  if ! echo "$TOPOLOGY_TRANSACTION" | jq -e --arg fp "$FINGERPRINT" --arg pk "$public_key_base64" \
      '[.. | strings] | any(. == $fp or . == $pk or endswith("::" + $fp))' > /dev/null; then
    echo "Error: the transaction mentions neither the key fingerprint nor the public key, so signing it with this key authorizes nothing."
    return 1
  fi
}

# Verifies a raw signature of the loaded transaction's hash and writes it as a Canton Signature, which
# assemble-signed-transaction.sh reads. Needs load_transaction_to_sign and check_signing_key first.
# Arguments:
#   $1 - ed25519, ecdsa256, ecdsa384 or mldsa65
#   $2 - the public key, X.509 SubjectPublicKeyInfo DER file
#   $3 - the raw signature in the format that Canton expects for the algorithm (see resolve_signature_algorithm):
#        Ed25519: the 64 bytes R || S of RFC 8032; ECDSA: the DER encoding that openssl writes; ML-DSA: the
#        FIPS 204 encoding that openssl writes
#   $4 - the file to write
write_canton_signature() {
  local algorithm="$1"
  local public_der="$2"
  local raw_signature="$3"
  local output="$4"
  : "${HASH_FILE:?write_canton_signature needs load_transaction_to_sign to run first}"
  : "${HASH_HEX:?write_canton_signature needs load_transaction_to_sign to run first}"
  : "${FINGERPRINT:?write_canton_signature needs check_signing_key to run first}"
  resolve_signature_algorithm "$algorithm"
  openssl_digest_options "$algorithm"
  if ! openssl pkeyutl -verify -rawin ${OPENSSL_DIGEST_OPTIONS[@]+"${OPENSSL_DIGEST_OPTIONS[@]}"} -pubin -inkey "$public_der" -keyform DER \
      -in "$HASH_FILE" -sigfile "$raw_signature" > /dev/null 2>&1; then
    echo "Error: the signature is not a valid $algorithm signature, in the format Canton expects ($SIGNATURE_FORMAT), of the transaction hash $HASH_HEX by the key $FINGERPRINT."
    return 1
  fi
  # The encoding is a step of its own: a failure inside an argument would not stop anything, and the file
  # would be written with an empty signature
  local signature_base64
  signature_base64=$(encode_to_base64 < "$raw_signature")
  if [[ -z "$signature_base64" ]]; then
    echo "Error: Failed to encode the signature."
    return 1
  fi
  # Written in full or not at all: a partial file would be taken for a signature. The caller removes the
  # temporary file if a step fails, and calls this function as it is, so that set -e stops it.
  build_canton_signature "$SIGNATURE_FORMAT" "$signature_base64" "$FINGERPRINT" "$SIGNATURE_ALGORITHM_SPEC" \
    | convert_json_to_bin "$BUF_PROTO_IMAGE" "$CANTON_SIGNATURE_TYPE" > "$output.tmp"
  mv "$output.tmp" "$output"
}

# Protobuf type of the signatures that sign-topology-transaction.sh writes, which assemble-signed-transaction.sh reads
CANTON_SIGNATURE_TYPE="com.digitalasset.canton.crypto.v30.Signature"

# Unwraps a serialized versioned topology transaction to JSON, using the proto version of the wrapper.
# Takes the serialized versioned message in binary format from stdin
versioned_topology_transaction_to_json() {
  local wrapper # message to be converted
  local version # proto version
  wrapper=$(convert_bin_to_json "$BUF_PROTO_IMAGE" "com.digitalasset.canton.version.v1.UntypedVersionedMessage") || return 1
  version=$(echo "$wrapper" | jq -r .version) || return 1
  echo "$wrapper" | jq -r .data | decode_from_base64 | convert_bin_to_json "$BUF_PROTO_IMAGE" "com.digitalasset.canton.protocol.v${version}.TopologyTransaction"
}

# Writes to stderr
err() {
  echo "$1" >&2
}
