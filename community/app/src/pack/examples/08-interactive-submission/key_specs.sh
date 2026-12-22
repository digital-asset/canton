#!/usr/bin/env bash

# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# The signing key specs that the examples can generate keys for and sign with, as listed in key_specs.json.
# Source this file to use them.

KEY_SPECS_FILE="$(dirname "${BASH_SOURCE[0]}")/key_specs.json"

# [start key spec]
# For a --key-spec value this sets
#   GENPKEY_OPTIONS           the openssl genpkey options that generate a key of the key spec
#   CANTON_KEY_SPEC           the key spec, as Canton calls it
#   SIGNATURE_ALGORITHM_SPEC  the signing algorithm to sign with, as Canton calls it
#   SIGNATURE_FORMAT          the format of the signatures that openssl produces for it
#   DIGEST                    the digest that openssl hashes the message with (ECDSA only: the other
#                             algorithms sign the message as it is, and openssl rejects a digest for them)
# and fails if the value is unknown. ML-DSA-65 is a post-quantum algorithm and requires OpenSSL 3.5 or later.
# Arguments:
#   $1 - the name of a key spec in key_specs.json
# shellcheck disable=SC2034  # the variables are used by the scripts that source this file
resolve_key_spec() {
  local spec key_type curve
  spec=$(jq -c --arg name "$1" '.[] | select(.name == $name)' "$KEY_SPECS_FILE")
  if [[ -z $spec ]]; then
    echo "Error: unknown key spec '$1', use one of: $(jq -r 'map(.name) | join(", ")' "$KEY_SPECS_FILE")" >&2
    return 1
  fi
  key_type=$(jq -r '.key_type' <<< "$spec")
  curve=$(jq -r '.curve // ""' <<< "$spec")
  GENPKEY_OPTIONS=(-algorithm "$key_type")
  if [[ -n $curve ]]; then
    GENPKEY_OPTIONS+=(-pkeyopt "ec_paramgen_curve:$curve")
  fi
  CANTON_KEY_SPEC=$(jq -r '.key_spec' <<< "$spec")
  SIGNATURE_ALGORITHM_SPEC=$(jq -r '.algorithm_spec' <<< "$spec")
  SIGNATURE_FORMAT=$(jq -r '.signature_format' <<< "$spec")
  DIGEST=$(jq -r '.digest // ""' <<< "$spec")
}
# [end key spec]
