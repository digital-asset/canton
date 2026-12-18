#!/usr/bin/env bash

# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail  # Exit on error, prevent unset vars, fail pipeline on first error

source "$(dirname "$0")/key_specs.sh"

PARTY_NAME="MyParty"
KEY_SPEC="ml-dsa-65"
MULTI_HOSTED=false
PARTICIPANT1=""
PARTICIPANT2=""
PRIVATE_KEY_FILE=""

# Parse command line arguments
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        -n|--name)
            PARTY_NAME="$2"
            shift
            ;;
        -m|--multi-hosted)
            MULTI_HOSTED=true
            ;;
        -p1|--participant1)
            PARTICIPANT1="$2"
            shift
            ;;
        -p2|--participant2)
            PARTICIPANT2="$2"
            shift
            ;;
        -k|--private-key)
            if [[ -z "${2:-}" ]]; then
                echo "Error: --private-key needs the path of a private key file" >&2
                exit 1
            fi
            PRIVATE_KEY_FILE="$2"
            shift
            ;;
        -s|--key-spec)
            # The key spec of the key to generate, or of the --private-key, see key_specs.sh.
            # The script does not check that the key matches: Canton rejects an elliptic curve key of another curve.
            if [[ -z "${2:-}" ]]; then
                echo "Error: --key-spec needs a key spec name" >&2
                exit 1
            fi
            KEY_SPEC="$2"
            shift
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
    # Shift to the next argument
    shift
done

resolve_key_spec "$KEY_SPEC"

if [[ $PARTICIPANT1 == "" ]]; then
  PARTICIPANT1="localhost:"$(jq -r .participant1.jsonApi canton_ports.json)
fi
if [[ $PARTICIPANT2 == "" ]]; then
  PARTICIPANT2="localhost:"$(jq -r .participant2.jsonApi canton_ports.json)
fi
OTHER_PARTICIPANT_UIDS=""
if [[ $MULTI_HOSTED == true ]]; then
  echo "Fetching participant2 id"
  OTHER_PARTICIPANT_UIDS="\"$(curl -f -sS ${PARTICIPANT2}/v2/parties/participant-id | jq -r .participantId)\""
fi

# Determine synchronizer id from participant
echo "Fetching ${PARTICIPANT1}/v2/state/connected-synchronizers"
SYNCHRONIZER_ID=$(curl -f -sS -L ${PARTICIPANT1}/v2/state/connected-synchronizers | jq .connectedSynchronizers.[0].synchronizerId)
echo "Detected synchronizer-id ${SYNCHRONIZER_ID}"
if [[ $PRIVATE_KEY_FILE == "" ]]; then
  # No --private-key: generate a new private key of the chosen key spec
  PRIVATE_KEY_FILE="${PARTY_NAME}_private_key.der"
  if [[ -e $PRIVATE_KEY_FILE ]]; then
    echo "Error: $PRIVATE_KEY_FILE already exists, pass it with --private-key (and its --key-spec) or remove it" >&2
    exit 1
  fi
  openssl genpkey "${GENPKEY_OPTIONS[@]}" -outform DER -out "$PRIVATE_KEY_FILE"
fi
# Extract the public key from the private key
PUBLIC_KEY_FILE="${PARTY_NAME}_public_key.der"
openssl pkey -inform DER -in "$PRIVATE_KEY_FILE" -pubout -outform DER -out "$PUBLIC_KEY_FILE" || {
  echo "Error: cannot read $PRIVATE_KEY_FILE as a DER private key" >&2
  exit 1
}
# Convert public key to base64
PUBLIC_KEY_BASE64=$(base64 -w 0 -i "$PUBLIC_KEY_FILE")
echo $PUBLIC_KEY_BASE64

echo "Requesting generate topology transactions"
# Create the JSON payload to generate the onboarding transaction
# Note: otherConfirmingParticipantUids is optional but can be used to add other participants
# as confirming nodes. confirmationThreshold allows to configure the number of required confirmations.
# If not set, all confirming nodes must confirm.
GENERATE=$(cat << EOF
{
  "synchronizer" : $SYNCHRONIZER_ID,
  "partyHint" : "$PARTY_NAME",
  "publicKey" : {
    "format" : "CRYPTO_KEY_FORMAT_DER_X509_SUBJECT_PUBLIC_KEY_INFO",
    "keyData": "$PUBLIC_KEY_BASE64",
    "keySpec" : "$CANTON_KEY_SPEC"
  },
  "otherConfirmingParticipantUids" : [$OTHER_PARTICIPANT_UIDS]
}
EOF
)

# Submit it to the JSON API
ONBOARDING_TX=$(curl -f -sS -d "$GENERATE" -H "Content-Type: application/json" \
  -X POST ${PARTICIPANT1}/v2/parties/external/generate-topology)

# Extract results
PARTY_ID=$(echo $ONBOARDING_TX | jq -r .partyId)
TRANSACTIONS=$(echo $ONBOARDING_TX | jq '.topologyTransactions | map({ transaction : .})')
PUBLIC_KEY_FINGERPRINT=$(echo $ONBOARDING_TX | jq -r .publicKeyFingerprint)
MULTI_HASH=$(echo -n $ONBOARDING_TX | jq -r .multiHash)

# Sign the multi-hash using the private key
echo "Signing hash ${MULTI_HASH} for ${PARTY_ID} using ${SIGNATURE_ALGORITHM_SPEC}"
echo -n $MULTI_HASH | base64 --decode > hash_binary.bin
openssl pkeyutl -sign -inkey "$PRIVATE_KEY_FILE" -rawin -in hash_binary.bin -out signature.bin -keyform DER ${DIGEST:+-digest "$DIGEST"}
SIGNATURE=$(base64 -w 0 < signature.bin)
rm signature.bin hash_binary.bin

# Submit the onboarding transaction to the JSON API
echo "Submitting onboarding transaction to participant1"
ALLOCATE=$(cat << EOF
{
  "synchronizer" : $SYNCHRONIZER_ID,
  "onboardingTransactions": $TRANSACTIONS,
  "multiHashSignatures": [{
     "format" : "$SIGNATURE_FORMAT",
     "signature": "$SIGNATURE",
     "signedBy" : "$PUBLIC_KEY_FINGERPRINT",
     "signingAlgorithmSpec" : "$SIGNATURE_ALGORITHM_SPEC"
  }]
}
EOF
)

RESULT=$(curl -f -sS -d "$ALLOCATE" -H "Content-Type: application/json" \
  -X POST ${PARTICIPANT1}/v2/parties/external/allocate)

if [[ $MULTI_HOSTED == true ]]; then
  echo "Submitting onboarding transaction to participant2"
  ALLOCATE=$(cat << EOF
  {
    "synchronizer" : $SYNCHRONIZER_ID,
    "onboardingTransactions": $TRANSACTIONS
  }
EOF
  )
  RESULT=$(curl -f -sS -d "$ALLOCATE" -H "Content-Type: application/json" \
    -X POST ${PARTICIPANT2}/v2/parties/external/allocate)
fi

echo "Onboarded party $(echo $RESULT | jq .partyId)"
