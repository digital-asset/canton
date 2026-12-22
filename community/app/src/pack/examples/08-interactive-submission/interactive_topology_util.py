# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# [Imports start]
from dataclasses import dataclass
import json
import os
from typing import Optional, Union

from cryptography.hazmat.primitives.asymmetric import ec, ed25519, mldsa
from cryptography.hazmat.primitives import hashes, serialization
from grpc import Channel

from com.digitalasset.canton.topology.admin.v30 import (
    topology_manager_write_service_pb2_grpc,
    topology_manager_read_service_pb2_grpc,
)
from com.digitalasset.canton.topology.admin.v30 import (
    topology_manager_write_service_pb2,
    topology_manager_read_service_pb2,
    common_pb2,
)
from com.digitalasset.canton.protocol.v30 import topology_pb2 as topology_v30_pb2
from com.digitalasset.canton.protocol.v31 import topology_pb2 as topology_v31_pb2
from com.digitalasset.canton.version.v1 import untyped_versioned_message_pb2
from com.digitalasset.canton.crypto.v30 import crypto_pb2
from google.rpc import status_pb2, error_details_pb2
from google.protobuf import empty_pb2
from google.protobuf.json_format import MessageToJson
import hashlib
import grpc


# [Imports end]

# Protocol version for which the helpers and examples build topology transactions by default. Its
# proto version 30 is what they built in earlier releases, and synchronizers on protocol versions 36
# and 37 accept it.
DEFAULT_PROTOCOL_VERSION = "36"

# Explains which protocol version to pass, for the help and the errors of the examples
PROTOCOL_VERSION_HELP = (
    "Protocol version of the synchronizer that the topology transactions are for: 36 (default) or 37. "
    "36 builds v30 topology transactions, as earlier releases did. Synchronizers on protocol versions 36 "
    "and 37 accept them; those on 37 do so only to ease the transition. 37 builds v31 topology "
    "transactions, the version added for protocol version 37, which synchronizers on protocol version 36 "
    "reject. Switch to 37 once your synchronizer runs protocol version 37. Higher values also build v31 "
    "topology transactions. For a later protocol version, use the scripts released with it, as it may add "
    "another topology version. In the Canton console, <participant>.synchronizers.list_connected() shows "
    "the protocol version at the end of the physical synchronizer ID, e.g. 37 in '...::37-0'."
)


def get_topology_module(protocol_version: str):
    """Returns the correct protobuf module based on the protocol version."""
    if get_topology_version_number(protocol_version) == 31:
        return topology_v31_pb2
    return topology_v30_pb2


def get_topology_version_number(protocol_version: str) -> int:
    """Returns the protobuf version number for UntypedVersionedMessage."""
    pv = str(protocol_version)
    if pv == "36":
        return 30
    if pv == "dev" or (pv.isdigit() and int(pv) >= 37):
        return 31
    raise ValueError(f"Unsupported protocol version '{protocol_version}'. {PROTOCOL_VERSION_HELP}")


def check_protocol_version_argument(parser, protocol_version):
    """Exits with an explanation if the --protocol-version argument is unsupported."""
    try:
        get_topology_version_number(protocol_version)
    except ValueError as e:
        parser.error(str(e))


def handle_grpc_error(func):
    """
    Decorator to handle gRPC errors and print detailed error information.

    Args:
        func (function): The gRPC function to be wrapped.

    Returns:
        function: Wrapped function with error handling.
    """

    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except grpc.RpcError as e:
            print("gRPC error occurred:")
            grpc_metadata: grpc.aio.Metadata = grpc.aio.Metadata.from_tuple(
                e.trailing_metadata()
            )
            metadata = grpc_metadata.get("grpc-status-details-bin")
            if metadata is None:
                raise
            status: status_pb2.Status = status_pb2.Status.FromString(metadata)
            for detail in status.details:
                if detail.type_url == "type.googleapis.com/google.rpc.ErrorInfo":
                    error: error_details_pb2.ErrorInfo = (
                        error_details_pb2.ErrorInfo.FromString(detail.value)
                    )
                    print(MessageToJson(error))
                else:
                    print(MessageToJson(detail))
            raise

    return wrapper


# [start signing specs]
# How to generate a key of each key type of key_specs.json. A key spec of a key type that is not listed here
# cannot be used. EC keys also need their curve in EC_CURVES.
KEY_GENERATORS = {
    "ED25519": lambda spec: ed25519.Ed25519PrivateKey.generate(),
    "EC": lambda spec: ec.generate_private_key(EC_CURVES[spec.curve]()),
    "ML-DSA-65": lambda spec: mldsa.MLDSA65PrivateKey.generate(),
}
EC_CURVES = {
    "P-256": ec.SECP256R1,
    "P-384": ec.SECP384R1,
    "secp256k1": ec.SECP256K1,
}


SigningPrivateKey = Union[
    ed25519.Ed25519PrivateKey, ec.EllipticCurvePrivateKey, mldsa.MLDSA65PrivateKey
]


@dataclass(frozen=True)
class SigningSpec:
    """
    A signing key spec supported by Canton, with the signing algorithm that goes with it: an entry of key_specs.json.

    key_spec, algorithm_spec and signature_format are the names of the enum values that describe the key and its
    signatures to Canton. The protobuf messages of the Admin API and of the Ledger API accept them as they are.
    """

    # Name used on the command line
    name: str
    # The key type that KEY_GENERATORS is keyed by
    key_type: str
    key_spec: str
    algorithm_spec: str
    # The signature format of Canton in which the algorithm signs, which for ML-DSA is a plain byte string
    signature_format: str
    curve: Optional[str] = None
    # The hash that ECDSA hashes the data to sign with, for example sha256. None for the algorithms that sign
    # the data as it is.
    digest: Optional[str] = None

    def generate_key(self) -> SigningPrivateKey:
        if self.key_type not in KEY_GENERATORS:
            raise ValueError(
                f"No key generator for the key type {self.key_type} of {self.name}: add it to KEY_GENERATORS"
            )
        return KEY_GENERATORS[self.key_type](self)


with open(os.path.join(os.path.dirname(__file__), "key_specs.json")) as key_specs_file:
    SIGNING_SPECS = {
        entry["name"]: SigningSpec(**entry) for entry in json.load(key_specs_file)
    }
# [end signing specs]

DEFAULT_SIGNING_SPEC = SIGNING_SPECS["ml-dsa-65"]


def public_key_to_der(private_key: SigningPrivateKey) -> bytes:
    """Returns the public key of a private key in the X.509 SubjectPublicKeyInfo DER format."""
    return private_key.public_key().public_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )


def compute_public_key_fingerprint(public_key_bytes: bytes, signing_spec: SigningSpec) -> str:
    """Computes the Canton fingerprint of a public key in the X.509 SubjectPublicKeyInfo DER format."""
    if signing_spec.key_spec == "SIGNING_KEY_SPEC_EC_CURVE25519":
        # The fingerprint of an Ed25519 key is computed from the 32 bytes of raw key at the end of the DER
        # encoding, the fingerprint of all other keys from the DER encoding
        return compute_fingerprint(public_key_bytes[-32:])
    return compute_fingerprint(public_key_bytes)


# Computes a canton compatible hash using sha256
# purpose: Canton prefixes content with a hash purpose
# https://github.com/digital-asset/canton/blob/main/community/base/src/main/scala/com/digitalasset/canton/crypto/HashPurpose.scala
# content: payload to be hashed
def compute_sha256_canton_hash(purpose: int, content: bytes):
    hash_purpose = purpose.to_bytes(4, byteorder="big")
    # Hashed content
    hashed_content = hashlib.sha256(hash_purpose + content).digest()

    # Multi-hash encoding
    # Canton uses an implementation of multihash (https://github.com/multiformats/multihash)
    # Since we use sha256 always here, we can just hardcode the prefixes
    # This may be improved and simplified in subsequent versions
    sha256_algorithm_prefix = bytes([0x12])
    sha256_length_prefix = bytes([0x20])
    return sha256_algorithm_prefix + sha256_length_prefix + hashed_content


# Computes the fingerprint of a public key by hashing it and adding some Canton specific data
def compute_fingerprint(public_key_bytes: bytes) -> str:
    """
    Computes the fingerprint of a public signing key.

    Args:
        public_key_bytes (bytes): The serialized transaction data.

    Returns:
        str: The computed fingerprint in hexadecimal format.
    """
    # 12 is the hash purpose for public key fingerprints
    # https://github.com/digital-asset/canton/blob/main/community/base/src/main/scala/com/digitalasset/canton/crypto/HashPurpose.scala
    return compute_sha256_canton_hash(12, public_key_bytes).hex()


def compute_topology_transaction_hash(serialized_versioned_transaction: bytes) -> bytes:
    """
    Computes the hash of a serialized topology transaction.

    Args:
        serialized_versioned_transaction (bytes): The serialized transaction data.

    Returns:
        bytes: The computed hash.
    """
    # 11 is the hash purpose for topology transaction signatures
    # https://github.com/digital-asset/canton/blob/main/community/base/src/main/scala/com/digitalasset/canton/crypto/HashPurpose.scala
    return compute_sha256_canton_hash(11, serialized_versioned_transaction)


def compute_multi_transaction_hash(hashes: [bytes]) -> bytes:
    """
    Computes a combined hash for multiple topology transactions.

    This function sorts the given hashes, concatenates them with length encoding,
    and computes a Canton-specific SHA-256 hash with a predefined purpose.

    Args:
        hashes (list[bytes]): A list of hashes representing individual topology transactions.

    Returns:
        bytes: The computed multi-transaction hash.
    """
    # Sort the hashes by their hex representation
    sorted_hashes = sorted(hashes, key=lambda h: h.hex())

    # Start with the number of hashes encoded as a 4 bytes integer in big endian
    combined_hashes = len(sorted_hashes).to_bytes(4, byteorder="big")

    # Concatenate each hash, prefixing them with their size as a 4 bytes integer in big endian
    for h in sorted_hashes:
        combined_hashes += len(h).to_bytes(4, byteorder="big") + h

    # 55 is the hash purpose for multi topology transaction hashes
    return compute_sha256_canton_hash(55, combined_hashes)


def sign_hash(
    private_key: SigningPrivateKey,
    data: bytes,
    signing_spec: SigningSpec = DEFAULT_SIGNING_SPEC,
):
    """
    Signs the given data with the signing algorithm of the given key spec.

    Args:
        private_key: The private key used for signing, of the key spec: see SigningSpec.generate_key.
        data (bytes): The data to be signed.
        signing_spec (SigningSpec): The key spec of the private key.

    Returns:
        bytes: The generated signature.
    """
    if signing_spec.digest:
        # ECDSA hashes the data with the hash of its algorithm
        digest = getattr(hashes, signing_spec.digest.upper())()
        return private_key.sign(data, ec.ECDSA(digest))
    # Ed25519 and ML-DSA sign the data as it is
    return private_key.sign(data)


def build_add_transaction_request(
    signed_transactions,
    synchronizer_id: str,
):
    """
    Builds an AddTransactionsRequest for the topology API.

    Args:
        signed_transactions (list[topology_pb2.SignedTopologyTransaction]): List of signed transactions.
        synchronizer_id (str): The synchronizer ID for the transaction.

    Returns:
        topology_manager_write_service_pb2.AddTransactionsRequest: The request object.
    """
    return topology_manager_write_service_pb2.AddTransactionsRequest(
        transactions=signed_transactions,
        store=common_pb2.StoreId(
            synchronizer=common_pb2.Synchronizer(
                id=synchronizer_id,
            )
        ),
    )


def build_canton_signature(
    signature: bytes,
    signed_by: str,
    format: crypto_pb2.SignatureFormat,
    spec: crypto_pb2.SigningAlgorithmSpec,
):
    """
    Builds a Canton-compatible digital signature.

    Args:
        signature (bytes): The cryptographic signature bytes.
        signed_by (str): The identifier of the entity that signed the data.
        format (crypto_pb2.SignatureFormat): The format of the signature.
        spec (crypto_pb2.SigningAlgorithmSpec): The signing algorithm specification.

    Returns:
        crypto_pb2.Signature: A protocol buffer representation of the Canton signature.
    """
    return crypto_pb2.Signature(
        format=format,
        signature=signature,
        signed_by=signed_by,
        signing_algorithm_spec=spec,
    )


def build_signed_transaction(
    serialized_versioned_transaction: bytes,
    signatures: [crypto_pb2.Signature],
):
    """
    Builds a signed topology transaction.

    Args:
        serialized_versioned_transaction (bytes): Serialized topology transaction.
        signatures (list[crypto_pb2.Signature]): List of cryptographic signatures.

    Returns:
        topology_v30_pb2.SignedTopologyTransaction: The signed transaction.
        (Note: SignedTopologyTransaction is always v30, even if the payload inside is v31)
    """
    return topology_v30_pb2.SignedTopologyTransaction(
        transaction=serialized_versioned_transaction,
        signatures=signatures,
    )


def build_namespace_mapping(
    public_key_fingerprint: str,
    public_key_bytes: bytes,
    key_format: crypto_pb2.CryptoKeyFormat,
    key_spec: crypto_pb2.SigningKeySpec,
    *,
    protocol_version: str = DEFAULT_PROTOCOL_VERSION,
):
    """
    Constructs a topology mapping for namespace delegation.

    Args:
        public_key_fingerprint (str): The fingerprint of the public key.
        public_key_bytes (bytes): The raw bytes of the public key.
        key_format (crypto_pb2.CryptoKeyFormat): The format of the public key.
        key_spec (crypto_pb2.SigningKeySpec): The key spec of the key.
        protocol_version (str): The protocol version of the synchronizer that the transaction is for, "36" or "37". Defaults to "36".

    Returns:
        topology_pb2.TopologyMapping: A topology mapping for namespace delegation.
    """
    topology_pb2 = get_topology_module(protocol_version)
    return topology_pb2.TopologyMapping(
        # NamespaceDelegation is always defined in v30 and reused across later protocol versions
        namespace_delegation=topology_v30_pb2.NamespaceDelegation(
            namespace=public_key_fingerprint,
            target_key=crypto_pb2.SigningPublicKey(
                # Must match the format to which the key was exported
                format=key_format,
                public_key=public_key_bytes,
                # Must match the spec of the key
                key_spec=key_spec,
                # Keys in NamespaceDelegation are used only for namespace operations
                usage=[
                    crypto_pb2.SigningKeyUsage.SIGNING_KEY_USAGE_NAMESPACE,
                ],
            ),
            is_root_delegation=True,
        )
    )


def build_topology_transaction(
    mapping,
    serial: int = 1,
    *,
    protocol_version: str = DEFAULT_PROTOCOL_VERSION,
):
    """
    Builds a topology transaction.

    Args:
        mapping (topology_pb2.TopologyMapping): The topology mapping to include in the transaction.
        serial (int): The serial of the topology transaction. Defaults to 1.
        protocol_version (str): The protocol version of the synchronizer that the transaction is for, "36" or "37". Defaults to "36".

    Returns:
        topology_pb2.TopologyTransaction: The topology transaction object.
    """
    topology_pb2 = get_topology_module(protocol_version)
    return topology_pb2.TopologyTransaction(
        mapping=mapping,
        # TopologyChangeOp enums are defined in v30 and reused
        operation=topology_v30_pb2.Enums.TopologyChangeOp.TOPOLOGY_CHANGE_OP_ADD_REPLACE,
        serial=serial,
    )


def build_versioned_transaction(
    data: bytes,
    *,
    protocol_version: str = DEFAULT_PROTOCOL_VERSION,
):
    """
    Builds a versioned transaction wrapper for the given data.

    Args:
        data (bytes): Serialized transaction data.
        protocol_version (str): The protocol version of the synchronizer that the transaction is for, "36" or "37". Defaults to "36".

    Returns:
        untyped_versioned_message_pb2.UntypedVersionedMessage: The versioned transaction object.
    """
    version = get_topology_version_number(protocol_version)
    return untyped_versioned_message_pb2.UntypedVersionedMessage(
        data=data,
        version=version,
    )


def serialize_topology_transaction(
    mapping,
    serial: int = 1,
    *,
    protocol_version: str = DEFAULT_PROTOCOL_VERSION,
):
    """
    Serializes a topology transaction correctly based on the protocol version.

    Args:
        mapping: The topology mapping to serialize.
        serial (int): The serial of the topology transaction. Defaults to 1.
        protocol_version (str): The protocol version of the synchronizer that the transaction is for, "36" or "37". Defaults to "36".

    Returns:
        bytes: The serialized topology transaction.
    """
    topology_transaction = build_topology_transaction(
        mapping, serial=serial, protocol_version=protocol_version
    )
    versioned_topology_transaction = build_versioned_transaction(
        topology_transaction.SerializeToString(),
        protocol_version=protocol_version,
    )
    return versioned_topology_transaction.SerializeToString()


@handle_grpc_error
def submit_signed_transactions(
    channel: Channel,
    signed_transactions,
    synchronizer_id: str,
) -> None:
    """
    Submits signed topology transactions to the Canton topology API.

    Args:
        channel (Channel): The gRPC channel used to communicate with the topology service.
        signed_transactions (list[topology_pb2.SignedTopologyTransaction]):
            A list of signed topology transactions to be submitted.
        synchronizer_id (str): The identifier of the synchronizer to target.

    Raises:
        grpc.RpcError: If there is an issue communicating with the topology API.
    """
    add_transactions_request = build_add_transaction_request(
        signed_transactions,
        synchronizer_id,
    )
    topology_write_client = (
        topology_manager_write_service_pb2_grpc.TopologyManagerWriteServiceStub(channel)
    )
    topology_write_client.AddTransactions(add_transactions_request)


@handle_grpc_error
def list_namespace_delegation(
    channel: Channel,
    synchronizer_id: str,
    fingerprint: str,
):
    """
    Retrieves namespace delegations from the topology API.

    Args:
        channel (Channel): The gRPC channel used to communicate with the topology service.
        synchronizer_id (str): The identifier of the synchronizer managing the namespace.
        fingerprint (str): The fingerprint of the public key associated with the namespace.

    Returns:
        topology_manager_read_service_pb2.ListNamespaceDelegationResponse:
            The response containing the list of namespace delegations.

    Raises:
        grpc.RpcError: If there is an issue communicating with the topology API.
    """
    list_namespace_delegation_request = (
        topology_manager_read_service_pb2.ListNamespaceDelegationRequest(
            base_query=topology_manager_read_service_pb2.BaseQuery(
                store=common_pb2.StoreId(
                    synchronizer=common_pb2.Synchronizer(id=synchronizer_id)
                ),
                head_state=empty_pb2.Empty(),
            ),
            filter_namespace=fingerprint,
        )
    )
    topology_read_client = (
        topology_manager_read_service_pb2_grpc.TopologyManagerReadServiceStub(channel)
    )
    return topology_read_client.ListNamespaceDelegation(
        list_namespace_delegation_request
    )
