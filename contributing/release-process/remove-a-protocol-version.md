Add a new protocol version
==========================

For the example, suppose we are removing protocol version 35.

# Code and testing
- Remove coverage for the protocol version in CI files.
- Mark the protocol version as deleted (`ProtocolVersion.deleted`).
- Change `stableProtocolVersions` in `BuildCommon.scala`.
- Remove the protocol version from `majorMinorToStableProtocolVersions` for the corresponding release.

# Protobuf

Consider the versioning tables (`VersioningTable` and `SupportedProtoVersions`):

- If it contains a single entry, bump 35 to 37.
- If it contains at least two entries but the first two are not consecutive protocol versions (e.g., 35
  and 37), then bump 35 to 36.
- Otherwise, the protobuf version is a candidate for removal.
- When the first entry of a table is for the protocol version that becomes the minimum, write it
  with `ProtocolVersion.minimum`, so that it needs no change when the next protocol version is
  removed. Use `ProtocolVersion.minimum` in the same way wherever code or tests mean the smallest
  supported protocol version.
- The table of a message added after the minimum protocol version starts with
  `ProtoVersion(-1) -> UnsupportedProtoCodec()`. This entry marks the protocol versions before the
  first real entry as unsupported, and its protocol version defaults to `ProtocolVersion.minimum`.
  When the first real entry is for the protocol version that becomes the minimum, remove the
  `UnsupportedProtoCodec` entry. Otherwise both entries have the same protocol version, and the
  companion object fails at initialization. The code still compiles: run
  `SerializationDeserializationTest` to detect it.

About the removal of protobuf:

- Protocol messages are usually fine to remove.
- Be careful when removing a message and ensure it will not be needed.
- If removing a version allows to do clean up (e.g., merging a class into the parent trait), do it.

About protobuf versions of stored data:

- Stored data, for example in the database of a node, keeps its proto version after the protocol
  version is removed. Deserialization picks the codec from the proto version stored with the data,
  so removing a proto version makes this data unreadable.
- Before removing it, check whether data in this version can still be needed, for example
  `StaticSynchronizerParameters`, because a node reads the static parameters of the predecessors
  of an LSU at startup (#36696), or `UnassignmentData`, because an unassignment that is not
  completed yet must still be readable by its assignment.
- If in doubt, ask @rgugliel-da before removing it.

# Clean up

- Search for `>= ProtocolVersion.v36` (always true)
