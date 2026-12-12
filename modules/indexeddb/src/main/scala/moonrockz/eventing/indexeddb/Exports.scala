package moonrockz.eventing.indexeddb

import moonrockz.eventing.indexeddb.core as idbCore

/** Re-exports pure `moonrockz.eventing.indexeddb.core` domain types and constants so callers of
  * `moonrockz.eventing.indexeddb` can import everything from one package without creating distinct
  * opaque type aliases.
  */
type IndexedDbName = idbCore.IndexedDbName
val IndexedDbName: idbCore.IndexedDbName.type = idbCore.IndexedDbName

type ObjectStoreName = idbCore.ObjectStoreName
val ObjectStoreName: idbCore.ObjectStoreName.type = idbCore.ObjectStoreName

type IndexedDbSchemaVersion = idbCore.IndexedDbSchemaVersion
val IndexedDbSchemaVersion: idbCore.IndexedDbSchemaVersion.type = idbCore.IndexedDbSchemaVersion

type BroadcastChannelName = idbCore.BroadcastChannelName
val BroadcastChannelName: idbCore.BroadcastChannelName.type = idbCore.BroadcastChannelName

export idbCore.{
  CommitNotification,
  IdbBackend,
  IdbCheckpointRecord,
  IdbCursorDirection,
  IdbDurability,
  IdbEventRecord,
  IdbIndexNames,
  IdbJsonCodec,
  IdbKeyRange,
  IdbKeys,
  IdbMetadataDto,
  IdbPayloadDto,
  IdbProjectionKey,
  IdbProjectionOp,
  IdbProjectionSnapshot,
  IdbProjectionValue,
  IdbRecord,
  IdbSchemaConstants,
  IdbSnapshotRecord,
  IdbSubscription,
  IdbTxKey,
  IdbTxMode,
  IdbTxRequest,
  IdbTxResponse,
  IdbTxStep,
  InMemoryIdbBackend,
  IndexedDbCheckpointStore,
  IndexedDbCloseReason,
  IndexedDbCodecError,
  IndexedDbConfig,
  IndexedDbConfigError,
  IndexedDbEngine,
  IndexedDbEventStore,
  IndexedDbInlineProjection,
  IndexedDbOpenError,
  IndexedDbSnapshotStore,
  ProjectionStoreSpec
}
