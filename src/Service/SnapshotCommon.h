#pragma once

#include <string>

#include <Common/IO/WriteBufferFromFile.h>

#include <Service/KeeperStore.h>
#include <Service/KeeperUtils.h>
#include <Service/LogEntry.h>
#include <ZooKeeper/IKeeper.h>


namespace RK
{

const String MAGIC_SNAPSHOT_TAIL = "SnapTail";
const String MAGIC_SNAPSHOT_HEAD = "SnapHead";

/// 0.3KB / Node * 100M Count =  300MB
static constexpr UInt32 MAX_OBJECT_NODE_SIZE = 1000000;
/// 100M Count / 10K = 10K
static constexpr UInt32 SAVE_BATCH_SIZE = 10000;

using NumToACLMap = std::unordered_map<uint64_t, Coordination::ACLs>;
using SessionAndAuth = std::unordered_map<int64_t, Coordination::AuthIDs>;
using SessionAndTimeout = std::unordered_map<int64_t, int64_t>;

using StringMap = std::unordered_map<String, String>;
using IntMap = std::unordered_map<String, int64_t>;

using BucketEdges = KeeperStore::BucketEdges;
using BucketNodes = KeeperStore::BucketNodes;

enum class SnapshotVersion : uint8_t
{
    V0 = 0,
    V1 = 1, /// Add ACL map
    V2 = 2, /// Replace protobuf
    V3 = 3, /// zstd-compressed batch bodies
    V4 = 4, /// Explicit codec/flags header and a single metadata object; node layout unchanged

    UNKNOWN = 255,
};

String toString(SnapshotVersion version);


/// V4 is the default write format; explicit V2/V3 writing remains available.
static constexpr auto MAX_SNAPSHOT_VERSION = SnapshotVersion::V4;

enum class SnapshotCodec : uint8_t
{
    None = 0,
    Zstd = 1,
};

struct SnapshotFormat
{
    SnapshotVersion version;
    SnapshotCodec codec;

    /// Preserve the legacy version-only API for V0-V3 callers.
    SnapshotFormat(SnapshotVersion version_ = SnapshotVersion::V4)
        : version(version_), codec(version_ == SnapshotVersion::V3 ? SnapshotCodec::Zstd : SnapshotCodec::None)
    {
    }
    SnapshotFormat(SnapshotVersion version_, SnapshotCodec codec_) : version(version_), codec(codec_) { }

    void validate() const;
    size_t metadataObjects() const { return version >= SnapshotVersion::V4 ? 1 : 3; }
};

/// Reads the format fields after the 8-byte magic. V4 adds codec (1), flags (2), reserved (4).
SnapshotFormat readSnapshotFormat(ReadBuffer & in);

/// Batch data header in a snapshot object file.
struct SnapshotBatchHeader
{
    /// The length of the batch data on disk, after optional compression
    UInt32 data_length;
    /// The CRC32C of the batch data.
    /// If compression is enabled, this is the checksum of the compressed data.
    UInt32 data_crc;
    void reset()
    {
        data_length = 0;
        data_crc = 0;
    }
    static const size_t HEADER_SIZE = 8;
};

/// Batch data header in an snapshot object file.
enum class SnapshotBatchType : int
{
    SNAPSHOT_TYPE_DATA = 0,
    SNAPSHOT_TYPE_DATA_EPHEMERAL = 1,
    SNAPSHOT_TYPE_CONFIG = 2,
    SNAPSHOT_TYPE_SERVER = 3,
    SNAPSHOT_TYPE_SESSION = 4,
    SNAPSHOT_TYPE_STRINGMAP = 5,
    SNAPSHOT_TYPE_UINTMAP = 6,
    SNAPSHOT_TYPE_ACLMAP = 7
};

struct SnapshotBatchBody
{
    SnapshotBatchType type;
    std::vector<String> elements;

    void add(const String & element);
    size_t size() const;
    String & operator[](size_t n);

    static String serialize(const SnapshotBatchBody & batch_body);
    static ptr<SnapshotBatchBody> parse(const String & data);
};

int openFileForWrite(const String & path);
int openFileForRead(const String & path);

/// snapshot object file header
bool isSnapshotFileHeader(UInt64 magic);

/// snapshot object file tail
bool isSnapshotFileTail(UInt64 magic);

ptr<WriteBufferFromFile> openFileAndWriteHeader(const String & path, SnapshotFormat format);
void writeTailAndClose(ptr<WriteBufferFromFile> & out, UInt32 checksum);

UInt32 updateCheckSum(UInt32 checksum, UInt32 data_crc);

/// Serialize and parse keeper node. Please note that children is ignored for we build parent relationship after load all data.
String serializeKeeperNode(const String & path, const ptr<KeeperNode> & node, SnapshotVersion version);
ptr<KeeperNodeWithPath> parseKeeperNode(const String & buf, SnapshotVersion version);
/// Snapshot node paths must be absolute and contain no empty components.
bool isValidSnapshotNodePath(const String & path);


/// save batch data in snapshot object
std::pair<size_t, UInt32> saveBatchV2(ptr<WriteBufferFromFile> & out, ptr<SnapshotBatchBody> & batch, SnapshotFormat format);
std::pair<size_t, UInt32>
saveBatchAndUpdateCheckSumV2(ptr<WriteBufferFromFile> & out, ptr<SnapshotBatchBody> & batch, UInt32 checksum, SnapshotFormat format);

void serializeAclsV2(const NumToACLMap & acls, String path, UInt32 save_batch_size, SnapshotFormat format);

/// Serialize sessions and return the next_session_id before serialize
void serializeSessionsV2(
    SessionAndTimeout & session_and_timeout,
    SessionAndAuth & session_and_auth,
    UInt32 save_batch_size,
    SnapshotFormat format,
    String & path);

/// Save map<string, string> or map<string, uint64>
template <typename T>
void serializeMapV2(T & snap_map, UInt32 save_batch_size, SnapshotFormat format, String & path);

void serializeSnapshotMetadata(
    const IntMap & counters,
    const SessionAndTimeout & sessions,
    const SessionAndAuth & auth,
    const NumToACLMap & acls,
    UInt32 save_batch_size,
    SnapshotFormat format,
    const String & path);

/// parse snapshot batch
void parseBatchDataV2(KeeperStore & store, SnapshotBatchBody & batch, BucketEdges & buckets_edges, BucketNodes & bucket_nodes, SnapshotVersion version);
void parseBatchSessionV2(KeeperStore & store, SnapshotBatchBody & batch, SnapshotVersion version);
void parseBatchAclMapV2(KeeperStore & store, SnapshotBatchBody & batch, SnapshotVersion version);
IntMap parseBatchIntMapV2(KeeperStore & store, std::optional<UInt32> & object_count, SnapshotBatchBody & batch, SnapshotVersion version);
}
