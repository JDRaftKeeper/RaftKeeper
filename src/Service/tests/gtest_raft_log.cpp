#include <fstream>

#include <Poco/File.h>

#include <gtest/gtest.h>
#include <libnuraft/nuraft.hxx>

#include <Service/Crc32.h>
#include <Service/KeeperUtils.h>
#include <Service/LogEntry.h>
#include <Service/NuRaftFileLogStore.h>
#include <Service/ZstdLogCodec.h>
#include <Service/tests/raft_test_common.h>


using namespace nuraft;
using namespace RK;

namespace
{
/// Read the per-entry codec tag byte of every entry in a V2 log segment file.
std::vector<uint8_t> readV2EntryCodecTags(const String & path)
{
    std::ifstream in(path, std::ios::binary | std::ios::ate);
    EXPECT_TRUE(in.good()) << "Failed to open log segment " << path;
    if (!in.good())
        return {};

    const size_t file_size = static_cast<size_t>(in.tellg());
    if (file_size < 9)
        return {};

    in.seekg(0);
    uint8_t magic_and_version[9];
    in.read(reinterpret_cast<char *>(magic_and_version), sizeof(magic_and_version));
    EXPECT_TRUE(in.good()) << "Failed to read header of " << path;
    EXPECT_EQ(magic_and_version[8], static_cast<uint8_t>(LogVersion::V2));

    std::vector<uint8_t> tags;
    size_t offset = sizeof(magic_and_version);
    while (offset < file_size)
    {
        LogEntryHeader header{};
        in.seekg(static_cast<std::streamoff>(offset));
        in.read(reinterpret_cast<char *>(&header), LogEntryHeader::HEADER_SIZE);
        EXPECT_TRUE(in.good()) << "Failed to read entry header at offset " << offset << " in " << path;
        if (!in.good())
            break;

        EXPECT_GT(header.data_length, 0u);
        uint8_t codec = 0xFF;
        in.seekg(static_cast<std::streamoff>(offset + LogEntryHeader::HEADER_SIZE));
        in.read(reinterpret_cast<char *>(&codec), 1);
        EXPECT_TRUE(in.good()) << "Failed to read codec tag at offset " << offset << " in " << path;
        if (!in.good())
            break;

        tags.push_back(codec);
        offset += LogEntryHeader::HEADER_SIZE + header.data_length;
    }
    EXPECT_EQ(offset, file_size) << "Entry parsing did not consume the whole segment " << path;
    return tags;
}
}


TEST(RaftLog, writeAndReadUInt32)
{
    auto ofs = cs_new<std::fstream>();
    ofs->open("./tmptest", std::ios::out | std::ios::binary);
    UInt32 x1 = 25, x2 = 3421592344;
    writeUInt32(ofs, x1);
    writeUInt32(ofs, x2);
    ofs->flush();

    auto ifs = cs_new<std::fstream>();
    ifs->open("./tmptest", std::ios::in | std::ios::binary);

    ifs->seekg(0, ifs->beg);
    UInt32 y1, y2;
    readUInt32(ifs, y1);
    readUInt32(ifs, y2);

    ofs->close();
    ifs->close();
    ASSERT_EQ(x1, y1);
    ASSERT_EQ(x2, y2);
}

TEST(RaftLog, serializeStr)
{
    String str("a string buffer");
    size_t size = str.size();
    ptr<buffer> log_buf = buffer::alloc(sizeof(uint32_t) + size);
    log_buf->put(str);
    log_buf->pos(0);
    String str2(log_buf->get_str());
    ASSERT_EQ(str, str2);
}

TEST(RaftLog, serializeRaw)
{
    const char * str = "a string buffer";
    size_t size = sizeof(uint64_t) + strlen(str);
    ptr<buffer> log_buf = buffer::alloc(size);
    log_buf->put(static_cast<ulong>(strlen(str)));
    log_buf->put_raw(reinterpret_cast<const byte *>(str), strlen(str));
    log_buf->pos(0);
    uint64_t len = log_buf->get_ulong();
    const char * save_buf = reinterpret_cast<const char *>(log_buf->get_raw(len));
    ASSERT_EQ(std::memcmp(save_buf, str, strlen(str)), 0);
}

TEST(RaftLog, serializeEntry)
{
    UInt64 term = 1;
    String key("/ck/table/table1");
    String data("CREATE TABLE table1;");

    auto log = createLogEntry(term, key, data);

    ptr<buffer> log_buf = log->serialize();
    ptr<log_entry> deserialized_log = log_entry::deserialize(*log_buf);

    ASSERT_EQ(deserialized_log->get_term(), term);
    auto zk_create_request = getZookeeperCreateRequest(deserialized_log);

    ASSERT_EQ(zk_create_request->path, key);
    ASSERT_EQ(zk_create_request->data, data);
}

TEST(RaftLog, parseLogEntrybody)
{
    ptr<buffer> data = buffer::alloc(2);
    data->pos(0);
    data->put(static_cast<byte>('1'));
    data->put(static_cast<byte>('2'));
    data->pos(0);
    ptr<log_entry> log = cs_new<log_entry>(0, data, nuraft::log_val_type::app_log);

    ptr<buffer> serialized_log = LogEntryBody::serialize(log);
    ptr<log_entry> parsed_log = LogEntryBody::deserialize(serialized_log);

    ASSERT_EQ(parsed_log->get_val_type(), log->get_val_type());
    ASSERT_EQ(parsed_log->get_buf().get_str(), log->get_buf().get_str());
}

TEST(RaftLog, appendEntry)
{
    String log_dir(LOG_DIR + "/1");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true);
    ASSERT_NO_THROW(log_store->init());

    UInt64 term = 1;
    String key("/ck/table/table1");
    String data("CREATE TABLE table1;");

    ASSERT_EQ(appendEntry(log_store, term, key, data), 1);
    cleanDirectory(log_dir);
}

TEST(RaftLog, appendEntries)
{
    String log_dir(LOG_DIR + "/2");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true);
    ASSERT_NO_THROW(log_store->init());

    for (int i = 0; i < 3; i++)
    {
        UInt64 term = 1;
        String key("/ck/table/table1");
        String data("CREATE TABLE table1;");
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 1);
    }
    log_store->close();
    cleanDirectory(log_dir);
}

TEST(RaftLog, loadLog)
{
    String log_dir(LOG_DIR + "/3");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true);
    ASSERT_NO_THROW(log_store->init());
    for (int i = 0; i < 3; i++)
    {
        UInt64 term = 1;
        String key("/ck/table/table1");
        String data("CREATE TABLE table1;");
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 1);
    }
    ASSERT_NO_THROW(log_store->close());
    //Load prev log segment from disk when log_store init.
    ASSERT_NO_THROW(log_store->init());
    for (int i = 0; i < 3; i++)
    {
        UInt64 term = 1;
        String key("/ck/table/table1");
        String data("CREATE TABLE table1;");
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 4);
    }
    cleanDirectory(log_dir);
}

TEST(RaftLog, splitSegment)
{
    String log_dir(LOG_DIR + "/4");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true, 200); //81 byte / log
    ASSERT_NO_THROW(log_store->init());
    for (int i = 0; i < 12; i++)
    {
        UInt64 term = 1;
        String key("/ck/table/table1");
        String data("CREATE TABLE table1;");
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 1);
    }
    ASSERT_EQ(log_store->getClosedSegments().size(), 5);
    ASSERT_NO_THROW(log_store->close());
    cleanDirectory(log_dir);
}

TEST(RaftLog, removeSegment)
{
    String log_dir(LOG_DIR + "/5");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true, 200);
    ASSERT_NO_THROW(log_store->init());
    //5 segment
    for (int i = 0; i < 10; i++)
    {
        UInt64 term = 1;
        String key("/ck/table/table1");
        String data("CREATE TABLE table1;");
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 1);
    }

    //[1,2],[3,4],[5,6],[7，8],[9,open]
    ASSERT_EQ(log_store->getClosedSegments().size(), 4);
    ASSERT_EQ(log_store->removeSegment(3), 1); //remove first segment[1,2]
    ASSERT_EQ(log_store->getClosedSegments().size(), 3);
    ASSERT_EQ(log_store->firstLogIndex(), 3);
    ASSERT_EQ(log_store->lastLogIndex(), 10);
    ASSERT_EQ(log_store->getClosedSegments().size(), 3); //3 finish_segment + 1 open_segment = 3
    ASSERT_EQ(log_store->firstLogIndex(), 3);
    ASSERT_EQ(log_store->lastLogIndex(), 10);
    ASSERT_NO_THROW(log_store->close());
    cleanDirectory(log_dir);
}

TEST(RaftLog, truncateLog)
{
    String log_dir(LOG_DIR + "/6");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true, 200);
    ASSERT_NO_THROW(log_store->init());
    //8 segment, index 1-16
    for (int i = 0; i < 16; i++)
    {
        UInt64 term = 1;
        String key("/ck/table/table1");
        String data("CREATE TABLE table1;");
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 1);
    }
    ASSERT_EQ(log_store->getClosedSegments().size(), 7);
    ASSERT_EQ(log_store->lastLogIndex(), 16);

    ASSERT_TRUE(log_store->truncateLog(15)); //truncate open segment
    ASSERT_EQ(log_store->lastLogIndex(), 15);

    ptr<log_entry> log = log_store->getEntry(15);
    ASSERT_EQ(log->get_term(), 1);
    ASSERT_EQ(log->get_val_type(), app_log);
    auto zk_create_request = getZookeeperCreateRequest(log);
    ASSERT_EQ("/ck/table/table1", zk_create_request->path);
    ASSERT_EQ("CREATE TABLE table1;", zk_create_request->data);

    ASSERT_EQ(log_store->getClosedSegments().size(), 7);
    ASSERT_TRUE(log_store->truncateLog(13)); //truncate close and open segment
    ASSERT_EQ(log_store->getClosedSegments().size(), 6);
    ASSERT_EQ(log_store->lastLogIndex(), 13); //truncate close and open segment

    ASSERT_TRUE(log_store->truncateLog(2)); //truncate close and open segment

    ptr<log_entry> log2 = log_store->getEntry(2);
    ASSERT_EQ(log2->get_term(), 1);
    ASSERT_EQ(log2->get_val_type(), app_log);
    auto zk_create_request2 = getZookeeperCreateRequest(log2);
    ASSERT_EQ("/ck/table/table1", zk_create_request2->path);
    ASSERT_EQ("CREATE TABLE table1;", zk_create_request2->data);

    ASSERT_TRUE(log_store->truncateLog(1)); //truncate close and open segment

    ptr<log_entry> log3 = log_store->getEntry(1);
    ASSERT_EQ(log3->get_term(), 1);
    ASSERT_EQ(log3->get_val_type(), app_log);
    auto zk_create_request3 = getZookeeperCreateRequest(log3);
    ASSERT_EQ("/ck/table/table1", zk_create_request3->path);
    ASSERT_EQ("CREATE TABLE table1;", zk_create_request3->data);

    ASSERT_NO_THROW(log_store->close());
    cleanDirectory(log_dir);
}

TEST(RaftLog, writeAt)
{
    String log_dir(LOG_DIR + "/9");
    cleanDirectory(log_dir);
    ptr<NuRaftFileLogStore> file_store = cs_new<NuRaftFileLogStore>(log_dir, true, FsyncMode::FSYNC);

    UInt64 term = 1;
    String key("/ck");
    String data("CRE;");
    //8 segment, index 1-16
    for (int i = 0; i < 16; i++)
    {
        ptr<log_entry> log = createLogEntry(term, key, data);
        ASSERT_EQ(file_store->append(log), i + 1);
    }

    ptr<cluster_config> new_conf = cs_new<cluster_config>(454570345, 454569083, false);
    ptr<srv_config> srv_conf1 = cs_new<srv_config>(4, 0, "10.199.141.7:8103", "", 0, 1);
    ptr<srv_config> srv_conf2 = cs_new<srv_config>(13, 0, "10.199.141.8:8103", "", 0, 1);
    ptr<srv_config> srv_conf3 = cs_new<srv_config>(15, 0, "10.199.141.6:8103", "", 0, 1);
    new_conf->get_servers().push_back(srv_conf1);
    new_conf->get_servers().push_back(srv_conf2);
    new_conf->get_servers().push_back(srv_conf3);
    new_conf->set_user_ctx("");
    ptr<buffer> new_conf_buf(new_conf->serialize());
    ptr<log_entry> entry(cs_new<log_entry>(2, new_conf_buf, log_val_type::conf));

    file_store->write_at(8, entry);

    ptr<log_entry> log = file_store->entry_at(8);
    ptr<cluster_config> new_conf1 = cluster_config::deserialize(log->get_buf());

    ASSERT_EQ(new_conf1->get_servers().size(), 3);
    ASSERT_EQ(new_conf1->get_log_idx(), 454570345);
    ASSERT_EQ(new_conf1->get_prev_log_idx(), 454569083);
    ASSERT_EQ(new_conf1->get_user_ctx(), "");
    ASSERT_EQ(new_conf1->is_async_replication(), false);
    ASSERT_EQ(log->get_term(), 2);
    ASSERT_EQ(log->get_val_type(), conf);

    auto entry_log = createLogEntry(term, "/ck/table/table2", "CREATE TABLE table2;");
    file_store->write_at(9, entry_log);

    term = 2;
    auto entry_log1 = createLogEntry(term, "/ck/table/table2222222222222222222221", "CREATE TABLE table222222222222222222222333;");
    file_store->write_at(10, entry_log1);

    ptr<log_entry> log1 = file_store->entry_at(10);
    ASSERT_EQ(log1->get_term(), 2);
    ASSERT_EQ(log1->get_val_type(), app_log);
    auto zk_request1 = getZookeeperCreateRequest(log1);
    ASSERT_EQ("/ck/table/table2222222222222222222221", zk_request1->path);
    ASSERT_EQ("CREATE TABLE table222222222222222222222333;", zk_request1->data);

    key = "/ck/table/table22222222222233312222221";
    data = "CREATE TABLE table22222222221111123222222222333;";
    term = 3;
    ptr<log_entry> entry_log2 = createLogEntry(term, key, data);
    ASSERT_EQ(file_store->append(entry_log2), 11);

    ptr<log_entry> log2 = file_store->entry_at(11);
    ASSERT_EQ(log2->get_term(), 3);
    ASSERT_EQ(log2->get_val_type(), app_log);
    auto zk_request2 = getZookeeperCreateRequest(log2);
    ASSERT_EQ("/ck/table/table22222222222233312222221", zk_request2->path);
    ASSERT_EQ("CREATE TABLE table22222222221111123222222222333;", zk_request2->data);
    cleanDirectory(log_dir);
}

TEST(RaftLog, compact)
{
    String log_dir(LOG_DIR + "/10");
    cleanDirectory(log_dir);
    ptr<NuRaftFileLogStore> file_store
        = cs_new<NuRaftFileLogStore>(log_dir, true, FsyncMode::FSYNC, 1000, static_cast<UInt32>(200));

    UInt64 term = 1;
    String key("/ck/table/table1");
    String data("CREATE TABLE table1;");
    //8 segment, index 1-16
    for (int i = 0; i < 16; i++)
    {
        ptr<log_entry> entry_log = createLogEntry(term, key, data);
        ASSERT_EQ(file_store->append(entry_log), i + 1);
    }

    ASSERT_EQ(file_store->segmentStore()->getClosedSegments().size(), 7);

    file_store->compact(3);

    ASSERT_EQ(file_store->start_index(), 3);
    ASSERT_EQ(file_store->segmentStore()->lastLogIndex(), 16);

    ASSERT_EQ(file_store->segmentStore()->getClosedSegments().size(), 6);
    ptr<log_entry> log1 = file_store->entry_at(3);
    ASSERT_EQ(log1->get_term(), 1);
    ASSERT_EQ(log1->get_val_type(), app_log);
    auto zk_request1 = getZookeeperCreateRequest(log1);
    ASSERT_EQ("/ck/table/table1", zk_request1->path);
    ASSERT_EQ("CREATE TABLE table1;", zk_request1->data);

    key = "/ck/table/table22222222222233312222221";
    data = "CREATE TABLE table22222222221111123222222222333;";
    ptr<log_entry> entry_log2 = createLogEntry(term, key, data);
    ASSERT_EQ(file_store->append(entry_log2), 17);

    ASSERT_EQ(file_store->segmentStore()->lastLogIndex(), 17);
    ptr<log_entry> log2 = file_store->entry_at(17);
    ASSERT_EQ(log2->get_term(), 1);
    ASSERT_EQ(log2->get_val_type(), app_log);
    auto zk_request2 = getZookeeperCreateRequest(log2);
    ASSERT_EQ("/ck/table/table22222222222233312222221", zk_request2->path);
    ASSERT_EQ("CREATE TABLE table22222222221111123222222222333;", zk_request2->data);
    cleanDirectory(log_dir);
}

TEST(RaftLog, getEntry)
{
    String log_dir(LOG_DIR + "/7");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true, 100);
    ASSERT_NO_THROW(log_store->init());
    UInt64 term = 1;
    String key("/ck/table/table1");
    String data("CREATE TABLE table1;");
    for (int i = 0; i < 6; i++)
    {
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 1);
    }

    for (int i = 0; i < 6; i++)
    {
        ptr<log_entry> log = log_store->getEntry(i + 1);
        ASSERT_EQ(log->get_term(), term);
        ASSERT_EQ(log->get_val_type(), app_log);

        ASSERT_EQ(log->get_term(), 1);
        ASSERT_EQ(log->get_val_type(), app_log);
        auto zk_request = getZookeeperCreateRequest(log);
        ASSERT_EQ("/ck/table/table1", zk_request->path);
        ASSERT_EQ("CREATE TABLE table1;", zk_request->data);
    }
    log_store->close();
    cleanDirectory(log_dir);
}

TEST(RaftLog, getEntries)
{
    String log_dir(LOG_DIR + "/8");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true, 250);  //69 * 4 = 276
    ASSERT_NO_THROW(log_store->init());
    for (int i = 0; i < 8; i++)
    {
        UInt64 term = 1;
        String key("/ck/table/table1");
        String data("CREATE TABLE table1;");
        ASSERT_EQ(appendEntry(log_store, term, key, data), i + 1);
    }
    std::vector<ptr<log_entry>> ret = log_store->getEntries(1, 3);
    ASSERT_EQ(ret.size(), 3);
    ret = log_store->getEntries(4, 8);
    ASSERT_EQ(ret.size(), 5);
    log_store->close();
    cleanDirectory(log_dir);
}

int main(int argc, char ** argv)
{
    RK::TestServer app;
    app.init(argc, argv);
    app.run();
    //thread_env = new ThreadEnvironment();
    testing::InitGoogleTest(&argc, argv);
    int ret = RUN_ALL_TESTS();
    //delete thread_env;
    return ret;
}


/// ── Zstd codec unit tests ──────────────────────────────────────────────────

TEST(RaftLogZstd, codecRoundTrip)
{
    String payload(1024, 'A'); /// compressible data
    auto compressed = ZstdLogCodec::compress(payload.data(), payload.size());
    ASSERT_NE(compressed, nullptr);
    ASSERT_LT(compressed->size(), payload.size()); /// must actually compress

    auto decompressed = ZstdLogCodec::decompress(
        reinterpret_cast<const char *>(compressed->data_begin()), compressed->size());
    ASSERT_EQ(decompressed->size(), payload.size());
    ASSERT_EQ(memcmp(decompressed->data_begin(), payload.data(), payload.size()), 0);
}

TEST(RaftLogZstd, appendAndReadZstdEntries)
{
    String log_dir(LOG_DIR + "/zstd1");
    cleanDirectory(log_dir);
    auto log_store = LogSegmentStore::getInstance(log_dir, true,
        LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::ZSTD);
    ASSERT_NO_THROW(log_store->init());

    UInt64 term = 1;
    String key("/ck/table/table_zstd");
    String data(512, 'X'); /// compressible

    for (int i = 0; i < 5; i++)
        ASSERT_EQ(appendEntry(log_store, term, key, data), static_cast<UInt64>(i + 1));

    for (int i = 0; i < 5; i++)
    {
        auto entry = log_store->getEntry(i + 1);
        ASSERT_NE(entry, nullptr);
        ASSERT_EQ(entry->get_term(), term);
        auto req = getZookeeperCreateRequest(entry);
        ASSERT_EQ(req->path, key);
        ASSERT_EQ(req->data, data);
    }

    ASSERT_NO_THROW(log_store->close());
    cleanDirectory(log_dir);
}

TEST(RaftLog, legacyV1OpenSegmentRollsToV2)
{
    String log_dir(LOG_DIR + "/v1_upgrade");
    cleanDirectory(log_dir);
    Poco::File(log_dir).createDirectories();

    const String create_time = "20260101000000";
    const String file_name = "log_1_open_" + create_time;
    const String file_path = log_dir + "/" + file_name;
    const String key_prefix = "/ck/table/legacy_";

    {
        std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(out.good());
        uint8_t file_header[9] = {0, 'R', 'a', 'f', 't', 'L', 'o', 'g', static_cast<uint8_t>(LogVersion::V1)};
        out.write(reinterpret_cast<const char *>(file_header), sizeof(file_header));
        for (UInt64 index = 1; index <= 3; ++index)
        {
            auto entry = createLogEntry(1, key_prefix + std::to_string(index), "legacy_" + std::to_string(index));
            auto body = LogEntryBody::serialize(entry);
            LogEntryHeader header;
            header.term = 1;
            header.index = index;
            header.data_length = static_cast<UInt32>(body->size());
            header.data_crc = getCRC32(reinterpret_cast<const char *>(body->data_begin()), body->size());
            out.write(reinterpret_cast<const char *>(&header), sizeof(header));
            out.write(reinterpret_cast<const char *>(body->data_begin()), body->size());
        }
        ASSERT_TRUE(out.good());
    }

    /// A direct append to the legacy V1 open segment must stay untagged.
    {
        NuRaftLogSegment legacy_seg(log_dir, 1, file_name, create_time);
        legacy_seg.load();
        ASSERT_EQ(legacy_seg.getVersion(), LogVersion::V1);
        std::atomic<UInt64> last_index{legacy_seg.lastIndex()};
        ASSERT_EQ(last_index.load(), 3);
        auto entry = createLogEntry(1, key_prefix + "4", "legacy_4");
        ASSERT_EQ(legacy_seg.appendEntry(entry, last_index), 4);
        ASSERT_EQ(last_index.load(), 4);
        auto appended = legacy_seg.getEntry(4);
        ASSERT_NE(appended, nullptr);
        auto request = getZookeeperCreateRequest(appended);
        ASSERT_EQ(request->path, key_prefix + "4");
        ASSERT_EQ(request->data, "legacy_4");
        legacy_seg.close(false);
    }

    /// Reopening with the current writer must close the V1 segment and start a new V2 segment.
    {
        auto store = LogSegmentStore::getInstance(log_dir, true, LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::ZSTD);
        ASSERT_NO_THROW(store->init());
        ASSERT_EQ(store->getVersion(1), LogVersion::V1);
        ASSERT_EQ(store->lastLogIndex(), 4);

        String new_key = "/ck/table/v2_5";
        String new_data(256, 'N');
        ASSERT_EQ(appendEntry(store, 2, new_key, new_data), 5);
        ASSERT_EQ(store->getVersion(5), LogVersion::V2);

        for (UInt64 index = 1; index <= 4; ++index)
        {
            auto stored = store->getEntry(index);
            ASSERT_NE(stored, nullptr) << "entry " << index;
            auto request = getZookeeperCreateRequest(stored);
            ASSERT_EQ(request->path, key_prefix + std::to_string(index));
            ASSERT_EQ(request->data, "legacy_" + std::to_string(index));
        }
        auto stored5 = store->getEntry(5);
        ASSERT_NE(stored5, nullptr);
        auto request5 = getZookeeperCreateRequest(stored5);
        ASSERT_EQ(request5->path, new_key);
        ASSERT_EQ(request5->data, new_data);
        ASSERT_NO_THROW(store->close());
    }

    /// Reopen from disk and verify mixed V1/V2 segments read back.
    {
        auto store = LogSegmentStore::getInstance(log_dir, true, LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::ZSTD);
        ASSERT_NO_THROW(store->init());
        ASSERT_EQ(store->getVersion(1), LogVersion::V1);
        ASSERT_EQ(store->getVersion(5), LogVersion::V2);
        for (UInt64 index = 1; index <= 4; ++index)
        {
            auto stored = store->getEntry(index);
            ASSERT_NE(stored, nullptr) << "entry " << index;
            auto request = getZookeeperCreateRequest(stored);
            ASSERT_EQ(request->path, key_prefix + std::to_string(index));
        }
        auto stored5 = store->getEntry(5);
        ASSERT_NE(stored5, nullptr);
        auto request5 = getZookeeperCreateRequest(stored5);
        ASSERT_EQ(request5->data, String(256, 'N'));
        ASSERT_NO_THROW(store->close());
    }

    cleanDirectory(log_dir);
}

TEST(RaftLogZstd, mixedCodecReadback)
{
    /// Write some entries uncompressed, then reopen with zstd, write more, read all back.
    String log_dir(LOG_DIR + "/zstd2");
    cleanDirectory(log_dir);

    String key("/ck/table/t");
    String raw_data("hello world from raft");
    String zstd_data(512, 'Z'); /// compressible, so the ZSTD tag must be used

    {
        auto store = LogSegmentStore::getInstance(log_dir, true,
            LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::RAW);
        ASSERT_NO_THROW(store->init());
        for (int i = 0; i < 3; i++)
            appendEntry(store, 1, key, raw_data);
        ASSERT_NO_THROW(store->close());
    }
    {
        auto store = LogSegmentStore::getInstance(log_dir, true,
            LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::ZSTD);
        ASSERT_NO_THROW(store->init());
        for (int i = 0; i < 3; i++)
            appendEntry(store, 1, key, zstd_data);

        /// All 6 entries must be readable regardless of their codec.
        for (int i = 1; i <= 6; i++)
        {
            auto entry = store->getEntry(i);
            ASSERT_NE(entry, nullptr) << "entry " << i << " is null";
            auto req = getZookeeperCreateRequest(entry);
            ASSERT_EQ(req->path, key);
            ASSERT_EQ(req->data, i <= 3 ? raw_data : zstd_data);
        }
        ASSERT_NO_THROW(store->close());
    }

    /// Reopening an existing V2 open segment must keep the configured write codec:
    /// entries appended after reopen are compressed and carry the ZSTD tag on disk.
    {
        std::vector<String> files;
        Poco::File(log_dir).list(files);
        ASSERT_EQ(files.size(), 1u);
        auto tags = readV2EntryCodecTags(log_dir + "/" + files[0]);
        ASSERT_EQ(tags.size(), 6u);
        for (size_t i = 0; i < 3; ++i)
            EXPECT_EQ(tags[i], static_cast<uint8_t>(LogEntryCodec::RAW)) << "entry " << (i + 1);
        for (size_t i = 3; i < 6; ++i)
            EXPECT_EQ(tags[i], static_cast<uint8_t>(LogEntryCodec::ZSTD)) << "entry " << (i + 1);
    }

    /// Entries written by the reopened store still read back from disk.
    {
        auto store = LogSegmentStore::getInstance(log_dir, true,
            LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::ZSTD);
        ASSERT_NO_THROW(store->init());
        for (int i = 1; i <= 6; i++)
        {
            auto entry = store->getEntry(i);
            ASSERT_NE(entry, nullptr) << "entry " << i << " is null";
            auto req = getZookeeperCreateRequest(entry);
            ASSERT_EQ(req->path, key);
            ASSERT_EQ(req->data, i <= 3 ? raw_data : zstd_data);
        }
        ASSERT_NO_THROW(store->close());
    }

    cleanDirectory(log_dir);
}

TEST(RaftLog, emptyLegacyOpenSegmentRollsToV2)
{
    String log_dir(LOG_DIR + "/v1_empty_upgrade");
    cleanDirectory(log_dir);
    Poco::File(log_dir).createDirectories();

    const String create_time = "20260101000000";
    const String old_file_name = "log_1_open_" + create_time;
    const String old_file_path = log_dir + "/" + old_file_name;

    /// Empty legacy V1 open segment: header only, no entries.
    {
        std::ofstream out(old_file_path, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(out.good());
        uint8_t file_header[9] = {0, 'R', 'a', 'f', 't', 'L', 'o', 'g', static_cast<uint8_t>(LogVersion::V1)};
        out.write(reinterpret_cast<const char *>(file_header), sizeof(file_header));
        ASSERT_TRUE(out.good());
    }

    String key("/ck/table/after_empty");
    String data(512, 'E');

    {
        auto store = LogSegmentStore::getInstance(log_dir, true, LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::ZSTD);
        ASSERT_NO_THROW(store->init());
        ASSERT_FALSE(Poco::File(old_file_path).exists());
        ASSERT_EQ(store->firstLogIndex(), 1u);
        ASSERT_EQ(store->lastLogIndex(), 0u);

        ASSERT_EQ(appendEntry(store, 1, key, data), 1u);
        ASSERT_EQ(store->getVersion(1), LogVersion::V2);
        auto entry = store->getEntry(1);
        ASSERT_NE(entry, nullptr);
        auto request = getZookeeperCreateRequest(entry);
        ASSERT_EQ(request->path, key);
        ASSERT_EQ(request->data, data);
        ASSERT_NO_THROW(store->close());
    }

    /// Reopen from disk: the new V2 segment must be valid and readable.
    {
        auto store = LogSegmentStore::getInstance(log_dir, true, LogSegmentStore::MAX_LOG_SEGMENT_FILE_SIZE, LogEntryCodec::ZSTD);
        ASSERT_NO_THROW(store->init());
        ASSERT_EQ(store->lastLogIndex(), 1u);
        auto entry = store->getEntry(1);
        ASSERT_NE(entry, nullptr);
        auto request = getZookeeperCreateRequest(entry);
        ASSERT_EQ(request->path, key);
        ASSERT_EQ(request->data, data);
        ASSERT_NO_THROW(store->close());
    }

    cleanDirectory(log_dir);
}
