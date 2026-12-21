#include <set>

#include <gtest/gtest.h>

#include <Service/KeeperStore.h>
#include <ZooKeeper/ZooKeeperCommon.h>

using namespace RK;
using namespace Coordination;

namespace
{

class KeeperStoreTest : public ::testing::Test
{
protected:
    KeeperStore store{500};
    int64_t session_id = store.getSessionID(30000);
    int32_t xid = 0;

    ZooKeeperResponsePtr process(const ZooKeeperRequestPtr & request)
    {
        request->xid = ++xid;
        KeeperStore::KeeperResponsesQueue responses;
        store.processRequest(responses, {request, session_id, xid});
        ResponseForSession response;
        EXPECT_TRUE(responses.tryPop(response));
        return response.response;
    }

    void create(const String & path, const String & data = "data", const ACLs & acls = {})
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = data;
        request->acls = acls;
        auto response = process(request);
        ASSERT_NE(response, nullptr);
        ASSERT_EQ(response->error, Error::ZOK);
    }

    std::vector<ResponseForSession> processAll(const ZooKeeperRequestPtr & request)
    {
        request->xid = ++xid;
        KeeperStore::KeeperResponsesQueue responses;
        store.processRequest(responses, {request, session_id, xid});
        std::vector<ResponseForSession> result;
        ResponseForSession response;
        while (responses.tryPop(response))
            result.push_back(std::move(response));
        return result;
    }

    void registerExistsWatch(const String & path)
    {
        auto request = std::make_shared<ZooKeeperExistsRequest>();
        request->path = path;
        request->has_watch = true;
        auto responses = processAll(request);
        ASSERT_EQ(responses.size(), 1u);
        ASSERT_TRUE(responses[0].response->error == Error::ZOK || responses[0].response->error == Error::ZNONODE);
    }

    void registerChildWatch(const String & path)
    {
        auto request = std::make_shared<ZooKeeperListRequest>();
        request->path = path;
        request->has_watch = true;
        auto responses = processAll(request);
        ASSERT_EQ(responses.size(), 1u);
        ASSERT_EQ(responses[0].response->error, Error::ZOK);
    }

    static ZooKeeperRequestPtr makeCreateRequest(const String & path, bool not_exists)
    {
        auto request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = path;
        request->data = "data";
        request->not_exists = not_exists;
        return request;
    }

    using WatchEvents = std::multiset<std::pair<String, int>>;

    static WatchEvents collectWatchEvents(const std::vector<ResponseForSession> & responses)
    {
        WatchEvents events;
        for (const auto & response : responses)
        {
            if (const auto * watch = dynamic_cast<const ZooKeeperWatchResponse *>(response.response.get()))
                events.emplace(watch->path, watch->type);
        }
        return events;
    }
};

}

TEST_F(KeeperStoreTest, FilteredListToleratesDanglingChildWithStatsAndData)
{
    create("/parent");
    create("/parent/live", "live data");
    auto parent = store.getNode("/parent");
    ASSERT_NE(parent, nullptr);
    /// Simulate the inconsistent child index tolerated by an ALL list before the ACL pre-pass.
    parent->children.insert("missing");

    for (bool with_stat : {false, true})
    {
        for (bool with_data : {false, true})
        {
            SCOPED_TRACE(::testing::Message() << "with_stat=" << with_stat << ", with_data=" << with_data);
            auto request = std::make_shared<ZooKeeperFilteredListRequest>();
            request->path = "/parent";
            request->list_with_stats_and_data = true;
            request->with_stat = with_stat;
            request->with_data = with_data;
            auto response = process(request);
            ASSERT_NE(response, nullptr);
            ASSERT_EQ(response->error, Error::ZOK);
            auto & list = dynamic_cast<ZooKeeperFilteredListWithStatsAndDataResponse &>(*response);
            ASSERT_EQ(list.names.size(), 2u);
            ASSERT_EQ(list.stats.size(), with_stat ? 2u : 0u);
            ASSERT_EQ(list.data.size(), with_data ? 2u : 0u);
            size_t index = 0;
            for (const auto name : list.names)
            {
                const bool missing = name.toString() == "missing";
                if (!missing)
                    ASSERT_EQ(name.toString(), "live");
                if (with_stat)
                {
                    auto expected = missing ? Stat{} : store.getNode("/parent/live")->statForResponse();
                    EXPECT_EQ(list.stats[index].toString(), expected.toString());
                }
                if (with_data)
                    EXPECT_EQ(list.data[index], missing ? "" : "live data");
                ++index;
            }
        }
    }
}

TEST_F(KeeperStoreTest, FilteredListChecksAllChildACLsBeforeCollecting)
{
    create("/parent");
    create("/parent/public");
    create("/parent/private", "secret", {{ACL::Read, "digest", "reader:hash"}});

    using enum ZooKeeperFilteredListRequest::ListRequestType;
    for (bool authenticated : {false, true})
    {
        if (authenticated)
            store.addSessionAuth(session_id, {{"digest", "reader:hash"}});
        for (auto list_type : {ALL, EPHEMERAL_ONLY, PERSISTENT_ONLY})
        {
            for (bool with_details : {false, true})
            {
                SCOPED_TRACE(
                    ::testing::Message() << "authenticated=" << authenticated << ", list_type=" << static_cast<int>(list_type)
                                         << ", with_details=" << with_details);
                auto request = std::make_shared<ZooKeeperFilteredListRequest>();
                request->path = "/parent";
                request->list_request_type = list_type;
                request->list_with_stats_and_data = with_details;
                request->with_stat = with_details;
                request->with_data = with_details;
                auto response = process(request);
                ASSERT_NE(response, nullptr);
                auto & list = dynamic_cast<ListResponse &>(*response);
                if (!authenticated && (list_type != ALL || with_details))
                {
                    /// Even an excluded persistent child must pass the Read ACL pre-check.
                    EXPECT_EQ(response->error, Error::ZNOAUTH);
                    EXPECT_EQ(list.names.size(), 0u);
                    EXPECT_TRUE(list.stats.empty());
                    EXPECT_TRUE(list.data.empty());
                }
                else
                {
                    EXPECT_EQ(response->error, Error::ZOK);
                    const size_t count = list_type == EPHEMERAL_ONLY ? 0 : 2;
                    EXPECT_EQ(list.names.size(), count);
                    EXPECT_EQ(list.stats.size(), with_details ? count : 0);
                    EXPECT_EQ(list.data.size(), with_details ? count : 0);
                }
            }
        }
    }
}

TEST_F(KeeperStoreTest, RemoveRecursiveChecksDescendantAuthBeforeMutation)
{
    create("/tree");
    create("/tree/public");
    create("/tree/public/private", "secret", {{ACL::Delete, "digest", "owner:hash"}});
    const auto parent_stat = store.getNode("/")->statForResponse();
    const auto node_count = store.getNodesCount();

    auto request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
    request->path = "/tree";
    for (bool wrong_auth : {false, true})
    {
        if (wrong_auth)
            store.addSessionAuth(session_id, {{"digest", "other:hash"}});
        auto response = process(request);
        ASSERT_NE(response, nullptr);
        EXPECT_EQ(response->error, Error::ZNOAUTH);
        EXPECT_EQ(store.getNodesCount(), node_count);
        EXPECT_EQ(store.getNode("/")->statForResponse().toString(), parent_stat.toString());
        EXPECT_NE(store.getNode("/tree"), nullptr);
        EXPECT_NE(store.getNode("/tree/public"), nullptr);
        EXPECT_NE(store.getNode("/tree/public/private"), nullptr);
    }

    store.addSessionAuth(session_id, {{"digest", "owner:hash"}});
    auto response = process(request);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->error, Error::ZOK);
    EXPECT_EQ(store.getNodesCount(), node_count - 3);
    EXPECT_EQ(store.getNode("/tree"), nullptr);
    EXPECT_EQ(store.getNode("/tree/public"), nullptr);
    EXPECT_EQ(store.getNode("/tree/public/private"), nullptr);
}

TEST_F(KeeperStoreTest, RemoveRecursiveAllowsWorldDeleteWithoutSessionAuth)
{
    create("/tree");
    create("/tree/child", "data", {{ACL::Read | ACL::Delete, "world", "anyone"}});
    /// A fresh session has no entry in session_and_auth, not even an empty auth vector.
    session_id = store.getSessionID(30000);
    ASSERT_FALSE(store.getSessionAndAuth().contains(session_id));
    auto request = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
    request->path = "/tree";
    auto response = process(request);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->error, Error::ZOK);
    EXPECT_EQ(store.getNode("/tree"), nullptr);
    EXPECT_EQ(store.getNode("/tree/child"), nullptr);
}

TEST_F(KeeperStoreTest, SequentialSuffixUsesModeSpecificParentCversion)
{
    create("/parent");
    create("/parent/ordinary");
    auto request = std::make_shared<ZooKeeperCreateRequest>();
    request->path = "/parent/seq";
    request->is_sequential = true;
    auto first = process(request);
    ASSERT_NE(first, nullptr);
    ASSERT_EQ(first->error, Error::ZOK);
    EXPECT_EQ(dynamic_cast<ZooKeeperCreateResponse &>(*first).path_created, "/parent/seq0000000001");

    auto set = std::make_shared<ZooKeeperSetRequest>();
    set->path = "/parent/ordinary";
    set->data = "updated";
    auto set_response = process(set);
    ASSERT_NE(set_response, nullptr);
    ASSERT_EQ(set_response->error, Error::ZOK);
    auto remove = std::make_shared<ZooKeeperRemoveRequest>();
    remove->path = "/parent/ordinary";
    auto remove_response = process(remove);
    ASSERT_NE(remove_response, nullptr);
    ASSERT_EQ(remove_response->error, Error::ZOK);

    auto second = process(request);
    ASSERT_NE(second, nullptr);
    ASSERT_EQ(second->error, Error::ZOK);
#ifdef COMPATIBLE_MODE_ZOOKEEPER
    EXPECT_EQ(dynamic_cast<ZooKeeperCreateResponse &>(*second).path_created, "/parent/seq0000000002");
#else
    /// Pin the documented non-parity: RK also counts child Sets/removes in ClickHouse mode.
    EXPECT_EQ(dynamic_cast<ZooKeeperCreateResponse &>(*second).path_created, "/parent/seq0000000004");
#endif
    EXPECT_NE(store.getNode("/parent/seq0000000001"), nullptr);
}

TEST_F(KeeperStoreTest, CheckStatDefaultsToWildcards)
{
    create("/node");
    auto request = std::make_shared<ZooKeeperCheckStatRequest>();
    request->path = "/node";
    EXPECT_EQ(request->version, -1);
    const auto & stat = request->stat_to_check;
    EXPECT_EQ(stat.czxid, -1);
    EXPECT_EQ(stat.mzxid, -1);
    EXPECT_EQ(stat.ctime, -1);
    EXPECT_EQ(stat.mtime, -1);
    EXPECT_EQ(stat.version, -1);
    EXPECT_EQ(stat.cversion, -1);
    EXPECT_EQ(stat.aversion, -1);
    EXPECT_EQ(stat.ephemeralOwner, -1);
    EXPECT_EQ(stat.dataLength, -1);
    EXPECT_EQ(stat.numChildren, -1);
    EXPECT_EQ(stat.pzxid, -1);
    auto response = process(request);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->error, Error::ZOK);
}

TEST_F(KeeperStoreTest, CreateIfNotExistsFiresWatches)
{
    create("/parent");
    registerExistsWatch("/parent/new");
    registerChildWatch("/parent");

    auto responses = processAll(makeCreateRequest("/parent/new", /*not_exists=*/true));
    ASSERT_FALSE(responses.empty());
    EXPECT_EQ(responses.back().response->error, Error::ZOK);
    EXPECT_NE(store.getNode("/parent/new"), nullptr);

    const auto events = collectWatchEvents(responses);
    EXPECT_EQ(events.count({"/parent/new", Event::CREATED}), 1u);
    EXPECT_EQ(events.count({"/parent", Event::CHILD}), 1u);
    EXPECT_EQ(events.size(), 2u);
}

TEST_F(KeeperStoreTest, CreateIfNotExistsExistingDoesNotFireWatches)
{
    create("/parent");
    create("/parent/existing", "original");
    registerExistsWatch("/parent/existing");
    registerChildWatch("/parent");

    auto responses = processAll(makeCreateRequest("/parent/existing", /*not_exists=*/true));
    ASSERT_EQ(responses.size(), 1u);
    EXPECT_EQ(responses.back().response->error, Error::ZOK);
    EXPECT_TRUE(collectWatchEvents(responses).empty());
    ASSERT_NE(store.getNode("/parent/existing"), nullptr);
    EXPECT_EQ(store.getNode("/parent/existing")->data, "original");
}

TEST_F(KeeperStoreTest, MultiCreateIfNotExistsFiresOnlyForActuallyCreatedNodes)
{
    create("/mparent");
    create("/mparent/existing", "original");
    registerExistsWatch("/mparent/existing");
    registerExistsWatch("/mparent/new");
    registerChildWatch("/mparent");

    auto multi = std::make_shared<ZooKeeperMultiRequest>();
    multi->operation_type = ZooKeeperMultiRequest::OperationType::Write;
    multi->requests.push_back(makeCreateRequest("/mparent/existing", /*not_exists=*/true));
    multi->requests.push_back(makeCreateRequest("/mparent/new", /*not_exists=*/true));

    auto responses = processAll(multi);
    ASSERT_FALSE(responses.empty());
    ASSERT_EQ(responses.back().response->error, Error::ZOK);
    auto & multi_response = dynamic_cast<ZooKeeperMultiResponse &>(*responses.back().response);
    ASSERT_EQ(multi_response.responses.size(), 2u);
    EXPECT_EQ(multi_response.responses[0]->error, Error::ZOK);
    EXPECT_EQ(multi_response.responses[1]->error, Error::ZOK);
    ASSERT_NE(store.getNode("/mparent/new"), nullptr);
    EXPECT_EQ(store.getNode("/mparent/existing")->data, "original");

    const auto events = collectWatchEvents(responses);
    EXPECT_EQ(events.count({"/mparent/new", Event::CREATED}), 1u);
    EXPECT_EQ(events.count({"/mparent/existing", Event::CREATED}), 0u);
    EXPECT_EQ(events.count({"/mparent", Event::CHILD}), 1u);
    EXPECT_EQ(events.size(), 2u);
}

TEST_F(KeeperStoreTest, MultiCreateIfNotExistsNoOpOnlyDoesNotFireWatches)
{
    create("/noopparent");
    create("/noopparent/existing", "original");
    registerExistsWatch("/noopparent/existing");
    registerChildWatch("/noopparent");

    auto multi = std::make_shared<ZooKeeperMultiRequest>();
    multi->operation_type = ZooKeeperMultiRequest::OperationType::Write;
    multi->requests.push_back(makeCreateRequest("/noopparent/existing", /*not_exists=*/true));

    auto responses = processAll(multi);
    ASSERT_EQ(responses.size(), 1u);
    ASSERT_EQ(responses.back().response->error, Error::ZOK);
    auto & multi_response = dynamic_cast<ZooKeeperMultiResponse &>(*responses.back().response);
    ASSERT_EQ(multi_response.responses.size(), 1u);
    EXPECT_EQ(multi_response.responses[0]->error, Error::ZOK);
    EXPECT_TRUE(collectWatchEvents(responses).empty());

    ASSERT_NE(store.getNode("/noopparent/existing"), nullptr);
    EXPECT_EQ(store.getNode("/noopparent/existing")->data, "original");
    auto parent = store.getNode("/noopparent");
    ASSERT_NE(parent, nullptr);
    EXPECT_EQ(parent->stat.numChildren, 1u);
    EXPECT_EQ(parent->children.size(), 1u);
}

TEST_F(KeeperStoreTest, MultiCreateIfNotExistsRollsBackWithoutFiringWatches)
{
    create("/rollbackparent");
    registerExistsWatch("/rollbackparent/new");
    registerChildWatch("/rollbackparent");
    const auto parent_stat_before = store.getNode("/rollbackparent")->statForResponse();

    auto multi = std::make_shared<ZooKeeperMultiRequest>();
    multi->operation_type = ZooKeeperMultiRequest::OperationType::Write;
    multi->requests.push_back(makeCreateRequest("/rollbackparent/new", /*not_exists=*/true));
    auto missing_remove = std::make_shared<ZooKeeperRemoveRequest>();
    missing_remove->path = "/rollbackparent/missing";
    multi->requests.push_back(missing_remove);

    auto responses = processAll(multi);
    ASSERT_EQ(responses.size(), 1u);
    ASSERT_EQ(responses.back().response->error, Error::ZOK);
    auto & multi_response = dynamic_cast<ZooKeeperMultiResponse &>(*responses.back().response);
    ASSERT_EQ(multi_response.responses.size(), 2u);
    EXPECT_EQ(multi_response.responses[0]->error, Error::ZOK);
    EXPECT_EQ(multi_response.responses[1]->error, Error::ZNONODE);
    EXPECT_TRUE(collectWatchEvents(responses).empty());
    EXPECT_EQ(store.getNode("/rollbackparent/new"), nullptr);
    EXPECT_EQ(store.getNode("/rollbackparent")->statForResponse().toString(), parent_stat_before.toString());

    /// Watches registered before the failed multi remain unconsumed.
    auto create_responses = processAll(makeCreateRequest("/rollbackparent/new", /*not_exists=*/false));
    ASSERT_FALSE(create_responses.empty());
    ASSERT_EQ(create_responses.back().response->error, Error::ZOK);
    const auto events = collectWatchEvents(create_responses);
    EXPECT_EQ(events.count({"/rollbackparent/new", Event::CREATED}), 1u);
    EXPECT_EQ(events.count({"/rollbackparent", Event::CHILD}), 1u);
    EXPECT_EQ(events.size(), 2u);
}

TEST_F(KeeperStoreTest, SequentialCreateIfNotExistsRejectedAndFiresNoWatches)
{
    create("/seqparent");
    registerExistsWatch("/seqparent/seq");
    registerChildWatch("/seqparent");

    auto request = std::make_shared<ZooKeeperCreateRequest>();
    request->path = "/seqparent/seq";
    request->is_sequential = true;
    request->not_exists = true;
    auto responses = processAll(request);
    ASSERT_EQ(responses.size(), 1u);
    ASSERT_NE(responses.back().response, nullptr);
    EXPECT_EQ(responses.back().response->error, Error::ZBADARGUMENTS);
    EXPECT_TRUE(collectWatchEvents(responses).empty());
    EXPECT_EQ(store.getNode("/seqparent/seq"), nullptr);

    auto parent = store.getNode("/seqparent");
    ASSERT_NE(parent, nullptr);
    EXPECT_EQ(parent->stat.numChildren, 0u);
    EXPECT_EQ(parent->children.size(), 0u);
}

TEST_F(KeeperStoreTest, MultiRemoveRecursiveFiresWatchesForRemovedSubtree)
{
    create("/mrrparent");
    create("/mrrparent/child");
    create("/mrrparent/child/grandchild");

    registerExistsWatch("/mrrparent");
    registerExistsWatch("/mrrparent/child");
    registerExistsWatch("/mrrparent/child/grandchild");
    registerChildWatch("/");

    auto remove = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
    remove->path = "/mrrparent";
    auto multi = std::make_shared<ZooKeeperMultiRequest>();
    multi->operation_type = ZooKeeperMultiRequest::OperationType::Write;
    multi->requests.push_back(remove);

    auto responses = processAll(multi);
    ASSERT_FALSE(responses.empty());
    ASSERT_EQ(responses.back().response->error, Error::ZOK);
    auto & multi_response = dynamic_cast<ZooKeeperMultiResponse &>(*responses.back().response);
    ASSERT_EQ(multi_response.responses.size(), 1u);
    EXPECT_EQ(multi_response.responses[0]->error, Error::ZOK);
    EXPECT_EQ(store.getNode("/mrrparent"), nullptr);
    EXPECT_EQ(store.getNode("/mrrparent/child"), nullptr);
    EXPECT_EQ(store.getNode("/mrrparent/child/grandchild"), nullptr);

    const auto events = collectWatchEvents(responses);
    EXPECT_EQ(events.count({"/mrrparent", Event::DELETED}), 1u);
    EXPECT_EQ(events.count({"/mrrparent/child", Event::DELETED}), 1u);
    EXPECT_EQ(events.count({"/mrrparent/child/grandchild", Event::DELETED}), 1u);
    EXPECT_EQ(events.count({"/", Event::CHILD}), 1u);
    EXPECT_EQ(events.size(), 4u);
}

TEST_F(KeeperStoreTest, MultiRemoveRecursiveRollbackDoesNotFireWatches)
{
    create("/mrr_rb_parent");
    create("/mrr_rb_parent/child");
    registerExistsWatch("/mrr_rb_parent");
    registerExistsWatch("/mrr_rb_parent/child");
    registerChildWatch("/");

    auto remove = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
    remove->path = "/mrr_rb_parent";
    auto missing_remove = std::make_shared<ZooKeeperRemoveRequest>();
    missing_remove->path = "/mrr_rb_parent/missing";
    auto multi = std::make_shared<ZooKeeperMultiRequest>();
    multi->operation_type = ZooKeeperMultiRequest::OperationType::Write;
    multi->requests.push_back(remove);
    multi->requests.push_back(missing_remove);

    auto responses = processAll(multi);
    ASSERT_EQ(responses.size(), 1u);
    ASSERT_EQ(responses.back().response->error, Error::ZOK);
    auto & multi_response = dynamic_cast<ZooKeeperMultiResponse &>(*responses.back().response);
    ASSERT_EQ(multi_response.responses.size(), 2u);
    EXPECT_EQ(multi_response.responses[0]->error, Error::ZOK);
    EXPECT_EQ(multi_response.responses[1]->error, Error::ZNONODE);
    EXPECT_TRUE(collectWatchEvents(responses).empty());
    EXPECT_NE(store.getNode("/mrr_rb_parent"), nullptr);
    EXPECT_NE(store.getNode("/mrr_rb_parent/child"), nullptr);

    /// Watches registered before the failed multi remain unconsumed.
    auto retry = std::make_shared<ZooKeeperRemoveRecursiveRequest>();
    retry->path = "/mrr_rb_parent";
    auto retry_responses = processAll(retry);
    ASSERT_FALSE(retry_responses.empty());
    ASSERT_EQ(retry_responses.back().response->error, Error::ZOK);
    const auto events = collectWatchEvents(retry_responses);
    EXPECT_EQ(events.count({"/mrr_rb_parent", Event::DELETED}), 1u);
    EXPECT_EQ(events.count({"/mrr_rb_parent/child", Event::DELETED}), 1u);
    EXPECT_EQ(events.count({"/", Event::CHILD}), 1u);
    EXPECT_EQ(events.size(), 3u);
}

TEST_F(KeeperStoreTest, CreateStillFiresWatches)
{
    create("/cparent");
    registerExistsWatch("/cparent/new");
    registerChildWatch("/cparent");

    auto responses = processAll(makeCreateRequest("/cparent/new", /*not_exists=*/false));
    ASSERT_FALSE(responses.empty());
    EXPECT_EQ(responses.back().response->error, Error::ZOK);
    EXPECT_EQ(responses.back().response->getOpNum(), OpNum::Create);

    const auto events = collectWatchEvents(responses);
    EXPECT_EQ(events.count({"/cparent/new", Event::CREATED}), 1u);
    EXPECT_EQ(events.count({"/cparent", Event::CHILD}), 1u);
    EXPECT_EQ(events.size(), 2u);
}
