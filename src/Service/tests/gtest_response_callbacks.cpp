#include <array>
#include <functional>

#include <gtest/gtest.h>

#include <Service/KeeperDispatcher.h>
#include <Service/ResponseCallbackTable.h>

using namespace RK;

namespace
{
using TestTable = ResponseCallbackTable<int64_t, std::function<void(int)>>;
}

TEST(ResponseCallbackTable, ReplaceAndOwnerCheckedErase)
{
    TestTable::Map callbacks;
    int called = 0;

    ASSERT_FALSE(TestTable::insertOrReplace(callbacks, 7, 1, [&](int value) { called = value * 10; }));
    ASSERT_EQ(callbacks.at(7).owner_id, 1u);
    callbacks.at(7).callback(2);
    ASSERT_EQ(called, 20);

    /// A newer connection replaces the pending callback (latest wins).
    ASSERT_TRUE(TestTable::insertOrReplace(callbacks, 7, 2, [&](int value) { called = value * 100; }));
    ASSERT_EQ(callbacks.at(7).owner_id, 2u);
    callbacks.at(7).callback(3);
    ASSERT_EQ(called, 300);

    /// The old owner cannot erase the newer connection's entry.
    ASSERT_FALSE(TestTable::eraseIfOwner(callbacks, 7, 1));
    ASSERT_TRUE(callbacks.contains(7));
    ASSERT_TRUE(TestTable::eraseIfOwner(callbacks, 7, 2));
    ASSERT_TRUE(callbacks.empty());
}

TEST(KeeperDispatcherCallbacks, OverlappingSessionRegistrationsDoNotThrow)
{
    KeeperDispatcher dispatcher;
    int owner1_calls = 0;
    int owner2_calls = 0;
    int new_session_calls = 0;

    /// Two connections attempt UpdateSession for the same session id.
    EXPECT_NO_THROW(dispatcher.registerSessionResponseCallback(
        Coordination::OpNum::UpdateSession, 42, 1, [&](const Coordination::ZooKeeperResponsePtr &) { ++owner1_calls; }));
    EXPECT_NO_THROW(dispatcher.registerSessionResponseCallback(
        Coordination::OpNum::UpdateSession, 42, 2, [&](const Coordination::ZooKeeperResponsePtr &) { ++owner2_calls; }));
    /// NewSession and UpdateSession namespaces do not collide on the same numeric id.
    EXPECT_NO_THROW(dispatcher.registerSessionResponseCallback(
        Coordination::OpNum::NewSession, 42, 3, [&](const Coordination::ZooKeeperResponsePtr &) { ++new_session_calls; }));

    auto update_response = std::make_shared<Coordination::ZooKeeperUpdateSessionResponse>();
    update_response->session_id = 42;
    update_response->success = true;
    auto new_session_response = std::make_shared<Coordination::ZooKeeperNewSessionResponse>();
    new_session_response->internal_id = 42;
    new_session_response->session_id = 99;
    new_session_response->success = true;

    /// A stale owner's response is dropped; the current owner and legacy owner 0 are delivered.
    dispatcher.invokeResponseCallBack(42, update_response, 1);
    EXPECT_EQ(owner1_calls, 0);
    dispatcher.invokeResponseCallBack(42, update_response, 2);
    EXPECT_EQ(owner2_calls, 1);
    dispatcher.invokeResponseCallBack(42, update_response);
    EXPECT_EQ(owner2_calls, 2);

    /// NewSession callback in its own namespace still fires and checks its owner.
    dispatcher.invokeResponseCallBack(42, new_session_response, 1);
    EXPECT_EQ(new_session_calls, 0);
    dispatcher.invokeResponseCallBack(42, new_session_response, 3);
    EXPECT_EQ(new_session_calls, 1);

    EXPECT_NO_THROW(dispatcher.unRegisterSessionResponseCallback(Coordination::OpNum::UpdateSession, 42, 1));
    /// The stale unregister must not remove the newer owner's callback.
    dispatcher.invokeResponseCallBack(42, update_response, 2);
    EXPECT_EQ(owner2_calls, 3);
    EXPECT_NO_THROW(dispatcher.unRegisterSessionResponseCallback(Coordination::OpNum::NewSession, 42, 3));
    EXPECT_NO_THROW(dispatcher.unRegisterSessionResponseCallback(Coordination::OpNum::UpdateSession, 42, 2));
    dispatcher.invokeResponseCallBack(42, update_response, 2);
    EXPECT_EQ(owner2_calls, 3);
}

TEST(KeeperDispatcherCallbacks, OwnerCheckedUserCallbackReplacementAndUnregister)
{
    KeeperDispatcher dispatcher;
    ZooKeeperResponseCallback callback = [](const Coordination::ZooKeeperResponsePtr &) { };

    dispatcher.registerUserResponseCallBackWithoutLock(99, 1, callback);
    EXPECT_TRUE(dispatcher.isLocalSession(99));

    /// A stale connection's cleanup must not remove the current owner's callback.
    dispatcher.unregisterUserResponseCallBack(99, 2);
    EXPECT_TRUE(dispatcher.isLocalSession(99));

    /// Reconnect replaces the owner; the old owner still cannot erase it.
    dispatcher.registerUserResponseCallBackWithoutLock(99, 2, callback);
    dispatcher.unregisterUserResponseCallBack(99, 1);
    EXPECT_TRUE(dispatcher.isLocalSession(99));

    dispatcher.unregisterUserResponseCallBack(99, 2);
    EXPECT_FALSE(dispatcher.isLocalSession(99));
}

TEST(KeeperDispatcherCallbacks, SessionCallbackMayUnregisterItself)
{
    KeeperDispatcher dispatcher;
    int calls = 0;

    /// Large capture forces heap allocation inside std::function, so invoking a
    /// callback that erases its own entry would be a use-after-free if the entry
    /// were not copied to a local before invocation.
    std::array<char, 64> padding{};
    dispatcher.registerSessionResponseCallback(
        Coordination::OpNum::NewSession,
        42,
        1,
        [padding, &dispatcher, &calls](const Coordination::ZooKeeperResponsePtr &)
        {
            (void)padding;
            dispatcher.unRegisterSessionResponseCallbackWithoutLock(Coordination::OpNum::NewSession, 42, 1);
            ++calls;
        });

    auto new_session_response = std::make_shared<Coordination::ZooKeeperNewSessionResponse>();
    new_session_response->internal_id = 42;
    new_session_response->session_id = 99;
    new_session_response->success = true;
    dispatcher.invokeResponseCallBack(42, new_session_response, 1);
    EXPECT_EQ(calls, 1);

    /// The callback erased itself, so a second response is not delivered.
    dispatcher.invokeResponseCallBack(42, new_session_response, 1);
    EXPECT_EQ(calls, 1);
}

TEST(KeeperDispatcherCallbacks, StaleOwnerResponsesAreDropped)
{
    KeeperDispatcher dispatcher;
    int owner1_calls = 0;
    int owner2_calls = 0;
    dispatcher.registerUserResponseCallBackWithoutLock(99, 1, [&](const Coordination::ZooKeeperResponsePtr &) { ++owner1_calls; });

    auto heartbeat_response = std::make_shared<Coordination::ZooKeeperHeartbeatResponse>();
    heartbeat_response->xid = 7;
    /// A response for a stale owner is dropped; owner 0 routes to the current owner.
    dispatcher.invokeResponseCallBack(99, heartbeat_response, 2);
    EXPECT_EQ(owner1_calls, 0);
    dispatcher.invokeResponseCallBack(99, heartbeat_response, 1);
    EXPECT_EQ(owner1_calls, 1);
    dispatcher.invokeResponseCallBack(99, heartbeat_response);
    EXPECT_EQ(owner1_calls, 2);

    /// Take over the session with a newer owner.
    dispatcher.registerUserResponseCallBackWithoutLock(99, 2, [&](const Coordination::ZooKeeperResponsePtr &) { ++owner2_calls; });

    /// A stale Close response must be dropped and must not unregister the current owner.
    auto close_response = std::make_shared<Coordination::ZooKeeperCloseResponse>();
    close_response->xid = 8;
    dispatcher.invokeResponseCallBack(99, close_response, 1);
    EXPECT_EQ(owner2_calls, 0);
    EXPECT_TRUE(dispatcher.isLocalSession(99));

    /// The current owner's Close response is delivered and then unregisters the session.
    dispatcher.invokeResponseCallBack(99, close_response, 2);
    EXPECT_EQ(owner2_calls, 1);
    EXPECT_FALSE(dispatcher.isLocalSession(99));
}

TEST(KeeperDispatcherCallbacks, PushRequestRejectsStaleOwner)
{
    KeeperDispatcher dispatcher;
    ZooKeeperResponseCallback callback = [](const Coordination::ZooKeeperResponsePtr &) { };
    dispatcher.registerUserResponseCallBackWithoutLock(99, 1, callback);

    auto request = std::make_shared<Coordination::ZooKeeperHeartbeatRequest>();
    request->xid = 1;

    /// Stale connection owner and unknown session are rejected before enqueue.
    EXPECT_FALSE(dispatcher.pushRequest(request, 99, 2));
    EXPECT_FALSE(dispatcher.pushRequest(request, 12345, 1));
    EXPECT_FALSE(dispatcher.pushRequest(request, 12345));
}
