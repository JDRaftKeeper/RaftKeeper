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
    ZooKeeperResponseCallback callback = [](const Coordination::ZooKeeperResponsePtr &) { };

    /// Two connections attempt UpdateSession for the same session id.
    EXPECT_NO_THROW(dispatcher.registerSessionResponseCallback(Coordination::OpNum::UpdateSession, 42, 1, callback));
    EXPECT_NO_THROW(dispatcher.registerSessionResponseCallback(Coordination::OpNum::UpdateSession, 42, 2, callback));
    /// NewSession and UpdateSession namespaces do not collide on the same numeric id.
    EXPECT_NO_THROW(dispatcher.registerSessionResponseCallback(Coordination::OpNum::NewSession, 42, 3, callback));

    EXPECT_NO_THROW(dispatcher.unRegisterSessionResponseCallback(Coordination::OpNum::UpdateSession, 42, 1));
    EXPECT_NO_THROW(dispatcher.unRegisterSessionResponseCallback(Coordination::OpNum::NewSession, 42, 3));
    EXPECT_NO_THROW(dispatcher.unRegisterSessionResponseCallback(Coordination::OpNum::UpdateSession, 42, 2));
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
