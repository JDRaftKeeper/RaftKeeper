#include <Poco/NumberFormatter.h>

#include <Common/checkStackSize.h>
#include <Common/setThreadName.h>

#include <Service/KeeperDispatcher.h>
#include <Service/WriteBufferFromFiFoBuffer.h>
#include <Service/formatHex.h>
#include <Service/Metrics.h>

namespace RK
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int SYSTEM_ERROR;
}

namespace fs = std::filesystem;

KeeperDispatcher::KeeperDispatcher()
    : configuration_and_settings(std::make_shared<Settings>())
    , log(&Poco::Logger::get("KeeperDispatcher"))
    , request_processor(std::make_shared<RequestProcessor>(responses_queue))
    , request_accumulator(request_processor)
    , request_forwarder(request_processor)
{
}

void KeeperDispatcher::requestThread(RunnerId runner_id)
{
    setThreadName(("ReqDspchr#" + std::to_string(runner_id)).c_str());

    /// Requests from previous iteration. We store them to be able
    /// to send errors to the client.
    RequestsForSessions prev_batch;

    while (!shutdown_called)
    {
        RequestForSession request_for_session;

        UInt64 max_wait = configuration_and_settings->raft_settings->operation_timeout_ms;

        if (requests_queue->tryPop(runner_id, request_for_session, std::min(static_cast<uint64_t>(1000), max_wait)))
        {
            if (shutdown_called)
                break;

            try
            {
                if (unlikely(isSessionRequest(request_for_session.request)
                             || request_for_session.request->getOpNum() == Coordination::OpNum::Auth))
                {
                    LOG_TRACE(log, "Skip to push {} to request processor", request_for_session.toSimpleString());
                }
                else if (isLocalSession(request_for_session.session_id))
                {
                    LOG_TRACE(log, "Push {} to request processor", request_for_session.toSimpleString());
                    request_processor->push(request_for_session);
                }
                /// Close requests may be from clear session task
                else if (!request_for_session.isForwardRequest() && request_for_session.request->getOpNum() != Coordination::OpNum::Close)
                {
                    LOG_WARNING(
                        log,
                        "Receive request from client, but connection of session {} is already closed.",
                        request_for_session.toSimpleString(),
                        toHexString(request_for_session.session_id));
                }

                if (!request_for_session.request->isReadRequest() && server->isLeaderAlive())
                {
                    LOG_TRACE(log, "Leader is {}", server->getLeader());

                    if (server->isLeader())
                        request_accumulator.push(request_for_session);
                    else
                        request_forwarder.push(request_for_session);
                }
                else if (!request_for_session.request->isReadRequest() && !server->isLeaderAlive())
                {
                    request_accumulator.push(request_for_session);
                }
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }
}

void KeeperDispatcher::responseThread()
{
    setThreadName("RspDispatcher");

    ResponseForSession response_for_session;
    UInt64 max_wait = configuration_and_settings->raft_settings->operation_timeout_ms;

    while (!shutdown_called)
    {
        if (responses_queue.tryPop(response_for_session, std::min(max_wait, static_cast<UInt64>(1000))))
        {
            if (shutdown_called)
                break;

            try
            {
                invokeResponseCallBack(
                    response_for_session.session_id, response_for_session.response, response_for_session.owner_id);
                /// ZooKeeperResponsePtr should reset here to avoid destruction in responses_queue.tryPop()
                /// See details in https://github.com/JDRaftKeeper/RaftKeeper/issues/290
                response_for_session.response.reset();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }
}

void KeeperDispatcher::invokeResponseCallBack(
    int64_t session_id, const Coordination::ZooKeeperResponsePtr & response, CallbackOwnerId owner_id)
{
    /// session request
    if (unlikely(isSessionRequest(response->getOpNum())))
    {
        /// We should use write-lock here for the callback will modify session response callbacks.
        std::unique_lock<std::shared_mutex> write_lock(response_callbacks_mutex);
        auto & callbacks = isNewSessionRequest(response->getOpNum()) ? new_session_response_callbacks : update_session_response_callbacks;
        auto session_writer = callbacks.find(session_id);
        if (session_writer == callbacks.end())
            return;
        if (owner_id != 0 && session_writer->second.owner_id != owner_id)
        {
            LOG_DEBUG(
                log,
                "Drop stale {} response for session {} from connection {}",
                Coordination::toString(response->getOpNum()),
                toHexString(session_id),
                owner_id);
            return;
        }
        /// Copy before invoking: the callback may unregister (erase) this entry.
        ZooKeeperResponseCallback callback = session_writer->second.callback;
        callback(response);
    }
    /// user request
    else
    {
        std::shared_lock<std::shared_mutex> read_lock(response_callbacks_mutex);
        auto session_writer = user_response_callbacks.find(session_id);
        if (session_writer == user_response_callbacks.end())
            return;
        if (owner_id != 0 && session_writer->second.owner_id != owner_id)
        {
            LOG_DEBUG(log, "Drop stale response for session {} from connection {}", toHexString(session_id), owner_id);
            return;
        }

        /// Copy callback and owner before invoking: the callback may unregister this entry.
        const auto callback_owner_id = session_writer->second.owner_id;
        ZooKeeperResponseCallback callback = session_writer->second.callback;
        callback(response);
        /// Session closed, no more writes
        if (response->xid != Coordination::WATCH_XID && response->getOpNum() == Coordination::OpNum::Close)
        {
            read_lock.unlock();
            unregisterUserResponseCallBack(session_id, callback_owner_id);
        }
    }
}

void KeeperDispatcher::invokeForwardResponseCallBack(ForwardClientId client_id, ForwardResponsePtr response)
{
    std::shared_lock<std::shared_mutex> read_lock(forward_response_callbacks_mutex);
    auto forward_response_writer = forward_response_callbacks.find(client_id);
    if (forward_response_writer == forward_response_callbacks.end())
        return;

    LOG_TRACE(
        log, "[invokeForwardResponseCallBack] server_id {}, client_id {}, response {}", client_id.first, client_id.second, response->toString());

    forward_response_writer->second(response);
}

bool KeeperDispatcher::pushSessionRequest(const Coordination::ZooKeeperRequestPtr & request, int64_t internal_id)
{
    RequestForSession request_info;
    request_info.request = request;
    request_info.session_id = internal_id;

    using namespace std::chrono;
    request_info.create_time = getCurrentTimeMilliseconds();

    LOG_TRACE(
        log,
        "Push new/update session request #{}#{}#{}",
        toHexString(internal_id),
        request->xid,
        Coordination::toString(request->getOpNum()));

    if (!requests_queue->tryPush(std::move(request_info), configuration_and_settings->raft_settings->operation_timeout_ms))
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Cannot push session request to queue within operation timeout");
    return true;
}

bool KeeperDispatcher::pushRequest(
    const Coordination::ZooKeeperRequestPtr & request, int64_t session_id, CallbackOwnerId owner_id)
{
    RequestForSession request_info;
    request_info.request = request;
    request_info.session_id = session_id;
    request_info.owner_id = owner_id;

    using namespace std::chrono;
    request_info.create_time = getCurrentTimeMilliseconds();

    LOG_TRACE(
        log,
        "Push user request #{}#{}#{} from connection {}",
        toHexString(session_id),
        request->xid,
        Coordination::toString(request->getOpNum()),
        owner_id);

    /// Hold the callback table lock through enqueue so a session takeover (which
    /// takes the write lock when registering the new connection's callback) cannot
    /// interleave between the owner check and the queue push.
    std::shared_lock<std::shared_mutex> read_lock(response_callbacks_mutex);
    auto session_it = user_response_callbacks.find(session_id);
    /// session is expired by server or request comes from a stale connection
    if (session_it == user_response_callbacks.end() || (owner_id != 0 && session_it->second.owner_id != owner_id)
        || !requests_queue)
        return false;

    /// Bounded push while holding the shared lock: Close requests used to wait
    /// without a timeout, which could hold the lock indefinitely under backpressure.
    Stopwatch watch;
    if (!requests_queue->tryPush(std::move(request_info), configuration_and_settings->raft_settings->operation_timeout_ms))
        throw Exception("Cannot push request to queue within operation timeout", ErrorCodes::TIMEOUT_EXCEEDED);
    Metrics::getMetrics().push_request_queue_time_ms->add(watch.elapsedMilliseconds());
    return true;
}


bool KeeperDispatcher::pushForwardRequest(size_t server_id, size_t client_id, ForwardRequestPtr request)
{
    RequestForSession && request_info = request->requestForSession();

    using namespace std::chrono;
    request_info.create_time = getCurrentTimeMilliseconds();

    request_info.server_id = server_id;
    request_info.client_id = client_id;

    LOG_TRACE(
        log,
        "Push forward request #{}#{}#{} which is from server {} client {}",
        toHexString(request_info.session_id),
        request_info.request->xid,
        Coordination::toString(request_info.request->getOpNum()),
        server_id,
        client_id);

    /// Put close requests without timeouts
    if (request_info.request->getOpNum() == Coordination::OpNum::Close)
    {
        if (!requests_queue->push(std::move(request_info)))
            throw Exception(ErrorCodes::SYSTEM_ERROR, "Cannot push request to queue");
    }
    else if (!requests_queue->tryPush(std::move(request_info), configuration_and_settings->raft_settings->operation_timeout_ms))
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Cannot push forward request to queue within operation timeout");
    return true;
}

void KeeperDispatcher::initialize(const Poco::Util::AbstractConfiguration & config)
{
    LOG_INFO(log, "Initializing dispatcher");
    configuration_and_settings = Settings::loadFromConfig(config, true);

    size_t parallel = configuration_and_settings->parallel;
    UInt64 operation_timeout_ms = configuration_and_settings->raft_settings->operation_timeout_ms;

    server = std::make_shared<KeeperServer>(configuration_and_settings, config, responses_queue, request_processor);
    new_session_internal_id_counter = server->myId();
    /// Raft server needs to be able to handle commit when startup.
    request_processor->initialize(parallel, server, shared_from_this(), operation_timeout_ms);

    try
    {
        LOG_INFO(log, "Waiting server to initialize");
        server->startup();
        LOG_INFO(log, "Server initialized, waiting for quorum");

        server->waitInit();
        LOG_INFO(log, "Quorum initialized");
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        throw;
    }

    UInt64 session_sync_period_ms = configuration_and_settings->raft_settings->dead_session_check_period_ms * 2;
    request_forwarder.initialize(parallel, server, shared_from_this(), session_sync_period_ms, operation_timeout_ms);
    request_accumulator.initialize(shared_from_this(), server, operation_timeout_ms, configuration_and_settings->raft_settings->max_batch_size);
    requests_queue = std::make_shared<RequestsQueue>(parallel, 20000);

    request_thread = std::make_shared<ThreadPool>(parallel);
    responses_thread = std::make_shared<ThreadPool>(1);

    for (size_t i = 0; i < parallel; i++)
    {
        request_thread->trySchedule([this, i] { requestThread(i); });
    }
    responses_thread->trySchedule([this] { responseThread(); });

    session_cleaner_thread = ThreadFromGlobalPool([this] { deadSessionCleanThread(); });
    update_configuration_thread = ThreadFromGlobalPool([this] { updateConfigurationThread(); });

    updateConfiguration(config);
    LOG_INFO(log, "Dispatcher initialized");
}

void KeeperDispatcher::shutdown()
{
    try
    {
        std::lock_guard shutdown_lock(shutdown_mutex);
        {
            std::lock_guard lock(push_request_mutex);
            if (shutdown_called)
                return;

            LOG_INFO(log, "Shutting down dispatcher");
            shutdown_called = true;
        }

        LOG_INFO(log, "Shutting down update_configuration_thread");
        if (update_configuration_thread.joinable())
            update_configuration_thread.join();

        LOG_INFO(log, "Shutting down session_cleaner_thread");
        if (session_cleaner_thread.joinable())
            session_cleaner_thread.join();

        LOG_INFO(log, "Shutting down request_thread");
        if (request_thread)
            request_thread->wait();

        LOG_INFO(log, "Shutting down responses_thread");
        if (responses_thread)
            responses_thread->wait();

        request_forwarder.shutdown();
        request_accumulator.shutdown();
        request_processor->shutdown();

        if (server)
        {
            server->shutdown();
        }

        LOG_INFO(log, "Sending session expired error for unhandled request.");
        RequestForSession request_for_session;
        while (requests_queue && requests_queue->tryPopAny(request_for_session))
        {
            auto response = request_for_session.request->makeResponse();
            response->error = Coordination::Error::ZSESSIONEXPIRED;
            invokeResponseCallBack(request_for_session.session_id, response, request_for_session.owner_id);
        }
        std::unique_lock<std::shared_mutex> write_lock(response_callbacks_mutex);
        user_response_callbacks.clear();
        new_session_response_callbacks.clear();
        update_session_response_callbacks.clear();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    LOG_INFO(log, "Dispatcher shut down");
}

void KeeperDispatcher::registerSessionResponseCallback(
    Coordination::OpNum opnum, int64_t id, CallbackOwnerId owner_id, ZooKeeperResponseCallback callback)
{
    LOG_DEBUG(
        log, "Register {} response callback id {} for connection {}", Coordination::toString(opnum), toHexString(id), owner_id);
    std::unique_lock<std::shared_mutex> write_lock(response_callbacks_mutex);
    auto & callbacks = isNewSessionRequest(opnum) ? new_session_response_callbacks : update_session_response_callbacks;
    if (ResponseCallbackTable<int64_t, ZooKeeperResponseCallback>::insertOrReplace(callbacks, id, owner_id, std::move(callback)))
    {
        LOG_WARNING(
            log,
            "Replacing pending {} response callback id {} with connection {}",
            Coordination::toString(opnum),
            toHexString(id),
            owner_id);
    }
}

void KeeperDispatcher::unRegisterSessionResponseCallback(Coordination::OpNum opnum, int64_t id, CallbackOwnerId owner_id)
{
    std::unique_lock<std::shared_mutex> write_lock(response_callbacks_mutex);
    unRegisterSessionResponseCallbackWithoutLock(opnum, id, owner_id);
}

void KeeperDispatcher::unRegisterSessionResponseCallbackWithoutLock(Coordination::OpNum opnum, int64_t id, CallbackOwnerId owner_id)
{
    LOG_DEBUG(
        log, "Unregister {} response callback id {} for connection {}", Coordination::toString(opnum), toHexString(id), owner_id);
    auto & callbacks = isNewSessionRequest(opnum) ? new_session_response_callbacks : update_session_response_callbacks;
    ResponseCallbackTable<int64_t, ZooKeeperResponseCallback>::eraseIfOwner(callbacks, id, owner_id);
}

void KeeperDispatcher::registerUserResponseCallBackWithoutLock(
    int64_t session_id, CallbackOwnerId owner_id, ZooKeeperResponseCallback callback)
{
    if (session_id == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session id cannot be 0");

    if (ResponseCallbackTable<int64_t, ZooKeeperResponseCallback>::insertOrReplace(
            user_response_callbacks, session_id, owner_id, std::move(callback)))
    {
        LOG_WARNING(
            log, "Replacing user response callback for session {} with connection {}", toHexString(session_id), owner_id);
    }
}

void KeeperDispatcher::unregisterUserResponseCallBack(int64_t session_id, CallbackOwnerId owner_id)
{
    std::unique_lock<std::shared_mutex> write_lock(response_callbacks_mutex);
    unregisterUserResponseCallBackWithoutLock(session_id, owner_id);
}

void KeeperDispatcher::unregisterUserResponseCallBackWithoutLock(int64_t session_id, CallbackOwnerId owner_id)
{
    LOG_DEBUG(log, "Unregister user response callback {} for connection {}", toHexString(session_id), owner_id);
    ResponseCallbackTable<int64_t, ZooKeeperResponseCallback>::eraseIfOwner(user_response_callbacks, session_id, owner_id);
}

void KeeperDispatcher::registerForwarderResponseCallBack(ForwardClientId client_id, ForwardResponseCallback callback)
{
    std::unique_lock<std::shared_mutex> write_lock(forward_response_callbacks_mutex);

    if (forward_response_callbacks.contains(client_id))
    {
        LOG_WARNING(
            log,
            "Receive new forward connection from server_id {}, client_id {}, will destroy the older one",
            client_id.first,
            client_id.second);
        auto & call_back = forward_response_callbacks[client_id];
        auto response = std::make_shared<ForwardDestroyResponse>();
        call_back(response);
        forward_response_callbacks.erase(client_id);
    }

    forward_response_callbacks.emplace(client_id, callback);
}

void KeeperDispatcher::unRegisterForwarderResponseCallBack(ForwardClientId client_id)
{
    std::unique_lock<std::shared_mutex> write_lock(forward_response_callbacks_mutex);
    auto forward_response_writer = forward_response_callbacks.find(client_id);
    if (forward_response_writer == forward_response_callbacks.end())
        return;

    forward_response_callbacks.erase(forward_response_writer);
}

void KeeperDispatcher::deadSessionCleanThread()
{
    setThreadName("DeadSessnClean");

    LOG_INFO(log, "Start dead session clean thread");
    while (true)
    {
        if (shutdown_called)
            break;

        try
        {
            if (isLeader())
            {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(configuration_and_settings->raft_settings->dead_session_check_period_ms));
                if (shutdown_called)
                    break;

                auto dead_sessions = server->getDeadSessions();
                if (!dead_sessions.empty())
                    LOG_INFO(log, "Found dead sessions {}", dead_sessions.size());

                for (int64_t dead_session : dead_sessions)
                {
                    if (shutdown_called || !requests_queue)
                        break;
                    LOG_INFO(log, "Found dead session {}, will try to close it", toHexString(dead_session));
                    Coordination::ZooKeeperRequestPtr request
                        = Coordination::ZooKeeperRequestFactory::instance().get(Coordination::OpNum::Close);
                    request->xid = Coordination::CLOSE_XID;
                    RequestForSession request_info;
                    request_info.request = request;
                    request_info.session_id = dead_session;
                    // request_info.is_internal = true;
                    using namespace std::chrono;
                    request_info.create_time = getCurrentTimeMilliseconds();
                    {
                        std::lock_guard lock(push_request_mutex);
                        if (shutdown_called || !requests_queue)
                            break;
                        if (!requests_queue->push(std::move(request_info)))
                            throw Exception("Cannot push request to queue", ErrorCodes::SYSTEM_ERROR);
                    }
                    // unregisterUserResponseCallBack(dead_session);
                    LOG_DEBUG(log, "Dead session close request pushed");
                }
            }
            else
            {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(configuration_and_settings->raft_settings->dead_session_check_period_ms));
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    LOG_INFO(log, "End dead session clean thread!");
}


void KeeperDispatcher::updateConfigurationThread()
{
    setThreadName("UpdateConfig");

    while (true)
    {
        if (shutdown_called)
            return;

        try
        {
            if (!server->checkInit())
            {
                LOG_INFO(log, "Server still not initialized, will not apply configuration until initialization finished");
                std::this_thread::sleep_for(std::chrono::milliseconds(1000));
                continue;
            }

            ConfigUpdateAction action;
            if (!update_configuration_queue.tryPop(action, 1000))
                continue;

            /// We must wait this update from leader or apply it ourself (if we are leader)
            bool done = false;
            while (!done)
            {
                if (shutdown_called)
                    return;

                if (isLeader())
                {
                    done = server->applyConfigurationUpdate(action);
                    if (!done)
                        LOG_WARNING(log, "Cannot apply configuration update, maybe trying to remove leader node (ourself), will retry");
                }
                else
                {
                    done = server->waitConfigurationUpdate(action);
                    if (!done)
                        LOG_WARNING(
                            log,
                            "Cannot wait for configuration update, maybe we become leader, or maybe update is invalid, will try to wait "
                            "one more time");
                }
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
}

bool KeeperDispatcher::isLocalSession(int64_t session_id)
{
    std::shared_lock<std::shared_mutex> read_lock(response_callbacks_mutex);
    auto it = user_response_callbacks.find(session_id);
    return it != user_response_callbacks.end();
}

void KeeperDispatcher::filterLocalSessions(std::unordered_map<int64_t, int64_t> & session_to_expiration_time)
{
    std::shared_lock<std::shared_mutex> read_lock(response_callbacks_mutex);
    for (auto it = session_to_expiration_time.begin(); it != session_to_expiration_time.end();)
    {
        if (!user_response_callbacks.contains(it->first))
        {
            LOG_TRACE(log, "Not local session {}", toHexString(it->first));
            it = session_to_expiration_time.erase(it);
        }
        else
        {
            LOG_TRACE(log, "Local session {}", it->first);
            ++it;
        }
    }
}


void KeeperDispatcher::updateConfiguration(const Poco::Util::AbstractConfiguration & config)
{
    auto diff = server->getConfigurationDiff(config);
    if (diff.empty())
        LOG_TRACE(log, "Configuration update triggered, but nothing changed for RAFT");
    else if (diff.size() > 1)
        LOG_WARNING(log, "Configuration changed for more than one server ({}) from cluster, it's strictly not recommended", diff.size());
    else
        LOG_INFO(log, "Configuration change size ({})", diff.size());

    for (auto & change : diff)
    {
        bool push_result = update_configuration_queue.push(change);
        if (!push_result)
            throw Exception(ErrorCodes::SYSTEM_ERROR, "Cannot push configuration update to queue");
    }
}


void KeeperDispatcher::updateKeeperStatLatency(uint64_t process_time_ms)
{
    keeper_stats.updateLatency(process_time_ms);
}

static uint64_t getDirSize(const fs::path & dir)
{
    checkStackSize();
    if (!fs::exists(dir))
        return 0;

    fs::directory_iterator it(dir);
    fs::directory_iterator end;

    uint64_t size{0};
    while (it != end)
    {
        if (it->is_regular_file())
            size += fs::file_size(*it);
        else
            size += getDirSize(it->path());
        ++it;
    }
    return size;
}

uint64_t KeeperDispatcher::getLogDirSize() const
{
    return getDirSize(configuration_and_settings->log_dir);
}

uint64_t KeeperDispatcher::getSnapDirSize() const
{
    return getDirSize(configuration_and_settings->snapshot_dir);
}

Keeper4LWInfo KeeperDispatcher::getKeeper4LWInfo()
{
    Keeper4LWInfo result;
    result.is_follower = server->isFollower();
    result.is_standalone = !result.is_follower && server->getFollowerCount() == 0;
    result.is_leader = isLeader();
    result.is_observer = server->isObserver();
    result.has_leader = hasLeader();
    {
        std::lock_guard lock(push_request_mutex);
        result.outstanding_requests_count = requests_queue->size();
    }
    {
        std::shared_lock<std::shared_mutex> read_lock(response_callbacks_mutex);
        result.alive_connections_count = user_response_callbacks.size();
    }
    if (result.is_leader)
    {
        result.follower_count = server->getFollowerCount();
        result.synced_follower_count = server->getSyncedFollowerCount();
    }
    result.total_nodes_count = server->getKeeperStateMachine()->getNodesCount();
    result.last_zxid = server->getKeeperStateMachine()->getLastProcessedZxid();
    return result;
}

}
