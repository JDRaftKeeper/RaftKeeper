#pragma once

#include <cstdint>
#include <unordered_map>
#include <utility>

namespace RK
{
using CallbackOwnerId = uint64_t;

/// Response callbacks tagged with the connection that registered them.
/// Replacement lets the newest reconnect own a session; removal is owner-checked
/// so an older connection's cleanup cannot erase the newer connection's entry.
template <typename Id, typename Callback>
struct ResponseCallbackTable
{
    struct Entry
    {
        CallbackOwnerId owner_id = 0;
        Callback callback;
    };
    using Map = std::unordered_map<Id, Entry>;

    /// Registers or replaces `id`. Returns true when an existing entry was replaced.
    static bool insertOrReplace(Map & map, Id id, CallbackOwnerId owner_id, Callback callback)
    {
        auto it = map.find(id);
        if (it == map.end())
        {
            map.emplace(id, Entry{owner_id, std::move(callback)});
            return false;
        }
        it->second = Entry{owner_id, std::move(callback)};
        return true;
    }

    /// Erases `id` only when it is owned by `owner_id`.
    static bool eraseIfOwner(Map & map, Id id, CallbackOwnerId owner_id)
    {
        auto it = map.find(id);
        if (it == map.end() || it->second.owner_id != owner_id)
            return false;
        map.erase(it);
        return true;
    }
};
}
