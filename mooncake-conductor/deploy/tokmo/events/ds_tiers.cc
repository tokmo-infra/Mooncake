// DS TP1 group 0 only. Store a full digest and two independent replica bits.
// No token, tenant, request, KV value, or raw event is persisted.
#include <msgpack.hpp>
#include <zmq.h>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <endian.h>

namespace {
using View = std::string_view;
using Key = std::array<unsigned char, 32>;
struct Hash {
    std::size_t operator()(const Key& k) const noexcept {
        std::size_t v;
        std::memcpy(&v, k.data(), sizeof(v));
        return v;
    }
};
struct Counts {
    std::uint64_t seq = 0, initial = 0, received = 0, entries = 0, cpu_add = 0,
                  cpu_del = 0, disk_add = 0, disk_del = 0, other = 0,
                  connected = 0, error = 0, clears = 0;
};
std::shared_mutex mu;
Counts counts;
std::unordered_map<Key, unsigned char, Hash> levels;
std::string prefix, backend, model, endpoint;
std::atomic<bool> started{false};
std::uint64_t capacity;
bool shadow;
void check(bool ok, int code) {
    if (!ok) throw code;
}
View str(const msgpack::object& o) {
    check(o.type == msgpack::type::STR, 7);
    return {o.via.str.ptr, o.via.str.size};
}
std::uint64_t num(const msgpack::object& o) {
    check(o.type == msgpack::type::POSITIVE_INTEGER, 8);
    return o.via.u64;
}
int nibble(unsigned char c) {
    if (c >= '0' && c <= '9') return c - '0';
    check(c >= 'a' && c <= 'f', 9);
    return c - 'a' + 10;
}
void apply(const msgpack::object& event) {
    check(event.type == msgpack::type::MAP, 10);
    View key, op, medium, tenant, producer, name;
    std::uint64_t rank = ~0ULL, block = 0;
    for (auto p = event.via.map.ptr;
         p != event.via.map.ptr + event.via.map.size; ++p) {
        auto k = str(p->key);
        const auto& v = p->val;
        if (k == "object_key" && !v.is_nil())
            key = str(v);
        else if (k == "event_type")
            op = str(v);
        else if (k == "medium" && !v.is_nil())
            medium = str(v);
        else if (k == "tenant_id")
            tenant = str(v);
        else if (k == "model_name")
            name = str(v);
        else if (k == "backend_id")
            producer = str(v);
        else if (k == "dp_rank")
            rank = num(v);
        else if (k == "block_size")
            block = num(v);
    }
    check(tenant == "default" && producer == backend && name == model &&
              rank == 0 && block == 128,
          11);
    ++counts.received;
    if (op == "cleared") {
        levels.clear();
        ++counts.clears;
        return;
    }
    check(!key.empty() && (op == "stored" || op == "removed"), 12);
    if (key.substr(0, prefix.size()) != prefix) {
        ++counts.other;
        return;
    }
    key.remove_prefix(prefix.size());
    check(key.size() == 64 && (medium == "cpu" || medium == "disk"), 13);
    Key k;
    for (std::size_t i = 0; i < k.size(); i++)
        k[i] = static_cast<unsigned char>(nibble(key[i * 2]) * 16 +
                                          nibble(key[i * 2 + 1]));
    auto bit = medium == "cpu" ? 2 : 1;
    if (op == "stored") {
        levels[k] |= bit;
        ++(bit == 2 ? counts.cpu_add : counts.disk_add);
    } else {
        auto it = levels.find(k);
        if (it != levels.end()) {
            it->second &= ~bit;
            if (!it->second) levels.erase(it);
        }
        ++(bit == 2 ? counts.cpu_del : counts.disk_del);
    }
}
class Frame {
    zmq_msg_t m;

   public:
    Frame() { check(zmq_msg_init(&m) == 0, 14); }
    ~Frame() { zmq_msg_close(&m); }
    View get(void* s, bool more) {
        check(zmq_msg_recv(&m, s, 0) >= 0 && !!zmq_msg_more(&m) == more, 15);
        return {static_cast<const char*>(zmq_msg_data(&m)), zmq_msg_size(&m)};
    }
};
void receive(void* socket) {
    Frame a, b, c;
    check(a.get(socket, true).empty(), 16);
    auto seq = b.get(socket, true);
    check(seq.size() == 8, 17);
    std::uint64_t id;
    std::memcpy(&id, seq.data(), 8);
    id = be64toh(id);
    auto body = c.get(socket, false);
    auto obj = msgpack::unpack(body.data(), body.size());
    const auto& batch = obj.get();
    check(batch.type == msgpack::type::ARRAY && batch.via.array.size == 3, 18);
    const auto& events = batch.via.array.ptr[1];
    check(num(batch.via.array.ptr[2]) == 0 &&
              events.type == msgpack::type::ARRAY &&
              events.via.array.size > 0 && events.via.array.size <= 1024,
          19);
    std::unique_lock lock(mu);
    if (!counts.seq && shadow) counts.seq = id - 1;
    check(id == counts.seq + 1, 20);
    if (!counts.seq || !counts.initial) counts.initial = id;
    for (std::size_t i = 0; i < events.via.array.size; ++i)
        apply(events.via.array.ptr[i]);
    check(levels.size() <= capacity, 21);
    counts.entries = levels.size();
    counts.seq = id;
}
void consume() {
    void* ctx = nullptr;
    void* socket = nullptr;
    void* mon = nullptr;
    int error = 0;
    try {
        ctx = zmq_ctx_new();
        check(ctx, 1);
        socket = zmq_socket(ctx, ZMQ_SUB);
        mon = zmq_socket(ctx, ZMQ_PAIR);
        check(socket && mon, 2);
        int hwm = 200000, zero = 0;
        check(!zmq_setsockopt(socket, ZMQ_RCVHWM, &hwm, sizeof(hwm)) &&
                  !zmq_setsockopt(socket, ZMQ_LINGER, &zero, sizeof(zero)) &&
                  !zmq_setsockopt(socket, ZMQ_SUBSCRIBE, "", 0),
              3);
        const char* name = "inproc://monitor";
        check(!zmq_socket_monitor(
                  socket, name, ZMQ_EVENT_CONNECTED | ZMQ_EVENT_DISCONNECTED) &&
                  !zmq_connect(mon, name) &&
                  !zmq_connect(socket, endpoint.c_str()),
              4);
        zmq_pollitem_t items[] = {{mon, 0, ZMQ_POLLIN, 0},
                                  {socket, 0, ZMQ_POLLIN, 0}};
        for (;;) {
            if (zmq_poll(items, 2, -1) < 0) {
                if (zmq_errno() == EINTR) continue;
                throw 5;
            }
            if (items[0].revents & ZMQ_POLLIN) {
                Frame x, y;
                auto fields = x.get(mon, true);
                y.get(mon, false);
                check(fields.size() >= 2, 22);
                std::uint16_t kind;
                std::memcpy(&kind, fields.data(), 2);
                std::unique_lock lock(mu);
                if (kind == ZMQ_EVENT_CONNECTED)
                    counts.connected = 1;
                else if (counts.connected)
                    throw 23;
            }
            if (items[1].revents & ZMQ_POLLIN) receive(socket);
        }
    } catch (int code) {
        error = code;
    } catch (...) {
        error = 24;
    }
    {
        std::unique_lock lock(mu);
        counts.error = error;
        counts.connected = 0;
    }
    if (mon) zmq_close(mon);
    if (socket) zmq_close(socket);
    if (ctx) zmq_ctx_term(ctx);
}
}  // namespace
extern "C" int tiers_start(const char* url, const char* prefix_, const char* id,
                           const char* model_, std::uint64_t max_entries,
                           int observe) {
    if (started.exchange(true)) return -1;
    try {
        endpoint = url;
        prefix = prefix_;
        backend = id;
        model = model_;
        capacity = max_entries;
        shadow = observe;
        levels.reserve(capacity);
        std::thread(consume).detach();
        return 0;
    } catch (...) {
        return -2;
    }
}
extern "C" void tiers_stats(Counts* out) {
    std::shared_lock lock(mu);
    *out = counts;
}
extern "C" int tiers_query(const unsigned char* in, std::size_t n,
                           unsigned char* out) {
    std::shared_lock lock(mu);
    if (shadow || !counts.connected || counts.error || n > 8192) return -1;
    for (std::size_t i = 0; i < n; ++i) {
        Key k;
        std::memcpy(k.data(), in + 32 * i, 32);
        auto it = levels.find(k);
        out[i] = it == levels.end() ? 0 : it->second & 2 ? 2 : 1;
    }
    return 0;
}
