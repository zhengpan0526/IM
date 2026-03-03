#include "ws_client_lib.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <mutex>
#include <nlohmann/json.hpp>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include <sys/socket.h>
#include <unistd.h>

namespace {

enum class Mode {
    kWsSend,
    kHttpHistory,
    kHttpDanmakuList,
    kHttpDanmakuCompare,
    kHttpHistoryCompare,
    kHttpHistoryKvSeqVsTimeCompare,
    kBizFlow,
};

struct LoadConfig {
    int connections = 10;        // 总连接数
    int io_threads = 4;          // 工作线程数
    int messages_per_conn = 100; // 每连接执行次数（WS: 每连接消息数；HTTP/Biz: 每连接循环次数）
    int send_interval_ms = 10;   // 每条消息/每次请求之间的间隔

    Mode mode = Mode::kWsSend;

    // HTTP 历史查询参数（mode = kHttpHistory 时使用）
    std::string history_session_id;
    std::string history_token;
    std::string history_anchor_mode = "seq";  // seq|time
    long long history_anchor_seq = 0;
    long long history_anchor_ts_ms = 0;
    long long history_anchor_seq_exclusive = 0;
    int history_limit = 20;
    int history_pages = 1;
    std::string logic_host_kv;
    int logic_port_kv = 0;
    std::string logic_host_mysql;
    int logic_port_mysql = 0;

    // HTTP 弹幕查询参数（mode = kHttpDanmakuList 时使用）
    std::string danmaku_video_id;
    std::string danmaku_token;
    std::vector<std::string> danmaku_hot_video_ids;
    std::vector<std::string> danmaku_cold_video_ids;
    int danmaku_hot_weight = 80;
    int danmaku_cold_weight = 20;
    long long danmaku_from_ms = 0;
    long long danmaku_to_ms = 0;
    std::string danmaku_window_mode = "fixed";  // fixed|random_drag
    long long danmaku_window_ms = 0;
    int danmaku_hot = -1;  // -1=不控制,0=非热点,1=热点
    int danmaku_hot_warmup_count = 150;
    int danmaku_limit = 200;

    int latency_sample_rate = 0;  // 0=关闭，>0 表示每 N 次采样一次
    std::vector<int> latency_percentiles{50, 95, 99};
    int debug_print_body = 0;  // 0=关闭，1=开启
};

thread_local std::vector<long long> samples_ms;

struct LatencySampler {
    int sample_rate = 0;
    std::atomic<long long> request_count{0};
    std::mutex mu;
    std::vector<long long> merged_samples_ms;

    bool Enabled() const { return sample_rate > 0; }

    bool ShouldSample() {
        if (sample_rate <= 0) return false;
        long long seq = request_count.fetch_add(1, std::memory_order_relaxed) + 1;
        return (seq % sample_rate) == 0;
    }

    void FlushThreadSamples() {
        if (samples_ms.empty()) return;
        std::lock_guard<std::mutex> lk(mu);
        merged_samples_ms.insert(merged_samples_ms.end(),
                                 samples_ms.begin(),
                                 samples_ms.end());
        samples_ms.clear();
    }
};

class HttpLatencyScope {
public:
    explicit HttpLatencyScope(LatencySampler* sampler)
        : sampler_(sampler),
          sampled_(sampler_ && sampler_->ShouldSample()),
          start_(std::chrono::steady_clock::now()) {}

    ~HttpLatencyScope() {
        if (!sampled_) return;
        long long ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - start_)
                           .count();
        samples_ms.push_back(ms);
    }

private:
    LatencySampler* sampler_;
    bool sampled_;
    std::chrono::steady_clock::time_point start_;
};

long long Percentile(const std::vector<long long>& sorted_samples, int p) {
    if (sorted_samples.empty()) return 0;
    std::size_t n = sorted_samples.size();
    std::size_t rank = (static_cast<std::size_t>(p) * n + 99) / 100;
    if (rank == 0) rank = 1;
    if (rank > n) rank = n;
    return sorted_samples[rank - 1];
}

double CalcErrorRate(long long sent, long long failed) {
    const long long total = sent + failed;
    if (total <= 0) return 0.0;
    return static_cast<double>(failed) / static_cast<double>(total);
}

double CalcQpsByTotal(long long sent, long long failed, double sec) {
    if (sec <= 0) return 0.0;
    const long long total = sent + failed;
    return static_cast<double>(total) / sec;
}

double CalcQpsBySuccess(long long sent, double sec) {
    if (sec <= 0) return 0.0;
    return static_cast<double>(sent) / sec;
}

bool IsHttpLoopMode(Mode mode) {
    return mode == Mode::kHttpHistory ||
           mode == Mode::kHttpHistoryCompare ||
           mode == Mode::kHttpHistoryKvSeqVsTimeCompare ||
           mode == Mode::kHttpDanmakuList ||
           mode == Mode::kHttpDanmakuCompare;
}

nlohmann::json BuildHistoryRequestBody(const LoadConfig& load_cfg,
                                       bool use_time_mode,
                                       long long anchor_seq,
                                       long long anchor_ts_ms,
                                       long long anchor_seq_exclusive) {
    nlohmann::json body;
    body["session_id"] = load_cfg.history_session_id;
    if (!load_cfg.history_token.empty()) {
        body["token"] = load_cfg.history_token;
    }
    body["limit"] = load_cfg.history_limit;

    if (use_time_mode) {
        body["anchor_ts_ms"] = anchor_ts_ms;
        body["anchor_seq_exclusive"] = anchor_seq_exclusive;
    } else {
        body["anchor_seq"] = anchor_seq;
    }
    return body;
}

bool ShouldDebugPrintBody(const LoadConfig& load_cfg, long long req_seq) {
    if (load_cfg.debug_print_body <= 0) return false;
    if (load_cfg.latency_sample_rate > 0) {
        return (req_seq % load_cfg.latency_sample_rate) == 0;
    }
    return req_seq <= 5;
}

bool ResolveDanmakuWindow(const LoadConfig& load_cfg,
                         long long* out_from_ms,
                         long long* out_to_ms) {
    if (!out_from_ms || !out_to_ms) return false;

    if (load_cfg.danmaku_window_mode != "random_drag") {
        *out_from_ms = load_cfg.danmaku_from_ms;
        *out_to_ms = load_cfg.danmaku_to_ms;
        return true;
    }

    long long base_from = load_cfg.danmaku_from_ms;
    if (base_from < 0) base_from = 0;

    long long window_ms = load_cfg.danmaku_window_ms;
    if (window_ms <= 0) {
        if (load_cfg.danmaku_to_ms > load_cfg.danmaku_from_ms) {
            window_ms = load_cfg.danmaku_to_ms - load_cfg.danmaku_from_ms;
        } else {
            window_ms = 1000;
        }
    }
    if (window_ms <= 0) window_ms = 1000;

    long long upper_bound = load_cfg.danmaku_to_ms;
    if (upper_bound <= base_from) {
        upper_bound = base_from + window_ms * 10;
    }

    long long max_start = upper_bound - window_ms;
    if (max_start < base_from) {
        max_start = base_from;
    }

    thread_local std::mt19937_64 rng(
        static_cast<std::uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count()));
    std::uniform_int_distribution<long long> dist(base_from, max_start);
    const long long t = dist(rng);

    *out_from_ms = t;
    *out_to_ms = t + window_ms;
    return true;
}

bool ResolveDanmakuVideoId(const LoadConfig& load_cfg,
                           std::string* out_video_id) {
    if (!out_video_id) return false;
    out_video_id->clear();

    const bool has_hot = !load_cfg.danmaku_hot_video_ids.empty();
    const bool has_cold = !load_cfg.danmaku_cold_video_ids.empty();
    if (!has_hot && !has_cold) {
        *out_video_id = load_cfg.danmaku_video_id;
        return !out_video_id->empty();
    }

    thread_local std::mt19937_64 rng(
        static_cast<std::uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count()));

    const std::vector<std::string>* bucket = nullptr;
    if (has_hot && has_cold) {
        const int hot_w = std::max(0, load_cfg.danmaku_hot_weight);
        const int cold_w = std::max(0, load_cfg.danmaku_cold_weight);
        const int total = hot_w + cold_w;
        bool choose_hot = true;
        if (total > 0) {
            std::uniform_int_distribution<int> dist(1, total);
            choose_hot = dist(rng) <= hot_w;
        }
        bucket = choose_hot ? &load_cfg.danmaku_hot_video_ids
                            : &load_cfg.danmaku_cold_video_ids;
        if (bucket->empty()) {
            bucket = choose_hot ? &load_cfg.danmaku_cold_video_ids
                                : &load_cfg.danmaku_hot_video_ids;
        }
    } else if (has_hot) {
        bucket = &load_cfg.danmaku_hot_video_ids;
    } else {
        bucket = &load_cfg.danmaku_cold_video_ids;
    }

    if (!bucket || bucket->empty()) return false;
    std::uniform_int_distribution<std::size_t> pick(0, bucket->size() - 1);
    *out_video_id = (*bucket)[pick(rng)];
    return !out_video_id->empty();
}

bool ExtractDanmakuReadPath(const nlohmann::json& resp,
                            bool* out_allow_kv,
                            bool* out_kv_hit,
                            std::string* out_read_path) {
    if (out_allow_kv) *out_allow_kv = false;
    if (out_kv_hit) *out_kv_hit = false;
    if (out_read_path) out_read_path->clear();

    if (!resp.contains("data") || !resp["data"].is_object()) {
        return false;
    }
    const auto& data = resp["data"];

    if (out_allow_kv && data.contains("allow_kv") && data["allow_kv"].is_boolean()) {
        *out_allow_kv = data["allow_kv"].get<bool>();
    }
    if (out_kv_hit && data.contains("kv_hit") && data["kv_hit"].is_boolean()) {
        *out_kv_hit = data["kv_hit"].get<bool>();
    }
    if (out_read_path && data.contains("read_path") && data["read_path"].is_string()) {
        *out_read_path = data["read_path"].get<std::string>();
    }
    return true;
}

bool ExtractHistoryMessagesArray(const nlohmann::json& resp,
                                 const nlohmann::json** out_msgs,
                                 std::string* out_reason) {
    if (out_msgs) *out_msgs = nullptr;
    if (!resp.contains("data") || !resp["data"].is_object()) {
        if (out_reason) *out_reason = "missing data object";
        return false;
    }
    const auto& data = resp["data"];
    if (data.contains("messages") && data["messages"].is_array()) {
        if (out_msgs) *out_msgs = &data["messages"];
        return true;
    }
    if (data.contains("msgs") && data["msgs"].is_array()) {
        if (out_msgs) *out_msgs = &data["msgs"];
        return true;
    }
    if (out_reason) *out_reason = "missing messages array";
    return false;
}

bool ExtractHistorySeqTs(const nlohmann::json& item,
                         long long* out_seq,
                         long long* out_ts_ms,
                         std::string* out_reason) {
    if (!item.is_object()) {
        if (out_reason) *out_reason = "message item is not object";
        return false;
    }

    bool has_seq = false;
    long long seq = 0;
    if (item.contains("msg_seq") && item["msg_seq"].is_number_integer()) {
        seq = item["msg_seq"].get<long long>();
        has_seq = true;
    } else if (item.contains("seq") && item["seq"].is_number_integer()) {
        seq = item["seq"].get<long long>();
        has_seq = true;
    }
    if (!has_seq) {
        if (out_reason) *out_reason = "message seq field missing";
        return false;
    }

    bool has_ts = false;
    long long ts_ms = 0;
    if (item.contains("timestamp_ms") && item["timestamp_ms"].is_number_integer()) {
        ts_ms = item["timestamp_ms"].get<long long>();
        has_ts = true;
    } else if (item.contains("ts_ms") && item["ts_ms"].is_number_integer()) {
        ts_ms = item["ts_ms"].get<long long>();
        has_ts = true;
    } else if (item.contains("timestamp") && item["timestamp"].is_number_integer()) {
        ts_ms = item["timestamp"].get<long long>();
        has_ts = true;
    }
    if (!has_ts) {
        if (out_reason) *out_reason = "message timestamp field missing";
        return false;
    }

    if (out_seq) *out_seq = seq;
    if (out_ts_ms) *out_ts_ms = ts_ms;
    return true;
}

bool ExtractHistoryFingerprint(const nlohmann::json& resp,
                              int limit,
                              unsigned long long* out_fingerprint,
                              std::string* out_reason) {
    if (out_fingerprint) *out_fingerprint = 0;

    if (!resp.contains("data") || !resp["data"].is_object()) {
        if (out_reason) *out_reason = "missing data object";
        return false;
    }

    const auto& data = resp["data"];
    const nlohmann::json* msgs = nullptr;
    if (data.contains("messages") && data["messages"].is_array()) {
        msgs = &data["messages"];
    } else if (data.contains("msgs") && data["msgs"].is_array()) {
        msgs = &data["msgs"];
    } else {
        if (out_reason) *out_reason = "missing messages array";
        return false;
    }

    if (limit > 0 && static_cast<int>(msgs->size()) > limit) {
        if (out_reason) *out_reason = "messages size exceeds limit";
        return false;
    }

    std::vector<long long> seqs;
    seqs.reserve(msgs->size());
    for (const auto& item : *msgs) {
        if (!item.is_object()) {
            if (out_reason) *out_reason = "message item is not object";
            return false;
        }
        if (item.contains("msg_seq") && item["msg_seq"].is_number_integer()) {
            seqs.push_back(item["msg_seq"].get<long long>());
            continue;
        }
        if (item.contains("seq") && item["seq"].is_number_integer()) {
            seqs.push_back(item["seq"].get<long long>());
            continue;
        }
        if (out_reason) *out_reason = "message seq field missing";
        return false;
    }

    int direction = 0;
    for (std::size_t i = 1; i < seqs.size(); ++i) {
        if (seqs[i] == seqs[i - 1]) {
            if (out_reason) *out_reason = "sequence has equal neighbors";
            return false;
        }
        int cur = (seqs[i] > seqs[i - 1]) ? 1 : -1;
        if (direction == 0) {
            direction = cur;
        } else if (direction != cur) {
            if (out_reason) *out_reason = "sequence is not monotonic";
            return false;
        }
    }

    unsigned long long h = 1469598103934665603ULL;
    for (long long seq : seqs) {
        h ^= static_cast<unsigned long long>(seq);
        h *= 1099511628211ULL;
    }
    if (out_fingerprint) *out_fingerprint = h;
    return true;
}

bool ValidateDanmakuListResponse(const nlohmann::json& resp,
                                 long long from_ms,
                                 long long to_ms,
                                 int limit,
                                 std::string* out_reason) {
    if (!resp.contains("data") || !resp["data"].is_object()) {
        if (out_reason) *out_reason = "missing data object";
        return false;
    }

    const auto& data = resp["data"];
    if (!data.contains("danmaku") || !data["danmaku"].is_array()) {
        if (out_reason) *out_reason = "missing danmaku array";
        return false;
    }

    const auto& arr = data["danmaku"];
    if (limit > 0 && static_cast<int>(arr.size()) > limit) {
        if (out_reason) *out_reason = "danmaku size exceeds limit";
        return false;
    }

    long long prev_timeline = 0;
    bool has_prev = false;
    for (const auto& item : arr) {
        if (!item.is_object()) {
            if (out_reason) *out_reason = "danmaku item is not object";
            return false;
        }

        long long timeline_ms = 0;
        if (item.contains("timeline_ms") && item["timeline_ms"].is_number_integer()) {
            timeline_ms = item["timeline_ms"].get<long long>();
        } else if (item.contains("timeline") && item["timeline"].is_number_integer()) {
            timeline_ms = item["timeline"].get<long long>();
        } else {
            if (out_reason) *out_reason = "timeline field missing";
            return false;
        }

        if (has_prev && timeline_ms < prev_timeline) {
            if (out_reason) *out_reason = "timeline is not monotonic increasing";
            return false;
        }
        has_prev = true;
        prev_timeline = timeline_ms;

        if (from_ms > 0 && timeline_ms < from_ms) {
            if (out_reason) *out_reason = "timeline out of [from,to): below from_ms";
            return false;
        }
        if (to_ms > 0 && timeline_ms >= to_ms) {
            if (out_reason) *out_reason = "timeline out of [from,to): reached to_ms";
            return false;
        }
    }

    if (data.contains("has_more") && data["has_more"].is_boolean()) {
        bool has_more = data["has_more"].get<bool>();
        bool expected_has_more = (limit > 0 && static_cast<int>(arr.size()) >= limit);
        if (has_more != expected_has_more) {
            if (out_reason) *out_reason = "has_more is inconsistent with returned size/limit";
            return false;
        }
    }

    if (data.contains("total") && data["total"].is_number_integer()) {
        long long total = data["total"].get<long long>();
        if (total < static_cast<long long>(arr.size())) {
            if (out_reason) *out_reason = "total is smaller than danmaku size";
            return false;
        }
    }

    return true;
}

bool ExtractDanmakuTimelineFingerprint(const nlohmann::json& resp,
                                       int limit,
                                       unsigned long long* out_fingerprint,
                                       long long* out_first_timeline_ms,
                                       long long* out_last_timeline_ms,
                                       int* out_count,
                                       std::string* out_reason) {
    if (out_fingerprint) *out_fingerprint = 0;
    if (out_first_timeline_ms) *out_first_timeline_ms = 0;
    if (out_last_timeline_ms) *out_last_timeline_ms = 0;
    if (out_count) *out_count = 0;

    if (!resp.contains("data") || !resp["data"].is_object()) {
        if (out_reason) *out_reason = "missing data object";
        return false;
    }

    const auto& data = resp["data"];
    if (!data.contains("danmaku") || !data["danmaku"].is_array()) {
        if (out_reason) *out_reason = "missing danmaku array";
        return false;
    }

    const auto& arr = data["danmaku"];
    if (limit > 0 && static_cast<int>(arr.size()) > limit) {
        if (out_reason) *out_reason = "danmaku size exceeds limit";
        return false;
    }

    unsigned long long h = 1469598103934665603ULL;
    bool has_first = false;
    long long first = 0;
    long long last = 0;
    int count = 0;

    for (const auto& item : arr) {
        if (!item.is_object()) {
            if (out_reason) *out_reason = "danmaku item is not object";
            return false;
        }

        long long timeline_ms = 0;
        if (item.contains("timeline_ms") && item["timeline_ms"].is_number_integer()) {
            timeline_ms = item["timeline_ms"].get<long long>();
        } else if (item.contains("timeline") && item["timeline"].is_number_integer()) {
            timeline_ms = item["timeline"].get<long long>();
        } else {
            if (out_reason) *out_reason = "timeline field missing";
            return false;
        }

        if (!has_first) {
            first = timeline_ms;
            has_first = true;
        }
        last = timeline_ms;
        ++count;

        h ^= static_cast<unsigned long long>(timeline_ms);
        h *= 1099511628211ULL;
    }

    if (out_fingerprint) *out_fingerprint = h;
    if (out_first_timeline_ms) *out_first_timeline_ms = first;
    if (out_last_timeline_ms) *out_last_timeline_ms = last;
    if (out_count) *out_count = count;
    return true;
}

/// @brief 解析压测相关参数，填充 LoadConfig。
bool ParseLoadArgs(int argc, char* argv[], LoadConfig* lc) {
    if (!lc) return false;

    auto parse_percentiles = [](const std::string& raw, std::vector<int>* out) -> bool {
        if (!out) return false;
        std::vector<int> parsed;
        std::stringstream ss(raw);
        std::string item;
        while (std::getline(ss, item, ',')) {
            if (item.empty()) continue;
            int p = 0;
            if (!ParseInt(item, &p)) return false;
            if (p <= 0 || p > 100) return false;
            parsed.push_back(p);
        }
        if (parsed.empty()) return false;
        std::sort(parsed.begin(), parsed.end());
        parsed.erase(std::unique(parsed.begin(), parsed.end()), parsed.end());
        out->swap(parsed);
        return true;
    };

    auto parse_csv_strings = [](const std::string& raw,
                                std::vector<std::string>* out) -> bool {
        if (!out) return false;
        std::vector<std::string> parsed;
        std::stringstream ss(raw);
        std::string item;
        while (std::getline(ss, item, ',')) {
            if (item.empty()) continue;
            parsed.push_back(item);
        }
        out->swap(parsed);
        return true;
    };

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];

        auto parse_inline_arg = [&](const std::string& prefix,
                                    std::string* out_val) -> bool {
            if (arg.rfind(prefix, 0) != 0) return false;
            if (arg.size() <= prefix.size()) return false;
            *out_val = arg.substr(prefix.size());
            return true;
        };

        auto next_val = [&](std::string* v) -> bool {
            if (i + 1 >= argc) return false;
            *v = argv[++i];
            return true;
        };
        if (arg == "--mode") {
            std::string v;
            if (!next_val(&v)) return false;
            if (v == "ws_send" || v == "ws") {
                lc->mode = Mode::kWsSend;
            } else if (v == "http_history" || v == "http") {
                lc->mode = Mode::kHttpHistory;
            } else if (v == "http_danmaku_list" || v == "danmaku") {
                lc->mode = Mode::kHttpDanmakuList;
            } else if (v == "http_danmaku_compare" || v == "danmaku_compare") {
                lc->mode = Mode::kHttpDanmakuCompare;
            } else if (v == "http_history_compare" || v == "http_compare") {
                lc->mode = Mode::kHttpHistoryCompare;
            } else if (v == "http_history_kv_seq_vs_time_compare" ||
                       v == "history_seq_vs_time") {
                lc->mode = Mode::kHttpHistoryKvSeqVsTimeCompare;
            } else if (v == "biz_flow" || v == "biz") {
                lc->mode = Mode::kBizFlow;
            } else {
                std::cerr << "未知 mode: " << v
                          << "，支持: ws_send/ws, http_history/http, http_danmaku_list/danmaku, http_danmaku_compare/danmaku_compare, http_history_compare/http_compare, http_history_kv_seq_vs_time_compare/history_seq_vs_time, biz_flow/biz\n";
                return false;
            }
        } else if (arg == "--connections") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->connections)) return false;
        } else if (arg == "--io-threads") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->io_threads)) return false;
        } else if (arg == "--messages-per-conn") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->messages_per_conn)) {
                return false;
            }
        } else if (arg == "--interval-ms") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->send_interval_ms)) {
                return false;
            }
        } else if (arg == "--history-session-id") {
            std::string v;
            if (!next_val(&v)) return false;
            lc->history_session_id = v;
        } else if (arg == "--history-token") {
            std::string v;
            if (!next_val(&v)) return false;
            lc->history_token = v;
        } else if (arg == "--history-anchor-mode") {
            std::string v;
            if (!next_val(&v)) return false;
            if (v != "seq" && v != "time") return false;
            lc->history_anchor_mode = v;
        } else if (arg == "--history-anchor-ts-ms") {
            std::string v;
            if (!next_val(&v) || !ParseLongLong(v, &lc->history_anchor_ts_ms)) {
                return false;
            }
        } else if (arg == "--history-anchor-seq-exclusive") {
            std::string v;
            if (!next_val(&v) ||
                !ParseLongLong(v, &lc->history_anchor_seq_exclusive)) {
                return false;
            }
        } else if (arg == "--history-anchor") {
            std::string v;
            if (!next_val(&v) || !ParseLongLong(v, &lc->history_anchor_seq)) {
                return false;
            }
        } else if (arg == "--history-limit") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->history_limit)) return false;
        } else if (arg == "--history-pages") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->history_pages)) return false;
        } else if (arg == "--danmaku-video-id") {
            std::string v;
            if (!next_val(&v)) return false;
            lc->danmaku_video_id = v;
        } else if (arg == "--danmaku-token") {
            std::string v;
            if (!next_val(&v)) return false;
            lc->danmaku_token = v;
        } else if (arg == "--danmaku-hot-video-ids") {
            std::string v;
            if (!next_val(&v) || !parse_csv_strings(v, &lc->danmaku_hot_video_ids)) {
                return false;
            }
        } else if (arg == "--danmaku-cold-video-ids") {
            std::string v;
            if (!next_val(&v) || !parse_csv_strings(v, &lc->danmaku_cold_video_ids)) {
                return false;
            }
        } else if (arg == "--danmaku-hot-weight") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->danmaku_hot_weight)) return false;
        } else if (arg == "--danmaku-cold-weight") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->danmaku_cold_weight)) return false;
        } else if (arg == "--danmaku-from-ms") {
            std::string v;
            if (!next_val(&v) || !ParseLongLong(v, &lc->danmaku_from_ms)) {
                return false;
            }
        } else if (arg == "--danmaku-to-ms") {
            std::string v;
            if (!next_val(&v) || !ParseLongLong(v, &lc->danmaku_to_ms)) {
                return false;
            }
        } else if (arg == "--danmaku-limit") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->danmaku_limit)) return false;
        } else if (arg == "--danmaku-window-mode") {
            std::string v;
            if (!next_val(&v)) return false;
            if (v != "fixed" && v != "random_drag") return false;
            lc->danmaku_window_mode = v;
        } else if (arg == "--danmaku-window-ms") {
            std::string v;
            if (!next_val(&v) || !ParseLongLong(v, &lc->danmaku_window_ms)) return false;
        } else if (arg == "--danmaku-hot") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->danmaku_hot)) return false;
            if (lc->danmaku_hot != -1 && lc->danmaku_hot != 0 && lc->danmaku_hot != 1) return false;
        } else if (arg == "--logic-host-kv") {
            std::string v;
            if (!next_val(&v)) return false;
            lc->logic_host_kv = v;
        } else if (arg == "--logic-port-kv") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->logic_port_kv)) return false;
        } else if (arg == "--logic-host-mysql") {
            std::string v;
            if (!next_val(&v)) return false;
            lc->logic_host_mysql = v;
        } else if (arg == "--logic-port-mysql") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->logic_port_mysql)) return false;
        } else if (arg == "--latency-sample-rate") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->latency_sample_rate)) {
                return false;
            }
        } else if (arg == "--debug-print-body") {
            std::string v;
            if (!next_val(&v) || !ParseInt(v, &lc->debug_print_body)) {
                return false;
            }
        } else {
            std::string inline_val;
            if (parse_inline_arg("--history-anchor-mode=", &inline_val)) {
                if (inline_val != "seq" && inline_val != "time") return false;
                lc->history_anchor_mode = inline_val;
            } else if (parse_inline_arg("--history-token=", &inline_val)) {
                lc->history_token = inline_val;
            } else if (parse_inline_arg("--history-anchor-ts-ms=", &inline_val)) {
                if (!ParseLongLong(inline_val, &lc->history_anchor_ts_ms)) return false;
            } else if (parse_inline_arg("--history-anchor-seq-exclusive=", &inline_val)) {
                if (!ParseLongLong(inline_val, &lc->history_anchor_seq_exclusive)) {
                    return false;
                }
            } else if (parse_inline_arg("--history-pages=", &inline_val)) {
                if (!ParseInt(inline_val, &lc->history_pages)) return false;
            } else if (parse_inline_arg("--danmaku-window-mode=", &inline_val)) {
                if (inline_val != "fixed" && inline_val != "random_drag") return false;
                lc->danmaku_window_mode = inline_val;
            } else if (parse_inline_arg("--danmaku-window-ms=", &inline_val)) {
                if (!ParseLongLong(inline_val, &lc->danmaku_window_ms)) return false;
            } else if (parse_inline_arg("--danmaku-hot=", &inline_val)) {
                if (!ParseInt(inline_val, &lc->danmaku_hot)) return false;
                if (lc->danmaku_hot != -1 && lc->danmaku_hot != 0 && lc->danmaku_hot != 1) return false;
            } else if (parse_inline_arg("--danmaku-token=", &inline_val)) {
                lc->danmaku_token = inline_val;
            } else if (parse_inline_arg("--danmaku-hot-video-ids=", &inline_val)) {
                if (!parse_csv_strings(inline_val, &lc->danmaku_hot_video_ids)) return false;
            } else if (parse_inline_arg("--danmaku-cold-video-ids=", &inline_val)) {
                if (!parse_csv_strings(inline_val, &lc->danmaku_cold_video_ids)) return false;
            } else if (parse_inline_arg("--danmaku-hot-weight=", &inline_val)) {
                if (!ParseInt(inline_val, &lc->danmaku_hot_weight)) return false;
            } else if (parse_inline_arg("--danmaku-cold-weight=", &inline_val)) {
                if (!ParseInt(inline_val, &lc->danmaku_cold_weight)) return false;
            } else if (parse_inline_arg("--latency-percentiles=", &inline_val)) {
                if (!parse_percentiles(inline_val, &lc->latency_percentiles)) {
                    return false;
                }
            } else if (parse_inline_arg("--debug-print-body=", &inline_val)) {
                if (!ParseInt(inline_val, &lc->debug_print_body)) return false;
            }
        }
    }

    if (lc->history_pages <= 0) {
        lc->history_pages = 1;
    }
    if (lc->history_anchor_mode.empty()) {
        lc->history_anchor_mode = "seq";
    }
    if (lc->history_anchor_mode != "seq" && lc->history_anchor_mode != "time") {
        return false;
    }
    if (lc->latency_percentiles.empty()) {
        lc->latency_percentiles = {99};
    }
    if (lc->danmaku_window_mode.empty()) {
        lc->danmaku_window_mode = "fixed";
    }
    if (lc->danmaku_window_mode != "fixed" && lc->danmaku_window_mode != "random_drag") {
        return false;
    }
    return true;
}

/// @brief 打印压测工具使用方法，涵盖模式与常用参数。
void PrintLoadUsage(const char* prog) {
    std::cout
        << "用法: " << prog
        << " [功能客户端参数...] [压测参数...]\n"
        << "常用压测参数:\n"
        << "  --mode ws_send       WebSocket 发消息压测 (默认)\n"
        << "  --mode http_history  HTTP /api/session/history 压测\n"
        << "  --mode http_danmaku_list  HTTP /api/danmaku/list 吞吐压测\n"
        << "  --mode http_danmaku_compare  双端点对比 /api/danmaku/list\n"
        << "  --mode http_history_compare  双端点对比 /api/session/history\n"
        << "  --mode http_history_kv_seq_vs_time_compare  单端点 seq/time 对比 /api/session/history\n"
        << "  --mode biz_flow      注册/登录/创建聊天室 业务流程压测\n"
        << "  --connections N          总连接数 (默认 10；仅 ws_send/biz_flow 使用，HTTP 模式不作为实际并发)\n"
        << "  --io-threads M          工作线程数 (默认 4)\n"
        << "  --messages-per-conn K   每连接执行次数 (默认 100)\n"
        << "  --interval-ms T         每条消息间隔 ms (默认 10)\n"
        << "\nHTTP 历史压测附加参数 (mode=http_history/http):\n"
        << "  --history-session-id SID  会话 ID，例如 s_1_2 或 r_1001\n"
        << "  --history-token TOKEN      历史接口鉴权 token（推荐必填）\n"
        << "  --history-anchor-mode seq|time  锚点模式（默认 seq）\n"
        << "  --history-anchor N        anchor_seq，默认 0\n"
        << "  --history-anchor-ts-ms N  时间锚点毫秒（默认 0）\n"
        << "  --history-anchor-seq-exclusive N  同毫秒序号排他锚点（默认 0）\n"
        << "  --history-limit N         每次拉取条数，默认 20\n"
        << "  --history-pages N         连续翻页次数（默认 1）\n"
        << "\nHTTP 弹幕查询压测附加参数 (mode=http_danmaku_list/danmaku):\n"
        << "  --danmaku-video-id VID    视频 ID（必填）\n"
        << "  --danmaku-token TOKEN     直传 token（设置后不再依赖 /api/login）\n"
        << "  --danmaku-hot-video-ids L 热点视频列表，逗号分隔（如 v1,v2）\n"
        << "  --danmaku-cold-video-ids L 冷点视频列表，逗号分隔\n"
        << "  --danmaku-hot-weight N    热桶权重（默认 80）\n"
        << "  --danmaku-cold-weight N   冷桶权重（默认 20）\n"
        << "  --danmaku-from-ms N       时间下界（默认 0，表示无下界）\n"
        << "  --danmaku-to-ms N         时间上界（默认 0，表示无上界）\n"
        << "  --danmaku-window-mode M   fixed|random_drag（默认 fixed）\n"
        << "  --danmaku-window-ms N     random_drag 窗口大小 ms（默认用 to-from 或 1000）\n"
        << "  --danmaku-hot -1|0|1      -1不控制，0非热点，1热点\n"
        << "  --danmaku-limit N         每次拉取条数，默认 200\n"
        << "  --logic-host-kv HOST      compare 模式 KV 端 logic host\n"
        << "  --logic-port-kv PORT      compare 模式 KV 端 logic port\n"
        << "  --logic-host-mysql HOST   compare 模式 MySQL 端 logic host\n"
        << "  --logic-port-mysql PORT   compare 模式 MySQL 端 logic port\n"
        << "  --latency-sample-rate N   延迟采样率，0=关闭，>0 每 N 次采样\n"
        << "  --latency-percentiles P   延迟分位点列表，逗号分隔（如 50,95,99）\n"
        << "  --debug-print-body 0|1    打印 history 请求体（默认 0）\n"
        << "\n通用网络参数（由基础参数解析复用）:\n"
        << "  --logic-host HOST         目标 logic host\n"
        << "  --logic-port PORT         目标 logic port\n"
        << "\n说明:\n"
        << "  ws_send:  多线程 + 多连接，通过 WebSocket 连 comet 循环发消息。\n"
        << "  http_history:  多线程循环 POST /api/session/history，压测历史拉取能力。\n"
        << "  http_danmaku_list:  固定并发(io_threads) + 每线程固定请求次数(messages_per_conn)循环 POST /api/danmaku/list。\n"
        << "  http_danmaku_compare:  同时请求 KV/MySQL 两个 logic 端点并比较 timeline 序列 fingerprint。\n"
        << "  http_history_compare:  同时请求 KV/MySQL 两个 logic 端点并比较返回 fingerprint。\n"
        << "  http_history_kv_seq_vs_time_compare:  同一 logic 端点分别走 seq/time body，对比读路径延迟与一致性。\n"
        << "  biz_flow:  每个连接作为一个虚拟用户，按“注册→登录→建聊天室→加入”流程反复执行。\n";
}

struct Counter {
    std::atomic<long long> sent{0};
    std::atomic<long long> failed{0};
};

/// @brief 发送简单 HTTP POST JSON 请求，读取并解析 JSON 响应体。
bool HttpPostJsonRaw(const Config& cfg,
                     const std::string& path,
                     const nlohmann::json& body_json,
                     nlohmann::json* out_json,
                     LatencySampler* latency_sampler = nullptr) {
    HttpLatencyScope latency_scope(latency_sampler);

    int fd = ConnectTcp(cfg.logic_host, cfg.logic_port);
    if (fd < 0) return false;

    std::string body = body_json.dump();

    std::ostringstream oss;
    oss << "POST " << path << " HTTP/1.1\r\n";
    oss << "Host: " << cfg.logic_host << ":" << cfg.logic_port << "\r\n";
    oss << "Content-Type: application/json\r\n";
    oss << "Connection: close\r\n";
    oss << "Content-Length: " << body.size() << "\r\n";
    oss << "\r\n";
    oss << body;

    std::string req = oss.str();
    ssize_t sent = send(fd, req.data(), req.size(), 0);
    if (sent != static_cast<ssize_t>(req.size())) {
        std::cerr << "发送 HTTP 请求失败, path=" << path << "\n";
        close(fd);
        return false;
    }

    std::string header;
    char buf[1024];
    while (header.find("\r\n\r\n") == std::string::npos) {
        ssize_t r = recv(fd, buf, sizeof(buf), 0);
        if (r <= 0) {
            std::cerr << "读取 HTTP 响应头失败, path=" << path << "\n";
            close(fd);
            return false;
        }
        header.append(buf, buf + r);
        if (header.size() > 64 * 1024) {
            std::cerr << "HTTP 头过大, path=" << path << "\n";
            close(fd);
            return false;
        }
    }
    auto pos = header.find("\r\n\r\n");
    std::string header_part = header.substr(0, pos + 4);
    std::string body_part = header.substr(pos + 4);

    // 解析 Content-Length
    size_t content_length = 0;
    {
        std::string key = "Content-Length:";
        auto p = header_part.find(key);
        if (p != std::string::npos) {
            p += key.size();
            while (p < header_part.size() &&
                   (header_part[p] == ' ' || header_part[p] == '\t')) {
                ++p;
            }
            size_t end = p;
            while (end < header_part.size() &&
                   std::isdigit(static_cast<unsigned char>(header_part[end]))) {
                ++end;
            }
            if (end > p) {
                content_length = std::stoul(header_part.substr(p, end - p));
            }
        }
    }

    std::string full_body = body_part;
    while (full_body.size() < content_length) {
        ssize_t r = recv(fd, buf, sizeof(buf), 0);
        if (r <= 0) break;
        full_body.append(buf, buf + r);
    }
    close(fd);

    try {
        auto j = nlohmann::json::parse(full_body);
        if (out_json) {
            *out_json = std::move(j);
        }
        return true;
    } catch (const std::exception& e) {
        std::cerr << "解析 HTTP JSON 失败, path=" << path
                  << ", error=" << e.what() << "\n";
        return false;
    }
}

bool EnsureDanmakuHotState(const Config& cfg,
                           const LoadConfig& load_cfg,
                           const std::string& token,
                           const std::string& endpoint_tag,
                           bool* out_allow_kv) {
    if (out_allow_kv) *out_allow_kv = false;
    if (load_cfg.danmaku_hot < 0) {
        return true;
    }

    if (load_cfg.danmaku_hot == 1) {
        const int warmup_count = std::max(1, load_cfg.danmaku_hot_warmup_count);
        long long ok_count = 0;
        for (int i = 0; i < warmup_count; ++i) {
            nlohmann::json send_body;
            send_body["token"] = token;
            send_body["video_id"] = load_cfg.danmaku_video_id;
            send_body["timeline_ms"] = std::max(1LL, load_cfg.danmaku_from_ms + i);
            send_body["text"] = std::string("warmup_") + std::to_string(i);

            nlohmann::json send_resp;
            if (!HttpPostJsonRaw(cfg, "/api/danmaku/send", send_body, &send_resp)) {
                continue;
            }
            if (send_resp.value("code", -1) == 0) {
                ++ok_count;
            }
        }
        std::cerr << "[danmaku_hot] endpoint=" << endpoint_tag
                  << " mode=hot warmup_ok=" << ok_count
                  << " warmup_total=" << warmup_count << "\n";
    }

    nlohmann::json check_body;
    check_body["token"] = token;
    check_body["video_id"] = load_cfg.danmaku_video_id;
    check_body["from_ms"] = load_cfg.danmaku_from_ms;
    check_body["to_ms"] = load_cfg.danmaku_to_ms;
    check_body["limit"] = 1;

    nlohmann::json check_resp;
    if (!HttpPostJsonRaw(cfg, "/api/danmaku/list", check_body, &check_resp)) {
        std::cerr << "[danmaku_hot] endpoint=" << endpoint_tag
                  << " probe failed\n";
        return false;
    }
    if (check_resp.value("code", -1) != 0) {
        std::cerr << "[danmaku_hot] endpoint=" << endpoint_tag
                  << " probe code=" << check_resp.value("code", -1) << "\n";
        return false;
    }

    bool allow_kv = false;
    bool kv_hit = false;
    std::string read_path;
    if (!ExtractDanmakuReadPath(check_resp, &allow_kv, &kv_hit, &read_path)) {
        std::cerr << "[danmaku_hot] endpoint=" << endpoint_tag
                  << " probe response has no read_path metadata\n";
        return false;
    }
    if (out_allow_kv) {
        *out_allow_kv = allow_kv;
    }

    if (load_cfg.danmaku_hot == 1 && !allow_kv) {
        std::cerr << "[danmaku_hot] endpoint=" << endpoint_tag
                  << " expect hot(allow_kv=true) but got false\n";
        return false;
    }
    if (load_cfg.danmaku_hot == 0 && allow_kv) {
        std::cerr << "[danmaku_hot] endpoint=" << endpoint_tag
                  << " expect cold(allow_kv=false) but got true\n";
        return false;
    }

    std::cerr << "[danmaku_hot] endpoint=" << endpoint_tag
              << " allow_kv=" << (allow_kv ? 1 : 0)
              << " kv_hit=" << (kv_hit ? 1 : 0)
              << " read_path=" << read_path << "\n";
    return true;
}

/// @brief WebSocket 消息发送压测，多线程建立连接并循环发包。
void RunWsSend(const Config& base_cfg,
               const LoadConfig& load_cfg,
               Counter* counter) {
    if (!counter) return;

    auto worker_fn = [&](int idx_begin, int idx_end) {
        for (int i = idx_begin; i < idx_end; ++i) {
            long long user_id = 0;
            std::string token;
            if (!HttpPostLogin(base_cfg, &user_id, &token)) {
                std::cerr << "[ws_send] 登录失败，跳过一个连接\n";
                counter->failed++;
                continue;
            }
            int fd = ConnectTcp(base_cfg.comet_host, base_cfg.comet_port);
            if (fd < 0) {
                counter->failed++;
                continue;
            }
            if (!WebSocketHandshake(fd,
                                    base_cfg.comet_host,
                                    base_cfg.comet_port,
                                    token)) {
                close(fd);
                counter->failed++;
                continue;
            }

            for (int m = 0; m < load_cfg.messages_per_conn; ++m) {
                nlohmann::json j;
                if (base_cfg.is_chatroom) {
                    j["type"] = "chatroom";
                    j["group_id"] = base_cfg.room_id;
                    j["content"] = {{"text", "hello from load_tester"}};
                } else {
                    j["type"] = "single_chat";
                    j["to_user_id"] = base_cfg.to_user_id;
                    j["content"] = {{"text", "hello from load_tester"}};
                }
                j["client_msg_id"] = std::to_string(user_id) + "-" +
                                     std::to_string(i) + "-" +
                                     std::to_string(m);
                std::string payload = j.dump();
                std::string frame = BuildClientWebSocketTextFrame(payload);
                ssize_t sent = send(fd, frame.data(), frame.size(), 0);
                if (sent != static_cast<ssize_t>(frame.size())) {
                    counter->failed++;
                    break;
                } else {
                    counter->sent++;
                }
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(load_cfg.send_interval_ms));
            }

            shutdown(fd, SHUT_WR);
            close(fd);
        }
    };

    int threads = std::max(1, load_cfg.io_threads);
    int per_thread = (load_cfg.connections + threads - 1) / threads;

    std::vector<std::thread> workers;
    int cur = 0;
    for (int t = 0; t < threads && cur < load_cfg.connections; ++t) {
        int begin = cur;
        int end = std::min(load_cfg.connections, begin + per_thread);
        cur = end;
        workers.emplace_back(worker_fn, begin, end);
    }

    for (auto& th : workers) {
        if (th.joinable()) th.join();
    }
}

/// @brief HTTP /api/session/history 压测，多线程循环调用。
void RunHttpHistory(const Config& base_cfg,
                    const LoadConfig& load_cfg,
                    Counter* counter,
                    LatencySampler* latency_sampler,
                    std::atomic<long long>* mismatch_count,
                    std::atomic<long long>* duplicate_count,
                    std::atomic<long long>* total_msgs_received) {
    if (!counter) return;
    if (load_cfg.history_session_id.empty()) {
        std::cerr << "mode=http_history 需要指定 --history-session-id\n";
        return;
    }

    auto worker_fn = [&](int idx_begin, int idx_end) {
        (void)idx_begin;
        (void)idx_end;
        samples_ms.clear();
        // 当前实现中，不区分具体连接索引，每个线程只关心循环次数
        for (int i = 0; i < load_cfg.messages_per_conn; ++i) {
            const long long req_seq = static_cast<long long>(i) + 1;
            const bool use_time_mode = (load_cfg.history_anchor_mode == "time");

            long long cur_anchor_seq = load_cfg.history_anchor_seq;
            long long cur_anchor_ts_ms = load_cfg.history_anchor_ts_ms;
            long long cur_anchor_seq_exclusive = load_cfg.history_anchor_seq_exclusive;
            const int pages = std::max(1, load_cfg.history_pages);

            std::unordered_set<long long> seen_seq_global;
            for (int page_idx = 0; page_idx < pages; ++page_idx) {
                nlohmann::json body = BuildHistoryRequestBody(load_cfg,
                                                              use_time_mode,
                                                              cur_anchor_seq,
                                                              cur_anchor_ts_ms,
                                                              cur_anchor_seq_exclusive);

                if (ShouldDebugPrintBody(load_cfg, req_seq)) {
                    std::cerr << "[http_history] req_seq=" << req_seq
                              << " page=" << (page_idx + 1)
                              << " body=" << body.dump() << "\n";
                }

                nlohmann::json resp;
                if (!HttpPostJsonRaw(base_cfg,
                                     "/api/session/history",
                                     body,
                                     &resp,
                                     latency_sampler)) {
                    counter->failed++;
                    if (mismatch_count) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    continue;
                }

                int code = resp.value("code", -1);
                if (code != 0) {
                    counter->failed++;
                    if (mismatch_count) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    continue;
                }

                counter->sent++;

                const nlohmann::json* msgs = nullptr;
                std::string reason;
                if (!ExtractHistoryMessagesArray(resp, &msgs, &reason) || msgs == nullptr) {
                    if (mismatch_count) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    continue;
                }

                if (total_msgs_received) {
                    total_msgs_received->fetch_add(static_cast<long long>(msgs->size()),
                                                  std::memory_order_relaxed);
                }

                std::unordered_set<long long> seen_seq_in_page;
                long long next_anchor_seq = 0;
                long long next_anchor_ts_ms = 0;
                long long next_anchor_seq_exclusive = 0;
                bool has_next_seq = false;
                bool has_next_ts = false;

                for (const auto& item : *msgs) {
                    long long seq = 0;
                    long long ts_ms = 0;
                    if (!ExtractHistorySeqTs(item, &seq, &ts_ms, &reason)) {
                        if (mismatch_count) {
                            mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        }
                        continue;
                    }

                    if (!seen_seq_in_page.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!seen_seq_global.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }

                    if (!has_next_seq || seq < next_anchor_seq) {
                        next_anchor_seq = seq;
                        has_next_seq = true;
                    }
                    if (!has_next_ts || ts_ms < next_anchor_ts_ms) {
                        next_anchor_ts_ms = ts_ms;
                        next_anchor_seq_exclusive = seq;
                        has_next_ts = true;
                    } else if (has_next_ts && ts_ms == next_anchor_ts_ms && seq < next_anchor_seq_exclusive) {
                        next_anchor_seq_exclusive = seq;
                    }
                }

                if (msgs->empty()) {
                    break;
                }

                if (use_time_mode) {
                    if (!has_next_ts) {
                        if (mismatch_count) {
                            mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        }
                        break;
                    }
                    cur_anchor_ts_ms = next_anchor_ts_ms;
                    cur_anchor_seq_exclusive = next_anchor_seq_exclusive;
                } else {
                    if (!has_next_seq) {
                        if (mismatch_count) {
                            mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        }
                        break;
                    }
                    cur_anchor_seq = next_anchor_seq;
                }
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(load_cfg.send_interval_ms));
        }
        if (latency_sampler && latency_sampler->Enabled()) {
            latency_sampler->FlushThreadSamples();
        }
    };

    int threads = std::max(1, load_cfg.io_threads);
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back(worker_fn, 0, 0);
    }
    for (auto& th : workers) {
        if (th.joinable()) th.join();
    }
}

/// @brief HTTP /api/danmaku/list 吞吐压测（固定并发线程 + 每线程固定请求次数）。
void RunHttpDanmakuList(const Config& base_cfg,
                        const LoadConfig& load_cfg,
                        Counter* counter,
                        LatencySampler* latency_sampler,
                        std::atomic<long long>* kv_read_total,
                        std::atomic<long long>* kv_hit_count,
                        std::atomic<long long>* allow_kv_count,
                        std::atomic<long long>* mysql_path_count) {
    if (!counter) return;
    if (load_cfg.danmaku_video_id.empty() &&
        load_cfg.danmaku_hot_video_ids.empty() &&
        load_cfg.danmaku_cold_video_ids.empty()) {
        std::cerr << "mode=http_danmaku_list 需要指定 --danmaku-video-id 或 --danmaku-hot-video-ids/--danmaku-cold-video-ids\n";
        return;
    }
    if (load_cfg.danmaku_limit <= 0) {
        std::cerr << "mode=http_danmaku_list 要求 --danmaku-limit > 0\n";
        return;
    }

    auto worker_fn = [&](int worker_idx) {
        (void)worker_idx;
        samples_ms.clear();

        long long user_id = 0;
        std::string token = load_cfg.danmaku_token;
        if (token.empty()) {
            if (!HttpPostLogin(base_cfg, &user_id, &token)) {
                std::cerr << "[http_danmaku_list] 登录失败，线程退出\n";
                counter->failed.fetch_add(load_cfg.messages_per_conn,
                                          std::memory_order_relaxed);
                if (latency_sampler && latency_sampler->Enabled()) {
                    latency_sampler->FlushThreadSamples();
                }
                return;
            }
        }

        bool allow_kv_probe = false;
        if (!EnsureDanmakuHotState(base_cfg,
                                   load_cfg,
                                   token,
                                   "single",
                                   &allow_kv_probe)) {
            counter->failed.fetch_add(load_cfg.messages_per_conn,
                                      std::memory_order_relaxed);
            if (latency_sampler && latency_sampler->Enabled()) {
                latency_sampler->FlushThreadSamples();
            }
            return;
        }

        for (int i = 0; i < load_cfg.messages_per_conn; ++i) {
            long long req_from_ms = 0;
            long long req_to_ms = 0;
            std::string req_video_id;
            if (!ResolveDanmakuWindow(load_cfg, &req_from_ms, &req_to_ms)) {
                counter->failed++;
                continue;
            }
            if (!ResolveDanmakuVideoId(load_cfg, &req_video_id)) {
                counter->failed++;
                continue;
            }

            nlohmann::json body;
            body["token"] = token;
            body["video_id"] = req_video_id;
            body["from_ms"] = req_from_ms;
            body["to_ms"] = req_to_ms;
            body["limit"] = load_cfg.danmaku_limit;

            nlohmann::json resp;
            if (!HttpPostJsonRaw(base_cfg,
                                 "/api/danmaku/list",
                                 body,
                                 &resp,
                                 latency_sampler)) {
                counter->failed++;
            } else {
                int code = resp.value("code", -1);
                if (code != 0) {
                    counter->failed++;
                } else {
                    std::string reason;
                    if (!ValidateDanmakuListResponse(resp,
                                                     load_cfg.danmaku_from_ms,
                                                     load_cfg.danmaku_to_ms,
                                                     load_cfg.danmaku_limit,
                                                     &reason)) {
                        counter->failed++;
                    } else {
                        counter->sent++;
                        bool allow_kv = false;
                        bool kv_hit = false;
                        std::string read_path;
                        if (ExtractDanmakuReadPath(resp, &allow_kv, &kv_hit, &read_path)) {
                            if (kv_read_total) {
                                kv_read_total->fetch_add(1, std::memory_order_relaxed);
                            }
                            if (allow_kv && allow_kv_count) {
                                allow_kv_count->fetch_add(1, std::memory_order_relaxed);
                            }

                            const bool hit = kv_hit || read_path == "kv";
                            if (hit && kv_hit_count) {
                                kv_hit_count->fetch_add(1, std::memory_order_relaxed);
                            }
                            if ((!hit || read_path == "mysql") && mysql_path_count) {
                                mysql_path_count->fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                    }
                }
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(load_cfg.send_interval_ms));
        }

        if (latency_sampler && latency_sampler->Enabled()) {
            latency_sampler->FlushThreadSamples();
        }
    };

    int threads = std::max(1, load_cfg.io_threads);
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back(worker_fn, t);
    }
    for (auto& th : workers) {
        if (th.joinable()) th.join();
    }
}

void RunHttpHistoryCompare(const Config& base_cfg,
                           const LoadConfig& load_cfg,
                           Counter* kv_counter,
                           Counter* mysql_counter,
                           LatencySampler* kv_latency_sampler,
                           LatencySampler* mysql_latency_sampler,
                           std::atomic<long long>* mismatch_count,
                           std::atomic<long long>* duplicate_count,
                           std::atomic<long long>* total_msgs_received) {
    if (!kv_counter || !mysql_counter || !mismatch_count) return;
    if (load_cfg.history_session_id.empty()) {
        std::cerr << "mode=http_history_compare 需要指定 --history-session-id\n";
        return;
    }
    if (load_cfg.logic_host_kv.empty() || load_cfg.logic_port_kv <= 0 ||
        load_cfg.logic_host_mysql.empty() || load_cfg.logic_port_mysql <= 0) {
        std::cerr << "mode=http_history_compare 需要指定 --logic-host-kv/--logic-port-kv/--logic-host-mysql/--logic-port-mysql\n";
        return;
    }

    Config kv_cfg = base_cfg;
    kv_cfg.logic_host = load_cfg.logic_host_kv;
    kv_cfg.logic_port = load_cfg.logic_port_kv;

    Config mysql_cfg = base_cfg;
    mysql_cfg.logic_host = load_cfg.logic_host_mysql;
    mysql_cfg.logic_port = load_cfg.logic_port_mysql;

    std::atomic<long long> compare_seq{0};

    auto worker_fn = [&]() {
        samples_ms.clear();
        for (int i = 0; i < load_cfg.messages_per_conn; ++i) {
            long long req_seq = compare_seq.fetch_add(1, std::memory_order_relaxed) + 1;

            const bool kv_use_time_mode = (load_cfg.history_anchor_mode == "time");
            const bool mysql_use_time_mode = false;
            long long kv_anchor_seq = load_cfg.history_anchor_seq;
            long long kv_anchor_ts_ms = load_cfg.history_anchor_ts_ms;
            long long kv_anchor_seq_exclusive = load_cfg.history_anchor_seq_exclusive;
            long long mysql_anchor_seq = load_cfg.history_anchor_seq;
            long long mysql_anchor_ts_ms = load_cfg.history_anchor_ts_ms;
            long long mysql_anchor_seq_exclusive = load_cfg.history_anchor_seq_exclusive;
            const int pages = std::max(1, load_cfg.history_pages);

            std::unordered_set<long long> seen_kv_global;
            std::unordered_set<long long> seen_mysql_global;

            for (int page_idx = 0; page_idx < pages; ++page_idx) {
                nlohmann::json kv_body = BuildHistoryRequestBody(load_cfg,
                                                                 kv_use_time_mode,
                                                                 kv_anchor_seq,
                                                                 kv_anchor_ts_ms,
                                                                 kv_anchor_seq_exclusive);
                nlohmann::json mysql_body = BuildHistoryRequestBody(load_cfg,
                                                                    mysql_use_time_mode,
                                                                    mysql_anchor_seq,
                                                                    mysql_anchor_ts_ms,
                                                                    mysql_anchor_seq_exclusive);

                if (ShouldDebugPrintBody(load_cfg, req_seq)) {
                    std::cerr << "[http_history_compare] req_seq=" << req_seq
                              << " page=" << (page_idx + 1)
                              << " kv_body=" << kv_body.dump()
                              << " mysql_body=" << mysql_body.dump() << "\n";
                }

                nlohmann::json kv_resp;
                bool kv_http_ok = HttpPostJsonRaw(kv_cfg,
                                                  "/api/session/history",
                                                  kv_body,
                                                  &kv_resp,
                                                  kv_latency_sampler);
                bool kv_ok = false;
                if (!kv_http_ok) {
                    kv_counter->failed++;
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                } else {
                    int code = kv_resp.value("code", -1);
                    if (code == 0) {
                        kv_counter->sent++;
                        kv_ok = true;
                    } else {
                        kv_counter->failed++;
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    }
                }

                nlohmann::json mysql_resp;
                bool mysql_http_ok = HttpPostJsonRaw(mysql_cfg,
                                                     "/api/session/history",
                                                     mysql_body,
                                                     &mysql_resp,
                                                     mysql_latency_sampler);
                bool mysql_ok = false;
                if (!mysql_http_ok) {
                    mysql_counter->failed++;
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                } else {
                    int code = mysql_resp.value("code", -1);
                    if (code == 0) {
                        mysql_counter->sent++;
                        mysql_ok = true;
                    } else {
                        mysql_counter->failed++;
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    }
                }

                if (!(kv_ok && mysql_ok)) {
                    continue;
                }

                unsigned long long kv_fp = 0;
                unsigned long long mysql_fp = 0;
                std::string kv_reason;
                std::string mysql_reason;
                bool kv_valid = ExtractHistoryFingerprint(
                    kv_resp, load_cfg.history_limit, &kv_fp, &kv_reason);
                bool mysql_valid = ExtractHistoryFingerprint(
                    mysql_resp, load_cfg.history_limit, &mysql_fp, &mysql_reason);

                if (!kv_valid || !mysql_valid || kv_fp != mysql_fp) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    if (load_cfg.latency_sample_rate > 0 &&
                        (req_seq % load_cfg.latency_sample_rate) == 0) {
                        std::cerr << "[history_compare] mismatch req_seq=" << req_seq
                                  << " page=" << (page_idx + 1)
                                  << " kv_valid=" << (kv_valid ? 1 : 0)
                                  << " mysql_valid=" << (mysql_valid ? 1 : 0)
                                  << " kv_fp=" << kv_fp
                                  << " mysql_fp=" << mysql_fp;
                        if (!kv_valid) {
                            std::cerr << " kv_reason=" << kv_reason;
                        }
                        if (!mysql_valid) {
                            std::cerr << " mysql_reason=" << mysql_reason;
                        }
                        std::cerr << "\n";
                    }
                }

                const nlohmann::json* kv_msgs = nullptr;
                const nlohmann::json* mysql_msgs = nullptr;
                std::string parse_reason;
                bool kv_arr_ok = ExtractHistoryMessagesArray(kv_resp, &kv_msgs, &parse_reason);
                if (!kv_arr_ok || kv_msgs == nullptr) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                }
                bool mysql_arr_ok = ExtractHistoryMessagesArray(mysql_resp, &mysql_msgs, &parse_reason);
                if (!mysql_arr_ok || mysql_msgs == nullptr) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                }
                if (!(kv_arr_ok && kv_msgs && mysql_arr_ok && mysql_msgs)) {
                    continue;
                }

                if (total_msgs_received) {
                    total_msgs_received->fetch_add(static_cast<long long>(kv_msgs->size()) +
                                                      static_cast<long long>(mysql_msgs->size()),
                                                  std::memory_order_relaxed);
                }

                long long kv_next_anchor_seq = 0;
                long long kv_next_anchor_ts_ms = 0;
                long long kv_next_anchor_seq_exclusive = 0;
                bool kv_has_next_seq = false;
                bool kv_has_next_ts = false;
                std::unordered_set<long long> seen_kv_page;
                for (const auto& item : *kv_msgs) {
                    long long seq = 0;
                    long long ts_ms = 0;
                    if (!ExtractHistorySeqTs(item, &seq, &ts_ms, &parse_reason)) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (!seen_kv_page.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!seen_kv_global.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!kv_has_next_seq || seq < kv_next_anchor_seq) {
                        kv_next_anchor_seq = seq;
                        kv_has_next_seq = true;
                    }
                    if (!kv_has_next_ts || ts_ms < kv_next_anchor_ts_ms) {
                        kv_next_anchor_ts_ms = ts_ms;
                        kv_next_anchor_seq_exclusive = seq;
                        kv_has_next_ts = true;
                    } else if (kv_has_next_ts && ts_ms == kv_next_anchor_ts_ms && seq < kv_next_anchor_seq_exclusive) {
                        kv_next_anchor_seq_exclusive = seq;
                    }
                }

                long long mysql_next_anchor_seq = 0;
                long long mysql_next_anchor_ts_ms = 0;
                long long mysql_next_anchor_seq_exclusive = 0;
                bool mysql_has_next_seq = false;
                bool mysql_has_next_ts = false;
                std::unordered_set<long long> seen_mysql_page;
                for (const auto& item : *mysql_msgs) {
                    long long seq = 0;
                    long long ts_ms = 0;
                    if (!ExtractHistorySeqTs(item, &seq, &ts_ms, &parse_reason)) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (!seen_mysql_page.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!seen_mysql_global.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!mysql_has_next_seq || seq < mysql_next_anchor_seq) {
                        mysql_next_anchor_seq = seq;
                        mysql_has_next_seq = true;
                    }
                    if (!mysql_has_next_ts || ts_ms < mysql_next_anchor_ts_ms) {
                        mysql_next_anchor_ts_ms = ts_ms;
                        mysql_next_anchor_seq_exclusive = seq;
                        mysql_has_next_ts = true;
                    } else if (mysql_has_next_ts && ts_ms == mysql_next_anchor_ts_ms && seq < mysql_next_anchor_seq_exclusive) {
                        mysql_next_anchor_seq_exclusive = seq;
                    }
                }

                if (kv_msgs->empty() && mysql_msgs->empty()) {
                    break;
                }

                if (kv_use_time_mode) {
                    if (!kv_has_next_ts) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        break;
                    }
                    kv_anchor_ts_ms = kv_next_anchor_ts_ms;
                    kv_anchor_seq_exclusive = kv_next_anchor_seq_exclusive;
                } else {
                    if (!kv_has_next_seq) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        break;
                    }
                    kv_anchor_seq = kv_next_anchor_seq;
                }

                if (mysql_use_time_mode) {
                    if (!mysql_has_next_ts) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        break;
                    }
                    mysql_anchor_ts_ms = mysql_next_anchor_ts_ms;
                    mysql_anchor_seq_exclusive = mysql_next_anchor_seq_exclusive;
                } else {
                    if (!mysql_has_next_seq) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        break;
                    }
                    mysql_anchor_seq = mysql_next_anchor_seq;
                }
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(load_cfg.send_interval_ms));
        }

        if (kv_latency_sampler && kv_latency_sampler->Enabled()) {
            kv_latency_sampler->FlushThreadSamples();
        }
        if (mysql_latency_sampler && mysql_latency_sampler->Enabled()) {
            mysql_latency_sampler->FlushThreadSamples();
        }
    };

    int threads = std::max(1, load_cfg.io_threads);
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back(worker_fn);
    }
    for (auto& th : workers) {
        if (th.joinable()) th.join();
    }
}

void RunHttpHistorySeqVsTimeCompare(const Config& base_cfg,
                                    const LoadConfig& load_cfg,
                                    Counter* seq_counter,
                                    Counter* time_counter,
                                    LatencySampler* seq_latency_sampler,
                                    LatencySampler* time_latency_sampler,
                                    std::atomic<long long>* mismatch_count,
                                    std::atomic<long long>* duplicate_count,
                                    std::atomic<long long>* total_msgs_received) {
    if (!seq_counter || !time_counter || !mismatch_count) return;
    if (load_cfg.history_session_id.empty()) {
        std::cerr << "mode=http_history_kv_seq_vs_time_compare 需要指定 --history-session-id\n";
        return;
    }

    std::atomic<long long> compare_seq{0};

    auto worker_fn = [&]() {
        samples_ms.clear();
        for (int i = 0; i < load_cfg.messages_per_conn; ++i) {
            long long req_seq = compare_seq.fetch_add(1, std::memory_order_relaxed) + 1;

            long long seq_anchor_seq = load_cfg.history_anchor_seq;
            long long time_anchor_ts_ms = load_cfg.history_anchor_ts_ms;
            long long time_anchor_seq_exclusive = load_cfg.history_anchor_seq_exclusive;
            const int pages = std::max(1, load_cfg.history_pages);

            std::unordered_set<long long> seen_seq_global;
            std::unordered_set<long long> seen_time_global;

            for (int page_idx = 0; page_idx < pages; ++page_idx) {
                nlohmann::json seq_body = BuildHistoryRequestBody(load_cfg,
                                                                  false,
                                                                  seq_anchor_seq,
                                                                  0,
                                                                  0);
                nlohmann::json time_body = BuildHistoryRequestBody(load_cfg,
                                                                   true,
                                                                   0,
                                                                   time_anchor_ts_ms,
                                                                   time_anchor_seq_exclusive);

                if (ShouldDebugPrintBody(load_cfg, req_seq)) {
                    std::cerr << "[http_history_kv_seq_vs_time_compare] req_seq=" << req_seq
                              << " page=" << (page_idx + 1)
                              << " seq_body=" << seq_body.dump()
                              << " time_body=" << time_body.dump() << "\n";
                }

                nlohmann::json seq_resp;
                bool seq_http_ok = HttpPostJsonRaw(base_cfg,
                                                   "/api/session/history",
                                                   seq_body,
                                                   &seq_resp,
                                                   seq_latency_sampler);
                bool seq_ok = false;
                if (!seq_http_ok) {
                    seq_counter->failed++;
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                } else {
                    int code = seq_resp.value("code", -1);
                    if (code == 0) {
                        seq_counter->sent++;
                        seq_ok = true;
                    } else {
                        seq_counter->failed++;
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    }
                }

                nlohmann::json time_resp;
                bool time_http_ok = HttpPostJsonRaw(base_cfg,
                                                    "/api/session/history",
                                                    time_body,
                                                    &time_resp,
                                                    time_latency_sampler);
                bool time_ok = false;
                if (!time_http_ok) {
                    time_counter->failed++;
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                } else {
                    int code = time_resp.value("code", -1);
                    if (code == 0) {
                        time_counter->sent++;
                        time_ok = true;
                    } else {
                        time_counter->failed++;
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    }
                }

                if (!(seq_ok && time_ok)) {
                    continue;
                }

                unsigned long long seq_fp = 0;
                unsigned long long time_fp = 0;
                std::string seq_reason;
                std::string time_reason;
                bool seq_valid = ExtractHistoryFingerprint(
                    seq_resp, load_cfg.history_limit, &seq_fp, &seq_reason);
                bool time_valid = ExtractHistoryFingerprint(
                    time_resp, load_cfg.history_limit, &time_fp, &time_reason);

                if (!seq_valid || !time_valid || seq_fp != time_fp) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    if (load_cfg.latency_sample_rate > 0 &&
                        (req_seq % load_cfg.latency_sample_rate) == 0) {
                        std::cerr << "[history_seq_vs_time] mismatch req_seq=" << req_seq
                                  << " page=" << (page_idx + 1)
                                  << " seq_valid=" << (seq_valid ? 1 : 0)
                                  << " time_valid=" << (time_valid ? 1 : 0)
                                  << " seq_fp=" << seq_fp
                                  << " time_fp=" << time_fp;
                        if (!seq_valid) {
                            std::cerr << " seq_reason=" << seq_reason;
                        }
                        if (!time_valid) {
                            std::cerr << " time_reason=" << time_reason;
                        }
                        std::cerr << "\n";
                    }
                }

                const nlohmann::json* seq_msgs = nullptr;
                const nlohmann::json* time_msgs = nullptr;
                std::string parse_reason;
                bool seq_arr_ok = ExtractHistoryMessagesArray(seq_resp, &seq_msgs, &parse_reason);
                if (!seq_arr_ok || seq_msgs == nullptr) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                }
                bool time_arr_ok = ExtractHistoryMessagesArray(time_resp, &time_msgs, &parse_reason);
                if (!time_arr_ok || time_msgs == nullptr) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                }
                if (!(seq_arr_ok && seq_msgs && time_arr_ok && time_msgs)) {
                    continue;
                }

                if (total_msgs_received) {
                    total_msgs_received->fetch_add(static_cast<long long>(seq_msgs->size()) +
                                                      static_cast<long long>(time_msgs->size()),
                                                  std::memory_order_relaxed);
                }

                long long next_seq_anchor = 0;
                bool has_next_seq_anchor = false;
                std::unordered_set<long long> seen_seq_page;
                for (const auto& item : *seq_msgs) {
                    long long seq = 0;
                    long long ts_ms = 0;
                    if (!ExtractHistorySeqTs(item, &seq, &ts_ms, &parse_reason)) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (!seen_seq_page.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!seen_seq_global.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!has_next_seq_anchor || seq < next_seq_anchor) {
                        next_seq_anchor = seq;
                        has_next_seq_anchor = true;
                    }
                }

                long long next_time_anchor_ts_ms = 0;
                long long next_time_anchor_seq_exclusive = 0;
                bool has_next_time_anchor = false;
                std::unordered_set<long long> seen_time_page;
                for (const auto& item : *time_msgs) {
                    long long seq = 0;
                    long long ts_ms = 0;
                    if (!ExtractHistorySeqTs(item, &seq, &ts_ms, &parse_reason)) {
                        mismatch_count->fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (!seen_time_page.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }
                    if (!seen_time_global.insert(seq).second && duplicate_count) {
                        duplicate_count->fetch_add(1, std::memory_order_relaxed);
                    }

                    if (!has_next_time_anchor || ts_ms < next_time_anchor_ts_ms) {
                        next_time_anchor_ts_ms = ts_ms;
                        next_time_anchor_seq_exclusive = seq;
                        has_next_time_anchor = true;
                    } else if (has_next_time_anchor && ts_ms == next_time_anchor_ts_ms &&
                               seq < next_time_anchor_seq_exclusive) {
                        next_time_anchor_seq_exclusive = seq;
                    }
                }

                if (seq_msgs->empty() && time_msgs->empty()) {
                    break;
                }

                if (!has_next_seq_anchor) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    break;
                }
                seq_anchor_seq = next_seq_anchor;

                if (!has_next_time_anchor) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    break;
                }
                time_anchor_ts_ms = next_time_anchor_ts_ms;
                time_anchor_seq_exclusive = next_time_anchor_seq_exclusive;
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(load_cfg.send_interval_ms));
        }

        if (seq_latency_sampler && seq_latency_sampler->Enabled()) {
            seq_latency_sampler->FlushThreadSamples();
        }
        if (time_latency_sampler && time_latency_sampler->Enabled()) {
            time_latency_sampler->FlushThreadSamples();
        }
    };

    int threads = std::max(1, load_cfg.io_threads);
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back(worker_fn);
    }
    for (auto& th : workers) {
        if (th.joinable()) th.join();
    }
}

void RunHttpDanmakuCompare(const Config& base_cfg,
                           const LoadConfig& load_cfg,
                           Counter* kv_counter,
                           Counter* mysql_counter,
                           LatencySampler* kv_latency_sampler,
                           LatencySampler* mysql_latency_sampler,
                           std::atomic<long long>* mismatch_count,
                           std::atomic<long long>* kv_read_total,
                           std::atomic<long long>* kv_hit_count,
                           std::atomic<long long>* mysql_read_total,
                           std::atomic<long long>* mysql_hit_count) {
    if (!kv_counter || !mysql_counter || !mismatch_count) return;
    if (load_cfg.danmaku_video_id.empty()) {
        std::cerr << "mode=http_danmaku_compare 需要指定 --danmaku-video-id\n";
        return;
    }
    if (load_cfg.danmaku_limit <= 0) {
        std::cerr << "mode=http_danmaku_compare 要求 --danmaku-limit > 0\n";
        return;
    }
    if (load_cfg.logic_host_kv.empty() || load_cfg.logic_port_kv <= 0 ||
        load_cfg.logic_host_mysql.empty() || load_cfg.logic_port_mysql <= 0) {
        std::cerr << "mode=http_danmaku_compare 需要指定 --logic-host-kv/--logic-port-kv/--logic-host-mysql/--logic-port-mysql\n";
        return;
    }

    Config kv_cfg = base_cfg;
    kv_cfg.logic_host = load_cfg.logic_host_kv;
    kv_cfg.logic_port = load_cfg.logic_port_kv;

    Config mysql_cfg = base_cfg;
    mysql_cfg.logic_host = load_cfg.logic_host_mysql;
    mysql_cfg.logic_port = load_cfg.logic_port_mysql;

    std::atomic<long long> compare_seq{0};

    auto worker_fn = [&]() {
        samples_ms.clear();

        long long kv_user_id = 0;
        long long mysql_user_id = 0;
        std::string kv_token;
        std::string mysql_token;
        bool kv_login_ok = HttpPostLogin(kv_cfg, &kv_user_id, &kv_token);
        bool mysql_login_ok = HttpPostLogin(mysql_cfg, &mysql_user_id, &mysql_token);
        if (!kv_login_ok || !mysql_login_ok) {
            kv_counter->failed.fetch_add(load_cfg.messages_per_conn,
                                         std::memory_order_relaxed);
            mysql_counter->failed.fetch_add(load_cfg.messages_per_conn,
                                            std::memory_order_relaxed);
            if (kv_latency_sampler && kv_latency_sampler->Enabled()) {
                kv_latency_sampler->FlushThreadSamples();
            }
            if (mysql_latency_sampler && mysql_latency_sampler->Enabled()) {
                mysql_latency_sampler->FlushThreadSamples();
            }
            return;
        }

        bool kv_allow_kv_probe = false;
        bool mysql_allow_kv_probe = false;
        if (!EnsureDanmakuHotState(kv_cfg,
                                   load_cfg,
                                   kv_token,
                                   "kv",
                                   &kv_allow_kv_probe) ||
            !EnsureDanmakuHotState(mysql_cfg,
                                   load_cfg,
                                   mysql_token,
                                   "mysql",
                                   &mysql_allow_kv_probe)) {
            kv_counter->failed.fetch_add(load_cfg.messages_per_conn,
                                         std::memory_order_relaxed);
            mysql_counter->failed.fetch_add(load_cfg.messages_per_conn,
                                            std::memory_order_relaxed);
            mismatch_count->fetch_add(load_cfg.messages_per_conn,
                                      std::memory_order_relaxed);
            if (kv_latency_sampler && kv_latency_sampler->Enabled()) {
                kv_latency_sampler->FlushThreadSamples();
            }
            if (mysql_latency_sampler && mysql_latency_sampler->Enabled()) {
                mysql_latency_sampler->FlushThreadSamples();
            }
            return;
        }

        for (int i = 0; i < load_cfg.messages_per_conn; ++i) {
            long long req_seq = compare_seq.fetch_add(1, std::memory_order_relaxed) + 1;

            long long req_from_ms = 0;
            long long req_to_ms = 0;
            if (!ResolveDanmakuWindow(load_cfg, &req_from_ms, &req_to_ms)) {
                kv_counter->failed++;
                mysql_counter->failed++;
                mismatch_count->fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            nlohmann::json kv_body;
            kv_body["token"] = kv_token;
            kv_body["video_id"] = load_cfg.danmaku_video_id;
            kv_body["from_ms"] = req_from_ms;
            kv_body["to_ms"] = req_to_ms;
            kv_body["limit"] = load_cfg.danmaku_limit;

            nlohmann::json mysql_body;
            mysql_body["token"] = mysql_token;
            mysql_body["video_id"] = load_cfg.danmaku_video_id;
            mysql_body["from_ms"] = req_from_ms;
            mysql_body["to_ms"] = req_to_ms;
            mysql_body["limit"] = load_cfg.danmaku_limit;

            if (ShouldDebugPrintBody(load_cfg, req_seq)) {
                std::cerr << "[http_danmaku_compare] req_seq=" << req_seq
                          << " kv_body=" << kv_body.dump()
                          << " mysql_body=" << mysql_body.dump() << "\n";
            }

            nlohmann::json kv_resp;
            bool kv_http_ok = HttpPostJsonRaw(kv_cfg,
                                              "/api/danmaku/list",
                                              kv_body,
                                              &kv_resp,
                                              kv_latency_sampler);
            bool kv_ok = false;
            if (!kv_http_ok) {
                kv_counter->failed++;
            } else {
                int code = kv_resp.value("code", -1);
                if (code == 0) {
                    std::string reason;
                    if (ValidateDanmakuListResponse(kv_resp,
                                                    req_from_ms,
                                                    req_to_ms,
                                                    load_cfg.danmaku_limit,
                                                    &reason)) {
                        kv_counter->sent++;
                        kv_ok = true;
                        bool allow_kv = false;
                        bool kv_hit = false;
                        std::string read_path;
                        if (ExtractDanmakuReadPath(kv_resp, &allow_kv, &kv_hit, &read_path)) {
                            if (kv_read_total) kv_read_total->fetch_add(1, std::memory_order_relaxed);
                            const bool hit = kv_hit || read_path == "kv";
                            if (hit && kv_hit_count) {
                                kv_hit_count->fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                    } else {
                        kv_counter->failed++;
                    }
                } else {
                    kv_counter->failed++;
                }
            }

            nlohmann::json mysql_resp;
            bool mysql_http_ok = HttpPostJsonRaw(mysql_cfg,
                                                 "/api/danmaku/list",
                                                 mysql_body,
                                                 &mysql_resp,
                                                 mysql_latency_sampler);
            bool mysql_ok = false;
            if (!mysql_http_ok) {
                mysql_counter->failed++;
            } else {
                int code = mysql_resp.value("code", -1);
                if (code == 0) {
                    std::string reason;
                    if (ValidateDanmakuListResponse(mysql_resp,
                                                    req_from_ms,
                                                    req_to_ms,
                                                    load_cfg.danmaku_limit,
                                                    &reason)) {
                        mysql_counter->sent++;
                        mysql_ok = true;
                        bool allow_kv = false;
                        bool kv_hit = false;
                        std::string read_path;
                        if (ExtractDanmakuReadPath(mysql_resp, &allow_kv, &kv_hit, &read_path)) {
                            if (mysql_read_total) mysql_read_total->fetch_add(1, std::memory_order_relaxed);
                            const bool hit = kv_hit || read_path == "kv";
                            if (hit && mysql_hit_count) {
                                mysql_hit_count->fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                    } else {
                        mysql_counter->failed++;
                    }
                } else {
                    mysql_counter->failed++;
                }
            }

            if (kv_ok && mysql_ok) {
                unsigned long long kv_fp = 0;
                unsigned long long mysql_fp = 0;
                long long kv_first = 0;
                long long kv_last = 0;
                long long mysql_first = 0;
                long long mysql_last = 0;
                int kv_count = 0;
                int mysql_count = 0;
                std::string kv_reason;
                std::string mysql_reason;

                bool kv_valid = ExtractDanmakuTimelineFingerprint(
                    kv_resp,
                    load_cfg.danmaku_limit,
                    &kv_fp,
                    &kv_first,
                    &kv_last,
                    &kv_count,
                    &kv_reason);
                bool mysql_valid = ExtractDanmakuTimelineFingerprint(
                    mysql_resp,
                    load_cfg.danmaku_limit,
                    &mysql_fp,
                    &mysql_first,
                    &mysql_last,
                    &mysql_count,
                    &mysql_reason);

                if (!kv_valid || !mysql_valid || kv_fp != mysql_fp) {
                    mismatch_count->fetch_add(1, std::memory_order_relaxed);
                    if (load_cfg.latency_sample_rate > 0 &&
                        (req_seq % load_cfg.latency_sample_rate) == 0) {
                        std::cerr << "[danmaku_compare] mismatch req_seq=" << req_seq
                                  << " kv_valid=" << (kv_valid ? 1 : 0)
                                  << " mysql_valid=" << (mysql_valid ? 1 : 0)
                                  << " kv_fp=" << kv_fp
                                  << " mysql_fp=" << mysql_fp
                                  << " kv_count=" << kv_count
                                  << " kv_first=" << kv_first
                                  << " kv_last=" << kv_last
                                  << " mysql_count=" << mysql_count
                                  << " mysql_first=" << mysql_first
                                  << " mysql_last=" << mysql_last;
                        if (!kv_valid) {
                            std::cerr << " kv_reason=" << kv_reason;
                        }
                        if (!mysql_valid) {
                            std::cerr << " mysql_reason=" << mysql_reason;
                        }
                        std::cerr << "\n";
                    }
                }
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(load_cfg.send_interval_ms));
        }

        if (kv_latency_sampler && kv_latency_sampler->Enabled()) {
            kv_latency_sampler->FlushThreadSamples();
        }
        if (mysql_latency_sampler && mysql_latency_sampler->Enabled()) {
            mysql_latency_sampler->FlushThreadSamples();
        }
    };

    int threads = std::max(1, load_cfg.io_threads);
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back(worker_fn);
    }
    for (auto& th : workers) {
        if (th.joinable()) th.join();
    }
}

/// @brief 业务流程压测：注册 -> 登录 -> 创建聊天室 -> 加入聊天室。
void RunBizFlow(const Config& base_cfg,
                const LoadConfig& load_cfg,
                Counter* counter,
                LatencySampler* latency_sampler) {
    if (!counter) return;
    if (base_cfg.account.empty() || base_cfg.password.empty()) {
        std::cerr << "mode=biz_flow 需要在 Config 中提供 account/password 作为前缀\n";
        return;
    }

    auto worker_fn = [&](int idx_begin, int idx_end) {
        samples_ms.clear();
        for (int i = idx_begin; i < idx_end; ++i) {
            for (int loop = 0; loop < load_cfg.messages_per_conn; ++loop) {
                // 为当前虚拟用户构造账号
                Config cfg = base_cfg;
                cfg.account = base_cfg.account + std::to_string(i);

                // 1) 注册
                nlohmann::json reg_body;
                reg_body["account"] = cfg.account;
                reg_body["password"] = cfg.password;
                reg_body["name"] = cfg.account;

                nlohmann::json reg_resp;
                if (!HttpPostJsonRaw(
                        cfg, "/api/register", reg_body, &reg_resp, latency_sampler)) {
                    counter->failed++;
                    continue;
                }
                int reg_code = reg_resp.value("code", -1);
                // 允许账号已存在（409）作为“成功跳过注册”
                if (reg_code != 0 && reg_code != 409) {
                    counter->failed++;
                    continue;
                }
                counter->sent++;  // 注册请求计入成功

                // 2) 登录
                long long user_id = 0;
                std::string token;
                if (!HttpPostLogin(cfg, &user_id, &token)) {
                    counter->failed++;
                    continue;
                }
                counter->sent++;  // 登录

                // 3) 创建聊天室
                nlohmann::json create_body;
                create_body["name"] = std::string("load_room_") + cfg.account;
                create_body["owner_id"] = user_id;

                nlohmann::json create_resp;
                if (!HttpPostJsonRaw(cfg,
                                     "/api/admin/chatroom/create",
                                     create_body,
                                     &create_resp,
                                     latency_sampler)) {
                    counter->failed++;
                    continue;
                }
                if (create_resp.value("code", -1) != 0) {
                    counter->failed++;
                    continue;
                }
                counter->sent++;  // 创建聊天室

                long long room_id = 0;
                try {
                    if (create_resp.contains("data")) {
                        // data 是一个 JSON 字符串
                        auto data_str = create_resp["data"].get<std::string>();
                        auto data_j = nlohmann::json::parse(data_str);
                        room_id = data_j.value("room_id", 0LL);
                    }
                } catch (const std::exception& e) {
                    std::cerr << "解析创建聊天室 data 失败: " << e.what() << "\n";
                    counter->failed++;
                    continue;
                }
                if (room_id <= 0) {
                    counter->failed++;
                    continue;
                }

                // 4) 加入聊天室
                nlohmann::json join_body;
                join_body["room_id"] = room_id;
                join_body["user_id"] = user_id;

                nlohmann::json join_resp;
                if (!HttpPostJsonRaw(cfg,
                                     "/api/chatroom/join",
                                     join_body,
                                     &join_resp,
                                     latency_sampler)) {
                    counter->failed++;
                    continue;
                }
                if (join_resp.value("code", -1) != 0) {
                    counter->failed++;
                    continue;
                }
                counter->sent++;  // 加入聊天室

                std::this_thread::sleep_for(
                    std::chrono::milliseconds(load_cfg.send_interval_ms));
            }
        }
        if (latency_sampler && latency_sampler->Enabled()) {
            latency_sampler->FlushThreadSamples();
        }
    };

    int threads = std::max(1, load_cfg.io_threads);
    int per_thread = (load_cfg.connections + threads - 1) / threads;

    std::vector<std::thread> workers;
    int cur = 0;
    for (int t = 0; t < threads && cur < load_cfg.connections; ++t) {
        int begin = cur;
        int end = std::min(load_cfg.connections, begin + per_thread);
        cur = end;
        workers.emplace_back(worker_fn, begin, end);
    }
    for (auto& th : workers) {
        if (th.joinable()) th.join();
    }
}

}  // namespace

/// @brief 程序入口：先解析通用参数，再根据模式选择压测函数。
int main(int argc, char* argv[]) {
    // 先用功能客户端的解析拿到基础 Config，再单独解析压测参数
    Config base_cfg;
    ParseArgs(argc, argv, &base_cfg);

    LoadConfig load_cfg;
    if (!ParseLoadArgs(argc, argv, &load_cfg)) {
        PrintLoadUsage(argv[0]);
        return 1;
    }

    const bool is_danmaku_mode =
        (load_cfg.mode == Mode::kHttpDanmakuList ||
         load_cfg.mode == Mode::kHttpDanmakuCompare);
    if (is_danmaku_mode && load_cfg.danmaku_hot == 0 && !load_cfg.danmaku_video_id.empty()) {
        const long long now_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count();
        load_cfg.danmaku_video_id = load_cfg.danmaku_video_id + "__cold_" + std::to_string(now_ms);
        std::cout << "[danmaku_hot] remap cold video_id=" << load_cfg.danmaku_video_id << "\n";
    }

    std::cout << "压测配置: connections=" << load_cfg.connections
              << " io_threads=" << load_cfg.io_threads
              << " messages_per_conn=" << load_cfg.messages_per_conn
              << " interval_ms=" << load_cfg.send_interval_ms
              << " latency_sample_rate=" << load_cfg.latency_sample_rate << "\n";

    std::ostringstream percentile_oss;
    for (std::size_t i = 0; i < load_cfg.latency_percentiles.size(); ++i) {
        if (i != 0) percentile_oss << ",";
        percentile_oss << load_cfg.latency_percentiles[i];
    }
    std::cout << "压测扩展配置: history_anchor_mode=" << load_cfg.history_anchor_mode
              << " history_anchor_ts_ms=" << load_cfg.history_anchor_ts_ms
              << " history_anchor_seq_exclusive=" << load_cfg.history_anchor_seq_exclusive
              << " history_pages=" << load_cfg.history_pages
              << " danmaku_window_mode=" << load_cfg.danmaku_window_mode
              << " danmaku_window_ms=" << load_cfg.danmaku_window_ms
              << " danmaku_hot=" << load_cfg.danmaku_hot
              << " latency_percentiles=" << percentile_oss.str()
              << " debug_print_body=" << load_cfg.debug_print_body << "\n";

    if (IsHttpLoopMode(load_cfg.mode)) {
        long long approx_total = static_cast<long long>(std::max(1, load_cfg.io_threads)) *
                                 static_cast<long long>(load_cfg.messages_per_conn);
        std::cout << "[HTTP mode hint] effective_concurrency="
                  << std::max(1, load_cfg.io_threads)
                  << "; total_requests~=" << approx_total << "\n";
    }

    auto start_ts = std::chrono::steady_clock::now();

    if (load_cfg.mode == Mode::kHttpHistoryCompare ||
        load_cfg.mode == Mode::kHttpHistoryKvSeqVsTimeCompare ||
        load_cfg.mode == Mode::kHttpDanmakuCompare) {
        Counter kv_counter;
        Counter mysql_counter;
        LatencySampler kv_latency_sampler;
        LatencySampler mysql_latency_sampler;
        kv_latency_sampler.sample_rate = load_cfg.latency_sample_rate;
        mysql_latency_sampler.sample_rate = load_cfg.latency_sample_rate;
        std::atomic<long long> mismatch_count{0};
        std::atomic<long long> duplicate_count{0};
        std::atomic<long long> total_msgs_received{0};
        std::atomic<long long> kv_read_total{0};
        std::atomic<long long> kv_hit_count{0};
        std::atomic<long long> mysql_read_total{0};
        std::atomic<long long> mysql_hit_count{0};

        if (load_cfg.mode == Mode::kHttpHistoryCompare) {
            RunHttpHistoryCompare(base_cfg,
                                  load_cfg,
                                  &kv_counter,
                                  &mysql_counter,
                                  &kv_latency_sampler,
                                  &mysql_latency_sampler,
                                  &mismatch_count,
                                  &duplicate_count,
                                  &total_msgs_received);
        } else if (load_cfg.mode == Mode::kHttpHistoryKvSeqVsTimeCompare) {
            RunHttpHistorySeqVsTimeCompare(base_cfg,
                                           load_cfg,
                                           &kv_counter,
                                           &mysql_counter,
                                           &kv_latency_sampler,
                                           &mysql_latency_sampler,
                                           &mismatch_count,
                                           &duplicate_count,
                                           &total_msgs_received);
        } else {
            RunHttpDanmakuCompare(base_cfg,
                                  load_cfg,
                                  &kv_counter,
                                  &mysql_counter,
                                  &kv_latency_sampler,
                                  &mysql_latency_sampler,
                                  &mismatch_count,
                                  &kv_read_total,
                                  &kv_hit_count,
                                  &mysql_read_total,
                                  &mysql_hit_count);
        }

        kv_latency_sampler.FlushThreadSamples();
        mysql_latency_sampler.FlushThreadSamples();

        auto end_ts = std::chrono::steady_clock::now();
        double sec =
            std::chrono::duration_cast<std::chrono::milliseconds>(end_ts - start_ts)
                .count() /
            1000.0;

        long long kv_sent = kv_counter.sent.load();
        long long kv_failed = kv_counter.failed.load();
        double kv_total_qps = CalcQpsByTotal(kv_sent, kv_failed, sec);
        double kv_ok_qps = CalcQpsBySuccess(kv_sent, sec);
        double kv_error_rate = CalcErrorRate(kv_sent, kv_failed);

        long long mysql_sent = mysql_counter.sent.load();
        long long mysql_failed = mysql_counter.failed.load();
        double mysql_total_qps = CalcQpsByTotal(mysql_sent, mysql_failed, sec);
        double mysql_ok_qps = CalcQpsBySuccess(mysql_sent, sec);
        double mysql_error_rate = CalcErrorRate(mysql_sent, mysql_failed);

        auto kv_samples = kv_latency_sampler.merged_samples_ms;
        std::sort(kv_samples.begin(), kv_samples.end());
        auto mysql_samples = mysql_latency_sampler.merged_samples_ms;
        std::sort(mysql_samples.begin(), mysql_samples.end());

        const bool is_seq_time_compare =
            (load_cfg.mode == Mode::kHttpHistoryKvSeqVsTimeCompare);
        const char* left_label = is_seq_time_compare ? "SEQ" : "KV";
        const char* right_label = is_seq_time_compare ? "TIME" : "MySQL";

        std::cout << left_label << ": sent=" << kv_sent << " failed=" << kv_failed
                  << " ok_qps=" << kv_ok_qps
                  << " total_qps=" << kv_total_qps
                  << " qps=" << kv_total_qps << "\n";
        std::cout << left_label << ": latency_samples=" << kv_samples.size()
                  << " p50_ms=" << Percentile(kv_samples, 50)
                  << " p95_ms=" << Percentile(kv_samples, 95)
                  << " p99_ms=" << Percentile(kv_samples, 99)
                  << " max_ms=" << (kv_samples.empty() ? 0 : kv_samples.back())
                  << "\n";

        std::cout << right_label << ": sent=" << mysql_sent << " failed=" << mysql_failed
                  << " ok_qps=" << mysql_ok_qps
                  << " total_qps=" << mysql_total_qps
                  << " qps=" << mysql_total_qps << "\n";
        std::cout << right_label << ": latency_samples=" << mysql_samples.size()
                  << " p50_ms=" << Percentile(mysql_samples, 50)
                  << " p95_ms=" << Percentile(mysql_samples, 95)
                  << " p99_ms=" << Percentile(mysql_samples, 99)
                  << " max_ms="
                  << (mysql_samples.empty() ? 0 : mysql_samples.back()) << "\n";

        std::cout << "mismatch_count=" << mismatch_count.load() << "\n";
        std::cout << "duplicate_count=" << duplicate_count.load() << "\n";
        std::cout << "total_msgs_received=" << total_msgs_received.load() << "\n";

        if (load_cfg.mode == Mode::kHttpDanmakuCompare) {
            const long long kv_total = kv_read_total.load();
            const long long kv_hit = kv_hit_count.load();
            const long long mysql_total = mysql_read_total.load();
            const long long mysql_hit = mysql_hit_count.load();
            const double kv_hit_rate = (kv_total > 0)
                                           ? static_cast<double>(kv_hit) / static_cast<double>(kv_total)
                                           : 0.0;
            const double mysql_hit_rate = (mysql_total > 0)
                                              ? static_cast<double>(mysql_hit) / static_cast<double>(mysql_total)
                                              : 0.0;

            std::cout << "kv_hit_rate=" << kv_hit_rate
                      << " (" << kv_hit << "/" << kv_total << ")\n";
            std::cout << "mysql_endpoint_kv_hit_rate=" << mysql_hit_rate
                      << " (" << mysql_hit << "/" << mysql_total << ")\n";

            std::cout << "[DANMAKU][KV] window_mode=" << load_cfg.danmaku_window_mode
                      << " hot=" << load_cfg.danmaku_hot
                      << " sent=" << kv_sent
                      << " failed=" << kv_failed
                      << " ok_qps=" << kv_ok_qps
                      << " total_qps=" << kv_total_qps
                      << " qps=" << kv_total_qps
                      << " error_rate=" << kv_error_rate
                      << " kv_hit_rate=" << kv_hit_rate
                      << " p50=" << Percentile(kv_samples, 50)
                      << " p95=" << Percentile(kv_samples, 95)
                      << " p99=" << Percentile(kv_samples, 99)
                      << "\n";
        }

        if (load_cfg.mode == Mode::kHttpHistoryCompare) {
            std::cout << "[HISTORY][KV] mode=" << load_cfg.history_anchor_mode
                      << " pages=" << load_cfg.history_pages
                      << " limit=" << load_cfg.history_limit
                      << " sent=" << kv_sent
                      << " failed=" << kv_failed
                      << " error_rate=" << kv_error_rate
                      << " ok_qps=" << kv_ok_qps
                      << " total_qps=" << kv_total_qps
                      << " qps=" << kv_total_qps
                      << " p50=" << Percentile(kv_samples, 50)
                      << " p95=" << Percentile(kv_samples, 95)
                      << " p99=" << Percentile(kv_samples, 99)
                      << " dup=" << duplicate_count.load()
                      << " miss=" << mismatch_count.load()
                      << " total_msgs_received=" << total_msgs_received.load()
                      << "\n";

            std::cout << "[HISTORY][MYSQL] mode=seq"
                      << " pages=" << load_cfg.history_pages
                      << " limit=" << load_cfg.history_limit
                      << " sent=" << mysql_sent
                      << " failed=" << mysql_failed
                      << " error_rate=" << mysql_error_rate
                      << " ok_qps=" << mysql_ok_qps
                      << " total_qps=" << mysql_total_qps
                      << " qps=" << mysql_total_qps
                      << " p50=" << Percentile(mysql_samples, 50)
                      << " p95=" << Percentile(mysql_samples, 95)
                      << " p99=" << Percentile(mysql_samples, 99)
                      << " dup=" << duplicate_count.load()
                      << " miss=" << mismatch_count.load()
                      << " total_msgs_received=" << total_msgs_received.load()
                      << "\n";
        } else if (load_cfg.mode == Mode::kHttpHistoryKvSeqVsTimeCompare) {
            const long long seq_p50 = Percentile(kv_samples, 50);
            const long long seq_p95 = Percentile(kv_samples, 95);
            const long long seq_p99 = Percentile(kv_samples, 99);
            const long long time_p50 = Percentile(mysql_samples, 50);
            const long long time_p95 = Percentile(mysql_samples, 95);
            const long long time_p99 = Percentile(mysql_samples, 99);

            std::cout << "[HISTORY][SEQ] mode=seq"
                      << " pages=" << load_cfg.history_pages
                      << " limit=" << load_cfg.history_limit
                      << " sent=" << kv_sent
                      << " failed=" << kv_failed
                      << " error_rate=" << kv_error_rate
                      << " ok_qps=" << kv_ok_qps
                      << " total_qps=" << kv_total_qps
                      << " qps=" << kv_total_qps
                      << " p50=" << seq_p50
                      << " p95=" << seq_p95
                      << " p99=" << seq_p99
                      << " dup=" << duplicate_count.load()
                      << " miss=" << mismatch_count.load()
                      << " total_msgs_received=" << total_msgs_received.load()
                      << "\n";

            std::cout << "[HISTORY][TIME] mode=time"
                      << " pages=" << load_cfg.history_pages
                      << " limit=" << load_cfg.history_limit
                      << " sent=" << mysql_sent
                      << " failed=" << mysql_failed
                      << " error_rate=" << mysql_error_rate
                      << " ok_qps=" << mysql_ok_qps
                      << " total_qps=" << mysql_total_qps
                      << " qps=" << mysql_total_qps
                      << " p50=" << time_p50
                      << " p95=" << time_p95
                      << " p99=" << time_p99
                      << " dup=" << duplicate_count.load()
                      << " miss=" << mismatch_count.load()
                      << " total_msgs_received=" << total_msgs_received.load()
                      << "\n";

            std::cout << "[HISTORY][DELTA] metric=time_minus_seq"
                      << " ok_qps=" << (mysql_ok_qps - kv_ok_qps)
                      << " total_qps=" << (mysql_total_qps - kv_total_qps)
                      << " qps=" << (mysql_total_qps - kv_total_qps)
                      << " error_rate=" << (mysql_error_rate - kv_error_rate)
                      << " p50=" << (time_p50 - seq_p50)
                      << " p95=" << (time_p95 - seq_p95)
                      << " p99=" << (time_p99 - seq_p99)
                      << "\n";
        }
        return 0;
    }

    Counter counter;
    LatencySampler latency_sampler;
    latency_sampler.sample_rate = load_cfg.latency_sample_rate;
    std::atomic<long long> mismatch_count{0};
    std::atomic<long long> duplicate_count{0};
    std::atomic<long long> total_msgs_received{0};
    std::atomic<long long> danmaku_read_total{0};
    std::atomic<long long> danmaku_kv_hit_count{0};
    std::atomic<long long> danmaku_allow_kv_count{0};
    std::atomic<long long> danmaku_mysql_path_count{0};

    switch (load_cfg.mode) {
        case Mode::kWsSend:
            RunWsSend(base_cfg, load_cfg, &counter);
            break;
        case Mode::kHttpHistory:
            RunHttpHistory(base_cfg,
                           load_cfg,
                           &counter,
                           &latency_sampler,
                           &mismatch_count,
                           &duplicate_count,
                           &total_msgs_received);
            break;
        case Mode::kHttpDanmakuList:
            RunHttpDanmakuList(base_cfg,
                               load_cfg,
                               &counter,
                               &latency_sampler,
                               &danmaku_read_total,
                               &danmaku_kv_hit_count,
                               &danmaku_allow_kv_count,
                               &danmaku_mysql_path_count);
            break;
        case Mode::kHttpDanmakuCompare:
            break;
        case Mode::kHttpHistoryCompare:
            break;
        case Mode::kHttpHistoryKvSeqVsTimeCompare:
            break;
        case Mode::kBizFlow:
            RunBizFlow(base_cfg, load_cfg, &counter, &latency_sampler);
            break;
    }

    latency_sampler.FlushThreadSamples();

    auto end_ts = std::chrono::steady_clock::now();
    double sec =
        std::chrono::duration_cast<std::chrono::milliseconds>(end_ts - start_ts)
            .count() /
        1000.0;

    long long total_sent = counter.sent.load();
    long long total_failed = counter.failed.load();
    double total_qps = CalcQpsByTotal(total_sent, total_failed, sec);
    double ok_qps = CalcQpsBySuccess(total_sent, sec);
    double error_rate = CalcErrorRate(total_sent, total_failed);

    std::cout << "压测结束: sent=" << total_sent << " failed=" << total_failed
              << " duration=" << sec << "s"
              << " approx_total_qps=" << total_qps
              << " approx_ok_qps=" << ok_qps << "\n";

    auto latency_samples = latency_sampler.merged_samples_ms;
    std::sort(latency_samples.begin(), latency_samples.end());
    long long p50 = Percentile(latency_samples, 50);
    long long p95 = Percentile(latency_samples, 95);
    long long p99 = Percentile(latency_samples, 99);
    long long max_ms = latency_samples.empty() ? 0 : latency_samples.back();
    std::cout << "latency_samples=" << latency_samples.size() << " p50_ms=" << p50
              << " p95_ms=" << p95 << " p99_ms=" << p99
              << " max_ms=" << max_ms << "\n";

    std::cout << "mismatch_count=" << mismatch_count.load() << "\n";
    std::cout << "duplicate_count=" << duplicate_count.load() << "\n";
    std::cout << "total_msgs_received=" << total_msgs_received.load() << "\n";

    if (load_cfg.mode == Mode::kHttpHistory) {
        std::cout << "[HISTORY] mode=" << load_cfg.history_anchor_mode
                  << " pages=" << load_cfg.history_pages
                  << " limit=" << load_cfg.history_limit
                  << " sent=" << total_sent
                  << " failed=" << total_failed
                  << " error_rate=" << error_rate
                  << " ok_qps=" << ok_qps
                  << " total_qps=" << total_qps
                  << " qps=" << total_qps
                  << " p50=" << p50
                  << " p95=" << p95
                  << " p99=" << p99
                  << " dup=" << duplicate_count.load()
                  << " miss=" << mismatch_count.load()
                  << " total_msgs_received=" << total_msgs_received.load()
                  << "\n";
    } else if (load_cfg.mode == Mode::kHttpDanmakuList) {
        const long long read_total = danmaku_read_total.load();
        const long long kv_hit = danmaku_kv_hit_count.load();
        const long long allow_kv = danmaku_allow_kv_count.load();
        const long long mysql_path = danmaku_mysql_path_count.load();
        const double kv_hit_rate =
            (read_total > 0)
                ? static_cast<double>(kv_hit) / static_cast<double>(read_total)
                : 0.0;
        const double fallback_rate =
            (read_total > 0)
                ? static_cast<double>(mysql_path) / static_cast<double>(read_total)
                : 0.0;
        const double allow_kv_rate =
            (read_total > 0)
                ? static_cast<double>(allow_kv) / static_cast<double>(read_total)
                : 0.0;

        std::cout << "[DANMAKU] window_mode=" << load_cfg.danmaku_window_mode
                  << " hot=" << load_cfg.danmaku_hot
                  << " sent=" << total_sent
                  << " failed=" << total_failed
                  << " error_rate=" << error_rate
                  << " ok_qps=" << ok_qps
                  << " total_qps=" << total_qps
                  << " qps=" << total_qps
                  << " kv_hit_rate=" << kv_hit_rate
                  << " fallback_rate=" << fallback_rate
                  << " allow_kv_rate=" << allow_kv_rate
                  << " kv_read_total=" << read_total
                  << " kv_hit=" << kv_hit
                  << " mysql_path=" << mysql_path
                  << " p50=" << p50
                  << " p95=" << p95
                  << " p99=" << p99
                  << "\n";
    }

    return 0;
}


