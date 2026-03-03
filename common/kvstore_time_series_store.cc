#include "kvstore_time_series_store.h"

#include "logging.h"
#include "msg_blob_codec.h"
#include <algorithm>
#include <atomic>
#include <bits/c++config.h>
#include <chrono>
#include <tuple>

#include "nlohmann/json.hpp"

namespace ts {

namespace {

std::atomic<std::uint64_t> g_danmaku_seq_in_ms{0};

std::string ZeroPadLocal(std::uint64_t value, std::size_t width) {
  std::string out = std::to_string(value);
  if (out.size() < width) {
    out.insert(0, width - out.size(), '0');
  }
  return out;
}

std::string SanitizeSuffix(std::string s) {
  for (char& c : s) {
    if (c == ':') c = '_';
  }
  return s;
}

std::string BuildDanmakuSuffix(const std::string& msg_blob) {
  // suffix 优先级：
  // 1) danmaku_id（若已有）
  // 2) msg_seq（若 danmaku 分支存在稳定 seq）
  // 3) fallback: server_ts_ms + seq_in_ms（固定宽度，保证同 timeline 下字典序与时间序一致）
  try {
    auto j = nlohmann::json::parse(msg_blob);
    if (j.contains("danmaku_id")) {
      if (j["danmaku_id"].is_string()) {
        return SanitizeSuffix("id_" + j["danmaku_id"].get<std::string>());
      }
      if (j["danmaku_id"].is_number_integer()) {
        return "id_" + std::to_string(j["danmaku_id"].get<long long>());
      }
    }
    if (j.contains("ext") && j["ext"].is_object() && j["ext"].contains("danmaku_id")) {
      const auto& v = j["ext"]["danmaku_id"];
      if (v.is_string()) return SanitizeSuffix("id_" + v.get<std::string>());
      if (v.is_number_integer()) return "id_" + std::to_string(v.get<long long>());
    }
  } catch (...) {
  }

  sparkpush::kvstore::MsgBlob mb;
  int err = 0;
  if (sparkpush::kvstore::DecodeMsgBlob(msg_blob, &mb, &err) && mb.seq > 0) {
    return "seq_" + std::to_string(static_cast<long long>(mb.seq));
  }

  std::uint64_t ts_ms = 0;
  if (sparkpush::kvstore::DecodeMsgBlob(msg_blob, &mb, &err) && mb.ts_ms > 0) {
    ts_ms = static_cast<std::uint64_t>(mb.ts_ms);
  } else {
    ts_ms = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
  }
  const std::uint64_t seq_in_ms =
      g_danmaku_seq_in_ms.fetch_add(1, std::memory_order_relaxed) % 1000000ULL;
  return "ts_" + ZeroPadLocal(ts_ms, 13) + "_" + ZeroPadLocal(seq_in_ms, 6);
}

std::string BuildChatTsPrefix(const std::string& session_id) {
  return "chatts:" + session_id + ":";
}

std::string BuildChatTsKey(const std::string& prefix,
                           std::uint64_t ts_ms,
                           std::uint64_t seq) {
  const std::uint64_t kMaxTs = 9999999999999ULL;
  const std::uint64_t kMaxSeq = 9999999999ULL;
  if (ts_ms > kMaxTs) ts_ms = kMaxTs;
  if (seq > kMaxSeq) seq = kMaxSeq;
  return prefix + ZeroPadLocal(ts_ms, 13) + ":" + ZeroPadLocal(seq, 10);
}

bool ParseChatTsItem(const std::string& item,
                     const std::string& prefix,
                     std::uint64_t* out_ts_ms,
                     std::uint64_t* out_seq,
                     std::string* out_blob) {
  if (!out_ts_ms || !out_seq || !out_blob) {
    return false;
  }
  if (item.compare(0, prefix.size(), prefix) != 0) {
    return false;
  }

  const std::size_t ts_pos = prefix.size();
  const std::size_t ts_len = 13;
  const std::size_t seq_len = 10;
  const std::size_t seq_pos = ts_pos + ts_len + 1;
  const std::size_t key_len = prefix.size() + ts_len + 1 + seq_len;
  const std::size_t value_pos = key_len + 1;

  if (item.size() <= value_pos) {
    return false;
  }
  if (item.size() < key_len) {
    return false;
  }
  if (item[ts_pos + ts_len] != ':') {
    return false;
  }
  if (item[key_len] != ':') {
    return false;
  }

  const std::string ts_str = item.substr(ts_pos, ts_len);
  const std::string seq_str = item.substr(seq_pos, seq_len);
  for (char c : ts_str) {
    if (c < '0' || c > '9') return false;
  }
  for (char c : seq_str) {
    if (c < '0' || c > '9') return false;
  }

  char* end_ts = nullptr;
  char* end_seq = nullptr;
  const auto ts = std::strtoull(ts_str.c_str(), &end_ts, 10);
  const auto seq = std::strtoull(seq_str.c_str(), &end_seq, 10);
  if (end_ts == ts_str.c_str() || end_seq == seq_str.c_str()) {
    return false;
  }

  *out_ts_ms = static_cast<std::uint64_t>(ts);
  *out_seq = static_cast<std::uint64_t>(seq);
  *out_blob = item.substr(value_pos);
  return true;
}

}  // namespace

bool KVStoreTimeSeriesStore::Init(const sparkpush::KVStorePoolConfig& cfg) {
  acquire_timeout_ms_ = cfg.timeout_ms;
  const bool ok = pool_.Init(cfg);
  if (ok) {
    sparkpush::LogInfo("[KVStoreTimeSeriesStore] pool init ok host=" + cfg.host +
            " port=" + std::to_string(cfg.port) +
            " min=" + std::to_string(cfg.min_pool_size) +
            " max=" + std::to_string(cfg.max_pool_size) +
            " pool=" + std::to_string(cfg.pool_size));
  } else {
    sparkpush::LogError("[KVStoreTimeSeriesStore] pool init failed host=" + cfg.host +
             " port=" + std::to_string(cfg.port));
  }
  return ok;
}

bool KVStoreTimeSeriesStore::Init(const std::string& host, int port, int timeout_ms) {
  sparkpush::KVStorePoolConfig cfg;
  cfg.host = host;
  cfg.port = port;
  cfg.timeout_ms = timeout_ms;
  cfg.pool_size = 1;
  cfg.min_pool_size = 1;
  cfg.max_pool_size = 1;
  cfg.enable_auto_grow = false;
  return Init(cfg);
}

Status KVStoreTimeSeriesStore::AppendChat(const std::string& session_id,
                                          std::uint64_t seq,
                                          const std::string& msg_blob) {
  std::string key = "chat:" + session_id + ":" + ZeroPad(seq, 10);
  auto guard = pool_.Acquire(acquire_timeout_ms_);
  if (!guard) {
    sparkpush::LogError("[KVStoreTimeSeriesStore] acquire failed for AppendChat");
    return Status::Err(1, "kvstore acquire failed");
  }
  auto status = guard->RSet(key, msg_blob);
  if (!status.ok) {
    guard.MarkBad();
  }
  return ConvertStatus(status);
}

Status KVStoreTimeSeriesStore::AppendDanmaku(const std::string& video_id,
                                           std::uint64_t timeline_ms,
                                           const std::string& msg_blob) {
  std::string key = "Danmaku:" + video_id + ":" + ZeroPad(timeline_ms, 10) +
                    ":" + BuildDanmakuSuffix(msg_blob);
  auto guard = pool_.Acquire(acquire_timeout_ms_);
  if (!guard) {
    sparkpush::LogError("[KVStoreTimeSeriesStore] acquire failed for AppendDanmaku");
    return Status::Err(1, "kvstore acquire failed");
  }
  auto status = guard->SSet(key, msg_blob);
  if (!status.ok) {
    guard.MarkBad();
  }
  return ConvertStatus(status);
}

Status KVStoreTimeSeriesStore::RecentChat(const std::string& session_id,
                    std::uint64_t anchor_seq,
                    int limit,
                    std::vector<std::string>* msg_blobs){
  if(msg_blobs == nullptr){
    return Status::Err(1, "msg_blobs is null");
  }
  msg_blobs->clear();

  if(limit <= 0){
    return Status::OK();
  }

  constexpr int kOverfetchFactor = 4;
  constexpr int kWindowHardCap = 2000;
  constexpr std::uint64_t kMaxSeq = 9999999999ULL;

  std::int64_t window64 = static_cast<std::int64_t>(limit) * kOverfetchFactor;
  if (window64 <= 0) {
    window64 = limit;
  }
  if (window64 > kWindowHardCap) {
    window64 = kWindowHardCap;
  }
  const int window = static_cast<int>(window64);

  const std::string key_prefix = "chat:" + session_id + ":";

  sparkpush::LogInfo("[KVStoreTimeSeriesStore] RecentChat sid=" + session_id +
                     " anchor_seq=" + std::to_string(anchor_seq) +
                     " limit=" + std::to_string(limit) +
                     " window=" + std::to_string(window));

  auto guard = pool_.Acquire(acquire_timeout_ms_);
  if(!guard){
    sparkpush::LogError("[KVStoreTimeSeriesStore] acquire failed for RecentChat");
    return Status::Err(1, "kvstore acquire failed");
  }

  std::uint64_t end_seq = 0;
  if (anchor_seq > 0) {
    // 排除式 anchor：取 seq < anchor_seq
    end_seq = anchor_seq - 1;
  } else {
    // anchor=0: 通过 RRANGE LIMIT 1 的存在性二分探测 last_seq，避免全量扫描
    std::uint64_t lo = 0;
    std::uint64_t hi = kMaxSeq;
    bool found = false;
    while (lo <= hi) {
      const std::uint64_t mid = lo + (hi - lo) / 2;
      std::vector<std::string> probe_items;
      const std::string probe_start_key = key_prefix + ZeroPad(mid, 10);
      const std::string probe_end_key = key_prefix + ZeroPad(kMaxSeq, 10);
      auto probe_st = guard->RRange(probe_start_key, probe_end_key, &probe_items, 1);
      if (!probe_st.ok) {
        guard.MarkBad();
        sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE probe failed sid=" + session_id +
                            " code=" + std::to_string(probe_st.code) +
                            " msg=" + probe_st.msg);
        return ConvertStatus(probe_st);
      }

      if (!probe_items.empty()) {
        found = true;
        end_seq = mid;
        if (mid == kMaxSeq) {
          break;
        }
        lo = mid + 1;
      } else {
        if (mid == 0) {
          break;
        }
        hi = mid - 1;
      }
    }

    if (!found) {
      return Status::OK();
    }
  }

  const std::uint64_t start_seq =
      (end_seq + 1 > static_cast<std::uint64_t>(window))
          ? (end_seq - static_cast<std::uint64_t>(window) + 1)
          : 0ULL;

  const std::string start_key = key_prefix + ZeroPad(start_seq, 10);
  const std::string end_key = key_prefix + ZeroPad(end_seq, 10);

  std::vector<std::string> items;
  auto st = guard->RRange(start_key, end_key, &items, window);
  if(!st.ok){
    guard.MarkBad();
    sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE failed sid=" + session_id +
                        " code=" + std::to_string(st.code) +
                        " msg=" + st.msg);
    return ConvertStatus(st);
  }

  if(items.empty()){
    return Status::OK();
  }

  // key: "chat:" + session_id + ":" + <10digits>
  // item: "<key>:<value>"
  const std::size_t key_prefix_len = key_prefix.size();
  const std::size_t key_len = key_prefix_len + 10;
  const std::size_t value_pos = key_len + 1;

  std::vector<std::pair<std::uint64_t, std::string>> seq_blob;
  seq_blob.reserve(items.size());

  for(const auto& it : items){
    if(it.size() <= value_pos){
      sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE item format invalid, sid=" +
                          session_id + " item_len=" + std::to_string(it.size()));
      return Status::Err(2, "kvstore rrange item invalid");
    }

    //解析seq 
    if(it.size() < key_len){
      sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE item key too short, sid=" +
                          session_id + " item_len=" + std::to_string(it.size()));
      return Status::Err(2, "kvstore rrange item key too short");
    }

    const std::string& seq_str = it.substr(key_prefix_len, 10);
    char* endp = nullptr;
    unsigned long long seq = std::strtoull(seq_str.c_str(), &endp, 10);
    if(endp == seq_str.c_str()){
      sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE item seq parse failed, sid=" +
                          session_id + " seq_str=" + seq_str);
      return Status::Err(2, "kvstore rrange item seq parse failed");
    }

    std::string blob = it.substr(value_pos);
    seq_blob.emplace_back(static_cast<std::uint64_t>(seq), std::move(blob));
  }

  //按seq排序 保证输出升序
  std::sort(seq_blob.begin(), seq_blob.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });

  //截取最后 limit 条
  if(static_cast<int>(seq_blob.size()) > limit){
    const std::size_t keep = static_cast<std::size_t>(limit);
    seq_blob.erase(seq_blob.begin(), seq_blob.end() - keep);
  }

  msg_blobs->reserve(seq_blob.size());
  for(auto& p : seq_blob){
    msg_blobs->push_back(std::move(p.second));
  }

  return Status::OK();
}

Status KVStoreTimeSeriesStore::RecentChatByTime(const std::string& session_id,
                                                int64_t anchor_ts_ms,
                                                int64_t anchor_seq_exclusive,
                                                int limit,
                                                std::vector<std::string>* msg_blobs) {
  if (msg_blobs == nullptr) {
    return Status::Err(1, "msg_blobs is null");
  }
  msg_blobs->clear();

  if (limit <= 0) {
    return Status::OK();
  }

  constexpr int kOverfetchFactor = 4;
  constexpr int kWindowHardCap = 2000;
  std::int64_t window64 = static_cast<std::int64_t>(limit) * kOverfetchFactor;
  if (window64 <= 0) {
    window64 = limit;
  }
  if (window64 > kWindowHardCap) {
    window64 = kWindowHardCap;
  }
  const int window = static_cast<int>(window64);

  const std::string prefix = BuildChatTsPrefix(session_id);
  const std::string start_key = BuildChatTsKey(prefix, 0, 0);

  std::string end_key;
  if (anchor_ts_ms <= 0) {
    end_key = BuildChatTsKey(prefix, 9999999999999ULL, 9999999999ULL);
  } else if (anchor_seq_exclusive > 0) {
    const std::uint64_t anchor_ts = static_cast<std::uint64_t>(anchor_ts_ms);
    const std::uint64_t end_seq = static_cast<std::uint64_t>(anchor_seq_exclusive - 1);
    end_key = BuildChatTsKey(prefix, anchor_ts, end_seq);
  } else {
    const std::uint64_t end_ts = static_cast<std::uint64_t>(anchor_ts_ms - 1);
    end_key = BuildChatTsKey(prefix, end_ts, 9999999999ULL);
  }

  auto guard = pool_.Acquire(acquire_timeout_ms_);
  if (!guard) {
    sparkpush::LogError("[KVStoreTimeSeriesStore] acquire failed for RecentChatByTime");
    return Status::Err(1, "kvstore acquire failed");
  }

  std::vector<std::string> items;
  bool used_limit = false;
  bool fallback_full_scan = false;
  auto st = guard->RRange(start_key, end_key, &items, window);
  used_limit = true;
  if (!st.ok) {
    guard.MarkBad();
    sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE failed for RecentChatByTime sid=" +
                        session_id + " code=" + std::to_string(st.code) +
                        " msg=" + st.msg);
    return ConvertStatus(st);
  }

  // 注意：RecentChatByTime 语义是“取区间内最新 limit 条（尾部）”。
  // RRANGE LIMIT 返回的是区间内升序前 k 条，若命中上限则可能改变分页语义。
  // 为保证语义不变：仅当 LIMIT 结果未触达窗口上限时直接使用；否则回退到旧的全量范围读取。
  // TODO(step5-next): 设计可证明等价的“尾部窗口 + LIMIT”键空间收敛策略，避免回退全量扫描。
  if (window > 0 && static_cast<int>(items.size()) >= window) {
    fallback_full_scan = true;
    items.clear();
    st = guard->RRange(start_key, end_key, &items);
    if (!st.ok) {
      guard.MarkBad();
      sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE(full-fallback) failed for RecentChatByTime sid=" +
                          session_id + " code=" + std::to_string(st.code) +
                          " msg=" + st.msg);
      return ConvertStatus(st);
    }
  }

  static std::atomic<std::uint64_t> s_recent_chat_by_time_debug_seq{0};
  const std::uint64_t debug_no = s_recent_chat_by_time_debug_seq.fetch_add(1, std::memory_order_relaxed);
  if ((debug_no % 256ULL) == 0ULL) {
    sparkpush::LogInfo("[KVStoreTimeSeriesStore] RecentChatByTimeQuery sid=" + session_id +
                       " start_key=" + start_key +
                       " end_key=" + end_key +
                       " limit=" + std::to_string(used_limit ? window : 0) +
                       " fallback_full=" + std::string(fallback_full_scan ? "1" : "0") +
                       " fetched=" + std::to_string(items.size()));
  }

  if (items.empty()) {
    return Status::OK();
  }

  std::vector<std::tuple<std::uint64_t, std::uint64_t, std::string>> rows;
  rows.reserve(items.size());
  for (const auto& it : items) {
    std::uint64_t ts_ms = 0;
    std::uint64_t seq = 0;
    std::string blob;
    if (!ParseChatTsItem(it, prefix, &ts_ms, &seq, &blob)) {
      sparkpush::LogError("[KVStoreTimeSeriesStore] parse chatts item failed sid=" + session_id);
      return Status::Err(2, "kvstore chatts item invalid");
    }
    rows.emplace_back(ts_ms, seq, std::move(blob));
  }

  std::stable_sort(rows.begin(), rows.end(),
                   [](const auto& a, const auto& b) {
                     if (std::get<0>(a) != std::get<0>(b)) return std::get<0>(a) < std::get<0>(b);
                     return std::get<1>(a) < std::get<1>(b);
                   });

  if (static_cast<int>(rows.size()) > limit) {
    rows.erase(rows.begin(), rows.end() - static_cast<std::size_t>(limit));
  }

  msg_blobs->reserve(rows.size());
  for (auto& row : rows) {
    msg_blobs->push_back(std::move(std::get<2>(row)));
  }
  return Status::OK();
}

Status KVStoreTimeSeriesStore::RangeChatByTime(const std::string& session_id,
                                               int64_t from_ts_ms,
                                               int64_t to_ts_ms,
                                               int limit,
                                               std::vector<std::string>* msg_blobs) {
  if (msg_blobs == nullptr) {
    return Status::Err(1, "msg_blobs is null");
  }
  msg_blobs->clear();

  if (limit <= 0) {
    return Status::OK();
  }

  if (from_ts_ms < 0) {
    from_ts_ms = 0;
  }
  if (to_ts_ms < 0) {
    to_ts_ms = 0;
  }

  // 语义约定：
  // - from==0,to==0 => 全量范围
  // - 其余场景下 from>=to => 空结果
  if (!(from_ts_ms == 0 && to_ts_ms == 0) && from_ts_ms >= to_ts_ms) {
    return Status::OK();
  }

  const std::string prefix = BuildChatTsPrefix(session_id);
  const std::uint64_t start_ts = (from_ts_ms > 0) ? static_cast<std::uint64_t>(from_ts_ms) : 0ULL;
  const std::string start_key = BuildChatTsKey(prefix, start_ts, 0);

  std::string end_key;
  if (to_ts_ms > 0 && to_ts_ms > from_ts_ms) {
    const std::uint64_t end_ts = static_cast<std::uint64_t>(to_ts_ms - 1);
    end_key = BuildChatTsKey(prefix, end_ts, 9999999999ULL);
  } else {
    end_key = BuildChatTsKey(prefix, 9999999999999ULL, 9999999999ULL);
  }

  auto guard = pool_.Acquire(acquire_timeout_ms_);
  if (!guard) {
    sparkpush::LogError("[KVStoreTimeSeriesStore] acquire failed for RangeChatByTime");
    return Status::Err(1, "kvstore acquire failed");
  }

  std::vector<std::string> items;
  // RangeChatByTime 语义为区间内按 (ts,seq) 升序取前 limit 条；RRANGE 升序 LIMIT 与该语义一致，可安全下推。
  auto st = guard->RRange(start_key, end_key, &items, limit);
  if (!st.ok) {
    guard.MarkBad();
    sparkpush::LogError("[KVStoreTimeSeriesStore] RRANGE failed for RangeChatByTime sid=" +
                        session_id + " code=" + std::to_string(st.code) +
                        " msg=" + st.msg);
    return ConvertStatus(st);
  }
  if (items.empty()) {
    return Status::OK();
  }

  std::vector<std::tuple<std::uint64_t, std::uint64_t, std::string>> rows;
  rows.reserve(items.size());
  for (const auto& it : items) {
    std::uint64_t ts_ms = 0;
    std::uint64_t seq = 0;
    std::string blob;
    if (!ParseChatTsItem(it, prefix, &ts_ms, &seq, &blob)) {
      sparkpush::LogError("[KVStoreTimeSeriesStore] parse chatts item failed sid=" + session_id);
      return Status::Err(2, "kvstore chatts item invalid");
    }
    rows.emplace_back(ts_ms, seq, std::move(blob));
  }

  std::stable_sort(rows.begin(), rows.end(),
                   [](const auto& a, const auto& b) {
                     if (std::get<0>(a) != std::get<0>(b)) return std::get<0>(a) < std::get<0>(b);
                     return std::get<1>(a) < std::get<1>(b);
                   });

  if (to_ts_ms > 0 && to_ts_ms > from_ts_ms) {
    const auto to_bound = static_cast<std::uint64_t>(to_ts_ms);
    rows.erase(std::remove_if(rows.begin(), rows.end(),
                              [&](const auto& row) {
                                return std::get<0>(row) >= to_bound;
                              }),
               rows.end());
  }

  if (static_cast<int>(rows.size()) > limit) {
    rows.resize(static_cast<std::size_t>(limit));
  }

  msg_blobs->reserve(rows.size());
  for (auto& row : rows) {
    msg_blobs->push_back(std::move(std::get<2>(row)));
  }
  return Status::OK();
}

Status KVStoreTimeSeriesStore::RangeDanmaku(const std::string& video_id,
                                         std::uint64_t from_ms,
                                         std::uint64_t to_ms,
                                         int limit,
                                         std::vector<std::string>* msg_blobs) {
  if (msg_blobs == nullptr) {
    return Status::Err(1, "msg_blobs is null");
  }
  msg_blobs->clear();

  // 对齐 MySQL：limit<=0 使用默认值
  if (limit <= 0) {
    limit = 5000;
  }
  if (limit <= 0) {
    return Status::OK();
  }

  const std::string key_prefix = "Danmaku:" + video_id + ":";
  auto trunc_key = [](const std::string& s) -> std::string {
    constexpr std::size_t kKeep = 96;
    if (s.size() <= kKeep) return s;
    return s.substr(0, kKeep) + "...";
  };

  const std::uint64_t start_ms = (from_ms > 0) ? from_ms : 0;
  const std::string start_key = key_prefix + ZeroPad(start_ms, 10) + ":";

  // SRANGE end 为闭区间；对齐 MySQL 的 < to_ms：使用 (to_ms-1)
  std::uint64_t end_ms = 9999999999ULL;
  if (to_ms > 0 && to_ms > from_ms) {
    end_ms = to_ms - 1;
  }
  const std::string end_key = key_prefix + ZeroPad(end_ms, 10) + ":~";

  auto guard = pool_.Acquire(acquire_timeout_ms_);
  if (!guard) {
    sparkpush::LogError("[KVStoreTimeSeriesStore] acquire failed for RangeDanmaku");
    sparkpush::LogInfo("[DANMAKU_KV_RANGE] video=" + video_id +
                       " win=[" + std::to_string(from_ms) + "," + std::to_string(to_ms) + ")" +
                       " limit=" + std::to_string(limit) +
                       " start_key=" + trunc_key(start_key) +
                       " end_key=" + trunc_key(end_key) +
                       " kv_count=0 ok=0 bad=0 bad_acquire=1");
    return Status::Err(1, "kvstore acquire failed");
  }

  std::vector<std::string> items;
  auto st = guard->SRange(start_key, end_key, &items, limit);
  if (!st.ok) {
    guard.MarkBad();
    sparkpush::LogError("[KVStoreTimeSeriesStore] SRANGE failed vid=" + video_id +
                        " code=" + std::to_string(st.code) +
                        " msg=" + st.msg);
    sparkpush::LogInfo("[DANMAKU_KV_RANGE] video=" + video_id +
                       " win=[" + std::to_string(from_ms) + "," + std::to_string(to_ms) + ")" +
                       " limit=" + std::to_string(limit) +
                       " start_key=" + trunc_key(start_key) +
                       " end_key=" + trunc_key(end_key) +
                       " kv_count=0 ok=0 bad=0 status_not_ok=1 code=" +
                       std::to_string(st.code) + " msg=" + st.msg);
    return ConvertStatus(st);
  }

  if (items.empty()) {
    sparkpush::LogInfo("[DANMAKU_KV_RANGE] video=" + video_id +
                       " win=[" + std::to_string(from_ms) + "," + std::to_string(to_ms) + ")" +
                       " limit=" + std::to_string(limit) +
                       " start_key=" + trunc_key(start_key) +
                       " end_key=" + trunc_key(end_key) +
                       " kv_count=0 ok=0 bad=0");
    return Status::OK();
  }

  // item: "<key>:<value>"，key 形如
  // "Danmaku:" + video_id + ":" + <timeline> + ":" + <suffix>
  // 兼容 timeline=10位(旧) 与 13位(epoch ms)。
  const std::size_t key_prefix_len = key_prefix.size();
  std::size_t ok_count = 0;
  std::size_t bad_count = 0;
  std::size_t bad_item_too_short = 0;
  std::size_t bad_prefix_mismatch = 0;
  std::size_t bad_timeline_delim_missing = 0;
  std::size_t bad_timeline_parse_fail = 0;
  std::size_t bad_suffix_delim_missing = 0;
  std::size_t bad_value_delim_missing = 0;

  msg_blobs->reserve(std::min<std::size_t>(items.size(), static_cast<std::size_t>(limit)));
  for (const auto& it : items) {
    if (it.size() <= key_prefix_len + 2) {
      ++bad_count;
      ++bad_item_too_short;
      continue;
    }
    if (it.compare(0, key_prefix_len, key_prefix) != 0) {
      ++bad_count;
      ++bad_prefix_mismatch;
      continue;
    }

    const std::size_t timeline_start = key_prefix_len;
    const std::size_t timeline_delim = it.find(':', timeline_start);
    if (timeline_delim == std::string::npos || timeline_delim <= timeline_start) {
      ++bad_count;
      ++bad_timeline_delim_missing;
      continue;
    }

    const std::string timeline_str =
        it.substr(timeline_start, timeline_delim - timeline_start);
    char* endp = nullptr;
    const auto timeline_val = std::strtoull(timeline_str.c_str(), &endp, 10);
    if (timeline_str.empty() || endp == timeline_str.c_str() || *endp != '\0') {
      ++bad_count;
      ++bad_timeline_parse_fail;
      continue;
    }
    (void)timeline_val;

    if (it[timeline_delim] != ':') {
      ++bad_count;
      ++bad_suffix_delim_missing;
      continue;
    }

    const std::size_t value_pos = it.find(':', timeline_delim + 1);
    if (value_pos == std::string::npos || value_pos + 1 >= it.size()) {
      ++bad_count;
      ++bad_value_delim_missing;
      continue;
    }

    msg_blobs->push_back(it.substr(value_pos + 1));
    ++ok_count;
  }

  sparkpush::LogInfo("[DANMAKU_KV_RANGE] video=" + video_id +
                     " win=[" + std::to_string(from_ms) + "," + std::to_string(to_ms) + ")" +
                     " limit=" + std::to_string(limit) +
                     " start_key=" + trunc_key(start_key) +
                     " end_key=" + trunc_key(end_key) +
                     " kv_count=" + std::to_string(items.size()) +
                     " ok=" + std::to_string(ok_count) +
                     " bad=" + std::to_string(bad_count) +
                     " bad_item_too_short=" + std::to_string(bad_item_too_short) +
                     " bad_prefix_mismatch=" + std::to_string(bad_prefix_mismatch) +
                     " bad_timeline_delim_missing=" +
                     std::to_string(bad_timeline_delim_missing) +
                     " bad_timeline_parse_fail=" +
                     std::to_string(bad_timeline_parse_fail) +
                     " bad_suffix_delim_missing=" +
                     std::to_string(bad_suffix_delim_missing) +
                     " bad_value_delim_missing=" +
                     std::to_string(bad_value_delim_missing));

  if (bad_count > 0) {
    msg_blobs->clear();
    return Status::Err(2, "kvstore srange parse errors");
  }

  return Status::OK();
}
std::string KVStoreTimeSeriesStore::ZeroPad(std::uint64_t value, std::size_t width) {
  std::string out = std::to_string(value);
  if (out.size() < width) {
    out.insert(0, width - out.size(), '0');
  }
  return out;
}

Status KVStoreTimeSeriesStore::ConvertStatus(const sparkpush::Status& status) {
  if (status.ok) {
    return Status::OK();
  }
  return Status::Err(status.code, status.msg);
}

}  // namespace ts
