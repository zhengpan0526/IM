#include "persist_handler.h"

#include "logging.h"
#include "kvstore_client.h"
#include "kvstore_time_series_store.h"

#include <algorithm>
#include <atomic>
#include <bits/stdint-intn.h>
#include <chrono>
#include <cctype>
#include <cstdint>
#include <functional>
#include <sstream>
#include <thread>
#include <unordered_set>
#include <vector>

#include "common/msg_blob_codec.h"
#include "nlohmann/json.hpp"

namespace sparkpush {

namespace {

std::shared_ptr<ts::ITimeSeriesStore> g_ts_store;

struct GrayRules {
  std::unordered_set<int64_t> room_ids;
  std::unordered_set<std::string> biz_types;
  int percent{-1};
};

std::string TrimCopy(const std::string& in) {
  size_t start = 0;
  while (start < in.size() && std::isspace(static_cast<unsigned char>(in[start])) != 0) {
    ++start;
  }
  size_t end = in.size();
  while (end > start && std::isspace(static_cast<unsigned char>(in[end - 1])) != 0) {
    --end;
  }
  return in.substr(start, end - start);
}

std::string ToLowerCopy(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return s;
}

std::vector<std::string> SplitByChar(const std::string& s, char delim) {
  std::vector<std::string> out;
  std::stringstream ss(s);
  std::string item;
  while (std::getline(ss, item, delim)) {
    out.push_back(TrimCopy(item));
  }
  return out;
}

std::vector<std::string> SplitByAny(const std::string& s, const std::string& delims) {
  std::vector<std::string> out;
  std::string token;
  for (char c : s) {
    if (delims.find(c) != std::string::npos) {
      if (!token.empty()) {
        out.push_back(TrimCopy(token));
        token.clear();
      }
    } else {
      token.push_back(c);
    }
  }
  if (!token.empty()) {
    out.push_back(TrimCopy(token));
  }
  return out;
}

struct SessionUpsertFields {
  int type{0};
  int64_t user1_id{0};
  int64_t user2_id{0};
  int64_t group_id{0};
};

SessionUpsertFields BuildSessionUpsertFields(const std::string& session_id) {
  SessionUpsertFields out;
  const auto parts = SplitByChar(session_id, ':');
  if (parts.size() == 3 && parts[0] == "single") {
    try {
      out.type = 0;
      out.user1_id = std::stoll(parts[1]);
      out.user2_id = std::stoll(parts[2]);
      out.group_id = 0;
    } catch (...) {
      out = SessionUpsertFields{};
    }
    return out;
  }

  if (parts.size() == 2 && parts[0] == "group") {
    try {
      out.type = 1;
      out.group_id = std::stoll(parts[1]);
    } catch (...) {
      out = SessionUpsertFields{};
    }
    return out;
  }

  if (parts.size() == 2 && parts[0] == "room") {
    try {
      out.type = 2;
      out.group_id = std::stoll(parts[1]);
    } catch (...) {
      out = SessionUpsertFields{};
    }
    return out;
  }

  return out;
}

GrayRules ParseGrayRules(const std::string& rules_str) {
  GrayRules rules;
  auto parts = SplitByChar(rules_str, ';');
  for (const auto& part : parts) {
    if (part.empty()) continue;
    auto pos = part.find('=');
    if (pos == std::string::npos) continue;
    std::string key = ToLowerCopy(TrimCopy(part.substr(0, pos)));
    std::string value = TrimCopy(part.substr(pos + 1));

    if (key == "room_ids") {
      auto items = SplitByChar(value, ',');
      for (const auto& it : items) {
        if (it.empty()) continue;
        rules.room_ids.insert(std::stoll(it));
      }
    } else if (key == "biz_types") {
      auto items = SplitByChar(value, ',');
      for (const auto& it : items) {
        if (it.empty()) continue;
        rules.biz_types.insert(ToLowerCopy(it));
      }
    } else if (key == "percent") {
      rules.percent = std::stoi(value);
    }
  }
  return rules;
}

bool MatchGrayRules(const std::string& scope,
                    const GrayRules& rules,
                    const PushToCometRequest& req) {
  if (scope.empty()) return true;
  auto scopes = SplitByAny(scope, ",;");
  for (const auto& raw_scope : scopes) {
    std::string scope_lc = ToLowerCopy(raw_scope);

    if (scope_lc == "room") {
      if (req.room_id() > 0 &&
          rules.room_ids.find(req.room_id()) != rules.room_ids.end()) {
        return true;
      }
    } else if (scope_lc == "biz") {
      std::string biz = req.scene();
      if (biz.empty()) {
        biz = req.message().msg_type();
      }
      biz = ToLowerCopy(biz);
      if (rules.biz_types.find(biz) != rules.biz_types.end()) {
        return true;
      }
    } else if (scope_lc == "percent") {
      if (rules.percent <= 0) continue;
      if (rules.percent >= 100) return true;

      std::size_t hash_val = 0;
      if (req.room_id() > 0) {
        hash_val = std::hash<int64_t>{}(req.room_id());
      } else if (req.to_user_id() > 0) {
        hash_val = std::hash<int64_t>{}(req.to_user_id());
      } else if (req.message().sender_id() > 0) {
        hash_val = std::hash<int64_t>{}(req.message().sender_id());
      } else {
        hash_val = std::hash<std::string>{}(req.message().session_id());
      }
      if (static_cast<int>(hash_val % 100) < rules.percent) {
        return true;
      }
    }
  }

  return false;
}

std::string NormalizeWriteMode(const std::string& mode_raw) {
  std::string mode = ToLowerCopy(TrimCopy(mode_raw));
  if (mode.empty()) return "dual";
  if (mode == "kv" || mode == "mysql" || mode == "dual") return mode;
  return "dual";
}

std::string ZeroPadLocal(std::uint64_t value, std::size_t width) {
  std::string out = std::to_string(value);
  if (out.size() < width) {
    out.insert(0, width - out.size(), '0');
  }
  return out;
}

bool HitChatTimeIndexGray(const Config& cfg, const std::string& session_id) {
  if (!cfg.enable_kv_chat_time_index) {
    return false;
  }
  int gray = cfg.kv_chat_time_index_gray_percent;
  if (gray <= 0) {
    return false;
  }
  if (gray >= 100) {
    return true;
  }
  const std::size_t hv = std::hash<std::string>{}(session_id);
  return static_cast<int>(hv % 100) < gray;
}

std::string BuildChatTsKey(const std::string& session_id,
                           std::uint64_t ts_ms,
                           std::uint64_t msg_seq) {
  const std::uint64_t kMaxTs = 9999999999999ULL;
  const std::uint64_t kMaxSeq = 9999999999ULL;
  if (ts_ms > kMaxTs) ts_ms = kMaxTs;
  if (msg_seq > kMaxSeq) msg_seq = kMaxSeq;
  return "chatts:" + session_id + ":" + ZeroPadLocal(ts_ms, 13) + ":" +
         ZeroPadLocal(msg_seq, 10);
}

void TryWriteChatTimeIndex(const Config& cfg,
                           const std::string& session_id,
                           std::uint64_t ts_ms,
                           std::uint64_t msg_seq,
                           const std::string& msg_blob_json) {
  sparkpush::KVStoreClient kv;
  if (!kv.Init(cfg.kvstore_host, cfg.kvstore_port, cfg.kvstore_timeout_ms)) {
    LogWarn("[PersistHandler] chatts dual-write skip: kv init failed sid=" + session_id);
    return;
  }

  const std::string key = BuildChatTsKey(session_id, ts_ms, msg_seq);
  auto st = kv.RSet(key, msg_blob_json);
  if (!st.ok) {
    LogWarn("[PersistHandler] chatts dual-write failed sid=" + session_id +
            " key=" + key + " err=" + st.msg);
  }
}

}  // namespace

PersistHandler::PersistHandler(const Config& cfg)
    : cfg_(cfg),
      persist_pool_(cfg.mysql_pool_size > 0 ? cfg.mysql_pool_size : 4,
                    "persist_pool") {}

bool PersistHandler::Init() {
  std::string write_mode = NormalizeWriteMode(cfg_.persist_write_mode);
  const bool has_gray = !TrimCopy(cfg_.persist_gray_scope).empty();
  const bool need_mysql = (write_mode != "kv") || has_gray;
  const bool need_kv = (write_mode != "mysql") || has_gray;

  // 初始化MySQL连接池（仅在需要时）
  if (need_mysql) {
    if (cfg_.mysql_host.empty()) {
      LogError("[PersistHandler] MySQL host not configured");
      return false;
    }

    MySqlConfig mysql_cfg;
    mysql_cfg.host = cfg_.mysql_host;
    mysql_cfg.port = cfg_.mysql_port;
    mysql_cfg.user = cfg_.mysql_user;
    mysql_cfg.password = cfg_.mysql_password;
    mysql_cfg.db = cfg_.mysql_db;
    mysql_cfg.pool_size = cfg_.mysql_pool_size > 0 ? cfg_.mysql_pool_size : 8;

    mysql_pool_ = std::make_unique<MySqlConnectionPool>();
    if (!mysql_pool_->Init(mysql_cfg)) {
      LogError("[PersistHandler] MySQL pool init failed");
      return false;
    }
    LogInfo("[PersistHandler] MySQL pool initialized");
  }

  if (need_kv && !g_ts_store) {
    auto kv_store = std::make_shared<ts::KVStoreTimeSeriesStore>();
    sparkpush::KVStorePoolConfig pool_cfg;
    pool_cfg.host = cfg_.kvstore_host;
    pool_cfg.port = cfg_.kvstore_port;
    pool_cfg.timeout_ms = cfg_.kvstore_timeout_ms;
    pool_cfg.pool_size = cfg_.kvstore_pool_size;
    pool_cfg.min_pool_size = cfg_.kvstore_min_pool_size;
    pool_cfg.max_pool_size = cfg_.kvstore_max_pool_size;
    pool_cfg.idle_timeout_ms = cfg_.kvstore_idle_timeout_ms;
    pool_cfg.enable_auto_grow = cfg_.kvstore_enable_auto_grow;
    if (!kv_store->Init(pool_cfg)) {
      LogError("[PersistHandler] KVStore init failed");
    } else {
      g_ts_store = std::move(kv_store);
      LogInfo("[PersistHandler] KVStore initialized");
    }
  }

  // 持久化消费组：spark_push_persist_group（独立于推送消费组）
  if (cfg_.kafka_brokers.empty()) {
    LogError("[PersistHandler] Kafka brokers not configured");
    return false;
  }

  KafkaConsumer::Options opts;
  opts.enable_auto_commit = false;
  std::string persist_group = cfg_.kafka_consumer_group + "_persist";

  if (!persist_consumer_.Init(cfg_.kafka_brokers,
                              persist_group,
                              cfg_.kafka_push_topic,
                              std::bind(&PersistHandler::HandleMessage, this,
                                        std::placeholders::_1, std::placeholders::_2),
                              opts)) {
    LogError("[PersistHandler] Kafka persist consumer init failed");
    return false;
  }
  LogInfo("[PersistHandler] Persist consumer initialized, group=" + persist_group);

  persist_pool_.Start();
  return true;
}

void PersistHandler::Start() {
  persist_consumer_.Start();
  LogInfo("[PersistHandler] Started");
}

void PersistHandler::Stop() {
  persist_consumer_.Stop();
  persist_pool_.Stop();
  if (mysql_pool_) {
    mysql_pool_->Stop();
  }
  LogInfo("[PersistHandler] Stopped");
}

void PersistHandler::HandleMessage(const std::string& key, const std::string& value) {
  (void)key;
  persist_pool_.Submit([this, payload = value]() {
    PushToCometRequest req;
    if (!req.ParseFromString(payload)) {
      LogError("[PersistHandler] Failed to parse PushToCometRequest");
      return;
    }
    // 只处理需要落盘的消息
    if (req.need_persist()) {
      PersistMessage(req);
    }
  });
}

// MySQL 消息落盘：INSERT ... ON DUPLICATE KEY UPDATE（幂等写入）
// 重试策略：与 PushHandler 一致，指数退避 100ms → 400ms → 1600ms
// SQL 注入防护：使用 mysql_real_escape_string 转义 content_json
void PersistHandler::PersistMessage(const PushToCometRequest& req) {
  static constexpr int kMaxRetries = 3;
  static constexpr int kBaseBackoffMs = 100;  // 100ms → 400ms → 1600ms

  std::string write_mode = NormalizeWriteMode(cfg_.persist_write_mode);
  const bool has_gray = !TrimCopy(cfg_.persist_gray_scope).empty();
  if (has_gray) {
    GrayRules rules = ParseGrayRules(cfg_.persist_gray_rules);
    if (!MatchGrayRules(cfg_.persist_gray_scope, rules, req)) {
      write_mode = "dual";
    }
  }

  const auto& msg = req.message();
  std::string session_id = msg.session_id();
  const SessionUpsertFields sid_fields = BuildSessionUpsertFields(session_id);

  auto write_kvstore = [&](const PushToCometRequest& request) {
    if (!g_ts_store) return;

    using sparkpush::kvstore::MsgBlob;
    using sparkpush::kvstore::EncodeMsgBlob;

    MsgBlob blob;
    blob.v = 1;

    // Step4: KV MsgBlob type 与业务 msg_type 语义对齐，避免多媒体被压扁成 chat
    std::string scene = ToLowerCopy(request.scene());
    std::string msg_type = ToLowerCopy(request.message().msg_type());
    if (scene == "danmaku") {
      blob.type = "danmaku";
    } else if (msg_type == "text" || msg_type == "image" || msg_type == "file" ||
               msg_type == "audio" || msg_type == "video") {
      blob.type = msg_type;
    } else if (msg_type == "chat") {
      blob.type = "text";
    } else {
      // 兜底：未知类型按 text 处理，保持可读
      blob.type = "text";
    }

    //设置字段
    blob.uid = static_cast<int64_t>(request.message().sender_id());
    blob.ts_ms = static_cast<int64_t>(request.message().timestamp_ms());

    //payload 直接存原始 content_json，codec 会负责 “对象化/包 raw”
    blob.payload_json = request.message().content_json();

    //ext 按类型塞扩展字段（MVP：JSON object string）
    nlohmann::json ext = nlohmann::json::object();

    if(blob.type != "danmaku"){
      blob.seq = static_cast<int64_t>(request.message().msg_seq());
      blob.timeline_ms = 0;

      // 这些字段如果你 proto 里没有，就删掉 ext 对应项
      ext["session_id"] = request.message().session_id();
      ext["client_msg_id"] = request.message().client_msg_id();
      ext["msg_type"] = blob.type;
    }else{
      blob.seq = 0;
      blob.timeline_ms = static_cast<int64_t>(request.timeline_ms());

      ext["room_id"] = request.room_id();
      ext["video_id"] = request.video_id();
    }

    blob.ext_json = ext.dump();

    // danmaku 强校验：缺 video_id/timeline_ms 时跳过 KVStore，但不影响 MySQL
    if (blob.type == "danmaku") {
      if (request.video_id().empty() || request.timeline_ms() <= 0) {
        LogError("[PersistHandler] KVStore skip danmaku: missing video_id/timeline_ms");
        return;
      }
    }

    std::string msg_blob_json;
    if (!EncodeMsgBlob(blob, &msg_blob_json)) {
      LogError("[PersistHandler] KVStore skip: EncodeMsgBlob failed");
      return;
    }

    //if (request.scene() == "danmaku")
    if (blob.type == "danmaku") {
      static std::atomic<std::uint64_t> s_danmaku_kv_write_calls{0};
      const auto calls =
          s_danmaku_kv_write_calls.fetch_add(1, std::memory_order_relaxed) + 1;
      std::string key_preview =
          "Danmaku:" + request.video_id() + ":" +
          ZeroPadLocal(static_cast<std::uint64_t>(request.timeline_ms()), 10) + ":";
      if (key_preview.size() > 80) {
        key_preview = key_preview.substr(0, 80);
      }
      if (calls <= 5 || (calls % 1000 == 0)) {
        LogError("[DANMAKU_KV_WRITE] calls=" + std::to_string(calls) +
                " type=danmaku" +
                " prefix=Danmaku:" +
                " video_id=" + request.video_id() +
                " timeline_ms=" + std::to_string(request.timeline_ms()) +
                " key=" + key_preview);
      }

      auto st = g_ts_store->AppendDanmaku( 
            request.video_id(), 
            static_cast<std::uint64_t>(request.timeline_ms()), 
            msg_blob_json);
      if(!st.ok){
        LogError("[PersistHandler] KVStore AppendDanmaku failed: " + st.msg);
      }
      return;
    }

    
    auto st = g_ts_store->AppendChat(
      request.message().session_id(),
      static_cast<std::uint64_t>(request.message().msg_seq()),
      msg_blob_json);
    if (!st.ok) {
      LogError("[PersistHandler] KVStore AppendChat failed: " + st.msg);
    }

    const std::string sid = request.message().session_id();
    if (HitChatTimeIndexGray(cfg_, sid)) {
      const auto raw_ts = static_cast<int64_t>(request.message().timestamp_ms());
      const auto raw_seq = static_cast<int64_t>(request.message().msg_seq());
      const std::uint64_t ts_ms = (raw_ts > 0) ? static_cast<std::uint64_t>(raw_ts) : 0ULL;
      const std::uint64_t msg_seq = (raw_seq > 0) ? static_cast<std::uint64_t>(raw_seq) : 0ULL;
      TryWriteChatTimeIndex(cfg_, sid, ts_ms, msg_seq, msg_blob_json);
    }
  };

  if (write_mode == "kv") {
    write_kvstore(req);
    return;
  }

  if (!mysql_pool_) return;

  for (int attempt = 0; attempt <= kMaxRetries; ++attempt) {
    auto conn_guard = mysql_pool_->Acquire(1000);  // 1秒超时
    MYSQL* conn = conn_guard.get();
    if (!conn) {
      if (attempt < kMaxRetries) {
        int backoff_ms = kBaseBackoffMs * (1 << (attempt * 2));
        LogError("[PersistHandler] No MySQL connection, retry " +
                 std::to_string(attempt + 1) + "/" + std::to_string(kMaxRetries) +
                 " after " + std::to_string(backoff_ms) + "ms");
        std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
        continue;
      }
      LogError("[DLQ][Persist] All retries exhausted (no connection), msg_id=" +
               msg.msg_id() + " session_id=" + session_id);
      return;
    }

    // 转义内容防止SQL注入
    char escaped_content[4096];
    mysql_real_escape_string(conn, escaped_content, msg.content_json().c_str(),
                             std::min(msg.content_json().length(), (size_t)2000));

    char sql[8192];
    snprintf(sql, sizeof(sql),
             "INSERT INTO message (session_id, msg_seq, sender_id, msg_type, "
             "content_json, timestamp_ms, client_msg_id) "
             "VALUES ('%s', %ld, %ld, '%s', '%s', %ld, '%s') "
             "ON DUPLICATE KEY UPDATE session_id=session_id",
             session_id.c_str(), (long)msg.msg_seq(), (long)msg.sender_id(),
             msg.msg_type().c_str(), escaped_content, (long)msg.timestamp_ms(),
             msg.client_msg_id().c_str());

    if (mysql_query(conn, sql) == 0) {
      char session_sql[4096];
      snprintf(
          session_sql,
          sizeof(session_sql),
          "INSERT INTO `session`(session_id, type, user1_id, user2_id, group_id, last_msg_seq) "
          "VALUES ('%s', %d, %ld, %ld, %ld, %ld) "
          "ON DUPLICATE KEY UPDATE "
          "last_msg_seq=IF(last_msg_seq < VALUES(last_msg_seq), VALUES(last_msg_seq), last_msg_seq), "
          "type=IF(type=0, VALUES(type), type), "
          "user1_id=IF(user1_id=0, VALUES(user1_id), user1_id), "
          "user2_id=IF(user2_id=0, VALUES(user2_id), user2_id), "
          "group_id=IF(group_id=0, VALUES(group_id), group_id)",
          session_id.c_str(),
          sid_fields.type,
          static_cast<long>(sid_fields.user1_id),
          static_cast<long>(sid_fields.user2_id),
          static_cast<long>(sid_fields.group_id),
          static_cast<long>(msg.msg_seq()));

      if (mysql_query(conn, session_sql) != 0) {
        std::string s_err = mysql_error(conn);
        if (attempt < kMaxRetries) {
          int backoff_ms = kBaseBackoffMs * (1 << (attempt * 2));
          LogError("[PersistHandler] session upsert retry " +
                   std::to_string(attempt + 1) + "/" + std::to_string(kMaxRetries) +
                   " after " + std::to_string(backoff_ms) + "ms, error: " + s_err +
                   " session_id=" + session_id);
          std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
          continue;
        }

        LogError("[DLQ][Persist] session upsert exhausted, msg_id=" + msg.msg_id() +
                 " session_id=" + session_id + " error: " + s_err);
        return;
      }

      if (write_mode == "dual") {
        write_kvstore(req);
      }
      return;  // 成功
    }

    std::string err = mysql_error(conn);
    if (attempt < kMaxRetries) {
      int backoff_ms = kBaseBackoffMs * (1 << (attempt * 2));
      LogError("[PersistHandler] MySQL persist retry " +
               std::to_string(attempt + 1) + "/" + std::to_string(kMaxRetries) +
               " after " + std::to_string(backoff_ms) + "ms, error: " + err);
      std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
    } else {
      LogError("[DLQ][Persist] All retries exhausted, msg_id=" + msg.msg_id() +
               " session_id=" + session_id + " error: " + err);
    }
  }
}

}  // namespace sparkpush
