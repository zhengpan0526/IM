#include "conversation_store.h"

#include "logging.h"
#include "msg_blob_codec.h"

#include <algorithm>
#include <atomic>
#include <bits/stdint-intn.h>
#include <chrono>
#include <fstream>
#include <nlohmann/json.hpp>
#include <type_traits>

namespace sparkpush {

ConversationStore::ConversationStore(SessionDao* session_dao,
                                     MessageDao* message_dao,
                                     UserSessionStateDao* state_dao,
                                     RedisStore* redis_store,
                                     ts::ITimeSeriesStore* ts_store,
                                     bool disable_kv_history,
                                     bool enable_kv_chat_read_time_index)
    : session_dao_(session_dao),
      message_dao_(message_dao),
      state_dao_(state_dao),
      redis_store_(redis_store),
      ts_store_(ts_store),
      disable_kv_history_(disable_kv_history),
      enable_kv_chat_read_time_index_(enable_kv_chat_read_time_index) {}

namespace {
struct HistoryPathStats {
  std::atomic<long long> total{0};
  std::atomic<long long> kv_hit{0};
  std::atomic<long long> kv_empty{0};
  std::atomic<long long> mysql_fallback{0};
  std::atomic<long long> reason_anchor_unready{0};
  std::atomic<long long> reason_kv_fail{0};
  std::atomic<long long> mysql_direct{0};
};

HistoryPathStats& GetHistoryPathStats() {
  static HistoryPathStats stats;
  return stats;
}

void MaybeLogHistoryPathStats() {
  static std::atomic<long long> last_emit_ms{0};
  const long long now_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count();

  long long last = last_emit_ms.load(std::memory_order_relaxed);
  if (now_ms - last < 5000) {
    return;
  }
  if (!last_emit_ms.compare_exchange_strong(last,
                                             now_ms,
                                             std::memory_order_relaxed,
                                             std::memory_order_relaxed)) {
    return;
  }

  auto& stats = GetHistoryPathStats();
  const std::string line = "[HISTORY_PATH_STATS] total=" + std::to_string(stats.total.load()) +
                           " kv_hit=" + std::to_string(stats.kv_hit.load()) +
                           " kv_empty=" + std::to_string(stats.kv_empty.load()) +
                           " mysql_fallback=" + std::to_string(stats.mysql_fallback.load()) +
                           " reason_anchor_unready=" +
                           std::to_string(stats.reason_anchor_unready.load()) +
                           " reason_kv_fail=" + std::to_string(stats.reason_kv_fail.load()) +
                           " mysql_direct=" + std::to_string(stats.mysql_direct.load());
  LogError(line);

  std::ofstream ofs("logs/logic.log", std::ios::app);
  if (ofs.is_open()) {
    ofs << line << '\n';
  }
}

template<class T>
std::string ToJsonStringCompat(const T& v){
  if constexpr (std::is_same_v<T, std::string>) {
    return v;
  } else {
    return v.dump();
  }
}

std::string ExtractClientMsgIdFromExtJson(const std::string& ext_json) {
  if (ext_json.empty()) {
    return "";
  }
  try {
    const auto j = nlohmann::json::parse(ext_json);
    if (!j.is_object()) {
      return "";
    }
    auto it = j.find("client_msg_id");
    if (it == j.end() || !it->is_string()) {
      return "";
    }
    return it->get<std::string>();
  } catch (...) {
    return "";
  }
}

std::string NormalizeMsgTypeForClient(const std::string& kv_type) {
  // Step4: 对外保持消息类型语义一致；仅兼容历史类型别名
  if (kv_type == "chat") {
    return "text";
  }
  if (kv_type == "danmu") {
    return "danmaku";
  }
  if (kv_type == "danmaku") {
    return "danmaku";
  }
  return kv_type;
}
}

bool ConversationStore::GetOrCreateSingleSession(int64_t user1,
                                                 int64_t user2,
                                                 Session* session,
                                                 std::string* err_msg) {
  if (!session_dao_) {
    if (err_msg) *err_msg = "session dao not initialized";
    return false;
  }
  return session_dao_->GetOrCreateSingleSession(user1, user2, session, err_msg);
}

bool ConversationStore::GetOrCreateRoomSession(int64_t room_id,
                                               Session* session,
                                               std::string* err_msg) {
  if (!session_dao_) {
    if (err_msg) *err_msg = "session dao not initialized";
    return false;
  }
  return session_dao_->GetOrCreateRoomSession(room_id, session, err_msg);
}

bool ConversationStore::AppendMessage(const Session& session,
                                      int64_t sender_id,
                                      const std::string& msg_type,
                                      const std::string& content_json,
                                      int64_t timestamp_ms,
                                      const std::string& client_msg_id,
                                      Message* message,
                                      std::string* err_msg) {
  if (!session_dao_ || !message_dao_) {
    if (err_msg) *err_msg = "conversation store not initialized";
    return false;
  }
  int64_t seq = 0;
  if (!session_dao_->AllocateMessageSeq(session.id, &seq, err_msg)) {
    return false;
  }
  Message msg;
  msg.session_id = session.id;
  msg.msg_seq = seq;
  msg.sender_id = sender_id;
  msg.msg_type = msg_type;
  msg.content_json = content_json;
  msg.timestamp_ms = timestamp_ms;
  msg.client_msg_id = client_msg_id;
  msg.msg_id = msg.session_id + "-" + std::to_string(seq);

  if (!message_dao_->InsertMessage(msg, err_msg)) {
    return false;
  }

  if (redis_store_) {
    if (!redis_store_->SetSessionLastSeq(session.id, seq)) {
      LogError("SetSessionLastSeq failed for session " + session.id);
    }
  }

  if (message) {
    *message = msg;
  }
  return true;
}

bool ConversationStore::GetHistory(const std::string& session_id,
                                   int64_t anchor_seq,
                                   int limit,
                                   std::vector<Message>* messages,
                                   std::string* err_msg) {
  if (!message_dao_ || !messages) {
    if (err_msg) *err_msg = "message dao not initialized";
    return false;
  }
  messages->clear();
  auto& history_stats = GetHistoryPathStats();
  history_stats.total.fetch_add(1, std::memory_order_relaxed);

  const int effective_limit = (limit <= 0) ? 50 : limit;

  LogInfo("[GetHistory] sid=" + session_id +
          " anchor_seq=" + std::to_string(anchor_seq) +
          " limit=" + std::to_string(limit) +
          " effective_limit=" + std::to_string(effective_limit) +
          " kv=" + std::string((ts_store_ && !disable_kv_history_) ? "on" : "off"));

  // KV 优先：只有 ts_store_ 可用且未被 disable_kv_history 强制关闭时才尝试
  if (!disable_kv_history_ && ts_store_ != nullptr) {
    std::uint64_t kv_anchor = anchor_seq <= 0 ? 0 : static_cast<std::uint64_t>(anchor_seq);
    bool kv_anchor_ready = true;

    if (anchor_seq == 0) {
      int64_t last_seq = 0;
      bool got_last_seq = false;

      if (redis_store_ != nullptr) {
        if (redis_store_->GetSessionLastSeq(session_id, &last_seq)) {
          got_last_seq = true;
          LogInfo("[GetHistory] KV_ANCHOR redis_hit sid=" + session_id +
                  " last_seq=" + std::to_string(last_seq));
        } else {
          LogInfo("[GetHistory] KV_ANCHOR redis_miss sid=" + session_id);
        }
      }

      if (!got_last_seq) {
        if (session_dao_ != nullptr) {
          Session session;
          std::string session_err;
          if (session_dao_->GetSessionById(session_id, &session, &session_err)) {
            last_seq = session.last_msg_seq;
            got_last_seq = true;
            LogInfo("[GetHistory] KV_ANCHOR mysql_session_hit sid=" + session_id +
                    " last_seq=" + std::to_string(last_seq));

            if (redis_store_ != nullptr) {
              if (!redis_store_->SetSessionLastSeq(session_id, last_seq)) {
                LogError("[GetHistory] KV_ANCHOR redis_set_failed sid=" + session_id);
              }
            }
          } else {
            LogInfo("[GetHistory] KV_ANCHOR mysql_session_miss sid=" + session_id);
          }
        } else {
          LogInfo("[GetHistory] KV_ANCHOR no_session_dao sid=" + session_id);
        }
      }

      if (!got_last_seq) {
        kv_anchor_ready = false;
        LogInfo("[GetHistory] KV_ANCHOR_UNAVAILABLE_FALLBACK_MYSQL sid=" + session_id);
      } else {
        if (last_seq < 0) {
          last_seq = 0;
        }
        kv_anchor = static_cast<std::uint64_t>(last_seq) + 1;
        LogInfo("[GetHistory] KV_ANCHOR_REWRITE sid=" + session_id +
                " anchor_seq=0 -> kv_anchor=" + std::to_string(kv_anchor));
      }
    }

    if (!kv_anchor_ready) {
      history_stats.mysql_fallback.fetch_add(1, std::memory_order_relaxed);
      history_stats.reason_anchor_unready.fetch_add(1, std::memory_order_relaxed);
      goto MYSQL_FALLBACK;
    }

    std::vector<std::string> blobs;
    ts::Status st = ts_store_->RecentChat(session_id, kv_anchor, effective_limit, &blobs);

    if (st.ok) {
      // 约定：OK + 空数组 代表“命中但无数据”，不回退 MySQL，避免无谓回源。
      if (blobs.empty()) {
        history_stats.kv_hit.fetch_add(1, std::memory_order_relaxed);
        history_stats.kv_empty.fetch_add(1, std::memory_order_relaxed);
        MaybeLogHistoryPathStats();
        LogInfo("[GetHistory] KV_EMPTY sid=" + session_id);
        return true;
      }

      history_stats.kv_hit.fetch_add(1, std::memory_order_relaxed);
      LogInfo("[GetHistory] KV_OK sid=" + session_id +
              " num_blobs=" + std::to_string(blobs.size()));

      int decode_fail = 0;
      messages->reserve(blobs.size());

      for(const auto& blob : blobs){
        sparkpush::kvstore::MsgBlob mb;
        int err = 0;
        if (!sparkpush::kvstore::DecodeMsgBlob(blob, &mb, &err)){
          ++decode_fail;
          LogError("DecodeMsgBlob failed sid=" + session_id + " err=" + std::to_string(err));
          continue;
        }

        Message m;
        m.session_id = session_id;
        m.msg_seq = static_cast<int64_t>(mb.seq);
        m.msg_id = session_id + "-" + std::to_string(m.msg_seq);
        m.sender_id = static_cast<int64_t>(mb.uid);
        m.timestamp_ms = static_cast<int64_t>(mb.ts_ms);
        m.msg_type = NormalizeMsgTypeForClient(mb.type);
        m.client_msg_id = ExtractClientMsgIdFromExtJson(mb.ext_json);

        m.content_json = ToJsonStringCompat(mb.payload_json);
        messages->push_back(std::move(m));
      }

      // KV 读取按 seq 升序输出；对外统一 DESC（最新在前）
      std::reverse(messages->begin(), messages->end());

      if(decode_fail > 0){
        LogError("GetHistory(KV) decode_fail=" + std::to_string(decode_fail) +
                " sid=" + session_id); 
      }

      LogInfo("[GetHistory] KV_OK_DECODED sid=" + session_id +
              " decoded=" + std::to_string(messages->size()) +
              " decode_fail=" + std::to_string(decode_fail));

      MaybeLogHistoryPathStats();
      return true;
    }

    history_stats.mysql_fallback.fetch_add(1, std::memory_order_relaxed);
    history_stats.reason_kv_fail.fetch_add(1, std::memory_order_relaxed);
    LogError("[GetHistory] KV_FAIL sid=" + session_id +
             " code=" + std::to_string(st.code) +
             " msg=" + st.msg);
    LogInfo("[GetHistory] KV_FAIL_FALLBACK sid=" + session_id);
  }

MYSQL_FALLBACK:
  if (disable_kv_history_ || ts_store_ == nullptr) {
    history_stats.mysql_direct.fetch_add(1, std::memory_order_relaxed);
  }
  // KV 不可用或失败：回源 MySQL
  const bool ok = message_dao_->ListMessages(session_id, anchor_seq, effective_limit, messages, err_msg);
  if (ok) {
    LogInfo("[GetHistory] MYSQL_OK sid=" + session_id +
            " num_rows=" + std::to_string(messages->size()));
  }
  MaybeLogHistoryPathStats();
  return ok;
}

ts::Status ConversationStore::GetHistoryByTime(const std::string& session_id,
                                               int64_t anchor_ts_ms,
                                               int64_t anchor_seq_exclusive,
                                               int limit,
                                               std::vector<Message>* out,
                                               std::string* err) {
  if (out == nullptr) {
    if (err) *err = "out is null";
    return ts::Status::Err(1, "out is null");
  }
  out->clear();

  if (!enable_kv_chat_read_time_index_) {
    if (err) *err = "kv chat time index read disabled";
    return ts::Status::Err(1, "kv chat time index read disabled");
  }
  if (ts_store_ == nullptr) {
    if (err) *err = "time series store not initialized";
    return ts::Status::Err(1, "time series store not initialized");
  }

  const int effective_limit = (limit <= 0) ? 50 : limit;
  std::vector<std::string> blobs;
  const ts::Status st = ts_store_->RecentChatByTime(session_id,
                                                    anchor_ts_ms,
                                                    anchor_seq_exclusive,
                                                    effective_limit,
                                                    &blobs);
  if (!st.ok) {
    if (err) *err = st.msg;
    return st;
  }
  if (blobs.empty()) {
    return ts::Status::OK();
  }

  int decode_fail = 0;
  out->reserve(blobs.size());
  for (const auto& blob : blobs) {
    sparkpush::kvstore::MsgBlob mb;
    int dec_err = 0;
    if (!sparkpush::kvstore::DecodeMsgBlob(blob, &mb, &dec_err)) {
      ++decode_fail;
      LogError("GetHistoryByTime DecodeMsgBlob failed sid=" + session_id +
               " err=" + std::to_string(dec_err));
      continue;
    }

    Message m;
    m.session_id = session_id;
    m.msg_seq = static_cast<int64_t>(mb.seq);
    m.msg_id = session_id + "-" + std::to_string(m.msg_seq);
    m.sender_id = static_cast<int64_t>(mb.uid);
    m.timestamp_ms = static_cast<int64_t>(mb.ts_ms);
    m.msg_type = NormalizeMsgTypeForClient(mb.type);
    m.client_msg_id = ExtractClientMsgIdFromExtJson(mb.ext_json);
    m.content_json = ToJsonStringCompat(mb.payload_json);
    out->push_back(std::move(m));
  }

  // 与 GetHistory 对外顺序一致：最新在前
  std::reverse(out->begin(), out->end());

  if (decode_fail > 0) {
    out->clear();
    const std::string decode_err = "time-index decode_fail=" + std::to_string(decode_fail);
    LogError("GetHistoryByTime " + decode_err + " sid=" + session_id);
    if (err) {
      *err = decode_err;
    }
    return ts::Status::Err(2, decode_err);
  }
  return ts::Status::OK();
}

bool ConversationStore::MarkRead(int64_t user_id,
                                 const std::string& session_id,
                                 int64_t read_seq,
                                 std::string* err_msg) {
  if (!state_dao_) {
    if (err_msg) *err_msg = "state dao not initialized";
    return false;
  }
  if (!state_dao_->UpsertReadSeq(user_id, session_id, read_seq, err_msg)) {
    return false;
  }
  if (redis_store_) {
    if (!redis_store_->SetUserReadSeq(user_id, session_id, read_seq)) {
      LogError("SetUserReadSeq failed for user " + std::to_string(user_id));
    }
  }
  return true;
}

bool ConversationStore::GetUnread(int64_t user_id,
                                  const std::string& session_id,
                                  int64_t* unread,
                                  std::string* err_msg) {
  if (!state_dao_ || !session_dao_) {
    if (err_msg) *err_msg = "store not initialized";
    return false;
  }
  if (!unread) {
    if (err_msg) *err_msg = "unread pointer is null";
    return false;
  }

  int64_t read_seq = 0;
  bool read_seq_ok = false;
  if (redis_store_) {
    if (redis_store_->GetUserReadSeq(user_id, session_id, &read_seq)) {
      read_seq_ok = true;
    }
  }
  if (!read_seq_ok) {
    if (!state_dao_->GetReadSeq(user_id, session_id, &read_seq, err_msg)) {
      return false;
    }
    if (redis_store_) {
      redis_store_->SetUserReadSeq(user_id, session_id, read_seq);
    }
  }

  int64_t last_seq = 0;
  bool last_seq_ok = false;
  if (redis_store_) {
    if (redis_store_->GetSessionLastSeq(session_id, &last_seq)) {
      last_seq_ok = true;
    }
  }
  if (!last_seq_ok) {
    Session session;
    if (!session_dao_->GetSessionById(session_id, &session, err_msg)) {
      return false;
    }
    last_seq = session.last_msg_seq;
    if (redis_store_) {
      redis_store_->SetSessionLastSeq(session_id, last_seq);
    }
  }

  *unread = last_seq > read_seq ? (last_seq - read_seq) : 0;
  return true;
}

bool ConversationStore::ListUserSingleSessions(int64_t user_id,
                                               std::vector<Session>* sessions,
                                               std::string* err_msg) {
  if (!session_dao_) {
    if (err_msg) *err_msg = "session dao not initialized";
    return false;
  }
  return session_dao_->ListUserSingleSessions(user_id, sessions, err_msg);
}

bool ConversationStore::GetSessionById(const std::string& session_id,
                                       Session* session,
                                       std::string* err_msg) {
  if (!session_dao_) {
    if (err_msg) *err_msg = "session dao not initialized";
    return false;
  }
  return session_dao_->GetSessionById(session_id, session, err_msg);
}

}  // namespace sparkpush


