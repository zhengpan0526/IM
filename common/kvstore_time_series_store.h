#pragma once

#include <cstdint>
#include <string>

#include "kvstore_client_pool.h"
#include "time_series_store.h"

namespace ts {

class KVStoreTimeSeriesStore : public ITimeSeriesStore {
 public:
  KVStoreTimeSeriesStore() = default;

  bool Init(const sparkpush::KVStorePoolConfig& cfg);
  bool Init(const std::string& host, int port, int timeout_ms);

  Status AppendChat(const std::string& session_id,
                    std::uint64_t seq,
                    const std::string& msg_blob) override;

  Status AppendDanmaku(const std::string& video_id,
                     std::uint64_t timeline_ms,
                     const std::string& msg_blob) override;

  Status RecentChat(const std::string& session_id,
                    std::uint64_t anchor_seq,
                    int limit,
                    std::vector<std::string>* msg_blobs) override;

  Status RecentChatByTime(const std::string& session_id,
                          int64_t anchor_ts_ms,
                          int64_t anchor_seq_exclusive,
                          int limit,
                          std::vector<std::string>* msg_blobs) override;

  Status RangeChatByTime(const std::string& session_id,
                         int64_t from_ts_ms,
                         int64_t to_ts_ms,
                         int limit,
                         std::vector<std::string>* msg_blobs) override;

  Status RangeDanmaku(const std::string& video_id,
                    std::uint64_t from_ms,
                    std::uint64_t to_ms,
                    int limit,
                    std::vector<std::string>* msg_blobs) override;

 private:
  static std::string ZeroPad(std::uint64_t value, std::size_t width);
  static Status ConvertStatus(const sparkpush::Status& status);

  sparkpush::KVStoreClientPool pool_;
  int acquire_timeout_ms_{-1};
};

}  // namespace ts
