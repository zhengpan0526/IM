#include "kvstore_time_series_store.h"
#include "msg_blob_codec.h"

#include <chrono>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

struct Options {
  enum class BenchMode {
    kSemantic,
    kConcurrency,
    kBoth,
  };

  std::string kv_host{"127.0.0.1"};
  int kv_port{8800};
  int timeout_ms{2000};
  std::string conf_path; // optional: parse kvstore_host/kvstore_port/kvstore_timeout_ms
  std::string video_id;  // optional: default auto-generated
  BenchMode bench_mode{BenchMode::kSemantic};
  int threads{8};
  int requests_per_thread{1000};
  std::uint64_t from_ms{1000};
  std::uint64_t to_ms{1101};
  int limit{100};
  bool verbose{false};
};

static void Trim(std::string* s) {
  if (!s) return;
  const auto start = s->find_first_not_of(" \t\r\n");
  const auto end = s->find_last_not_of(" \t\r\n");
  if (start == std::string::npos || end == std::string::npos) {
    s->clear();
  } else {
    *s = s->substr(start, end - start + 1);
  }
}

static bool ParseSimpleKeyValueFile(const std::string& path, std::map<std::string, std::string>* out) {
  if (!out) return false;
  out->clear();

  std::ifstream fin(path);
  if (!fin) return false;

  std::string line;
  while (std::getline(fin, line)) {
    Trim(&line);
    if (line.empty()) continue;
    if (line[0] == '#') continue;

    // support both: key=value  and  key = value
    std::size_t pos = line.find('=');
    if (pos == std::string::npos) continue;

    std::string key = line.substr(0, pos);
    std::string value = line.substr(pos + 1);
    Trim(&key);
    Trim(&value);

    if (!key.empty()) {
      (*out)[key] = value;
    }
  }
  return true;
}

static std::string NowMsStr() {
  const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch())
                      .count();
  return std::to_string(ms);
}

static void PrintUsage(const char* argv0) {
  std::cerr
  << "Usage: " << argv0 << " [--conf conf/logic.conf] [--kv-host 127.0.0.1] [--kv-port 8800] [--timeout-ms 2000] [--video-id vid] [--verbose]"
  << " [--bench-mode semantic|concurrency|both] [--threads 8] [--requests-per-thread 1000]"
  << " [--from-ms 1000] [--to-ms 1101] [--limit 100]\n";
}

static bool ParseArgs(int argc, char** argv, Options* opt) {
  if (!opt) return false;

  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    auto need = [&](const char* name) -> const char* {
      if (i + 1 >= argc) {
        std::cerr << "Missing value for " << name << "\n";
        return nullptr;
      }
      return argv[++i];
    };

    if (a == "--kv-host") {
      const char* v = need("--kv-host");
      if (!v) return false;
      opt->kv_host = v;
    } else if (a == "--kv-port") {
      const char* v = need("--kv-port");
      if (!v) return false;
      opt->kv_port = std::stoi(v);
    } else if (a == "--timeout-ms") {
      const char* v = need("--timeout-ms");
      if (!v) return false;
      opt->timeout_ms = std::stoi(v);
    } else if (a == "--conf") {
      const char* v = need("--conf");
      if (!v) return false;
      opt->conf_path = v;
    } else if (a == "--video-id") {
      const char* v = need("--video-id");
      if (!v) return false;
      opt->video_id = v;
    } else if (a == "--bench-mode") {
      const char* v = need("--bench-mode");
      if (!v) return false;
      const std::string mode = v;
      if (mode == "semantic") {
        opt->bench_mode = Options::BenchMode::kSemantic;
      } else if (mode == "concurrency") {
        opt->bench_mode = Options::BenchMode::kConcurrency;
      } else if (mode == "both") {
        opt->bench_mode = Options::BenchMode::kBoth;
      } else {
        std::cerr << "invalid --bench-mode: " << mode << "\n";
        return false;
      }
    } else if (a == "--threads") {
      const char* v = need("--threads");
      if (!v) return false;
      opt->threads = std::stoi(v);
    } else if (a == "--requests-per-thread") {
      const char* v = need("--requests-per-thread");
      if (!v) return false;
      opt->requests_per_thread = std::stoi(v);
    } else if (a == "--from-ms") {
      const char* v = need("--from-ms");
      if (!v) return false;
      opt->from_ms = static_cast<std::uint64_t>(std::stoull(v));
    } else if (a == "--to-ms") {
      const char* v = need("--to-ms");
      if (!v) return false;
      opt->to_ms = static_cast<std::uint64_t>(std::stoull(v));
    } else if (a == "--limit") {
      const char* v = need("--limit");
      if (!v) return false;
      opt->limit = std::stoi(v);
    } else if (a == "--verbose") {
      opt->verbose = true;
    } else if (a == "-h" || a == "--help") {
      PrintUsage(argv[0]);
      return false;
    } else {
      std::cerr << "Unknown arg: " << a << "\n";
      PrintUsage(argv[0]);
      return false;
    }
  }

  return true;
}

static void MaybeLoadConf(Options* opt) {
  if (!opt) return;
  if (opt->conf_path.empty()) return;

  std::map<std::string, std::string> kv;
  if (!ParseSimpleKeyValueFile(opt->conf_path, &kv)) {
    std::cerr << "[WARN] failed to read conf: " << opt->conf_path << ", keep cli defaults\n";
    return;
  }

  auto it_host = kv.find("kvstore_host");
  if (it_host != kv.end() && !it_host->second.empty()) opt->kv_host = it_host->second;

  auto it_port = kv.find("kvstore_port");
  if (it_port != kv.end() && !it_port->second.empty()) opt->kv_port = std::stoi(it_port->second);

  auto it_to = kv.find("kvstore_timeout_ms");
  if (it_to != kv.end() && !it_to->second.empty()) opt->timeout_ms = std::stoi(it_to->second);
}

[[noreturn]] static void Die(const std::string& msg) {
  std::cerr << "[FATAL] " << msg << "\n";
  std::exit(2);
}

static void Expect(bool ok, const std::string& msg) {
  if (!ok) {
    Die("ASSERT failed: " + msg);
  }
}

static std::vector<sparkpush::kvstore::MsgBlob> DecodeAll(const std::vector<std::string>& blobs) {
  std::vector<sparkpush::kvstore::MsgBlob> out;
  out.reserve(blobs.size());
  for (const auto& s : blobs) {
    sparkpush::kvstore::MsgBlob mb;
    int err = 0;
    if (!sparkpush::kvstore::DecodeMsgBlob(s, &mb, &err)) {
      Die("DecodeMsgBlob failed err=" + std::to_string(err));
    }
    out.push_back(std::move(mb));
  }
  return out;
}

static void CheckSemantics(const std::string& case_name,
                           const std::vector<sparkpush::kvstore::MsgBlob>& list,
                           std::uint64_t from_ms,
                           std::uint64_t to_ms,
                           int input_limit,
                           int eff_limit) {
  // 1) count <= limit (注意：ListDanmaku 语义里 limit<=0 会被提升为默认值)
  Expect(static_cast<int>(list.size()) <= eff_limit,
         case_name + ": size=" + std::to_string(list.size()) + " > eff_limit=" + std::to_string(eff_limit));

  // 2) monotonic increasing by timeline_ms
  for (std::size_t i = 1; i < list.size(); ++i) {
      Expect(list[i - 1].timeline_ms < list[i].timeline_ms,
        case_name + ": timeline_ms not strictly increasing at i=" + std::to_string(i));
  }

  // 3) strictly within range [from, to) with "missing bound" rules
  const bool has_lower = (from_ms > 0);
  const bool has_upper = (to_ms > 0 && to_ms > from_ms);

  for (const auto& mb : list) {
    const std::uint64_t t = static_cast<std::uint64_t>(mb.timeline_ms);
    if (has_lower) {
      Expect(t >= from_ms, case_name + ": timeline_ms out of lower bound: " + std::to_string(t));
    }
    if (has_upper) {
      Expect(t < to_ms, case_name + ": timeline_ms out of upper bound: " + std::to_string(t));
    }
  }

  // 4) msg_blob type sanity
  for (const auto& mb : list) {
    Expect(mb.type == "danmaku", case_name + ": msg_blob type mismatch: " + mb.type);
  }

  // report (limit=0 special note)
  std::cout << "[PASS] " << case_name
            << " from=" << from_ms << " to=" << to_ms
            << " limit=" << input_limit << " (eff=" << eff_limit << ")"
            << " got=" << list.size() << "\n";
}

static std::vector<std::string> Query(ts::KVStoreTimeSeriesStore* store,
                                      const std::string& video_id,
                                      std::uint64_t from_ms,
                                      std::uint64_t to_ms,
                                      int eff_limit) {
  if (!store) Die("store is null");
  std::vector<std::string> blobs;
  auto st = store->RangeDanmaku(video_id, from_ms, to_ms, eff_limit, &blobs);
  if (!st.ok) {
    Die("RangeDanmaku failed code=" + std::to_string(st.code) + " msg=" + st.msg);
  }
  return blobs;
}

static void WriteContinuous(ts::KVStoreTimeSeriesStore* store,
                            const std::string& video_id,
                            std::uint64_t begin_ms,
                            std::uint64_t end_ms_inclusive,
                            std::int64_t uid) {
  if (!store) Die("store is null");
  if (begin_ms > end_ms_inclusive) return;

  for (std::uint64_t ms = begin_ms; ms <= end_ms_inclusive; ++ms) {
    sparkpush::kvstore::MsgBlob blob;
    blob.v = 1;
    blob.type = "danmaku";
    blob.uid = uid;
    blob.ts_ms = static_cast<std::int64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
    blob.seq = 0;
    blob.timeline_ms = static_cast<std::int64_t>(ms);
    blob.payload_json = std::string("{\"timeline_ms\":") + std::to_string(ms) + "}";
    blob.ext_json = std::string("{\"video_id\":\"") + video_id + "\"}";

    std::string msg_blob;
    if (!sparkpush::kvstore::EncodeMsgBlob(blob, &msg_blob)) {
      Die("EncodeMsgBlob failed");
    }

    auto st = store->AppendDanmaku(video_id, ms, msg_blob);
    if (!st.ok) {
      Die("AppendDanmaku failed code=" + std::to_string(st.code) + " msg=" + st.msg);
    }
  }
}

static void ExpectTimelinesEq(const std::string& case_name,
                              const std::vector<sparkpush::kvstore::MsgBlob>& list,
                              const std::vector<std::uint64_t>& expected) {
  Expect(list.size() == expected.size(),
         case_name + ": size mismatch got=" + std::to_string(list.size()) +
             " exp=" + std::to_string(expected.size()));
  for (std::size_t i = 0; i < expected.size(); ++i) {
    const auto got = static_cast<std::uint64_t>(list[i].timeline_ms);
    Expect(got == expected[i],
           case_name + ": timeline mismatch at i=" + std::to_string(i) +
               " got=" + std::to_string(got) + " exp=" + std::to_string(expected[i]));
  }
}

static std::vector<std::uint64_t> RangeVec(std::uint64_t begin, std::uint64_t end_inclusive) {
  std::vector<std::uint64_t> v;
  for (std::uint64_t x = begin; x <= end_inclusive; ++x) v.push_back(x);
  return v;
}

static bool MinimalAssertForConcurrency(const std::vector<sparkpush::kvstore::MsgBlob>& list,
                                        int eff_limit,
                                        std::string* out_reason) {
  if (static_cast<int>(list.size()) > eff_limit) {
    if (out_reason) {
      *out_reason = "count exceeds limit: got=" + std::to_string(list.size()) +
                    " limit=" + std::to_string(eff_limit);
    }
    return false;
  }

  for (std::size_t i = 1; i < list.size(); ++i) {
    if (list[i - 1].timeline_ms > list[i].timeline_ms) {
      if (out_reason) {
        *out_reason = "timeline is not monotonic increasing at i=" + std::to_string(i) +
                      " prev=" + std::to_string(list[i - 1].timeline_ms) +
                      " cur=" + std::to_string(list[i].timeline_ms);
      }
      return false;
    }
  }
  return true;
}

static unsigned long long FingerprintTimelines(const std::vector<sparkpush::kvstore::MsgBlob>& list,
                                               std::int64_t* first_timeline,
                                               std::int64_t* last_timeline,
                                               int* out_count) {
  unsigned long long h = 1469598103934665603ULL;
  if (first_timeline) *first_timeline = 0;
  if (last_timeline) *last_timeline = 0;
  if (out_count) *out_count = 0;

  bool has_first = false;
  for (const auto& mb : list) {
    if (!has_first) {
      if (first_timeline) *first_timeline = mb.timeline_ms;
      has_first = true;
    }
    if (last_timeline) *last_timeline = mb.timeline_ms;
    if (out_count) ++(*out_count);

    h ^= static_cast<unsigned long long>(mb.timeline_ms);
    h *= 1099511628211ULL;
  }
  return h;
}

static void RunSemanticCases(ts::KVStoreTimeSeriesStore* store,
                             const Options& opt) {
  if (!store) Die("store is null");

  auto run = [&](const std::string& case_name,
                 std::uint64_t from_ms,
                 std::uint64_t to_ms,
                 int limit,
                 const std::vector<std::uint64_t>* expected_timelines) {
    const int eff_limit = (limit <= 0) ? 5000 : limit; // align with ListDanmaku

    const auto blobs = Query(store, opt.video_id, from_ms, to_ms, eff_limit);
    const auto decoded = DecodeAll(blobs);

    if (opt.verbose) {
      std::cout << "  timelines: ";
      for (const auto& mb : decoded) {
        std::cout << mb.timeline_ms << " ";
      }
      std::cout << "\n";
    }

    CheckSemantics(case_name, decoded, from_ms, to_ms, limit, eff_limit);
    if (expected_timelines) {
      ExpectTimelinesEq(case_name, decoded, *expected_timelines);
    }
  };

  // ---- Test cases ----
  // empty result
  {
    std::vector<std::uint64_t> exp;
    run("empty_no_data_in_range", 2000, 2500, 10, &exp);
  }

  // single: [1000,1001)
  {
    auto exp = RangeVec(1000, 1000);
    run("single_exact_one", 1000, 1001, 10, &exp);
  }

  // multi: [1000,1010) => 10
  {
    auto exp = RangeVec(1000, 1009);
    run("multi_10", 1000, 1010, 100, &exp);
  }

  // limit truncation
  {
    auto exp = RangeVec(1000, 1006);
    run("limit_truncate_7", 1000, 1101, 7, &exp);
  }

  // limit=1
  {
    auto exp = RangeVec(1000, 1000);
    run("limit_1", 1000, 1101, 1, &exp);
  }

  // limit=0 (treated as default 5000)
  {
    auto exp = RangeVec(1000, 1002); // [1000,1003) => 3
    run("limit_0_default", 1000, 1003, 0, &exp);
  }

  // from==to : to not applied, becomes [from, +inf)
  {
    auto exp = RangeVec(1050, 1052);
    run("from_eq_to_unbounded", 1050, 1050, 3, &exp);
  }

  // to < from : to not applied
  {
    auto exp = RangeVec(1090, 1091);
    run("to_lt_from_unbounded", 1090, 1080, 2, &exp);
  }

  // missing from (from=0): [0,1010) => starts at 1000
  {
    auto exp = RangeVec(1000, 1004);
    run("missing_from", 0, 1010, 5, &exp);
  }

  // missing to (to=0): [1095,+inf) => 1095..1100 (6)
  {
    // 注意：本 bench 还额外写入了第二段 3000..3010，因此无上界时会跨段继续返回。
    // from=1095, limit=10 => 1095..1100 (6) + 3000..3003 (4)
    std::vector<std::uint64_t> exp;
    auto a = RangeVec(1095, 1100);
    auto b = RangeVec(3000, 3003);
    exp.insert(exp.end(), a.begin(), a.end());
    exp.insert(exp.end(), b.begin(), b.end());
    run("missing_to", 1095, 0, 10, &exp);
  }

  // both missing: [0,+inf) => first N
  {
    auto exp = RangeVec(1000, 1003);
    run("missing_from_to", 0, 0, 4, &exp);
  }

  // cross segments (gap): [1095,3010) => 1095..1100 (6) + 3000..3009 (10)
  {
    std::vector<std::uint64_t> exp;
    auto a = RangeVec(1095, 1100);
    auto b = RangeVec(3000, 3009);
    exp.insert(exp.end(), a.begin(), a.end());
    exp.insert(exp.end(), b.begin(), b.end());
    run("cross_segments_gap", 1095, 3010, 100, &exp);
  }

  std::cout << "[DONE] all cases passed\n";
}

static int RunConcurrencyBench(ts::KVStoreTimeSeriesStore* store,
                               const Options& opt) {
  if (!store) Die("store is null");
  if (opt.threads <= 0) Die("--threads must be > 0");
  if (opt.requests_per_thread <= 0) Die("--requests-per-thread must be > 0");
  if (opt.limit <= 0) Die("--limit must be > 0 for concurrency mode");

  const int eff_limit = opt.limit;
  std::atomic<long long> mismatch_count{0};
  std::atomic<long long> requests_ok{0};
  std::atomic<long long> requests_failed{0};

  std::mutex fp_mu;
  bool fp_initialized = false;
  unsigned long long golden_fp = 0;

  auto worker = [&](int tid) {
    for (int i = 0; i < opt.requests_per_thread; ++i) {
      const auto blobs = Query(store, opt.video_id, opt.from_ms, opt.to_ms, eff_limit);
      const auto decoded = DecodeAll(blobs);

      std::string reason;
      if (!MinimalAssertForConcurrency(decoded, eff_limit, &reason)) {
        ++requests_failed;
        ++mismatch_count;
        std::cerr << "[concurrency] semantic mismatch tid=" << tid
                  << " req_idx=" << i
                  << " reason=" << reason
                  << " count=" << decoded.size() << "\n";
        continue;
      }

      std::int64_t first_timeline = 0;
      std::int64_t last_timeline = 0;
      int count = 0;
      const auto fp = FingerprintTimelines(decoded, &first_timeline, &last_timeline, &count);

      bool mismatch = false;
      unsigned long long expected_fp = 0;
      {
        std::lock_guard<std::mutex> lk(fp_mu);
        if (!fp_initialized) {
          fp_initialized = true;
          golden_fp = fp;
        }
        expected_fp = golden_fp;
        mismatch = (fp != golden_fp);
      }

      if (mismatch) {
        ++requests_failed;
        ++mismatch_count;
        std::cerr << "[concurrency] fingerprint mismatch tid=" << tid
                  << " req_idx=" << i
                  << " expected_fp=" << expected_fp
                  << " got_fp=" << fp
                  << " count=" << count
                  << " first_timeline_ms=" << first_timeline
                  << " last_timeline_ms=" << last_timeline
                  << "\n";
        continue;
      }

      ++requests_ok;
    }
  };

  std::vector<std::thread> threads;
  threads.reserve(static_cast<std::size_t>(opt.threads));
  for (int t = 0; t < opt.threads; ++t) {
    threads.emplace_back(worker, t);
  }
  for (auto& th : threads) {
    if (th.joinable()) th.join();
  }

  const long long total = static_cast<long long>(opt.threads) *
                          static_cast<long long>(opt.requests_per_thread);

  std::cout << "[CONCURRENCY] total_requests=" << total
            << " ok=" << requests_ok.load()
            << " failed=" << requests_failed.load()
            << " mismatch_count=" << mismatch_count.load()
            << " from_ms=" << opt.from_ms
            << " to_ms=" << opt.to_ms
            << " limit=" << opt.limit
            << "\n";

  return mismatch_count.load() == 0 ? 0 : 3;
}

}  // namespace

int main(int argc, char** argv) {
  Options opt;
  if (!ParseArgs(argc, argv, &opt)) {
    return 1;
  }

  // env overrides (lowest priority)
  if (const char* h = std::getenv("KVSTORE_HOST")) {
    if (opt.kv_host == "127.0.0.1" && *h) opt.kv_host = h;
  }
  if (const char* p = std::getenv("KVSTORE_PORT")) {
    if (opt.kv_port == 8800 && *p) opt.kv_port = std::stoi(p);
  }
  if (const char* t = std::getenv("KVSTORE_TIMEOUT_MS")) {
    if (opt.timeout_ms == 2000 && *t) opt.timeout_ms = std::stoi(t);
  }

  MaybeLoadConf(&opt);

  if (opt.video_id.empty()) {
    opt.video_id = std::string("bench_vid_") + NowMsStr();
  }

  std::cout << "[INFO] kv_host=" << opt.kv_host
            << " kv_port=" << opt.kv_port
            << " timeout_ms=" << opt.timeout_ms
            << " video_id=" << opt.video_id << "\n";

  ts::KVStoreTimeSeriesStore store;
  if (!store.Init(opt.kv_host, opt.kv_port, opt.timeout_ms)) {
    Die("KVStoreTimeSeriesStore::Init failed (is kvstore running?)");
  }

  // Required dataset: continuous timeline_ms: 1000..1100
  WriteContinuous(&store, opt.video_id, 1000, 1100, 42);

  // Extra: a second segment to validate "跨多段/有空洞" 查询
  WriteContinuous(&store, opt.video_id, 3000, 3010, 42);

  int rc = 0;
  if (opt.bench_mode == Options::BenchMode::kSemantic ||
      opt.bench_mode == Options::BenchMode::kBoth) {
    RunSemanticCases(&store, opt);
  }
  if (opt.bench_mode == Options::BenchMode::kConcurrency ||
      opt.bench_mode == Options::BenchMode::kBoth) {
    rc = RunConcurrencyBench(&store, opt);
  }
  return rc;
}
