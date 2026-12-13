#include <sys/socket.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <limits>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>

#include "gmock/gmock-matchers.h"
#include "gtest/gtest.h"

#include "tea/common/config.h"
#include "tea/compression/identity.h"
#include "tea/samovar/batcher.h"
#include "tea/samovar/network_layer/backoff.h"
#include "tea/samovar/network_layer/redis_client.h"
#include "tea/samovar/planner.h"
#include "tea/samovar/proto/samovar.pb.h"
#include "tea/samovar/single_queue_client.h"
#include "tea/samovar/utils.h"
#include "tea/util/cancel.h"
#include "teapot/teapot.pb.h"

namespace tea::samovar {

namespace {

std::string GetQueueName(int test_iter = 0) {
  return MakeSessionIdentifier(EmptyTable{}, "cluster", "session_id", "1234-5678", 0, test_iter, false);
}

static constexpr const char* metadata_prefix = "/samovar_meta";
static constexpr const char* checkpoint_prefix = "/checkpoint";
static constexpr const char* processing_queue_prefix = "/processing";
static constexpr const char* done_queue_prefix = "/done";
static constexpr const char* init_scan_prefix = "/init_scan";

std::vector<std::string> SplitKey(const std::string& key, char delim = '/') {
  std::vector<std::string> result = {""};

  for (size_t i = 1; i < key.size(); ++i) {
    if (key[i] == '/') {
      result.push_back("");
    } else {
      result.back().push_back(key[i]);
    }
  }
  if (result.back().empty()) {
    result.pop_back();
  }
  return result;
}

bool CheckRedisKey(const std::string& key) {
  if (key.substr(0, std::strlen(metadata_prefix)) == metadata_prefix) {
    return CheckRedisKey(key.substr(std::strlen(metadata_prefix)));
  }

  if (key.substr(0, std::strlen(checkpoint_prefix)) == checkpoint_prefix) {
    return CheckRedisKey(key.substr(std::strlen(checkpoint_prefix)));
  }

  if (key.substr(0, std::strlen(processing_queue_prefix)) == processing_queue_prefix) {
    return CheckRedisKey(key.substr(std::strlen(processing_queue_prefix)));
  }

  if (key.substr(0, std::strlen(done_queue_prefix)) == done_queue_prefix) {
    return CheckRedisKey(key.substr(std::strlen(done_queue_prefix)));
  }

  if (key.substr(0, std::strlen(init_scan_prefix)) == init_scan_prefix) {
    return CheckRedisKey(key.substr(std::strlen(init_scan_prefix)));
  }

  auto parts = SplitKey(key);
  if (parts.size() != 8) {
    return false;
  }

  if (parts[0] != "ws" && parts[0] != "tea") {
    return false;
  }
  std::vector<size_t> integer_keys = {1, parts.size() - 1, parts.size() - 2};
  for (auto index : integer_keys) {
    std::stoi(parts[index]);
  }

  if (parts[5] != "session_id") {
    return false;
  }

  if (parts[3] != "cluster") {
    return false;
  }

  if (parts[4] != "") {
    return false;
  }
  return true;
}

void CheckQueueIdentifiers() {
  auto client = RedisClient(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                            std::chrono::milliseconds(30000), std::chrono::milliseconds(30000));

  auto all_keys = client.SendRequest({"keys", "*"});
  for (size_t i = 0; i < all_keys.Get()->elements; ++i) {
    if (!CheckRedisKey(all_keys.Get()->element[i]->str)) {
      throw std::runtime_error(std::string("Incorrect part ") + all_keys.Get()->element[i]->str);
    }
  }
}  // namespace

void FlushServer() {
  auto simple_client = RedisClient(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                   std::chrono::milliseconds(30000), std::chrono::milliseconds(30000));
  simple_client.SendRequest({"FLUSHALL"});
}

void KillRedis() {
  [[maybe_unused]] int result = std::system("pkill redis-server");

  while (true) {
    try {
      auto simple_client = RedisClient(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                       std::chrono::milliseconds(30000), std::chrono::milliseconds(30000));
    } catch (const std::runtime_error& ex) {
      break;
    }
  }
}

void StartRedis() {
  [[maybe_unused]] int result = std::system("redis-server &");

  while (true) {
    try {
      auto simple_client = RedisClient(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                       std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
      break;
    } catch (const std::runtime_error& ex) {
    }
  }
}

TEST(RedisClient, NoRedis) {
  KillRedis();

  auto backoff = std::make_shared<NoBackoff>(30);
  try {
    auto redis_client =
        std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                             std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
    EXPECT_FALSE(true);
  } catch (const std::exception& ex) {
    EXPECT_EQ(std::string(ex.what()), "No available server redis");
  }
}

TEST(RedisClient, Test1) {
  StartRedis();
  FlushServer();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  auto client = SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()),
                                  GetQueueName(), "", 1, std::string(compression::kIdentityCompressorName),
                                  SamovarRole::kCoordinator, 0, backoff, backoff, true, 1, "", 0);

  client.FillFilesQueue({}, {}, {});
  EXPECT_FALSE(client.GetNextDataEntry());
  KillRedis();
}

TEST(RedisClient, QueryScansLimitDisabled) {
  StartRedis();
  FlushServer();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  const std::string query_scans_count_key = MakeQueryScansIdentifier("cluster", "session_id");

  auto first_client =
      SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()),
                        GetQueueName(), query_scans_count_key, 1, std::string(compression::kIdentityCompressorName),
                        SamovarRole::kCoordinator, 0, backoff, backoff, true, 1, "", 0);
  auto second_client =
      SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()),
                        GetQueueName(), query_scans_count_key, 1, std::string(compression::kIdentityCompressorName),
                        SamovarRole::kCoordinator, 0, backoff, backoff, true, 1, "", 0);

  KillRedis();
}

TEST(RedisClient, QueryScansLimitExceeded) {
  StartRedis();
  FlushServer();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  const std::string query_scans_count_key = MakeQueryScansIdentifier("cluster", "session_id");
  constexpr uint64_t kMaxScansPerQuery = 3;

  std::vector<std::shared_ptr<SingleQueueClient>> clients;
  for (int i = 0; i < static_cast<int>(kMaxScansPerQuery); ++i) {
    clients.emplace_back(std::make_shared<SingleQueueClient>(
        redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()), GetQueueName(),
        query_scans_count_key, 1, std::string(compression::kIdentityCompressorName), SamovarRole::kCoordinator,
        kMaxScansPerQuery, backoff, backoff, true, 1, "", 0));
  }

  try {
    auto client =
        SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()),
                          GetQueueName(), query_scans_count_key, 1, std::string(compression::kIdentityCompressorName),
                          SamovarRole::kCoordinator, kMaxScansPerQuery, backoff, backoff, true, 1, "", 0);
    EXPECT_FALSE(true);
  } catch (const std::exception& ex) {
    EXPECT_NE(std::string(ex.what()).find("Query exceeds Samovar scan limit"), std::string::npos);
  }

  KillRedis();
}

TEST(RedisClient, QueryTotalBytesReadLimitDisabled) {
  StartRedis();
  FlushServer();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  const std::string query_total_bytes_read_key = MakeQueryTotalBytesReadIdentifier("cluster", "session_id");

  auto client =
      SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()),
                        GetQueueName(), "", 1, std::string(compression::kIdentityCompressorName),
                        SamovarRole::kCoordinator, 0, backoff, backoff, true, 1, query_total_bytes_read_key, 0);

  // disabled limit (max_total_s3_bytes_read == 0) must not throw regardless of how much is reported.
  client.AddBytesRead(1ull << 60);
  client.GetNextDataEntry();

  KillRedis();
}

TEST(RedisClient, QueryTotalBytesReadLimitExceeded) {
  StartRedis();
  FlushServer();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  const std::string query_total_bytes_read_key = MakeQueryTotalBytesReadIdentifier("cluster", "session_id");
  constexpr uint64_t kMaxBytesReadPerQuery = 100;

  auto client = SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()),
                                  GetQueueName(), "", 1, std::string(compression::kIdentityCompressorName),
                                  SamovarRole::kCoordinator, 0, backoff, backoff, true, 1, query_total_bytes_read_key,
                                  kMaxBytesReadPerQuery);

  client.AddBytesRead(kMaxBytesReadPerQuery);
  client.GetNextDataEntry();

  try {
    client.AddBytesRead(1);
    client.GetNextDataEntry();
    EXPECT_FALSE(true);
  } catch (const std::exception& ex) {
    EXPECT_NE(std::string(ex.what()).find("Query exceeds Samovar total bytes read from S3 limit"), std::string::npos);
  }

  KillRedis();
}

class RedisXReadTest : public testing::Test {
 protected:
  void SetUp() override {
    StartRedis();
    FlushServer();
  }

  void TearDown() override { KillRedis(); }

  const std::vector<Endpoint> endpoints_{{.host = "127.0.0.1", .port = kDefaultPort}};
};

TEST_F(RedisXReadTest, ReadsPublishedMetadata) {
  using namespace std::chrono_literals;
  SamovarRedisClient writer(endpoints_, 1s, 1s);
  SamovarRedisClient reader(endpoints_, 1s, 1s);
  const auto key = std::string(metadata_prefix) + GetQueueName();
  samovar::ScanMetadata metadata;
  metadata.mutable_file_list()->add_filenames("s3://bucket/part.parquet");
  const auto payload = metadata.SerializeAsString();

  writer.SetStreamCell(key, payload, 60s);

  EXPECT_EQ(reader.GetCellWithTimeout(key, 1s), payload);
}

TEST_F(RedisXReadTest, ReturnsNulloptAfterBlockTimeout) {
  using namespace std::chrono_literals;
  SamovarRedisClient reader(endpoints_, 500ms, 1s);
  constexpr auto block_timeout = 750ms;

  const auto started = std::chrono::steady_clock::now();
  EXPECT_EQ(reader.GetCellWithTimeout("missing_metadata", block_timeout), std::nullopt);
  EXPECT_GE(std::chrono::steady_clock::now() - started, block_timeout);
}

TEST_F(RedisXReadTest, RestoresSocketTimeoutAfterXRead) {
  using namespace std::chrono_literals;
  class InspectableRedisClient : public RedisClient {
   public:
    using RedisClient::RedisClient;

    std::chrono::microseconds GetSocketTimeout(int option) const {
      timeval timeout{};
      socklen_t size = sizeof(timeout);
      EXPECT_EQ(getsockopt(redis_context_->fd, SOL_SOCKET, option, &timeout, &size), 0);
      return std::chrono::seconds(timeout.tv_sec) + std::chrono::microseconds(timeout.tv_usec);
    }
  };

  InspectableRedisClient client(endpoints_, 500ms, 1s);
  const auto read_timeout = client.GetSocketTimeout(SO_RCVTIMEO);
  const auto write_timeout = client.GetSocketTimeout(SO_SNDTIMEO);
  constexpr auto block_timeout = 750ms;

  auto reply = client
                   .SendBlockingRequest(
                       {"XREAD", "BLOCK", std::to_string(block_timeout.count()), "STREAMS", "missing_metadata", "0-0"},
                       block_timeout)
                   .Get();
  ASSERT_TRUE(reply);
  EXPECT_EQ(reply->type, REDIS_REPLY_NIL);
  EXPECT_EQ(client.GetSocketTimeout(SO_RCVTIMEO), read_timeout);
  EXPECT_EQ(client.GetSocketTimeout(SO_SNDTIMEO), write_timeout);
}

TEST_F(RedisXReadTest, SocketTimeoutMatchesGet) {
  using namespace std::chrono_literals;
  SamovarRedisClient get_client(endpoints_, 200ms, 1s);
  SamovarRedisClient xread_client(endpoints_, 200ms, 1s);
  RedisClient control(endpoints_, 1s, 1s);
  const std::string key = std::string(metadata_prefix) + GetQueueName();
  auto pause_reply = control.SendRequest({"CLIENT", "PAUSE", "5000"}).Get();
  ASSERT_TRUE(pause_reply);
  ASSERT_EQ(pause_reply->type, REDIS_REPLY_STATUS);

  std::string get_error;
  try {
    get_client.GetCell(key);
    FAIL() << "GET must time out while Redis pauses commands";
  } catch (const std::runtime_error& error) {
    get_error = error.what();
  }
  ASSERT_THAT(get_error, testing::StartsWith("Can not get cell " + key + ": "));
  EXPECT_THAT([&] { xread_client.GetCellWithTimeout(key, 100ms); },
              testing::ThrowsMessage<std::runtime_error>(testing::Eq(get_error)));
}

TEST_F(RedisXReadTest, WrongTypeMatchesGet) {
  using namespace std::chrono_literals;
  SamovarRedisClient client(endpoints_, 1s, 1s);
  const std::string key = std::string(metadata_prefix) + GetQueueName();
  const std::string message =
      "Can not get cell " + key + ": WRONGTYPE Operation against a key holding the wrong kind of value";

  client.SetStreamCell(key, "metadata", 60s);
  EXPECT_THAT([&] { client.GetCell(key); }, testing::ThrowsMessage<std::runtime_error>(testing::Eq(message)));
  client.SetCell(key, "metadata", 60s);
  EXPECT_THAT([&] { client.GetCellWithTimeout(key, 500ms); },
              testing::ThrowsMessage<std::runtime_error>(testing::Eq(message)));
}

TEST_F(RedisXReadTest, RetryExhaustionMatchesGet) {
  using namespace std::chrono_literals;
  auto redis_client = std::make_shared<SamovarRedisClient>(endpoints_, 1s, 1s);
  auto batcher = std::make_shared<Batcher>(redis_client, std::make_shared<ConstantBatchSizeScheduler>(1));
  const CancelToken cancel_token;
  const std::string message = "Samovar: wait_meta_from_coordinator (query cancelled)";
  const auto queue = GetQueueName();

  for (const bool use_xread : {false, true}) {
    SCOPED_TRACE(use_xread);
    auto backoff = std::make_shared<NoBackoff>(2);
    SingleQueueClient client(redis_client, batcher, 60s, queue, "", 1,
                             std::string(compression::kIdentityCompressorName), SamovarRole::kCoordinator, 0, backoff,
                             backoff, false, 1, "", 0,
                             {.use_xread_for_scan_metadata = use_xread,
                              .stream_cancel_token = &cancel_token,
                              .stream_max_reads = 2,
                              .stream_timeout = 100ms});
    EXPECT_THAT([&] { client.GetPlannedMetadata(); }, testing::ThrowsMessage<std::runtime_error>(testing::Eq(message)));
  }
}

TEST(RedisClient, SendPipeline) {
  StartRedis();
  FlushServer();

  RedisClient redis_client({Endpoint{.host = "0.0.0.0", .port = kDefaultPort}}, std::chrono::milliseconds(30000),
                           std::chrono::milliseconds(3000));

  int64_t reqs_before = redis_client.GetRequestCount();

  std::vector<std::vector<std::string>> pipeline = {
      {"SET", "pipe_k1", "val1"}, {"SET", "pipe_k2", "val2"}, {"GET", "pipe_k1"},
      {"GET", "pipe_k2"},         {"INCR", "pipe_counter"},   {"INCR", "pipe_counter"},
  };

  auto replies = redis_client.SendPipeline(pipeline);
  int64_t reqs_after = redis_client.GetRequestCount();

  EXPECT_EQ(reqs_after - reqs_before, 1);
  ASSERT_EQ(replies.size(), 6);

  EXPECT_EQ(replies[0].Get()->type, REDIS_REPLY_STATUS);
  EXPECT_EQ(replies[1].Get()->type, REDIS_REPLY_STATUS);

  EXPECT_EQ(replies[2].Get()->type, REDIS_REPLY_STRING);
  EXPECT_EQ(std::string(replies[2].Get()->str, replies[2].Get()->len), "val1");

  EXPECT_EQ(replies[3].Get()->type, REDIS_REPLY_STRING);
  EXPECT_EQ(std::string(replies[3].Get()->str, replies[3].Get()->len), "val2");

  EXPECT_EQ(replies[4].Get()->type, REDIS_REPLY_INTEGER);
  EXPECT_EQ(replies[4].Get()->integer, 1);

  EXPECT_EQ(replies[5].Get()->type, REDIS_REPLY_INTEGER);
  EXPECT_EQ(replies[5].Get()->integer, 2);

  KillRedis();
}

TEST(RedisClient, ConstructorPipelining) {
  StartRedis();
  FlushServer();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  const std::string query_scans_count_key = MakeQueryScansIdentifier("cluster", "session_id");

  int64_t reqs_before = redis_client->GetRequestCount();
  auto follower_client = std::make_shared<SingleQueueClient>(
      redis_client, batcher, std::chrono::seconds(60), GetQueueName(1), query_scans_count_key, 1,
      std::string(compression::kIdentityCompressorName), SamovarRole::kFollower, 100, backoff, backoff, true, 1, "", 0);
  int64_t reqs_after = redis_client->GetRequestCount();

  EXPECT_EQ(reqs_after - reqs_before, 1);
  EXPECT_EQ(redis_client->GetNumericCell(query_scans_count_key), 1);
  EXPECT_EQ(redis_client->GetNumericCell(std::string(checkpoint_prefix) + GetQueueName(1)), 1);
  EXPECT_EQ(redis_client->GetNumericCell(std::string(init_scan_prefix) + GetQueueName(1)), 1);

  reqs_before = redis_client->GetRequestCount();
  auto coord_client =
      std::make_shared<SingleQueueClient>(redis_client, batcher, std::chrono::seconds(60), GetQueueName(2),
                                          query_scans_count_key, 1, std::string(compression::kIdentityCompressorName),
                                          SamovarRole::kCoordinator, 100, backoff, backoff, true, 1, "", 0);
  reqs_after = redis_client->GetRequestCount();

  EXPECT_EQ(reqs_after - reqs_before, 1);
  EXPECT_EQ(redis_client->GetNumericCell(query_scans_count_key), 2);

  reqs_before = redis_client->GetRequestCount();
  auto no_check_client =
      std::make_shared<SingleQueueClient>(redis_client, batcher, std::chrono::seconds(60), GetQueueName(3),
                                          query_scans_count_key, 1, std::string(compression::kIdentityCompressorName),
                                          SamovarRole::kCoordinator, 0, backoff, backoff, true, 1, "", 0);
  reqs_after = redis_client->GetRequestCount();

  EXPECT_EQ(reqs_after - reqs_before, 0);

  KillRedis();
}

TEST(RedisClient, MultiThreading) {
  StartRedis();
  FlushServer();

  unsigned int seed = 123;
  const size_t num_segments = 3;
  const size_t num_tests = 10;
  const size_t num_fragments = 10;

  std::mt19937 generator(seed);
  std::uniform_int_distribution<int> distribution(0, 100000);
  CancelToken cancel_token;

  for (size_t test_iter = 0; test_iter < num_tests; ++test_iter) {
    std::vector<std::thread> workers;
    for (size_t i = 0; i < num_segments; ++i) {
      auto task_worker = [segment_id = i, num_fragments, test_iter, &cancel_token]() {
        auto backoff = std::make_shared<LinearBackoff>(30, std::chrono::seconds(1), cancel_token);
        auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
        auto redis_client = std::make_shared<SamovarRedisClient>(
            std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}}, std::chrono::milliseconds(3000),
            std::chrono::milliseconds(3000));
        auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
        auto client = SingleQueueClient(
            redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()), GetQueueName(test_iter),
            "", num_segments, std::string(compression::kIdentityCompressorName), SamovarRole::kCoordinator, 0, backoff,
            backoff, true, 1, "", 0);

        if (segment_id == 0) {
          samovar::ScanMetadata scan_metadata;
          std::vector<samovar::AnnotatedDataEntry> data_entries;
          for (size_t fragment_id = 0; fragment_id < num_fragments; ++fragment_id) {
            auto* partition = scan_metadata.add_partitions();
            partition->add_layers();
            samovar::AnnotatedDataEntry data_entry;
            data_entry.set_layer_id(0);
            data_entry.set_partition_id(fragment_id);
            auto* segment = data_entry.mutable_data_entry()->add_segments();
            segment->set_length(fragment_id);
            segment->set_offset(fragment_id);
            *data_entry.mutable_data_entry()->mutable_entry()->mutable_file_path() = "aaaaaa";
            data_entries.push_back(data_entry);
          }
          samovar::FileList file_list;
          file_list.add_filenames("aaaaaa");
          client.FillFilesQueue(std::move(scan_metadata), std::move(file_list), std::move(data_entries));
          CheckQueueIdentifiers();
        }

        client.GetPlannedMetadata();

        std::vector<int> worker_fragments;
        while (true) {
          auto entry = client.GetNextDataEntry();

          if (!entry) {
            break;
          }
          worker_fragments.push_back(entry->data_entry().segments()[0].length());
        }

        {
          int prev_fragment_id = -1e9;
          for (auto fragment_id : worker_fragments) {
            EXPECT_LT(prev_fragment_id, fragment_id);
            EXPECT_LE(0, fragment_id);
            EXPECT_LT(fragment_id, num_fragments);
            prev_fragment_id = fragment_id;
          }
        }
      };

      workers.emplace_back(task_worker);
    }

    for (auto& worker : workers) {
      worker.join();
    }
  }
  KillRedis();
}

#if 0

TEST(RedisClient, Cache) {
  unsigned int seed = 42;

  std::mt19937 generator(seed);
  std::uniform_int_distribution<int> distribution(3, 100000);

  teapot::MetadataRequest request;
  request.set_segment_count(distribution(generator));
  request.set_segment_id(2);
  request.set_table_id("table_" + std::to_string(distribution(generator)));

  auto client = RedisFragmentsClient("0.0.0.0", std::chrono::seconds(std::numeric_limits<int32_t>::max()));
  client.CleanCache(request);

  {
    auto response = client.GetCache(request);
    EXPECT_FALSE(response);
  }
  {
    teapot::MetadataResponse response;

    teapot::Fragment fragment;
    *fragment.mutable_path() = "aaaaaa";
    fragment.set_length(23);
    fragment.set_position(14);
    response.mutable_result()->add_fragments()->CopyFrom(std::move(fragment));

    client.SetCache(request, response);
  }

  {
    auto response = client.GetCache(request);
    EXPECT_TRUE(response);
    EXPECT_EQ(response.value().result().fragments().size(), 1);
    EXPECT_EQ(response.value().result().fragments()[0].path(), "aaaaaa");
    EXPECT_EQ(response.value().result().fragments()[0].position(), 14);
    EXPECT_EQ(response.value().result().fragments()[0].length(), 23);
  }
}

#endif

TEST(RedisClient, NoServer) {
  uint16_t some_incorrect_port = 4242;
  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  EXPECT_THROW(std::make_shared<SamovarRedisClient>(
                   std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = some_incorrect_port}},
                   std::chrono::milliseconds(30000), std::chrono::milliseconds(3000)),
               std::runtime_error);
}

TEST(RedisClient, FailServer) {
  StartRedis();
  FlushServer();

  unsigned int seed = 123;
  const size_t num_segments = 3;
  const size_t num_tests = 2;
  const size_t num_fragments = 10;

  std::mt19937 generator(seed);
  std::uniform_int_distribution<int> distribution(0, 100000);

  std::mutex kill_mutex;
  for (size_t test_iter = 0; test_iter < num_tests; ++test_iter) {
    std::vector<std::thread> workers;
    bool was_killed = false;

    auto do_with_kill_check = [&](const std::function<void()>& operation) -> bool {
      std::lock_guard lock(kill_mutex);
      if (was_killed) {
        EXPECT_THROW(operation(), std::runtime_error);
        return true;
      } else {
        operation();
        return false;
      }
    };

    CancelToken cancel_token;

    for (size_t i = 0; i < num_segments; ++i) {
      auto task_worker = [segment_id = i, num_fragments, &do_with_kill_check, &kill_mutex, &was_killed, &cancel_token,
                          num_segments]() {
        auto backoff = std::make_shared<LinearBackoff>(30, std::chrono::milliseconds(300), cancel_token);
        auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
        std::shared_ptr<SamovarRedisClient> redis_client;
        if (do_with_kill_check([&]() {
              redis_client = std::make_shared<SamovarRedisClient>(
                  std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                  std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
            })) {
          return;
        }
        auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
        std::shared_ptr<SingleQueueClient> client;

        try {
          client = std::make_shared<SingleQueueClient>(
              redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()), GetQueueName(), "",
              num_segments, std::string(compression::kIdentityCompressorName), SamovarRole::kCoordinator, 0, backoff,
              backoff, true, 1, "", 0);
        } catch (const std::runtime_error& ex) {
          std::lock_guard lock(kill_mutex);
          EXPECT_TRUE(was_killed);
          return;
        }

        if (segment_id == 0) {
          samovar::ScanMetadata scan_metadata;
          std::vector<samovar::AnnotatedDataEntry> data_entries;
          for (size_t fragment_id = 0; fragment_id < num_fragments; ++fragment_id) {
            auto* partition = scan_metadata.add_partitions();
            partition->add_layers();
            samovar::AnnotatedDataEntry data_entry;
            data_entry.set_layer_id(0);
            data_entry.set_partition_id(fragment_id);
            auto* segment = data_entry.mutable_data_entry()->add_segments();
            segment->set_length(fragment_id);
            segment->set_offset(fragment_id);
            *data_entry.mutable_data_entry()->mutable_entry()->mutable_file_path() = "aaaaaa";
            data_entries.push_back(data_entry);
          }

          samovar::FileList file_list;
          file_list.add_filenames("aaaaaa");
          if (do_with_kill_check([&]() {
                client->FillFilesQueue(std::move(scan_metadata), std::move(file_list), std::move(data_entries));
              })) {
            return;
          }
        }

        try {
          client->GetPlannedMetadata();
        } catch (const std::runtime_error& ex) {
          std::lock_guard lock(kill_mutex);
          EXPECT_TRUE(was_killed);
        }

        std::vector<int> worker_fragments;
        while (true) {
          std::optional<samovar::AnnotatedDataEntry> entry;
          {
            std::lock_guard lock(kill_mutex);
            if (was_killed) {
              return;
            }
            try {
              entry = client->GetNextDataEntry();
            } catch (const std::runtime_error& ex) {
              EXPECT_TRUE(was_killed);
            }
          }

          if (!entry) {
            break;
          }
          worker_fragments.push_back(entry->data_entry().segments()[0].length());
        }

        {
          int prev_fragment_id = -1e9;
          for (auto fragment_id : worker_fragments) {
            EXPECT_LT(prev_fragment_id, fragment_id);
            EXPECT_LE(0, fragment_id);
            EXPECT_LT(fragment_id, num_fragments);
            prev_fragment_id = fragment_id;
          }
        }
      };

      workers.emplace_back(task_worker);
    }
    workers.emplace_back([&]() {
      std::lock_guard lock(kill_mutex);

      was_killed = true;

      KillRedis();
    });
    for (auto& worker : workers) {
      worker.join();
    }
    StartRedis();
    FlushServer();
  }
  KillRedis();
}

TEST(RedisClient, DeleteCells) {
  StartRedis();
  FlushServer();

  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));

  redis_client->SetCell("key1", "val1", std::chrono::seconds(60));
  redis_client->SetCell("key2", "val2", std::chrono::seconds(60));
  redis_client->SetCell("key3", "val3", std::chrono::seconds(60));

  EXPECT_EQ(redis_client->GetCell("key1"), "val1");
  EXPECT_EQ(redis_client->GetCell("key2"), "val2");
  EXPECT_EQ(redis_client->GetCell("key3"), "val3");

  int64_t req_count_before = redis_client->GetRequestCount();

  redis_client->DeleteCells({"key1", "key2", "key3"});

  EXPECT_EQ(redis_client->GetRequestCount(), req_count_before + 1);

  EXPECT_FALSE(redis_client->GetCell("key1").has_value());
  EXPECT_FALSE(redis_client->GetCell("key2").has_value());
  EXPECT_FALSE(redis_client->GetCell("key3").has_value());

  req_count_before = redis_client->GetRequestCount();
  redis_client->DeleteCells({});
  EXPECT_EQ(redis_client->GetRequestCount(), req_count_before);

  KillRedis();
}

class ScanMetadataEmbeddedFileListTest : public testing::TestWithParam<std::string> {};

TEST_P(ScanMetadataEmbeddedFileListTest, EmbeddedFileList) {
  StartRedis();
  FlushServer();

  const auto& compressor_name = GetParam();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  const std::string queue_name = GetQueueName(99);

  const std::vector<std::string> test_files = {"s3://bucket/table/part-00000.parquet",
                                               "s3://bucket/table/part-00001.parquet",
                                               "s3://bucket/table/part-00002.parquet"};

  {
    auto coordinator =
        SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()), queue_name,
                          "", 2, compressor_name, SamovarRole::kCoordinator, 0, backoff, backoff, false, 1, "", 0);

    samovar::ScanMetadata scan_metadata;
    auto* partition = scan_metadata.add_partitions();
    partition->add_layers();

    samovar::FileList file_list;
    for (const auto& file : test_files) {
      file_list.add_filenames(file);
    }

    coordinator.FillFilesQueue(std::move(scan_metadata), std::move(file_list), {});
  }

  {
    auto simple_client = RedisClient(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                     std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
    auto all_keys = simple_client.SendRequest({"keys", "*"});
    bool found_meta = false;
    for (size_t i = 0; i < all_keys.Get()->elements; ++i) {
      std::string key = all_keys.Get()->element[i]->str;
      if (key.find("/samovar_meta") != std::string::npos) {
        found_meta = true;
      }
    }
    EXPECT_TRUE(found_meta);
    auto encoded = redis_client->GetCell(std::string(metadata_prefix) + queue_name);
    if (encoded) {
      samovar::ScanMetadata metadata;
      EXPECT_TRUE(metadata.ParseFromString(*encoded));
      const auto& file_list = metadata.file_list();
      if (compressor_name == compression::kIdentityCompressorName) {
        EXPECT_EQ(file_list.filenames_size(), static_cast<int>(test_files.size()));
        EXPECT_TRUE(file_list.compressed_representation().empty());
      } else {
        EXPECT_EQ(file_list.filenames_size(), 0);
        EXPECT_FALSE(file_list.compressed_representation().empty());
      }
    } else {
      ADD_FAILURE() << "Missing scan metadata";
    }
  }

  {
    auto follower =
        SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()), queue_name,
                          "", 2, compressor_name, SamovarRole::kFollower, 0, backoff, backoff, false, 1, "", 0);

    const auto& meta = follower.GetPlannedMetadata();
    EXPECT_TRUE(meta.has_file_list());
    EXPECT_EQ(meta.file_list().filenames_size(), static_cast<int>(test_files.size()));

    const auto& files = follower.GetFileList();
    EXPECT_EQ(files.filenames_size(), static_cast<int>(test_files.size()));
    for (int i = 0; i < static_cast<int>(test_files.size()); ++i) {
      EXPECT_EQ(files.filenames(i), test_files[i]);
    }
  }

  KillRedis();
}

INSTANTIATE_TEST_SUITE_P(Codecs, ScanMetadataEmbeddedFileListTest, testing::Values("identity", "lz4", "snappy"));

TEST(SamovarDistributedMetadata, ManifestsQueue) {
  StartRedis();
  FlushServer();

  auto backoff = std::make_shared<NoBackoff>(30);
  auto batch_size_scheduler = std::make_shared<ConstantBatchSizeScheduler>(1);
  auto redis_client =
      std::make_shared<SamovarRedisClient>(std::vector<Endpoint>{Endpoint{.host = "0.0.0.0", .port = kDefaultPort}},
                                           std::chrono::milliseconds(30000), std::chrono::milliseconds(3000));
  auto batcher = std::make_shared<Batcher>(redis_client, batch_size_scheduler);
  const std::string queue_name = GetQueueName(100);
  const std::string compressor_name = std::string(compression::kIdentityCompressorName);

  const std::vector<std::string> manifest_paths = {"s3://bucket/table/metadata/v1.m3",
                                                   "s3://bucket/table/metadata/v2.m3"};

  {
    auto producer =
        SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()), queue_name,
                          "", 2, compressor_name, SamovarRole::kCoordinator, 0, backoff, backoff, false, 1, "", 0);

    samovar::ScanMetadata scan_metadata;
    scan_metadata.add_partitions()->add_layers();

    std::vector<samovar::ManifestList> manifests;
    for (const auto& manifest_path : manifest_paths) {
      samovar::ManifestList manifest;
      manifest.set_file_path(manifest_path);
      manifests.push_back(std::move(manifest));
    }

    producer.FillManifestsQueue(std::move(scan_metadata), manifests);
  }

  {
    // What is actually stored in the metadata cell: distributed mode is on, file list is absent
    auto raw_metadata = redis_client->GetCell(std::string(metadata_prefix) + queue_name);
    ASSERT_TRUE(raw_metadata.has_value());
    samovar::ScanMetadata stored_metadata;
    ASSERT_TRUE(stored_metadata.ParseFromString(raw_metadata.value()));
    EXPECT_TRUE(stored_metadata.use_distributed_metadata_processing());
    EXPECT_FALSE(stored_metadata.has_file_list());
  }

  {
    auto consumer =
        SingleQueueClient(redis_client, batcher, std::chrono::seconds(std::numeric_limits<int32_t>::max()), queue_name,
                          "", 2, compressor_name, SamovarRole::kFollower, 0, backoff, backoff, false, 1, "", 0);

    const auto& planned_metadata = consumer.GetPlannedMetadata();
    EXPECT_TRUE(planned_metadata.use_distributed_metadata_processing());
    EXPECT_FALSE(planned_metadata.has_file_list());

    // file list is not used in distributed mode and must not blow up
    EXPECT_EQ(consumer.GetFileList().filenames_size(), 0);

    for (const auto& manifest_path : manifest_paths) {
      auto manifest = consumer.GetNextManifest();
      ASSERT_TRUE(manifest.has_value());
      EXPECT_EQ(manifest->file_path(), manifest_path);
    }
    EXPECT_FALSE(consumer.GetNextManifest().has_value());
  }

  KillRedis();
}

}  // namespace

}  // namespace tea::samovar
