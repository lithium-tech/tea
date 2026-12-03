#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "tea/compression/compressor.h"
#include "tea/samovar/batcher.h"
#include "tea/samovar/network_layer/backoff.h"
#include "tea/samovar/network_layer/samovar_client.h"
#include "tea/samovar/proto/samovar.pb.h"
#include "tea/util/measure.h"

namespace tea::samovar {

enum class SamovarMetrics {
  kResponseTime,
  kRequestCount,
  kErrorsCount,
  kSyncTime,
};

enum class SamovarRole {
  kCoordinator,
  kFollower,
};

struct MetadataWaitOptions {
  const CancelToken* stream_cancel_token = nullptr;
  unsigned int stream_max_reads = 0;
};

class SingleQueueClient {
 public:
  explicit SingleQueueClient(std::shared_ptr<ISamovarClient> client, std::shared_ptr<Batcher> batcher,
                             std::chrono::seconds ttl_seconds, const std::string& queue_id,
                             const std::string& query_scans_count_key, int segment_count,
                             const std::string& compressor_name, SamovarRole role, uint64_t max_query_segment_scans,
                             std::shared_ptr<IBackoff> sync_backoff, std::shared_ptr<IBackoff> metadata_backoff,
                             bool need_sync_on_init, uint32_t queue_push_batch_size,
                             const std::string& query_total_bytes_read_key, uint64_t max_total_s3_bytes_read,
                             MetadataWaitOptions metadata_wait = {});

  std::optional<samovar::AnnotatedDataEntry> GetNextDataEntry();
  std::optional<samovar::ManifestList> GetNextManifest();

  const samovar::ScanMetadata& GetPlannedMetadata();
  const samovar::FileList& GetFileList();

  void AppendToFilesQueue(std::vector<samovar::AnnotatedDataEntry>&& additional_data_entries);

  void FillFilesQueue(samovar::ScanMetadata&& scan_metadata, samovar::FileList&& file_list,
                      std::vector<samovar::AnnotatedDataEntry>&& additional_data_entries);

  void FillManifestsQueue(samovar::ScanMetadata&& scan_metadata, const std::vector<samovar::ManifestList>&);
  void WaitForManifestsQueue();

  std::string GetQueueId() const { return queue_id_; }

  int64_t GetMetricValue(SamovarMetrics metric) const;

  ~SingleQueueClient();

  void OnStaticBalancingProcessingEnd();

  void AddBytesRead(uint64_t bytes_delta) { pending_bytes_read_.fetch_add(bytes_delta, std::memory_order_relaxed); }

 private:
  void CheckTotalBytesReadLimit();

  std::vector<std::string> AllCells();

  void ClearCells();
  void SetMetadata(const std::string& value);
  std::string WaitForMetadata();

  void OnProcessingEnd();

  void FillCommonInfo(samovar::ScanMetadata&& scan_metadata, samovar::FileList&& file_list);

  mutable std::shared_ptr<ISamovarClient> client_;
  std::shared_ptr<Batcher> batcher_;
  std::chrono::seconds ttl_seconds_;

  std::string queue_id_;

  static constexpr const char* metadata_prefix = "/samovar_meta";
  static constexpr const char* file_list_prefix = "/file_list";
  static constexpr const char* init_scan_prefix = "/init_scan";
  static constexpr const char* checkpoint_prefix = "/checkpoint";
  static constexpr const char* manifest_queue_prefix = "/manifest";
  static constexpr const char* manifest_sync_prefix = "/manifest_sync";

  std::optional<std::string> init_scan_cell_;
  std::optional<std::string> checkpoint_cell_;
  std::optional<std::string> metadata_cell_;
  std::optional<std::string> file_list_cell_;

  std::optional<samovar::ScanMetadata> cached_result_metadata;
  std::optional<samovar::FileList> file_list;

  std::string GetInitScanCell();
  std::string GetCheckpointCell();
  std::string GetMetadataCell();
  std::string GetFileListCell();
  std::string GetManifestCell();
  std::string GetManifestsSyncScanCell();

  compression::CompressorPtr compressor;
  SamovarRole role_;

  std::shared_ptr<IBackoff> metadata_backoff_;

  bool need_sync_on_init_ = false;
  std::shared_ptr<IBackoff> sync_backoff_;
  DurationTicks total_sync_time_ = 0;
  MetadataWaitOptions metadata_wait_;

  bool cleared_ = false;
  int segment_count_ = 0;

  const uint32_t queue_push_batch_size_ = 1;

  std::string query_total_bytes_read_key_;
  uint64_t max_total_s3_bytes_read_ = 0;

  std::atomic<uint64_t> pending_bytes_read_ = 0;
};

}  // namespace tea::samovar
