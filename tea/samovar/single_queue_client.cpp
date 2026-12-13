#include "tea/samovar/single_queue_client.h"

#include <algorithm>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>

#include "tea/compression/compression_registry.h"
#include "tea/compression/identity.h"
#include "tea/observability/tea_log.h"
#include "tea/samovar/network_layer/backoff.h"
#include "tea/samovar/network_layer/samovar_client.h"
#include "tea/samovar/proto/samovar.pb.h"
#include "tea/samovar/utils.h"
#include "tea/util/measure.h"

namespace tea::samovar {

namespace {
void SyncSegments(std::shared_ptr<ISamovarClient> client, const std::string& cell_name, int segment_count,
                  std::shared_ptr<IBackoff> backoff, const std::string& msg) {
  DoWithRetries<std::monostate>(
      [&]() -> std::optional<std::monostate> {
        std::optional<int> result = client->GetNumericCell(cell_name);
        if (result && result.value() == segment_count) {
          return std::monostate{};
        }
        return std::nullopt;
      },
      backoff, msg);
}

void CheckQueryTotalBytesReadLimit(std::shared_ptr<ISamovarClient> client,
                                   const std::string& query_total_bytes_read_key, std::chrono::seconds ttl_seconds,
                                   uint64_t max_total_s3_bytes_read, uint64_t bytes_delta) {
  if (max_total_s3_bytes_read == 0) {
    return;
  }
  const int64_t total_bytes_read = client->IncreaseNumericCellBy(query_total_bytes_read_key, bytes_delta);
  client->UpdateTTL(query_total_bytes_read_key, ttl_seconds);
  if (static_cast<uint64_t>(total_bytes_read) <= max_total_s3_bytes_read) {
    return;
  }
  throw std::runtime_error("Query exceeds Samovar total bytes read from S3 limit: " + std::to_string(total_bytes_read) +
                           " bytes read (limit is " + std::to_string(max_total_s3_bytes_read) +
                           "). Consider simplifying the query or splitting it into separate queries");
}
}  // namespace

SingleQueueClient::SingleQueueClient(std::shared_ptr<ISamovarClient> client, std::shared_ptr<Batcher> batcher,
                                     std::chrono::seconds ttl_seconds, const std::string& queue_id,
                                     const std::string& query_scans_count_key, int segment_count,
                                     const std::string& compressor_name, SamovarRole role,
                                     uint64_t max_query_segment_scans, std::shared_ptr<IBackoff> sync_backoff,
                                     std::shared_ptr<IBackoff> metadata_backoff, bool need_sync_on_init,
                                     uint32_t queue_push_batch_size, const std::string& query_total_bytes_read_key,
                                     uint64_t max_total_s3_bytes_read, MetadataWaitOptions metadata_wait)
    : client_(client),
      batcher_(batcher),
      ttl_seconds_(ttl_seconds),
      queue_id_(queue_id),
      compressor(compression::CompressorFactory().GetCompressor(compressor_name)),
      role_(role),
      metadata_backoff_(metadata_backoff),
      need_sync_on_init_(need_sync_on_init),
      sync_backoff_(sync_backoff),
      metadata_wait_(metadata_wait),
      segment_count_(segment_count),
      queue_push_batch_size_(queue_push_batch_size),
      query_total_bytes_read_key_(query_total_bytes_read_key),
      max_total_s3_bytes_read_(max_total_s3_bytes_read) {
  const bool check_query_scans = (max_query_segment_scans > 0 && !query_scans_count_key.empty());

  // role semantics in context of SingleQueueClient class:
  // kCoordinator means that segment will write metadata
  // kFollower means that:
  // * segment will write write and read metadata
  // * or segment will read metadata
  std::vector<std::string> cells_to_register;
  if (role == SamovarRole::kFollower) {
    cells_to_register.push_back(GetCheckpointCell());
    cells_to_register.push_back(GetInitScanCell());
  }

  if (check_query_scans || !cells_to_register.empty()) {
    const int scans_count =
        client_->RegisterSegment(query_scans_count_key, cells_to_register, ttl_seconds_, check_query_scans);
    if (check_query_scans && static_cast<uint64_t>(scans_count) > max_query_segment_scans) {
      throw std::runtime_error("Query exceeds Samovar scan limit: " + std::to_string(scans_count) +
                               " scans started (limit is " + std::to_string(max_query_segment_scans) +
                               "). Consider simplifying the query, reducing the number of JOIN/UNION ALL operators, "
                               "or splitting it into separate queries");
    }
  }
}

void SingleQueueClient::WaitForManifestsQueue() {
  client_->IncreaseNumericCell(GetManifestsSyncScanCell());
  client_->UpdateTTL(GetManifestsSyncScanCell(), ttl_seconds_);

  ScopedTimerTicks timer(total_sync_time_);

  SyncSegments(client_, GetManifestsSyncScanCell(), segment_count_, metadata_backoff_, "wait_for_manifests_queue");
}

std::optional<samovar::AnnotatedDataEntry> SingleQueueClient::GetNextDataEntry() {
  CheckTotalBytesReadLimit();

  client_->UpdateTTL(std::vector{queue_id_, GetCheckpointCell()}, ttl_seconds_);

  auto result = batcher_->GetNextDataEntry(queue_id_);
  if (!result) {
    OnProcessingEnd();
  }

  if (result) {
    size_t file_index = result->data_entry().entry().file_index();
    if (file_index > 0) {
      auto* data_entry = result->mutable_data_entry();
      auto* entry = data_entry->mutable_entry();
      if (static_cast<int64_t>(file_index) > GetFileList().filenames().size()) {
        throw std::runtime_error(std::string(__PRETTY_FUNCTION__) + ": file index is out of bounds (index is " +
                                 std::to_string(file_index) + ", size is " +
                                 std::to_string(GetFileList().filenames().size()) + ")");
      }
      entry->set_file_path(GetFileList().filenames()[file_index - 1]);
    }
  }
  return result;
}

std::optional<samovar::ManifestList> SingleQueueClient::GetNextManifest() {
  client_->UpdateTTL(std::vector{GetManifestCell(), GetCheckpointCell()}, ttl_seconds_);

  auto responses = client_->PopQueue(GetManifestCell(), 1);
  if (responses.empty()) {
    return std::nullopt;
  }
  if (responses.size() >= 2) {
    throw std::runtime_error(std::string(__PRETTY_FUNCTION__) + ": internal error");
  }
  samovar::ManifestList list;
  list.ParseFromString(responses.at(0));

  return list;
}

const samovar::ScanMetadata& SingleQueueClient::GetPlannedMetadata() {
  if (cached_result_metadata.has_value()) {
    return cached_result_metadata.value();
  }

  if (role_ == SamovarRole::kFollower && need_sync_on_init_) {
    ScopedTimerTicks timer(total_sync_time_);

    SyncSegments(client_, GetInitScanCell(), segment_count_, sync_backoff_, "sync_segments");
  }

  samovar::ScanMetadata result_metadata;
  auto response = WaitForMetadata();
  result_metadata.ParseFromString(response);

  if (!result_metadata.file_list().compressed_representation().empty()) {
    auto* file_list = result_metadata.mutable_file_list();
    auto data = file_list->compressed_representation();
    compressor->Decompress(data);
    if (!file_list->ParseFromString(data)) {
      throw std::runtime_error("Can not parse Samovar file list " + GetMetadataCell());
    }
  }

  cached_result_metadata = std::move(result_metadata);
  return cached_result_metadata.value();
}

std::string SingleQueueClient::WaitForMetadata() {
  constexpr auto kWaitMessage = "wait_meta_from_coordinator";
  const auto cell_name = GetMetadataCell();
  if (!metadata_wait_.use_xread_for_scan_metadata) {
    return DoWithRetries<std::string>([&]() { return client_->GetCell(cell_name); }, metadata_backoff_, kWaitMessage);
  }

  const CancelToken* cancel_token = metadata_wait_.stream_cancel_token;
  const unsigned int max_reads = std::max(1u, metadata_wait_.stream_max_reads);
  const auto is_cancelled = [&] { return cancel_token && cancel_token->IsCancelled(); };
  for (unsigned int attempt = 0; attempt < max_reads && !is_cancelled(); ++attempt) {
    if (auto metadata = client_->GetCellWithTimeout(cell_name, metadata_wait_.stream_timeout);
        metadata && !is_cancelled()) {
      return std::move(*metadata);
    }
  }
  throw MakeRetryError(kWaitMessage, is_cancelled() ? IBackoff::Result::kQueryCancelled : IBackoff::Result::kStop);
}

void SingleQueueClient::SetMetadata(const std::string& value) {
  if (metadata_wait_.use_xread_for_scan_metadata) {
    client_->SetStreamCell(GetMetadataCell(), value, ttl_seconds_);
  } else {
    client_->SetCell(GetMetadataCell(), value, ttl_seconds_);
  }
}

const samovar::FileList& SingleQueueClient::GetFileList() { return GetPlannedMetadata().file_list(); }

void SingleQueueClient::FillCommonInfo(samovar::ScanMetadata&& scan_metadata, samovar::FileList&& file_list_to_send) {
  auto metadata_to_send = ClearDataEntries(scan_metadata);
  if (file_list_to_send.filenames_size() > 0) {
    auto* file_list = metadata_to_send.mutable_file_list();
    if (compressor->GetName() != compression::kIdentityCompressorName) {
      auto data = file_list_to_send.SerializeAsString();
      compressor->Compress(data);
      file_list->set_compressed_representation(std::move(data));
    }
    if (file_list->compressed_representation().empty()) {
      *file_list = file_list_to_send;
    }
  }

  auto serialized_metadata = metadata_to_send.SerializeAsString();

  SetMetadata(serialized_metadata);
  TEA_LOG("Set serialized data at cell " + GetMetadataCell() + " with data size " +
          std::to_string(serialized_metadata.size()) + " and file list size " +
          std::to_string(file_list_to_send.ByteSizeLong()) + " bytes (" +
          std::to_string(file_list_to_send.filenames_size()) + " files)");
}

void SingleQueueClient::AppendToFilesQueue(std::vector<samovar::AnnotatedDataEntry>&& additional_data_entries) {
  SendDataEntries(client_, additional_data_entries, queue_id_, ttl_seconds_, queue_push_batch_size_);
}

void SingleQueueClient::FillFilesQueue(samovar::ScanMetadata&& scan_metadata, samovar::FileList&& all_file_list,
                                       std::vector<samovar::AnnotatedDataEntry>&& additional_data_entries) {
  AppendToFilesQueue(std::move(additional_data_entries));

  FillCommonInfo(ClearDataEntries(scan_metadata), std::move(all_file_list));
}

void SingleQueueClient::FillManifestsQueue(samovar::ScanMetadata&& scan_metadata,
                                           const std::vector<samovar::ManifestList>& manifests) {
  SendManifestLists(client_, manifests, GetManifestCell(), ttl_seconds_, queue_push_batch_size_);

  scan_metadata.set_use_distributed_metadata_processing(true);

  FillCommonInfo(std::move(scan_metadata), samovar::FileList{});
}

std::string SingleQueueClient::GetInitScanCell() {
  if (!init_scan_cell_) {
    init_scan_cell_ = init_scan_prefix + queue_id_;
  }
  return *init_scan_cell_;
}

std::string SingleQueueClient::GetCheckpointCell() {
  if (!checkpoint_cell_) {
    checkpoint_cell_ = checkpoint_prefix + queue_id_;
  }
  return *checkpoint_cell_;
}

std::string SingleQueueClient::GetMetadataCell() {
  if (!metadata_cell_) {
    metadata_cell_ = metadata_prefix + queue_id_;
  }
  return *metadata_cell_;
}

std::string SingleQueueClient::GetManifestsSyncScanCell() { return manifest_sync_prefix + queue_id_; }
std::string SingleQueueClient::GetManifestCell() { return manifest_queue_prefix + queue_id_; }

int64_t SingleQueueClient::GetMetricValue(SamovarMetrics metric) const {
  switch (metric) {
    case SamovarMetrics::kResponseTime: {
      return client_->GetTotalResponseDurationTicks();
    }
    case SamovarMetrics::kRequestCount: {
      return client_->GetRequestCount();
    }
    case SamovarMetrics::kErrorsCount: {
      return client_->GetErrorsCount();
    }
    case SamovarMetrics::kSyncTime: {
      return total_sync_time_;
    }
    default:
      throw std::runtime_error("Unknown metric");
  }
}

SingleQueueClient::~SingleQueueClient() {
  if (role_ == SamovarRole::kFollower) {
    try {
      OnProcessingEnd();
    } catch (...) {
      TEA_LOG("Can not clear redis - it will be dirty.");
    }
  }
}

std::vector<std::string> SingleQueueClient::AllCells() {
  return {queue_id_,           GetMetadataCell(), GetInitScanCell(), GetManifestsSyncScanCell(),
          GetCheckpointCell(), GetManifestCell()};
}

void SingleQueueClient::ClearCells() {
  std::vector<std::string> cells_to_delete;
  cells_to_delete.reserve(AllCells().size());

  for (const auto& cell : AllCells()) {
    if (cell == GetMetadataCell() && !need_sync_on_init_) {
      samovar::ScanMetadata new_metadata;
      new_metadata.set_scan_already_finished(true);

      SetMetadata(new_metadata.SerializeAsString());
    } else {
      cells_to_delete.push_back(cell);
    }
  }

  if (!cells_to_delete.empty()) {
    client_->DeleteCells(cells_to_delete);
  }
}

void SingleQueueClient::OnStaticBalancingProcessingEnd() {
  if (need_sync_on_init_) {
    OnProcessingEnd();
    return;
  }
  if (cleared_) {
    return;
  }
  cleared_ = true;

  int value_after_change = client_->DecreaseNumericCell(GetCheckpointCell());
  if (value_after_change == 0) {
    // Metadata must only be removed after all tasks have been completed.
    if (client_->GetQueueLen(queue_id_) == 0) {
      ClearCells();
    }
  }
}

void SingleQueueClient::CheckTotalBytesReadLimit() {
  const uint64_t bytes_delta = pending_bytes_read_.exchange(0, std::memory_order_relaxed);
  if (bytes_delta > 0) {
    CheckQueryTotalBytesReadLimit(client_, query_total_bytes_read_key_, ttl_seconds_, max_total_s3_bytes_read_,
                                  bytes_delta);
  }
}

void SingleQueueClient::OnProcessingEnd() {
  if (cleared_) {
    return;
  }
  cleared_ = true;

  int value_after_change = client_->DecreaseNumericCell(GetCheckpointCell());
  if (value_after_change == 0) {
    ClearCells();
  }
}

}  // namespace tea::samovar
