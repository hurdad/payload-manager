#include "metadata_cache.hpp"

#include <vector>

#include "payload/manager/v1.hpp"

namespace payload::metadata {

using namespace payload::manager::v1;

std::string MetadataCache::Key(const PayloadID& id) {
  return id.value();
}

void MetadataCache::TouchLocked(const std::string& key) const {
  auto index_it = recency_index_.find(key);
  if (index_it != recency_index_.end()) {
    // Relink the node at the back; the iterator stays valid and nothing is
    // allocated, which matters now that every read lease comes through here.
    recency_.splice(recency_.end(), recency_, index_it->second);
    return;
  }

  recency_.push_back(key);
  recency_index_[key] = std::prev(recency_.end());
}

void MetadataCache::Touch(const PayloadID& id) {
  std::unique_lock lock(mutex_);

  const auto key = Key(id);
  if (cache_.find(key) == cache_.end()) return;
  TouchLocked(key);
}

// ------------------------------------------------------------
// Put
// ------------------------------------------------------------

void MetadataCache::Put(const PayloadID& id, const PayloadMetadata& metadata) {
  std::unique_lock lock(mutex_);

  const auto key = Key(id);
  cache_[key]    = metadata;
  TouchLocked(key);
}

// ------------------------------------------------------------
// Merge
// ------------------------------------------------------------

void MetadataCache::Merge(const PayloadID& id, const PayloadMetadata& update) {
  std::unique_lock lock(mutex_);

  const auto key = Key(id);
  auto&      dst = cache_[key];

  if (dst.id().value().empty()) {
    *dst.mutable_id() = id;
  }

  if (!update.data().empty()) {
    dst.set_data(update.data());
  }

  if (!update.schema().empty()) {
    dst.set_schema(update.schema());
  }

  TouchLocked(key);
}

// ------------------------------------------------------------
// Get
// ------------------------------------------------------------

std::optional<PayloadMetadata> MetadataCache::Get(const PayloadID& id) const {
  std::unique_lock lock(mutex_);

  const auto key = Key(id);
  auto       it  = cache_.find(key);
  if (it == cache_.end()) return std::nullopt;

  auto metadata = it->second;
  TouchLocked(key);
  return metadata;
}

std::vector<PayloadID> MetadataCache::ListIds() const {
  std::shared_lock lock(mutex_);

  std::vector<PayloadID> ids;
  ids.reserve(cache_.size());

  for (const auto& [key, _] : cache_) {
    PayloadID id;
    id.set_value(key);
    ids.push_back(std::move(id));
  }

  return ids;
}

std::optional<PayloadID> MetadataCache::GetLeastRecentlyUsedId() const {
  std::shared_lock lock(mutex_);

  if (recency_.empty()) {
    return std::nullopt;
  }

  PayloadID id;
  id.set_value(recency_.front());
  return id;
}

std::optional<PayloadID> MetadataCache::GetLeastRecentlyUsedId(const std::function<bool(const PayloadID&)>& include) const {
  // Snapshot the recency order under the lock, then evaluate the predicate
  // outside the lock to avoid holding mutex_ across external callbacks that
  // may acquire other locks (e.g. PayloadManager internals), which would
  // create a potential lock-order inversion.
  std::vector<std::string> snapshot;
  {
    std::shared_lock lock(mutex_);
    snapshot.assign(recency_.begin(), recency_.end());
  }

  for (const auto& key : snapshot) {
    PayloadID id;
    id.set_value(key);
    if (include(id)) {
      return id;
    }
  }

  return std::nullopt;
}

// ------------------------------------------------------------
// Remove
// ------------------------------------------------------------

void MetadataCache::Remove(const PayloadID& id) {
  std::unique_lock lock(mutex_);

  const auto key = Key(id);
  cache_.erase(key);

  auto index_it = recency_index_.find(key);
  if (index_it != recency_index_.end()) {
    recency_.erase(index_it->second);
    recency_index_.erase(index_it);
  }
}

} // namespace payload::metadata
