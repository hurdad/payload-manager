// CatalogService entry points that take a PayloadID: an id that is not the 16
// bytes of a UUID is refused before anything is written, the metadata cache
// only ever holds live payloads, and a Spill with no target goes where
// eviction would send the payload from the tier it is on.

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "internal/service/catalog_service.hpp"
#include "internal/service/data_service.hpp"
#include "internal/util/errors.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;

PayloadID TextId() {
  PayloadID id;
  id.set_value(payload::util::ToString(payload::util::GenerateUUID())); // 36 characters
  return id;
}

struct ServiceEnv {
  Env                              env;
  payload::service::ServiceContext ctx{[&] {
    auto c      = ServiceCtx(env.repo, env.manager);
    c.metadata  = env.cache;
    c.lease_mgr = env.leases;
    return c;
  }()};
  payload::service::CatalogService catalog{ctx};
  payload::service::DataService    data{ctx};
};

// ---------------------------------------------------------------------------
// Ids
// ---------------------------------------------------------------------------

// The one that mattered: the text id passed the repository calls (they take
// text) and was put in the metadata cache as a key, where the tiering loop
// later met it and threw.
TEST(CatalogServicePayloadId, UpdateMetadataRefusesAnIdThatIsNot16Bytes) {
  ServiceEnv s;
  const auto live = s.env.Committed();
  // The text form of an id that does exist, which is what got through.
  PayloadID text;
  text.set_value(payload::util::ToString(payload::util::FromProto(live)));

  UpdatePayloadMetadataRequest req;
  *req.mutable_id() = text;
  req.set_mode(METADATA_UPDATE_MODE_REPLACE);
  req.mutable_metadata()->set_data("{}");
  EXPECT_THROW(s.catalog.UpdateMetadata(req), payload::util::InvalidArgument);

  for (const auto& id : s.env.cache->ListIds()) {
    EXPECT_EQ(id.value().size(), 16u) << "a key that is not a payload id reached the metadata cache";
  }
  auto tx = s.env.inner->Begin();
  EXPECT_FALSE(s.env.inner->GetMetadata(*tx, text.value()).has_value()) << "nothing may be written for a refused request";
}

TEST(CatalogServicePayloadId, MetadataAndLineageRpcsRefuseAnIdThatIsNot16Bytes) {
  ServiceEnv s;
  const auto live = s.env.Committed();

  for (const auto& bad : {TextId(), PayloadID{}}) {
    AppendPayloadMetadataEventRequest event;
    *event.mutable_id() = bad;
    EXPECT_THROW(s.catalog.AppendMetadataEvent(event), payload::util::InvalidArgument);

    GetLineageRequest get;
    *get.mutable_id() = bad;
    EXPECT_THROW(s.catalog.GetLineage(get), payload::util::InvalidArgument);

    AddLineageRequest bad_child;
    *bad_child.mutable_child()                 = bad;
    *bad_child.add_parents()->mutable_parent() = live;
    EXPECT_THROW(s.catalog.AddLineage(bad_child), payload::util::InvalidArgument);

    AddLineageRequest bad_parent;
    *bad_parent.mutable_child()                 = live;
    *bad_parent.add_parents()->mutable_parent() = bad;
    EXPECT_THROW(s.catalog.AddLineage(bad_parent), payload::util::InvalidArgument);
  }
  auto tx = s.env.inner->Begin();
  EXPECT_TRUE(s.env.inner->GetParents(*tx, payload::util::ToString(payload::util::FromProto(live))).empty());
}

// The RPCs that go through PayloadManager already refused such an id, as
// NOT_FOUND. Held here so that every entry point is covered in one place.
TEST(CatalogServicePayloadId, ManagerBackedRpcsRefuseAnIdThatIsNot16Bytes) {
  ServiceEnv s;
  const auto bad = TextId();

  CommitPayloadRequest commit;
  *commit.mutable_id() = bad;
  EXPECT_THROW(s.catalog.Commit(commit), payload::util::NotFound);

  PromoteRequest promote;
  *promote.mutable_id() = bad;
  promote.set_target_tier(TIER_RAM);
  EXPECT_THROW(s.catalog.Promote(promote), payload::util::NotFound);

  PrefetchRequest prefetch;
  *prefetch.mutable_id() = bad;
  prefetch.set_target_tier(TIER_RAM);
  EXPECT_THROW(s.catalog.Prefetch(prefetch), payload::util::NotFound);

  PinRequest pin;
  *pin.mutable_id() = bad;
  EXPECT_THROW(s.catalog.Pin(pin), payload::util::NotFound);

  UnpinRequest unpin;
  *unpin.mutable_id() = bad;
  EXPECT_THROW(s.catalog.Unpin(unpin), payload::util::NotFound);

  for (const bool force : {false, true}) {
    DeleteRequest del;
    *del.mutable_id() = bad;
    del.set_force(force);
    EXPECT_THROW(s.catalog.Delete(del), payload::util::NotFound);
  }

  ImportPayloadRequest import;
  *import.mutable_id() = bad;
  EXPECT_THROW(s.catalog.Import(import), payload::util::NotFound);

  UpdatePayloadLabelsRequest labels;
  *labels.mutable_id()         = bad;
  (*labels.mutable_set())["k"] = "v";
  EXPECT_THROW(s.catalog.UpdateLabels(labels), payload::util::NotFound);

  ResolveSnapshotRequest resolve;
  *resolve.mutable_id() = bad;
  EXPECT_THROW(s.data.ResolveSnapshot(resolve), payload::util::NotFound);

  AcquireReadLeaseRequest lease;
  *lease.mutable_id() = bad;
  EXPECT_THROW(s.data.AcquireReadLease(lease), payload::util::NotFound);

  // Spill answers per id rather than failing the call.
  for (const auto policy : {SPILL_POLICY_BLOCKING, SPILL_POLICY_BEST_EFFORT}) {
    SpillRequest spill;
    *spill.add_ids() = bad;
    spill.set_policy(policy);
    spill.set_target_tier(TIER_DISK_HOT);
    const auto resp = s.catalog.Spill(spill);
    ASSERT_EQ(resp.results_size(), 1);
    EXPECT_FALSE(resp.results(0).ok());
  }

  EXPECT_EQ(s.env.manager->TrackedPayloadMutexCount(), 0u);
  EXPECT_TRUE(s.env.cache->ListIds().empty());
}

// ---------------------------------------------------------------------------
// The metadata cache and Delete
// ---------------------------------------------------------------------------

TEST(CatalogServicePayloadId, UpdateMetadataCachesForALivePayload) {
  ServiceEnv s;
  const auto id = s.env.Committed();

  UpdatePayloadMetadataRequest req;
  *req.mutable_id() = id;
  req.set_mode(METADATA_UPDATE_MODE_REPLACE);
  req.mutable_metadata()->set_data("{\"a\":1}");
  s.catalog.UpdateMetadata(req);

  const auto cached = s.env.cache->Get(id);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(cached->data(), "{\"a\":1}");
}

// What UpdateMetadata does once its transaction has committed, when a Delete
// got in between: the entry must not go back into the cache, because nothing
// would ever take it out again.
TEST(CatalogServicePayloadId, MetadataIsNotCachedForAPayloadDeletedInBetween) {
  ServiceEnv s;
  const auto id = s.env.Committed();
  s.env.manager->Delete(id, /*force=*/true);

  PayloadMetadata stale;
  *stale.mutable_id() = id;
  stale.set_data("{}");
  EXPECT_FALSE(s.env.manager->PutMetadataIfLive(id, stale));
  EXPECT_TRUE(s.env.cache->ListIds().empty());
  EXPECT_EQ(s.env.manager->TrackedPayloadMutexCount(), 0u);
}

// ---------------------------------------------------------------------------
// Spill with no target
// ---------------------------------------------------------------------------

struct ThreeTierEnv {
  std::shared_ptr<payload::db::memory::MemoryRepository> repo   = std::make_shared<payload::db::memory::MemoryRepository>();
  std::shared_ptr<payload::lease::LeaseManager>          leases = std::make_shared<payload::lease::LeaseManager>();
  std::shared_ptr<MemStore>                              ram    = std::make_shared<MemStore>(TIER_RAM);
  std::shared_ptr<MemStore>                              hot    = std::make_shared<MemStore>(TIER_DISK_HOT);
  std::shared_ptr<MemStore>                              cold   = std::make_shared<MemStore>(TIER_DISK_COLD);
  std::shared_ptr<PayloadManager>                        manager{[&] {
    payload::storage::StorageFactory::TierMap storage;
    storage[TIER_RAM]       = ram;
    storage[TIER_DISK_HOT]  = hot;
    storage[TIER_DISK_COLD] = cold;
    return std::make_shared<PayloadManager>(storage, leases, repo);
  }()};
  payload::service::CatalogService                       catalog{ServiceCtx(repo, manager)};
};

// It used to take the RAM-level default (the hot disk) whatever tier the
// payload was on, so a second call was a hot-to-hot no-op reported as ok.
TEST(CatalogServicePayloadId, SpillWithNoTargetMovesAPayloadDownFromTheTierItIsOn) {
  ThreeTierEnv e;
  const auto   id = e.manager->Commit(e.manager->Allocate(64, TIER_RAM).payload_id()).payload_id();

  SpillRequest req;
  *req.add_ids() = id;

  auto first = e.catalog.Spill(req);
  ASSERT_TRUE(first.results(0).ok()) << first.results(0).error_message();
  EXPECT_EQ(first.results(0).payload_descriptor().tier(), TIER_DISK_HOT);

  auto second = e.catalog.Spill(req);
  ASSERT_TRUE(second.results(0).ok()) << second.results(0).error_message();
  EXPECT_EQ(second.results(0).payload_descriptor().tier(), TIER_DISK_COLD) << "the second spill moved nothing";
  EXPECT_TRUE(e.cold->Has(id));
  EXPECT_FALSE(e.hot->Has(id));
}

// With nowhere below to go the call says so instead of reporting ok.
TEST(CatalogServicePayloadId, SpillWithNoTargetAndNothingBelowIsNotOk) {
  ServiceEnv s; // RAM and hot disk only
  const auto id = s.env.Committed();
  s.env.manager->ExecuteSpill(id, TIER_DISK_HOT, /*fsync=*/false);

  SpillRequest req;
  *req.add_ids()  = id;
  const auto resp = s.catalog.Spill(req);
  ASSERT_EQ(resp.results_size(), 1);
  EXPECT_FALSE(resp.results(0).ok());
  EXPECT_FALSE(resp.results(0).error_message().empty());
  EXPECT_TRUE(s.env.disk->Has(id));
}

// ---------------------------------------------------------------------------
// ListPayloads says whether a payload is pinned
// ---------------------------------------------------------------------------

// Nothing in the API said so, and the UI could not offer Unpin.
TEST(CatalogServicePayloadId, ListPayloadsReportsAPinUntilItIsTakenOff) {
  ServiceEnv s;
  const auto pinned_id = s.env.Committed();
  const auto other_id  = s.env.Committed();

  PinRequest pin;
  *pin.mutable_id() = pinned_id;
  s.catalog.Pin(pin);

  const auto pinned_in = [&](const PayloadID& id) {
    const auto resp = s.catalog.ListPayloads(ListPayloadsRequest{});
    for (const auto& p : resp.payloads()) {
      if (p.id().value() == id.value()) {
        return p.pinned();
      }
    }
    ADD_FAILURE() << "payload not listed";
    return false;
  };
  EXPECT_TRUE(pinned_in(pinned_id));
  EXPECT_FALSE(pinned_in(other_id));

  UnpinRequest unpin;
  *unpin.mutable_id() = pinned_id;
  s.catalog.Unpin(unpin);
  EXPECT_FALSE(pinned_in(pinned_id));
}

} // namespace
