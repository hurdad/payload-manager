// The spill queue holds one task per payload, the Spill RPC's id limit, and a
// best-effort spill that could not be queued.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "internal/service/catalog_service.hpp"
#include "internal/spill/spill_scheduler.hpp"
#include "internal/util/errors.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(SpillScheduling, SchedulerHoldsOneTaskPerPayload) {
  payload::spill::SpillScheduler scheduler;
  payload::spill::SpillTask      task;
  task.id.set_value(std::string(16, 'a'));
  EXPECT_TRUE(scheduler.Enqueue(task));
  EXPECT_FALSE(scheduler.Enqueue(task));
  EXPECT_EQ(scheduler.QueueDepth(), 1u);

  std::atomic<bool> running{true};
  ASSERT_TRUE(scheduler.Dequeue(running).has_value());
  EXPECT_FALSE(scheduler.Enqueue(task)) << "still running";
  scheduler.Done(task.id);
  EXPECT_TRUE(scheduler.Enqueue(task));
}

TEST(SpillScheduling, ABestEffortSpillAlreadyQueuedIsNotReportedOk) {
  Env  env;
  auto ctx            = ServiceCtx(env.repo, env.manager);
  ctx.spill_scheduler = std::make_shared<payload::spill::SpillScheduler>();
  payload::service::CatalogService catalog(ctx);

  const auto   id = env.Committed(64);
  SpillRequest req;
  *req.add_ids() = id;
  req.set_policy(payload::manager::core::v1::SPILL_POLICY_BEST_EFFORT);
  req.set_target_tier(TIER_DISK_HOT);

  const auto first = catalog.Spill(req);
  ASSERT_EQ(first.results_size(), 1);
  EXPECT_TRUE(first.results(0).ok());
  const auto second = catalog.Spill(req); // nothing has dequeued the first
  ASSERT_EQ(second.results_size(), 1);
  EXPECT_FALSE(second.results(0).ok());
  EXPECT_NE(second.results(0).error_message().find("already scheduled"), std::string::npos);
}

TEST(SpillScheduling, SpillTakesAtMost512Ids) {
  Env                              env;
  payload::service::CatalogService catalog(ServiceCtx(env.repo, env.manager));
  SpillRequest                     req;
  for (int i = 0; i < 513; ++i) req.add_ids()->set_value(std::string(16, static_cast<char>(i)));
  EXPECT_THROW(catalog.Spill(req), payload::util::InvalidArgument);
}

} // namespace
