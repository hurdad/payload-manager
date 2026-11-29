// Stream requests refused for their shape: an oversized range, a malformed
// payload id, a tag that is not UTF-8, a missing consumer group.

#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "internal/db/memory/memory_repository.hpp"
#include "internal/service/stream_service.hpp"
#include "internal/util/errors.hpp"
#include "tests/unit/support/payload_manager_fixtures.hpp"

namespace {

using namespace payload::test;
using namespace std::chrono_literals;

TEST(StreamServiceValidation, GetRangeIsCapped) {
  payload::service::StreamService streams(ServiceCtx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("capped");
  streams.CreateStream(create);

  GetRangeRequest range;
  *range.mutable_stream() = create.stream();
  range.set_start_offset(0);
  range.set_end_offset(9'999);
  EXPECT_NO_THROW(streams.GetRange(range));
  range.set_end_offset(10'000);
  EXPECT_THROW(streams.GetRange(range), payload::util::InvalidArgument);
  range.set_start_offset(5);
  range.set_end_offset(4);
  EXPECT_THROW(streams.GetRange(range), payload::util::InvalidArgument);
}

TEST(StreamServiceValidation, AppendWithAMalformedPayloadIdIsInvalidArgument) {
  payload::service::StreamService streams(ServiceCtx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("ids");
  streams.CreateStream(create);
  AppendRequest append;
  *append.mutable_stream() = create.stream();
  append.add_items()->mutable_payload_id()->set_value("short");
  EXPECT_THROW(streams.Append(append), payload::util::InvalidArgument);
}

TEST(StreamServiceValidation, AStreamTagThatIsNotUtf8IsRefusedNotStoredBlank) {
  auto                            repo = std::make_shared<payload::db::memory::MemoryRepository>();
  payload::service::StreamService streams(ServiceCtx(repo));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("tags");
  streams.CreateStream(create);
  AppendRequest append;
  *append.mutable_stream() = create.stream();
  auto* item               = append.add_items();
  item->mutable_payload_id()->set_value(std::string(16, 'c'));
  (*item->mutable_tags())["camera"] = std::string("\xff\xfe", 2);
  EXPECT_THROW(streams.Append(append), payload::util::InvalidArgument);
}

} // namespace

namespace {

TEST(StreamServiceValidation, GetCommittedTellsNeverCommittedFromCommittedZero) {
  payload::service::StreamService streams(ServiceCtx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("groups");
  streams.CreateStream(create);

  payload::manager::v1::GetCommittedRequest get;
  *get.mutable_stream() = create.stream();
  get.set_consumer_group("g");
  EXPECT_FALSE(streams.GetCommitted(get).committed());

  payload::manager::v1::CommitRequest commit;
  *commit.mutable_stream() = create.stream();
  commit.set_consumer_group("g");
  commit.set_offset(0);
  streams.Commit(commit);
  const auto resp = streams.GetCommitted(get);
  ASSERT_TRUE(resp.committed());
  EXPECT_EQ(resp.offset(), 0u);
}

TEST(StreamServiceValidation, AnEmptyConsumerGroupIsInvalidArgument) {
  payload::service::StreamService streams(ServiceCtx(std::make_shared<payload::db::memory::MemoryRepository>()));
  CreateStreamRequest             create;
  create.mutable_stream()->set_name("nogroup");
  streams.CreateStream(create);

  payload::manager::v1::CommitRequest commit;
  *commit.mutable_stream() = create.stream();
  commit.set_offset(1);
  EXPECT_THROW(streams.Commit(commit), payload::util::InvalidArgument);
  payload::manager::v1::GetCommittedRequest get;
  *get.mutable_stream() = create.stream();
  EXPECT_THROW(streams.GetCommitted(get), payload::util::InvalidArgument);
}

} // namespace
