#pragma once

namespace payload::grpc {

// A service with RPCs that run until told to stop (Subscribe streams).
// runtime::Server::Stop calls BeginShutdown on every service implementing it
// before it shuts the server down, so those RPCs end on their own instead of
// at the shutdown deadline.
class Drainable {
 public:
  virtual ~Drainable()         = default;
  virtual void BeginShutdown() = 0;
};

} // namespace payload::grpc
