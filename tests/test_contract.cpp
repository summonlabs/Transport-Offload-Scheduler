// Contract tests: what is reported, stored and authorised agrees with what is enforced.
//
// Each test names one promise of the runtime and drives the exact sequence that once
// broke it: durable state that could not be read back, plans and capacity that were
// never returned, limits that nothing enforced, and authority that outlived its owner.
//
// Copyright 2026 Summon Software Labs. Apache License 2.0.
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "tos/persist/store.hpp"
#include "tos_test_support.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <psapi.h>
#else
#include <unistd.h>
#endif

using namespace tos;

namespace {

constexpr auto kSlot = static_cast<std::size_t>(ResourceKind::kExecutionSlot);

/// Runs an action every time a named boundary is reached.
class PointHook : public IInterleavingHook {
 public:
  PointHook(HookPoint point, std::function<void(const HookContext&)> action)
      : point_(point), action_(std::move(action)) {}
  void at(const HookContext& context) override {
    if (context.point == point_) action_(context);
  }

 private:
  HookPoint point_;
  std::function<void(const HookContext&)> action_;
};

/// Installs a hook for the lifetime of a scope.
class HookScope {
 public:
  HookScope(Scheduler& scheduler, IInterleavingHook& hook) : scheduler_(&scheduler) {
    scheduler_->set_hook(&hook);
  }
  ~HookScope() { scheduler_->set_hook(nullptr); }
  HookScope(const HookScope&) = delete;
  HookScope& operator=(const HookScope&) = delete;

 private:
  Scheduler* scheduler_;
};

void clear_path(const std::string& path) {
  std::error_code ec;
  std::filesystem::remove_all(path, ec);
  std::filesystem::remove_all(path + ".tmp", ec);
}

/// Takes every right to a file or folder of this test away for the lifetime of a scope, as
/// for a service account that may not read the state it is pointed at.
class AccessWithdrawn {
 public:
#ifdef _WIN32
  explicit AccessWithdrawn(const std::string& path) : path_(std::filesystem::path(path)) {
    DWORD size = 0;
    ::GetFileSecurityW(path_.c_str(), DACL_SECURITY_INFORMATION, nullptr, 0, &size);
    original_.resize(size);
    if (size == 0 || ::GetFileSecurityW(path_.c_str(), DACL_SECURITY_INFORMATION, original_.data(),
                                        size, &size) == 0) {
      return;
    }
    // An access list without entries. The owner may still put the original one back.
    ACL nobody{};
    SECURITY_DESCRIPTOR descriptor{};
    effective_ = ::InitializeAcl(&nobody, sizeof(nobody), ACL_REVISION) != 0 &&
                 ::InitializeSecurityDescriptor(&descriptor, SECURITY_DESCRIPTOR_REVISION) != 0 &&
                 ::SetSecurityDescriptorDacl(&descriptor, TRUE, &nobody, FALSE) != 0 &&
                 ::SetFileSecurityW(path_.c_str(), DACL_SECURITY_INFORMATION, &descriptor) != 0;
  }
  ~AccessWithdrawn() {
    if (effective_) {
      ::SetFileSecurityW(path_.c_str(), DACL_SECURITY_INFORMATION, original_.data());
    }
  }
#else
  explicit AccessWithdrawn(const std::string& path) : path_(path) {
    std::error_code ec;
    original_ = std::filesystem::status(path_, ec).permissions();
    std::filesystem::permissions(path_, std::filesystem::perms::none, ec);
    effective_ = !ec && ::geteuid() != 0;  // nothing is denied to root
  }
  ~AccessWithdrawn() {
    std::error_code ec;
    std::filesystem::permissions(path_, original_, ec);
  }
#endif
  AccessWithdrawn(const AccessWithdrawn&) = delete;
  AccessWithdrawn& operator=(const AccessWithdrawn&) = delete;
  [[nodiscard]] bool effective() const noexcept { return effective_; }

 private:
  std::filesystem::path path_;
#ifdef _WIN32
  std::vector<std::uint8_t> original_;
#else
  std::filesystem::perms original_{std::filesystem::perms::none};
#endif
  bool effective_{false};
};

tos_test::TestRuntime::Config durable_config(const std::string& path) {
  tos_test::TestRuntime::Config config;
  config.enable_persistence = true;
  config.state_path = path;
  return config;
}

SchedulerOptions durable_options(const std::string& path) {
  SchedulerOptions options;
  options.policy = make_default_policy();
  options.host_node = "test.host";
  options.enable_persistence = true;
  options.state_path = path;
  return options;
}

SchedulerPolicy slot_policy() {
  SchedulerPolicy policy = make_default_policy();
  policy.reservation.enabled = true;
  policy.reservation.per_operation[kSlot] = 1;
  return policy;
}

SyntheticDomainConfig dpu(std::uint64_t id, const std::string& name, std::uint64_t slots = 8) {
  SyntheticDomainConfig config =
      make_synthetic_domain(ExecutionDomainId(id), ExecutionDomainType::kDpu, name);
  config.capacity[kSlot] = slots;
  return config;
}

ExecutionDomainRecord record_of(Scheduler& scheduler, ExecutionDomainId id) {
  ExecutionDomainRecord record;
  TOS_CHECK_MSG(scheduler.domains().get(id, record), "the domain must be registered");
  return record;
}

OperationRequest checksum_request(std::size_t bytes = 256) {
  return tos_test::make_request(opclass::checksum_crc32c(), bytes);
}

DispatchOutcome submit(tos_test::TestRuntime& runtime, std::uint32_t seed = 1) {
  const std::vector<std::uint8_t> payload = tos_test::make_payload(256, seed);
  return runtime.scheduler().plan_reserve_dispatch(checksum_request(payload.size()), payload);
}

/// Dispatch one operation whose completion the channel withholds.
DispatchOutcome submit_withheld(tos_test::TestRuntime& runtime, const OperationRequest& request) {
  const std::size_t before = runtime.channel().delayed_count();
  runtime.channel().inject_fault(ChannelFault::kDelayedCompletion);
  const std::vector<std::uint8_t> payload =
      tos_test::make_payload(static_cast<std::size_t>(request.payload.size_bytes), 3);
  DispatchOutcome outcome = runtime.scheduler().plan_reserve_dispatch(request, payload);
  TOS_CHECK_MSG(outcome.dispatch_result.dispatched, outcome.dispatch_result.status.code);
  if (outcome.dispatch_result.dispatched) {
    tos_test::wait_until([&] { return runtime.channel().delayed_count() > before; });
  }
  return outcome;
}

/// The state file must be readable by the next incarnation.
void expect_loadable(const std::string& path) {
  const Checked<PersistedState> loaded = StateStore(path).load();
  TOS_CHECK_MSG(loaded.ok(), "the saved state cannot be loaded: " + loaded.status.code + " " +
                                 loaded.status.message);
}

}  // namespace

// ---------------------------------------------------------------------------
// Durable state.
// ---------------------------------------------------------------------------

TOS_TEST(contract_a_failed_attempt_does_not_make_the_state_unreadable) {
  const std::string path = "tos_contract_failed.state";
  clear_path(path);
  ExecutionAttemptId failed;
  {
    tos_test::TestRuntime runtime(durable_config(path));
    runtime.add_domain(dpu(1, "dpu.failed"));
    runtime.channel().inject_fault(ChannelFault::kSendFailure);
    const DispatchOutcome outcome = submit(runtime);
    TOS_CHECK(!outcome.dispatch_result.dispatched);
    failed = outcome.plan_result.plan.attempt;
    TOS_CHECK(runtime.scheduler().save_state().ok);
    expect_loadable(path);
  }
  Scheduler next(durable_options(path));
  const Status started = next.start();
  TOS_CHECK_MSG(started.ok, "a coordinator that saw a failed attempt cannot restart: " + started.code);
  ExecutionAttempt recovered;
  TOS_CHECK(next.attempts().get(failed, recovered));
  TOS_CHECK_EQ(recovered.state, AttemptState::kFailed);
  TOS_CHECK(!recovered.completion_committed);
  TOS_CHECK(next.shutdown().ok || !started.ok);
  clear_path(path);
}

TOS_TEST(contract_a_new_epoch_is_durable_before_it_is_used) {
  const std::string path = "tos_contract_epoch.state";
  clear_path(path);
  Scheduler crashed(durable_options(path));
  TOS_REQUIRE(crashed.start().ok);
  // The process ends here without a shutdown: the next incarnation sees the file as it is.
  Scheduler next(durable_options(path));
  TOS_REQUIRE(next.start().ok);
  TOS_CHECK_MSG(next.coordinator_epoch() > crashed.coordinator_epoch(),
                "an incarnation after a crash used the epoch of the one that crashed");
  TOS_CHECK(next.shutdown().ok);
  TOS_CHECK(crashed.shutdown().ok);
  clear_path(path);
}

TOS_TEST(contract_a_restarted_scheduler_never_repeats_an_epoch) {
  SchedulerOptions options;
  options.policy = make_default_policy();
  options.host_node = "test.host";
  Scheduler scheduler(std::move(options));
  TOS_REQUIRE(scheduler.start().ok);
  const CoordinatorEpoch first = scheduler.coordinator_epoch();
  TOS_REQUIRE(scheduler.shutdown().ok);
  TOS_REQUIRE(scheduler.start().ok);
  TOS_CHECK_MSG(scheduler.coordinator_epoch() > first, "start() published the same epoch twice");
  TOS_CHECK(scheduler.shutdown().ok);
}

TOS_TEST(contract_a_durable_scheduler_can_be_started_again) {
  const std::string path = "tos_contract_again.state";
  clear_path(path);
  tos_test::TestRuntime runtime(durable_config(path));
  runtime.add_domain(dpu(2, "dpu.again"));
  const DispatchOutcome outcome = submit(runtime);
  TOS_REQUIRE(outcome.dispatch_result.dispatched);
  runtime.wait_for(outcome.plan_result.plan.attempt);
  const CoordinatorEpoch first = runtime.scheduler().coordinator_epoch();
  TOS_REQUIRE(runtime.scheduler().shutdown().ok);
  const Status again = runtime.scheduler().start();
  TOS_CHECK_MSG(again.ok, "a stopped scheduler refused its own state: " + again.code);
  TOS_CHECK(runtime.scheduler().coordinator_epoch() > first);
  clear_path(path);
}

TOS_TEST(contract_a_shutdown_without_a_saved_state_is_not_a_success) {
  const std::string path = "tos_contract_unsaved.state";
  clear_path(path);
  Scheduler scheduler(durable_options(path));
  TOS_REQUIRE(scheduler.start().ok);
  // Something that cannot be replaced by a file takes the name of the state file.
  clear_path(path);
  std::filesystem::create_directories(path + "/occupied");
  const Status stopped = scheduler.shutdown();
  TOS_CHECK_MSG(!stopped.ok, "shutdown reported success although the state was not saved");
  TOS_CHECK(!scheduler.running());
  clear_path(path);
}

TOS_TEST(contract_an_unreadable_state_is_not_a_missing_one) {
  const std::string folder = "tos_contract_unreadable";
  const std::string path = folder + "/coordinator.state";
  clear_path(folder);
  std::filesystem::create_directories(folder);
  PersistedState durable;
  durable.generation = PersistenceGeneration(1);
  durable.last_epoch = CoordinatorEpoch(7);
  TOS_REQUIRE(StateStore(path).save(durable).ok);
  {
    const AccessWithdrawn file(path);
    const AccessWithdrawn directory(folder);
    if (!file.effective() || !directory.effective()) {
      std::cout << "SKIP: access to a file of this user cannot be withdrawn here" << std::endl;
      return;
    }
    Scheduler scheduler(durable_options(path));
    const Status started = scheduler.start();
    TOS_CHECK_MSG(!started.ok, "a coordinator started from nothing over a state it could not read");
    TOS_CHECK(!scheduler.running());
  }
  const Checked<PersistedState> kept = StateStore(path).load();
  TOS_REQUIRE(kept.ok());
  TOS_CHECK_EQ(kept.value.last_epoch, CoordinatorEpoch(7));
  clear_path(folder);
}

TOS_TEST(contract_a_fence_reason_outside_ascii_keeps_the_state_readable) {
  const std::string path = "tos_contract_reason.state";
  clear_path(path);
  tos_test::TestRuntime runtime(durable_config(path));
  runtime.add_domain(dpu(3, "dpu.reason"));
  TOS_REQUIRE(runtime.scheduler().fence_domain(ExecutionDomainId(3), "\xC3\xBC" "berhitzt").ok);
  TOS_CHECK(runtime.scheduler().save_state().ok);
  expect_loadable(path);
  TOS_CHECK(record_of(runtime.scheduler(), ExecutionDomainId(3)).fenced);
  clear_path(path);
}

TOS_TEST(contract_an_unreadable_state_never_replaces_a_good_one) {
  const std::string path = "tos_contract_replace.state";
  clear_path(path);
  const StateStore store(path);
  PersistedState good;
  good.generation = PersistenceGeneration(1);
  good.last_epoch = CoordinatorEpoch(7);
  TOS_REQUIRE(store.save(good).ok);

  PersistedState bad = good;
  bad.generation = PersistenceGeneration(2);
  bad.fenced_boots.push_back(WorkerBootId{});
  TOS_CHECK_MSG(!store.save(bad).ok, "a state its own decoder refuses was reported as saved");

  // A text beyond the format's bound used to cut the body short under a valid checksum.
  PersistedState cut = good;
  cut.generation = PersistenceGeneration(3);
  ExecutionDomainRecord record;
  record.id = ExecutionDomainId(1);
  record.name = std::string(5000, 'n');
  cut.domains.push_back(record);
  TOS_CHECK_MSG(!store.save(cut).ok, "a truncated state was reported as saved");

  const Checked<PersistedState> loaded = store.load();
  TOS_CHECK_MSG(loaded.ok(), "the good state was replaced: " + loaded.status.code);
  TOS_CHECK_EQ(loaded.value.last_epoch, CoordinatorEpoch(7));
  clear_path(path);
}

TOS_TEST(contract_a_save_survives_a_reader_of_the_file) {
  const std::string path = "tos_contract_reader.state";
  clear_path(path);
  const StateStore store(path);
  PersistedState state;
  state.generation = PersistenceGeneration(1);
  TOS_REQUIRE(store.save(state).ok);
  auto reader = std::make_unique<std::ifstream>(path, std::ios::binary);
  TOS_REQUIRE(reader->is_open());
  // The reader lets go only after the save has written its file and is held up by it. The
  // pause makes that likely for a store that gives up at once; the result does not need it.
  std::atomic<bool> returned{false};
  std::thread closer([&] {
    tos_test::wait_until([&] { return returned.load() || file_exists(path + ".tmp"); });
    if (!returned.load()) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    reader.reset();
  });
  state.generation = PersistenceGeneration(2);
  const Status saved = store.save(state);
  returned.store(true);
  closer.join();
  TOS_CHECK_MSG(saved.ok, "a state was lost because somebody was reading the old one: " + saved.code);
  const Checked<PersistedState> loaded = store.load();
  TOS_REQUIRE(loaded.ok());
  TOS_CHECK_EQ(loaded.value.generation, PersistenceGeneration(2));
  clear_path(path);
}

TOS_TEST(contract_an_unset_boot_cannot_be_fenced) {
  tos_test::TestRuntime runtime;
  TOS_CHECK_MSG(!runtime.scheduler().fence_worker_boot(WorkerBootId{}, "nobody").ok,
                "an unset incarnation was accepted into the durable fence set");
  TOS_CHECK(runtime.scheduler().workers().fenced_boots().empty());
}

TOS_TEST(contract_a_published_record_can_always_be_recovered) {
  const std::string path = "tos_contract_record.state";
  clear_path(path);
  tos_test::TestRuntime runtime(durable_config(path));
  Scheduler& scheduler = runtime.scheduler();
  runtime.add_domain(dpu(4, "dpu.record"));
  const ExecutionDomainRecord before = record_of(scheduler, ExecutionDomainId(4));

  // The path past validate_domain_record(): REAL proof under a SYNTHETIC domain.
  CapabilityRecord overclaim = before.capability;
  overclaim.generation = CapabilityGeneration(100);
  overclaim.provenance = Provenance::kReal;
  overclaim.capability.max_concurrency += 1;
  TOS_CHECK_MSG(!scheduler.publish_capability(overclaim).ok,
                "a REAL capability was accepted under a SYNTHETIC domain");

  DomainTopology topology = before.topology;
  topology.generation = before.topology.generation.next();
  topology.fabric = std::string(400, 'f');
  TOS_CHECK_MSG(!scheduler.publish_topology(before.id, topology).ok,
                "a fabric name was accepted that the durable format cannot hold");

  TOS_CHECK_EQ(record_of(scheduler, before.id).capability.provenance, Provenance::kSynthetic);
  TOS_CHECK(scheduler.save_state().ok);
  expect_loadable(path);
  clear_path(path);
}

TOS_TEST(contract_two_domains_never_share_a_name) {
  const std::string path = "tos_contract_name.state";
  clear_path(path);
  tos_test::TestRuntime runtime(durable_config(path));
  runtime.add_domain(dpu(5, "dpu.first"));
  runtime.add_domain(dpu(6, "dpu.second"));
  ExecutionDomainRecord renamed = record_of(runtime.scheduler(), ExecutionDomainId(6));
  renamed.name = "dpu.first";
  renamed.generation = renamed.generation.next();
  TOS_CHECK_MSG(!runtime.scheduler().update_domain(renamed).ok(),
                "a domain took the name of another one");
  TOS_CHECK(runtime.scheduler().save_state().ok);
  Scheduler next(durable_options(path));
  const Status started = next.start();
  TOS_CHECK_MSG(started.ok, "the saved domains cannot be recovered: " + started.code);
  TOS_CHECK_EQ(next.domains().size(), std::size_t{2});
  clear_path(path);
}

TOS_TEST(contract_an_unknown_policy_value_is_refused) {
  Scheduler scheduler{SchedulerOptions{}};
  TOS_REQUIRE(scheduler.start().ok);
  SchedulerPolicy policy = scheduler.policy();
  policy.offload_requirement = static_cast<OffloadRequirement>(9);
  TOS_CHECK_MSG(!scheduler.set_policy(policy).ok,
                "a policy was accepted that the durable format cannot hold");
  SchedulerPolicy crowded = scheduler.policy();
  crowded.forbidden_provenance.assign(9, Provenance::kUnsupported);
  TOS_CHECK(!scheduler.set_policy(crowded).ok);
  TOS_CHECK(scheduler.shutdown().ok);
}

TOS_TEST(contract_a_load_never_lowers_a_live_epoch) {
  const std::string path = "tos_contract_lower.state";
  clear_path(path);
  PersistedState old;
  old.generation = PersistenceGeneration(1);
  old.last_epoch = CoordinatorEpoch(1);
  TOS_REQUIRE(StateStore(path).save(old).ok);
  SchedulerOptions options;
  options.initial_epoch = CoordinatorEpoch(10);
  Scheduler scheduler(std::move(options));
  TOS_REQUIRE(scheduler.start().ok);
  const CoordinatorEpoch live = scheduler.coordinator_epoch();
  TOS_REQUIRE(scheduler.load_state_from(path).ok);
  TOS_CHECK_MSG(scheduler.coordinator_epoch() >= live, "a load took a running scheduler back in time");
  TOS_CHECK(scheduler.shutdown().ok);
  clear_path(path);
}

TOS_TEST(contract_a_refused_load_applies_no_domain) {
  const std::string path = "tos_contract_refused.state";
  clear_path(path);
  {
    tos_test::TestRuntime runtime;
    runtime.add_domain(dpu(7, "dpu.a"));
    runtime.add_domain(dpu(8, "dpu.b"));
    TOS_REQUIRE(runtime.scheduler().save_state_to(path).ok);
  }
  SchedulerOptions options;
  options.limits.max_domains = 1;
  Scheduler small(std::move(options));
  TOS_REQUIRE(small.start().ok);
  TOS_CHECK(!small.load_state_from(path).ok);
  TOS_CHECK_MSG(small.domains().size() == 0U, "a refused load left part of the state behind");
  TOS_CHECK(small.shutdown().ok);
  clear_path(path);
}

// ---------------------------------------------------------------------------
// Plans: bounded by what is pending, usable once, decided by the plan of record.
// ---------------------------------------------------------------------------

TOS_TEST(contract_fast_completions_leave_no_plan_behind) {
  tos_test::TestRuntime::Config config;
  config.limits.max_pending_plans = 4;
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(10, "dpu.fast"));
  // The completion commits before dispatch() has returned from the channel.
  PointHook hook(HookPoint::kAfterChannelSend,
                 [&runtime](const HookContext& context) { runtime.wait_for(context.attempt); });
  HookScope scope(runtime.scheduler(), hook);
  for (std::uint32_t i = 0; i < 12; ++i) {
    const DispatchOutcome outcome = submit(runtime, i + 1);
    TOS_CHECK_MSG(outcome.plan_result.planned,
                  "operation " + std::to_string(i) + ": " + outcome.plan_result.status.code);
  }
}

TOS_TEST(contract_failed_attempts_do_not_exhaust_the_plan_bound) {
  tos_test::TestRuntime::Config config;
  config.limits.max_pending_plans = 3;
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(11, "dpu.failures"));
  DispatchOutcome last;
  for (std::uint32_t i = 0; i < 9; ++i) {
    runtime.channel().inject_fault(ChannelFault::kSendFailure);
    last = submit(runtime, i + 1);
    TOS_CHECK_MSG(last.plan_result.planned,
                  "failure " + std::to_string(i) + ": " + last.plan_result.status.code);
  }
  // The most recent failure is still retryable.
  TOS_CHECK(runtime.scheduler().retry(last.plan_result.plan.attempt).retry_permitted);
}

TOS_TEST(contract_rejected_plans_do_not_exhaust_the_plan_bound) {
  tos_test::TestRuntime::Config config;
  config.limits.max_pending_plans = 3;
  tos_test::TestRuntime runtime(config);
  const ExecutionDomainId domain = runtime.add_domain(dpu(12, "dpu.rejected"));
  for (std::uint32_t i = 0; i < 9; ++i) {
    PlanResult planned = runtime.scheduler().plan(checksum_request());
    TOS_CHECK_MSG(planned.planned, "plan " + std::to_string(i) + ": " + planned.status.code);
    TOS_REQUIRE(runtime.backend().set_load(domain, i + 1, 0, 0, 0, 1000).ok);
    TOS_REQUIRE(runtime.refresh().ok);
    const DispatchResult refused = runtime.scheduler().dispatch(planned.plan);
    TOS_CHECK(!refused.dispatched);
  }
}

TOS_TEST(contract_a_refused_reservation_does_not_keep_the_plan) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  config.limits.max_pending_plans = 2;
  tos_test::TestRuntime runtime(config);
  const ExecutionDomainId domain = runtime.add_domain(dpu(13, "dpu.taken", 1));
  ReservationLedger& ledger = runtime.scheduler().reservations();
  // Another holder takes the only slot between planning and reserving.
  std::vector<ReservationId> taken;
  PointHook hook(HookPoint::kBeforeReserve, [&](const HookContext&) {
    ReservationRequest request;
    request.domain = domain;
    request.amounts[kSlot] = 1;
    const Checked<ReservationId> acquired = ledger.acquire(request);
    if (acquired.ok()) taken.push_back(acquired.value);
  });
  HookScope scope(runtime.scheduler(), hook);
  for (std::uint32_t i = 0; i < 6; ++i) {
    const DispatchOutcome outcome = submit(runtime, i + 1);
    TOS_CHECK_MSG(outcome.plan_result.planned,
                  "operation " + std::to_string(i) + ": " + outcome.plan_result.status.code);
    TOS_CHECK(!outcome.dispatch_result.dispatched);
    for (ReservationId id : taken) TOS_CHECK(ledger.release(id, "test").ok);
    taken.clear();
  }
}

TOS_TEST(contract_a_cancelled_plan_cannot_take_capacity) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(14, "dpu.cancelled"));
  PlanResult planned = runtime.scheduler().plan(checksum_request());
  TOS_REQUIRE(planned.planned);
  ExecutionPlan copy = planned.plan;
  TOS_REQUIRE(runtime.scheduler().cancel(planned.plan.attempt).cancelled);
  TOS_CHECK_MSG(!runtime.scheduler().reserve(copy).ok, "a cancelled plan acquired capacity");
  TOS_CHECK_EQ(runtime.scheduler().reservations().outstanding_count(), std::uint64_t{0});
}

TOS_TEST(contract_a_plan_is_reserved_once) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(15, "dpu.once"));
  PlanResult planned = runtime.scheduler().plan(checksum_request());
  TOS_REQUIRE(planned.planned);
  ExecutionPlan first = planned.plan;
  ExecutionPlan second = planned.plan;
  TOS_REQUIRE(runtime.scheduler().reserve(first).ok);
  TOS_CHECK_MSG(!runtime.scheduler().reserve(second).ok, "one plan was reserved twice");
  TOS_CHECK(runtime.scheduler().cancel(first.attempt).cancelled);
  TOS_CHECK_MSG(runtime.scheduler().reservations().outstanding_count() == 0U,
                "capacity stayed with a plan that no longer exists");
}

TOS_TEST(contract_a_refused_registration_returns_its_capacity) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  config.limits.max_live_attempts = 1;
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(16, "dpu.live"));
  const DispatchOutcome first = submit_withheld(runtime, checksum_request());
  TOS_REQUIRE(first.dispatch_result.dispatched);
  const DispatchOutcome second = submit(runtime, 2);
  TOS_CHECK_MSG(!second.dispatch_result.dispatched, "the bound on live attempts is not enforced");
  TOS_CHECK_EQ(second.dispatch_result.rejection, DispatchRejection::kAttemptRegistrationFailed);
  TOS_CHECK_MSG(runtime.scheduler().reservations().outstanding_count() == 1U,
                "a dispatch that was refused kept its committed capacity");
  TOS_CHECK_EQ(runtime.channel().release_delayed(), std::size_t{1});
  const DispatchOutcome third = submit(runtime, 3);
  TOS_CHECK_MSG(third.dispatch_result.dispatched, third.dispatch_result.status.code);
  runtime.wait_for(third.plan_result.plan.attempt);
}

TOS_TEST(contract_a_consumed_plan_is_refused_by_name) {
  tos_test::TestRuntime runtime;
  runtime.add_domain(dpu(17, "dpu.consumed"));
  const std::vector<std::uint8_t> payload = tos_test::make_payload(256, 1);
  PlanResult planned = runtime.scheduler().plan(checksum_request(payload.size()), payload);
  TOS_REQUIRE(planned.planned);
  ExecutionPlan first = planned.plan;
  ExecutionPlan stale = planned.plan;
  TOS_REQUIRE(runtime.scheduler().dispatch(first).dispatched);
  runtime.wait_for(first.attempt);
  const DispatchResult refused = runtime.scheduler().dispatch(stale);
  TOS_CHECK(!refused.dispatched);
  TOS_CHECK_EQ(refused.rejection, DispatchRejection::kPlanConsumed);
}

// ---------------------------------------------------------------------------
// Authority: what is withdrawn before the send is never sent.
// ---------------------------------------------------------------------------

TOS_TEST(contract_a_fence_after_validation_stops_the_dispatch) {
  tos_test::TestRuntime runtime;
  const ExecutionDomainId domain = runtime.add_domain(dpu(20, "dpu.window"));
  PointHook hook(HookPoint::kBeforeAttemptRegistration, [&](const HookContext&) {
    TOS_CHECK(runtime.scheduler().fence_domain(domain, "withdrawn in the window").ok);
  });
  HookScope scope(runtime.scheduler(), hook);
  const DispatchOutcome outcome = submit(runtime);
  TOS_REQUIRE(outcome.plan_result.planned);
  TOS_CHECK_MSG(!outcome.dispatch_result.dispatched, "work was dispatched to a fenced domain");
  TOS_CHECK_EQ(runtime.channel().dispatched_count(), std::uint64_t{0});
  TOS_CHECK_EQ(runtime.scheduler().attempts().live_count(), std::uint64_t{0});
}

TOS_TEST(contract_a_superseded_incarnation_receives_nothing) {
  tos_test::TestRuntime runtime;
  Scheduler& scheduler = runtime.scheduler();
  const WorkerId worker(0x71);
  TOS_REQUIRE(scheduler.register_worker_boot(worker, WorkerBootId(0x701), "first").ok);
  SyntheticDomainConfig config = dpu(21, "dpu.superseded");
  config.worker = worker;
  config.worker_boot = WorkerBootId(0x701);
  runtime.add_domain(config);
  PlanResult planned = scheduler.plan(checksum_request());
  TOS_REQUIRE(planned.planned);
  TOS_REQUIRE(scheduler.register_worker_boot(worker, WorkerBootId(0x702), "second").ok);
  const DispatchResult refused = scheduler.dispatch(planned.plan);
  TOS_CHECK_MSG(!refused.dispatched, "a plan bound to a superseded incarnation was dispatched");
  TOS_CHECK_EQ(refused.rejection, DispatchRejection::kAuthorityStale);
}

TOS_TEST(contract_a_superseded_incarnation_completes_nothing) {
  tos_test::TestRuntime runtime;
  Scheduler& scheduler = runtime.scheduler();
  const WorkerId worker(0x72);
  TOS_REQUIRE(scheduler.register_worker_boot(worker, WorkerBootId(0x711), "first").ok);
  SyntheticDomainConfig config = dpu(22, "dpu.late");
  config.worker = worker;
  config.worker_boot = WorkerBootId(0x711);
  runtime.add_domain(config);
  const DispatchOutcome outcome = submit_withheld(runtime, checksum_request());
  TOS_REQUIRE(outcome.dispatch_result.dispatched);
  TOS_REQUIRE(scheduler.register_worker_boot(worker, WorkerBootId(0x712), "second").ok);
  TOS_CHECK_EQ(runtime.channel().release_delayed(), std::size_t{1});
  TOS_CHECK_MSG(runtime.commit_count() == 0U,
                "a completion of a superseded incarnation became authoritative");
  TOS_CHECK_EQ(scheduler.attempts().live_count(), std::uint64_t{0});
}

TOS_TEST(contract_a_fenced_incarnation_cannot_take_a_domain_back) {
  tos_test::TestRuntime runtime;
  Scheduler& scheduler = runtime.scheduler();
  const WorkerId worker(0x73);
  const WorkerBootId old_boot(0x721);
  const WorkerBootId new_boot(0x722);
  TOS_REQUIRE(scheduler.register_worker_boot(worker, old_boot, "first").ok);
  SyntheticDomainConfig config = dpu(23, "dpu.returning");
  config.worker = worker;
  config.worker_boot = old_boot;
  runtime.add_domain(config);
  const ExecutionDomainRecord original = record_of(scheduler, ExecutionDomainId(23));
  TOS_REQUIRE(scheduler.register_worker_boot(worker, new_boot, "second").ok);
  ExecutionDomainRecord replacement = original;
  replacement.worker_boot = new_boot;
  TOS_REQUIRE(scheduler.update_domain(replacement).ok());
  TOS_CHECK_MSG(!scheduler.update_domain(original).ok(),
                "a fenced incarnation published a domain record");
  TOS_CHECK_EQ(record_of(scheduler, ExecutionDomainId(23)).worker_boot, new_boot);
}

TOS_TEST(contract_only_the_owner_publishes_a_capability) {
  tos_test::TestRuntime runtime;
  runtime.add_domain(dpu(24, "dpu.owner"));
  CapabilityRecord foreign = record_of(runtime.scheduler(), ExecutionDomainId(24)).capability;
  foreign.publisher = WorkerBootId(0x999);
  foreign.generation = CapabilityGeneration(50);
  foreign.capability.max_payload_bytes = 1;
  TOS_CHECK_MSG(!runtime.scheduler().publish_capability(foreign).ok,
                "an incarnation that does not own the domain changed its capability");
  TOS_CHECK(runtime.scheduler().plan(checksum_request()).planned);
}

TOS_TEST(contract_a_withdrawn_proof_ends_eligibility) {
  tos_test::TestRuntime runtime;
  const ExecutionDomainId domain = runtime.add_domain(dpu(25, "dpu.proof"));
  const CapabilitySet same = record_of(runtime.scheduler(), domain).capability.capability;
  TOS_REQUIRE(runtime.backend().set_capability(domain, same, false).ok);
  TOS_REQUIRE(runtime.refresh().ok);
  TOS_CHECK_MSG(!record_of(runtime.scheduler(), domain).capability.authoritative,
                "the backend withdrew its proof and the runtime still relies on it");
  TOS_CHECK(!runtime.scheduler().plan(checksum_request()).planned);
}

TOS_TEST(contract_a_weaker_isolation_invalidates_the_plan) {
  tos_test::TestRuntime runtime;
  const ExecutionDomainId domain = runtime.add_domain(dpu(26, "dpu.isolation"));
  OperationRequest request = checksum_request();
  request.required_isolation = IsolationClass::kSeparateExecutionContext;
  PlanResult planned = runtime.scheduler().plan(request);
  TOS_REQUIRE(planned.planned);
  ExecutionDomainRecord weaker = record_of(runtime.scheduler(), domain);
  weaker.isolation = IsolationClass::kUnknown;
  TOS_REQUIRE(runtime.scheduler().update_domain(weaker).ok());
  TOS_CHECK_MSG(!runtime.scheduler().dispatch(planned.plan).dispatched,
                "an operation went to a domain that lost the isolation it was planned for");
}

TOS_TEST(contract_a_removed_domain_does_not_revive_a_plan) {
  tos_test::TestRuntime runtime;
  const ExecutionDomainId domain = runtime.add_domain(dpu(27, "dpu.removed"));
  const ExecutionDomainRecord record = record_of(runtime.scheduler(), domain);
  PlanResult planned = runtime.scheduler().plan(checksum_request());
  TOS_REQUIRE(planned.planned);
  TOS_REQUIRE(runtime.scheduler().remove_domain(domain).ok);
  TOS_REQUIRE(runtime.scheduler().register_domain(record).ok);
  TOS_CHECK_MSG(!runtime.scheduler().dispatch(planned.plan).dispatched,
                "a plan for a removed domain was dispatched to its successor");
}

TOS_TEST(contract_an_older_load_is_stale_after_a_republication) {
  tos_test::TestRuntime runtime;
  const ExecutionDomainId domain = runtime.add_domain(dpu(28, "dpu.load"));
  Scheduler& scheduler = runtime.scheduler();
  DomainLoadEvidence load = record_of(scheduler, domain).load;
  const auto with_sequence = [&load](std::uint64_t sequence, std::uint32_t utilization) {
    DomainLoadEvidence next = load;
    next.load_generation = LoadGeneration(sequence);
    next.queue_generation = QueueGeneration(sequence);
    next.health_generation = HealthGeneration(sequence);
    next.utilization_percent = utilization;
    return next;
  };
  TOS_REQUIRE(scheduler.publish_load(domain, with_sequence(10, 90)).ok);
  ExecutionDomainRecord again = record_of(scheduler, domain);
  again.generation = again.generation.next();
  again.publisher_sequence = PublisherSequence{};
  TOS_REQUIRE(scheduler.update_domain(again).ok());
  TOS_CHECK_MSG(!scheduler.publish_load(domain, with_sequence(5, 1)).ok,
                "an older load publication replaced a newer one");
  TOS_CHECK_EQ(record_of(scheduler, domain).load.utilization_percent, 90U);
}

TOS_TEST(contract_a_publisher_removes_only_its_own_domains) {
  tos_test::TestRuntime runtime;
  runtime.add_domain(dpu(29, "dpu.mine"));
  SyntheticBackend other("other.backend");
  TOS_REQUIRE(other.add_domain(dpu(30, "dpu.other")).ok);
  LocalDomainPublisher other_publisher(
      runtime.scheduler(), std::shared_ptr<IExecutionBackend>(&other, [](IExecutionBackend*) {}));
  TOS_REQUIRE(other_publisher.sync().ok);
  TOS_REQUIRE(runtime.backend().remove_domain(ExecutionDomainId(29)).ok);
  TOS_REQUIRE(runtime.publisher().withdraw_missing().ok);
  TOS_CHECK(!runtime.scheduler().domains().find(ExecutionDomainId(29)).has_value());
  TOS_CHECK_MSG(runtime.scheduler().domains().find(ExecutionDomainId(30)).has_value(),
                "a publisher removed a domain of another backend");
}

// ---------------------------------------------------------------------------
// Outcomes, retry and fallback.
// ---------------------------------------------------------------------------

TOS_TEST(contract_an_unknown_outcome_is_not_a_definitive_failure) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  config.policy.retry.rules.retryable.fill(true);
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(40, "dpu.unknown"));
  runtime.backend().set_fault(SyntheticFault::kAmbiguousOutcome);
  const DispatchOutcome outcome = submit(runtime);
  TOS_REQUIRE(outcome.dispatch_result.dispatched);
  const ExecutionAttemptId id = outcome.plan_result.plan.attempt;
  runtime.wait_for(id);
  ExecutionAttempt attempt;
  TOS_REQUIRE(runtime.scheduler().attempts().get(id, attempt));
  TOS_CHECK_MSG(attempt.state == AttemptState::kOutcomeUnknown,
                "the backend could not tell the outcome and it was recorded as " +
                    std::string(to_string(attempt.state)));
  TOS_CHECK_EQ(attempt.resolution, AttemptResolution::kAmbiguous);
  TOS_CHECK(!attempt.completion_committed);
  TOS_CHECK_EQ(runtime.scheduler().retry(id).rejection, RetryRejection::kAmbiguousOutcome);
  TOS_CHECK_EQ(runtime.scheduler().reservations().outstanding_count(), std::uint64_t{0});
}

TOS_TEST(contract_an_ambiguous_report_returns_the_capacity) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(41, "dpu.slot", 1));
  for (std::uint32_t i = 0; i < 3; ++i) {
    const DispatchOutcome outcome = submit_withheld(runtime, checksum_request());
    TOS_REQUIRE(outcome.dispatch_result.dispatched);
    TOS_REQUIRE(runtime.scheduler()
                    .report_failure(outcome.plan_result.plan.attempt,
                                    FailureKind::kAmbiguousOutcome, "not acknowledged")
                    .ok);
    TOS_CHECK_MSG(runtime.scheduler().reservations().outstanding_count() == 0U,
                  "an unknown outcome took the slot away for ever");
  }
}

TOS_TEST(contract_no_fallback_while_the_original_is_in_flight) {
  tos_test::TestRuntime runtime;
  runtime.add_domain(dpu(42, "dpu.original"));
  runtime.add_domain(make_synthetic_domain(ExecutionDomainId(43), ExecutionDomainType::kNic, "nic.target"));
  runtime.add_domain(make_synthetic_domain(ExecutionDomainId(44), ExecutionDomainType::kCpu, "cpu.target"));
  OperationRequest request = checksum_request();
  request.allowed_domain_ids = {ExecutionDomainId(42), ExecutionDomainId(43), ExecutionDomainId(44)};
  const DispatchOutcome outcome = submit_withheld(runtime, request);
  TOS_REQUIRE(outcome.dispatch_result.dispatched);
  const FallbackResult refused =
      runtime.scheduler().fallback(outcome.plan_result.plan, FailureKind::kExecutionFailure);
  TOS_CHECK_MSG(!refused.fallback_selected, "a second executor was selected while the first one runs");
  TOS_CHECK_EQ(refused.rejection, FallbackRejection::kOriginalAttemptStillAuthoritative);
  TOS_CHECK_EQ(runtime.channel().release_delayed(), std::size_t{1});
  TOS_CHECK_EQ(runtime.commit_count(), std::size_t{1});
  // Neither may a completed operation run a second time.
  TOS_CHECK(!runtime.scheduler()
                 .fallback(outcome.plan_result.plan, FailureKind::kExecutionFailure)
                 .fallback_selected);
}

TOS_TEST(contract_the_request_decides_about_retry_and_fallback) {
  tos_test::TestRuntime runtime;
  runtime.add_domain(dpu(45, "dpu.permission"));
  runtime.add_domain(make_synthetic_domain(ExecutionDomainId(46), ExecutionDomainType::kCpu, "cpu.permission"));
  OperationRequest request = checksum_request();
  request.retry.allowed = false;
  request.fallback_allowed = false;
  runtime.channel().inject_fault(ChannelFault::kSendFailure);
  const DispatchOutcome outcome = runtime.scheduler().plan_reserve_dispatch(request);
  TOS_REQUIRE(outcome.plan_result.planned);
  TOS_CHECK(!outcome.dispatch_result.dispatched);
  TOS_CHECK_MSG(!runtime.scheduler().retry(outcome.plan_result.plan.attempt).retry_permitted,
                "an operation was retried without the request's permission");
  TOS_CHECK_MSG(!runtime.scheduler()
                     .fallback(outcome.plan_result.plan, FailureKind::kTransportFailure)
                     .fallback_selected,
                "an operation fell back without the request's permission");
}

// ---------------------------------------------------------------------------
// Limits: every configured bound is enforced.
// ---------------------------------------------------------------------------

TOS_TEST(contract_cost_ceilings_are_enforced) {
  tos_test::TestRuntime runtime;
  runtime.add_domain(dpu(50, "dpu.cost"));  // setup cost 100 under the default policy
  OperationRequest request = checksum_request();
  ExecutionEconomics economics;
  economics.maximum_total_cost_units = 99;
  request.economics = economics;
  TOS_CHECK_MSG(!runtime.scheduler().plan(request).planned, "the request's cost ceiling is ignored");
  economics.maximum_total_cost_units = 101;
  request.economics = economics;
  TOS_CHECK(runtime.scheduler().plan(request).planned);
  SchedulerPolicy policy = runtime.scheduler().policy();
  policy.maximum_cost_units = 99;
  TOS_REQUIRE(runtime.scheduler().set_policy(policy).ok);
  TOS_CHECK_MSG(!runtime.scheduler().plan(checksum_request()).planned,
                "the policy's cost ceiling is ignored");
}

TOS_TEST(contract_the_attempt_history_keeps_the_newest) {
  tos_test::TestRuntime::Config config;
  config.limits.max_historical_attempts = 4;
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(51, "dpu.history"));
  ExecutionAttemptId newest;
  for (std::uint32_t i = 0; i < 10; ++i) {
    const DispatchOutcome outcome = submit(runtime, i + 1);
    TOS_REQUIRE(outcome.dispatch_result.dispatched);
    newest = outcome.plan_result.plan.attempt;
    runtime.wait_for(newest);
  }
  TOS_CHECK_MSG(runtime.scheduler().attempts().list(100).size() <= 4U,
                "settled attempts are kept beyond their bound");
  ExecutionAttempt kept;
  TOS_CHECK_MSG(runtime.scheduler().attempts().get(newest, kept), "the newest record was dropped");
}

TOS_TEST(contract_the_reservation_bound_is_enforced) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  config.limits.max_outstanding_reservations = 1;
  tos_test::TestRuntime runtime(config);
  runtime.add_domain(dpu(52, "dpu.bound"));
  PlanResult first = runtime.scheduler().plan(checksum_request());
  PlanResult second = runtime.scheduler().plan(checksum_request());
  TOS_REQUIRE(first.planned && second.planned);
  TOS_REQUIRE(runtime.scheduler().reserve(first.plan).ok);
  TOS_CHECK_MSG(!runtime.scheduler().reserve(second.plan).ok,
                "more reservations are outstanding than the configured bound");
  TOS_CHECK(runtime.scheduler().cancel(first.plan.attempt).cancelled);
  TOS_CHECK(runtime.scheduler().reserve(second.plan).ok);
}

TOS_TEST(contract_the_fence_set_forgets_the_oldest_first) {
  tos_test::TestRuntime::Config config;
  config.limits.max_fenced_boots = 4;
  tos_test::TestRuntime runtime(config);
  // Descending identities: the most recent fences carry the lowest values.
  for (std::uint64_t boot = 120; boot > 110; --boot) {
    TOS_REQUIRE(runtime.scheduler().fence_worker_boot(WorkerBootId(boot), "gone").ok);
  }
  WorkerAuthority& workers = runtime.scheduler().workers();
  TOS_CHECK_MSG(workers.fenced_boots().size() <= 4U, "the fence set grows beyond its bound");
  TOS_CHECK_MSG(workers.fenced_boot_id(WorkerBootId(111)), "the most recent fence was forgotten");
}

TOS_TEST(contract_a_refused_capacity_is_not_published) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();
  tos_test::TestRuntime runtime(config);
  const ExecutionDomainId domain = runtime.add_domain(dpu(53, "dpu.capacity", 2));
  PlanResult planned = runtime.scheduler().plan(checksum_request());
  TOS_REQUIRE(planned.planned);
  TOS_REQUIRE(runtime.scheduler().reserve(planned.plan).ok);
  TOS_CHECK(!runtime.scheduler().publish_capacity(domain, CapacityVector{}).ok);
  TOS_CHECK_MSG(record_of(runtime.scheduler(), domain).capacity[kSlot] == 2U,
                "the registry shows a capacity that the ledger refused");
}

TOS_TEST(contract_host_execution_needs_no_offload_reservation) {
  tos_test::TestRuntime::Config config;
  config.policy = slot_policy();  // require_reservation_for_offload_only is set by default
  tos_test::TestRuntime runtime(config);
  SyntheticDomainConfig cpu =
      make_synthetic_domain(ExecutionDomainId(54), ExecutionDomainType::kCpu, "cpu.exempt");
  cpu.capacity = CapacityVector{};
  runtime.add_domain(cpu);
  const DispatchOutcome outcome = submit(runtime);
  TOS_REQUIRE(outcome.plan_result.planned);
  TOS_CHECK_MSG(outcome.dispatch_result.dispatched,
                "eligible without a reservation, then refused for the lack of one: " +
                    outcome.dispatch_result.status.code);
  if (outcome.dispatch_result.dispatched) runtime.wait_for(outcome.plan_result.plan.attempt);
}

// ---------------------------------------------------------------------------
// Numbers.
// ---------------------------------------------------------------------------

TOS_TEST(contract_operation_identities_never_wrap) {
  tos_test::TestRuntime runtime;
  runtime.add_domain(dpu(60, "dpu.identity"));
  OperationRequest request = checksum_request();
  request.operation_id = TransportOperationId(std::numeric_limits<std::uint64_t>::max());
  TOS_REQUIRE(runtime.scheduler().plan(request).planned);
  const PlanResult next = runtime.scheduler().plan(checksum_request());
  TOS_REQUIRE(next.planned);
  TOS_CHECK_MSG(next.plan.operation.valid(), "the operation counter wrapped to the unset identity");
}

TOS_TEST(contract_ranking_factors_do_not_wrap) {
  constexpr std::uint64_t kHuge = std::numeric_limits<std::uint64_t>::max();
  TOS_CHECK_EQ(normalize_lower_is_better(kHuge / 2, kHuge), 500000);
  TOS_CHECK_EQ(normalize_higher_is_better(kHuge / 4, kHuge), 250000);
  TOS_CHECK_EQ(normalize_lower_is_better(kHuge, kHuge), 0);
  TOS_CHECK_EQ(normalize_higher_is_better(25, 100), 250000);
}

TOS_TEST(contract_an_identity_is_the_whole_text) {
  std::uint64_t value = 77;
  for (const char* text : {"-1", " 5", "+5", "5 ", "0x", "0x-1", "99999999999999999999", "0x10000000000000000"}) {
    TOS_CHECK_MSG(!parse_id(text, value), std::string("accepted as an identity: '") + text + "'");
  }
  TOS_CHECK_EQ(value, std::uint64_t{77});
  TOS_CHECK(parse_id("18446744073709551615", value));
  TOS_CHECK_EQ(value, std::numeric_limits<std::uint64_t>::max());
  TOS_CHECK(parse_id("0x000000000000001f", value));
  TOS_CHECK_EQ(value, std::uint64_t{31});
}

#ifdef _WIN32
TOS_TEST(contract_a_small_payload_cannot_claim_gigabytes) {
  const auto peak = [] {
    PROCESS_MEMORY_COUNTERS counters{};
    counters.cb = sizeof(counters);
    ::K32GetProcessMemoryInfo(::GetCurrentProcess(), &counters, sizeof(counters));
    return static_cast<std::uint64_t>(counters.PeakPagefileUsage);
  };
  const std::uint64_t before = peak();
  ExecutionInvocation invocation;
  invocation.operation_class = opclass::decompress_rle();
  invocation.input = {1, 0xFF, 0xFF, 0xFF, 0x7F, 'x'};  // a run of 2 GiB in six bytes
  const ExecutionOutcome outcome =
      execute_operation_on_host(invocation, OperationClassRegistry::builtins());
  TOS_CHECK(!outcome.success);
  TOS_CHECK_MSG(peak() - before < (64ULL << 20), "memory was taken for a count nobody had checked");
}
#endif
