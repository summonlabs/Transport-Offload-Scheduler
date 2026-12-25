// Contract tests across the wire: who may report what, which session a dispatch goes to,
// what is answered when an answer does not fit, and what stop() may wait for.
//
// Copyright 2026 Summon Software Labs. Apache License 2.0.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "tos/dist/client.hpp"
#include "tos/dist/coordinator.hpp"
#include "tos/dist/protocol.hpp"
#include "tos/dist/worker.hpp"
#include "tos_test_support.hpp"

using namespace tos;

namespace {

dist::CoordinatorConfig local_config() {
  dist::CoordinatorConfig config;
  config.bind_host = "127.0.0.1";
  config.port = 0;
  config.scheduler.policy = make_default_policy();
  config.scheduler.host_node = "test.host";
  return config;
}

/// A peer that sends exactly the frames a test chooses.
class Peer {
 public:
  explicit Peer(std::uint16_t port) {
    Checked<TcpSocket> connected = connect_tcp("127.0.0.1", port);
    TOS_CHECK_MSG(connected.ok(), "connect failed: " + connected.status.code);
    if (connected.ok()) socket_ = std::move(connected.value);
  }
  explicit Peer(TcpSocket socket) : socket_(std::move(socket)) {}

  template <class Message>
  void send(dist::MessageType type, const Message& message) {
    const auto frame = dist::frame_of(type, message);
    TOS_CHECK(frame.ok());
    TOS_CHECK(socket_.send_all(frame.value.data(), frame.value.size()).ok);
  }
  void send_raw(const std::vector<std::uint8_t>& bytes) {
    TOS_CHECK(socket_.send_all(bytes.data(), bytes.size()).ok);
  }

  [[nodiscard]] Checked<dist::Frame> read() {
    std::vector<std::uint8_t> bytes(dist::kFrameHeaderBytes);
    const Status head = socket_.recv_exact(bytes.data(), bytes.size());
    if (!head) return Checked<dist::Frame>::bad(head.code);
    dist::FrameHeader header;
    if (dist::decode_header(bytes.data(), bytes.size(), dist::kMaxFrameBytes, header) !=
        dist::DecodeError::kOk) {
      return Checked<dist::Frame>::bad("test.bad_header");
    }
    bytes.resize(dist::kFrameHeaderBytes + header.length);
    if (header.length > 0) {
      const Status body = socket_.recv_exact(bytes.data() + dist::kFrameHeaderBytes, header.length);
      if (!body) return Checked<dist::Frame>::bad(body.code);
    }
    return dist::decode_frame(bytes.data(), bytes.size());
  }

  template <class Message>
  [[nodiscard]] bool read_as(dist::MessageType type, Message& message) {
    const Checked<dist::Frame> frame = read();
    TOS_CHECK_MSG(frame.ok() && frame.value.type == type,
                  frame.ok() ? "unexpected frame type " +
                                   std::to_string(static_cast<int>(frame.value.type))
                             : frame.status.code);
    return frame.ok() && frame.value.type == type && dist::decode(frame.value.payload, message);
  }

  [[nodiscard]] dist::HelloAckMessage hello(WorkerId worker, WorkerBootId boot) {
    dist::HelloMessage message;
    message.role = dist::PeerRole::kWorker;
    message.name = "contract.worker";
    message.worker = worker;
    message.boot = boot;
    message.host = "test.host";
    send(dist::MessageType::kHello, message);
    dist::HelloAckMessage ack;
    TOS_CHECK(read_as(dist::MessageType::kHelloAck, ack));
    return ack;
  }

 private:
  TcpSocket socket_;
};

/// Wait until every frame this session has sent so far has been handled: the answer to a
/// query comes after them.
void settle(Peer& peer) {
  dist::QueryRequestMessage query;
  query.kind = dist::QueryKind::kVersion;
  peer.send(dist::MessageType::kQueryRequest, query);
  dist::QueryResponseMessage response;
  TOS_CHECK(peer.read_as(dist::MessageType::kQueryResponse, response));
}

/// Register an incarnation and publish one synthetic domain with current evidence.
void serve_domain(Peer& peer, WorkerId worker, WorkerBootId boot, ExecutionDomainId domain,
                  const std::string& name) {
  TOS_CHECK(peer.hello(worker, boot).accepted);
  SyntheticBackend backend("contract.peer");
  SyntheticDomainConfig config = make_synthetic_domain(domain, ExecutionDomainType::kDpu, name);
  config.worker = worker;
  config.worker_boot = boot;
  TOS_CHECK(backend.add_domain(config).ok);
  dist::DomainPublishMessage publish;
  publish.record = backend.discover_domains().front();
  peer.send(dist::MessageType::kDomainPublish, publish);
  dist::LoadUpdateMessage load;
  load.domain = domain;
  load.load = publish.record.load;
  peer.send(dist::MessageType::kLoadUpdate, load);
  settle(peer);
}

OperationRequest checksum_request(std::size_t bytes) {
  return tos_test::make_request(opclass::checksum_crc32c(), bytes);
}

DispatchOutcome dispatch_to(Scheduler& scheduler, std::size_t bytes = 256) {
  const std::vector<std::uint8_t> payload = tos_test::make_payload(bytes, 5);
  return scheduler.plan_reserve_dispatch(checksum_request(bytes), payload);
}

std::vector<std::uint8_t> file_bytes(const std::string& path) {
  const auto read = read_file_bytes(path, std::size_t{1} << 26);
  return read.ok() ? read.value : std::vector<std::uint8_t>{};
}

dist::ClientConfig client_config(std::uint16_t port) {
  dist::ClientConfig config;
  config.port = port;
  config.name = "contract.client";
  return config;
}

}  // namespace

TOS_TEST(network_a_refused_port_leaves_the_state_file_alone) {
  const std::string path = "tos_contract_port.state";
  (void)remove_file(path);
  dist::CoordinatorConfig first_config = local_config();
  first_config.scheduler.enable_persistence = true;
  first_config.scheduler.state_path = path;
  dist::OffloadCoordinator first(first_config);
  TOS_REQUIRE(first.start().ok);
  TOS_REQUIRE(first.scheduler().save_state().ok);
  const std::vector<std::uint8_t> before = file_bytes(path);
  TOS_REQUIRE(!before.empty());

  dist::CoordinatorConfig second_config = first_config;
  second_config.port = first.port();
  dist::OffloadCoordinator second(second_config);
  TOS_CHECK(!second.start().ok);
  TOS_CHECK_MSG(file_bytes(path) == before,
                "a coordinator that never served rewrote the state of the one that does");
  TOS_CHECK(first.stop().ok);
  (void)remove_file(path);
}

TOS_TEST(network_only_the_executor_reports_about_an_attempt) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  Scheduler& scheduler = coordinator.scheduler();
  Peer executor(coordinator.port());
  serve_domain(executor, WorkerId(0x11), WorkerBootId(0x101), ExecutionDomainId(1), "dpu.executor");
  const DispatchOutcome outcome = dispatch_to(scheduler);
  TOS_REQUIRE(outcome.dispatch_result.dispatched);
  const ExecutionAttemptId attempt = outcome.plan_result.plan.attempt;

  // Another registered worker, under its own valid identity.
  Peer stranger(coordinator.port());
  const dist::HelloAckMessage ack = stranger.hello(WorkerId(0x12), WorkerBootId(0x102));
  TOS_REQUIRE(ack.accepted);
  dist::FailureReportMessage report;
  report.attempt = attempt;
  report.generation = outcome.plan_result.plan.attempt_generation;
  report.dispatch = outcome.dispatch_result.dispatch;
  report.boot = WorkerBootId(0x102);
  report.epoch = ack.epoch;
  report.kind = FailureKind::kExecutionFailure;
  stranger.send(dist::MessageType::kFailureReport, report);

  // A peer that never introduced itself.
  Peer anonymous(coordinator.port());
  dist::DispatchRejectedMessage rejected;
  rejected.attempt = attempt;
  rejected.dispatch = outcome.dispatch_result.dispatch;
  rejected.code = "worker.injected";
  anonymous.send(dist::MessageType::kDispatchRejected, rejected);

  dist::ErrorMessage error;
  TOS_CHECK(stranger.read_as(dist::MessageType::kError, error));
  TOS_CHECK_EQ(error.code, std::string("session.attempt_not_owned"));
  TOS_CHECK(anonymous.read_as(dist::MessageType::kError, error));

  ExecutionAttempt stored;
  TOS_REQUIRE(scheduler.attempts().get(attempt, stored));
  TOS_CHECK_MSG(stored.state == AttemptState::kDispatched,
                "a peer that does not run the attempt closed it as " +
                    std::string(to_string(stored.state)));
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_a_dispatch_goes_to_the_incarnation_it_is_bound_to) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  Peer former(coordinator.port());
  serve_domain(former, WorkerId(0x21), WorkerBootId(0x201), ExecutionDomainId(2), "dpu.shared");
  Peer owner(coordinator.port());
  serve_domain(owner, WorkerId(0x22), WorkerBootId(0x202), ExecutionDomainId(2), "dpu.shared");
  const DispatchOutcome outcome = dispatch_to(coordinator.scheduler());
  TOS_REQUIRE(outcome.dispatch_result.dispatched);
  TOS_CHECK_EQ(outcome.plan_result.plan.binding.worker_boot, WorkerBootId(0x202));
  // The next frame of the former owner answers its own query, not a foreign dispatch.
  settle(former);
  dist::DispatchRequestMessage request;
  if (tos_test::failure_count() == 0) {
    TOS_CHECK(owner.read_as(dist::MessageType::kDispatchRequest, request));
    TOS_CHECK_EQ(request.envelope.attempt, outcome.plan_result.plan.attempt);
  }
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_a_former_owner_cannot_change_the_evidence) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  Peer former(coordinator.port());
  serve_domain(former, WorkerId(0x23), WorkerBootId(0x203), ExecutionDomainId(3), "dpu.evidence");
  Peer owner(coordinator.port());
  serve_domain(owner, WorkerId(0x24), WorkerBootId(0x204), ExecutionDomainId(3), "dpu.evidence");
  dist::LoadUpdateMessage load;
  load.domain = ExecutionDomainId(3);
  load.load.load_generation = LoadGeneration(900);
  load.load.queue_generation = QueueGeneration(900);
  load.load.health_generation = HealthGeneration(900);
  load.load.evidence = EvidenceGeneration(900);
  load.load.healthy = false;
  former.send(dist::MessageType::kLoadUpdate, load);
  dist::QueryRequestMessage query;
  query.kind = dist::QueryKind::kVersion;
  former.send(dist::MessageType::kQueryRequest, query);
  TOS_CHECK(former.read().ok());  // the refusal, or the answer to the query
  ExecutionDomainRecord record;
  TOS_REQUIRE(coordinator.scheduler().domains().get(ExecutionDomainId(3), record));
  TOS_CHECK_MSG(record.load.healthy, "a worker that lost the domain declared it unhealthy");
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_one_session_is_one_incarnation) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  Scheduler& scheduler = coordinator.scheduler();
  {
    Peer peer(coordinator.port());
    serve_domain(peer, WorkerId(0x31), WorkerBootId(0x301), ExecutionDomainId(4), "dpu.identity");
    TOS_CHECK_MSG(!peer.hello(WorkerId(0x32), WorkerBootId(0x302)).accepted,
                  "a session took a second identity and dropped the first one");
  }
  // The first incarnation is gone with its session, and so is its domain.
  tos_test::wait_until([&] { return coordinator.session_count() == 0U; });
  tos_test::wait_until([&] {
    ExecutionDomainRecord record;
    return scheduler.workers().fenced_boot_id(WorkerBootId(0x301)) &&
           scheduler.domains().get(ExecutionDomainId(4), record) && record.fenced;
  });
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_an_answer_that_does_not_fit_is_still_an_answer) {
  dist::CoordinatorConfig config = local_config();
  config.max_frame_bytes = 4096;
  dist::OffloadCoordinator coordinator(config);
  TOS_REQUIRE(coordinator.start().ok);
  auto backend = std::make_shared<SyntheticBackend>("contract.many");
  for (std::uint64_t id = 1; id <= 16; ++id) {
    TOS_REQUIRE(backend
                    ->add_domain(make_synthetic_domain(ExecutionDomainId(id), ExecutionDomainType::kDpu,
                                                       "dpu.many." + std::to_string(id)))
                    .ok);
  }
  LocalDomainPublisher publisher(coordinator.scheduler(), backend);
  TOS_REQUIRE(publisher.sync().ok);
  dist::CoordinatorClient client(client_config(coordinator.port()));
  TOS_REQUIRE(client.connect_and_hello().ok);
  // Without an answer this call never returns.
  const auto snapshot = client.query(dist::QueryKind::kSnapshot);
  TOS_REQUIRE(snapshot.ok());
  TOS_CHECK(!snapshot.value.ok);
  TOS_CHECK_EQ(snapshot.value.code, std::string("query.response_too_large"));
  const auto planned = client.submit(checksum_request(64), {}, false);
  TOS_REQUIRE(planned.ok());
  TOS_CHECK(planned.value.planned);
  TOS_CHECK(client.query(dist::QueryKind::kVersion).ok());
  TOS_CHECK(client.close().ok);
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_an_unknown_offload_requirement_is_refused) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  dist::CoordinatorClient client(client_config(coordinator.port()));
  TOS_REQUIRE(client.connect_and_hello().ok);
  const PolicyGeneration before = coordinator.scheduler().policy_generation();
  // 257 names a known value once it is cut down to the width of the enumeration.
  for (const std::uint64_t value : {std::uint64_t{9}, std::uint64_t{257}}) {
    const auto answer = client.admin(dist::AdminAction::kSetOffloadRequirement, 0, "test", value);
    TOS_REQUIRE(answer.ok());
    TOS_CHECK_MSG(!answer.value.ok, "applied an offload requirement that does not exist");
  }
  TOS_CHECK_EQ(coordinator.scheduler().policy_generation(), before);
  TOS_CHECK(client.close().ok);
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_plan_only_submissions_do_not_exhaust_the_coordinator) {
  dist::CoordinatorConfig config = local_config();
  config.scheduler.limits.max_pending_plans = 3;
  dist::OffloadCoordinator coordinator(config);
  TOS_REQUIRE(coordinator.start().ok);
  auto backend = std::make_shared<SyntheticBackend>("contract.plans");
  TOS_REQUIRE(backend
                  ->add_domain(make_synthetic_domain(ExecutionDomainId(5), ExecutionDomainType::kDpu,
                                                     "dpu.plans"))
                  .ok);
  LocalDomainPublisher publisher(coordinator.scheduler(), backend);
  TOS_REQUIRE(publisher.sync().ok);
  dist::CoordinatorClient client(client_config(coordinator.port()));
  TOS_REQUIRE(client.connect_and_hello().ok);
  for (int i = 0; i < 9; ++i) {
    const auto answer = client.submit(checksum_request(64), {}, false);
    TOS_REQUIRE(answer.ok());
    TOS_CHECK_MSG(answer.value.planned, "submission " + std::to_string(i) + ": " + answer.value.code);
  }
  TOS_CHECK(client.close().ok);
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_stop_does_not_wait_for_a_peer_that_stopped_reading) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  Peer silent(coordinator.port());
  serve_domain(silent, WorkerId(0x41), WorkerBootId(0x401), ExecutionDomainId(6), "dpu.silent");
  std::atomic<int> sent{0};
  std::atomic<bool> finished{false};
  std::thread sender([&] {
    for (int i = 0; i < 64; ++i) {
      if (!dispatch_to(coordinator.scheduler(), 500 * 1024).dispatch_result.dispatched) break;
      sent.fetch_add(1);
    }
    finished.store(true);
  });
  // The peer never reads, so the sender comes to a halt inside a send. An early stop() is
  // legal as well: this wait only decides how hard the test is, never whether it passes.
  int seen = -1;
  while (!finished.load() && seen != sent.load()) {
    seen = sent.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
  }
  TOS_CHECK(coordinator.stop().ok);  // hangs when it waits for the peer
  sender.join();
}

TOS_TEST(network_a_refused_peer_learns_the_reason) {
  dist::CoordinatorConfig config = local_config();
  config.max_sessions = 1;
  dist::OffloadCoordinator coordinator(config);
  TOS_REQUIRE(coordinator.start().ok);
  Peer only(coordinator.port());
  settle(only);
  for (int i = 0; i < 20; ++i) {
    // The peer has already spoken when it is refused. A connection that is closed over
    // unread data is reset, and the reason is lost with it.
    Peer refused(coordinator.port());
    dist::HelloMessage hello;
    hello.role = dist::PeerRole::kClient;
    hello.name = "contract.refused";
    refused.send(dist::MessageType::kHello, hello);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));  // time for a reset to arrive
    dist::ErrorMessage error;
    TOS_CHECK(refused.read_as(dist::MessageType::kError, error));
    TOS_CHECK_EQ(error.code, std::string("coordinator.session_limit"));
  }
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_a_client_does_not_read_on_after_a_broken_answer) {
  SocketRuntime sockets;
  TcpListener listener;
  TOS_REQUIRE(listener.listen_on("127.0.0.1", 0).ok);
  std::thread server([&listener] {
    Checked<TcpSocket> accepted = listener.accept_one();
    TOS_CHECK(accepted.ok());
    Peer peer(std::move(accepted.value));
    dist::HelloMessage hello;
    TOS_CHECK(peer.read_as(dist::MessageType::kHello, hello));
    dist::HelloAckMessage ack;
    ack.accepted = true;
    ack.code = "ok";
    peer.send(dist::MessageType::kHelloAck, ack);
    TOS_CHECK(peer.read().ok());
    // A header that is not one, followed by a well-formed answer to nothing.
    peer.send_raw(std::vector<std::uint8_t>(dist::kFrameHeaderBytes, 0x55));
    dist::QueryResponseMessage leftover;
    leftover.ok = true;
    leftover.code = "leftover";
    peer.send(dist::MessageType::kQueryResponse, leftover);
    (void)peer.read();  // until the client is gone
  });
  {
    dist::CoordinatorClient client(client_config(listener.port()));
    TOS_CHECK(client.connect_and_hello().ok);
    TOS_CHECK(!client.query(dist::QueryKind::kSnapshot).ok());
    const auto second = client.query(dist::QueryKind::kVersion);
    TOS_CHECK_MSG(!second.ok(), "the rest of a broken answer was taken for the next one");
  }
  server.join();
}

TOS_TEST(network_request_stop_ends_a_waiting_worker) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  dist::WorkerConfig config;
  config.coordinator_port = coordinator.port();
  config.name = "contract.stop";
  config.host = "test.host";
  config.backend = std::make_shared<SyntheticBackend>("contract.idle");
  dist::OffloadWorker worker(config);
  TOS_REQUIRE(worker.connect_and_register().ok);
  std::thread serving([&worker] { TOS_CHECK(worker.run().ok); });
  std::this_thread::sleep_for(std::chrono::milliseconds(50));  // most likely inside the read by now
  worker.request_stop();
  serving.join();  // hangs when only a flag is set
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_every_load_publication_advances) {
  dist::OffloadCoordinator coordinator(local_config());
  TOS_REQUIRE(coordinator.start().ok);
  auto backend = std::make_shared<SyntheticBackend>("contract.load");
  TOS_REQUIRE(backend
                  ->add_domain(make_synthetic_domain(ExecutionDomainId(1), ExecutionDomainType::kDpu,
                                                     "dpu.repeat"))
                  .ok);
  dist::WorkerConfig config;
  config.coordinator_port = coordinator.port();
  config.name = "contract.load";
  config.host = "test.host";
  config.backend = backend;
  config.domain_id_base = 700;
  config.provenance = Provenance::kSynthetic;
  dist::OffloadWorker worker(config);
  TOS_REQUIRE(worker.connect_and_register().ok);
  const std::uint64_t first = worker.domains().front().load.load_generation.value();
  for (int i = 0; i < 3; ++i) TOS_REQUIRE(worker.publish_load().ok);
  // Never becomes true when repeated publications carry one and the same sequence.
  tos_test::wait_until([&] {
    ExecutionDomainRecord record;
    return coordinator.scheduler().domains().get(ExecutionDomainId(700), record) &&
           record.load.load_generation.value() == first + 3;
  });
  TOS_CHECK(coordinator.stop().ok);
}

TOS_TEST(network_tools_refuse_arguments_they_do_not_understand) {
  const auto exit_code = [](const std::vector<std::string>& arguments) {
    auto tool = tos_test::spawn_tool("tos_inspect", arguments);
    TOS_CHECK_MSG(tool.ok(), tool.status.code);
    if (!tool.ok()) return -1;
    const Checked<int> code = wait_process(tool.value);
    close_process(tool.value);
    return code.ok() ? code.value : -1;
  };
  TOS_CHECK_EQ(exit_code({"version"}), 0);
  TOS_CHECK_MSG(exit_code({"version", "--prot", "1"}) == 2, "a misspelled option was ignored");
  TOS_CHECK_MSG(exit_code({"snapshot", "--port", "65537"}) == 2, "a port was cut down to 16 bits");
  TOS_CHECK_MSG(exit_code({"snapshot", "--port", "1x"}) == 2, "a port was read in part");
  TOS_CHECK_MSG(exit_code({"attempt", "-1", "--port", "1"}) == 2, "a sign became an identity");
}
