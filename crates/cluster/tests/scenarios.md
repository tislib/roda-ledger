# Cluster crate — test scenarios

An index of every test under `crates/cluster/tests/`, with a one-sentence description, a short scenario, and a remark noting gaps / oddities / known limitations. Use this to audit coverage at a glance.

Files are listed in directory order. A **Coverage gaps** section closes the document.

## Test infrastructure

- **No local `tests/common/`.** All shared helpers live in the parent crate's `cluster::testing` module, exposed as `ClusterTestingConfig` (build a cluster with `cluster(N)` or `standalone()`) and `ClusterTestingControl` (start / stop nodes, wait-for-leader, write helpers, assertion helpers like `require_balance`, `require_transaction_committed`, `require_pipeline_commit_at_least`).
- Most tests run real processes / sockets in a multi-thread tokio runtime (`flavor = "multi_thread", worker_threads = 1`). There is no deterministic in-process simulator at this layer — timing is real.
- Three layers per the project memory: **up** (consensus + replication), **down** (ledger), **driver** (gRPC). Tests do not split cleanly along those lines; the gap analysis at the end maps observed coverage back to each layer.

## `basic_test.rs`

Smoke test for the leader → follower replication pipeline.

### `cluster_leader_replicates_to_follower`
- **Description**: 2-node cluster: leader accepts 200 deposits and the follower converges to the same balance.
- **Scenario**: Boot 2-node cluster, wait for leader, verify the follower rejects a write with `FailedPrecondition`, drive 200 deposits on the leader with `WaitLevel::ClusterCommit`, then `require_balance` on both nodes.
- **Remark**: Single happy-path test in the file. Hardcoded 5s leader-wait timeout. No fault injection beyond role enforcement.

## `client_test.rs`

`NodeClient` (single-node gRPC client) end-to-end coverage. All tests share a `setup()` helper that boots a standalone cluster + raw `NodeClient`.

### `test_deposit`
- **Description**: Fire-and-forget deposit returns a positive `tx_id`.
- **Scenario**: Standalone, call `client.deposit(1, 1000, 0)`, assert `tx_id > 0`.
- **Remark**: Only checks tx_id assignment — no durability / balance follow-up.

### `test_withdraw`
- **Description**: Fire-and-forget withdraw after funding returns a positive `tx_id`.
- **Scenario**: Standalone, deposit 2000 to account 1, withdraw 500, assert tx_id > 0.
- **Remark**: No balance check after withdraw.

### `test_transfer`
- **Description**: Fire-and-forget transfer returns a positive `tx_id`.
- **Scenario**: Standalone, fund A with 1000, transfer 400 to B, assert tx_id > 0.
- **Remark**: No final balance validation.

### `test_deposit_and_wait_snapshot`
- **Description**: `WaitLevel::Snapshot` deposit is reflected in a subsequent balance read.
- **Scenario**: Standalone, deposit 500 to account 1 with Snapshot, read balance, assert == 500.
- **Remark**: Validates snapshot watermark + balance consistency.

### `test_withdraw_and_wait_insufficient_funds`
- **Description**: Withdrawal on an unfunded account returns `INSUFFICIENT_FUNDS`.
- **Scenario**: Standalone, attempt `withdraw(99, 1000, 0)` on empty account, assert `fail_reason == 1`.
- **Remark**: Tests rejection path; no balance follow-up.

### `test_transfer_and_wait`
- **Description**: Transfer with Snapshot wait leaves A and B with correct balances.
- **Scenario**: Deposit 1000 to A (Snapshot), transfer 400 to B (Snapshot), assert A=600, B=400.
- **Remark**: Good end-to-end transfer validation.

### `test_deposit_batch`
- **Description**: A batch deposit returns ordered `tx_id`s.
- **Scenario**: Batch of 3 deposits, assert 3 tx_ids returned in ascending order.
- **Remark**: Only checks sequencing — no balance check.

### `test_deposit_batch_and_wait`
- **Description**: Batch deposit with Snapshot wait produces correct final balances.
- **Scenario**: Batch [100 to acct 1, 200 to acct 2], assert both succeed and balances match.
- **Remark**: Good batch+snapshot coverage.

### `test_get_balance_empty`
- **Description**: Reading the balance of a never-touched account returns 0.
- **Scenario**: `get_balance(42)` on an untouched account.
- **Remark**: Default-state check.

### `test_get_balances`
- **Description**: Vectorized balance query returns each account's balance (including never-touched).
- **Scenario**: Batch deposit to accounts 10 & 11, then `get_balances([10, 11, 12])`, assert [100, 200, 0].
- **Remark**: Mix of written and unwritten accounts.

### `test_get_transaction_status`
- **Description**: Transaction status after Snapshot wait is `ON_SNAPSHOT`.
- **Scenario**: Deposit with Snapshot, query `get_transaction_status(tx_id)`, assert status == 3 and fail_reason == 0.
- **Remark**: Validates the status enum.

### `test_get_transaction_statuses`
- **Description**: Vectorized status query returns the correct status for each tx.
- **Scenario**: Two Snapshot deposits, batch status query, assert both `ON_SNAPSHOT`.
- **Remark**: Vectorized read.

### `test_get_pipeline_index`
- **Description**: After Snapshot deposit, all three pipeline watermarks (compute, commit, snapshot) are at or beyond the tx_id.
- **Scenario**: Snapshot deposit, query pipeline index, assert all three watermarks ≥ tx_id.
- **Remark**: Validates monotonic watermark advance.

### `test_get_transaction`
- **Description**: Transaction record fetch by `tx_id` returns the journal entries.
- **Scenario**: Snapshot deposit 777 to account 5, fetch tx, assert tx_id matches and `entries.len() == 2` (system credit + account debit).
- **Remark**: Validates the double-entry shape.

### `test_get_account_history`
- **Description**: Account history range query returns at least one entry after deposits.
- **Scenario**: Three deposits to account 1, query history range, assert non-empty.
- **Remark**: **Weak assertion** — only checks non-empty, not detailed structure or count.

### `test_deposit_restart_withdraw`
- **Description**: A `LedgerClient` continues to work across a server restart on the same port (client transparently reconnects).
- **Scenario**: Deposit 1000, stop server, restart on the same port, same client object calls withdraw 300, assert balance == 700.
- **Remark**: Regression guard for client-side reconnect logic; commented as such in code. Implicit hardcoded sleeps in stop/restart.

## `cluster_client_test.rs`

`ClusterClient` (multi-node aware) coverage including failover behavior.

### `cluster_client_routes_writes_to_leader_and_reads_round_robin`
- **Description**: `ClusterClient` routes writes to the leader and balances reads round-robin across all replicas.
- **Scenario**: 3-node cluster, build a `ClusterClient` with all 3 URLs, deposit 50 to account 100 with `ClusterCommit`, poll every node's snapshot until ≥ tx_id, round-robin read the same account 6 times.
- **Remark**: Hardcoded 20ms poll interval + 15s per-node deadline. Validates convergence before round-robin.

### `cluster_client_exposes_leader_and_per_node_clients`
- **Description**: `ClusterClient.leader()` and `.node(i)` facades both work.
- **Scenario**: 2-node cluster, deposit via `.leader()`, query pipeline index via `.node(0)`.
- **Remark**: Light validation — doesn't deeply assert on results.

### `cluster_client_writes_survive_leader_failover`
- **Description**: After killing the leader, the `ClusterClient` retries through the new leader and writes succeed.
- **Scenario**: 3-node cluster, pre-failover deposit, kill leader, wait for new leader, two post-failover deposits, assert final balance == 150.
- **Remark**: Tests `ClusterLeaderClient` rotation logic. Implicit stop/start delays.

### `cluster_client_transfer_after_leader_restart` — **`#[ignore]`**
- **Description**: Transfer (vs. deposit) after killing and restarting the leader on the same port.
- **Scenario**: 3-node cluster, fund A=1000, kill leader, restart on same port, transfer A→B 400, assert A=600, B=400, zero-sum.
- **Remark**: **Ignored — likely flaky.** Same shape as the failover test but with a transfer op and a restart on the same port. The no-`#[ignore]` deposit-only failover test stays passing, so the flake is specific to either restart-on-same-port timing or the transfer path.

### `node_client_works_standalone`
- **Description**: Regression guard — bare `NodeClient` (no cluster wrapper) still works.
- **Scenario**: Standalone, connect a `NodeClient`, Snapshot deposit 50 to account 100, assert balance == 50.
- **Remark**: Guards against `ClusterClient` refactors breaking the simpler client API.

## `config_test.rs`

Static config validation and quorum/topology smoke tests.

### `validate_rejects_self_missing_from_peers`
- **Description**: `Config::validate` rejects a peer list that does not contain `self`.
- **Scenario**: Parse TOML with `node_id=1` and peers=[`peer_id=2`], expect `ConfigError::Invalid` mentioning "does not contain self".
- **Remark**: Sync `#[test]`. Deployment-time check.

### `validate_rejects_duplicate_peer_ids`
- **Description**: `Config::validate` rejects duplicate peer IDs.
- **Scenario**: Parse TOML with two peers both `peer_id=1`, expect error containing "duplicate".
- **Remark**: Sync `#[test]`.

### `validate_rejects_zero_node_id`
- **Description**: `Config::validate` rejects `node_id=0`.
- **Scenario**: Parse TOML with `node_id=0`, expect error mentioning `node_id`.
- **Remark**: Sync `#[test]`. Enforces the reserved-zero rule.

### `standalone_default_is_valid`
- **Description**: `Config::default()` is a valid standalone config (no cluster block).
- **Scenario**: Build default config, assert `!is_clustered()`, `cluster_size == 1`, no other peers, `validate()` passes.
- **Remark**: Sync `#[test]`.

### `standalone_serves_writes_with_no_node_grpc`
- **Description**: Standalone boots only the Ledger gRPC port; node gRPC is unbound.
- **Scenario**: Boot standalone harness, assert `node_port(0) == 0`, deposit returns `tx_id == 1`.
- **Remark**: `tx_id == 1` doubles as a genesis check.

### `single_node_cluster_boots_directly_as_leader`
- **Description**: A 1-node cluster skips the election and boots as Leader immediately.
- **Scenario**: 1-node cluster, `wait_for_leader(500ms)`, deposit with `ClusterCommit` must succeed.
- **Remark**: Tight 500ms timeout guards against any spurious election delay — would catch regressions in the `initial_role` shortcut.

### `two_node_cluster_requires_both_for_cluster_commit`
- **Description**: A 2-node cluster needs both nodes alive for `ClusterCommit` (majority = 2 of 2).
- **Scenario**: 2-node cluster, baseline deposit succeeds, stop follower (busy-wait for port release), retry deposit with no_retry times out.
- **Remark**: Uses `wait_port_free` helper (50ms ticks, 5s deadline). Confirms boundary at `N=2`.

### `three_node_cluster_tolerates_one_failure`
- **Description**: 3-node cluster survives a single non-leader failure (2/3 majority).
- **Scenario**: Stop one follower, deposit with `ClusterCommit` succeeds.
- **Remark**: Standard majority test.

### `five_node_cluster_tolerates_two_failures`
- **Description**: 5-node cluster survives 2 non-leader failures (3/5 majority).
- **Scenario**: Stop two non-leaders, deposit with `ClusterCommit` succeeds.
- **Remark**: Larger quorum boundary.

### `cluster_peer_list_is_symmetric_across_nodes`
- **Description**: All nodes list the same number of peers.
- **Scenario**: 3-node cluster, collect `peer_lists` from all nodes, assert `len == 3`.
- **Remark**: **Incomplete assertion.** Only checks count — does not compare the lists element-by-element. A node misconfigured to point at the wrong peer set would still pass.

## `correctness_test.rs`

Invariant tests under load and churn.

### `balances_converge_across_nodes_after_churn`
- **Description**: Balances converge on every node after rounds of writes interleaved with leader churn.
- **Scenario**: 3-node cluster, 3 rounds of 10 deposits to A and B with `ClusterCommit`, each round (except round 2) kills + restarts the current leader. Total 30 deposits per account.
- **Remark**: Good stress for replication + leader transitions. Hardcoded round shape.

### `zero_sum_holds_on_every_node_after_load`
- **Description**: Double-entry zero-sum invariant (`account + system == 0`) holds on every node.
- **Scenario**: 3-node cluster, deposit 10_000 to A, 50 transfers of 100 from A→B, verify A=9500, B=5000, system=-14500 on every node.
- **Remark**: Strong invariant.

### `cluster_commit_acked_tx_survives_one_node_failure`
- **Description**: Every `ClusterCommit`-acked write is still committed after killing a node.
- **Scenario**: 3-node cluster, 10 `ClusterCommit` deposits (record tx_ids), kill node 0, verify every recorded tx_id is still Committed.
- **Remark**: Core durability test.

### `cluster_commit_advances_under_burst`
- **Description**: Under a 10k fire-and-forget burst, `cluster_commit_index` advances on all nodes within 60s.
- **Scenario**: 3-node cluster, fire 10_000 deposits with no wait, poll all nodes' cluster_commit ≥ 10_000 (50ms ticks, 60s deadline), verify final balance.
- **Remark**: Heaviest write load in the suite. Comment claims this exercises the fast-backoff (ConflictIndex/Term) path but doesn't directly assert it.

### `wal_is_byte_exact_across_replicas`
- **Description**: Followers' WAL records are byte-identical to the leader's.
- **Scenario**: 3-node cluster with 5ms replication poll, 20 `ClusterCommit` deposits, poll followers until committed, then fetch full `GetLog` from leader and followers and compare record-by-record.
- **Remark**: Strong replication-fidelity test. Catches silent encoding divergence.

## `election_test.rs`

Cold-boot and failover election timing.

### `three_nodes_elect_a_unique_leader_from_cold_boot`
- **Description**: 3-node cold-boot elects exactly one leader within ~5 election timeouts, the single-leader invariant holds for 400ms, and after killing the leader a different node wins re-election.
- **Scenario**: 3-node cluster with 5ms replication poll, `wait_for_leader(1500ms)`, then sample every 40ms for 400ms to verify no two leaders share a term. Kill the leader, `wait_for_leader(1500ms)`, assert the new leader's node_id ≠ old one.
- **Remark**: Hardcoded 300ms election-timer assumption in the comment. The 400ms sampling window is the only place in the suite that explicitly checks the single-leader invariant. Times are real wall-clock, so this test is sensitive to CI noise.

## `fault_test.rs`

Process / node failure scenarios.

### `kill_leader_no_committed_tx_lost`
- **Description**: Killing the leader does not lose any `ClusterCommit`-acked write.
- **Scenario**: 3-node cluster, 15 deposits with `ClusterCommit` (record all tx_ids + expected balance), kill leader, wait for new leader, verify all tx_ids Committed and balance intact.
- **Remark**: Fundamental durability test.

### `kill_follower_leader_continues`
- **Description**: Killing a follower does not block the leader.
- **Scenario**: 3-node cluster, baseline deposit, kill follower, second deposit with `ClusterCommit` still succeeds.
- **Remark**: Simple 2-of-3 availability check.

### `kill_two_of_three_blocks_cluster_commit`
- **Description**: With both followers down, `ClusterCommit` writes time out.
- **Scenario**: 3-node cluster, baseline deposit, kill both followers, retry deposit with no_retry, expect timeout.
- **Remark**: Quorum boundary at N=3.

### `kill_two_of_five_cluster_continues`
- **Description**: 5-node cluster survives 2 non-leader failures.
- **Scenario**: 5-node cluster, kill 2 non-leaders, deposit with `ClusterCommit` succeeds.
- **Remark**: Larger boundary.

### `kill_three_of_five_blocks_cluster_commit`
- **Description**: 5-node cluster blocks `ClusterCommit` after 3 failures.
- **Scenario**: 5-node cluster, kill 3 non-leaders, deposit with no_retry times out.
- **Remark**: Larger boundary failure case.

### `full_restart_preserves_committed_data`
- **Description**: Cold restart of every node preserves all `ClusterCommit`-acked writes.
- **Scenario**: 3-node cluster, 10 `ClusterCommit` deposits, stop all 3, start all 3, wait for new leader (15s), verify balance.
- **Remark**: Cold-restart durability. 15s leader-wait is generous.

### `repeated_leader_churn_preserves_commits`
- **Description**: 3 rounds of (5 deposits + kill+restart leader) preserves every committed tx.
- **Scenario**: 3-node cluster, 3 churn rounds (15 total deposits), verify every recorded tx_id Committed.
- **Remark**: Churn resilience.

### `killed_leader_rejoins_as_follower`
- **Description**: A killed leader rejoins as a follower under the new leader without panic.
- **Scenario**: 3-node cluster, 10 deposits, kill leader, wait for new leader, restart old leader, re-`wait_for_leader`, expect a single leader to exist.
- **Remark**: Code comment notes the divergent-tail recovery path (`start_with_recovery_until`) isn't easily forced from the harness, so the test only checks "no panic + single leader" — weaker than the scenario it nominally exists for.

### `election_completes_with_one_node_silent`
- **Description**: Election completes when 1 of 3 nodes never starts.
- **Scenario**: 3-node config with `autostart=false`, manually start nodes 0 & 1, `wait_for_leader(10s)`.
- **Remark**: Exercises the RequestVote timeout (silent peer ≈ transport failure).

### `slow_follower_does_not_block_majority`
- **Description**: A lagged follower (stopped during writes, restarted later) does not block `ClusterCommit`.
- **Scenario**: 3-node cluster (5ms replication poll), stop one follower, drive 20 `ClusterCommit` deposits, restart follower, wait until its pipeline_commit ≥ 20.
- **Remark**: Effectively a "follower restart" test rather than a "slow link" surrogate — the comment uses the latter framing.

## `lifecycle_test.rs`

Resource lifecycle: ports, temp dirs, supervisor abort, state preservation.

### `supervisor_abort_releases_all_ports`
- **Description**: After `stop_node`, both client and node ports are immediately bindable.
- **Scenario**: 1-node cluster, capture ports, stop_node, verify both ports free.
- **Remark**: Indirect test of task cleanup.

### `harness_drop_removes_owned_temp_dir`
- **Description**: Dropping a harness with an owned temp dir removes the directory.
- **Scenario**: 1-node cluster in a temp dir, drop scope, sleep 100ms, assert dir gone.
- **Remark**: Hardcoded 100ms sleep relies on async cleanup being fast.

### `caller_owned_data_dir_survives_drop`
- **Description**: When the caller supplies `data_dir_root`, drop does NOT remove it.
- **Scenario**: Standalone with an explicit timestamped dir, drop scope, sleep 100ms, assert dir still exists; then `rm -rf` to clean up.
- **Remark**: Tests ownership semantics. Manual `rm -rf` cleanup is unusual for a test but acceptable here.

### `cluster_node_restart_preserves_state`
- **Description**: Restarting a node on the same data dir preserves WAL + term + snapshot state.
- **Scenario**: 1-node cluster, `ClusterCommit` deposit, stop, start, wait for leader (5s), verify balance preserved.
- **Remark**: Durability through restart.

### `peer_tasks_drain_on_supervisor_abort`
- **Description**: Per-peer replication tasks observe the supervisor flag and drain cleanly.
- **Scenario**: 3-node cluster, capture leader's node_port, stop_node, assert port bindable.
- **Remark**: Indirect test — only checks port release, not the inner task state.

### `standalone_drop_releases_port`
- **Description**: Dropping a standalone harness releases its port within a 2s deadline.
- **Scenario**: Standalone, capture port, drop scope, busy-wait (50ms ticks, 2s deadline) until port bindable.
- **Remark**: Slightly different shape from cluster equivalents (explicit deadline loop vs. assertion).

## `log_test.rs`

`GetLog` gRPC endpoint coverage (the read-back of the WAL).

### `get_log_returns_records_for_full_range`
- **Description**: `GetLog(1, 5, 100)` returns all 5 records with `next_tx_id=0` (drained).
- **Scenario**: 5 Snapshot deposits, `GetLog(1, 5, 100)`, assert metadata tx_ids == [1,2,3,4,5], `last_commit_tx_id ≥ 5`.
- **Remark**: Full-range read.

### `get_log_filters_by_to_tx_id`
- **Description**: `to_tx_id` bound is respected.
- **Scenario**: 5 deposits, `GetLog(3, 4, 100)`, assert metadata == [3, 4].
- **Remark**: Upper-bound filter.

### `get_log_from_zero_includes_metadata`
- **Description**: `from_tx_id=0` is a special case that includes TxMetadata records.
- **Scenario**: 1 deposit, `GetLog(0, 0, 100)`, assert at least one Metadata record present.
- **Remark**: Genesis-scan special case.

### `get_log_paginates_without_duplicates`
- **Description**: Pagination via `next_tx_id` covers all records exactly once.
- **Scenario**: 20 deposits, paginate with limit=5 until empty, assert collected metadata tx_ids == [1..20].
- **Remark**: Hardcoded 100-iteration safety cap guards against infinite loops.

### `get_log_rejects_inverted_range`
- **Description**: `from > to` is rejected with `InvalidArgument`.
- **Scenario**: `GetLog(10, 5, 100)`.
- **Remark**: Input validation.

### `get_log_caps_oversized_limit`
- **Description**: Server caps `limit` at 10,000 records.
- **Scenario**: 3 deposits, `GetLog(1, 0, 50_000)`, assert returned record count ≤ 10,000.
- **Remark**: DoS protection. Doesn't pretend to exercise the 10k cap with realistic data — only the clamp behavior.

## `quorum_cluster_test.rs`

`Quorum` (the cluster-commit watermark aggregator) integration.

### `leader_counts_itself_in_quorum`
- **Description**: A 1-node cluster's `Quorum` advances via the leader's own on_commit hook.
- **Scenario**: 1-node cluster, deposit with `ClusterCommit`, assert pipeline `cluster_commit ≥ tx_id`.
- **Remark**: Validates that the leader feeds slot 0.

### `cluster_commit_index_advances_under_replication`
- **Description**: `cluster_commit_index` advances as peer acks arrive.
- **Scenario**: 3-node cluster, 5 `ClusterCommit` deposits, assert leader's pipeline commit ≥ 5 and snapshot ≥ 5.
- **Remark**: Quorum + replication integration smoke.

### `quorum_majority_never_regresses_under_follower_restart` — **`#[ignore = "flaky"]`**
- **Description**: `cluster_commit_index` is monotonically non-decreasing across a follower restart.
- **Scenario**: 3-node cluster, 10 `ClusterCommit` deposits, snapshot pre-cluster_commit, stop+restart follower, wait for rejoin, assert post ≥ pre.
- **Remark**: **Ignored — explicitly labeled flaky.** Tests `Quorum`'s freshness-window behavior across a slot reset. The flake is likely the timing race between the restarted follower's slot repopulation and the harness's wait_for completion.

### `new_leader_self_slot_repopulated_after_transition`
- **Description**: A newly-elected leader's own Quorum self-slot repopulates within one tick.
- **Scenario**: 3-node cluster, 5 deposits, kill leader, wait for new leader, the first deposit under the new leader with `ClusterCommit` succeeds.
- **Remark**: Validates slot repopulation in the leader-transition path.

## `safety_test.rs`

Cross-cutting safety properties (idempotency, balance state, durability, no-leader semantics).

### `idempotent_retry_across_failover`
- **Description**: Retrying with the same `user_ref` across a leader failover deduplicates: the first 100 user_refs are `DUPLICATE` and the next 100 are fresh writes.
- **Scenario**: 3-node cluster, 100 deposits (user_ref 1..=100, `ClusterCommit`), kill leader, wait for new leader, retry 1..=200, assert first 100 return `DUPLICATE` and next 100 succeed, final balance == 200 * AMOUNT.
- **Remark**: Critical idempotency test. Also checks cross-node convergence (follower balance).

### `balance_state_in_sync_after_failover`
- **Description**: A promoted follower's `Transactor::balances` cache is in sync with the replicated state — it does not reject a valid transfer with stale `INSUFFICIENT_FUNDS`.
- **Scenario**: 3-node cluster, fund A=1000 (`ClusterCommit`), kill leader, transfer A→B 600 (`ClusterCommit`), assert no `INSUFFICIENT_FUNDS`, A=400, B=600, zero-sum.
- **Remark**: Tests a real bug class (stale promoted-follower state).

### `acked_cluster_commit_survives_full_restart`
- **Description**: Every `ClusterCommit`-acked write is durable across a full cluster restart.
- **Scenario**: 3-node cluster, 20 sequential `ClusterCommit` deposits (record tx_ids), stop all 3, start all 3, wait for new leader (15s), verify all tx_ids Committed.
- **Remark**: Sequential (not batch) so "acked ⇒ durable" is unambiguous per-deposit.

### `rotational_restart_resilience`
- **Description**: Rolling restart (each node stopped and started once) preserves availability + durability + zero-sum.
- **Scenario**: 3-node cluster, 30 baseline deposits, for each node: stop, start, verify leader exists (10s), verify all baseline tx_ids Committed, balance preserved, zero-sum. Final cross-node agreement check.
- **Remark**: Comprehensive multi-node churn + durability.

### `no_leader_blocks_writes`
- **Description**: With only 1 of 3 nodes alive (no quorum), all writes fail; once a second node joins, writes succeed.
- **Scenario**: 3-node cluster, stop all (clear cached leader), start only node 0, `wait_for_leader(800ms)` times out, 5 deposit attempts with no_retry all return `FailedPrecondition`, pipeline commit ≤ 1; start node 1, wait for leader, deposit succeeds.
- **Remark**: Explicit "no leader ⇒ rejected" check. Hardcoded 100ms sleep between retry attempts.

### `mid_election_cluster_commit_not_lost` — **`#[ignore]`**
- **Description**: `ClusterCommit`-acked writes survive a leader kill during the election window.
- **Scenario**: 3-node cluster, 25 `ClusterCommit` deposits (record tx_ids + balance), kill leader, wait for new leader, verify tx_ids Committed and balance preserved (cross-node).
- **Remark**: **Ignored — no reason given.** Shape overlaps with `idempotent_retry_across_failover` and `kill_leader_no_committed_tx_lost`; likely timing-fragile around the election window.

## `standalone_test.rs`

Single-test file.

### `standalone_serves_writes_with_no_node_grpc`
- **Description**: Standalone boots only the Ledger gRPC port; node gRPC is unbound.
- **Scenario**: Standalone config, assert `node_port(0) == 0`, deposit returns `tx_id == 1`.
- **Remark**: **Exact duplicate** of `config_test::standalone_serves_writes_with_no_node_grpc`. Likely vestigial — one of the two should be removed.

## `sync_submit_test.rs`

**Library-mode** tests of the `Ledger` API (not cluster). All tests are sync `#[test]`s inside a nested `mod tests`. **Placement note**: these test the `ledger` crate directly — they live in `crates/cluster/tests/` only because the cluster crate re-exports `Ledger`. They share no harness or fixture with the surrounding files.

### `test_submit_and_wait_processed_deposit`
- **Description**: `Ledger.submit_and_wait(Deposit, Computed)` returns a positive `tx_id`.
- **Scenario**: Build a `Ledger`, deposit 1000 to account 1 at `Computed`.
- **Remark**: No cluster; pure library-mode unit test.

### `test_submit_and_wait_committed_deposit`
- **Description**: Same as above at the `Committed` wait level.
- **Scenario**: Deposit 500 at `Committed`.
- **Remark**: Library-mode.

### `test_submit_and_wait_snapshotted_deposit`
- **Description**: `OnSnapshot` deposit completes and balance reflects it.
- **Scenario**: Deposit 2000 at `OnSnapshot`, then `get_balance(1)` returns 2000.
- **Remark**: Library-mode.

### `test_submit_and_wait_rejection_insufficient_funds`
- **Description**: Withdrawal from empty account fails at `Committed`.
- **Scenario**: Withdrawal of 500 from unfunded account 1.
- **Remark**: Library-mode rejection.

### `test_submit_and_wait_rejection_at_processed_level`
- **Description**: Rejection is delivered at `Computed` (no wait for later watermarks).
- **Scenario**: Withdrawal of 1 from unfunded account 99 at `Computed`.
- **Remark**: Confirms rejection doesn't artificially delay.

### `test_submit_and_wait_transfer_committed`
- **Description**: Transfer after a deposit yields correct balances.
- **Scenario**: Deposit 1000 to A (`OnSnapshot`), transfer 400 to B (`OnSnapshot`), assert A=600, B=400.
- **Remark**: Library-mode end-to-end.

### `test_submit_batch_and_wait`
- **Description**: Batch of 3 deposits succeeds and balances match.
- **Scenario**: Batch [100, 200, 300] to accts 1/2/3.
- **Remark**: Library-mode batch.

### `test_submit_batch_and_wait_with_rejection`
- **Description**: A batch with a mid-batch rejection still processes the surrounding ops.
- **Scenario**: Batch [Deposit(1,100), Withdrawal(99,999), Deposit(2,200)], assert [success, fail, success].
- **Remark**: Batch doesn't short-circuit.

### `test_submit_batch_and_wait_empty`
- **Description**: Empty batch returns an empty result.
- **Scenario**: `submit_batch_and_wait([])` at `Committed`.
- **Remark**: Edge case.

## `wait_level_extended_test.rs`

The four `WaitLevel`s exercised via the cluster.

### `wait_level_computed_on_cluster`
- **Description**: `WaitLevel::Computed` returns successfully on a cluster.
- **Scenario**: 1-node cluster, deposit at `Computed`.
- **Remark**: Cluster-level smoke for the weakest wait level.

### `wait_level_committed_on_cluster`
- **Description**: `WaitLevel::Committed` returns successfully on a cluster.
- **Scenario**: 1-node cluster, deposit at `Committed`.
- **Remark**: No balance follow-up — just the wait shape.

### `wait_level_snapshot_on_cluster`
- **Description**: `WaitLevel::Snapshot` is reflected in a subsequent balance read.
- **Scenario**: 1-node cluster, deposit at `Snapshot`, balance check.
- **Remark**: Validates snapshot watermark plus balance read.

### `wait_level_cluster_commit_requires_full_advance`
- **Description**: `WaitLevel::ClusterCommit` requires all three watermarks (commit, cluster_commit, snapshot) to reach the tx_id.
- **Scenario**: 3-node cluster, `ClusterCommit` deposit, assert success.
- **Remark**: **Implicit** assertion — the explicit watermark checks aren't there; only "no timeout" implies the full advance.

### `wait_level_cluster_commit_blocks_without_quorum`
- **Description**: `ClusterCommit` times out when quorum is unreachable.
- **Scenario**: 3-node cluster, baseline deposit, stop both followers, attempt deposit with no_retry, expect timeout.
- **Remark**: Quorum boundary.

### `submit_on_follower_returns_failed_precondition`
- **Description**: Submitting a write directly to a follower returns `FailedPrecondition`.
- **Scenario**: 3-node cluster, find a follower, raw `NodeClient::deposit` on it, assert `tonic::Code::FailedPrecondition`.
- **Remark**: Role-based write rejection.

## Coverage gaps

### Up layer (consensus + replication)

- **No snapshot build / load tests** — `snapshot_frequency` is set in some tests but no test asserts a snapshot is produced or that a node can boot from one.
- **No fast-backoff (`ConflictIndex` / `ConflictTerm`) validation** — only mentioned in a comment on `cluster_commit_advances_under_burst`; not directly exercised.
- **No batch-replication size limits** — `append_entries_max_bytes` is configured but no test verifies fragmented sends or the at-rest cap.
- **`start_with_recovery_until` divergent-log path is not directly hit** — `killed_leader_rejoins_as_follower` explicitly comments that the harness can't force divergence.
- **No out-of-order / dropped-message harness** — there is no in-process network shim at this layer (the raft crate's `Sim` is not used here).
- **Pre-vote / split-vote thrash behavior is untested at the cluster layer** — raft crate has a documenting test (`cluster_thrashes_under_delay_above_election_timeout`); the cluster crate doesn't.

### Down layer (ledger)

- **No snapshot creation / load coverage from the cluster side** — pipeline_commit is checked but snapshot-file roundtrip isn't.
- **No tx_id monotonicity / replay-idempotency invariant at the ledger layer** — only via the dedup cache in `idempotent_retry_across_failover`.
- **No balance overflow / underflow** — `i64` boundaries are untested.
- **`test_get_account_history`** only checks non-empty — no structural assertions on the returned history.

### Driver (gRPC)

- **No max-message-size / chunking tests** — `append_entries_max_bytes` is set but client-side message size isn't covered.
- **No streaming / backpressure / flow-control tests** — all calls are unary.
- **No TLS / auth tests** — localhost insecure transport only.
- **`get_log_caps_oversized_limit`** verifies the clamp at 10k but never produces 10k records to exercise the cap with real data.

### Cross-cutting

- **No dynamic membership / join / leave / reconfiguration** — peer lists are fixed at boot.
- **No asymmetric delays or per-link faults** — assumes uniform localhost.
- **No mixed-version cluster** — all nodes boot the same binary.
- **No concurrent failures** — only sequential kills.
- **Three ignored tests indicate timing-fragile areas needing attention**:
  - `cluster_client_test::cluster_client_transfer_after_leader_restart`
  - `quorum_cluster_test::quorum_majority_never_regresses_under_follower_restart`
  - `safety_test::mid_election_cluster_commit_not_lost`
- **One redundant file**: `standalone_test.rs` duplicates `config_test::standalone_serves_writes_with_no_node_grpc` verbatim.
- **One incomplete assertion**: `cluster_peer_list_is_symmetric_across_nodes` checks list length but not list content.
- **`sync_submit_test.rs` is misplaced** — it's library-mode `Ledger` tests with no cluster harness. Would fit better under `crates/ledger/tests/` or its own integration target.
- **Hardcoded timing constants**: 300ms election-timer assumption in `election_test`, 50–100ms polling loops in `lifecycle_test` and `cluster_client_test`, 5–15s leader-wait deadlines across many files. Real-time means these will be the first tests to flake under CI load.
