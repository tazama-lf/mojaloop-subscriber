// SPDX-License-Identifier: Apache-2.0

/**
 * The Kafka port, at the only depth Phase 0 needs: connection lifecycle and
 * connection state, which is what `/health/ready` reports on.
 *
 * Consumption itself - subscription, `autoCommit: false`, and explicit
 * advance/pause/resume - is US-MLA-01 in Phase 2 (plan.md §5) and extends this
 * port rather than replacing it. Nothing here reads or interprets a record.
 */
export interface KafkaConnection {
  connect: () => Promise<void>;
  disconnect: () => Promise<void>;
  isConnected: () => boolean;
}
