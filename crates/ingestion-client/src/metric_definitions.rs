// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::{
    num::NonZeroUsize,
    sync::{Arc, OnceLock},
    time::Duration,
};

use metrics::{Gauge, Histogram, Unit, describe_gauge, describe_histogram, gauge, histogram};

use restate_types::{identifiers::PartitionId, net::ingest::ResponseStatus};

pub const INGESTION_CLIENT_PERMIT_WAIT_DURATION: &str =
    "restate.ingestion_client.permit_wait_duration.seconds";
pub const INGESTION_CLIENT_RESPONSE_LATENCY: &str =
    "restate.ingestion_client.response_latency.seconds";
pub const INGESTION_CLIENT_BATCH_SIZE: &str = "restate.ingestion_client.batch_size.bytes";
pub const INGESTION_CLIENT_BATCH_RECORDS: &str = "restate.ingestion_client.batch_records.count";
pub const INGESTION_CLIENT_MEMORY_BUDGET: &str = "restate.ingestion_client.memory_budget.bytes";
pub const INGESTION_CLIENT_MEMORY_BUDGET_IN_USE: &str =
    "restate.ingestion_client.memory_budget_in_use.bytes";

pub const CLIENT_LABEL: &str = "client";
pub const PARTITION_ID_LABEL: &str = "partition_id";
pub const OUTCOME_LABEL: &str = "outcome";

pub(crate) fn describe_metrics() {
    describe_histogram!(
        INGESTION_CLIENT_PERMIT_WAIT_DURATION,
        Unit::Seconds,
        "Time an ingest request waited to acquire memory-budget permits"
    );
    describe_histogram!(
        INGESTION_CLIENT_RESPONSE_LATENCY,
        Unit::Seconds,
        "Round-trip time of an ingest batch RPC to the target partition, by outcome"
    );
    describe_histogram!(
        INGESTION_CLIENT_BATCH_SIZE,
        Unit::Bytes,
        "Estimated size in bytes of ingest batches sent to partitions"
    );
    describe_histogram!(
        INGESTION_CLIENT_BATCH_RECORDS,
        Unit::Count,
        "Number of records in ingest batches sent to partitions"
    );
    describe_gauge!(
        INGESTION_CLIENT_MEMORY_BUDGET,
        Unit::Bytes,
        "Memory budget for in-flight records of an ingestion client"
    );
    describe_gauge!(
        INGESTION_CLIENT_MEMORY_BUDGET_IN_USE,
        Unit::Bytes,
        "Bytes of the memory budget held by in-flight records"
    );
}

/// Metrics shared by all users and sessions of a single ingestion client.
pub(crate) struct ClientMetrics {
    pub name: &'static str,
    pub permit_wait: Histogram,
    pub batch_size: Histogram,
    pub batch_records: Histogram,
    pub budget_in_use: Gauge,
}

impl ClientMetrics {
    pub fn new(name: &'static str, memory_budget: NonZeroUsize) -> Self {
        gauge!(INGESTION_CLIENT_MEMORY_BUDGET, CLIENT_LABEL => name)
            .set(memory_budget.get() as f64);
        Self {
            name,
            permit_wait: histogram!(INGESTION_CLIENT_PERMIT_WAIT_DURATION, CLIENT_LABEL => name),
            batch_size: histogram!(INGESTION_CLIENT_BATCH_SIZE, CLIENT_LABEL => name),
            batch_records: histogram!(INGESTION_CLIENT_BATCH_RECORDS, CLIENT_LABEL => name),
            budget_in_use: gauge!(INGESTION_CLIENT_MEMORY_BUDGET_IN_USE, CLIENT_LABEL => name),
        }
    }
}

/// Per partition session metric handles.
///
/// The `ack` latency handle is resolved when the session starts. Failure outcomes are rare, and
/// the Prometheus exporter renders every registered histogram even without samples, so their
/// handles are only registered the first time that outcome is observed.
pub(crate) struct SessionMetrics {
    pub client: Arc<ClientMetrics>,
    partition: String,
    ack: Histogram,
    not_leader: OnceLock<Histogram>,
    internal: OnceLock<Histogram>,
    unknown: OnceLock<Histogram>,
    rpc_error: OnceLock<Histogram>,
}

impl SessionMetrics {
    pub fn new(client: Arc<ClientMetrics>, partition: PartitionId) -> Self {
        let partition = partition.to_string();
        let ack = response_latency(client.name, partition.clone(), "ack");
        Self {
            client,
            partition,
            ack,
            not_leader: OnceLock::new(),
            internal: OnceLock::new(),
            unknown: OnceLock::new(),
            rpc_error: OnceLock::new(),
        }
    }

    /// Records the latency of an ingest RPC under the outcome of its `reply`.
    pub fn record_response<E>(&self, reply: &Result<ResponseStatus, E>, latency: Duration) {
        let (handle, outcome) = match reply {
            Ok(ResponseStatus::Ack) => return self.ack.record(latency),
            Ok(ResponseStatus::NotLeader { .. }) => (&self.not_leader, "not_leader"),
            Ok(ResponseStatus::Internal { .. }) => (&self.internal, "internal"),
            Ok(ResponseStatus::Unknown) => (&self.unknown, "unknown"),
            Err(_) => (&self.rpc_error, "rpc_error"),
        };

        handle
            .get_or_init(|| response_latency(self.client.name, self.partition.clone(), outcome))
            .record(latency);
    }
}

fn response_latency(client: &'static str, partition: String, outcome: &'static str) -> Histogram {
    histogram!(
        INGESTION_CLIENT_RESPONSE_LATENCY,
        CLIENT_LABEL => client,
        PARTITION_ID_LABEL => partition,
        OUTCOME_LABEL => outcome,
    )
}
