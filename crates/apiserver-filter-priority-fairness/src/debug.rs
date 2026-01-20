//! Debug endpoints for API Priority and Fairness.
//!
//! This module provides debug dump functionality similar to the Kubernetes
//! `/debug/api_priority_and_fairness/dump_*` endpoints.

use crate::controller::ApfController;
use std::fmt::Write;

/// Debug dump of a priority level.
#[derive(Debug, Clone)]
pub struct PriorityLevelDump {
    /// Name of the priority level.
    pub name: String,
    /// Number of active (non-empty) queues.
    pub active_queues: usize,
    /// Whether the level is idle (no requests).
    pub is_idle: bool,
    /// Whether the level is quiescing.
    pub is_quiescing: bool,
    /// Number of waiting requests.
    pub waiting_requests: usize,
    /// Number of executing requests.
    pub executing_requests: usize,
    /// Total dispatched requests.
    pub dispatched_requests: u64,
    /// Total rejected requests.
    pub rejected_requests: u64,
    /// Total timed out requests.
    pub timedout_requests: u64,
    /// Total cancelled requests.
    pub cancelled_requests: u64,
}

/// Debug dump of a queue.
#[derive(Debug, Clone)]
pub struct QueueDump {
    /// Name of the priority level this queue belongs to.
    pub priority_level_name: String,
    /// Index of the queue within the priority level.
    pub index: usize,
    /// Number of pending requests in the queue.
    pub pending_requests: usize,
    /// Number of executing requests from this queue.
    pub executing_requests: usize,
    /// Number of seats in use.
    pub seats_in_use: u32,
    /// Virtual time for next dispatch.
    pub next_dispatch_r: String,
    /// Sum of initial seats for all requests.
    pub initial_seats_sum: u32,
    /// Sum of max seats for all requests.
    pub max_seats_sum: u32,
    /// Sum of total work for all requests.
    pub total_work_sum: String,
}

/// Debug dump of a request.
#[derive(Debug, Clone)]
pub struct RequestDump {
    /// Name of the priority level.
    pub priority_level_name: String,
    /// Name of the matched flow schema.
    pub flow_schema_name: String,
    /// Queue index (-1 for queueless).
    pub queue_index: i32,
    /// Request index in queue (-1 for executing).
    pub request_index_in_queue: i32,
    /// Flow distinguisher.
    pub flow_distinguisher: String,
    /// Arrival time (RFC3339 format).
    pub arrive_time: String,
    /// Initial seats estimate.
    pub initial_seats: u32,
    /// Final seats estimate.
    pub final_seats: u32,
    /// Additional latency.
    pub additional_latency: String,
    /// Start time (RFC3339 format, empty if not started).
    pub start_time: String,
    /// Optional request details.
    pub details: Option<RequestDetailsDump>,
}

/// Detailed information about a request.
#[derive(Debug, Clone)]
pub struct RequestDetailsDump {
    /// Username of the requester.
    pub user_name: String,
    /// HTTP verb.
    pub verb: String,
    /// API path.
    pub api_path: String,
    /// Namespace.
    pub namespace: String,
    /// Resource name.
    pub name: String,
    /// API version.
    pub api_version: String,
    /// Resource type.
    pub resource: String,
    /// Sub-resource.
    pub sub_resource: String,
}

/// Dump configuration options.
#[derive(Debug, Clone, Default)]
pub struct DumpOptions {
    /// Include detailed request information.
    pub include_request_details: bool,
}

/// Provides debug dump functionality for APF controller.
pub trait DebugDumper {
    /// Dumps priority levels information.
    fn dump_priority_levels(&self) -> Vec<PriorityLevelDump>;

    /// Dumps queue information.
    fn dump_queues(&self) -> Vec<QueueDump>;

    /// Dumps request information.
    fn dump_requests(&self, options: &DumpOptions) -> Vec<RequestDump>;

    /// Formats priority levels dump as CSV.
    fn dump_priority_levels_csv(&self) -> String {
        let dumps = self.dump_priority_levels();
        let mut output = String::new();

        // Header
        writeln!(
            output,
            "PriorityLevelName,\tActiveQueues,\tIsIdle,\tIsQuiescing,\tWaitingRequests,\tExecutingRequests,\tDispatchedRequests,\tRejectedRequests,\tTimedoutRequests,\tCancelledRequests"
        ).unwrap();

        // Rows
        for dump in dumps {
            writeln!(
                output,
                "{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{}",
                dump.name,
                dump.active_queues,
                dump.is_idle,
                dump.is_quiescing,
                dump.waiting_requests,
                dump.executing_requests,
                dump.dispatched_requests,
                dump.rejected_requests,
                dump.timedout_requests,
                dump.cancelled_requests,
            ).unwrap();
        }

        output
    }

    /// Formats queues dump as CSV.
    fn dump_queues_csv(&self) -> String {
        let dumps = self.dump_queues();
        let mut output = String::new();

        // Header
        writeln!(
            output,
            "PriorityLevelName,\tIndex,\tPendingRequests,\tExecutingRequests,\tSeatsInUse,\tNextDispatchR,\tInitialSeatsSum,\tMaxSeatsSum,\tTotalWorkSum"
        ).unwrap();

        // Rows
        for dump in dumps {
            writeln!(
                output,
                "{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{}",
                dump.priority_level_name,
                dump.index,
                dump.pending_requests,
                dump.executing_requests,
                dump.seats_in_use,
                dump.next_dispatch_r,
                dump.initial_seats_sum,
                dump.max_seats_sum,
                dump.total_work_sum,
            ).unwrap();
        }

        output
    }

    /// Formats requests dump as CSV.
    fn dump_requests_csv(&self, options: &DumpOptions) -> String {
        let dumps = self.dump_requests(options);
        let mut output = String::new();

        // Header
        if options.include_request_details {
            writeln!(
                output,
                "PriorityLevelName,\tFlowSchemaName,\tQueueIndex,\tRequestIndexInQueue,\tFlowDistinguisher,\tArriveTime,\tInitialSeats,\tFinalSeats,\tAdditionalLatency,\tStartTime,\tUserName,\tVerb,\tAPIPath,\tNamespace,\tName,\tAPIVersion,\tResource,\tSubResource"
            ).unwrap();
        } else {
            writeln!(
                output,
                "PriorityLevelName,\tFlowSchemaName,\tQueueIndex,\tRequestIndexInQueue,\tFlowDistinguisher,\tArriveTime,\tInitialSeats,\tFinalSeats,\tAdditionalLatency,\tStartTime"
            ).unwrap();
        }

        // Rows
        for dump in dumps {
            if options.include_request_details {
                if let Some(details) = &dump.details {
                    writeln!(
                        output,
                        "{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{}",
                        dump.priority_level_name,
                        dump.flow_schema_name,
                        dump.queue_index,
                        dump.request_index_in_queue,
                        dump.flow_distinguisher,
                        dump.arrive_time,
                        dump.initial_seats,
                        dump.final_seats,
                        dump.additional_latency,
                        dump.start_time,
                        details.user_name,
                        details.verb,
                        details.api_path,
                        details.namespace,
                        details.name,
                        details.api_version,
                        details.resource,
                        details.sub_resource,
                    ).unwrap();
                }
            } else {
                writeln!(
                    output,
                    "{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{},\t{}",
                    dump.priority_level_name,
                    dump.flow_schema_name,
                    dump.queue_index,
                    dump.request_index_in_queue,
                    dump.flow_distinguisher,
                    dump.arrive_time,
                    dump.initial_seats,
                    dump.final_seats,
                    dump.additional_latency,
                    dump.start_time,
                ).unwrap();
            }
        }

        output
    }
}

impl DebugDumper for ApfController {
    fn dump_priority_levels(&self) -> Vec<PriorityLevelDump> {
        let stats = self.config_stats();
        let mut dumps = Vec::new();

        let mut names: Vec<_> = stats.queue_stats.keys().collect();
        names.sort();

        for name in names {
            if let Some(queue_stats) = stats.queue_stats.get(name) {
                dumps.push(PriorityLevelDump {
                    name: name.clone(),
                    active_queues: queue_stats.active_queues,
                    is_idle: queue_stats.is_idle,
                    is_quiescing: false, // TODO: Track quiescing state
                    waiting_requests: queue_stats.queued_requests,
                    executing_requests: queue_stats.executing_requests,
                    dispatched_requests: queue_stats.dispatched_requests,
                    rejected_requests: queue_stats.rejected_requests,
                    timedout_requests: queue_stats.timedout_requests,
                    cancelled_requests: queue_stats.cancelled_requests,
                });
            }
        }

        dumps
    }

    fn dump_queues(&self) -> Vec<QueueDump> {
        let stats = self.config_stats();
        let mut dumps = Vec::new();

        let mut names: Vec<_> = stats.queue_stats.keys().collect();
        names.sort();

        for name in names {
            if let Some(queue_stats) = stats.queue_stats.get(name) {
                // For now, we report aggregate stats as a single "virtual" queue
                // TODO: Expose per-queue stats from QueueSet
                dumps.push(QueueDump {
                    priority_level_name: name.clone(),
                    index: 0,
                    pending_requests: queue_stats.queued_requests,
                    executing_requests: queue_stats.executing_requests,
                    seats_in_use: queue_stats.current_seats,
                    next_dispatch_r: format!("{:.6}", queue_stats.virtual_time),
                    initial_seats_sum: 0, // TODO: Track in QueueSet
                    max_seats_sum: 0,     // TODO: Track in QueueSet
                    total_work_sum: "0".to_string(), // TODO: Track in QueueSet
                });
            }
        }

        dumps
    }

    fn dump_requests(&self, _options: &DumpOptions) -> Vec<RequestDump> {
        // TODO: Implement per-request tracking in QueueSet
        // This would require exposing the queued requests from QueueSet
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FlowSchemaConfig, MatchPredicate, PriorityLevelConfig};

    #[test]
    fn test_dump_priority_levels() {
        let controller = ApfController::new();
        controller.add_priority_level(
            PriorityLevelConfig::new("high", "high-uid", 100)
                .with_assured_concurrency_shares(30),
        );
        controller.add_priority_level(
            PriorityLevelConfig::new("low", "low-uid", 50)
                .with_assured_concurrency_shares(10),
        );

        let dumps = controller.dump_priority_levels();
        assert_eq!(dumps.len(), 2);

        // Should be sorted by name
        assert_eq!(dumps[0].name, "high");
        assert_eq!(dumps[1].name, "low");
    }

    #[test]
    fn test_dump_priority_levels_csv() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("test", "test-uid", 100));

        let csv = controller.dump_priority_levels_csv();
        assert!(csv.contains("PriorityLevelName"));
        assert!(csv.contains("test"));
    }

    #[test]
    fn test_dump_queues_csv() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("test", "test-uid", 100));

        let csv = controller.dump_queues_csv();
        assert!(csv.contains("PriorityLevelName"));
        assert!(csv.contains("test"));
    }

    #[test]
    fn test_dump_requests_csv() {
        let controller = ApfController::new();
        controller.add_priority_level(PriorityLevelConfig::new("test", "test-uid", 100));
        controller.add_flow_schema(
            FlowSchemaConfig::new("catch-all", "fs-uid", "test")
                .with_match_predicate(MatchPredicate::All),
        );

        let options = DumpOptions::default();
        let csv = controller.dump_requests_csv(&options);
        assert!(csv.contains("PriorityLevelName"));
    }
}
