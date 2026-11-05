use axum::{
    Router,
    routing::{get, post},
};
use std::sync::Arc;

use crate::api::handlers;
use forgequeue_broker::engine::BrokerEngine;

pub fn create_router(broker: Arc<BrokerEngine>) -> Router {
    Router::new()
        // Interactive Dashboard
        .route("/", get(crate::api::dashboard::dashboard_page))
        // Health and metrics
        .route("/health", get(handlers::health_check))
        .route("/metrics", get(handlers::get_metrics))
        // Topic management
        .route(
            "/api/v1/topics",
            post(handlers::create_topic).get(handlers::list_topics),
        )
        .route("/api/v1/topics/{topic_name}", get(handlers::get_topic))
        // Message publication (Producers)
        .route(
            "/api/v1/topics/{topic_name}/publish",
            post(handlers::publish_message),
        )
        .route(
            "/api/v1/topics/{topic_name}/publish/batch",
            post(handlers::publish_batch),
        )
        // Message consumption (Partition-direct)
        .route(
            "/api/v1/topics/{topic_name}/partitions/{partition}/messages",
            get(handlers::fetch_messages),
        )
        // Consumer Groups & Offsets
        .route(
            "/api/v1/consumer-groups/{group_id}/offsets/commit",
            post(handlers::commit_offset),
        )
        .route(
            "/api/v1/consumer-groups/{group_id}/offsets",
            get(handlers::get_group_offsets),
        )
        .route(
            "/api/v1/consumer-groups/{group_id}/poll",
            post(handlers::poll_messages),
        )
        .with_state(broker)
}
