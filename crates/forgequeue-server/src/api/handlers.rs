use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
};
use bytes::Bytes;
use std::sync::Arc;

use crate::api::dto::{
    BatchPublishRequest, CommitOffsetRequest, CreateTopicRequest, FetchMessagesQuery,
    FetchMessagesResponse, HealthResponse, MetricsResponse, PollMessagesRequest,
    PublishMessageRequest, RecordDto,
};
use forgequeue_broker::engine::BrokerEngine;

pub async fn health_check() -> impl IntoResponse {
    Json(HealthResponse {
        status: "healthy",
        service: "forgequeue",
        version: "0.1.0",
    })
}

pub async fn get_metrics(State(broker): State<Arc<BrokerEngine>>) -> impl IntoResponse {
    let topics = broker.list_topics();
    let offsets = broker.list_consumer_offsets();

    Json(MetricsResponse {
        topic_count: topics.len(),
        consumer_offset_count: offsets.len(),
    })
}

pub async fn create_topic(
    State(broker): State<Arc<BrokerEngine>>,
    Json(req): Json<CreateTopicRequest>,
) -> Result<impl IntoResponse, crate::api::ApiError> {
    let topic = broker.create_topic(&req.name, req.partitions)?;
    Ok((StatusCode::CREATED, Json(topic.metadata())))
}

pub async fn list_topics(State(broker): State<Arc<BrokerEngine>>) -> impl IntoResponse {
    let topics = broker.list_topics();
    Json(topics)
}

pub async fn get_topic(
    State(broker): State<Arc<BrokerEngine>>,
    Path(topic_name): Path<String>,
) -> Result<impl IntoResponse, crate::api::ApiError> {
    let topic = broker.get_topic(&topic_name)?;
    Ok(Json(topic.metadata()))
}

pub async fn publish_message(
    State(broker): State<Arc<BrokerEngine>>,
    Path(topic_name): Path<String>,
    Json(req): Json<PublishMessageRequest>,
) -> Result<impl IntoResponse, crate::api::ApiError> {
    let key = req.key.map(Bytes::from);
    let payload = Bytes::from(req.payload);

    let res = broker
        .publish(&topic_name, key, payload, req.partition)
        .await?;
    Ok((StatusCode::CREATED, Json(res)))
}

pub async fn publish_batch(
    State(broker): State<Arc<BrokerEngine>>,
    Path(topic_name): Path<String>,
    Json(req): Json<BatchPublishRequest>,
) -> Result<impl IntoResponse, crate::api::ApiError> {
    let mut items = Vec::with_capacity(req.messages.len());
    for item in req.messages {
        let k = item.key.map(Bytes::from);
        let p = Bytes::from(item.payload);
        items.push((k, p));
    }

    let res = broker
        .publish_batch(&topic_name, req.partition, items)
        .await?;
    Ok((StatusCode::CREATED, Json(res)))
}

pub async fn fetch_messages(
    State(broker): State<Arc<BrokerEngine>>,
    Path((topic_name, partition)): Path<(String, u32)>,
    Query(query): Query<FetchMessagesQuery>,
) -> Result<impl IntoResponse, crate::api::ApiError> {
    let offset = match query.offset {
        Some(o) => o,
        None => 0,
    };
    let limit = match query.limit {
        Some(l) => l.min(1000),
        None => 100,
    };

    let raw_records = broker.read(&topic_name, partition, offset, limit).await?;

    let mut dtos = Vec::with_capacity(raw_records.len());
    for rec in raw_records {
        dtos.push(RecordDto::from_record(rec));
    }

    let count = dtos.len();
    Ok(Json(FetchMessagesResponse {
        topic: topic_name,
        partition,
        count,
        records: dtos,
    }))
}

pub async fn commit_offset(
    State(broker): State<Arc<BrokerEngine>>,
    Path(group_id): Path<String>,
    Json(req): Json<CommitOffsetRequest>,
) -> Result<impl IntoResponse, crate::api::ApiError> {
    broker.commit_offset(&group_id, &req.topic, req.partition, req.offset)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn get_group_offsets(
    State(broker): State<Arc<BrokerEngine>>,
    Path(group_id): Path<String>,
) -> impl IntoResponse {
    let all = broker.list_consumer_offsets();
    let filtered: Vec<_> = all
        .into_iter()
        .filter(|o| o.group.as_ref() == group_id)
        .collect();
    Json(filtered)
}

pub async fn poll_messages(
    State(broker): State<Arc<BrokerEngine>>,
    Path(group_id): Path<String>,
    Json(req): Json<PollMessagesRequest>,
) -> Result<impl IntoResponse, crate::api::ApiError> {
    let limit = match req.limit {
        Some(l) => l.min(1000),
        None => 50,
    };
    let auto_commit = match req.auto_commit {
        Some(b) => b,
        None => true,
    };

    let result = broker
        .poll(&group_id, &req.topic, req.partition, limit, auto_commit)
        .await?;

    let mut dtos = Vec::with_capacity(result.records.len());
    for rec in result.records {
        dtos.push(RecordDto::from_record(rec));
    }

    #[derive(serde::Serialize)]
    struct PollResponse {
        topic: std::sync::Arc<str>,
        partition: u32,
        count: usize,
        records: Vec<RecordDto>,
        next_offset: u64,
    }

    let response = PollResponse {
        topic: result.topic,
        partition: result.partition,
        count: dtos.len(),
        records: dtos,
        next_offset: result.next_offset,
    };

    Ok(Json(response))
}
