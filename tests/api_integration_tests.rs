use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use tempfile::tempdir;
use tower::ServiceExt;

use forgequeue::api::create_router;
use forgequeue::broker::engine::BrokerEngine;

#[tokio::test]
async fn test_axum_api_full_lifecycle() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let broker = BrokerEngine::start(dir.path(), 3, None, None)?;
    let app = create_router(broker);

    // 0. Dashboard root
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::OK);

    // 1. Health check
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::OK);

    // 2. Create Topic
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/topics")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name": "orders", "partitions": 3}"#))?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::CREATED);

    // 3. Duplicate Topic conflict (409)
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/topics")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name": "orders", "partitions": 3}"#))?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::CONFLICT);

    // 4. Publish Single Message
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/topics/orders/publish")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"key": "order-1", "payload": "laptop purchase", "partition": 0}"#,
                ))?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::CREATED);
    let body_bytes = to_bytes(res.into_body(), usize::MAX).await?;
    let body_json: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert_eq!(body_json["offset"], 0);
    assert_eq!(body_json["partition"], 0);

    // 5. Publish Batch
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/topics/orders/publish/batch")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"partition": 0, "messages": [{"payload": "batch-1"}, {"payload": "batch-2"}]}"#,
                ))?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::CREATED);

    // 6. Fetch Messages
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/topics/orders/partitions/0/messages?offset=0&limit=10")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::OK);
    let body_bytes = to_bytes(res.into_body(), usize::MAX).await?;
    let body_json: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert_eq!(body_json["count"], 3);

    // 7. Commit Offset
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/consumer-groups/warehouse-group/offsets/commit")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"topic": "orders", "partition": 0, "offset": 3}"#,
                ))?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // 8. Get Group Offsets
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/consumer-groups/warehouse-group/offsets")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::OK);
    let body_bytes = to_bytes(res.into_body(), usize::MAX).await?;
    let body_json: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert_eq!(body_json[0]["offset"], 3);

    // 9. Poll Messages with auto-commit
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/consumer-groups/analytics-group/poll")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"topic": "orders", "partition": 0, "limit": 2, "auto_commit": true}"#,
                ))?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::OK);
    let body_bytes = to_bytes(res.into_body(), usize::MAX).await?;
    let body_json: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert_eq!(body_json["count"], 2);
    assert_eq!(body_json["next_offset"], 2);

    // 10. Querying non-existent topic returns 404
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/topics/non_existent_topic/partitions/0/messages")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    Ok(())
}
