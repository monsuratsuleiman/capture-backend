//! Shared GCS payload-storage helpers for the `direct-gcs` and `wal` backends.
//! The PostgreSQL metadata index lives in [`crate::db`] (SeaORM).

use chrono::{DateTime, Datelike, Utc};
use google_cloud_storage::client::{Client as GcsClient, ClientConfig};
use google_cloud_storage::http::objects::delete::DeleteObjectRequest;
use google_cloud_storage::http::objects::download::Range;
use google_cloud_storage::http::objects::get::GetObjectRequest;
use google_cloud_storage::http::objects::upload::{Media, UploadObjectRequest, UploadType};

use crate::types::{CaptureError, CaptureResult};

/// `{prefix}{yyyy}/{mm}/{dd}/{execution_id}.bin`
pub(crate) fn build_storage_path(
    prefix: &str,
    timestamp: DateTime<Utc>,
    execution_id: &str,
) -> String {
    format!(
        "{}{}/{:02}/{:02}/{}.bin",
        prefix,
        timestamp.year(),
        timestamp.month(),
        timestamp.day(),
        execution_id
    )
}

/// Build a GCS client. Anonymous + emulator endpoint when
/// `STORAGE_EMULATOR_HOST` is set (google-cloud-storage 0.15 does not auto-read
/// it); real auth against GCS otherwise.
pub(crate) async fn build_gcs_client() -> CaptureResult<GcsClient> {
    let config = match std::env::var("STORAGE_EMULATOR_HOST") {
        Ok(host) => {
            let mut c = ClientConfig::default().anonymous();
            c.storage_endpoint = host;
            c
        }
        Err(_) => ClientConfig::default()
            .with_auth()
            .await
            .map_err(|e| CaptureError::Unavailable(format!("GCS auth: {e}")))?,
    };
    Ok(GcsClient::new(config))
}

pub(crate) async fn gcs_upload(
    client: &GcsClient,
    bucket: &str,
    path: &str,
    bytes: Vec<u8>,
) -> CaptureResult<()> {
    let upload_type = UploadType::Simple(Media::new(path.to_string()));
    client
        .upload_object(
            &UploadObjectRequest {
                bucket: bucket.to_string(),
                ..Default::default()
            },
            bytes,
            &upload_type,
        )
        .await
        .map(|_| ())
        .map_err(|e| CaptureError::Storage(format!("GCS upload: {e}")))
}

pub(crate) async fn gcs_download(
    client: &GcsClient,
    bucket: &str,
    path: &str,
) -> CaptureResult<Vec<u8>> {
    client
        .download_object(
            &GetObjectRequest {
                bucket: bucket.to_string(),
                object: path.to_string(),
                ..Default::default()
            },
            &Range::default(),
        )
        .await
        .map_err(|e| CaptureError::Storage(format!("GCS download: {e}")))
}

/// Best-effort delete; errors are ignored (used for cleanup paths).
#[cfg_attr(not(feature = "direct-gcs"), allow(dead_code))]
pub(crate) async fn gcs_delete(client: &GcsClient, bucket: &str, path: &str) {
    let _ = client
        .delete_object(&DeleteObjectRequest {
            bucket: bucket.to_string(),
            object: path.to_string(),
            ..Default::default()
        })
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_path_pattern() {
        let ts = DateTime::parse_from_rfc3339("2024-01-15T10:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            build_storage_path("executions/", ts, "abc-123"),
            "executions/2024/01/15/abc-123.bin"
        );
    }

    #[test]
    fn storage_path_zero_pads_month_and_day() {
        let ts = DateTime::parse_from_rfc3339("2024-03-05T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(build_storage_path("", ts, "id"), "2024/03/05/id.bin");
    }
}
