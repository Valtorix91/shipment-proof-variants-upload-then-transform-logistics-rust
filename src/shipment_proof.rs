use std::env;
use std::future::Future;
use std::pin::Pin;
use std::process::Command;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

const BASE_URL: &str = "https://api.infrai.cc";

#[derive(Debug, Clone, PartialEq, Eq)]
enum ShipmentEvent {
    Delivered,
    Damaged,
    DeliveryAttempted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ProofOfDelivery {
    shipment_id: String,
    event: ShipmentEvent,
    object_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExceptionAction {
    AcceptProof,
    ReviewDamage,
    RequestAnotherProof,
}

fn action_for(event: &ShipmentEvent, object_found: bool) -> ExceptionAction {
    match (event, object_found) {
        (ShipmentEvent::Damaged, _) => ExceptionAction::ReviewDamage,
        (_, false) => ExceptionAction::RequestAnotherProof,
        _ => ExceptionAction::AcceptProof,
    }
}

#[derive(Debug)]
enum InfraiError {
    MissingApiKey,
    Transport(String),
    Rejected { status: i32, body: String },
    Decode(String),
}

struct InfraiClient {
    base_url: String,
    api_key: String,
    bucket: String,
}

impl InfraiClient {
    fn from_env() -> Result<Self, InfraiError> {
        let api_key = env::var("INFRAI_API_KEY").map_err(|_| InfraiError::MissingApiKey)?;
        let run_id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        Ok(Self { base_url: BASE_URL.to_owned(), api_key, bucket: format!("shipment-proofs-{run_id}") })
    }

    async fn ensure_bucket(&self) -> Result<(), InfraiError> {
        let body = format!(r#"{{"name":"{}"}}"#, self.bucket);
        self.call_json("POST", "/v1/storage/bucket/create", &body).await?;
        println!("created bucket: {}", self.bucket);
        Ok(())
    }

    async fn presign(&self, key: &str, op: &str) -> Result<String, InfraiError> {
        let path = format!("/v1/storage/object/presign/{}/{key}", self.bucket);
        let body = format!(r#"{{"op":"{op}","expires_seconds":600,"content_type":"image/jpeg","idempotency_key":"shipment-proof-upload"}}"#);
        let envelope = self.call_json("POST", &path, &body).await?;
        json_string(&envelope, "url")
    }

    async fn resize_and_compress(&self, image: &str) -> Result<(), InfraiError> {
        let resize = format!(r#"{{"image":"{image}","width":1280,"height":960,"fit":"contain","enlarge":false,"format":"webp","store":false}}"#);
        self.call_json("POST", "/v1/image/resize", &resize).await?;
        let compress = format!(r#"{{"image":"{image}","store":false}}"#);
        self.call_json("POST", "/v1/image/compress", &compress).await?;
        Ok(())
    }

    async fn cleanup(&self, key: &str) -> Result<(), InfraiError> {
        let object_path = format!("/v1/storage/object/delete/{}/{key}", self.bucket);
        match self.call_json("DELETE", &object_path, "{}").await {
            Ok(_) | Err(InfraiError::Rejected { status: 404, .. }) => {}
            Err(error) => return Err(error),
        }
        self.call_json("DELETE", &format!("/v1/storage/bucket/delete/{}", self.bucket), "{}").await?;
        match self.call_json("GET", &format!("/v1/storage/object/list/{}", self.bucket), "{}").await {
            Err(InfraiError::Rejected { status: 404, .. }) => {
                println!("verified deleted bucket and objects: {}", self.bucket);
                Ok(())
            }
            other => Err(InfraiError::Decode(format!("bucket deletion not verified: {other:?}"))),
        }
    }

    async fn call_json(&self, method: &str, path: &str, body: &str) -> Result<String, InfraiError> {
        for attempt in 0..3 {
            let output = Command::new("curl")
                .args(["--silent", "--show-error", "--request", method])
                .args(["--header", &format!("Authorization: Bearer {}", self.api_key)])
                .args(["--header", "Content-Type: application/json", "--data", body, "--include", "--write-out", "\n%{http_code}"])
                .arg(format!("{}{}", self.base_url, path))
                .output()
                .map_err(|error| InfraiError::Transport(error.to_string()))?;
            if !output.status.success() {
                return Err(InfraiError::Transport(String::from_utf8_lossy(&output.stderr).into_owned()));
            }
            let response = String::from_utf8(output.stdout).map_err(|error| InfraiError::Decode(error.to_string()))?;
            let (headers_and_envelope, status_text) = response.rsplit_once('\n').ok_or_else(|| InfraiError::Decode(response.clone()))?;
            let (headers, envelope) = headers_and_envelope.rsplit_once("\r\n\r\n").ok_or_else(|| InfraiError::Decode(response.clone()))?;
            if envelope.contains(r#""ok":true"#) {
                return Ok(envelope.to_owned());
            }
            if envelope.contains(r#""ok":false"#) {
                let status = status_text.parse::<i32>().map_err(|error| InfraiError::Decode(error.to_string()))?;
                if status == 429 && attempt < 2 {
                    let retry_after = headers.lines()
                        .find_map(|line| line.strip_prefix("Retry-After: "))
                        .and_then(|seconds| seconds.trim().parse::<u64>().ok())
                        .map(Duration::from_secs)
                        .unwrap_or_else(|| Duration::from_millis(200 * (1 << attempt)));
                    std::thread::sleep(retry_after);
                    continue;
                }
                return Err(InfraiError::Rejected { status, body: envelope.to_owned() });
            }
            return Err(InfraiError::Decode(envelope.to_owned()));
        }
        Err(InfraiError::Transport("retry limit reached".to_owned()))
    }
}

fn json_string(envelope: &str, field: &str) -> Result<String, InfraiError> {
    let marker = format!(r#""{field}":""#);
    let value = envelope.split_once(&marker).ok_or_else(|| InfraiError::Decode(envelope.to_owned()))?.1;
    Ok(value.split('"').next().unwrap_or_default().to_owned())
}

fn upload_file(url: &str, local_file: &str) -> Result<(), InfraiError> {
    let status = Command::new("curl")
        .args(["--silent", "--show-error", "--fail", "--request", "PUT", "--upload-file", local_file, url])
        .status()
        .map_err(|error| InfraiError::Transport(error.to_string()))?;
    if status.success() { Ok(()) } else { Err(InfraiError::Transport("signed PUT failed".to_owned())) }
}

async fn receive_proof(client: &InfraiClient, proof: &ProofOfDelivery) -> Result<ExceptionAction, InfraiError> {
    client.ensure_bucket().await?;
    let result = async {
        let upload_plan = client.presign(&proof.object_key, "put").await?;
        upload_file(&upload_plan, "proof.jpg")?;
        let image_source = client.presign(&proof.object_key, "get").await?;
        client.resize_and_compress(&image_source).await?;
        println!("uploaded proof: {}", proof.object_key);
        Ok(action_for(&proof.event, true))
    }.await;
    client.cleanup(&proof.object_key).await?;
    result
}

struct Noop;
impl Wake for Noop { fn wake(self: Arc<Self>) {} }

fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Noop));
    let mut context = Context::from_waker(&waker);
    let mut future = Box::pin(future);
    loop {
        match Pin::as_mut(&mut future).poll(&mut context) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

fn main() {
    let shipment_id = env::args().nth(1).unwrap_or_else(|| "SH-1042".to_owned());
    let proof = ProofOfDelivery {
        object_key: format!("proofs/{shipment_id}.jpg"),
        shipment_id,
        event: ShipmentEvent::Delivered,
    };
    let client = InfraiClient::from_env().expect("set INFRAI_API_KEY before running this command");
    let action = block_on(receive_proof(&client, &proof)).expect("Infrai request failed");
    println!("{} -> {:?}", proof.shipment_id, action);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presigned_url_is_extracted_from_envelope() {
        let envelope = r#"{"ok":true,"data":{"url":"https://storage.example/proof.jpg?signature=abc"}}"#;
        assert_eq!(json_string(envelope, "url").unwrap(), "https://storage.example/proof.jpg?signature=abc");
    }

    #[test]
    fn damaged_delivery_is_sent_to_review_even_when_a_proof_exists() {
        assert_eq!(action_for(&ShipmentEvent::Damaged, true), ExceptionAction::ReviewDamage);
    }
}
