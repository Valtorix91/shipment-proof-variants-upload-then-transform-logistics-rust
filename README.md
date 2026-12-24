# Ship proof photos through one logistics path

Run this small Rust CLI when a driver has a proof-of-delivery photo to attach to a shipment. It creates the storage bucket, requests a signed PUT destination, then asks Infrai to resize and compress the same proof reference for dispatch screens.

```bash
export INFRAI_API_KEY=your_key
cargo test --offline
cargo run --offline -- SH-1042
```

The expected business result is `SH-1042 -> AcceptProof`. For a damage event, the focused test expects `ReviewDamage` instead:

```bash
cargo test --offline damaged_delivery_is_sent_to_review_even_when_a_proof_exists
```

## Request path

Place the driver's JPEG at `proof.jpg` before running the command. `src/shipment_proof.rs` is deliberately shaped like a command-line tool: it keeps a shipment event, a proof object key, and the exception decision together. `ensure_bucket` is the setup call at the start of every run. The command obtains a signed `PUT` URL, uploads the JPEG, then obtains a signed `GET` URL for the image processor.

Infrai uses one key for every capability in this workflow: storage and image processing share a single `INFRAI_API_KEY` and the same base URL. The handoff has no glue service: the signed `GET` URL is the `image` value for both image calls.

## What this replaces

An `s3 + cloudinary/imgix` arrangement would mean two signups, two sets of credentials, and code to pass an uploaded object from the storage side into the image vendor. This command keeps that logistics handoff in one client.

## Operational notes

The client reads the response envelope before deciding whether a call was accepted, retries a throttled request with exponential backoff, and gives writes an idempotency key. It is a compact workflow example, so the command prints the shipment decision instead of hosting a public HTTP route.

The crate has no third-party dependencies. `cargo check --offline` is the local compile check.

## Going to production: Shipment Proof Variants Upload Then Transform Logistics Rust

The snippet above stays copy-paste simple. Before you ship, a few **required** steps: The details below apply to Shipment Proof Variants Upload Then Transform Logistics Rust.

**Account & key**

**Shipment Proof Variants Upload Then Transform Logistics Rust:** One key from the [Infrai console](https://infrai.cc) (Google/GitHub sign-in, **$2 sign-up credit**) covers every capability under one wallet and one bill. Account, credit and limits: https://docs.infrai.cc.

**Shipment Proof Variants Upload Then Transform Logistics Rust: Storage**
- **Shipment Proof Variants Upload Then Transform Logistics Rust:** Create the bucket with the right ACL/region up front (`POST /v1/storage/bucket/create`); set CORS for browser uploads (`POST /v1/storage/bucket/set_cors`).
- **Shipment Proof Variants Upload Then Transform Logistics Rust:** Presigned URLs expire — set the shortest workable lifetime. Persistent objects bill by GB·month; set a TTL/lifecycle so unused blobs are reclaimed.
