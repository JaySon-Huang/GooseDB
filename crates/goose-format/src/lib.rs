// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Portable metadata and column encodings for native Goose files.

pub mod catalog;
pub mod codec;
pub mod encoding;
pub mod exchange;
pub mod fsst;
pub mod paged;
pub mod predicate;
pub mod schema;
pub mod skip_index;
pub mod stripe;

use std::io;

pub use catalog::ColumnStats;
pub use catalog::EncoderProfile;
pub use catalog::Root;
pub use catalog::WriteMode;
pub use catalog::WriteOptions;
pub use goose_vector::IoError;

pub const MAGIC: &[u8; 8] = b"GOOSEDB1";
pub const VERSION: u16 = 2;
/// Reserved for out-of-line large values. No v2 writer sets this bit.
pub const INCOMPAT_FEATURE_OUT_OF_LINE_BLOBS: u64 = 1 << 0;
/// Incompatible feature bits understood by this reader.
///
/// Format evolution rule: any future catalog field, layout variant, or physical encoding
/// change that alters how existing bytes are interpreted MUST allocate a bit here and set
/// it in `Root::incompat_features`, so older readers fail explicitly instead of misreading.
pub const SUPPORTED_INCOMPAT_FEATURES: u64 = 0;
/// Read-only-compatible feature bits understood by this writer.
/// Unknown bits allow read-only queries to succeed while rejecting writes/appends/drops.
pub const SUPPORTED_RO_COMPAT_FEATURES: u64 = 0;
pub const ROOT_BYTES: usize = 80;
// Successive commits alternate between the two publication slots at the start of the file.
pub const ROOT_SLOTS: usize = 2;
pub const DATA_START: u64 = (ROOT_SLOTS * ROOT_BYTES) as u64;
pub const MAX_CATALOG_BYTES: usize = 64 << 20;

fn io_error(e: io::Error) -> IoError {
    if let Some(cause) = e.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return cause.clone();
    }
    match e.kind() {
        io::ErrorKind::NotFound => IoError::table_not_found(format!("Goose file: {e}")),
        io::ErrorKind::PermissionDenied => IoError::auth_required(format!("Goose file: {e}")),
        _ => IoError::transport(format!("Goose file: {e}")),
    }
}

#[cfg(test)]
mod compat_corpus;
