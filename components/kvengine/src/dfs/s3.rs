// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    convert::TryFrom,
    fmt::{Debug, Formatter},
    io::Write,
    ops::{Deref, DerefMut},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bstr::ByteSlice;
use bytes::{BufMut, Bytes, BytesMut};
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage};
use fail::fail_point;
use futures::StreamExt;
use http::StatusCode;
use hyper_rustls::ConfigBuilderExt;
use rusoto_core::{
    HttpClient, HttpDispatchError, Region, RusotoError,
    param::{Params, ServiceParams},
    request::{BufferedHttpResponse, HttpResponse},
    signature::SignedRequest,
};
use rusoto_s3::{
    AbortMultipartUploadError, CompleteMultipartUploadError, CopyObjectError,
    CreateMultipartUploadError, DeleteObjectError, GetObjectError, GetObjectTaggingError,
    HeadObjectError, ListObjectsV2Error, PutObjectError, UploadPartError,
};
use tikv_util::{
    box_join_err,
    config::ReadableSize,
    errors::BoxError,
    sys::{SysQuota, thread::ThreadBuildWrapper},
    time::{Instant, Limiter},
};
use tokio::runtime::Runtime;

use super::gcs_oauth::GcsOAuthDispatcher;
use crate::dfs::{
    self, Dfs, Error, FileType, KVENGINE_DFS_LATENCY, KVENGINE_DFS_LATENCY_WITH_RETRY,
    KVENGINE_DFS_REQUEST_COUNTER, KVENGINE_DFS_RETRY_COUNTER, KVENGINE_DFS_S3_ERROR_COUNTER_VEC,
    KVENGINE_DFS_THROTTLED, KVENGINE_DFS_THROUGHPUT, MetricsFileType, MultipartUploadPart, Options,
    ReservableWriter, S3ErrorClass,
    config::{Config, ConnOptions},
    get_file_type_from_key, retry_sleep_duration,
};

pub const STORAGE_CLASS_DEFAULT: &str = STORAGE_CLASS_INTELLIGENT_TIERING;
pub const STORAGE_CLASS_INTELLIGENT_TIERING: &str = "INTELLIGENT_TIERING";
pub const STORAGE_CLASS_STANDARD: &str = "STANDARD";
pub const STORAGE_CLASS_STANDARD_IA: &str = "STANDARD_IA";
pub const STORAGE_CLASS_GLACIER_IR: &str = "GLACIER_IR";

// In Amazon S3, the Standard storage class is referred to as STANDARD, the
// Infrequent Access (IA) storage class is referred to as STANDARD_IA, and the
// Archive storage class is referred to as GLACIER. You can convert the storage
// class of OSS objects based on your requirements.
// ref: https://www.alibabacloud.com/help/en/oss/developer-reference/compatibility-with-amazon-s3
// and https://www.alibabacloud.com/help/en/oss/user-guide/overview-53/
pub const OSS_STORAGE_CLASS_DEFAULT: &str = OSS_STORAGE_CLASS_STANDARD;
pub const OSS_STORAGE_CLASS_STANDARD: &str = "Standard";
pub const OSS_STORAGE_CLASS_IA: &str = "IA";
pub const OSS_STORAGE_CLASS_ARCHIVE: &str = "Archive";

// Tencent COS storage classes for multi-availability zone buckets.
// ref: https://www.tencentcloud.com/zh/document/product/436/30925
pub const COS_STORAGE_CLASS_DEFAULT: &str = COS_STORAGE_CLASS_STANDARD;
pub const COS_STORAGE_CLASS_STANDARD: &str = "MAZ_STANDARD";
pub const COS_STORAGE_CLASS_STANDARD_IA: &str = "MAZ_STANDARD_IA";
pub const COS_STORAGE_CLASS_ARCHIVE: &str = "MAZ_ARCHIVE";
pub const COS_STORAGE_CLASS_INTELLIGENT_TIERING: &str = "MAZ_INTELLIGENT_TIERING";

const AWS_DOMAIN_STRING: &str = "amazonaws.com";

/// Assigns one S3 runtime worker per five available CPU cores, with a minimum
/// of two.
fn s3_runtime_worker_threads(cpu_cores: f64) -> usize {
    (cpu_cores as usize / 5).max(2)
}
const GCS_DOMAIN_STRING: &str = "storage.googleapis.com";
const GCS_DELETED_METADATA_HEADER: &str = "x-goog-meta-deleted";
const S3_CHECKSUM_ALGORITHM_CRC32: &str = "CRC32";
const S3_CHECKSUM_ALGORITHM_HEADER: &str = "x-amz-checksum-algorithm";
const S3_CHECKSUM_CRC32_HEADER: &str = "x-amz-checksum-crc32";
const GCS_HASH_HEADER: &str = "x-goog-hash";

const SMALL_FILE_THRESHOLD_BYTES: u64 = 1024 * 1024; // 1MB

fn encode_checksum_crc32(checksum: u32) -> String {
    base64::encode(checksum.to_be_bytes())
}

/// Integrity check sent with an object write, rejected by the store if it does
/// not match what it received.
///
/// AWS verifies CRC-32 (ISO-HDLC) and GCS verifies CRC-32C (Castagnoli). Those
/// are different polynomials over the same bytes, so the variant records which
/// one the value was computed with and decides the header it goes out under;
/// sending one under the other's name fails every write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutChecksum {
    Crc32(u32),
    Crc32c(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageClass {
    Standard,
    InfrequentAccess,
    GlacierInstantRetrieval,
    IntelligentTiering,
    Default,
}

impl StorageClass {
    fn from_str(s: &str) -> Self {
        match s.to_ascii_uppercase().as_str() {
            "STANDARD" | "MAZ_STANDARD" => Self::Standard,
            "STANDARD_IA" | "IA" | "MAZ_STANDARD_IA" => Self::InfrequentAccess,
            "GLACIER_IR" | "ARCHIVE" | "MAZ_ARCHIVE" => Self::GlacierInstantRetrieval,
            "INTELLIGENT_TIERING" | "MAZ_INTELLIGENT_TIERING" => Self::IntelligentTiering,
            _ => Self::Default,
        }
    }
}

/// Supported S3-compatible or cloud object storage providers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudProvider {
    Aws,
    Aliyun,
    Tencentcloud,
    Volcengine,
    Gcs,
    Unknown,
}

impl CloudProvider {
    /// Try to infer the cloud provider based on the endpoint.
    pub fn from_endpoint(endpoint: &str) -> Self {
        let lower = endpoint.to_ascii_lowercase();
        if lower.contains(AWS_DOMAIN_STRING) {
            CloudProvider::Aws
        } else if lower.contains(aliyun::DOMAIN_STRING) {
            CloudProvider::Aliyun
        } else if lower.contains(tencentcloud::DOMAIN_STRING) {
            CloudProvider::Tencentcloud
        } else if lower.contains(volcengine::DOMAIN_STRING) {
            CloudProvider::Volcengine
        } else if lower.contains(GCS_DOMAIN_STRING) {
            CloudProvider::Gcs
        } else {
            CloudProvider::Unknown
        }
    }

    /// Returns the provider-specific header prefix.
    pub fn header_prefix(&self) -> &'static str {
        match self {
            CloudProvider::Aws | CloudProvider::Volcengine | CloudProvider::Gcs => "x-amz-",
            CloudProvider::Aliyun => "x-oss-",
            CloudProvider::Tencentcloud => "x-cos-",
            _ => "x-amz-",
        }
    }

    /// Builds a full header key name given a suffix.
    pub fn build_header_key(&self, key: &str) -> String {
        format!("{}{}", self.header_prefix(), key)
    }

    /// Set the corresponding cloud-specific headers.
    pub fn add_provider_header(&self, req: &mut SignedRequest, key: &str, value: &str) {
        let value = if key.ends_with("storage-class") {
            self.storage_class_str(StorageClass::from_str(value))
        } else {
            value
        };
        let key_suffix = key
            .strip_prefix(CloudProvider::Aws.header_prefix())
            .unwrap_or(key);
        req.add_header(self.build_header_key(key_suffix), value);
    }

    /// Convert to the provider-specific storage class string.
    /// Alibaba cloud only support "Standard", "IA" and "Archive",
    /// Unknown storage class will be treated as "Standard".
    /// ref: https://www.alibabacloud.com/help/en/oss/developer-reference/compatibility-with-amazon-s3
    pub fn storage_class_str(&self, storage_class: StorageClass) -> &'static str {
        match self {
            CloudProvider::Aliyun => match storage_class {
                StorageClass::Standard | StorageClass::IntelligentTiering => {
                    OSS_STORAGE_CLASS_STANDARD
                }
                StorageClass::InfrequentAccess => OSS_STORAGE_CLASS_IA,
                StorageClass::GlacierInstantRetrieval => OSS_STORAGE_CLASS_ARCHIVE,
                StorageClass::Default => OSS_STORAGE_CLASS_DEFAULT,
            },
            CloudProvider::Tencentcloud => match storage_class {
                StorageClass::Standard => COS_STORAGE_CLASS_STANDARD,
                StorageClass::InfrequentAccess => COS_STORAGE_CLASS_STANDARD_IA,
                StorageClass::GlacierInstantRetrieval => COS_STORAGE_CLASS_ARCHIVE,
                StorageClass::IntelligentTiering => COS_STORAGE_CLASS_INTELLIGENT_TIERING,
                StorageClass::Default => COS_STORAGE_CLASS_DEFAULT,
            },
            // Volcengine internal TOS only bills the standard class (its tiering is
            // a wrapper with no real cold/hot separation), so pin every class to it.
            CloudProvider::Volcengine => match storage_class {
                StorageClass::Standard => STORAGE_CLASS_STANDARD,
                StorageClass::InfrequentAccess => STORAGE_CLASS_STANDARD,
                StorageClass::GlacierInstantRetrieval => STORAGE_CLASS_STANDARD,
                StorageClass::IntelligentTiering => STORAGE_CLASS_STANDARD,
                StorageClass::Default => STORAGE_CLASS_STANDARD,
            },
            _ => match storage_class {
                StorageClass::Standard => STORAGE_CLASS_STANDARD,
                StorageClass::InfrequentAccess => STORAGE_CLASS_STANDARD_IA,
                StorageClass::GlacierInstantRetrieval => STORAGE_CLASS_GLACIER_IR,
                StorageClass::IntelligentTiering => STORAGE_CLASS_INTELLIGENT_TIERING,
                StorageClass::Default => STORAGE_CLASS_DEFAULT,
            },
        }
    }
}

const GCS_AUTH_MODE_OAUTH: &str = "oauth";
const GCS_CUSTOM_TIME_HEADER: &str = "x-goog-custom-time";
const GCS_COPY_SOURCE_GENERATION_HEADER: &str = "x-goog-copy-source-generation";
const GCS_GENERATION_HEADER: &str = "x-goog-generation";

/// GCS-only knobs on a copy. Both are ignored on every other provider, so a
/// caller that does not care about GCS passes `GcsCopyOpts::default()`.
#[derive(Clone, Copy, Default)]
pub struct GcsCopyOpts<'a> {
    /// Value for `x-goog-custom-time`.
    ///
    /// Setting it is what marks the object deleted: lifecycle can select on
    /// `daysSinceCustomTime` but cannot match tags or custom metadata, so the
    /// marker is a timestamp, and the engine reads the same stamp back.
    ///
    /// It is an explicit argument rather than something inferred from the
    /// tagging, because an unrelated copy must not have its lifecycle clock
    /// rewritten.
    custom_time: Option<&'a str>,
    /// Value for `x-goog-copy-source-generation`.
    ///
    /// Pinning the source generation is what turns a copy whose source and
    /// destination are the same object into a real rewrite. Without it GCS
    /// treats that copy as an in-place metadata update: custom metadata is
    /// replaced but Custom-Time survives, and Custom-Time can neither be
    /// removed nor moved backwards through a metadata update. With it, the
    /// object is rewritten and Custom-Time is gone - which is the only way to
    /// undo a delete marker.
    ///
    /// It also makes the request fail (404) if the object changed in between,
    /// so a concurrent write cannot be silently overwritten.
    source_generation: Option<&'a str>,
}

/// Formats an instant the way GCS wants `x-goog-custom-time`: RFC 3339, UTC,
/// second precision.
fn gcs_custom_time(at: std::time::SystemTime) -> String {
    let secs = at
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    // Out of range only for timestamps far outside anything this code produces;
    // falling back to the epoch keeps the header well formed, and an epoch stamp
    // means "expire immediately", which is the safe direction for a delete
    // marker and is never reached by the retained path.
    chrono::NaiveDateTime::from_timestamp_opt(secs, 0)
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string())
}

fn gcs_custom_time_now() -> String {
    gcs_custom_time(std::time::SystemTime::now())
}

/// Whether to authenticate to GCS with a bearer token instead of SigV4.
///
/// Opt-in rather than inferred: a static key still wins, so a deployment that
/// sets one keeps working, and turning this on or off is a single environment
/// variable rather than a redeploy with different credentials.
fn use_gcs_oauth(endpoint: &str, key_id: &str, auth_mode: &str) -> bool {
    key_id.is_empty()
        && CloudProvider::from_endpoint(endpoint) == CloudProvider::Gcs
        && auth_mode.eq_ignore_ascii_case(GCS_AUTH_MODE_OAUTH)
}

#[derive(Clone)]
pub struct S3Fs {
    core: Arc<S3FsCore>,
}

impl S3Fs {
    pub fn new(
        prefix: String,
        endpoint: String,
        key_id: String,
        secret_key: String,
        region: String,
        bucket: String,
        options: ConnOptions,
        read_only: bool,
    ) -> Self {
        let core = Arc::new(S3FsCore::new(
            endpoint,
            key_id,
            secret_key,
            String::new(),
            region,
            bucket,
            prefix,
            options,
            read_only,
            ReadableSize(0),
        ));
        Self { core }
    }

    pub fn new_from_config(conf: Config) -> Self {
        let core = Arc::new(S3FsCore::new(
            conf.s3_endpoint,
            conf.s3_key_id,
            conf.s3_secret_key,
            conf.gcs_auth_mode,
            conf.s3_region,
            conf.s3_bucket,
            conf.prefix,
            conf.conn_options,
            conf.read_only,
            conf.max_read_throughput,
        ));
        Self { core }
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn new_for_test(s3c: rusoto_core::Client, bucket: String, prefix: String) -> Self {
        Self {
            core: Arc::new(S3FsCore::new_with_s3_client(
                s3c,
                "".to_string(),
                "local".to_string(),
                bucket,
                prefix,
                ConnOptions::default(),
                false,
            )),
        }
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn new_for_test_with_opts(
        s3c: rusoto_core::Client,
        bucket: String,
        prefix: String,
        opts: ConnOptions,
    ) -> Self {
        Self {
            core: Arc::new(S3FsCore::new_with_s3_client(
                s3c,
                "".to_string(),
                "local".to_string(),
                bucket,
                prefix,
                opts,
                false,
            )),
        }
    }

    /// Set whether to move removed files to STANDARD_IA storage class.
    /// If false, removed files will keep their current storage class.
    pub fn set_removed_files_to_ia(&self, removed_files_to_ia: bool) {
        self.core
            .removed_files_to_ia
            .store(removed_files_to_ia, Ordering::Relaxed);
    }
}

impl Deref for S3Fs {
    type Target = S3FsCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct S3FsCore {
    s3c: rusoto_core::Client,
    hostname: String,
    region: Region,
    bucket: String,
    prefix: String,
    runtime: Option<tokio::runtime::Runtime>,
    provider: CloudProvider,
    virtual_host: bool,
    // Override rusoto's HTTPS default for explicit HTTP or schemeless endpoints.
    use_http: bool,
    opts: ConnOptions,
    read_only: bool, // For safety when used for recovery.
    read_speed_limiter: Option<Limiter>,
    verifier: OperationVerifier,
    // Whether to move removed files to STANDARD_IA storage class.
    // If false, removed files will keep their current storage class.
    removed_files_to_ia: AtomicBool,
}

impl S3FsCore {
    pub fn new(
        endpoint: String,
        key_id: String,
        secret_key: String,
        gcs_auth_mode: String,
        region: String,
        bucket: String,
        prefix: String,
        options: ConnOptions,
        read_only: bool,
        max_read_throughput: ReadableSize,
    ) -> Self {
        let mut config = rusoto_core::HttpConfig::new();
        config.read_buf_size(256 * 1024);
        config.pool_idle_timeout(Some(options.pool_idle_timeout.0));
        let endpoint = if endpoint.is_empty() {
            format!("https://s3.{}.amazonaws.com", region.as_str())
        } else {
            endpoint
        };
        let use_tls = endpoint.starts_with("https://");
        let use_gcs_oauth = use_gcs_oauth(&endpoint, &key_id, &gcs_auth_mode);
        let gcs_token_provider = use_gcs_oauth.then(gcp::DefaultAccessTokenProvider::shared);
        let default_provider = aws::new_credentials_provider_rusoto_wrapper();
        let static_provider =
            rusoto_credential::StaticProvider::new(key_id.clone(), secret_key, None, None);
        let mut http_connector = hyper_util::client::legacy::connect::HttpConnector::new();
        http_connector.set_connect_timeout(Some(options.conn_timeout.0));
        http_connector.set_keepalive(Some(options.keep_alive_duration.0));
        let s3c = if use_tls {
            http_connector.enforce_http(false);
            let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("invalid S3 TLS protocol configuration")
            .with_native_roots()
            .expect("failed to load trusted CA certificates for S3")
            .with_no_client_auth();
            let https_connector = hyper_rustls::HttpsConnectorBuilder::new()
                .with_tls_config(tls)
                .https_only()
                .enable_http1()
                .wrap_connector(http_connector);
            let http_client = HttpClient::from_connector_with_config(https_connector, config);
            if key_id.is_empty() {
                if endpoint.contains(aliyun::DOMAIN_STRING) {
                    let ali_provider = aliyun::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(ali_provider, http_client)
                } else if endpoint.contains(tencentcloud::DOMAIN_STRING) {
                    let tc_provider = tencentcloud::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(tc_provider, http_client)
                } else if endpoint.contains(volcengine::DOMAIN_STRING) {
                    let volc_provider = volcengine::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(volc_provider, http_client)
                } else if let Some(token_provider) = gcs_token_provider.clone() {
                    // Not-signing: rusoto still completes the request (Host,
                    // Content-Length) but computes no SigV4 signature, and the
                    // dispatcher puts the bearer token on the way out.
                    rusoto_core::Client::new_not_signing(GcsOAuthDispatcher::new(
                        http_client,
                        token_provider,
                    ))
                } else {
                    rusoto_core::Client::new_with(default_provider, http_client)
                }
            } else {
                rusoto_core::Client::new_with(static_provider, http_client)
            }
        } else {
            let http_client = HttpClient::from_connector_with_config(http_connector, config);
            if key_id.is_empty() {
                // A bearer token is a credential in plain text; refuse rather
                // than put one on an unencrypted connection.
                assert!(
                    !use_gcs_oauth,
                    "GCS OAuth requires an https endpoint, got {}",
                    endpoint
                );
                if endpoint.contains(aliyun::DOMAIN_STRING) {
                    let ali_provider = aliyun::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(ali_provider, http_client)
                } else if endpoint.contains(tencentcloud::DOMAIN_STRING) {
                    let tc_provider = tencentcloud::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(tc_provider, http_client)
                } else if endpoint.contains(volcengine::DOMAIN_STRING) {
                    let volc_provider = volcengine::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(volc_provider, http_client)
                } else {
                    rusoto_core::Client::new_with(default_provider, http_client)
                }
            } else {
                rusoto_core::Client::new_with(static_provider, http_client)
            }
        };
        let mut core =
            Self::new_with_s3_client(s3c, endpoint, region, bucket, prefix, options, read_only);
        core.read_speed_limiter = super::build_read_speed_limiter(max_read_throughput);
        core
    }

    pub fn new_with_s3_client(
        s3c: rusoto_core::Client,
        endpoint: String,
        region: String,
        bucket: String,
        mut prefix: String,
        options: ConnOptions,
        read_only: bool,
    ) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(s3_runtime_worker_threads(SysQuota::cpu_cores_quota()))
            .enable_all()
            .thread_name("s3-client")
            .with_sys_hooks()
            .build()
            .unwrap();
        if prefix.is_empty() {
            prefix.push_str("default")
        }
        let use_http = !endpoint.starts_with("https://");
        let no_schema_endpoint = endpoint
            .find("://")
            .map(|p| &endpoint[p + 3..])
            .unwrap_or(&endpoint);
        let provider = CloudProvider::from_endpoint(&endpoint);
        let region = if provider == CloudProvider::Gcs && region.is_empty() {
            "auto".to_string()
        } else {
            region
        };
        // local deployed s3 service like minio does not support virtual host
        // addressing, it always has a port defined at the end.
        // GCS also supports path-style addressing, which is required for
        // domain-named buckets.
        // S3's wildcard TLS certificate does not cover dotted bucket names.
        let virtual_host = provider != CloudProvider::Gcs
            && !no_schema_endpoint.contains(':')
            && !(provider == CloudProvider::Aws && !use_http && bucket.contains('.'));
        let hostname = if virtual_host {
            format!("{}.{}", &bucket, no_schema_endpoint)
        } else {
            no_schema_endpoint.to_string()
        };
        let region = Region::Custom {
            name: region,
            endpoint,
        };
        Self {
            s3c,
            hostname,
            region,
            bucket,
            prefix,
            runtime: Some(runtime),
            provider,
            virtual_host,
            use_http,
            opts: options,
            read_only,
            read_speed_limiter: None,
            verifier: OperationVerifier::new(1000),
            removed_files_to_ia: AtomicBool::new(false),
        }
    }

    pub fn file_key(&self, file_id: u64, file_type: FileType) -> String {
        file_type.file_key(&self.prefix, file_id)
    }

    pub fn get_prefix(&self) -> String {
        self.prefix.clone()
    }

    pub fn get_bucket(&self) -> String {
        self.bucket.clone()
    }

    pub fn is_on_aws(&self) -> bool {
        self.hostname.contains(AWS_DOMAIN_STRING)
    }

    fn is_on_aliyun(&self) -> bool {
        self.provider == CloudProvider::Aliyun
    }

    fn is_on_tencentcloud(&self) -> bool {
        self.provider == CloudProvider::Tencentcloud
    }

    fn is_on_volcengine(&self) -> bool {
        self.provider == CloudProvider::Volcengine
    }

    /// Returns whether this filesystem uses the GCS XML API.
    /// The integrity check to send with a write, or `None` where the store
    /// does not verify one.
    fn put_checksum(&self, data: &[u8]) -> Option<PutChecksum> {
        if self.is_on_aws() {
            Some(PutChecksum::Crc32(crc32fast::hash(data)))
        } else if self.is_on_gcs() {
            Some(PutChecksum::Crc32c(crc32c::crc32c(data)))
        } else {
            None
        }
    }

    fn add_checksum_header(&self, req: &mut SignedRequest, checksum: PutChecksum) {
        match checksum {
            PutChecksum::Crc32(value) => {
                req.add_header(S3_CHECKSUM_CRC32_HEADER, &encode_checksum_crc32(value));
            }
            PutChecksum::Crc32c(value) => {
                req.add_header(
                    GCS_HASH_HEADER,
                    &format!("crc32c={}", encode_checksum_crc32(value)),
                );
            }
        }
    }

    fn is_on_gcs(&self) -> bool {
        self.provider == CloudProvider::Gcs
    }

    pub fn storage_class_str(&self, storage_class: StorageClass) -> &'static str {
        self.provider.storage_class_str(storage_class)
    }

    /// GCS carries no tags of its own. Logical deletion there is the
    /// Custom-Time stamp, which the bucket lifecycle rule matches and which
    /// this engine also reads back, so the tags have nothing left to say
    /// and are dropped.
    fn add_tagging_headers(&self, req: &mut SignedRequest, tagging: &Tagging) {
        if !self.is_on_gcs() {
            req.add_header("x-amz-tagging", &tagging.to_url_encoded());
        }
    }

    /// Check if HTTP status code is retryable.
    ///
    /// Alibaba Cloud OSS retryable errors:
    /// - 429 Too Many Requests: QPS limit exceeded
    /// - 500 Internal Server Error: service busy or internal error
    /// - 503 Service Unavailable: bandwidth limit or QPS limit
    ///
    /// The 500 and 503 errors are covered by `is_server_error()`.
    ///
    /// Ref: <https://www.alibabacloud.com/help/zh/oss/support/429-error>
    fn is_retryable_status(status: StatusCode) -> bool {
        status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS
    }

    fn is_err_retryable<T>(&self, rustoto_err: &RusotoError<T>) -> bool {
        match rustoto_err {
            RusotoError::Service(_) => true,
            RusotoError::HttpDispatch(_) => true,
            RusotoError::InvalidDnsName(_) => false,
            RusotoError::Credentials(cred) => cred.message.contains("Timeout"),
            RusotoError::Validation(_) => false,
            RusotoError::ParseError(_) => false,
            RusotoError::Unknown(resp) => Self::is_retryable_status(resp.status),
            RusotoError::Blocking => false,
        }
    }

    fn is_multipart_upload_err_retryable<T>(&self, rustoto_err: &RusotoError<T>) -> bool {
        match rustoto_err {
            // Multipart service errors such as NoSuchUpload are deterministic
            // request-state errors. Retrying them only hides the real failure
            // behind a long exponential backoff.
            RusotoError::Service(_) => false,
            _ => self.is_err_retryable(rustoto_err),
        }
    }

    fn is_err_not_found<T>(&self, rustoto_err: &RusotoError<T>) -> bool {
        match rustoto_err {
            RusotoError::Unknown(resp) => resp.status == StatusCode::NOT_FOUND,
            _ => false,
        }
    }

    fn s3_error_class<E>(err: &RusotoError<E>) -> S3ErrorClass {
        match err {
            RusotoError::Credentials(_) => S3ErrorClass::credentials,
            RusotoError::Unknown(resp)
                if matches!(
                    resp.status,
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                ) =>
            {
                S3ErrorClass::access_denied
            }
            _ => S3ErrorClass::other,
        }
    }

    async fn sleep_for_retry(&self, retry_cnt: &mut u32, file_name: &str) -> bool {
        if *retry_cnt < self.opts.max_retry_count {
            *retry_cnt += 1;
            let retry_sleep = retry_sleep_duration(*retry_cnt, self.opts.retry_sleep_interval.0);
            tokio::time::sleep(retry_sleep).await;
            true
        } else {
            error!(
                "read file {}, reach max retry count {}",
                file_name, self.opts.max_retry_count
            );
            false
        }
    }

    /// list gets a list of file ids(full path) greater than `start_after`, with
    /// optional prefix `prefix`.
    ///
    /// The result contains:
    ///     A vector of file content with `key` & `last_modified` timestamp.
    ///     A boolean `has_more` indicate if there is more.
    ///     An optional `next_start_after` for next loop if `has_more` is true.
    ///
    /// Note:
    ///     `prefix` should NOT be contained in `start_after`.
    ///     The file ids in result are in full path, including `S3Fs.prefix` and
    /// `prefix`.
    ///
    /// Ref: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
    pub async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> crate::dfs::Result<(
        Vec<ListObjectContent>,
        bool,           // has_more. Deprecated, use `next_start_after`
        Option<String>, // next_start_after
    )> {
        let prefix = format!("{}/{}", self.prefix.clone(), prefix.unwrap_or_default());
        let start_after = format!("{}{}", prefix, start_after);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let mut req = self.new_request("GET", "");
            let mut params = Params::new();
            params.put("list-type", "2");
            params.put("start-after", &start_after);
            params.put("prefix", &prefix);
            if let Some(max_keys) = max_keys {
                params.put("max-keys", max_keys.to_string());
            }
            req.set_params(params);
            let err = match self.dispatch(req, ListObjectsV2Error::from_response).await {
                Ok(mut response) => match self.read_body(&mut response, false).await {
                    Ok(body) => {
                        let body_str = body.to_str().map_err(|err| {
                            Error::Other(format!("invalid S3 listing UTF-8: {err}"))
                        })?;
                        let list: ListObjects =
                            quick_xml::de::from_str(body_str).map_err(|err| {
                                Error::Other(format!("invalid S3 listing XML: {err}"))
                            })?;
                        let mut previous = start_after.as_str();
                        for object in &list.contents {
                            if object.key.is_empty() || !object.key.starts_with(&prefix) {
                                return Err(Error::Other(
                                    "S3 listing contains a missing or out-of-prefix key".into(),
                                ));
                            }
                            if object.key.as_str() <= previous {
                                return Err(Error::Other(
                                    "S3 listing keys are not strictly increasing".into(),
                                ));
                            }
                            previous = &object.key;
                        }
                        let next_start_after = if list.is_truncated {
                            let last_key = list.contents.last().ok_or_else(|| {
                                Error::Other("truncated S3 listing has no objects".into())
                            })?;
                            Some(last_key.key[prefix.len()..].to_owned())
                        } else {
                            None
                        };

                        let duration = start_time.saturating_elapsed();
                        KVENGINE_DFS_LATENCY
                            .list
                            .unknown
                            .observe(duration.as_secs_f64());
                        let duration_with_retry = start_time_with_retry.saturating_elapsed();
                        KVENGINE_DFS_LATENCY_WITH_RETRY
                            .list
                            .unknown
                            .observe(duration_with_retry.as_secs_f64());
                        KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();

                        return Ok((list.contents, list.is_truncated, next_start_after));
                    }
                    Err(e) => e.into(),
                },
                Err(e) => e,
            };
            if self.is_err_retryable(&err) && retry_cnt < self.opts.max_retry_count {
                KVENGINE_DFS_RETRY_COUNTER.list.unknown.inc();
                retry_cnt += 1;
                let retry_sleep = retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                tokio::time::sleep(retry_sleep).await;
                continue;
            }
            error!(
                "failed to list files start after {}, reach max retry count {}, err {:?}",
                start_after, self.opts.max_retry_count, err,
            );
            return Err(err.into());
        }
    }

    pub async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> crate::dfs::Result<Vec<String>> {
        let prefix = format!("{}/{}", self.prefix.clone(), prefix);
        let delimiter = delimiter.unwrap_or("/");
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let mut req = self.new_request("GET", "");
            let mut params = Params::new();
            params.put("list-type", "2");
            params.put("start-after", &prefix);
            params.put("prefix", &prefix);
            params.put("delimiter", delimiter);
            req.set_params(params);
            let err = match self.dispatch(req, ListObjectsV2Error::from_response).await {
                Ok(mut response) => match self.read_body(&mut response, false).await {
                    Ok(body) => {
                        let body_str = body.to_str().unwrap();
                        let list: ListObjects = quick_xml::de::from_str(body_str).unwrap();
                        let prefixes = list
                            .common_prefixes
                            .into_iter()
                            .map(|p| p.prefix)
                            .collect::<Vec<_>>();
                        let duration = start_time.saturating_elapsed();
                        KVENGINE_DFS_LATENCY
                            .list
                            .unknown
                            .observe(duration.as_secs_f64());
                        let duration_with_retry = start_time_with_retry.saturating_elapsed();
                        KVENGINE_DFS_LATENCY_WITH_RETRY
                            .list
                            .unknown
                            .observe(duration_with_retry.as_secs_f64());
                        KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();
                        return Ok(prefixes);
                    }
                    Err(e) => e.into(),
                },
                Err(e) => e,
            };
            if self.is_err_not_found(&err) {
                return Ok(vec![]);
            } else if self.is_err_retryable(&err) && retry_cnt < self.opts.max_retry_count {
                KVENGINE_DFS_RETRY_COUNTER.list.unknown.inc();
                retry_cnt += 1;
                let retry_sleep = retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                tokio::time::sleep(retry_sleep).await;
                continue;
            }
            error!(
                "failed to list folders prefix {}, reach max retry count {}, err {:?}",
                prefix, self.opts.max_retry_count, err,
            );
            return Err(err.into());
        }
    }

    pub async fn is_removed(&self, file_key: &str) -> Result<bool, dfs::Error> {
        if self.is_on_gcs() {
            let headers = self
                .head_object(file_key.to_string(), file_key.to_string())
                .await?;
            return Ok(Self::has_gcs_delete_marker(&headers));
        }

        let mut retry_cnt = 0;
        let file_type = get_file_type_from_key(file_key);
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let req = self.new_tagging_request("GET", file_key);
            let err = match self
                .dispatch(req, GetObjectTaggingError::from_response)
                .await
            {
                Ok(mut resp) => match self.read_body(&mut resp, false).await {
                    Ok(body) => {
                        let body_str = body.to_str().unwrap();
                        let tagging: Tagging = quick_xml::de::from_str(body_str).unwrap();

                        let duration = start_time.saturating_elapsed();
                        KVENGINE_DFS_LATENCY
                            .get_tagging
                            .get(MetricsFileType::from(file_type))
                            .observe(duration.as_secs_f64());
                        let duration_with_retry = start_time_with_retry.saturating_elapsed();
                        KVENGINE_DFS_LATENCY_WITH_RETRY
                            .get_tagging
                            .get(MetricsFileType::from(file_type))
                            .observe(duration_with_retry.as_secs_f64());
                        KVENGINE_DFS_REQUEST_COUNTER
                            .get_tagging
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        return Ok(tagging.has_deleted_tag());
                    }
                    Err(e) => e.into(),
                },
                Err(e) => e,
            };
            if let RusotoError::Service(_) = err {
                return Err(dfs::Error::S3(format!(
                    "Get file {} tagging fail {:?}",
                    file_key, err
                )));
            }
            if self.is_err_retryable(&err) && retry_cnt < self.opts.max_retry_count {
                KVENGINE_DFS_RETRY_COUNTER
                    .get_tagging
                    .get(MetricsFileType::from(file_type))
                    .inc();
                retry_cnt += 1;
                let retry_sleep = retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                warn!(
                    "Get file {} tagging fail {:?}, retry_cnt {}, retry after {:?}",
                    file_key, err, retry_cnt, retry_sleep
                );
                tokio::time::sleep(retry_sleep).await;
                continue;
            }
            return Err(dfs::Error::S3(format!(
                "Get file {} tagging, reach max retry count {}, err {:?}",
                file_key, self.opts.max_retry_count, err,
            )));
        }
    }

    pub async fn exist(&self, key: String, file_name: String) -> Result<bool, dfs::Error> {
        match self.head_object(key, file_name).await {
            Ok(_) => Ok(true),
            Err(dfs::Error::NoSuchKey(_)) => Ok(false),
            Err(err) => Err(err),
        }
    }

    pub async fn object_size(&self, key: String, file_name: String) -> Result<u64, dfs::Error> {
        match self.head_object(key.clone(), file_name).await {
            Ok(headers) => {
                if let Some(content_length) = headers.get("Content-Length") {
                    if let Ok(length) = content_length.parse::<u64>() {
                        return Ok(length);
                    }
                    Err(dfs::Error::Other(format!(
                        "failed to parse {} Content-Length {}",
                        key, content_length
                    )))
                } else {
                    Err(dfs::Error::Other(format!(
                        "failed to get Content-Length from {}",
                        key
                    )))
                }
            }
            Err(err) => Err(err),
        }
    }

    pub async fn head_object(
        &self,
        key: String,
        file_name: String,
    ) -> Result<http::HeaderMap<String>, dfs::Error> {
        let mut retry_cnt = 0;
        let metrics_file_type = MetricsFileType::from(get_file_type_from_key(&key));
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let req = self.new_request("HEAD", &key);
            let result = self.dispatch(req, HeadObjectError::from_response).await;
            match result {
                Ok(resp) => {
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .head
                        .get(metrics_file_type)
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .head
                        .get(metrics_file_type)
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .head
                        .get(metrics_file_type)
                        .inc();
                    info!(
                        "head object {}, takes {:?}, retry {}",
                        &file_name, duration_with_retry, retry_cnt
                    );
                    return Ok(resp.headers.clone());
                }
                Err(err) => {
                    if let RusotoError::Service(HeadObjectError::NoSuchKey(err_msg)) = &err {
                        warn!("file {} not exist, err msg {}", &file_name, err_msg);
                        return Err(dfs::Error::NoSuchKey(err_msg.to_string()));
                    }
                    if self.is_err_not_found(&err) {
                        warn!("file {} not exist, err {}", &file_name, err.to_string());
                        return Err(dfs::Error::NoSuchKey(err.to_string()));
                    }
                    if self.is_err_retryable(&err)
                        && self.sleep_for_retry(&mut retry_cnt, &file_name).await
                    {
                        KVENGINE_DFS_RETRY_COUNTER.head.get(metrics_file_type).inc();
                        warn!("retry head file {}, error {:?}", &file_name, &err);
                        continue;
                    }
                    return Err(dfs::Error::S3(err.to_string()));
                }
            }
        }
    }

    fn new_request(&self, method: &str, key: &str) -> SignedRequest {
        let path = if self.virtual_host {
            format!("/{}", key)
        } else {
            format!("/{}/{}", &self.bucket, key)
        };
        let mut req = SignedRequest::new(method, "s3", &self.region, &path);
        if self.use_http {
            req.scheme = Some("http".to_string());
        }
        req
    }

    fn new_tagging_request(&self, method: &str, key: &str) -> SignedRequest {
        let mut req = self.new_request(method, key);
        let mut params = Params::new();
        params.put_key("tagging");
        req.set_params(params);
        req
    }

    async fn dispatch<E>(
        &self,
        req: SignedRequest,
        from_response: fn(BufferedHttpResponse) -> RusotoError<E>,
    ) -> Result<Response, RusotoError<E>> {
        self.dispatch_with_timeout(req, self.opts.dispatch_timeout.0, from_response)
            .await
    }

    async fn dispatch_with_timeout<E>(
        &self,
        mut req: SignedRequest,
        timeout: Duration,
        from_response: fn(BufferedHttpResponse) -> RusotoError<E>,
    ) -> Result<Response, RusotoError<E>> {
        req.set_hostname(Some(self.hostname.clone()));
        let result = async {
            let mut resp = self.s3c.sign_and_dispatch_timeout(req, timeout).await?;
            if !resp.status.is_success() {
                let buffered = resp.buffer().await.map_err(RusotoError::HttpDispatch)?;
                return Err(from_response(buffered));
            }
            Ok(Response { resp })
        }
        .await;
        if let Err(err) = &result {
            if !self.is_err_retryable(err) {
                KVENGINE_DFS_S3_ERROR_COUNTER_VEC
                    .with_label_values(&[Self::s3_error_class(err).get_str()])
                    .inc();
            }
        }
        result
    }

    async fn read_body(
        &self,
        resp: &mut Response,
        need_throttle: bool,
    ) -> Result<Bytes, HttpDispatchError> {
        let (writer, ..) = self
            .read_body_to_writer(resp, &|| Ok(BytesMut::new().writer()), need_throttle)
            .await?;
        Ok(writer.into_inner().freeze())
    }

    async fn read_body_to_writer<W, F>(
        &self,
        resp: &mut Response,
        build_writer: &F,
        need_throttle: bool,
    ) -> Result<(W, u64 /* read_len */, Duration /* throttled */), HttpDispatchError>
    where
        W: ReservableWriter + Send + 'static,
        F: Fn() -> std::io::Result<W> + 'static,
    {
        let mut writer =
            build_writer().map_err(|e| HttpDispatchError::new(format!("build_writer: {:?}", e)))?;
        // Some interfaces may not return Content-Length header, e.g. ListObjects.
        let cap = resp
            .headers
            .get("Content-Length")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_default();
        debug!("headers: {:?}, cap: {}", resp.headers, cap);
        if cap > 0 {
            writer.reserve_capacity(cap);
        }
        let mut read_len = 0;
        let mut throttled = Duration::from_secs(0);
        while let Some(res) = tokio::time::timeout(self.opts.read_body_timeout.0, resp.body.next())
            .await
            .map_err(|e| HttpDispatchError::new(format!("read body timeout {:?}", e)))?
        {
            let chunk = res.map_err(|e| HttpDispatchError::new(format!("{:?}", e)))?;
            read_len += chunk.len() as u64;
            writer
                .write_all(&chunk)
                .map_err(|e| HttpDispatchError::new(format!("write_all: {:?}", e)))?;
            if let Some(read_speed_limiter) = self.read_speed_limiter.as_ref() {
                if need_throttle {
                    let sleep_dur = read_speed_limiter.consume_duration(chunk.len());
                    if !sleep_dur.is_zero() {
                        tokio::time::sleep(sleep_dur).await;
                        throttled += sleep_dur;
                    }
                }
            }
        }
        if cap > 0 && read_len != cap {
            return Err(HttpDispatchError::new(format!(
                "content length mismatch: expected {}, got {}",
                cap, read_len
            )));
        }
        Ok((writer, read_len, throttled))
    }

    pub async fn get_object(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
    ) -> crate::dfs::Result<Bytes> {
        let (writer, _) = self
            .get_object_to_writer(key, file_name, opts, &|| Ok(BytesMut::new().writer()))
            .await?;
        Ok(writer.into_inner().freeze())
    }

    pub async fn get_object_to_writer<W, F>(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        build_writer: F,
    ) -> crate::dfs::Result<(W, u64)>
    where
        W: ReservableWriter + Send + 'static,
        F: Fn() -> std::io::Result<W> + 'static,
    {
        let mut retry_cnt = 0;
        let file_type = get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let mut req = self.new_request("GET", &key);
            if !opts.is_full_range() {
                req.add_header("Range", &format!("bytes={}", opts.range_string()));
            }
            let mut result = self.dispatch(req, GetObjectError::from_response).await;

            if result.is_ok() {
                let mut resp = result.unwrap();
                let res = self
                    .read_body_to_writer(&mut resp, &build_writer, true)
                    .await;
                match res {
                    Ok((writer, object_len, throttled)) => {
                        info!(
                            "read file {}, size {}, takes {:?}, retry {}",
                            &file_name,
                            object_len,
                            start_time.saturating_elapsed(),
                            retry_cnt
                        );

                        let duration = start_time.saturating_elapsed();
                        KVENGINE_DFS_THROUGHPUT
                            .s3
                            .get
                            .get(MetricsFileType::from(file_type))
                            .inc_by(object_len);
                        KVENGINE_DFS_LATENCY
                            .get
                            .get(MetricsFileType::from(file_type))
                            .observe(duration.as_secs_f64());
                        if !throttled.is_zero() {
                            KVENGINE_DFS_THROTTLED
                                .s3
                                .get
                                .observe(throttled.as_secs_f64());
                        }
                        let duration_with_retry = start_time_with_retry.saturating_elapsed();
                        KVENGINE_DFS_LATENCY_WITH_RETRY
                            .get
                            .get(MetricsFileType::from(file_type))
                            .observe(duration_with_retry.as_secs_f64());
                        KVENGINE_DFS_REQUEST_COUNTER
                            .get
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        return Ok((writer, object_len));
                    }
                    Err(err) => result = Err(err.into()),
                }
            }
            let err = result.unwrap_err();
            if let RusotoError::Service(GetObjectError::NoSuchKey(err_msg)) = &err {
                error!("file {} not exist, err msg {}", &file_name, err_msg);
                return Err(dfs::Error::NoSuchKey(format!(
                    "file {} not exist,",
                    &file_name
                )));
            }
            if self.is_err_not_found(&err) {
                error!("file {} not exist, err {}", &file_name, err.to_string());
                return Err(dfs::Error::NoSuchKey(format!(
                    "file {} not exist,",
                    &file_name
                )));
            }
            if self.is_err_retryable(&err) && self.sleep_for_retry(&mut retry_cnt, &file_name).await
            {
                KVENGINE_DFS_RETRY_COUNTER
                    .get
                    .get(MetricsFileType::from(file_type))
                    .inc();
                warn!("retry read file {}, error {:?}", &file_name, &err);
                continue;
            }
            error!("read file {}, error {:?}", &file_name, err);
            return Err(err.into());
        }
    }

    pub async fn put_object(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
    ) -> crate::dfs::Result<()> {
        self.put_object_with_options(key, data, file_name, None, None, None)
            .await
    }

    async fn put_object_with_options(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
        tagging: Option<&Tagging>,
        storage_class: Option<&str>,
        checksum: Option<PutChecksum>,
    ) -> crate::dfs::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }

        fail_point!(
            "s3fs_put_wal_chunks_error",
            key.contains("wal_chunks"),
            |_| Err(Error::Other(
                "s3fs_put_wal_chunks_error failpoint".to_string(),
            ))
        );

        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now();
        let data_len = data.len();
        // Convert before narrowing to preserve the size allowance at 4 GiB and above.
        let data_mb = u32::try_from(data_len / (1024 * 1024))
            .map_err(|_| Error::Other(format!("S3 PUT size out of range: {data_len} bytes")))?;
        // Extreme timeout settings can exceed Duration's range.
        let timeout = self
            .opts
            .write_timeout_per_mb
            .0
            .checked_mul(data_mb)
            .and_then(|allowance| self.opts.dispatch_timeout.0.checked_add(allowance))
            .ok_or_else(|| {
                Error::Other(format!(
                    "S3 PUT timeout exceeds Duration range for {data_mb} MiB"
                ))
            })?;
        let file_type = get_file_type_from_key(&key);
        loop {
            let start_time = Instant::now();
            let mut req = self.new_request("PUT", &key);
            req.add_header("Content-Length", &format!("{}", data.len()));
            if let Some(tagging) = tagging {
                self.add_tagging_headers(&mut req, tagging);
            }
            if let Some(storage_class) = storage_class.as_ref() {
                if self.is_on_aws()
                    || self.is_on_aliyun()
                    || self.is_on_tencentcloud()
                    || self.is_on_volcengine()
                {
                    self.provider.add_provider_header(
                        &mut req,
                        "x-amz-storage-class",
                        storage_class,
                    );
                } else {
                    debug!(
                        "{} ignore storage_class {} which is not supported by {}",
                        key, storage_class, self.hostname
                    );
                }
            }
            if let Some(checksum) = checksum {
                self.add_checksum_header(&mut req, checksum);
            }
            let data = data.clone();
            let stream = futures::stream::once(async move { Ok(data) });
            req.set_payload_stream(rusoto_core::ByteStream::new(stream));
            let result = self
                .dispatch_with_timeout(req, timeout, PutObjectError::from_response)
                .await;
            if result.is_ok() {
                info!(
                    "create file {}, size {}, takes {:?}, retry {}",
                    &file_name,
                    data_len,
                    start_time.saturating_elapsed(),
                    retry_cnt
                );
                KVENGINE_DFS_THROUGHPUT
                    .s3
                    .put
                    .get(MetricsFileType::from(file_type))
                    .inc_by(data_len as u64);
                KVENGINE_DFS_LATENCY
                    .put
                    .get(MetricsFileType::from(file_type))
                    .observe(start_time.saturating_elapsed().as_secs_f64());
                KVENGINE_DFS_LATENCY_WITH_RETRY
                    .put
                    .get(MetricsFileType::from(file_type))
                    .observe(start_time_with_retry.saturating_elapsed().as_secs_f64());
                KVENGINE_DFS_REQUEST_COUNTER
                    .put
                    .get(MetricsFileType::from(file_type))
                    .inc();

                return Ok(());
            }
            let err = result.unwrap_err();
            if self.is_err_retryable(&err) {
                if retry_cnt < self.opts.max_retry_count {
                    KVENGINE_DFS_RETRY_COUNTER
                        .put
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    retry_cnt += 1;
                    let retry_sleep =
                        retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                    tokio::time::sleep(retry_sleep).await;
                    warn!("retry create file {}, error {:?}", &file_name, &err);
                    continue;
                } else {
                    error!(
                        "create file {}, takes {:?}, reach max retry count {}",
                        &file_name,
                        start_time_with_retry.saturating_elapsed(),
                        self.opts.max_retry_count
                    );
                }
            }
            return Err(err.into());
        }
    }

    // Ref: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
    pub async fn delete_object(&self, key: String, file_name: String) -> crate::dfs::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }

        let mut retry_cnt = 0;
        let file_type = get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let req = self.new_request("DELETE", &key);
            let result = self.dispatch(req, DeleteObjectError::from_response).await;
            if result.is_ok() {
                info!(
                    "delete file {}, takes {:?}, retry {}",
                    &file_name,
                    start_time.saturating_elapsed(),
                    retry_cnt
                );

                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY
                    .delete
                    .get(MetricsFileType::from(file_type))
                    .observe(duration.as_secs_f64());
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY
                    .delete
                    .get(MetricsFileType::from(file_type))
                    .observe(duration_with_retry.as_secs_f64());
                KVENGINE_DFS_REQUEST_COUNTER
                    .delete
                    .get(MetricsFileType::from(file_type))
                    .inc();
                return Ok(());
            }
            let err = result.unwrap_err();
            // Rusoto leaves DELETE errors untyped. GCS reports both a missing
            // key and a missing bucket as 404, with distinct XML error codes.
            if let RusotoError::Unknown(response) = &err {
                if response.status == StatusCode::NOT_FOUND
                    && quick_xml::de::from_reader::<_, DeleteErrorBody>(response.body.as_ref())
                        .is_ok_and(|body| body.code == "NoSuchKey")
                {
                    return Err(Error::NoSuchKey(key));
                }
            }
            if self.is_err_retryable(&err) {
                if retry_cnt < self.opts.max_retry_count {
                    KVENGINE_DFS_RETRY_COUNTER
                        .delete
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    retry_cnt += 1;
                    let retry_sleep =
                        retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                    tokio::time::sleep(retry_sleep).await;
                    warn!(
                        "retry delete file {}, error {:?}, retry cnt {}, retry after {:?}",
                        &file_name, &err, retry_cnt, retry_sleep
                    );
                    continue;
                } else {
                    error!(
                        "delete file {}, takes {:?}, reach max retry count {}",
                        &file_name,
                        start_time_with_retry.saturating_elapsed(),
                        self.opts.max_retry_count
                    );
                }
            }
            return Err(err.into());
        }
    }

    /// Deletes using AWS S3's atomic ETag precondition. Custom S3-compatible
    /// endpoints are rejected because they may silently ignore `If-Match`.
    pub async fn delete_object_if_match(&self, key: String, etag: String) -> dfs::Result<bool> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        if etag.trim().is_empty() || etag.trim() == "*" {
            return Err(Error::Other(
                "conditional delete requires a specific ETag".into(),
            ));
        }
        http::HeaderValue::from_str(&etag)
            .map_err(|err| Error::Other(format!("invalid conditional-delete ETag: {err}")))?;
        let hostname = self.hostname.to_ascii_lowercase();
        if !hostname.ends_with(".amazonaws.com") && !hostname.ends_with(".amazonaws.com.cn") {
            return Err(Error::Other(
                "conditional delete is only supported for AWS S3 endpoints".into(),
            ));
        }

        // https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
        // Keep the same precondition on retries, including after an uncertain
        // response, so a replacement object cannot be deleted by a retry.
        let mut retry_count = 0;
        loop {
            let mut req = self.new_request("DELETE", &key);
            req.add_header("If-Match", &etag);
            match self.dispatch(req, DeleteObjectError::from_response).await {
                Ok(_) => return Ok(true),
                Err(RusotoError::Unknown(response))
                    if response.status == StatusCode::PRECONDITION_FAILED =>
                {
                    return Ok(false);
                }
                Err(err) if self.is_err_not_found(&err) => return Ok(true),
                Err(err)
                    if self.is_err_retryable(&err) && retry_count < self.opts.max_retry_count =>
                {
                    retry_count += 1;
                    tokio::time::sleep(retry_sleep_duration(
                        retry_count,
                        self.opts.retry_sleep_interval.0,
                    ))
                    .await;
                }
                Err(err) => return Err(err.into()),
            }
        }
    }

    /// Copy object from `source_file_id` to `target_file_id`.
    ///
    /// `source_file_id` and `target_file_id` can be the same. And it's the only
    /// way to update the object creation timestamp, which is used for
    /// expiration rules of lifecycle.
    ///
    /// `target_tags`: replace tags if some, otherwise copy from source.
    ///
    /// `target_storage_class`: copy to another storage class if some. Note that
    /// only AWS S3 / OSS / COS support storage class.
    async fn copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
        gcs: GcsCopyOpts<'_>,
    ) -> Result<(), dfs::Error> {
        let full_source_key = format!("/{}/{}", self.bucket, source_key);
        self.raw_copy_object(
            &full_source_key,
            target_key,
            target_tagging,
            target_storage_class,
            gcs,
        )
        .await
    }

    /// Copy object from `source_key` to `target_key`.
    ///
    /// "raw" means the source key is used directly as the provider's
    /// copy-source header.
    ///
    /// So this can be used to copy objects across buckets. For now copying a
    /// packed backup uses this.
    pub async fn raw_copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
        gcs: GcsCopyOpts<'_>,
    ) -> Result<(), dfs::Error> {
        self.raw_copy_object_impl(
            source_key,
            target_key,
            target_tagging,
            target_storage_class,
            gcs,
        )
        .await
    }

    /// Provider-specific headers for a copy request. Split out of the retry
    /// loop so the header set can be checked directly, without a dispatcher.
    fn add_copy_object_headers(
        &self,
        req: &mut SignedRequest,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
        gcs: GcsCopyOpts<'_>,
    ) {
        if self.is_on_gcs() {
            req.add_header("x-goog-copy-source", source_key);
            req.add_header("x-goog-metadata-directive", "REPLACE");
            // GCS carries no tags: deletion there is the Custom-Time stamp.
            if let Some(custom_time) = gcs.custom_time {
                req.add_header(GCS_CUSTOM_TIME_HEADER, custom_time);
            }
            // Pinning the source generation turns a self-copy into a rewrite,
            // which is what clears Custom-Time; see `retain_file_on_gcs`.
            if let Some(generation) = gcs.source_generation {
                req.add_header(GCS_COPY_SOURCE_GENERATION_HEADER, generation);
            }
        } else {
            req.add_header("x-amz-copy-source", source_key);
            req.add_header("x-amz-metadata-directive", "REPLACE");
            if let Some(target_tagging) = target_tagging {
                self.add_tagging_headers(req, target_tagging);
                req.add_header("x-amz-tagging-directive", "REPLACE");
            }
        }
        let Some(target_storage_class) = target_storage_class else {
            return;
        };
        if self.is_on_aws()
            || self.is_on_aliyun()
            || self.is_on_tencentcloud()
            || self.is_on_volcengine()
        {
            self.provider
                .add_provider_header(req, "x-amz-storage-class", target_storage_class);
        } else {
            debug!(
                "{} ignore target_storage_class {} which is not supported by {}",
                target_key, target_storage_class, self.hostname
            );
        }
    }

    /// `gcs` carries the GCS-only headers; see [`GcsCopyOpts`].
    async fn raw_copy_object_impl(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
        gcs: GcsCopyOpts<'_>,
    ) -> Result<(), dfs::Error> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }

        let metrics_file_type = MetricsFileType::from(get_file_type_from_key(target_key));
        let start_time_with_retry = Instant::now_coarse();
        let mut retry_cnt = 0;
        loop {
            let start_time = Instant::now_coarse();
            let mut req = self.new_request("PUT", target_key);
            self.add_copy_object_headers(
                &mut req,
                source_key,
                target_key,
                target_tagging,
                target_storage_class,
                gcs,
            );
            // Dispatch the request; on failure decide whether to retry.
            // S3 CopyObject can return HTTP 200 with an error in the XML body
            // (InternalError or SlowDown). We verify the body contains the
            // <CopyObjectResult> success marker; anything else is an error.
            // Ref: https://repost.aws/knowledge-center/s3-resolve-200-internalerror
            let body_err = match self.dispatch(req, CopyObjectError::from_response).await {
                Err(err) => {
                    // Non-retryable dispatch errors (DNS, validation, parse)
                    // fail immediately instead of burning through all retries.
                    if !self.is_err_retryable(&err) {
                        let err_msg = format!(
                            "failed to copy file {} from {}, non-retryable err {:?}",
                            target_key, source_key, err,
                        );
                        error!("{}", err_msg);
                        return Err(dfs::Error::S3(err_msg));
                    }
                    Some(format!(
                        "failed to copy file {} from {}, err {:?}",
                        target_key, source_key, err,
                    ))
                }
                Ok(mut resp) => match self
                    .read_body(&mut resp, false)
                    .await
                    .map(|b| String::from_utf8_lossy(&b).into_owned())
                {
                    Ok(body_str) if body_str.contains("<CopyObjectResult") => None,
                    Ok(body_str) => Some(format!(
                        "copy object {} from {} got 200 without CopyObjectResult: {}",
                        target_key, source_key, body_str,
                    )),
                    Err(err) => Some(format!(
                        "failed to read copy response body for {} from {}: {:?}",
                        target_key, source_key, err,
                    )),
                },
            };

            // Retry on transient errors with exponential backoff.
            if let Some(err_msg) = body_err {
                if retry_cnt < self.opts.max_retry_count {
                    KVENGINE_DFS_RETRY_COUNTER.copy.get(metrics_file_type).inc();
                    retry_cnt += 1;
                    let retry_sleep =
                        retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                    warn!(
                        "retry copy file {}, retry count {}, retry after {:?}, err: {}",
                        target_key, retry_cnt, retry_sleep, err_msg,
                    );
                    tokio::time::sleep(retry_sleep).await;
                    continue;
                }
                let err_msg = format!(
                    "failed to copy file {} from {}, reach max retry count {}, err: {}",
                    target_key, source_key, self.opts.max_retry_count, err_msg,
                );
                error!("{}", err_msg);
                return Err(dfs::Error::S3(err_msg));
            }

            let duration = start_time.saturating_elapsed();
            KVENGINE_DFS_LATENCY
                .copy
                .get(metrics_file_type)
                .observe(duration.as_secs_f64());
            let duration_with_retry = start_time_with_retry.saturating_elapsed();
            KVENGINE_DFS_LATENCY_WITH_RETRY
                .copy
                .get(metrics_file_type)
                .observe(duration_with_retry.as_secs_f64());
            KVENGINE_DFS_REQUEST_COUNTER
                .copy
                .get(metrics_file_type)
                .inc();

            info!(
                "copy object {} from {}, takes {:?}, retry {}",
                target_key, source_key, duration_with_retry, retry_cnt
            );
            if self.verifier.should_verify() {
                let size = self
                    .object_size(target_key.to_string(), target_key.to_string())
                    .await
                    .unwrap_or_default();
                if size == 0 {
                    return Err(dfs::Error::S3(format!(
                        "failed to copy object from {} to {}",
                        source_key, target_key
                    )));
                }
            }
            return Ok(());
        }
    }

    /// Undoes a logical delete, so a file the GC marked but still needs stays
    /// reachable.
    pub async fn retain_file(&self, file_key: &str) -> Result<(), dfs::Error> {
        if self.is_on_gcs() {
            return self.retain_file_on_gcs(file_key).await;
        }
        if !self.is_removed(file_key).await? {
            return Ok(());
        }
        self.copy_object(
            file_key,
            file_key,
            Some(&Tagging::default()),
            Some(self.storage_class_str(StorageClass::Default)),
            GcsCopyOpts::default(),
        )
        .await
    }

    /// Clearing the Custom-Time that marks a GCS object deleted takes a
    /// rewrite. A self-copy is an in-place metadata update, which Custom-Time
    /// survives; pinning the source generation makes the same request a
    /// rewrite, which clears it, and fails instead of clobbering the object if
    /// it changed since the generation was read.
    ///
    /// A leftover Custom-Time would keep the lifecycle rule armed on a file
    /// that is in use, and would block the next `remove`: it would have to move
    /// Custom-Time backwards, which GCS rejects outright.
    async fn retain_file_on_gcs(&self, file_key: &str) -> Result<(), dfs::Error> {
        let empty_tagging = Tagging::default();
        let default_storage_class = Some(self.storage_class_str(StorageClass::Default));
        // The head at the top of the loop also reconciles a failed attempt. A
        // rewrite whose response was lost has already retired the generation it
        // pinned, so repeating it can only fail; reading the object says whether
        // it landed, which a failure on its own does not.
        for attempt in 0..2 {
            let headers = self
                .head_object(file_key.to_string(), file_key.to_string())
                .await?;
            if !Self::has_gcs_delete_marker(&headers) {
                return Ok(());
            }
            let generation = headers
                .get(GCS_GENERATION_HEADER)
                .map(|generation| generation.trim().to_string())
                .ok_or_else(|| {
                    Error::Other(format!(
                        "GCS HEAD of {file_key} has no {GCS_GENERATION_HEADER}"
                    ))
                })?;
            match self
                .copy_object(
                    file_key,
                    file_key,
                    Some(&empty_tagging),
                    default_storage_class,
                    GcsCopyOpts {
                        source_generation: Some(&generation),
                        ..GcsCopyOpts::default()
                    },
                )
                .await
            {
                Ok(()) => return Ok(()),
                // One more pass, so the head above can tell a lost response from
                // a rewrite that never happened. Beyond that the object is being
                // written by someone else and this is not the place to wait it
                // out: the next GC round starts over.
                Err(err) if attempt == 1 => return Err(err),
                Err(err) => warn!("retry retain {}: {:?}", file_key, err),
            }
        }
        Ok(())
    }

    /// Whether these response headers carry the GCS delete marker.
    ///
    /// The marker is the Custom-Time stamp. The `deleted` metadata is read as
    /// well because objects marked by an earlier version still carry it and
    /// nothing rewrites them until they are retained or reclaimed; reading both
    /// is what lets writers stop setting it without a flag day.
    fn has_gcs_delete_marker(headers: &http::HeaderMap<String>) -> bool {
        headers.contains_key(GCS_CUSTOM_TIME_HEADER)
            || headers
                .get(GCS_DELETED_METADATA_HEADER)
                .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
    }

    /// Choose proper storage class for removed files.
    fn choose_storage_class_for_removed_files(&self, file_len: Option<u64>) -> &'static str {
        // If removed_files_to_ia is disabled, keep the current storage class (use
        // default).
        if !self.removed_files_to_ia.load(Ordering::Relaxed) {
            return STORAGE_CLASS_DEFAULT;
        }
        // STORAGE_CLASS_STANDARD_IA is more cost efficient than STORAGE_CLASS_STANDARD
        // for NOT small files.
        if file_len.is_some() && file_len.unwrap() > SMALL_FILE_THRESHOLD_BYTES {
            self.storage_class_str(StorageClass::InfrequentAccess)
        } else {
            self.storage_class_str(StorageClass::Default)
        }
    }

    pub async fn begin_upload(
        &self,
        key: &str,
        storage_class: Option<&str>,
        checksum_algorithm: Option<&str>,
    ) -> Result<String, dfs::Error> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let full_key = format!("{}/{}", self.prefix, key);
        let mut retry_cnt = 0;
        let metrics_file_type = MetricsFileType::from(get_file_type_from_key(&full_key));
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let mut req = self.new_request("POST", &full_key);
            req.params.put_key("uploads");
            if let Some(storage_class) = storage_class {
                if self.is_on_aws()
                    || self.is_on_aliyun()
                    || self.is_on_tencentcloud()
                    || self.is_on_volcengine()
                {
                    self.provider.add_provider_header(
                        &mut req,
                        "x-amz-storage-class",
                        storage_class,
                    );
                } else {
                    debug!(
                        "{} ignore storage_class {} which is not supported by {}",
                        key, storage_class, self.hostname
                    );
                }
            }
            if let Some(checksum_algorithm) = checksum_algorithm {
                if self.is_on_aws() {
                    req.add_header(S3_CHECKSUM_ALGORITHM_HEADER, checksum_algorithm);
                } else {
                    debug!(
                        "{} ignore x-amz-checksum-algorithm which is not supported by {}",
                        key, self.hostname
                    );
                }
            }
            match self.dispatch_begin_upload_request(req).await {
                Ok(upload_id) => {
                    KVENGINE_DFS_LATENCY
                        .begin_multipart_upload
                        .get(metrics_file_type)
                        .observe(start_time.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .begin_multipart_upload
                        .get(metrics_file_type)
                        .observe(start_time_with_retry.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .begin_multipart_upload
                        .get(metrics_file_type)
                        .inc();
                    return Ok(upload_id);
                }
                Err(err) => {
                    if self.is_multipart_upload_err_retryable(&err)
                        && retry_cnt < self.opts.max_retry_count
                    {
                        KVENGINE_DFS_RETRY_COUNTER
                            .begin_multipart_upload
                            .get(metrics_file_type)
                            .inc();
                        retry_cnt += 1;
                        let retry_sleep =
                            retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                        warn!(
                            "retry begin multipart upload file {}, retry count {}, retry after {:?}, err {:?}",
                            key, retry_cnt, retry_sleep, err,
                        );
                        tokio::time::sleep(retry_sleep).await;
                        continue;
                    }
                    return Err(Error::S3(format!(
                        "Begin multipart upload for file {} failed {:?}",
                        key, err
                    )));
                }
            };
        }
    }

    async fn dispatch_begin_upload_request(
        &self,
        req: SignedRequest,
    ) -> Result<String, RusotoError<CreateMultipartUploadError>> {
        let mut resp = self
            .dispatch(req, CreateMultipartUploadError::from_response)
            .await?;
        let body_res = self.read_body(&mut resp, false).await?;
        let body_str = body_res
            .to_str()
            .map_err(|e| RusotoError::ParseError(format!("body to_str {}", e)))?;
        let res: InitiateMultipartUploadResult = quick_xml::de::from_str(body_str)
            .map_err(|e| RusotoError::ParseError(format!("parse body {}", e)))?;
        Ok(res.upload_id)
    }

    pub async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u64,
        data: Bytes,
        checksum: Option<PutChecksum>,
    ) -> Result<String, dfs::Error> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let full_key = format!("{}/{}", self.prefix, key);
        let mut retry_cnt = 0;
        let data_len = data.len();
        let metrics_file_type = MetricsFileType::from(get_file_type_from_key(&full_key));
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let mut req = self.new_request("PUT", &full_key);
            req.add_param("uploadId", upload_id);
            req.add_param("partNumber", &part_number.to_string());
            req.add_header("Content-Length", &format!("{}", data.len()));
            if let Some(checksum) = checksum {
                self.add_checksum_header(&mut req, checksum);
            }
            let data = data.clone();
            let stream = futures::stream::once(async move { Ok(data) });
            req.set_payload_stream(rusoto_core::ByteStream::new(stream));
            match self.dispatch_upload_part_request(req).await {
                Ok(e_tag) => {
                    KVENGINE_DFS_THROUGHPUT
                        .s3
                        .upload_part
                        .get(metrics_file_type)
                        .inc_by(data_len as u64);
                    KVENGINE_DFS_LATENCY
                        .upload_part
                        .get(metrics_file_type)
                        .observe(start_time.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .upload_part
                        .get(metrics_file_type)
                        .observe(start_time_with_retry.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .upload_part
                        .get(metrics_file_type)
                        .inc();
                    return Ok(e_tag);
                }
                Err(err) => {
                    if self.is_multipart_upload_err_retryable(&err)
                        && retry_cnt < self.opts.max_retry_count
                    {
                        KVENGINE_DFS_RETRY_COUNTER
                            .upload_part
                            .get(metrics_file_type)
                            .inc();
                        retry_cnt += 1;
                        let retry_sleep =
                            retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                        warn!(
                            "retry upload part {} for file {}, retry count {}, retry after {:?}, err {:?}",
                            part_number, key, retry_cnt, retry_sleep, err,
                        );
                        tokio::time::sleep(retry_sleep).await;
                        continue;
                    }
                    return Err(Error::S3(format!(
                        "Upload part {} for file {} failed {:?}",
                        part_number, key, err
                    )));
                }
            };
        }
    }

    async fn dispatch_upload_part_request(
        &self,
        req: SignedRequest,
    ) -> Result<String, RusotoError<UploadPartError>> {
        let resp = self.dispatch(req, UploadPartError::from_response).await?;
        if let Some(e_tag) = resp.headers.get("ETag") {
            return Ok(e_tag.to_string());
        }
        Err(RusotoError::ParseError(
            "Upload part missing ETag in response".to_string(),
        ))
    }

    pub async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<MultipartUploadPart>,
    ) -> Result<(), dfs::Error> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let full_key = format!("{}/{}", self.prefix, key);
        let mut retry_cnt = 0;
        let metrics_file_type = MetricsFileType::from(get_file_type_from_key(&full_key));
        let complete_multipart_upload = CompleteMultipartUpload {
            parts: parts
                .into_iter()
                .map(|part| CompletedPart {
                    part_number: part.part_number,
                    e_tag: part.e_tag,
                    checksum_crc32: part.checksum_crc32.map(encode_checksum_crc32),
                })
                .collect(),
        };
        let body = complete_multipart_upload.to_xml();
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let mut req = self.new_request("POST", &full_key);
            req.add_param("uploadId", upload_id);
            req.add_header("Content-Length", &format!("{}", body.len()));
            req.set_payload(Some(body.clone().into_bytes()));
            match self.dispatch_complete_multipart_upload_request(req).await {
                Ok(_) => {
                    KVENGINE_DFS_LATENCY
                        .complete_multipart_upload
                        .get(metrics_file_type)
                        .observe(start_time.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .complete_multipart_upload
                        .get(metrics_file_type)
                        .observe(start_time_with_retry.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .complete_multipart_upload
                        .get(metrics_file_type)
                        .inc();
                    return Ok(());
                }
                Err(err) => {
                    if self.is_complete_multipart_upload_err_retryable(&err)
                        && retry_cnt < self.opts.max_retry_count
                    {
                        KVENGINE_DFS_RETRY_COUNTER
                            .complete_multipart_upload
                            .get(metrics_file_type)
                            .inc();
                        retry_cnt += 1;
                        let retry_sleep =
                            retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                        warn!(
                            "retry complete multipart upload for file {}, retry count {}, retry after {:?}, err {:?}",
                            key, retry_cnt, retry_sleep, err,
                        );
                        tokio::time::sleep(retry_sleep).await;
                        continue;
                    }
                    return Err(Error::S3(format!(
                        "Complete multipart upload for file {} failed {:?}",
                        key, err
                    )));
                }
            };
        }
    }

    async fn dispatch_complete_multipart_upload_request(
        &self,
        req: SignedRequest,
    ) -> Result<(), CompleteMultipartUploadResponseError> {
        let mut resp = self
            .dispatch(req, CompleteMultipartUploadError::from_response)
            .await
            .map_err(CompleteMultipartUploadResponseError::Request)?;
        let body_res = self.read_body(&mut resp, false).await?;
        let body_str = body_res
            .to_str()
            .map_err(|e| CompleteMultipartUploadResponseError::UnexpectedBody(format!(
                "complete multipart upload got 200 without CompleteMultipartUploadResult, invalid UTF-8 body: {}",
                e
            )))?;
        quick_xml::de::from_str::<CompleteMultipartUploadResult>(body_str)
            .map(|_| ())
            .map_err(|err| CompleteMultipartUploadResponseError::UnexpectedBody(format!(
                "complete multipart upload got 200 without CompleteMultipartUploadResult: {}, body: {}",
                err, body_str
            )))
    }

    fn is_complete_multipart_upload_err_retryable(
        &self,
        err: &CompleteMultipartUploadResponseError,
    ) -> bool {
        match err {
            CompleteMultipartUploadResponseError::Request(err) => {
                self.is_multipart_upload_err_retryable(err)
            }
            CompleteMultipartUploadResponseError::UnexpectedBody(_) => true,
        }
    }

    pub async fn abort_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
    ) -> Result<(), dfs::Error> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let full_key = format!("{}/{}", self.prefix, key);
        let mut retry_cnt = 0;
        let metrics_file_type = MetricsFileType::from(get_file_type_from_key(&full_key));
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let mut req = self.new_request("DELETE", &full_key);
            req.add_param("uploadId", upload_id);
            match self
                .dispatch(req, AbortMultipartUploadError::from_response)
                .await
            {
                Ok(_) => {
                    KVENGINE_DFS_LATENCY
                        .abort_multipart_upload
                        .get(metrics_file_type)
                        .observe(start_time.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .abort_multipart_upload
                        .get(metrics_file_type)
                        .observe(start_time_with_retry.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .abort_multipart_upload
                        .get(metrics_file_type)
                        .inc();
                    return Ok(());
                }
                Err(err) => {
                    if self.is_multipart_upload_err_retryable(&err)
                        && retry_cnt < self.opts.max_retry_count
                    {
                        KVENGINE_DFS_RETRY_COUNTER
                            .abort_multipart_upload
                            .get(metrics_file_type)
                            .inc();
                        retry_cnt += 1;
                        let retry_sleep =
                            retry_sleep_duration(retry_cnt, self.opts.retry_sleep_interval.0);
                        warn!(
                            "retry abort multipart upload for file {}, retry count {}, retry after {:?}, err {:?}",
                            key, retry_cnt, retry_sleep, err,
                        );
                        tokio::time::sleep(retry_sleep).await;
                        continue;
                    }
                    return Err(Error::S3(format!(
                        "Abort multipart upload for file {} failed {:?}",
                        key, err
                    )));
                }
            };
        }
    }
}

enum CompleteMultipartUploadResponseError {
    Request(RusotoError<CompleteMultipartUploadError>),
    UnexpectedBody(String),
}

impl Debug for CompleteMultipartUploadResponseError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Request(err) => f.debug_tuple("Request").field(err).finish(),
            Self::UnexpectedBody(msg) => f.debug_tuple("UnexpectedBody").field(msg).finish(),
        }
    }
}

impl From<HttpDispatchError> for CompleteMultipartUploadResponseError {
    fn from(err: HttpDispatchError) -> Self {
        Self::Request(RusotoError::HttpDispatch(err))
    }
}

impl Drop for S3FsCore {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            std::thread::spawn(|| drop(runtime));
        }
    }
}

impl ObjectStorage for S3Fs {
    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> Result<(), String> {
        let put_object = |key: String, data: Bytes| {
            let full_key = format!("{}/{}", self.prefix, key);
            let fs = self.clone();
            let checksum = self.put_checksum(&data);
            let storage_class_default = self.storage_class_str(StorageClass::Default);
            async move {
                fs.put_object_with_options(
                    full_key,
                    data,
                    key.clone(),
                    None,
                    Some(storage_class_default),
                    checksum,
                )
                .await
                .map_err(|err| format!("put {} failed {:?}", &key, err))
            }
        };

        let runtime = self.get_runtime();
        let len = objects.len();

        if len == 1 {
            let (key, data) = objects.into_iter().next().unwrap();
            return runtime.block_on(put_object(key, data));
        }

        let mut handles = Vec::with_capacity(len);
        for (key, data) in objects {
            handles.push(runtime.spawn(put_object(key, data)));
        }

        let errs: Vec<_> = runtime
            .block_on(futures::future::join_all(handles))
            .into_iter()
            .filter_map(|r| r.unwrap().err())
            .collect();
        if !errs.is_empty() {
            return Err(format!("{:?}", errs));
        }
        Ok(())
    }

    fn get_objects(
        &self,
        keys: Vec<(String, GetObjectOptions)>,
        cache: Option<&ObjectCacheWithHook>,
    ) -> Result<Vec<(String, Bytes)>, String> {
        let get_object =
            |key: String, opts: GetObjectOptions, cache: Option<&ObjectCacheWithHook>| {
                let full_key = format!("{}/{}", self.prefix, key);
                let fs = self.clone();
                let cache = cache.cloned();
                async move {
                    match fs
                        .get_object_with_cache(full_key, key.clone(), opts, cache.as_ref())
                        .await
                    {
                        Ok(data) => Ok((key, data)),
                        Err(err) => Err(format!("get {} failed {:?}", &key, err)),
                    }
                }
            };

        let runtime = self.get_runtime();
        if keys.len() == 1 {
            let mut keys = keys;
            let (key, opts) = keys.pop().unwrap();
            let res = runtime.block_on(get_object(key, opts, cache))?;
            return Ok(vec![res]);
        }

        let mut join_set = tokio::task::JoinSet::new();
        for (key, opts) in keys {
            join_set.spawn_on(get_object(key, opts, cache), runtime.handle());
        }

        runtime.block_on(async move {
            let mut objects: Vec<(String, Bytes)> = vec![];
            while let Some(res) = join_set.join_next().await {
                let res = box_join_err!(res).map_err(|e: BoxError| e.to_string())??;
                objects.push(res);
            }
            Ok(objects)
        })
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, Option<String>), String> {
        let runtime = self.get_runtime();
        runtime
            .block_on(self.list(start_after, prefix, max_keys))
            .map(|v| (v.0, v.2))
            .map_err(|err| format!("list failed {:?}", err))
    }
}

#[async_trait]
impl Dfs for S3Fs {
    async fn exists(&self, file_id: u64, opts: Options) -> crate::dfs::Result<bool> {
        let file_key = self.file_key(file_id, opts.file_type);
        let file_name = format!("{}.{}", file_id, opts.file_type.suffix());
        self.exist(file_key, file_name).await
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> crate::dfs::Result<Bytes> {
        let filename = if let Some(end_off) = opts.end_off {
            format!("{}-{}-{}.seg", file_id, opts.start_off, end_off)
        } else {
            format!("{}.{}", file_id, opts.file_type.suffix())
        };
        self.get_object(
            self.file_key(file_id, opts.file_type),
            filename,
            GetObjectOptions {
                start_off: Some(opts.start_off),
                end_off: opts.end_off,
            },
        )
        .await
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> crate::dfs::Result<()> {
        // Calculate checksum for the file. This can be used to ensure the data
        // integrity when saving to dfs (s3 only) and verify the data integrity when
        // getting objects from dfs.
        let checksum = self.put_checksum(&data);
        self.put_object_with_options(
            self.file_key(file_id, opts.file_type),
            data,
            format!("{}.{}", file_id, opts.file_type.suffix()),
            None,
            Some(self.storage_class_str(StorageClass::Default)),
            checksum,
        )
        .await
    }

    /// Marks the file unused so the store can reclaim it later: a
    /// `deleted=true` tag everywhere except GCS, which has no tags and takes
    /// the custom-time stamp instead. See `DfsGc`.
    async fn mark_removed(
        &self,
        file_id: u64,
        file_len: Option<u64>,
        opts: Options,
    ) -> crate::dfs::Result<()> {
        // Only AWS / OSS / COS / TOS supports storage class.
        let target_storage_class = if self.is_on_aws()
            || self.is_on_aliyun()
            || self.is_on_tencentcloud()
            || self.is_on_volcengine()
        {
            let new_storage_class = self.choose_storage_class_for_removed_files(file_len);
            (new_storage_class != self.storage_class_str(StorageClass::Default))
                .then_some(new_storage_class)
        } else {
            None
        };
        let target_tagging = Tagging::new_single_deleted();
        let file_key = self.file_key(file_id, opts.file_type);
        // On GCS this stamp is the whole marker: it is what the lifecycle rule
        // matches, and what is read back to tell a deleted object from a live
        // one.
        let custom_time = self.is_on_gcs().then(gcs_custom_time_now);
        let gcs = GcsCopyOpts {
            custom_time: custom_time.as_deref(),
            ..GcsCopyOpts::default()
        };
        self.copy_object(
            &file_key,
            &file_key,
            Some(&target_tagging),
            target_storage_class,
            gcs,
        )
        .await
    }

    /// Permanently remove the file on S3.
    /// This method should be used by `DfsGc` ONLY to meet GC rules.
    async fn permanently_remove(&self, file_id: u64, opts: Options) -> crate::dfs::Result<()> {
        if self.is_on_aws()
            || self.is_on_aliyun()
            || self.is_on_tencentcloud()
            || self.is_on_volcengine()
            || self.is_on_gcs()
        {
            return Err(Error::Other(format!(
                "{} permanently_remove is forbidden on AWS / alibaba cloud / tencent cloud / volcengine / GCS",
                file_id
            )));
        }

        self.delete_object(self.file_key(file_id, opts.file_type), file_id.to_string())
            .await
    }

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> crate::dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        self.core.list(start_after, prefix, max_keys).await
    }

    async fn get_object(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
    ) -> crate::dfs::Result<Bytes> {
        self.core.get_object(key, file_name, opts).await
    }

    async fn get_object_to_path(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        path: &Path,
    ) -> crate::dfs::Result<u64> {
        let path = path.to_path_buf();
        let build_writer = move || -> std::io::Result<_> {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .read(true)
                .truncate(true)
                .open(&path)?;
            Ok(std::io::BufWriter::new(file))
        };
        let (mut writer, len) = self
            .get_object_to_writer(key, file_name, opts, build_writer)
            .await?;
        writer.flush()?;
        Ok(len)
    }

    async fn put_object(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
    ) -> crate::dfs::Result<()> {
        self.core.put_object(key, data, file_name).await
    }

    async fn put_object_with_storage_class(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
        storage_class: StorageClass,
    ) -> crate::dfs::Result<()> {
        let storage_class = Some(self.storage_class_str(storage_class));
        self.put_object_with_options(key, data, file_name, None, storage_class, None)
            .await
    }

    async fn exist(&self, key: String, file_name: String) -> crate::dfs::Result<bool> {
        self.core.exist(key, file_name).await
    }

    async fn retain_file(&self, file_key: &str) -> crate::dfs::Result<()> {
        self.core.retain_file(file_key).await
    }

    async fn delete_object(&self, key: String, file_name: String) -> crate::dfs::Result<()> {
        self.core.delete_object(key, file_name).await
    }

    async fn delete_object_if_match(&self, key: String, etag: String) -> dfs::Result<bool> {
        self.core.delete_object_if_match(key, etag).await
    }

    async fn object_size(&self, key: String, file_name: String) -> crate::dfs::Result<u64> {
        self.core.object_size(key, file_name).await
    }

    async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> crate::dfs::Result<Vec<String>> {
        self.core.list_folders(prefix, delimiter).await
    }

    async fn is_removed(&self, file_key: &str) -> crate::dfs::Result<bool> {
        self.core.is_removed(file_key).await
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
        ObjectStorage::list_objects(self, start_after, prefix, max_keys)
    }

    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        ObjectStorage::put_objects(self, objects)
    }

    async fn begin_upload(&self, key: &str) -> std::result::Result<String, String> {
        let storage_class_default = self.storage_class_str(StorageClass::Default);
        let checksum_algorithm = if self.is_on_aws() {
            Some(S3_CHECKSUM_ALGORITHM_CRC32)
        } else {
            None
        };
        self.core
            .begin_upload(key, Some(storage_class_default), checksum_algorithm)
            .await
            .map_err(|err| format!("begin upload failed {:?}", err))
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u64,
        data: Bytes,
    ) -> std::result::Result<MultipartUploadPart, String> {
        let checksum = self.put_checksum(&data);
        let e_tag = self
            .core
            .upload_part(key, upload_id, part_number, data, checksum)
            .await
            .map_err(|err| {
                format!(
                    "upload part key:{} num: {} failed {:?}",
                    key, part_number, err
                )
            })?;
        Ok(MultipartUploadPart {
            part_number,
            e_tag,
            // Only AWS repeats the checksum in the completion XML. GCS verified
            // each part as it was uploaded and its XML API has no such element.
            checksum_crc32: match checksum {
                Some(PutChecksum::Crc32(value)) => Some(value),
                _ => None,
            },
        })
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<MultipartUploadPart>,
    ) -> std::result::Result<(), String> {
        self.core
            .complete_multipart_upload(key, upload_id, parts)
            .await
            .map_err(|err| format!("complete upload key:{} failed {:?}", key, err))
    }

    async fn abort_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
    ) -> std::result::Result<(), String> {
        self.core
            .abort_multipart_upload(key, upload_id)
            .await
            .map_err(|err| format!("abort upload key:{} failed {:?}", key, err))
    }

    async fn raw_copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
    ) -> crate::dfs::Result<()> {
        self.raw_copy_object_impl(
            source_key,
            target_key,
            target_tagging,
            target_storage_class,
            GcsCopyOpts::default(),
        )
        .await
    }

    fn get_runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap()
    }

    fn get_prefix(&self) -> String {
        self.prefix.clone()
    }

    fn copy_source_is_local(&self) -> bool {
        true
    }

    fn get_storage_name(&self) -> String {
        self.get_bucket()
    }

    async fn size(&self, file_id: u64, opts: Options) -> crate::dfs::Result<u64> {
        // Use HEAD to check and get size from Content-Length where possible
        let key = self.file_key(file_id, opts.file_type);
        let name = format!("{}.{}", file_id, opts.file_type.suffix());
        let mut retry_cnt = 0;
        let file_type = get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let req = self.new_request("HEAD", &key);
            let result = self.dispatch(req, HeadObjectError::from_response).await;
            match result {
                Ok(resp) => {
                    // Try to parse Content-Length
                    let len = match resp
                        .headers
                        .get("Content-Length")
                        .and_then(|v| v.parse::<u64>().ok())
                    {
                        Some(len) => len,
                        None => {
                            error!(
                                "missing or invalid Content-Length header for file {}",
                                &name
                            );
                            return Err(dfs::Error::Other(format!(
                                "missing or invalid Content-Length header for file {}",
                                &name
                            )));
                        }
                    };
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .head
                        .get(MetricsFileType::from(file_type))
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .head
                        .get(MetricsFileType::from(file_type))
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .head
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    return Ok(len);
                }
                Err(err) => {
                    if let RusotoError::Service(HeadObjectError::NoSuchKey(err_msg)) = &err {
                        error!("file {} not exist, err msg {}", &name, err_msg);
                        return Err(dfs::Error::NoSuchKey(format!("file {} not exist,", &name)));
                    }
                    if self.is_err_not_found(&err) {
                        error!("file {} not exist, err {}", &name, err.to_string());
                        return Err(dfs::Error::NoSuchKey(format!("file {} not exist,", &name)));
                    }
                    if self.is_err_retryable(&err)
                        && self.sleep_for_retry(&mut retry_cnt, &name).await
                    {
                        KVENGINE_DFS_RETRY_COUNTER
                            .head
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        warn!("retry head file {}, error {:?}", &name, &err);
                        continue;
                    }
                    return Err(err.into());
                }
            }
        }
    }
}

#[derive(Deserialize)]
struct DeleteErrorBody {
    #[serde(rename = "Code")]
    code: String,
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ListObjects {
    #[serde(default)]
    pub common_prefixes: Vec<CommonPrefix>,
    #[serde(default)]
    pub contents: Vec<ListObjectContent>,
    // A missing completion flag must not make an incomplete response look like
    // a successful empty inventory to DFS garbage collection.
    pub is_truncated: bool,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct CommonPrefix {
    pub prefix: String,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct Tagging {
    tag_set: TagSet,
}

impl Tagging {
    fn new_single_deleted() -> Tagging {
        Self {
            tag_set: TagSet {
                tag: vec![Tag::new_deleted()],
            },
        }
    }

    pub fn add_tag(&mut self, key: String, value: String) {
        self.tag_set.tag.push(Tag { key, value });
    }

    fn has_deleted_tag(&self) -> bool {
        self.tag_set.tag.iter().any(|tag| tag.is_deleted())
    }

    pub fn to_xml(&self) -> String {
        quick_xml::se::to_string(&self).unwrap()
    }

    pub fn to_url_encoded(&self) -> String {
        let mut se = url::form_urlencoded::Serializer::new(String::new());
        for tag in &self.tag_set.tag {
            se.append_pair(&tag.key, &tag.value);
        }
        se.finish()
    }

    pub fn from_url_encoded(query: &str) -> Tagging {
        let mut tagging = Self::default();
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            tagging.tag_set.tag.push(Tag {
                key: key.into_owned(),
                value: value.into_owned(),
            });
        }
        tagging
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
struct TagSet {
    tag: Vec<Tag>,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
struct Tag {
    key: String,
    value: String,
}

impl Tag {
    fn new_deleted() -> Self {
        Self {
            key: "deleted".to_string(),
            value: "true".to_string(),
        }
    }

    fn is_deleted(&self) -> bool {
        self.key == "deleted" && self.value == "true"
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
struct InitiateMultipartUploadResult {
    bucket: String,
    key: String,
    upload_id: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
struct CompleteMultipartUploadResult {
    location: String,
    bucket: String,
    key: String,
    #[serde(rename = "ETag")]
    e_tag: String,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
struct CompleteMultipartUpload {
    #[serde(rename = "Part")]
    parts: Vec<CompletedPart>,
}

impl CompleteMultipartUpload {
    fn to_xml(&self) -> String {
        quick_xml::se::to_string(self).unwrap()
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
struct CompletedPart {
    part_number: u64,
    #[serde(rename = "ETag")]
    e_tag: String,
    #[serde(rename = "ChecksumCRC32", skip_serializing_if = "Option::is_none")]
    checksum_crc32: Option<String>,
}

struct Response {
    resp: HttpResponse,
}

impl Deref for Response {
    type Target = HttpResponse;

    fn deref(&self) -> &Self::Target {
        &self.resp
    }
}

impl DerefMut for Response {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.resp
    }
}

impl Debug for Response {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.resp.status)
    }
}

pub struct OperationVerifier {
    counter: AtomicUsize,
    limit: usize,
}

impl OperationVerifier {
    pub fn new(limit: usize) -> Self {
        Self {
            counter: AtomicUsize::new(0),
            limit,
        }
    }

    pub fn should_verify(&self) -> bool {
        if self.counter.load(Ordering::Relaxed) > self.limit {
            return false;
        }
        let count = self.counter.fetch_add(1, Ordering::Relaxed);
        count <= self.limit
    }
}

#[cfg(any(test, feature = "testexport"))]
pub mod test_util {
    use std::sync::{Arc, Mutex};

    use rusoto_core::signature::SignedRequest;
    use rusoto_mock::{MockCredentialsProvider, MockRequestDispatcher};

    use crate::dfs::{S3Fs, s3::ConnOptions};

    struct State {
        created: bool,
        file_data: Vec<u8>,
    }

    #[derive(Clone)]
    struct S3TestDispatcher {
        state: Arc<Mutex<State>>,
    }

    impl rusoto_core::request::DispatchSignedRequest for S3TestDispatcher {
        fn dispatch(
            &self,
            request: SignedRequest,
            _timeout: Option<std::time::Duration>,
        ) -> rusoto_core::request::DispatchSignedRequestFuture {
            let method = request.method.clone();
            let state = self.state.clone();
            Box::pin(async move {
                match method.as_str() {
                    "HEAD" => {
                        let (created, file_len) = {
                            let state = state.lock().unwrap();
                            (state.created, state.file_data.len())
                        };
                        if created {
                            MockRequestDispatcher::with_status(200)
                                .with_header("Content-Length", &file_len.to_string())
                                .dispatch(request, _timeout)
                                .await
                        } else {
                            MockRequestDispatcher::with_status(404)
                                .dispatch(request, _timeout)
                                .await
                        }
                    }
                    "PUT" => {
                        {
                            let mut state = state.lock().unwrap();
                            state.created = true;
                        }
                        let is_copy = request.headers.contains_key("x-amz-copy-source");
                        let mock = MockRequestDispatcher::with_status(200);
                        if is_copy {
                            mock.with_body(
                                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                                 <CopyObjectResult>\
                                 <ETag>\"mock-etag\"</ETag>\
                                 <LastModified>2025-01-01T00:00:00.000Z</LastModified>\
                                 </CopyObjectResult>",
                            )
                            .dispatch(request, _timeout)
                            .await
                        } else {
                            mock.dispatch(request, _timeout).await
                        }
                    }
                    "GET" => {
                        let (created, file_data) = {
                            let state = state.lock().unwrap();
                            (state.created, state.file_data.clone())
                        };
                        if created {
                            MockRequestDispatcher::with_status(200)
                                .with_body(std::str::from_utf8(&file_data).unwrap())
                                .dispatch(request, _timeout)
                                .await
                        } else {
                            MockRequestDispatcher::with_status(404)
                                .dispatch(request, _timeout)
                                .await
                        }
                    }
                    _ => {
                        MockRequestDispatcher::with_status(200)
                            .dispatch(request, _timeout)
                            .await
                    }
                }
            })
        }
    }

    /// Creates a test S3Fs where CopyObject (PUT with x-amz-copy-source)
    /// returns HTTP 200 with the given XML body. This simulates the S3
    /// "200-with-Error" behavior for CopyObject operations.
    pub fn new_test_s3fs_copy_error(error_body: &str) -> S3Fs {
        let error_body = error_body.to_string();
        let dispatcher = CopyErrorDispatcher {
            error_body: Arc::new(error_body),
        };
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        // Use a small retry count to keep the test fast (~3s instead of ~511s).
        let opts = ConnOptions {
            max_retry_count: 2,
            ..Default::default()
        };
        S3Fs::new_for_test_with_opts(s3c, "shard-db".into(), "prefix".into(), opts)
    }

    /// Creates a test S3Fs where CompleteMultipartUpload returns HTTP 200 with
    /// the given XML body.
    pub fn new_test_s3fs_complete_multipart_error(error_body: &str) -> S3Fs {
        let dispatcher = CompleteMultipartErrorDispatcher {
            error_body: Arc::new(error_body.to_owned()),
        };
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        let opts = ConnOptions {
            max_retry_count: 0,
            ..Default::default()
        };
        S3Fs::new_for_test_with_opts(s3c, "shard-db".into(), "prefix".into(), opts)
    }

    #[derive(Clone)]
    struct CopyErrorDispatcher {
        error_body: Arc<String>,
    }

    impl rusoto_core::request::DispatchSignedRequest for CopyErrorDispatcher {
        fn dispatch(
            &self,
            request: SignedRequest,
            _timeout: Option<std::time::Duration>,
        ) -> rusoto_core::request::DispatchSignedRequestFuture {
            let is_copy = request.headers.contains_key("x-amz-copy-source");
            let error_body = self.error_body.clone();
            Box::pin(async move {
                if is_copy {
                    // Simulate S3 CopyObject 200-with-Error
                    MockRequestDispatcher::with_status(200)
                        .with_body(&error_body)
                        .dispatch(request, _timeout)
                        .await
                } else {
                    MockRequestDispatcher::with_status(200)
                        .dispatch(request, _timeout)
                        .await
                }
            })
        }
    }

    #[derive(Clone)]
    struct CompleteMultipartErrorDispatcher {
        error_body: Arc<String>,
    }

    impl rusoto_core::request::DispatchSignedRequest for CompleteMultipartErrorDispatcher {
        fn dispatch(
            &self,
            request: SignedRequest,
            _timeout: Option<std::time::Duration>,
        ) -> rusoto_core::request::DispatchSignedRequestFuture {
            let error_body = self.error_body.clone();
            Box::pin(async move {
                MockRequestDispatcher::with_status(200)
                    .with_body(&error_body)
                    .dispatch(request, _timeout)
                    .await
            })
        }
    }

    pub fn new_test_s3fs(file_data: &[u8]) -> S3Fs {
        let state = Arc::new(Mutex::new(State {
            created: false,
            file_data: file_data.to_vec(),
        }));
        let dispatcher = S3TestDispatcher { state };
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        S3Fs::new_for_test(s3c, "shard-db".into(), "prefix".into())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        io::Write,
        time::{SystemTime, UNIX_EPOCH},
    };

    use bytes::Buf;
    use rusoto_mock::{MockCredentialsProvider, MockRequestDispatcher};
    use tikv_util::config::ReadableDuration;

    use super::*;
    use crate::{
        dfs::{FileType, test_util::new_test_s3fs},
        table::{
            file::{File, LocalFile},
            sstable::new_filename,
        },
    };

    #[test]
    fn test_conditional_delete_sends_etag_and_preserves_precondition_failure() {
        for (status, expected) in [
            (204, Some(true)),
            (404, Some(true)),
            (412, Some(false)),
            (403, None),
        ] {
            let requests = Arc::new(AtomicUsize::new(0));
            let seen = requests.clone();
            let dispatcher =
                MockRequestDispatcher::with_status(status).with_request_checker(move |request| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(request.method, "DELETE");
                    assert_eq!(request.path, "/prefix/00/0000000000000001.sst");
                    assert_eq!(
                        request.headers.get("if-match").unwrap(),
                        &vec![b"\"observed-etag\"".to_vec()]
                    );
                });
            let core = S3FsCore::new_with_s3_client(
                rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher),
                "https://s3.us-west-2.amazonaws.com".into(),
                "us-west-2".into(),
                "bucket".into(),
                "prefix".into(),
                ConnOptions::default(),
                false,
            );
            let result = core
                .runtime
                .as_ref()
                .unwrap()
                .block_on(core.delete_object_if_match(
                    "prefix/00/0000000000000001.sst".into(),
                    "\"observed-etag\"".into(),
                ));
            match expected {
                Some(expected) => assert_eq!(result.unwrap(), expected),
                None => {
                    result.unwrap_err();
                }
            }
            assert_eq!(requests.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn test_conditional_delete_rejects_unsafe_requests_before_dispatch() {
        for (read_only, endpoint, etag) in [
            (true, "https://s3.us-west-2.amazonaws.com", "\"etag\""),
            (false, "https://s3.us-west-2.amazonaws.com", ""),
            (false, "https://s3.us-west-2.amazonaws.com", "*"),
            (false, "https://s3.us-west-2.amazonaws.com", "etag\r\n"),
            (false, "http://127.0.0.1:9000", "\"etag\""),
            (false, "https://amazonaws.com.example.org", "\"etag\""),
        ] {
            let dispatcher = MockRequestDispatcher::with_status(204)
                .with_request_checker(|_| panic!("unsafe conditional delete was dispatched"));
            let core = S3FsCore::new_with_s3_client(
                rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher),
                endpoint.into(),
                "us-west-2".into(),
                "bucket".into(),
                "prefix".into(),
                ConnOptions::default(),
                read_only,
            );
            let result = core
                .runtime
                .as_ref()
                .unwrap()
                .block_on(core.delete_object_if_match("prefix/file".into(), etag.into()));
            if read_only {
                assert!(matches!(result, Err(Error::ReadOnly)));
            } else {
                result.unwrap_err();
            }
        }
    }

    #[test]
    fn test_list_preserves_etag_and_rejects_invalid_response() {
        let valid = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/file</Key><ETag>&quot;observed-etag&quot;</ETag></Contents></ListBucketResult>";
        for (body, valid_response) in [
            (valid, true),
            ("not xml", false),
            ("<Error><Code>AccessDenied</Code></Error>", false),
            ("<ListBucketResult/>", false),
            (
                "<ListBucketResult><Contents><Key>prefix/file</Key></Contents></ListBucketResult>",
                false,
            ),
            (
                "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
                false,
            ),
            (
                "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>outside/file</Key></Contents></ListBucketResult>",
                false,
            ),
            (
                "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><ETag>x</ETag></Contents></ListBucketResult>",
                false,
            ),
            (
                "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>outside/file</Key></Contents></ListBucketResult>",
                false,
            ),
            (
                "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/file</Key></Contents><Contents><Key>prefix/file</Key></Contents></ListBucketResult>",
                false,
            ),
            (
                "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/b</Key></Contents><Contents><Key>prefix/a</Key></Contents></ListBucketResult>",
                false,
            ),
        ] {
            let dispatcher = MockRequestDispatcher::with_status(200).with_body(body);
            let dfs = S3Fs::new_for_test(
                rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher),
                "bucket".into(),
                "prefix".into(),
            );
            let result = dfs.get_runtime().block_on(dfs.list("", None, None));
            if valid_response {
                let (objects, truncated, next) = result.unwrap();
                assert_eq!(objects[0].etag, "\"observed-etag\"");
                assert!(!truncated);
                assert!(next.is_none());
            } else {
                result.unwrap_err();
            }
        }
    }

    #[test]
    fn test_list_not_found_is_not_an_empty_inventory() {
        let dispatcher = MockRequestDispatcher::with_status(404);
        let dfs = S3Fs::new_for_test(
            rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher),
            "bucket".into(),
            "prefix".into(),
        );
        // Missing prefixes succeed with an empty HTTP 200 listing. A 404 must
        // not hide retained backup roots from DFS garbage collection.
        dfs.get_runtime()
            .block_on(dfs.list("", Some("packed_backup/"), None))
            .unwrap_err();
    }

    #[test]
    fn test_s3_runtime_workers_scale_with_available_cpu_cores() {
        for (cpu_cores, expected_threads) in [
            (0.5, 2),
            (1.0, 2),
            (8.0, 2),
            (10.0, 2),
            (14.9, 2),
            (15.0, 3),
            (16.0, 3),
            (31.9, 6),
            (32.0, 6),
            (64.0, 12),
        ] {
            assert_eq!(s3_runtime_worker_threads(cpu_cores), expected_threads);
        }
    }

    #[test]
    fn test_s3_endpoint_defaults_to_https_and_preserves_custom_endpoints() {
        for (endpoint, expected_endpoint, expected_scheme) in [
            ("", "https://s3.us-west-2.amazonaws.com", "https"),
            ("https://s3.example.com", "https://s3.example.com", "https"),
            ("http://127.0.0.1:9000", "http://127.0.0.1:9000", "http"),
            ("127.0.0.1:9000", "127.0.0.1:9000", "http"),
        ] {
            let fs = S3Fs::new_from_config(Config {
                s3_endpoint: endpoint.to_owned(),
                s3_region: "us-west-2".to_owned(),
                s3_bucket: "test-bucket".to_owned(),
                s3_key_id: "test-key".to_owned(),
                s3_secret_key: "test-secret".to_owned(),
                ..Default::default()
            });
            assert!(matches!(
                &fs.region,
                Region::Custom { endpoint, .. } if endpoint == expected_endpoint
            ));
            assert_eq!(fs.new_request("GET", "object").scheme(), expected_scheme);
            assert_eq!(fs.use_http, expected_scheme == "http");
        }
    }

    #[test]
    fn test_s3_https_uses_path_style_for_dotted_bucket_names() {
        for (endpoint, bucket, expected_host, expected_path) in [
            (
                "",
                "bucket.with.dots",
                "s3.us-west-2.amazonaws.com",
                "/bucket.with.dots/object",
            ),
            (
                "",
                "bucket-without-dots",
                "bucket-without-dots.s3.us-west-2.amazonaws.com",
                "/object",
            ),
            (
                "http://s3.us-west-2.amazonaws.com",
                "bucket.with.dots",
                "bucket.with.dots.s3.us-west-2.amazonaws.com",
                "/object",
            ),
        ] {
            let fs = S3Fs::new_from_config(Config {
                s3_endpoint: endpoint.to_owned(),
                s3_region: "us-west-2".to_owned(),
                s3_bucket: bucket.to_owned(),
                s3_key_id: "test-key".to_owned(),
                s3_secret_key: "test-secret".to_owned(),
                ..Default::default()
            });
            assert_eq!(fs.hostname, expected_host);
            assert_eq!(fs.new_request("GET", "object").path, expected_path);
        }
    }

    #[test]
    fn test_s3() {
        ::test_util::init_log_for_test();

        let local_dir = tempfile::tempdir().unwrap();
        let file_data = "abcdefgh".to_string().into_bytes();
        let s3fs = new_test_s3fs(&file_data);
        let file_id = 321u64;
        let opts = Options::default();

        // Test exists before create
        let fs = s3fs.clone();
        let (tx_exists_before, rx_exists_before) = tikv_util::mpsc::bounded(1);
        let f_exists_before = async move {
            match fs.exists(file_id, opts).await {
                Ok(exists) => {
                    tx_exists_before.send(exists).unwrap();
                }
                Err(err) => {
                    println!("exists before create error {:?}", err);
                    tx_exists_before.send(true).unwrap(); // Fail test on error
                }
            }
        };
        s3fs.get_runtime().spawn(f_exists_before);
        assert!(!rx_exists_before.recv().unwrap());

        // Test size before create - should return error
        let fs = s3fs.clone();
        let (tx_size_before, rx_size_before) = tikv_util::mpsc::bounded(1);
        let f_size_before = async move {
            match fs.size(file_id, opts).await {
                Ok(_) => {
                    tx_size_before.send(false).unwrap(); // Should not succeed
                }
                Err(_) => {
                    tx_size_before.send(true).unwrap(); // Expected: error
                }
            }
        };
        s3fs.get_runtime().spawn(f_size_before);
        assert!(rx_size_before.recv().unwrap());

        let fs = s3fs.clone();
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let file_data_clone_create = file_data.clone();
        let f_create = async move {
            match fs
                .create(file_id, bytes::Bytes::from(file_data_clone_create), opts)
                .await
            {
                Ok(_) => {
                    tx.send(true).unwrap();
                    println!("create ok");
                }
                Err(err) => {
                    tx.send(false).unwrap();
                    println!("create error {:?}", err)
                }
            }
        };
        s3fs.get_runtime().spawn(f_create);
        assert!(rx.recv().unwrap());

        // Test exists after create
        let fs = s3fs.clone();
        let (tx_exists_after, rx_exists_after) = tikv_util::mpsc::bounded(1);
        let f_exists_after = async move {
            match fs.exists(file_id, opts).await {
                Ok(exists) => {
                    tx_exists_after.send(exists).unwrap();
                }
                Err(err) => {
                    println!("exists after create error {:?}", err);
                    tx_exists_after.send(false).unwrap(); // Fail test on error
                }
            }
        };
        s3fs.get_runtime().spawn(f_exists_after);
        assert!(rx_exists_after.recv().unwrap());

        // Test size after create
        let fs = s3fs.clone();
        let (tx_size_after, rx_size_after) = tikv_util::mpsc::bounded(1);
        let expected_size = file_data.len() as u64;
        let f_size_after = async move {
            match fs.size(file_id, opts).await {
                Ok(size) => {
                    tx_size_after.send((true, size)).unwrap();
                }
                Err(_err) => {
                    tx_size_after.send((false, 0)).unwrap();
                }
            }
        };
        s3fs.get_runtime().spawn(f_size_after);
        let (success, size) = rx_size_after.recv().unwrap();
        assert!(success);
        assert_eq!(size, expected_size);

        let fs = s3fs.clone();
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let local_file = new_filename(file_id, local_dir.path());
        let move_local_file = local_file.clone();
        let f = async move {
            let opts = Options::default();
            match fs.read_file(file_id, opts).await {
                Ok(data) => {
                    let mut file = std::fs::File::create(&move_local_file).unwrap();
                    file.write_all(data.chunk()).unwrap();
                    tx.send(true).unwrap();
                    println!("prefetch ok");
                }
                Err(err) => {
                    tx.send(false).unwrap();
                    println!("prefetch failed {:?}", err)
                }
            }
        };
        s3fs.get_runtime().spawn(f);
        assert!(rx.recv().unwrap());
        let data = std::fs::read(&local_file).unwrap();
        assert_eq!(&data, &file_data);
        let file = LocalFile::open(file_id, local_file.clone()).unwrap();
        assert_eq!(file.size(), 8u64);
        assert_eq!(file.id(), file_id);
        let data = file.read(0, 8).unwrap();
        assert_eq!(&data, &file_data);
        let fs = s3fs.clone();
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let f = async move {
            fs.remove(file_id, None, Options::default()).await;
            tx.send(true).unwrap();
        };
        s3fs.get_runtime().spawn(f);
        assert!(rx.recv().unwrap());
        let _ = fs::remove_file(local_file);
    }

    #[test]
    fn test_s3_schema_file() {
        ::test_util::init_log_for_test();

        let local_dir = tempfile::tempdir().unwrap();
        let file_data = "abcdefgh".to_string().into_bytes();
        let s3fs = new_test_s3fs(&file_data);
        let (tx, rx) = tikv_util::mpsc::bounded(1);

        let fs = s3fs.clone();
        let file_data2 = file_data.clone();
        let opts = Options::default().with_type(FileType::Schema);
        let f = async move {
            match fs.create(1234, bytes::Bytes::from(file_data2), opts).await {
                Ok(_) => {
                    tx.send(true).unwrap();
                    println!("create ok");
                }
                Err(err) => {
                    tx.send(false).unwrap();
                    println!("create error {:?}", err)
                }
            }
        };
        s3fs.get_runtime().spawn(f);
        assert!(rx.recv().unwrap());
        let fs = s3fs.clone();
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let local_file = local_dir.path().join(format!("{:016x}.schema", 1234));
        let move_local_file = local_file.clone();
        let f = async move {
            match fs.read_file(1234, opts).await {
                Ok(data) => {
                    let mut file = std::fs::File::create(&move_local_file).unwrap();
                    file.write_all(data.chunk()).unwrap();
                    tx.send(true).unwrap();
                    println!("prefetch ok");
                }
                Err(err) => {
                    tx.send(false).unwrap();
                    println!("prefetch failed {:?}", err)
                }
            }
        };
        s3fs.get_runtime().spawn(f);
        assert!(rx.recv().unwrap());
        let data = std::fs::read(&local_file).unwrap();
        assert_eq!(&data, &file_data);
        let file = LocalFile::open(1234, local_file.clone()).unwrap();
        assert_eq!(file.size(), 8u64);
        assert_eq!(file.id(), 1234u64);
        let data = file.read(0, 8).unwrap();
        assert_eq!(&data, &file_data);
        let fs = s3fs.clone();
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let f = async move {
            fs.remove(1234, None, opts).await;
            tx.send(true).unwrap();
        };
        s3fs.get_runtime().spawn(f);
        assert!(rx.recv().unwrap());
        let _ = fs::remove_file(local_file);
    }

    // Ensure read_body_to_writer returns Err when the S3 body is shorter
    // than Content-Length so truncated responses never silently succeed.
    #[test]
    fn test_s3_truncated_body_should_error() {
        use crate::dfs::config::ConnOptions;

        ::test_util::init_log_for_test();

        let actual_body = "short";
        let claimed_length = "100"; // Content-Length says 100, but body is only 5 bytes

        // Build a mock that returns truncated GET response.
        let s3c = rusoto_core::Client::new_with(
            rusoto_mock::MockCredentialsProvider,
            rusoto_mock::MultipleMockRequestDispatcher::new(vec![
                rusoto_mock::MockRequestDispatcher::with_status(200) // GET: truncated
                    .with_header(http::header::CONTENT_LENGTH.as_str(), claimed_length)
                    .with_body(actual_body),
            ]),
        );
        // Use max_retry_count = 0 to avoid retry sleeps in test.
        let mut opts = ConnOptions::default();
        opts.max_retry_count = 0;
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "".to_string(),
            "local".to_string(),
            "shard-db".to_string(),
            "prefix".to_string(),
            opts,
            false,
        );
        let s3fs = S3Fs {
            core: Arc::new(core),
        };

        // Read directly via get_object — should fail because body is truncated.
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let fs = s3fs.clone();
        s3fs.get_runtime().spawn(async move {
            let result = fs
                .get_object(
                    "prefix/test".to_string(),
                    "test.sst".to_string(),
                    GetObjectOptions::default(),
                )
                .await;
            tx.send(result).unwrap();
        });
        let result = rx.recv().unwrap();
        assert!(
            result.is_err(),
            "expected error for truncated S3 body, but got Ok with {} bytes",
            result.unwrap().len()
        );
    }

    #[test]
    fn test_tagging() {
        let tagging_deleted = Tagging::new_single_deleted();

        assert_eq!(
            tagging_deleted.to_xml(),
            "<Tagging><TagSet><Tag><Key>deleted</Key><Value>true</Value></Tag></TagSet></Tagging>"
        );
        assert_eq!(tagging_deleted.to_url_encoded(), "deleted=true");
        let decoded: Tagging = quick_xml::de::from_str(&tagging_deleted.to_xml()).unwrap();
        assert_eq!(decoded.tag_set.tag, tagging_deleted.tag_set.tag);
        assert_eq!(
            tagging_deleted.tag_set.tag,
            Tagging::from_url_encoded("deleted=true").tag_set.tag
        );
    }

    #[test]
    fn test_complete_multipart_upload_to_xml() {
        let upload = CompleteMultipartUpload {
            parts: vec![
                CompletedPart {
                    part_number: 1,
                    e_tag: "\"etag-1\"".to_string(),
                    checksum_crc32: None,
                },
                CompletedPart {
                    part_number: 2,
                    e_tag: "\"etag-&-2\"".to_string(),
                    checksum_crc32: None,
                },
            ],
        };

        assert_eq!(
            upload.to_xml(),
            r#"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"etag-1"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>"etag-&amp;-2"</ETag></Part></CompleteMultipartUpload>"#
        );
        let decoded: CompleteMultipartUpload = quick_xml::de::from_str(&upload.to_xml()).unwrap();
        assert_eq!(decoded, upload);

        let upload = CompleteMultipartUpload {
            parts: vec![CompletedPart {
                part_number: 1,
                e_tag: "\"etag-1\"".to_string(),
                checksum_crc32: Some(encode_checksum_crc32(0x01020304)),
            }],
        };

        assert_eq!(
            upload.to_xml(),
            r#"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"etag-1"</ETag><ChecksumCRC32>AQIDBA==</ChecksumCRC32></Part></CompleteMultipartUpload>"#
        );
        let decoded: CompleteMultipartUpload = quick_xml::de::from_str(&upload.to_xml()).unwrap();
        assert_eq!(decoded, upload);
    }

    fn make_unknown_error_with_body<T>(status: StatusCode, body: &str) -> RusotoError<T> {
        RusotoError::Unknown(BufferedHttpResponse {
            status,
            body: bytes::Bytes::copy_from_slice(body.as_bytes()),
            headers: Default::default(),
        })
    }

    fn make_unknown_error<T>(status: StatusCode) -> RusotoError<T> {
        make_unknown_error_with_body(status, "")
    }

    #[test]
    fn test_is_err_retryable_too_many_requests() {
        let s3fs = new_test_s3fs(b"test");

        // HTTP 429 (Too Many Requests) should be retryable.
        let err = make_unknown_error::<rusoto_s3::GetObjectError>(StatusCode::TOO_MANY_REQUESTS);
        assert!(s3fs.is_err_retryable(&err));

        // HTTP 500 (Internal Server Error) should be retryable.
        let err =
            make_unknown_error::<rusoto_s3::GetObjectError>(StatusCode::INTERNAL_SERVER_ERROR);
        assert!(s3fs.is_err_retryable(&err));

        // HTTP 503 (Service Unavailable) should be retryable.
        let err = make_unknown_error::<rusoto_s3::GetObjectError>(StatusCode::SERVICE_UNAVAILABLE);
        assert!(s3fs.is_err_retryable(&err));

        // HTTP 404 (Not Found) should NOT be retryable.
        let err = make_unknown_error::<rusoto_s3::GetObjectError>(StatusCode::NOT_FOUND);
        assert!(!s3fs.is_err_retryable(&err));

        // HTTP 400 (Bad Request) should NOT be retryable.
        let err = make_unknown_error::<rusoto_s3::GetObjectError>(StatusCode::BAD_REQUEST);
        assert!(!s3fs.is_err_retryable(&err));
    }

    #[test]
    fn test_s3_error_classification_is_bounded() {
        let access_denied = make_unknown_error_with_body::<GetObjectError>(
            StatusCode::FORBIDDEN,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error><Code>AccessDenied</Code><Message>access denied</Message></Error>",
        );
        assert_eq!(
            S3FsCore::s3_error_class(&access_denied),
            S3ErrorClass::access_denied
        );

        let unauthorized = make_unknown_error::<GetObjectError>(StatusCode::UNAUTHORIZED);
        assert_eq!(
            S3FsCore::s3_error_class(&unauthorized),
            S3ErrorClass::access_denied
        );

        let credentials = RusotoError::<GetObjectError>::Credentials(
            rusoto_core::credential::CredentialsError::new("credential provider failed"),
        );
        assert_eq!(
            S3FsCore::s3_error_class(&credentials),
            S3ErrorClass::credentials
        );

        let service =
            RusotoError::Service(GetObjectError::InvalidObjectState("archived".to_string()));
        assert_eq!(S3FsCore::s3_error_class(&service), S3ErrorClass::other);
    }

    #[test]
    fn test_is_multipart_upload_err_retryable() {
        let s3fs = new_test_s3fs(b"test");

        let err = make_unknown_error::<UploadPartError>(StatusCode::INTERNAL_SERVER_ERROR);
        assert!(s3fs.is_multipart_upload_err_retryable(&err));

        let err = make_unknown_error::<UploadPartError>(StatusCode::TOO_MANY_REQUESTS);
        assert!(s3fs.is_multipart_upload_err_retryable(&err));

        let err = make_unknown_error::<UploadPartError>(StatusCode::BAD_REQUEST);
        assert!(!s3fs.is_multipart_upload_err_retryable(&err));

        let err = RusotoError::<CreateMultipartUploadError>::ParseError("bad xml".to_string());
        assert!(!s3fs.is_multipart_upload_err_retryable(&err));

        let err = RusotoError::Service(AbortMultipartUploadError::NoSuchUpload(
            "missing upload".to_string(),
        ));
        assert!(!s3fs.is_multipart_upload_err_retryable(&err));
    }

    #[test]
    fn test_copy_object_200_with_error() {
        ::test_util::init_log_for_test();

        let error_xml = "\
            <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
            <Error>\
                <Code>InternalError</Code>\
                <Message>We encountered an internal error. Please try again.</Message>\
            </Error>";
        let s3fs = crate::dfs::test_util::new_test_s3fs_copy_error(error_xml);

        // max_retry_count=2, so total sleep is 2^1*500ms + 2^2*500ms = 3s.
        let result = s3fs.get_runtime().block_on(async {
            s3fs.raw_copy_object("src-bucket/src-key", "dst-key", None, None)
                .await
        });
        assert!(result.is_err(), "should detect 200-with-Error");
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(
            err_msg.contains("without CopyObjectResult"),
            "error message should mention missing CopyObjectResult, got: {}",
            err_msg,
        );
    }

    #[test]
    fn test_copy_object_200_with_empty_body() {
        ::test_util::init_log_for_test();

        let s3fs = crate::dfs::test_util::new_test_s3fs_copy_error("");
        let result = s3fs.get_runtime().block_on(async {
            s3fs.raw_copy_object("src-bucket/src-key", "dst-key", None, None)
                .await
        });
        assert!(result.is_err(), "empty body should be treated as error");
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(
            err_msg.contains("without CopyObjectResult"),
            "error message should mention missing CopyObjectResult, got: {}",
            err_msg,
        );
    }

    #[test]
    fn test_complete_multipart_upload_200_with_error() {
        ::test_util::init_log_for_test();

        let error_xml = "\
            <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
            <Error>\
                <Code>InternalError</Code>\
                <Message>We encountered an internal error. Please try again.</Message>\
            </Error>";
        let s3fs = crate::dfs::test_util::new_test_s3fs_complete_multipart_error(error_xml);

        let result = s3fs.get_runtime().block_on(async {
            s3fs.core
                .complete_multipart_upload(
                    "multipart-key",
                    "upload-id",
                    vec![MultipartUploadPart {
                        part_number: 1,
                        e_tag: "etag-1".to_owned(),
                        checksum_crc32: None,
                    }],
                )
                .await
        });
        assert!(
            result.is_err(),
            "should detect CompleteMultipartUpload 200-with-Error"
        );
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(
            err_msg.contains("without CompleteMultipartUploadResult"),
            "error message should mention missing CompleteMultipartUploadResult, got: {}",
            err_msg,
        );
    }

    #[test]
    fn test_complete_multipart_upload_200_with_error_does_not_match_body_text() {
        ::test_util::init_log_for_test();

        let error_xml = "\
            <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
            <Error>\
                <!-- <CompleteMultipartUploadResult> is mentioned in an error comment. -->\
                <Code>InternalError</Code>\
                <Message>We encountered an internal error. Please try again.</Message>\
            </Error>";
        let s3fs = crate::dfs::test_util::new_test_s3fs_complete_multipart_error(error_xml);

        let result = s3fs.get_runtime().block_on(async {
            s3fs.core
                .complete_multipart_upload(
                    "multipart-key",
                    "upload-id",
                    vec![MultipartUploadPart {
                        part_number: 1,
                        e_tag: "etag-1".to_owned(),
                        checksum_crc32: None,
                    }],
                )
                .await
        });
        assert!(
            result.is_err(),
            "should detect CompleteMultipartUpload 200-with-Error"
        );
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(
            err_msg.contains("without CompleteMultipartUploadResult"),
            "error message should mention missing CompleteMultipartUploadResult, got: {}",
            err_msg,
        );
    }

    #[test]
    #[ignore = "requires DFS_S3_* environment and a real S3-compatible bucket"]
    fn test_s3_multipart_upload_with_env_config() {
        ::test_util::init_log_for_test();

        let mut config = Config::default();
        config.override_from_env();
        if config.s3_bucket.is_empty() {
            return;
        }
        config.conn_options.max_retry_count = 0;
        if config.prefix.is_empty() {
            config.prefix = "multipart-env-test".to_string();
        }

        let now_millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let key = format!("multipart-env-test/{now_millis}/object.bin");
        let abort_key = format!("multipart-env-test/{now_millis}/aborted.bin");
        let s3fs = S3Fs::new_from_config(config);
        let runtime = s3fs.get_runtime();

        let part1 = Bytes::from(vec![b'a'; 5 * 1024 * 1024]);
        let part2 = Bytes::from_static(b"tail");
        let upload_id = runtime.block_on(Dfs::begin_upload(&s3fs, &key)).unwrap();
        let uploaded_part1 = runtime
            .block_on(Dfs::upload_part(&s3fs, &key, &upload_id, 1, part1.clone()))
            .unwrap();
        let uploaded_part2 = runtime
            .block_on(Dfs::upload_part(&s3fs, &key, &upload_id, 2, part2.clone()))
            .unwrap();

        runtime
            .block_on(Dfs::complete_multipart_upload(
                &s3fs,
                &key,
                &upload_id,
                vec![uploaded_part1, uploaded_part2],
            ))
            .unwrap();

        let data = ObjectStorage::get_objects(
            &s3fs,
            vec![(key.clone(), GetObjectOptions::default())],
            None,
        )
        .unwrap()
        .pop()
        .unwrap()
        .1;
        assert_eq!(data.len(), part1.len() + part2.len());
        assert_eq!(&data[..part1.len()], part1.as_ref());
        assert_eq!(&data[part1.len()..], part2.as_ref());

        let full_key = format!("{}/{}", s3fs.get_prefix(), key);
        runtime
            .block_on(s3fs.delete_object(full_key, key.clone()))
            .unwrap();

        let abort_upload_id = runtime
            .block_on(Dfs::begin_upload(&s3fs, &abort_key))
            .unwrap();
        let abort_part = runtime
            .block_on(Dfs::upload_part(
                &s3fs,
                &abort_key,
                &abort_upload_id,
                1,
                part1,
            ))
            .unwrap();
        assert!(!abort_part.e_tag.is_empty());
        runtime
            .block_on(Dfs::abort_multipart_upload(
                &s3fs,
                &abort_key,
                &abort_upload_id,
            ))
            .unwrap();
    }

    #[test]
    fn test_cloud_provider_from_endpoint() {
        assert_eq!(
            CloudProvider::from_endpoint("https://s3.us-west-2.amazonaws.com"),
            CloudProvider::Aws
        );
        assert_eq!(
            CloudProvider::from_endpoint("https://oss-cn-beijing-internal.aliyuncs.com"),
            CloudProvider::Aliyun
        );
        assert_eq!(
            CloudProvider::from_endpoint("https://cos.ap-beijing.myqcloud.com"),
            CloudProvider::Tencentcloud
        );
        // Volcengine public and internal TOS endpoints.
        assert_eq!(
            CloudProvider::from_endpoint("https://tos-s3-cn-beijing.volces.com"),
            CloudProvider::Volcengine
        );
        assert_eq!(
            CloudProvider::from_endpoint("https://tos-s3-cn-beijing.ivolces.com"),
            CloudProvider::Volcengine
        );
        assert_eq!(
            CloudProvider::from_endpoint("https://storage.googleapis.com"),
            CloudProvider::Gcs
        );
        assert_eq!(
            CloudProvider::from_endpoint("http://127.0.0.1:9000"),
            CloudProvider::Unknown
        );
    }

    #[test]
    fn test_gcs_s3_uses_path_style_and_auto_region() {
        let s3c = rusoto_core::Client::new_with(
            MockCredentialsProvider,
            MockRequestDispatcher::with_status(200),
        );
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            String::new(),
            "domain.example".to_string(),
            "prefix".to_string(),
            ConnOptions::default(),
            false,
        );

        assert_eq!(core.provider, CloudProvider::Gcs);
        assert!(!core.virtual_host);
        assert_eq!(core.hostname, "storage.googleapis.com");
        assert_eq!(
            core.new_request("GET", "prefix/key").path,
            "/domain.example/prefix/key"
        );
        assert!(matches!(
            core.region,
            Region::Custom { ref name, .. } if name == "auto"
        ));
    }

    fn core_for(endpoint: &str, region: &str) -> S3FsCore {
        let s3c = rusoto_core::Client::new_with(
            MockCredentialsProvider,
            MockRequestDispatcher::with_status(200),
        );
        S3FsCore::new_with_s3_client(
            s3c,
            endpoint.to_string(),
            region.to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            ConnOptions::default(),
            false,
        )
    }

    const GCS_ENDPOINT: &str = "https://storage.googleapis.com";
    const AWS_ENDPOINT: &str = "https://s3.us-west-2.amazonaws.com";

    #[test]
    fn test_copy_object_headers_differ_by_provider() {
        let tagging = Tagging::new_single_deleted();

        let gcs = core_for(GCS_ENDPOINT, "auto");
        let mut req = gcs.new_request("PUT", "target");
        gcs.add_copy_object_headers(
            &mut req,
            "source",
            "target",
            Some(&tagging),
            Some("STANDARD"),
            GcsCopyOpts {
                custom_time: Some("2026-01-01T00:00:00Z"),
                source_generation: Some("17"),
            },
        );
        let headers = req.headers();
        assert_eq!(headers.get("x-goog-copy-source").unwrap()[0], b"source");
        assert_eq!(
            headers.get("x-goog-metadata-directive").unwrap()[0],
            b"REPLACE"
        );
        assert_eq!(
            headers.get(GCS_CUSTOM_TIME_HEADER).unwrap()[0],
            b"2026-01-01T00:00:00Z"
        );
        assert_eq!(
            headers.get(GCS_COPY_SOURCE_GENERATION_HEADER).unwrap()[0],
            b"17"
        );
        // GCS carries no tags and no storage class.
        for absent in [
            "x-amz-copy-source",
            "x-amz-metadata-directive",
            "x-amz-tagging",
            "x-amz-tagging-directive",
            "x-amz-storage-class",
        ] {
            assert!(!headers.contains_key(absent), "{} should be absent", absent);
        }

        let aws = core_for(AWS_ENDPOINT, "us-west-2");
        let mut req = aws.new_request("PUT", "target");
        aws.add_copy_object_headers(
            &mut req,
            "source",
            "target",
            Some(&tagging),
            Some("STANDARD"),
            // The GCS-only knobs are ignored off GCS.
            GcsCopyOpts {
                custom_time: Some("2026-01-01T00:00:00Z"),
                source_generation: Some("17"),
            },
        );
        let headers = req.headers();
        assert_eq!(headers.get("x-amz-copy-source").unwrap()[0], b"source");
        assert_eq!(
            headers.get("x-amz-metadata-directive").unwrap()[0],
            b"REPLACE"
        );
        assert_eq!(
            headers.get("x-amz-tagging-directive").unwrap()[0],
            b"REPLACE"
        );
        assert!(headers.contains_key("x-amz-tagging"));
        assert!(headers.contains_key("x-amz-storage-class"));
        for absent in [
            "x-goog-copy-source",
            "x-goog-metadata-directive",
            GCS_CUSTOM_TIME_HEADER,
            GCS_COPY_SOURCE_GENERATION_HEADER,
        ] {
            assert!(!headers.contains_key(absent), "{} should be absent", absent);
        }
    }

    #[test]
    fn test_put_checksum_uses_the_polynomial_each_store_verifies() {
        // CRC-32 and CRC-32C over the same bytes are different numbers, so the
        // standard vector pins which one each provider gets.
        let data = b"123456789";

        let aws = core_for(AWS_ENDPOINT, "us-west-2");
        let checksum = aws.put_checksum(data).unwrap();
        assert_eq!(checksum, PutChecksum::Crc32(0xCBF4_3926));
        let mut req = aws.new_request("PUT", "key");
        aws.add_checksum_header(&mut req, checksum);
        assert_eq!(
            req.headers().get(S3_CHECKSUM_CRC32_HEADER).unwrap()[0],
            b"y/Q5Jg=="
        );
        assert!(!req.headers().contains_key(GCS_HASH_HEADER));

        let gcs = core_for(GCS_ENDPOINT, "auto");
        let checksum = gcs.put_checksum(data).unwrap();
        assert_eq!(checksum, PutChecksum::Crc32c(0xE306_9283));
        let mut req = gcs.new_request("PUT", "key");
        gcs.add_checksum_header(&mut req, checksum);
        assert_eq!(
            req.headers().get(GCS_HASH_HEADER).unwrap()[0],
            b"crc32c=4waSgw=="
        );
        assert!(!req.headers().contains_key(S3_CHECKSUM_CRC32_HEADER));

        // A store that verifies neither gets no checksum at all.
        assert!(
            core_for("https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou")
                .put_checksum(data)
                .is_none()
        );
    }

    #[test]
    fn test_gcs_s3_sends_no_tags_while_aws_still_does() {
        // Deletion on GCS is the Custom-Time stamp, so the tags carry nothing
        // there. Every other provider keeps them.
        let tagging = Tagging::new_single_deleted();
        let s3c = rusoto_core::Client::new_with(
            MockCredentialsProvider,
            MockRequestDispatcher::with_status(200),
        );
        let gcs = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            "auto".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            ConnOptions::default(),
            false,
        );
        let mut gcs_req = gcs.new_request("PUT", "key");
        gcs.add_tagging_headers(&mut gcs_req, &tagging);
        assert!(!gcs_req.headers().contains_key("x-goog-meta-deleted"));
        assert!(!gcs_req.headers().contains_key("x-amz-tagging"));

        let s3c = rusoto_core::Client::new_with(
            MockCredentialsProvider,
            MockRequestDispatcher::with_status(200),
        );
        let aws = S3FsCore::new_with_s3_client(
            s3c,
            "https://s3.us-west-2.amazonaws.com".to_string(),
            "us-west-2".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            ConnOptions::default(),
            false,
        );
        let mut aws_req = aws.new_request("PUT", "key");
        aws.add_tagging_headers(&mut aws_req, &tagging);
        assert_eq!(
            aws_req.headers().get("x-amz-tagging").unwrap()[0],
            b"deleted=true"
        );
        assert!(!aws_req.headers().contains_key("x-goog-meta-deleted"));
    }

    #[test]
    fn test_gcs_custom_time_format() {
        // GCS rejects anything that is not RFC 3339 in UTC.
        assert_eq!(
            gcs_custom_time(std::time::UNIX_EPOCH),
            "1970-01-01T00:00:00Z"
        );
        assert_eq!(
            gcs_custom_time(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000)),
            "2023-11-14T22:13:20Z"
        );
    }

    /// Retry-free options for the mocked retain tests: a mock that does not
    /// answer the way the code expects should fail the test immediately rather
    /// than spin in the retry loop until the harness times it out.
    fn no_retry_conn_options() -> ConnOptions {
        ConnOptions {
            max_retry_count: 0,
            retry_sleep_interval: ReadableDuration::millis(1),
            ..ConnOptions::default()
        }
    }

    #[test]
    fn test_gcs_reads_both_the_stamp_and_the_metadata_of_an_older_writer() {
        // Custom-Time is the marker. The `deleted` metadata is still recognised
        // so that objects an earlier version marked are not skipped: nothing
        // rewrites them until they are retained or reclaimed.
        for marker in [GCS_CUSTOM_TIME_HEADER, GCS_DELETED_METADATA_HEADER] {
            let value = if marker == GCS_CUSTOM_TIME_HEADER {
                "2026-09-14T03:50:18Z"
            } else {
                "true"
            };
            let s3c = rusoto_core::Client::new_with(
                MockCredentialsProvider,
                MockRequestDispatcher::with_status(200).with_header(marker, value),
            );
            let core = S3FsCore::new_with_s3_client(
                s3c,
                "https://storage.googleapis.com".to_string(),
                "auto".to_string(),
                "bucket".to_string(),
                "prefix".to_string(),
                no_retry_conn_options(),
                false,
            );
            assert!(
                core.runtime
                    .as_ref()
                    .unwrap()
                    .block_on(core.is_removed("prefix/key"))
                    .unwrap(),
                "{} should mark the object deleted",
                marker
            );
        }

        // Neither marker means the object is live.
        let s3c = rusoto_core::Client::new_with(
            MockCredentialsProvider,
            MockRequestDispatcher::with_status(200),
        );
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            "auto".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            no_retry_conn_options(),
            false,
        );
        assert!(
            !core
                .runtime
                .as_ref()
                .unwrap()
                .block_on(core.is_removed("prefix/key"))
                .unwrap()
        );
    }

    #[test]
    fn test_gcs_retain_rewrites_with_source_generation_and_no_custom_time() {
        // Undoing a delete marker on GCS has to clear Custom-Time, and only a
        // rewrite does that. The request must therefore pin the source
        // generation, and must not carry a Custom-Time of its own: sending one
        // would re-arm the very lifecycle rule being undone.
        //
        // One dispatcher answers every request so the test does not depend on
        // how many HEADs the retain path happens to make, and the counter makes
        // it fail rather than pass vacuously if the copy never goes out.
        let copies = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = copies.clone();
        // Content-Length has to match the body exactly: the reader truncates the
        // body to it, so a short value hides the CopyObjectResult the copy path
        // looks for, and the size check that runs after a copy reads the same
        // header and treats a missing or zero length as a failed copy.
        let body = "<CopyObjectResult></CopyObjectResult>";
        let dispatcher = MockRequestDispatcher::with_status(200)
            .with_body(body)
            .with_header("Content-Length", &body.len().to_string())
            .with_header(GCS_CUSTOM_TIME_HEADER, "2026-09-14T03:50:18Z")
            .with_header(GCS_GENERATION_HEADER, "1789353629659704")
            .with_request_checker(move |request| {
                if request.method != "PUT" {
                    return;
                }
                seen.fetch_add(1, Ordering::Relaxed);
                assert_eq!(
                    request
                        .headers()
                        .get(GCS_COPY_SOURCE_GENERATION_HEADER)
                        .expect("retain must pin the source generation")[0],
                    b"1789353629659704"
                );
                assert!(
                    !request.headers().contains_key(GCS_CUSTOM_TIME_HEADER),
                    "retain must not stamp custom-time"
                );
            });
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            "auto".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            no_retry_conn_options(),
            false,
        );

        core.runtime
            .as_ref()
            .unwrap()
            .block_on(core.retain_file("prefix/key"))
            .unwrap();
        assert_eq!(
            copies.load(Ordering::Relaxed),
            1,
            "retain should have issued exactly one copy"
        );
    }

    #[test]
    fn test_delete_object_maps_only_missing_key_to_no_such_key() {
        let key = "prefix/packed-backup-schedule/state.json";
        for (status, code) in [
            (404, "NoSuchKey"),
            (404, "NoSuchBucket"),
            (403, "AccessDenied"),
        ] {
            let body =
                format!("<Error><Code>{code}</Code><Message>Delete failed</Message></Error>");
            let dispatcher = MockRequestDispatcher::with_status(status).with_body(&body);
            let client = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
            let dfs = S3Fs::new_for_test(client, "bucket".into(), "prefix".into());
            let err = dfs
                .get_runtime()
                .block_on(dfs.delete_object(key.into(), key.into()))
                .unwrap_err();
            if code == "NoSuchKey" {
                assert!(
                    matches!(err, Error::NoSuchKey(ref missing) if missing == key),
                    "{:?}",
                    err
                );
            } else {
                assert!(matches!(err, Error::S3(_)), "{:?}", err);
            }
        }
    }

    #[test]
    fn test_gcs_retain_accepts_a_rewrite_whose_response_was_lost() {
        // A rewrite that commits but loses its response has already retired the
        // generation it pinned, so repeating it can only 404. Reading the object
        // is what tells the two apart, and here the marker is gone: the retain
        // happened.
        let copies = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = copies.clone();
        let body = "<CopyObjectResult></CopyObjectResult>";
        let marked = MockRequestDispatcher::with_status(200)
            .with_header(GCS_CUSTOM_TIME_HEADER, "2026-09-14T03:50:18Z")
            .with_header(GCS_GENERATION_HEADER, "100");
        let lost = MockRequestDispatcher::with_status(404)
            .with_body(body)
            .with_header("Content-Length", &body.len().to_string())
            .with_request_checker(move |request| {
                if request.method == "PUT" {
                    seen.fetch_add(1, Ordering::Relaxed);
                }
            });
        // The rewrite landed, so the object now has neither marker and carries
        // the generation the lost response would have reported.
        let cleared =
            MockRequestDispatcher::with_status(200).with_header(GCS_GENERATION_HEADER, "101");
        let dispatcher =
            rusoto_mock::MultipleMockRequestDispatcher::new(vec![marked, lost, cleared]);
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            "auto".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            no_retry_conn_options(),
            false,
        );

        core.runtime
            .as_ref()
            .unwrap()
            .block_on(core.retain_file("prefix/key"))
            .expect("a committed rewrite must not be reported as a failure");
        assert_eq!(
            copies.load(Ordering::Relaxed),
            1,
            "the second head settles it, so there is nothing to send again"
        );
    }

    #[test]
    fn test_gcs_retain_gives_up_after_a_second_failure() {
        // When the object is still marked after a failed attempt the rewrite did
        // not land. One more pass with a fresh generation, and then the error is
        // the caller's: the next GC round starts over.
        let copies = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = copies.clone();
        let failing =
            MockRequestDispatcher::with_status(404).with_request_checker(move |request| {
                if request.method == "PUT" {
                    seen.fetch_add(1, Ordering::Relaxed);
                }
            });
        let marked = || {
            MockRequestDispatcher::with_status(200)
                .with_header(GCS_CUSTOM_TIME_HEADER, "2026-09-14T03:50:18Z")
                .with_header(GCS_GENERATION_HEADER, "100")
        };
        let dispatcher = rusoto_mock::MultipleMockRequestDispatcher::new(vec![
            marked(),
            failing,
            marked(),
            MockRequestDispatcher::with_status(404),
        ]);
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            "auto".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            no_retry_conn_options(),
            false,
        );

        core.runtime
            .as_ref()
            .unwrap()
            .block_on(core.retain_file("prefix/key"))
            .unwrap_err();
        assert_eq!(copies.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_gcs_retain_fails_when_head_has_no_generation() {
        // Without a generation the copy would silently degrade into an in-place
        // metadata update that leaves Custom-Time behind, so refuse rather than
        // report a retain that did not happen.
        // No body and no generation header: the retain path must give up at the
        // HEAD, so nothing here should ever reach a copy.
        let dispatcher = MockRequestDispatcher::with_status(200)
            .with_header(GCS_CUSTOM_TIME_HEADER, "2026-09-14T03:50:18Z")
            .with_request_checker(|request| {
                assert_ne!(
                    request.method, "PUT",
                    "retain must not copy without a generation"
                );
            });
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            "auto".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            no_retry_conn_options(),
            false,
        );

        let err = core
            .runtime
            .as_ref()
            .unwrap()
            .block_on(core.retain_file("prefix/key"))
            .unwrap_err();
        assert!(
            format!("{:?}", err).contains(GCS_GENERATION_HEADER),
            "unexpected error: {:?}",
            err
        );
    }

    /// Multipart upload against a real GCS bucket, over the OAuth dispatcher.
    ///
    /// Ignored by default: it needs network and a Google credential, so it is a
    /// thing you run deliberately, not something CI can do. Point it at a
    /// bucket the caller may write to and run:
    ///
    ///   GCS_OAUTH_LIVE_BUCKET=<bucket> cargo test -p kvengine \
    ///       test_gcs_oauth_multipart_upload_live -- --ignored --nocapture
    ///
    /// The credential comes from `TokenProviderWrapper`, so application-default
    /// credentials work here exactly as the GKE metadata server does in a pod.
    ///
    /// This covers the one path the cluster cannot exercise on its own:
    /// multipart upload is reached only by rfengine's snapshot rlog writer,
    /// and only for objects at or above a 128MiB threshold, which a small
    /// region never reaches. Every other verb - GET, PUT, HEAD, LIST, COPY
    /// - is driven by ordinary traffic; this one has to be asked for.
    #[test]
    #[ignore]
    fn test_gcs_oauth_multipart_upload_live() {
        let Ok(bucket) = std::env::var("GCS_OAUTH_LIVE_BUCKET") else {
            panic!("set GCS_OAUTH_LIVE_BUCKET to the bucket to write to");
        };
        ::test_util::init_log_for_test();

        let mut conf = Config::default();
        conf.s3_endpoint = "https://storage.googleapis.com".to_string();
        conf.s3_bucket = bucket;
        conf.s3_key_id = String::new();
        conf.s3_secret_key = String::new();
        conf.gcs_auth_mode = "oauth".to_string();
        conf.prefix = "tmp-oauth-multipart-test".to_string();

        let s3fs = S3Fs::new_from_config(conf);
        let dfs: Arc<dyn Dfs> = Arc::new(s3fs.clone());

        // 5MiB parts: the XML API rejects a non-final part below that, so a
        // smaller part size would pass here and fail on anything real.
        const PART_SIZE: usize = 5 << 20;
        const TOTAL: usize = 12 << 20;
        let key = "multipart-probe.bin".to_string();

        let mut uploader =
            crate::dfs::MultiPartUploader::new(dfs.clone(), key.clone(), PART_SIZE, 2)
                .expect("begin multipart upload");
        let chunk = vec![b'x'; 1 << 20];
        let mut written = 0;
        while written < TOTAL {
            uploader.upload_part(&chunk).expect("upload part");
            written += chunk.len();
        }
        assert_eq!(uploader.len(), TOTAL, "uploader length");
        uploader.complete().expect("complete multipart upload");

        // Read it back through the same client, so a completed-but-empty object
        // cannot pass. head_object takes the full key, prefix included.
        let full_key = format!("tmp-oauth-multipart-test/{}", key);
        let headers = s3fs
            .get_runtime()
            .block_on(s3fs.head_object(full_key.clone(), full_key.clone()))
            .expect("head uploaded object");
        let len: usize = headers
            .get("content-length")
            .expect("content-length")
            .parse()
            .expect("numeric content-length");
        assert_eq!(len, TOTAL, "uploaded object size");

        s3fs.get_runtime()
            .block_on(s3fs.delete_object(full_key.clone(), full_key))
            .expect("clean up probe object");
    }

    #[test]
    fn test_gcs_s3_copy_uses_gcs_headers() {
        let copy = MockRequestDispatcher::with_status(200)
            .with_body("<CopyObjectResult></CopyObjectResult>")
            .with_request_checker(|request| {
                if request.method != "PUT" {
                    return;
                }
                assert_eq!(
                    request.headers().get("x-goog-copy-source").unwrap()[0],
                    b"/bucket/prefix/key"
                );
                assert_eq!(
                    request.headers().get("x-goog-metadata-directive").unwrap()[0],
                    b"REPLACE"
                );
                // Deletion on GCS is the Custom-Time stamp, so a copy carries no
                // tags of its own, under either prefix.
                assert!(!request.headers().contains_key("x-goog-meta-deleted"));
                assert!(!request.headers().contains_key("x-amz-copy-source"));
                assert!(!request.headers().contains_key("x-amz-metadata-directive"));
                assert!(!request.headers().contains_key("x-amz-meta-deleted"));
            });
        let head = MockRequestDispatcher::with_status(200).with_header("Content-Length", "1");
        let dispatcher = rusoto_mock::MultipleMockRequestDispatcher::new(vec![copy, head]);
        let s3c = rusoto_core::Client::new_with(MockCredentialsProvider, dispatcher);
        let core = S3FsCore::new_with_s3_client(
            s3c,
            "https://storage.googleapis.com".to_string(),
            "auto".to_string(),
            "bucket".to_string(),
            "prefix".to_string(),
            ConnOptions::default(),
            false,
        );

        core.runtime
            .as_ref()
            .unwrap()
            .block_on(core.copy_object(
                "prefix/key",
                "prefix/key",
                Some(&Tagging::new_single_deleted()),
                None,
                GcsCopyOpts::default(),
            ))
            .unwrap();
    }

    #[test]
    fn test_gcs_s3_forbids_unconditional_permanent_remove() {
        let s3c = rusoto_core::Client::new_with(
            MockCredentialsProvider,
            MockRequestDispatcher::with_status(200),
        );
        let fs = S3Fs {
            core: Arc::new(S3FsCore::new_with_s3_client(
                s3c,
                "https://storage.googleapis.com".to_string(),
                "auto".to_string(),
                "bucket".to_string(),
                "prefix".to_string(),
                ConnOptions::default(),
                false,
            )),
        };

        let err = fs
            .get_runtime()
            .block_on(fs.permanently_remove(42, Options::default()))
            .unwrap_err();
        assert!(err.to_string().contains("GCS"));
    }

    #[test]
    fn test_volcengine_storage_class_is_always_standard() {
        let provider = CloudProvider::Volcengine;
        for storage_class in [
            StorageClass::Standard,
            StorageClass::InfrequentAccess,
            StorageClass::GlacierInstantRetrieval,
            StorageClass::IntelligentTiering,
            StorageClass::Default,
        ] {
            assert_eq!(
                provider.storage_class_str(storage_class),
                STORAGE_CLASS_STANDARD
            );
        }
    }

    #[test]
    fn test_volcengine_add_provider_header_normalizes_storage_class() {
        let provider = CloudProvider::Volcengine;
        let region = rusoto_core::Region::Custom {
            name: "cn-beijing".to_owned(),
            endpoint: "https://tos-s3-cn-beijing.volces.com".to_owned(),
        };
        let mut req = SignedRequest::new("PUT", "s3", &region, "/bucket/key");
        // Even if the caller asks for a non-standard class, Volcengine requests
        // must carry x-amz-storage-class: STANDARD.
        provider.add_provider_header(&mut req, "x-amz-storage-class", STORAGE_CLASS_STANDARD_IA);
        let values = req.headers().get("x-amz-storage-class").unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0], STORAGE_CLASS_STANDARD.as_bytes());
    }
}
