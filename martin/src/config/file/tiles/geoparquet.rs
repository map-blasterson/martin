use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::str::FromStr;

use futures::TryStreamExt;
use log::{info, trace, warn};
use martin_core::tiles::BoxedSource;
use martin_core::tiles::geoparquet::GeoParquetSource;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::MartinResult;
use crate::config::file::{
    ConfigFileError, ConfigFileResult, ConfigurationLivecycleHooks, UnrecognizedKeys,
    UnrecognizedValues,
};

pub type GeoParquetSources = BTreeMap<String, GeoParquetSourceConfig>;

/// Configuration for a single GeoParquet source
#[serde_with::skip_serializing_none]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GeoParquetSourceConfig {
    /// Path to the GeoParquet file (local path or URL)
    pub path: PathBuf,

    /// An integer specifying the minimum zoom level
    pub min_zoom: Option<u8>,

    /// An integer specifying the maximum zoom level. MUST be >= min_zoom
    pub max_zoom: Option<u8>,

    /// Limit the number of features per tile.
    ///
    /// If the source has more features than set here in a tile, they will not be included
    /// and the result will look "cut off"/incomplete.
    /// This feature allows to put a maximum latency bound on tiles with extreme amount of detail
    /// at the cost of not returning all data.
    pub max_features_per_tile: Option<usize>,

    /// Control which properties are included in MVT tiles.
    /// - Default (None or ["*"]): Include all properties
    /// - Allowlist mode: ["osm_id", "name"] - only include specified properties
    /// - Blocklist mode: ["!z_order"] - exclude specified properties (use "!" prefix)
    pub allowed_properties: Option<Vec<String>>,

    /// The tile extent (size) for MVT tiles. Default is 4096.
    /// Common values are 512, 1024, 2048, 4096, or 8192.
    pub tile_extent: Option<u32>,

    /// Name of the column containing minimum zoom level (optional)
    /// The column must be of type UInt8, representing the minimum zoom level
    /// at which the feature should be rendered.
    pub min_zoom_level_column_name: Option<String>,

    /// Name of the column containing maximum zoom level (optional)
    /// The column must be of type UInt8, representing the maximum zoom level
    /// at which the feature should be rendered.
    pub max_zoom_level_column_name: Option<String>,

    #[serde(flatten, skip_serializing)]
    pub unrecognized: UnrecognizedValues,
}

impl ConfigurationLivecycleHooks for GeoParquetSourceConfig {
    fn get_unrecognized_keys(&self) -> UnrecognizedKeys {
        self.unrecognized.keys().cloned().collect()
    }
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GeoParquetConfig {
    /// Default minimum zoom level for all sources (can be overridden per source)
    pub min_zoom: Option<u8>,

    /// Default maximum zoom level for all sources (can be overridden per source)
    pub max_zoom: Option<u8>,

    /// Default maximum features per tile for all sources (can be overridden per source)
    pub max_features_per_tile: Option<usize>,

    /// Default property filter for all sources (can be overridden per source)
    /// - Default (None or ["*"]): Include all properties
    /// - Allowlist mode: ["osm_id", "name"] - only include specified properties
    /// - Blocklist mode: ["!z_order"] - exclude specified properties (use "!" prefix)
    pub allowed_properties: Option<Vec<String>>,

    /// Default tile extent for all sources (can be overridden per source)
    /// Common values are 512, 1024, 2048, 4096 (default), or 8192.
    pub tile_extent: Option<u32>,

    /// Default minimum zoom level column name for all sources (can be overridden per source)
    /// The column must be of type UInt8, representing the minimum zoom level
    /// at which the feature should be rendered.
    pub min_zoom_level_column_name: Option<String>,

    /// Default maximum zoom level column name for all sources (can be overridden per source)
    /// The column must be of type UInt8, representing the maximum zoom level
    /// at which the feature should be rendered.
    pub max_zoom_level_column_name: Option<String>,

    /// Associative array of source configurations
    pub sources: Option<GeoParquetSources>,

    // if the key is in the allowed set, we assume it is there for a purpose
    // settings and unrecognized values are partitioned from each other in the init_parsing step
    #[serde(skip)]
    pub options: HashMap<String, String>,

    #[serde(flatten, skip_serializing)]
    pub unrecognized: UnrecognizedValues,
}

impl ConfigurationLivecycleHooks for GeoParquetConfig {
    fn finalize(&mut self) -> ConfigFileResult<()> {
        // if the key is in the allowed set, we assume it is there for a purpose
        // because of how serde(flatten) works, we need to collect all in one place and then
        // partition them into options and unrecognized keys
        //
        // If we don't do this, the error message is not clear enough
        self.partition_options_and_unrecognized();
        self.migrate_deprecated_keys();

        Ok(())
    }

    fn get_unrecognized_keys(&self) -> UnrecognizedKeys {
        let mut keys = self
            .unrecognized
            .keys()
            .cloned()
            .collect::<UnrecognizedKeys>();

        if let Some(sources) = &self.sources {
            for (source_id, source_config) in sources {
                keys.extend(
                    source_config
                        .get_unrecognized_keys()
                        .iter()
                        .map(|k| format!("sources.{source_id}.{k}")),
                );
            }
        }

        keys
    }
}

impl GeoParquetConfig {
    /// Partition options and unrecognized keys
    fn partition_options_and_unrecognized(&mut self) {
        for (key, value) in self.unrecognized.clone() {
            let key_could_configure_object_store =
                object_store::aws::AmazonS3ConfigKey::from_str(key.as_str()).is_ok()
                    || object_store::gcp::GoogleConfigKey::from_str(key.as_str()).is_ok()
                    || object_store::azure::AzureConfigKey::from_str(key.as_str()).is_ok()
                    || object_store::client::ClientConfigKey::from_str(key.as_str()).is_ok();
            if key_could_configure_object_store {
                self.unrecognized
                    .remove(&key)
                    .expect("key should exist in the hashmap");
                // a hashmap cannot contain duplicate keys => ignore the replaced value
                let _ = match value {
                    serde_yaml::Value::Bool(b) => self.options.insert(key.clone(), b.to_string()),
                    serde_yaml::Value::Number(n) => self.options.insert(key.clone(), n.to_string()),
                    serde_yaml::Value::String(s) => self.options.insert(key.clone(), s.clone()),
                    v => {
                        // warn early with better context
                        warn!(
                            "Ignoring unrecognized configuration key 'geoparquet.{key}': {v:?}. Only boolean, string or number values are allowed here. Please check your configuration file for typos."
                        );
                        None
                    }
                };
            }
        }
    }

    /// Migrates old, deprecated keys to their new equivalents or warns about removed keys.
    fn migrate_deprecated_keys(&mut self) {
        // Default allow_http to true with warning
        if !self.options.contains_key("allow_http") {
            warn!(
                "Defaulting `geoparquet.allow_http` to `true`. This is likely to become an error in the future for better security."
            );
            self.options
                .insert("allow_http".to_string(), true.to_string());
        }

        // AWS configuration migrations
        if let Ok(force_path_style) =
            std::env::var("AWS_S3_FORCE_PATH_STYLE").map(|v| v == "1" || v.to_lowercase() == "true")
        {
            let virtual_hosted_style_request = !force_path_style;
            self.migrate_aws_value(
                "Environment variable",
                "AWS_S3_FORCE_PATH_STYLE",
                "virtual_hosted_style_request",
                virtual_hosted_style_request.to_string(),
            );
        }

        for env in ["AWS_SKIP_CREDENTIALS", "AWS_NO_CREDENTIALS"] {
            if let Ok(skip_credentials) =
                std::env::var(env).map(|v| v == "1" || v.to_lowercase() == "true")
            {
                self.migrate_aws_value(
                    "Environment variable",
                    env,
                    "skip_signature",
                    skip_credentials.to_string(),
                );
            }
        }

        // lowercase(env_key) => new key
        for env_key in [
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_REGION",
        ] {
            if let Ok(var) = std::env::var(env_key) {
                let new_key_with_aws_prefix = env_key.to_lowercase();
                let new_key_without_aws_prefix = new_key_with_aws_prefix
                    .strip_prefix("aws_")
                    .expect("all our keys start with aws_");
                self.migrate_aws_value(
                    "Environment variable",
                    env_key,
                    new_key_without_aws_prefix,
                    var,
                );
            }
        }
    }

    fn migrate_aws_value(&mut self, r#type: &'static str, key: &str, new_key: &str, value: String) {
        let new_key_with_aws_prefix = format!("aws_{new_key}");
        if self.options.contains_key(new_key) {
            warn!(
                "{type} {key} is ignored in favor of the new configuration value geoparquet.{new_key}."
            );
        } else if self.options.contains_key(&new_key_with_aws_prefix) {
            warn!(
                "{type} {key} is ignored in favor of the new configuration value geoparquet.{new_key_with_aws_prefix}."
            );
        } else {
            warn!(
                "{type} {key} is deprecated. Please use geoparquet.{new_key} in the configuration file instead."
            );
            self.options.insert(new_key.to_string(), value);
        }
    }

    /// Get the effective min_zoom, considering both global and source-specific settings
    pub fn get_min_zoom(&self, source_config: &GeoParquetSourceConfig) -> Option<u8> {
        source_config.min_zoom.or(self.min_zoom)
    }

    /// Get the effective max_zoom, considering both global and source-specific settings
    pub fn get_max_zoom(&self, source_config: &GeoParquetSourceConfig) -> Option<u8> {
        source_config.max_zoom.or(self.max_zoom)
    }

    /// Get the effective max_features_per_tile, considering both global and source-specific settings
    pub fn get_max_features_per_tile(
        &self,
        source_config: &GeoParquetSourceConfig,
    ) -> Option<usize> {
        source_config
            .max_features_per_tile
            .or(self.max_features_per_tile)
    }

    /// Get the effective allowed_properties, considering both global and source-specific settings
    pub fn get_allowed_properties(
        &self,
        source_config: &GeoParquetSourceConfig,
    ) -> Option<Vec<String>> {
        source_config
            .allowed_properties
            .clone()
            .or_else(|| self.allowed_properties.clone())
    }

    /// Get the effective tile_extent, considering both global and source-specific settings
    pub fn get_tile_extent(&self, source_config: &GeoParquetSourceConfig) -> Option<u32> {
        source_config.tile_extent.or(self.tile_extent)
    }

    /// Get the effective min_zoom_level_column_name, considering both global and source-specific settings
    pub fn get_min_zoom_level_column_name(
        &self,
        source_config: &GeoParquetSourceConfig,
    ) -> Option<String> {
        source_config
            .min_zoom_level_column_name
            .clone()
            .or_else(|| self.min_zoom_level_column_name.clone())
    }

    /// Get the effective max_zoom_level_column_name, considering both global and source-specific settings
    pub fn get_max_zoom_level_column_name(
        &self,
        source_config: &GeoParquetSourceConfig,
    ) -> Option<String> {
        source_config
            .max_zoom_level_column_name
            .clone()
            .or_else(|| self.max_zoom_level_column_name.clone())
    }

    /// Parse URL or path to create object store reference
    fn parse_source_path(
        &self,
        id: &str,
        path: &PathBuf,
    ) -> MartinResult<(Box<dyn object_store::ObjectStore>, object_store::path::Path)> {
        // Try to parse as URL first
        if let Some(url) = Self::try_parse_url(path)? {
            trace!("GeoParquet source {id} will be loaded from URL {url}");
            let (store, path) = object_store::parse_url_opts(&url, &self.options)
                .map_err(|e| ConfigFileError::ObjectStoreUrlParsing(e, id.to_string()))?;
            Ok((store, path))
        } else {
            // Handle as local file path
            let path = path
                .canonicalize()
                .map_err(|e| ConfigFileError::IoError(e, path.clone()))?;
            let path = std::path::absolute(&path)
                .map_err(|e| ConfigFileError::IoError(e, path.clone()))?;

            let url = Url::from_file_path(&path)
                .or(Err(ConfigFileError::PathNotConvertibleToUrl(path.clone())))?;

            trace!(
                "GeoParquet source {id} ({}) will be loaded as {url}",
                path.display()
            );

            let (store, path) = object_store::parse_url_opts(&url, &self.options)
                .map_err(|e| ConfigFileError::ObjectStoreUrlParsing(e, id.to_string()))?;
            Ok((store, path))
        }
    }

    /// Check if a path is a glob pattern (ends with * or *.parquet)
    fn is_glob_pattern(path: &PathBuf) -> bool {
        if let Some(path_str) = path.to_str() {
            path_str.ends_with('*') || path_str.ends_with("*.parquet")
        } else {
            false
        }
    }

    /// Get base path for glob pattern by removing the glob suffix
    fn get_glob_base_path(path: &PathBuf) -> MartinResult<PathBuf> {
        let path_str = path
            .to_str()
            .ok_or_else(|| ConfigFileError::InvalidFilePath(path.clone()))?;

        // Remove trailing /* or /*.parquet or *
        let base_str = if path_str.ends_with("/*.parquet") {
            &path_str[..path_str.len() - 10]
        } else if path_str.ends_with("/*") {
            &path_str[..path_str.len() - 2]
        } else if path_str.ends_with("*.parquet") {
            &path_str[..path_str.len() - 9]
        } else if path_str.ends_with('*') {
            &path_str[..path_str.len() - 1]
        } else {
            path_str
        };

        Ok(PathBuf::from(base_str))
    }

    /// List all .parquet files in a directory using object_store
    async fn list_parquet_files(
        &self,
        store: &dyn object_store::ObjectStore,
        prefix: &object_store::path::Path,
    ) -> MartinResult<Vec<object_store::path::Path>> {
        let mut parquet_files = Vec::new();
        let mut list_stream = store.list(Some(prefix));

        while let Some(meta) = list_stream.try_next().await.map_err(|e| {
            ConfigFileError::IoError(
                std::io::Error::new(std::io::ErrorKind::Other, e.to_string()),
                PathBuf::from(prefix.to_string()),
            )
        })? {
            // Only include files with .parquet extension
            if meta.location.as_ref().ends_with(".parquet") {
                parquet_files.push(meta.location);
            }
        }

        Ok(parquet_files)
    }

    /// Try to parse a PathBuf as a URL
    fn try_parse_url(path: &PathBuf) -> MartinResult<Option<Url>> {
        if let Some(path_str) = path.to_str() {
            if let Ok(url) = Url::parse(path_str) {
                if url.scheme() != "file" {
                    return Ok(Some(url));
                }
            }
        }
        Ok(None)
    }

    /// Check if config is empty
    pub fn is_empty(&self) -> bool {
        self.sources.is_none() && self.get_unrecognized_keys().is_empty()
    }

    /// Resolve all configured GeoParquet sources
    pub async fn resolve_sources(&self) -> MartinResult<Vec<BoxedSource>> {
        let Some(sources) = &self.sources else {
            return Ok(Vec::new());
        };

        let mut results = Vec::new();

        for (id, source_config) in sources {
            // Check if this is a glob pattern
            if Self::is_glob_pattern(&source_config.path) {
                // Get base path for listing
                let base_path = Self::get_glob_base_path(&source_config.path)?;
                let (store, prefix) = self.parse_source_path(id, &base_path)?;

                info!(
                    "Scanning for GeoParquet files matching pattern: {}",
                    source_config.path.display()
                );

                // List all .parquet files in the directory
                let parquet_files = self.list_parquet_files(&*store, &prefix).await?;

                if parquet_files.is_empty() {
                    warn!(
                        "No .parquet files found matching pattern: {}",
                        source_config.path.display()
                    );
                    continue;
                }

                info!(
                    "Found {} parquet file(s) matching pattern {}",
                    parquet_files.len(),
                    source_config.path.display()
                );

                let min_zoom = self.get_min_zoom(source_config);
                let max_zoom = self.get_max_zoom(source_config);
                let max_features_per_tile = self.get_max_features_per_tile(source_config);
                let tile_extent = self.get_tile_extent(source_config);
                let min_zoom_level_column_name = self.get_min_zoom_level_column_name(source_config);
                let max_zoom_level_column_name = self.get_max_zoom_level_column_name(source_config);
                let allowed_properties = self.get_allowed_properties(source_config);

                info!(
                    "Configured aggregated GeoParquet source {id} from {} file(s) matching {} (min_zoom: {:?}, max_zoom: {:?}, max_features_per_tile: {:?}, tile_extent: {:?}, min_zoom_level_column_name: {:?}, max_zoom_level_column_name: {:?}, allowed_properties: {:?})",
                    parquet_files.len(),
                    source_config.path.display(),
                    min_zoom,
                    max_zoom,
                    max_features_per_tile,
                    tile_extent,
                    min_zoom_level_column_name,
                    max_zoom_level_column_name,
                    allowed_properties
                );

                // Create single aggregated source from all files
                // Re-parse to get fresh store instance
                let (agg_store, _) = self.parse_source_path(id, &base_path)?;

                let source = GeoParquetSource::new_with_paths(
                    id.clone(),
                    agg_store,
                    parquet_files,
                    min_zoom,
                    max_zoom,
                    max_features_per_tile,
                    tile_extent,
                    min_zoom_level_column_name,
                    max_zoom_level_column_name,
                    allowed_properties,
                )
                .await?;

                results.push(Box::new(source) as BoxedSource);
            } else {
                // Single file - existing behavior
                let (store, path) = self.parse_source_path(id, &source_config.path)?;

                let min_zoom = self.get_min_zoom(source_config);
                let max_zoom = self.get_max_zoom(source_config);
                let max_features_per_tile = self.get_max_features_per_tile(source_config);
                let tile_extent = self.get_tile_extent(source_config);
                let min_zoom_level_column_name = self.get_min_zoom_level_column_name(source_config);
                let max_zoom_level_column_name = self.get_max_zoom_level_column_name(source_config);
                let allowed_properties = self.get_allowed_properties(source_config);

                info!(
                    "Configured GeoParquet source {id} from {} (min_zoom: {:?}, max_zoom: {:?}, max_features_per_tile: {:?}, tile_extent: {:?}, min_zoom_level_column_name: {:?}, max_zoom_level_column_name: {:?}, allowed_properties: {:?})",
                    source_config.path.display(),
                    min_zoom,
                    max_zoom,
                    max_features_per_tile,
                    tile_extent,
                    min_zoom_level_column_name,
                    max_zoom_level_column_name,
                    allowed_properties
                );

                let source = GeoParquetSource::new_with_paths(
                    id.clone(),
                    store,
                    vec![path],
                    min_zoom,
                    max_zoom,
                    max_features_per_tile,
                    tile_extent,
                    min_zoom_level_column_name,
                    max_zoom_level_column_name,
                    allowed_properties,
                )
                .await?;

                results.push(Box::new(source) as BoxedSource);
            }
        }

        Ok(results)
    }
}
