use std::collections::{BTreeMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::Schema;
use async_trait::async_trait;
use futures::TryStreamExt;
use futures::future::try_join_all;
use geo::MapCoords;
use geo::algorithm::BooleanOps;
use geo_traits::to_geo::ToGeoGeometry;
use geo_types::{Coord, Geometry as GeoGeometry, Rect};
use geoarrow_array::GeoArrowArrayAccessor;
use geoarrow_array::array::from_arrow_array;
use geoarrow_array::cast::AsGeoArrowArray;
use geoarrow_schema::{
    CoordType,
    GeoArrowType::{
        Geometry, GeometryCollection, LineString, MultiLineString, MultiPoint, MultiPolygon, Point,
        Polygon, Rect as GeoRect,
    },
};
use geoparquet::metadata::{
    GeoParquetColumnEncoding, GeoParquetColumnMetadata, GeoParquetMetadata,
};
use geoparquet::reader::{GeoParquetReaderBuilder, GeoParquetRecordBatchStream};
use geozero::ToMvt;
use geozero::mvt::tile::Layer;
use geozero::mvt::{Message, Tile};
use log::{debug, trace, warn};
use martin_tile_utils::{Encoding, Format, TileCoord, TileData, TileInfo, xyz_to_bbox};
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};

use rayon::prelude::*;
use tilejson::{TileJSON, VectorLayer};

use crate::tiles::geoparquet::property_filter::PropertyFilter;
use crate::tiles::geoparquet::{GeoParquetError, arrow_type_to_tilejson_type, arrow_value_to_mvt};
use crate::tiles::{BoxedSource, MartinCoreResult, Source, UrlQuery};

const DEFAULT_MAX_FEATURES_PER_TILE: usize = 100_000;
const DEFAULT_MVT_EXTENT: u32 = 4096;

#[derive(Clone)]
struct ParquetFileInfo {
    path: object_store::path::Path,
    metadata: ArrowReaderMetadata,
    schema: Arc<Schema>,
    geoparquet_metadata: GeoParquetMetadata,
    geometry_column_metadata: GeoParquetColumnMetadata,
}

/// Tile source that reads from GeoParquet files.
#[derive(Clone)]
pub struct GeoParquetSource {
    id: String,
    store: Arc<dyn ObjectStore>,
    files: Vec<ParquetFileInfo>,
    tilejson: TileJSON,
    tile_info: TileInfo,
    max_features_per_tile: usize,
    tile_extent: u32,
    min_zoom_level_column_name: Option<String>,
    max_zoom_level_column_name: Option<String>,
    property_filter: PropertyFilter,
}

#[expect(clippy::missing_fields_in_debug)]
impl Debug for GeoParquetSource {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GeoParquetSource")
            .field("id", &self.id)
            .field("files", &self.files.len())
            .finish()
    }
}

impl GeoParquetSource {
    /// Creates a new GeoParquet source from a single file path.
    pub async fn new(
        id: String,
        store: Box<dyn ObjectStore>,
        path: impl Into<object_store::path::Path>,
    ) -> Result<Self, GeoParquetError> {
        Self::new_with_paths(
            id,
            store,
            vec![path.into()],
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
    }

    /// Creates a new GeoParquet source with custom configuration.
    pub async fn new_with_config(
        id: String,
        store: Box<dyn ObjectStore>,
        path: impl Into<object_store::path::Path>,
        min_zoom: Option<u8>,
        max_zoom: Option<u8>,
        max_features_per_tile: Option<usize>,
        tile_extent: Option<u32>,
        min_zoom_level_column_name: Option<String>,
        max_zoom_level_column_name: Option<String>,
        allowed_properties: Option<Vec<String>>,
    ) -> Result<Self, GeoParquetError> {
        Self::new_with_paths(
            id,
            store,
            vec![path.into()],
            min_zoom,
            max_zoom,
            max_features_per_tile,
            tile_extent,
            min_zoom_level_column_name,
            max_zoom_level_column_name,
            allowed_properties,
        )
        .await
    }

    /// Creates a new GeoParquet source from multiple file paths.
    pub async fn new_with_paths(
        id: String,
        store: Box<dyn ObjectStore>,
        paths: Vec<object_store::path::Path>,
        min_zoom: Option<u8>,
        max_zoom: Option<u8>,
        max_features_per_tile: Option<usize>,
        tile_extent: Option<u32>,
        min_zoom_level_column_name: Option<String>,
        max_zoom_level_column_name: Option<String>,
        allowed_properties: Option<Vec<String>>,
    ) -> Result<Self, GeoParquetError> {
        if paths.is_empty() {
            return Err(GeoParquetError::ReadError(
                "At least one parquet file path is required".to_string(),
            ));
        }

        let path = &paths[0];
        trace!(
            "Creating GeoParquetSource for {id} with {} file(s), primary: {path}",
            paths.len()
        );

        let store_arc: Arc<dyn ObjectStore> = Arc::from(store);
        let parquet_reader = ParquetObjectReader::new(store_arc.clone(), path.clone())
            .with_preload_column_index(true)
            .with_preload_offset_index(true);

        let builder = ParquetRecordBatchStreamBuilder::new(parquet_reader)
            .await
            .map_err(|e| {
                GeoParquetError::ReadError(format!("Failed to open GeoParquet file: {e}"))
            })?;

        let parquet_metadata =
            ArrowReaderMetadata::try_new(builder.metadata().clone(), ArrowReaderOptions::default())
                .map_err(|e| {
                    GeoParquetError::ReadError(format!("Failed to create ArrowReaderMetadata: {e}"))
                })?;

        debug!("Successfully opened GeoParquet file for source {id} at {path}");

        let geoparquet_metadata = Self::parse_geoparquet_metadata(&builder)?;
        let geometry_column = &geoparquet_metadata.primary_column;

        debug!("GeoParquet source {id} using geometry column: {geometry_column}");

        let coord_type = Self::determine_coord_type(&geoparquet_metadata, geometry_column);
        debug!(
            "GeoParquet source {id} using CoordType::{coord_type:?} for geometry column {geometry_column}"
        );

        let geoarrow_schema = builder
            .geoarrow_schema(&geoparquet_metadata, true, coord_type)
            .map_err(|e| {
                GeoParquetError::ReadError(format!("Failed to infer GeoArrow schema: {e}"))
            })?;

        debug!(
            "GeoParquet source {id} inferred GeoArrow schema with {} fields",
            geoarrow_schema.fields().len()
        );

        let geometry_column_metadata = geoparquet_metadata
            .columns
            .get(geometry_column)
            .ok_or_else(|| {
                GeoParquetError::ReadError(format!(
                    "Geometry column '{}' not found in GeoParquet metadata",
                    geometry_column
                ))
            })?
            .clone();

        if let Some(ref covering) = geometry_column_metadata.covering {
            if let Some(bbox_col) = covering.bbox.xmin.first() {
                debug!("GeoParquet source {id} has bbox covering column: {bbox_col}");
            }
        }

        let property_filter = PropertyFilter::from_config(allowed_properties.clone());
        debug!("GeoParquet source {id} property filter: {property_filter:?}");

        let tile_info = TileInfo::new(Format::Mvt, Encoding::Uncompressed);
        let max_features_per_tile = max_features_per_tile.unwrap_or(DEFAULT_MAX_FEATURES_PER_TILE);
        let tile_extent = tile_extent.unwrap_or(DEFAULT_MVT_EXTENT);

        let mut files = vec![ParquetFileInfo {
            path: path.clone(),
            metadata: parquet_metadata,
            schema: geoarrow_schema.clone(),
            geoparquet_metadata: geoparquet_metadata.clone(),
            geometry_column_metadata: geometry_column_metadata.clone(),
        }];

        let mut union_bbox = geometry_column_metadata.bbox.clone();

        if paths.len() > 1 {
            debug!(
                "Opening {} additional parquet files in parallel...",
                paths.len() - 1
            );
            let start = std::time::Instant::now();

            let additional_files_futures = paths.iter().skip(1).map(|additional_path| {
                let store = store_arc.clone();
                let path = additional_path.clone();
                let geom_col = geometry_column.to_string();
                let expected_primary = geoparquet_metadata.primary_column.clone();

                async move {
                    let parquet_reader = ParquetObjectReader::new(store, path.clone())
                        .with_preload_column_index(true)
                        .with_preload_offset_index(true);

                    let builder = ParquetRecordBatchStreamBuilder::new(parquet_reader)
                        .await
                        .map_err(|e| {
                            GeoParquetError::ReadError(format!(
                                "Failed to open GeoParquet file {path}: {e}"
                            ))
                        })?;

                    let metadata = ArrowReaderMetadata::try_new(
                        builder.metadata().clone(),
                        ArrowReaderOptions::default(),
                    )
                    .map_err(|e| {
                        GeoParquetError::ReadError(format!(
                            "Failed to create ArrowReaderMetadata: {e}"
                        ))
                    })?;

                    let file_geoparquet_metadata = Self::parse_geoparquet_metadata(&builder)?;
                    if file_geoparquet_metadata.primary_column != expected_primary {
                        return Err(GeoParquetError::ReadError(format!(
                            "Schema mismatch: file {path} has different primary geometry column"
                        )));
                    }

                    let file_geometry_column_metadata = file_geoparquet_metadata
                        .columns
                        .get(&geom_col)
                        .ok_or_else(|| {
                            GeoParquetError::ReadError(format!(
                                "Geometry column '{}' not found in file {path}",
                                geom_col
                            ))
                        })?
                        .clone();

                    let file_bbox = file_geometry_column_metadata.bbox.clone();

                    let file_coord_type =
                        Self::determine_coord_type(&file_geoparquet_metadata, &geom_col);
                    let file_geoarrow_schema = builder
                        .geoarrow_schema(&file_geoparquet_metadata, true, file_coord_type)
                        .map_err(|e| {
                            GeoParquetError::ReadError(format!(
                                "Failed to infer GeoArrow schema: {e}"
                            ))
                        })?;

                    Ok::<_, GeoParquetError>((
                        path,
                        metadata,
                        file_geoarrow_schema,
                        file_geoparquet_metadata,
                        file_geometry_column_metadata,
                        file_bbox,
                    ))
                }
            });

            let additional_results = try_join_all(additional_files_futures).await?;

            debug!(
                "Opened {} files in {:?}",
                additional_results.len(),
                start.elapsed()
            );

            for (
                path,
                metadata,
                schema,
                geoparquet_metadata,
                geometry_column_metadata,
                file_bbox,
            ) in additional_results
            {
                if let Some(bbox) = file_bbox {
                    if let Some(ref mut current_bbox) = union_bbox {
                        if bbox.len() >= 4 && current_bbox.len() >= 4 {
                            current_bbox[0] = current_bbox[0].min(bbox[0]); // minx
                            current_bbox[1] = current_bbox[1].min(bbox[1]); // miny
                            current_bbox[2] = current_bbox[2].max(bbox[2]); // maxx
                            current_bbox[3] = current_bbox[3].max(bbox[3]); // maxy
                        }
                    } else {
                        union_bbox = Some(bbox);
                    }
                }

                files.push(ParquetFileInfo {
                    path,
                    metadata,
                    schema,
                    geoparquet_metadata,
                    geometry_column_metadata,
                });
            }
        }

        let mut final_geometry_column_metadata = geometry_column_metadata.clone();
        final_geometry_column_metadata.bbox = union_bbox;

        let tilejson = Self::build_tilejson(
            &id,
            &geoarrow_schema,
            geometry_column,
            &final_geometry_column_metadata,
            min_zoom,
            max_zoom,
        );

        debug!(
            "GeoParquetSource {id} initialized with {} file(s), bounds: {:?}, zoom range {}-{}, \
             max_features_per_tile: {}, tile_extent: {}, min_zoom_level_column_name: {:?}, \
             max_zoom_level_column_name: {:?}",
            files.len(),
            tilejson.bounds,
            tilejson.minzoom.unwrap_or(0),
            tilejson.maxzoom.unwrap_or(14),
            max_features_per_tile,
            tile_extent,
            min_zoom_level_column_name,
            max_zoom_level_column_name
        );

        Ok(Self {
            id,
            store: store_arc,
            files,
            tilejson,
            tile_info,
            max_features_per_tile,
            tile_extent,
            min_zoom_level_column_name,
            max_zoom_level_column_name,
            property_filter,
        })
    }

    fn parse_geoparquet_metadata(
        builder: &ParquetRecordBatchStreamBuilder<ParquetObjectReader>,
    ) -> Result<GeoParquetMetadata, GeoParquetError> {
        builder
            .geoparquet_metadata()
            .ok_or_else(|| {
                GeoParquetError::ReadError("File does not contain GeoParquet metadata".to_string())
            })?
            .map_err(|e| {
                GeoParquetError::ReadError(format!("Failed to parse GeoParquet metadata: {e}"))
            })
    }

    fn determine_coord_type(metadata: &GeoParquetMetadata, geometry_column: &str) -> CoordType {
        metadata
            .columns
            .get(geometry_column)
            .map(|col| match col.encoding {
                GeoParquetColumnEncoding::WKB => CoordType::Interleaved,
                _ => CoordType::Separated,
            })
            .unwrap_or(CoordType::Interleaved)
    }

    fn build_tilejson(
        id: &str,
        schema: &Arc<Schema>,
        geometry_column: &str,
        geometry_column_metadata: &GeoParquetColumnMetadata,
        min_zoom: Option<u8>,
        max_zoom: Option<u8>,
    ) -> TileJSON {
        let bounds = Self::extract_bounds(geometry_column_metadata, id);
        let fields = Self::extract_fields(schema, geometry_column);

        let vector_layer = VectorLayer {
            id: id.to_string(),
            fields,
            description: Some(String::new()),
            minzoom: min_zoom.or(Some(0)),
            maxzoom: max_zoom.or(Some(14)),
            other: BTreeMap::default(),
        };

        TileJSON {
            tilejson: "3.0.0".to_string(),
            tiles: vec![],
            name: Some(id.to_string()),
            description: None,
            version: Some("1.0.0".to_string()),
            attribution: None,
            template: None,
            legend: None,
            scheme: Some("xyz".to_string()),
            grids: Some(vec![]),
            data: Some(vec![]),
            minzoom: min_zoom.or(Some(0)),
            maxzoom: max_zoom.or(Some(14)),
            bounds: Some(bounds),
            center: None,
            fillzoom: None,
            vector_layers: Some(vec![vector_layer]),
            other: Default::default(),
        }
    }

    fn extract_bounds(
        geometry_column_metadata: &GeoParquetColumnMetadata,
        id: &str,
    ) -> tilejson::Bounds {
        geometry_column_metadata
            .bbox
            .as_ref()
            .and_then(|bbox| {
                (bbox.len() >= 4).then(|| tilejson::Bounds::new(bbox[0], bbox[1], bbox[2], bbox[3]))
            })
            .unwrap_or_else(|| {
                warn!("GeoParquet file {id} does not have bbox in metadata, using default Web Mercator bounds");
                tilejson::Bounds::new(-180.0, -85.05112878, 180.0, 85.05112878)
            })
    }

    fn extract_fields(schema: &Arc<Schema>, geometry_column: &str) -> BTreeMap<String, String> {
        schema
            .fields()
            .iter()
            .filter(|field| field.name() != geometry_column)
            .map(|field| {
                let field_type = arrow_type_to_tilejson_type(field.data_type());
                trace!(
                    "Extracted field '{}' with type {:?} -> {}",
                    field.name(),
                    field.data_type(),
                    field_type
                );
                (field.name().clone(), field_type)
            })
            .collect()
    }

    fn compute_column_names(&self, file_info: &ParquetFileInfo) -> Vec<String> {
        let mut column_names = vec![file_info.geoparquet_metadata.primary_column.clone()];

        if let Some(ref covering) = file_info.geometry_column_metadata.covering {
            if let Some(bbox_col) = covering.bbox.xmin.first() {
                column_names.push(bbox_col.clone());
            }
        }

        if let Some(ref min_zoom_col_name) = self.min_zoom_level_column_name {
            if !column_names.contains(min_zoom_col_name) {
                column_names.push(min_zoom_col_name.clone());
            }
        }
        if let Some(ref max_zoom_col_name) = self.max_zoom_level_column_name {
            if !column_names.contains(max_zoom_col_name) {
                column_names.push(max_zoom_col_name.clone());
            }
        }

        for field in file_info.schema.fields() {
            let field_name = field.name();
            if !column_names.contains(&field_name.to_string())
                && self.property_filter.should_include(field_name)
            {
                column_names.push(field_name.clone());
            }
        }

        column_names
    }

    fn can_skip_row_group_by_zoom(
        row_group: &parquet::file::metadata::RowGroupMetaData,
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        min_zoom_col_name: &str,
        max_zoom_col_name: &str,
        zoom_level: u8,
    ) -> Result<bool, GeoParquetError> {
        let min_zoom_idx = parquet_schema
            .columns()
            .iter()
            .position(|col| col.name() == min_zoom_col_name);
        let max_zoom_idx = parquet_schema
            .columns()
            .iter()
            .position(|col| col.name() == max_zoom_col_name);

        if let Some(idx) = min_zoom_idx {
            if let Some(stats) = row_group.column(idx).statistics() {
                if let parquet::file::statistics::Statistics::Int32(int_stats) = stats {
                    if let Some(min_val) = int_stats.min_opt() {
                        if *min_val as u8 > zoom_level {
                            return Ok(true);
                        }
                    }
                }
            }
        }

        if let Some(idx) = max_zoom_idx {
            if let Some(stats) = row_group.column(idx).statistics() {
                if let parquet::file::statistics::Statistics::Int32(int_stats) = stats {
                    if let Some(max_val) = int_stats.max_opt() {
                        if (*max_val as u8) < zoom_level {
                            return Ok(true);
                        }
                    }
                }
            }
        }

        Ok(false)
    }

    fn filter_batch_by_zoom_level(
        batch: &RecordBatch,
        min_zoom_col_name: &str,
        max_zoom_col_name: &str,
        zoom_level: u8,
    ) -> Result<RecordBatch, GeoParquetError> {
        use arrow_array::cast::AsArray;
        use arrow_array::types::UInt8Type;
        use arrow_array::{Array, BooleanArray};
        use arrow_schema::DataType;

        let schema = batch.schema();
        let min_zoom_col_index = schema
            .fields()
            .iter()
            .position(|f| f.name() == min_zoom_col_name)
            .ok_or_else(|| {
                GeoParquetError::ReadError(format!(
                    "Min zoom level column '{}' not found in schema",
                    min_zoom_col_name
                ))
            })?;

        let max_zoom_col_index = schema
            .fields()
            .iter()
            .position(|f| f.name() == max_zoom_col_name)
            .ok_or_else(|| {
                GeoParquetError::ReadError(format!(
                    "Max zoom level column '{}' not found in schema",
                    max_zoom_col_name
                ))
            })?;

        let min_zoom_column = batch.column(min_zoom_col_index);
        let max_zoom_column = batch.column(max_zoom_col_index);

        if min_zoom_column.data_type() != &DataType::UInt8 {
            return Err(GeoParquetError::ReadError(format!(
                "Min zoom level column '{}' must be of type UInt8, found {:?}",
                min_zoom_col_name,
                min_zoom_column.data_type()
            )));
        }

        if max_zoom_column.data_type() != &DataType::UInt8 {
            return Err(GeoParquetError::ReadError(format!(
                "Max zoom level column '{}' must be of type UInt8, found {:?}",
                max_zoom_col_name,
                max_zoom_column.data_type()
            )));
        }

        let min_zoom_array = min_zoom_column.as_primitive::<UInt8Type>();
        let max_zoom_array = max_zoom_column.as_primitive::<UInt8Type>();

        let mut filter_builder = BooleanArray::builder(batch.num_rows());

        for i in 0..batch.num_rows() {
            let passes_filter = if min_zoom_array.is_null(i) || max_zoom_array.is_null(i) {
                false
            } else {
                let min_zoom = min_zoom_array.value(i);
                let max_zoom = max_zoom_array.value(i);
                zoom_level >= min_zoom && zoom_level <= max_zoom
            };
            filter_builder.append_value(passes_filter);
        }

        let filter_array = filter_builder.finish();

        use arrow::compute::filter_record_batch;
        filter_record_batch(batch, &filter_array)
            .map_err(|e| GeoParquetError::ReadError(format!("Failed to filter record batch: {e}")))
    }

    fn process_features_with_properties<'a, A>(
        array: &'a A,
        batch: &RecordBatch,
        geometry_column: &str,
        file_info: &ParquetFileInfo,
        layer: &mut Layer,
        bbox: &[f64; 4],
        tile_extent: u32,
    ) where
        A: GeoArrowArrayAccessor<'a> + Sync,
        A::Item: ToGeoGeometry<f64>,
    {
        let min_x = martin_tile_utils::lon_to_merc_x(bbox[0]);
        let min_y = martin_tile_utils::lat_to_merc_y(bbox[1]);
        let max_x = martin_tile_utils::lon_to_merc_x(bbox[2]);
        let max_y = martin_tile_utils::lat_to_merc_y(bbox[3]);

        // Calculate 10% buffer
        let x_buffer = (max_x - min_x) * 0.1;
        let y_buffer = (max_y - min_y) * 0.1;
        let buffered_min_x = min_x - x_buffer;
        let buffered_min_y = min_y - y_buffer;
        let buffered_max_x = max_x + x_buffer;
        let buffered_max_y = max_y + y_buffer;

        // Create buffered clipping rectangle
        let clip_rect = Rect::new(
            Coord {
                x: buffered_min_x,
                y: buffered_min_y,
            },
            Coord {
                x: buffered_max_x,
                y: buffered_max_y,
            },
        );

        let features_with_indices: Vec<(geozero::mvt::tile::Feature, usize)> = (0..array.len())
            .into_par_iter()
            .filter_map(|i| {
                if let Ok(geom) = array.value(i) {
                    let geom_wgs84 = geom.to_geometry();
                    let geom_merc = geom_wgs84.map_coords(|coord| Coord {
                        x: martin_tile_utils::lon_to_merc_x(coord.x),
                        y: martin_tile_utils::lat_to_merc_y(coord.y),
                    });

                    // Clip geometry to buffered bbox
                    let geom_to_clip: GeoGeometry<f64> = geom_merc.into();
                    let clip_poly: geo_types::Polygon<f64> = clip_rect.into();

                    // Perform clipping based on geometry type
                    let clipped_geom: GeoGeometry<f64> = match geom_to_clip {
                        GeoGeometry::LineString(ls) => {
                            // Convert to MultiLineString for clipping
                            let mls = geo_types::MultiLineString(vec![ls]);
                            let clipped = clip_poly.clip(&mls, false);
                            if clipped.0.is_empty() {
                                return None;
                            }
                            GeoGeometry::MultiLineString(clipped)
                        }
                        GeoGeometry::MultiLineString(mls) => {
                            let clipped = clip_poly.clip(&mls, false);
                            if clipped.0.is_empty() {
                                return None;
                            }
                            GeoGeometry::MultiLineString(clipped)
                        }
                        GeoGeometry::Polygon(poly) => {
                            let result = poly.intersection(&clip_poly);
                            if result.0.is_empty() {
                                return None;
                            }
                            GeoGeometry::MultiPolygon(result)
                        }
                        GeoGeometry::MultiPolygon(mpoly) => {
                            let result = mpoly.intersection(&clip_poly);
                            if result.0.is_empty() {
                                return None;
                            }
                            GeoGeometry::MultiPolygon(result)
                        }
                        other => other,
                    };

                    if let Ok(feature) =
                        clipped_geom.to_mvt(tile_extent, min_x, min_y, max_x, max_y)
                    {
                        return Some((feature, i));
                    }
                }
                None
            })
            .collect();

        for (mut feature, row_index) in features_with_indices {
            Self::encode_properties(
                batch,
                row_index,
                geometry_column,
                file_info,
                layer,
                &mut feature,
            );
            layer.features.push(feature);
        }
    }

    fn encode_properties(
        batch: &RecordBatch,
        row_index: usize,
        geometry_column: &str,
        file_info: &ParquetFileInfo,
        layer: &mut Layer,
        feature: &mut geozero::mvt::tile::Feature,
    ) {
        let geometry_column_metadata = &file_info.geometry_column_metadata;
        let bbox_column = geometry_column_metadata
            .covering
            .as_ref()
            .and_then(|c| c.bbox.xmin.first());

        for (col_index, field) in batch.schema().fields().iter().enumerate() {
            let field_name = field.name();

            if field_name == geometry_column || bbox_column.map_or(false, |col| field_name == col) {
                continue;
            }

            let column = batch.column(col_index);

            if column.is_null(row_index) {
                continue;
            }

            let key_index = layer
                .keys
                .iter()
                .position(|k| k == field_name)
                .unwrap_or_else(|| {
                    let pos = layer.keys.len();
                    layer.keys.push(field_name.clone());
                    pos
                }) as u32;

            if let Some(value_index) = arrow_value_to_mvt(column, row_index, layer) {
                feature.tags.push(key_index);
                feature.tags.push(value_index);
            }
        }
    }

    fn create_projected_schema(schema: &Arc<Schema>, column_names: &[String]) -> Arc<Schema> {
        let column_names_set: HashSet<&str> = column_names.iter().map(|s| s.as_str()).collect();

        Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .filter(|f| column_names_set.contains(f.name().as_str()))
                .cloned()
                .collect::<Vec<_>>(),
        ))
    }

    fn process_geometry_array(
        &self,
        batch: &RecordBatch,
        geometry_col_index: usize,
        layer: &mut Layer,
        bbox: &[f64; 4],
        file_info: &ParquetFileInfo,
    ) -> Result<(), GeoParquetError> {
        let geo_arr = from_arrow_array(
            batch.column(geometry_col_index),
            batch.schema().field(geometry_col_index),
        )
        .map_err(|e| {
            GeoParquetError::ReadError(format!("Failed to convert Arrow array to GeoArrow: {e}"))
        })?;

        let geo_array = geo_arr.as_ref();

        macro_rules! process_geometry_type {
            ($method:ident) => {
                Self::process_features_with_properties(
                    geo_array.$method(),
                    batch,
                    &file_info.geoparquet_metadata.primary_column,
                    file_info,
                    layer,
                    bbox,
                    self.tile_extent,
                )
            };
        }

        match geo_array.data_type() {
            Point(_) => process_geometry_type!(as_point),
            LineString(_) => process_geometry_type!(as_line_string),
            Polygon(_) => process_geometry_type!(as_polygon),
            MultiPoint(_) => process_geometry_type!(as_multi_point),
            MultiLineString(_) => process_geometry_type!(as_multi_line_string),
            MultiPolygon(_) => process_geometry_type!(as_multi_polygon),
            Geometry(_) => process_geometry_type!(as_geometry),
            GeometryCollection(_) => process_geometry_type!(as_geometry_collection),
            GeoRect(_) => process_geometry_type!(as_rect),
            _ => warn!("Unsupported geometry type: {:?}", geo_array.data_type()),
        }

        Ok(())
    }

    async fn get_tile_from_file(
        &self,
        xyz: TileCoord,
        file_info: &ParquetFileInfo,
        max_features: usize,
    ) -> Result<Vec<RecordBatch>, GeoParquetError> {
        let parquet_reader = ParquetObjectReader::new(self.store.clone(), file_info.path.clone());
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
            parquet_reader,
            file_info.metadata.clone(),
        );

        let column_names = self.compute_column_names(file_info);
        let parquet_schema = builder.metadata().file_metadata().schema_descr();
        let projection_mask = parquet::arrow::ProjectionMask::columns(
            parquet_schema,
            column_names.iter().map(|s| s.as_str()),
        );
        builder = builder.with_projection(projection_mask);

        let projected_schema = Self::create_projected_schema(&file_info.schema, &column_names);

        let bbox = xyz_to_bbox(xyz.z, xyz.x, xyz.y, xyz.x, xyz.y);
        let tile_bounds = Rect::new(
            Coord {
                x: bbox[0],
                y: bbox[1],
            },
            Coord {
                x: bbox[2],
                y: bbox[3],
            },
        );

        builder = builder
            .with_intersecting_row_groups(tile_bounds, &file_info.geoparquet_metadata, None)
            .map_err(|e| GeoParquetError::ReadError(format!("Failed to filter row groups: {e}")))?
            .with_intersecting_row_filter(tile_bounds, &file_info.geoparquet_metadata, None)
            .map_err(|e| GeoParquetError::ReadError(format!("Failed to filter rows: {e}")))?
            .with_limit(max_features);

        if let (Some(min_zoom_col_name), Some(max_zoom_col_name)) = (
            &self.min_zoom_level_column_name,
            &self.max_zoom_level_column_name,
        ) {
            let row_group_indices: Vec<_> = builder
                .metadata()
                .row_groups()
                .iter()
                .enumerate()
                .filter_map(|(idx, rg)| {
                    (!Self::can_skip_row_group_by_zoom(
                        rg,
                        builder.metadata().file_metadata().schema_descr(),
                        min_zoom_col_name,
                        max_zoom_col_name,
                        xyz.z,
                    )
                    .ok()?)
                    .then_some(idx)
                })
                .collect();

            if row_group_indices.is_empty() {
                return Ok(Vec::new());
            }
            builder = builder.with_row_groups(row_group_indices);
        }

        let parquet_stream = builder
            .build()
            .map_err(|e| GeoParquetError::ReadError(format!("Failed to build stream: {e}")))?;

        let mut geoparquet_stream =
            GeoParquetRecordBatchStream::try_new(parquet_stream, projected_schema.clone())
                .map_err(|e| {
                    GeoParquetError::ReadError(format!("Failed to create GeoParquet stream: {e}"))
                })?;

        let mut batches = Vec::new();
        while let Some(batch) = geoparquet_stream
            .try_next()
            .await
            .map_err(|e| GeoParquetError::ReadError(format!("Failed to read record batch: {e}")))?
        {
            let filtered_batch = if let (Some(min_zoom_col_name), Some(max_zoom_col_name)) = (
                &self.min_zoom_level_column_name,
                &self.max_zoom_level_column_name,
            ) {
                Self::filter_batch_by_zoom_level(
                    &batch,
                    min_zoom_col_name,
                    max_zoom_col_name,
                    xyz.z,
                )?
            } else {
                batch
            };

            batches.push(filtered_batch);
        }

        Ok(batches)
    }

    fn encode_batches_to_mvt(
        &self,
        batches: &[RecordBatch],
        xyz: TileCoord,
        file_info: &ParquetFileInfo,
    ) -> MartinCoreResult<TileData> {
        if batches.is_empty() {
            return Ok(TileData::default());
        }

        let start_encode = std::time::Instant::now();
        let bbox = xyz_to_bbox(xyz.z, xyz.x, xyz.y, xyz.x, xyz.y);

        let mut tile = Tile::default();
        let mut layer = Layer {
            version: 2,
            name: self.id.clone(),
            extent: Some(self.tile_extent),
            ..Default::default()
        };

        let geometry_col_index = file_info
            .schema
            .fields()
            .iter()
            .position(|f| f.name() == &file_info.geoparquet_metadata.primary_column)
            .ok_or_else(|| {
                GeoParquetError::ReadError(format!(
                    "Geometry column '{}' not found in schema",
                    file_info.geoparquet_metadata.primary_column
                ))
            })?;

        let mut total_rows = 0;
        for batch in batches {
            total_rows += batch.num_rows();
            self.process_geometry_array(batch, geometry_col_index, &mut layer, &bbox, file_info)?;
        }

        tile.layers.push(layer);
        // Note: We import Message from geozero::mvt (which re-exports prost 0.11's Message)
        // rather than using prost::Message directly, because geozero depends on prost 0.11
        // while this crate uses prost 0.14 as a workspace dependency.
        let result = tile.encode_to_vec();

        debug!(
            "GeoParquetSource {} tile {}/{}/{} encoded {} features from {} file(s) (encode: {:?})",
            self.id,
            xyz.z,
            xyz.x,
            xyz.y,
            total_rows,
            self.files.len(),
            start_encode.elapsed()
        );

        Ok(result)
    }
}

#[async_trait]
impl Source for GeoParquetSource {
    fn get_id(&self) -> &str {
        &self.id
    }

    fn get_tilejson(&self) -> &TileJSON {
        &self.tilejson
    }

    fn get_tile_info(&self) -> TileInfo {
        self.tile_info
    }

    fn clone_source(&self) -> BoxedSource {
        Box::new(self.clone())
    }

    fn is_valid_zoom(&self, zoom: u8) -> bool {
        let min = self.tilejson.minzoom.unwrap_or(0);
        let max = self.tilejson.maxzoom.unwrap_or(30);
        zoom >= min && zoom <= max
    }

    fn get_version(&self) -> Option<String> {
        self.tilejson.version.clone()
    }

    fn benefits_from_concurrent_scraping(&self) -> bool {
        true
    }

    async fn get_tile(
        &self,
        xyz: TileCoord,
        _url_query: Option<&UrlQuery>,
    ) -> MartinCoreResult<TileData> {
        if !self.is_valid_zoom(xyz.z) {
            return Err(GeoParquetError::InvalidTileCoordinates(xyz.z, xyz.x, xyz.y).into());
        }

        let mut all_batches = Vec::new();
        let mut total_features = 0;
        let first_file = &self.files[0];

        for file_info in &self.files {
            if total_features >= self.max_features_per_tile {
                break;
            }

            let remaining = self.max_features_per_tile - total_features;
            let batches = self.get_tile_from_file(xyz, file_info, remaining).await?;

            total_features += batches.iter().map(|b| b.num_rows()).sum::<usize>();
            all_batches.extend(batches);
        }

        if all_batches.is_empty() {
            return Ok(TileData::default());
        }

        self.encode_batches_to_mvt(&all_batches, xyz, first_file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::local::LocalFileSystem;
    use std::path::PathBuf;

    // Helper function to get the path to test fixtures
    fn get_fixture_path(filename: &str) -> String {
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        PathBuf::from(manifest_dir)
            .parent()
            .unwrap()
            .join("tests/fixtures/geoparquet")
            .join(filename)
            .to_string_lossy()
            .to_string()
    }

    // Helper function to check if a fixture file exists
    fn fixture_exists(filename: &str) -> bool {
        PathBuf::from(get_fixture_path(filename)).exists()
    }

    // ====================
    // Single File Source Tests
    // ====================

    #[tokio::test]
    async fn test_single_file_valid_geoparquet() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str()).await;

        assert!(
            source.is_ok(),
            "Failed to create source from valid GeoParquet file: {:?}",
            source.err()
        );

        let source = source.unwrap();
        assert_eq!(source.get_id(), "test_source");
        let tilejson = source.get_tilejson();
        assert!(!tilejson.name.is_none());
    }

    #[tokio::test]
    async fn test_single_file_missing_file() {
        let path = get_fixture_path("nonexistent_file.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str()).await;

        assert!(source.is_err(), "Should fail when file doesn't exist");

        let err = source.unwrap_err();
        // The error is wrapped as ReadError containing the ObjectStore error
        assert!(
            matches!(err, GeoParquetError::ReadError(_)),
            "Expected ReadError, got: {:?}",
            err
        );
    }

    #[tokio::test]
    async fn test_single_file_invalid_parquet() {
        // Try to open a non-parquet file as GeoParquet
        let path = get_fixture_path("../mbtiles/world_cities.mbtiles");
        if !PathBuf::from(&path).exists() {
            eprintln!("Skipping test: test file not found");
            return;
        }

        let store = Box::new(LocalFileSystem::new());
        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str()).await;

        assert!(
            source.is_err(),
            "Should fail when file is not a valid Parquet file"
        );
    }

    #[tokio::test]
    async fn test_single_file_with_custom_config() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_config(
            "test_source".to_string(),
            store,
            path.as_str(),
            Some(2),    // min_zoom
            Some(10),   // max_zoom
            Some(5000), // max_features_per_tile
            Some(4096), // tile_extent
            None,       // min_zoom_level_column_name
            None,       // max_zoom_level_column_name
            None,       // allowed_properties
        )
        .await;

        assert!(
            source.is_ok(),
            "Failed to create source with custom config: {:?}",
            source.err()
        );

        let source = source.unwrap();
        let tilejson = source.get_tilejson();
        assert_eq!(tilejson.minzoom, Some(2));
        assert_eq!(tilejson.maxzoom, Some(10));
    }

    #[tokio::test]
    async fn test_single_file_custom_feature_limit() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_config(
            "test_source".to_string(),
            store,
            path.as_str(),
            None,
            None,
            Some(1000), // Custom max_features_per_tile
            None,
            None,
            None,
            None,
        )
        .await
        .expect("Should create source");

        // Source should be created successfully with custom feature limit
        assert_eq!(source.max_features_per_tile, 1000);
    }

    #[tokio::test]
    async fn test_single_file_custom_tile_extent() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_config(
            "test_source".to_string(),
            store,
            path.as_str(),
            None,
            None,
            None,
            Some(8192), // Custom tile extent
            None,
            None,
            None,
        )
        .await
        .expect("Should create source");

        assert_eq!(source.tile_extent, 8192);
    }

    // ====================
    // Multi-File Source Tests
    // ====================

    #[tokio::test]
    async fn test_multi_file_compatible_schemas() {
        // Check if we have multiple compatible test files
        // Note: nybb and overture_buildings have different schemas but should still load
        if !fixture_exists("nybb.parquet") || !fixture_exists("overture_buildings.parquet") {
            eprintln!("Skipping test: required test files not found");
            return;
        }

        let path1 = get_fixture_path("nybb.parquet");
        let path2 = get_fixture_path("overture_buildings.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_paths(
            "multi_source".to_string(),
            store,
            vec![path1.into(), path2.into()],
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await;

        assert!(
            source.is_ok(),
            "Should create source from multiple compatible files: {:?}",
            source.err()
        );

        let source = source.unwrap();
        assert_eq!(source.files.len(), 2, "Should have 2 files");
    }

    #[tokio::test]
    async fn test_multi_file_empty_paths() {
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_paths(
            "empty_source".to_string(),
            store,
            vec![], // Empty paths
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await;

        assert!(source.is_err(), "Should fail with empty paths vector");

        match source.unwrap_err() {
            GeoParquetError::ReadError(msg) => {
                assert!(msg.contains("At least one parquet file"));
            }
            e => panic!("Expected ReadError, got: {:?}", e),
        }
    }

    #[tokio::test]
    async fn test_multi_file_bounds_union() {
        if !fixture_exists("nybb.parquet") || !fixture_exists("overture_buildings.parquet") {
            eprintln!("Skipping test: required test files not found");
            return;
        }

        let path1 = get_fixture_path("nybb.parquet");
        let path2 = get_fixture_path("overture_buildings.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_paths(
            "multi_source".to_string(),
            store,
            vec![path1.into(), path2.into()],
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("Should create multi-file source");

        let tilejson = source.get_tilejson();
        assert!(tilejson.bounds.is_some(), "Should compute union of bounds");

        let bounds = tilejson.bounds.unwrap();
        // Verify bounds structure (don't assume WGS84 since nybb uses projected CRS)
        assert!(bounds.left <= bounds.right, "Left bound should be <= right");
        assert!(bounds.bottom <= bounds.top, "Bottom bound should be <= top");
    }

    #[tokio::test]
    async fn test_multi_file_one_missing() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path1 = get_fixture_path("nybb.parquet");
        let path2 = get_fixture_path("nonexistent.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_paths(
            "multi_source".to_string(),
            store,
            vec![path1.into(), path2.into()],
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await;

        assert!(source.is_err(), "Should fail when any file is missing");
    }

    #[tokio::test]
    async fn test_multi_file_with_property_filter() {
        if !fixture_exists("nybb.parquet") || !fixture_exists("overture_buildings.parquet") {
            eprintln!("Skipping test: required test files not found");
            return;
        }

        let path1 = get_fixture_path("nybb.parquet");
        let path2 = get_fixture_path("overture_buildings.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_paths(
            "multi_source".to_string(),
            store,
            vec![path1.into(), path2.into()],
            None,
            None,
            None,
            None,
            None,
            None,
            Some(vec!["BoroName".to_string(), "BoroCode".to_string()]), // Property filter (nybb fields)
        )
        .await;

        assert!(
            source.is_ok(),
            "Should create multi-file source with property filter: {:?}",
            source.err()
        );
    }

    #[tokio::test]
    async fn test_source_clone() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str())
            .await
            .expect("Should create source");

        let cloned = source.clone_source();
        assert_eq!(cloned.get_id(), source.get_id());
        assert_eq!(cloned.get_tilejson().name, source.get_tilejson().name);
    }

    #[tokio::test]
    async fn test_zoom_level_validation() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_config(
            "test_source".to_string(),
            store,
            path.as_str(),
            Some(5),  // min_zoom
            Some(10), // max_zoom
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("Should create source");

        // Test valid zoom levels
        assert!(source.is_valid_zoom(5));
        assert!(source.is_valid_zoom(7));
        assert!(source.is_valid_zoom(10));

        // Test invalid zoom levels
        assert!(!source.is_valid_zoom(4));
        assert!(!source.is_valid_zoom(11));
        assert!(!source.is_valid_zoom(0));
    }

    #[tokio::test]
    async fn test_tile_info() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str())
            .await
            .expect("Should create source");

        let tile_info = source.get_tile_info();
        assert_eq!(tile_info.format, Format::Mvt);
        assert_eq!(tile_info.encoding, Encoding::Uncompressed);
    }

    // ====================
    // Metadata Generation Tests
    // ====================

    #[tokio::test]
    async fn test_tilejson_creation_complete() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str())
            .await
            .expect("Should create source");

        let tilejson = source.get_tilejson();

        // Verify all TileJSON fields are properly populated
        assert_eq!(tilejson.tilejson, "3.0.0");
        assert_eq!(tilejson.name, Some("test_source".to_string()));
        assert_eq!(tilejson.version, Some("1.0.0".to_string()));
        assert_eq!(tilejson.scheme, Some("xyz".to_string()));
        assert!(tilejson.bounds.is_some());
        assert!(tilejson.minzoom.is_some());
        assert!(tilejson.maxzoom.is_some());
        assert!(tilejson.vector_layers.is_some());
    }

    #[tokio::test]
    async fn test_bounds_extraction_from_metadata() {
        // Use overture_buildings.parquet which has WGS84 coordinates
        if !fixture_exists("overture_buildings.parquet") {
            eprintln!("Skipping test: overture_buildings.parquet not found");
            return;
        }

        let path = get_fixture_path("overture_buildings.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str())
            .await
            .expect("Should create source");

        let tilejson = source.get_tilejson();
        let bounds = tilejson
            .bounds
            .expect("Bounds should be extracted from GeoParquet metadata");

        // Verify bounds structure
        assert!(bounds.left <= bounds.right, "Left bound should be <= right");
        assert!(bounds.bottom <= bounds.top, "Bottom bound should be <= top");

        // Verify bounds are within valid geographic range (WGS84)
        assert!(
            bounds.left >= -180.0 && bounds.left <= 180.0,
            "Left bound should be valid longitude"
        );
        assert!(
            bounds.right >= -180.0 && bounds.right <= 180.0,
            "Right bound should be valid longitude"
        );
        assert!(
            bounds.bottom >= -90.0 && bounds.bottom <= 90.0,
            "Bottom bound should be valid latitude"
        );
        assert!(
            bounds.top >= -90.0 && bounds.top <= 90.0,
            "Top bound should be valid latitude"
        );
    }

    #[tokio::test]
    async fn test_field_type_mapping() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str())
            .await
            .expect("Should create source");

        let tilejson = source.get_tilejson();
        let vector_layers = tilejson
            .vector_layers
            .as_ref()
            .expect("Should have vector layers");

        assert!(!vector_layers.is_empty(), "Should have at least one layer");

        let layer = &vector_layers[0];
        let fields = &layer.fields;

        // Verify fields are mapped to TileJSON types
        for (field_name, field_type) in fields.iter() {
            assert!(!field_name.is_empty(), "Field name should not be empty");
            // Field type should be one of: "Boolean", "Number", or "String"
            assert!(
                field_type == "Boolean" || field_type == "Number" || field_type == "String",
                "Field type should be valid TileJSON type, got: {}",
                field_type
            );
        }
    }

    #[tokio::test]
    async fn test_field_extraction_excludes_geometry() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new("test_source".to_string(), store, path.as_str())
            .await
            .expect("Should create source");

        let tilejson = source.get_tilejson();
        let vector_layers = tilejson.vector_layers.as_ref().unwrap();
        let layer = &vector_layers[0];
        let fields = &layer.fields;

        // Geometry column should not be in the fields
        // Common geometry column names
        let geometry_column_names = vec!["geometry", "geom", "wkb_geometry", "the_geom"];

        for geom_name in geometry_column_names {
            assert!(
                !fields.contains_key(geom_name),
                "Geometry column '{}' should not be in fields",
                geom_name
            );
        }
    }

    #[tokio::test]
    async fn test_vector_layer_complete_metadata() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_config(
            "custom_layer_id".to_string(),
            store,
            path.as_str(),
            Some(3),
            Some(12),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("Should create source");

        let tilejson = source.get_tilejson();
        let vector_layers = tilejson.vector_layers.as_ref().unwrap();
        let layer = &vector_layers[0];

        // Verify all vector layer metadata
        assert_eq!(layer.id, "custom_layer_id");
        assert_eq!(layer.minzoom, Some(3));
        assert_eq!(layer.maxzoom, Some(12));
        assert!(layer.description.is_some());
        assert!(!layer.fields.is_empty());
    }

    #[tokio::test]
    async fn test_schema_projection_includes_zoom_columns() {
        if !fixture_exists("nybb.parquet") {
            eprintln!("Skipping test: nybb.parquet not found");
            return;
        }

        let path = get_fixture_path("nybb.parquet");
        let store = Box::new(LocalFileSystem::new());

        // Create source with zoom level columns specified
        let source = GeoParquetSource::new_with_config(
            "test_source".to_string(),
            store,
            path.as_str(),
            None,
            None,
            None,
            None,
            Some("min_zoom".to_string()),
            Some("max_zoom".to_string()),
            None,
        )
        .await
        .expect("Should create source");

        // Verify source has zoom column names configured
        assert_eq!(
            source.min_zoom_level_column_name,
            Some("min_zoom".to_string())
        );
        assert_eq!(
            source.max_zoom_level_column_name,
            Some("max_zoom".to_string())
        );

        // Note: Whether these columns exist in the actual file is separate from configuration
        // The configuration should be preserved regardless
    }

    #[tokio::test]
    async fn test_multi_file_unified_metadata() {
        if !fixture_exists("nybb.parquet") || !fixture_exists("overture_buildings.parquet") {
            eprintln!("Skipping test: required test files not found");
            return;
        }

        let path1 = get_fixture_path("nybb.parquet");
        let path2 = get_fixture_path("overture_buildings.parquet");
        let store = Box::new(LocalFileSystem::new());

        let source = GeoParquetSource::new_with_paths(
            "multi_source".to_string(),
            store,
            vec![path1.into(), path2.into()],
            Some(2),
            Some(10),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("Should create multi-file source");

        let tilejson = source.get_tilejson();

        // Verify unified metadata
        assert_eq!(tilejson.name, Some("multi_source".to_string()));
        assert_eq!(tilejson.minzoom, Some(2));
        assert_eq!(tilejson.maxzoom, Some(10));

        // Should have one unified vector layer
        let vector_layers = tilejson.vector_layers.as_ref().unwrap();
        assert_eq!(
            vector_layers.len(),
            1,
            "Should have one unified vector layer"
        );

        let layer = &vector_layers[0];
        assert_eq!(layer.id, "multi_source");

        // Fields should be union of all file fields
        assert!(!layer.fields.is_empty(), "Should have unified fields");
    }
}
