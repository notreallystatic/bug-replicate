use arrow::array::RecordBatch;
use arrow_schema::{
    Field, Schema,
    extension::{EXTENSION_TYPE_NAME_KEY, ExtensionType},
};
use datafusion::prelude::*;
use geo_types::line_string;
use geoarrow_array::{GeoArrowArray, builder::LineStringBuilder};
use geoarrow_schema::{LineStringType, Metadata};
use geodatafusion::udf::geo::measurement::Length;

use std::sync::Arc;

async fn run() {
    let ctx = SessionContext::new();
    ctx.register_udf(Length::new().into());

    let datatype = LineStringType::new(
        geoarrow_schema::Dimension::XY,
        Arc::new(Metadata::default()),
    )
    .data_type();
    let schema = Schema::new(vec![
        Field::new("geometry", datatype, false).with_metadata(
            [(
                EXTENSION_TYPE_NAME_KEY.to_owned(),
                LineStringType::NAME.to_owned(),
            )]
            .into_iter()
            .collect(),
        ),
    ]);
    let geoms = [
        line_string![
            (x: 0., y: 1.),
            (x: 1., y: 2.)
        ],
        line_string![
            (x: 3., y: 4.),
            (x: 5., y: 6.)
        ],
    ];
    let linestring_type = LineStringType::new(geoarrow_schema::Dimension::XY, Default::default())
        .with_coord_type(geoarrow_schema::CoordType::Separated);
    let linestring_array = LineStringBuilder::from_line_strings(&geoms, linestring_type).finish();
    let batch =
        RecordBatch::try_new(Arc::new(schema), vec![linestring_array.to_array_ref()]).unwrap();

    ctx.register_batch("t", batch).unwrap();

    let df = ctx
        .sql("WITH t1 as (SELECT * FROM t LIMIT 1) SELECT ST_LENGTH(t1.geometry) from t1;")
        .await
        .unwrap();

    let output_batches = df.collect().await.unwrap();
    println!("Output Batches: {:?}", output_batches);
}

fn main() {
    let result = run();
    futures::executor::block_on(result);
}
