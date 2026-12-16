mod common;

#[test]
fn decompression_census_preserves_every_record() {
    common::check("decompress_budget");
}
