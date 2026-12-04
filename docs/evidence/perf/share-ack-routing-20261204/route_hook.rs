// Instrumentation appended only to a scratch copy of src/share.rs.
/// A prepared acquisition index for the private measurement.
pub struct RouteFixture {
    acquisitions: AcquisitionMap,
    last: i64,
}

impl RouteFixture {
    /// Store one acquisition per offset, alternating delivery counts.
    pub async fn new(count: i64) -> Self {
        let mut acquisitions = AcquisitionMap::new();
        let topic = crate::consumer::TopicName::from("orders");
        for offset in 0..count {
            remember_acquisition(
                &mut acquisitions, &topic, 0, offset,
                Acquisition { node: 4, delivery_count: if offset % 2 == 0 { 1 } else { 2 }, expires_at: None }
            ).await;
        }
        Self { acquisitions, last: count - 1 }
    }

    /// Ask the production router to resolve a complete or one-offset-short history.
    pub async fn node(&self, missing: bool) -> Option<i32> {
        acquisition_node_for_range(&self.acquisitions, "orders", 0, 0, self.last + i64::from(missing))/*OPTIONAL_AWAIT*/
    }
}
