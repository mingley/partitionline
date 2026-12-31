use super::*;

#[test]
fn update_features_client_checks_match_java() {
    let empty = Admin::reject_java_feature_updates(&[])
        .unwrap_err()
        .to_string();
    assert!(
        empty.contains("Feature updates can not be null or empty."),
        "{empty}"
    );
    let blank = Admin::reject_java_feature_updates(&[FeatureUpdate::new("  ", 1)])
        .unwrap_err()
        .to_string();
    assert!(
        blank.contains("Provided feature can not be empty."),
        "{blank}"
    );
    let unnamed = Admin::reject_java_feature_updates(&[FeatureUpdate::new("", 1)])
        .unwrap_err()
        .to_string();
    assert!(
        unnamed.contains("Provided feature can not be empty."),
        "{unnamed}"
    );
    Admin::reject_java_feature_updates(&[FeatureUpdate::new("metadata.version", 17)]).unwrap();
}
