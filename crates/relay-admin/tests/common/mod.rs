use serde::de::DeserializeOwned;
use serde::Serialize;
pub fn roundtrip<T: Serialize + DeserializeOwned + PartialEq>(value: &T, json: &str) {
    let parsed: T = serde_json::from_str(json).expect("parse");
    assert!(parsed == *value, "parsed value diverged");
    assert_eq!(serde_json::to_string(value).expect("encode"), json);
}
pub fn lock<T: Serialize + DeserializeOwned + PartialEq>(json: &str) {
    roundtrip(&serde_json::from_str::<T>(json).expect("parse"), json);
    reject_extra::<T>(json);
}
pub fn rejects<T: DeserializeOwned>(json: &str) {
    assert!(serde_json::from_str::<T>(json).is_err());
}
pub fn reject_extra<T: DeserializeOwned>(json: &str) {
    let mut value: serde_json::Value = serde_json::from_str(json).expect("json");
    value
        .as_object_mut()
        .expect("object")
        .insert("z".into(), serde_json::json!(1));
    rejects::<T>(&value.to_string());
}
