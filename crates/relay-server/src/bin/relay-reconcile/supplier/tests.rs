use super::{authenticate, charge, validate, Bill, Control, Line};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;
use std::fmt::Write as _;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        write!(&mut s, "{b:02x}").unwrap();
        s
    })
}

fn sample() -> String {
    json!({"schema":"burncloud.supplier.v1","statement_id":"ABC-7","channel":"alpha","currency":"USD","from_ms":1,"until_ms":20,
        "lines":[{"id":"item-1","trace":"bf6695ff-4cf2-4efa-ad27-d58af7a29235","model":"m","input_tokens":10,
        "cached_input_tokens":3,"output_tokens":7,"cost_nanos":"98750"}]}).to_string()
}
#[test]
fn authentication_binds_every_byte_and_an_independent_scope() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[5_u8; 32]).unwrap();
    let raw = sample();
    let sig = hex(key.sign(raw.as_bytes()).as_ref());
    let public = hex(key.public_key().as_ref());
    let control = || Control {
        public_key: public.clone(),
        statement_id: "ABC-7".into(),
        channel: "alpha".into(),
        from_ms: 1,
        until_ms: 20,
    };
    assert!(authenticate(&raw, &sig, &control()).is_ok());
    assert!(authenticate(&(raw.clone() + " "), &sig, &control()).is_err());
    for bad in [
        Control {
            public_key: "00".repeat(32),
            ..control()
        },
        Control {
            statement_id: "ABC-8".into(),
            ..control()
        },
        Control {
            channel: "beta".into(),
            ..control()
        },
        Control {
            from_ms: 2,
            ..control()
        },
        Control {
            until_ms: 21,
            ..control()
        },
    ] {
        assert!(authenticate(&raw, &sig, &bad).is_err());
    }
    assert!(authenticate(&raw, &sig[1..], &control()).is_err());
}

#[test]
fn reject_duplicate_lines_invalid_amounts_and_noncanonical_ids() {
    let raw = sample();
    let bill = || serde_json::from_str::<Bill>(&raw).unwrap();
    for field in ["id", "trace"] {
        let mut input = bill();
        let mut next = bill().lines.pop().unwrap();
        if field == "id" {
            next.trace.replace_range(..1, "a");
        } else {
            next.id = "line2".into();
        }
        input.lines.push(next);
        assert!(validate(&input).is_err());
    }
    for bad in ["", "-1", "01", "1.0", " 1", "1e5", "18446744073709551616"] {
        let mut input = bill();
        input.lines[0].cost_nanos = bad.into();
        assert!(validate(&input).is_err());
    }
    for bad in [
        "x",
        "AAAAAAAA-AAAA-4AAA-AAAA-AAAAAAAAAAAA",
        "00000000-0000-0000-0000-000000000000",
    ] {
        let mut input = bill();
        input.lines[0].trace = bad.into();
        assert!(validate(&input).is_err());
    }
    let mut input = bill();
    input.lines[0].input_tokens = i64::MAX.unsigned_abs() + 1;
    assert!(validate(&input).is_err());
    assert!(
        serde_json::from_str::<Bill>(&raw.replace("\"USD\"", "\"USD\",\"currency\":\"USD\""))
            .is_err()
    );
    assert!(serde_json::from_str::<Line>(&raw).is_err());
}

#[test]
fn billing_rounds_once_and_uses_normal_price_when_no_cached_rate() {
    assert_eq!(charge([1, 1, 1], [1, 0, 1]).unwrap(), 1);
    assert_eq!(charge([1, 1, 1], [1_000_000, 0, 2_000_000]).unwrap(), 4);
    assert_eq!(
        charge([10, 3, 7], [2_500_000_000, 1_250_000_000, 10_000_000_000]).unwrap(),
        98_750
    );
    assert!(charge([1, 1, 1], [1, 2, 1]).is_err());
    assert!(charge([u64::MAX; 3], [u64::MAX; 3]).is_err());
}

#[test]
fn signed_line_is_a_named_object_not_a_positional_array() {
    let mut data: serde_json::Value = serde_json::from_str(&sample()).unwrap();
    data["lines"] = json!([[
        "item-1",
        "bf6695ff-4cf2-4efa-ad27-d58af7a29235",
        "m",
        10,
        3,
        7,
        "98750"
    ]]);
    assert!(serde_json::from_str::<Bill>(&data.to_string()).is_err());
}
