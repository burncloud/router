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

#[test]
fn control_is_a_file_containing_one_bounded_object() {
    use super::super::{authorize, Command, Error};
    let dir = std::env::temp_dir().join(format!("relay-statement-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("test.json");
    let check = |p: &std::path::Path| {
        authorize(
            Command::Supplier {
                statement: sample(),
                signature: "bad".into(),
            },
            Some(p),
        )
    };
    assert!(matches!(check(&dir), Err(Error::Config)));
    let mut body =
        json!({"public_key":"example","statement_id":"s","channel":"c","from_ms":1,"until_ms":2})
            .to_string()
            .into_bytes();
    for size in [8191, 8192, 8193, 8194] {
        body.resize(size, b' ');
        std::fs::write(&path, &body).unwrap();
        if size <= 8192 {
            assert!(matches!(check(&path), Err(Error::Invalid)));
        } else {
            assert!(matches!(check(&path), Err(Error::Config)));
        }
    }
    std::fs::write(&path, br#"["example","s","c",1,2]"#).unwrap();
    assert!(matches!(check(&path), Err(Error::Config)));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn statement_constraints_reject_one_invalid_field_at_a_time() {
    let raw: serde_json::Value = serde_json::from_str(&sample()).unwrap();
    for (path, value) in [
        ("/schema", json!("other")),
        ("/currency", json!("EUR")),
        ("/channel", json!("channel?")),
        ("/statement_id", json!("")),
        ("/from_ms", json!(-1)),
        ("/until_ms", json!(1)),
        ("/until_ms", json!(0)),
        ("/lines/0/id", json!("a".repeat(129))),
        ("/lines/0/model", json!("")),
        ("/lines/0/model", json!("a".repeat(257))),
        ("/lines/0/model", json!("line\nbreak")),
        (
            "/lines/0/trace",
            json!("bf6695ff-4cf2-3efa-ad27-d58af7a29235"),
        ),
    ] {
        let mut value_in = raw.clone();
        *value_in.pointer_mut(path).unwrap() = value;
        let bill: Bill = serde_json::from_value(value_in).unwrap();
        assert!(validate(&bill).is_err(), "{path}");
    }
    assert!(super::id(&"a".repeat(128)));
    assert!(super::id("ABC.:/_-9"));
    let trace = "bf6695ff-4cf2-4efa-ad27-d58af7a29235";
    for (index, byte) in [(8, "a"), (19, "7"), (0, "A"), (1, "x")] {
        let mut bad = trace.to_owned();
        bad.replace_range(index..=index, byte);
        assert!(!super::uuid(&bad), "{bad}");
    }
    let mut object = raw;
    object["lines"] = json!(vec![object["lines"][0].clone(); 4096]);
    let mut bill: Bill = serde_json::from_value(object.clone()).unwrap();
    object["lines"].as_array_mut().unwrap().push(json!({"id":"overflow","trace":trace,"model":"m","input_tokens":0,"cached_input_tokens":0,"output_tokens":0,"cost_nanos":"0"}));
    assert!(serde_json::from_value::<Bill>(object).is_err());
    for (i, line) in bill.lines.iter_mut().enumerate() {
        line.id = format!("line-{i}");
        line.trace = format!("bf6695ff-4cf2-4efa-ad27-{i:012x}");
    }
    validate(&bill).unwrap();
    let mut extra = serde_json::from_str::<Bill>(&sample())
        .unwrap()
        .lines
        .pop()
        .unwrap();
    extra.id = "last".into();
    bill.lines.push(extra);
    assert!(validate(&bill).is_err());
}

#[test]
fn binary_values_require_exact_lowercase_hex_pairs() {
    assert_eq!(super::unhex::<3>("0a9fbc").unwrap(), [10, 159, 188]);
    for byte in 0..=u8::MAX {
        assert_eq!(super::unhex::<1>(&hex(&[byte])).unwrap(), [byte]);
    }
    for bad in ["1", "8888", "GG", "é", "AF", "1x", "1A", "+1", "-1", "g0"] {
        assert!(super::unhex::<1>(bad).is_err());
    }
}

#[test]
fn statement_can_start_at_the_epoch() {
    let mut bill: Bill = serde_json::from_str(&sample()).unwrap();
    bill.from_ms = 0;
    bill.until_ms = 1;
    validate(&bill).unwrap();
    bill.from_ms = -1;
    assert!(matches!(validate(&bill), Err(super::Error::Invalid)));
}
