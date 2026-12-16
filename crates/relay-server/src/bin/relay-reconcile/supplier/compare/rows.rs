use super::{Error, Expected, Position};
use sqlx::{Connection, PgConnection};

async fn read(
    db: &mut PgConnection,
    [input, cached, output]: [Option<i64>; 3],
    channel: &str,
    status: Option<i16>,
    local: Option<bool>,
) -> Result<Expected, Error> {
    let row = sqlx::query(
        r#"SELECT $1::bigint AS input_tokens, $2::bigint AS cached_input_tokens,
                  $3::bigint AS output_tokens, $4::text AS channel,
                  $5::smallint AS status, $6::boolean AS local_rejection,
                  '{"channel":"p","cost":[1,0,2],"selling":[2,0,4]}'::text AS quote,
                  't'::text AS trace, 'model'::text AS upstream_model,
                  TRUE AS valid_pointer, TRUE AS current_attempt, TRUE AS same_terms,
                  'released'::text AS state, '0'::text AS revenue"#,
    )
    .bind(input)
    .bind(cached)
    .bind(output)
    .bind(channel)
    .bind(status)
    .bind(local)
    .fetch_one(db)
    .await
    .unwrap();
    Expected::read(&row)
}

#[tokio::test]
async fn usage_is_absent_or_a_complete_nonnegative_triple() {
    let mut db = PgConnection::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let missing = read(&mut db, [None; 3], "p", None, None).await.unwrap();
    assert_eq!(missing.tokens, None);
    assert!(!missing.local_rejection);
    for usage in [[0, 0, 0], [1, 2, 3]] {
        let row = read(&mut db, usage.map(Some), "p", Some(200), Some(false))
            .await
            .unwrap();
        assert_eq!(row.tokens, Some(usage.map(i64::unsigned_abs)));
        assert!(!row.local_rejection);
        assert!(row.position == Position::Current);
    }
    for index in 0..3 {
        for bad in [None, Some(-1)] {
            let mut usage = [Some(1); 3];
            usage[index] = bad;
            assert!(matches!(
                read(&mut db, usage, "p", Some(200), Some(false)).await,
                Err(Error::Database)
            ));
        }
    }
}

#[tokio::test]
async fn quote_channel_and_response_fields_must_agree_independently() {
    let mut db = PgConnection::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let row = read(&mut db, [None; 3], "p", Some(429), Some(true))
        .await
        .unwrap();
    assert_eq!(row.status, Some(429));
    assert!(row.local_rejection);
    for (channel, status, local) in [
        ("other", Some(429), Some(true)),
        ("p", None, Some(false)),
        ("p", Some(429), None),
    ] {
        assert!(matches!(
            read(&mut db, [None; 3], channel, status, local).await,
            Err(Error::Database)
        ));
    }
}
