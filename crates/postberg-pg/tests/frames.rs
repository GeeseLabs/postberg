// Copyright 2026 Yu Lei <leiysky@outlook.com>
//
// Licensed under the Goose Community License 1.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository.
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use exn::ResultExt;
use postberg_pg::*;
fn frame(s: &str, stream: bool) -> Frame {
    let b = hex::decode(s).unwrap();
    for n in 0..b.len() {
        assert!(decode(&b[..n], stream).is_err(), "{n}")
    }
    decode(&b, stream).unwrap()
}
// Captured using pg_logical_slot_get_binary_changes on PG 16, proto_version 2.
#[test]
fn wire_pg16() -> Result<()> {
    let f = |s| frame(s, false).event;
    let Event::Relation(rel) = f(
        "520000400a7075626c69630077697265006400030169640000000017ffffffff00740000000019ffffffff00620000000011ffffffff",
    ) else {
        panic!()
    };
    assert_eq!(rel.id, 16394);
    assert!(rel.columns[0].key);
    assert!(matches!(
        f("4200000000015404a800030597052b62d3000002df"),
        Event::Begin { xid: 735, .. }
    ));
    assert!(matches!(
        f("430000000000015404a8000000000154061800030597052b62d3"),
        Event::Commit { end: 0x1540618, .. }
    ));
    use PgValue::*;
    for (bytes, row) in [
        (
            "490000400a4e00036200000004ffffffd66200000001416200000002ff00",
            vec![I32(-42), Text("A".into()), Bytes(vec![255, 0])],
        ),
        (
            "490000400a4e0003740000000131740000000566697273746e",
            vec![I32(1), Text("first".into()), Null],
        ),
    ] {
        let Event::Insert { new, .. } = f(bytes) else {
            panic!()
        };
        assert_eq!(rel.values(&new)?, row);
    }
    let Event::Update { new, .. } = f("550000400a4e0003620000000400000001756200000003636174")
    else {
        panic!()
    };
    let row = rel.values(&new)?;
    assert_eq!(row, vec![I32(1), Unchanged, Bytes(b"cat".to_vec())]);
    assert!(rel.batch(&[row]).is_err());
    assert!(matches!(
        f("440000400a4b00036200000004ffffffd66e6e"),
        Event::Delete { key_only: true, .. }
    ));
    assert_eq!(
        f("5400000001000000400a"),
        Event::Truncate {
            relations: vec![rel.id],
            cascade: false,
            restart_identity: false
        }
    );
    assert_eq!(
        f("4d0100000000015404a874657374000000000178"),
        Event::Message {
            transactional: true,
            lsn: 0x15404a8,
            prefix: "test".into(),
            data: vec![120]
        }
    );
    Ok(())
}
#[test]
fn streaming() {
    assert_eq!(
        frame("53000002e401", false).event,
        Event::StreamStart {
            xid: 740,
            first: true
        }
    );
    let r = frame(
        "52000002e30000400a7075626c69630077697265006400030169640000000017ffffffff00740000000019ffffffff00620000000011ffffffff",
        true,
    );
    assert_eq!(r.xid, Some(739));
    assert!(matches!(r.event, Event::Relation(_)));
    let i = frame(
        "49000002e40000400a4e00036200000004000007d36200000001626e",
        true,
    );
    assert_eq!(i.xid, Some(740));
    assert!(matches!(i.event, Event::Insert { .. }));
    assert_eq!(frame("45", true).event, Event::StreamStop);
    assert!(matches!(
        frame(
            "63000002e40000000000015d346000000000015d349000030597060dc6b4",
            false
        )
        .event,
        Event::StreamCommit {
            xid: 740,
            end: 0x15d3490,
            ..
        }
    ));
    assert_eq!(
        frame("41000002e5000002e5", false).event,
        Event::StreamAbort {
            xid: 741,
            subxid: 741
        }
    );
}
#[test]
fn typed_batch() -> Result<()> {
    let mut rel = Relation {
        id: 1,
        namespace: "public".into(),
        name: "test".into(),
        identity: b'd',
        columns: vec![],
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let mut row = vec![];
    for (oid, text, binary) in [
        (16, "t", "01"),
        (21, "-1", "ffff"),
        (23, "42", "0000002a"),
        (20, "1", "0000000000000001"),
        (700, "1", "3f800000"),
        (701, "-1", "bff0000000000000"),
        (1700, "-123.45", "0002000040000002007b1194"),
        (25, "a", "61"),
        (1043, "a", "61"),
        (17, "\\xff", "ff"),
        (1082, "2000-01-01", "00000000"),
        (1114, "2000-01-01 00:00:00", "0000000000000000"),
        (1184, "2000-01-01 01:00:00+01", "0000000000000000"),
        (
            2950,
            "00000000-0000-0000-0000-000000000000",
            "00000000000000000000000000000000",
        ),
        (114, "{}", "7b7d"),
        (3802, "{}", "017b7d"),
    ] {
        let c = Column {
            name: oid.to_string(),
            oid,
            typmod: (12 << 16) + 6,
            id: rel.columns.len() as i32 + 1,
            key: false,
            attnum: 0,
            initial_default: None,
        };
        let v = c.value(&Datum::Text(text.into()))?;
        assert_eq!(
            v,
            c.value(&Datum::Binary(
                hex::decode(binary).or_raise(|| PgError::new("decode fixture hex"))?
            ))?,
            "oid {oid}"
        );
        row.push(v);
        rel.columns.push(c);
    }
    let batch = rel.batch(&[row.clone(), vec![PgValue::Null; row.len()]])?;
    assert_eq!(rel.row(&batch, 0)?, row);
    assert_eq!(rel.row(&batch, 1)?, vec![PgValue::Null; row.len()]);
    Ok(())
}

#[test]
fn copy_binary_fixture() -> Result<()> {
    let Event::Relation(rel)=frame("520000400a7075626c69630077697265006400030169640000000017ffffffff00740000000019ffffffff00620000000011ffffffff",false).event else{panic!()};
    let b = hex::decode(
        "5047434f50590aff0d0a000000000000000000000300000004ffffffd6ffffffff00000002ff00ffff",
    )
    .or_raise(|| PgError::new("decode COPY binary fixture"))?;
    assert_eq!(
        copy_binary(&rel, &b)?,
        vec![vec![
            PgValue::I32(-42),
            PgValue::Null,
            PgValue::Bytes(vec![255, 0])
        ]]
    );
    for n in 0..b.len() {
        assert!(copy_binary(&rel, &b[..n]).is_err())
    }
    Ok(())
}

#[test]
fn full_and_key_only_old_tuples() {
    for (kind, key_only) in [(b'O', false), (b'K', true)] {
        let mut data = b"U\0\0\0\x01K\0\x01t\0\0\0\x011N\0\x01t\0\0\0\x012".to_vec();
        data[5] = kind;
        assert_eq!(
            decode(&data, false).unwrap().event,
            Event::Update {
                rel: 1,
                key_only,
                old: Some(vec![Datum::Text("1".into())]),
                new: vec![Datum::Text("2".into())]
            }
        );
    }
    for b in [
        &b"?"[..],
        b"Egarbage",
        b"T\xff\xff\xff\xff\0",
        b"I\0\0\0\x01N\0\x01t\xff\xff\xff\xff",
    ] {
        assert!(decode(b, false).is_err())
    }
}
