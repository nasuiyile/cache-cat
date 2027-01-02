//! ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]

use super::zrange::{ZRangeParams, ZRangeSpec, parse_score_bound_with};
use super::zrevrange::{execute_reverse_range, parse_reverse_options};
use crate::error::{CacheCatError, ProtocolError};
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::ReadRaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::read_operation::ReadOperation;
use crate::utils::parse_f64;
use async_trait::async_trait;

pub struct ZRevRangeByScoreCommand;

impl ReadRaftCommand for ZRevRangeByScoreCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        let [_, key, max, min, options @ ..] = items else {
            return Err(ProtocolError::WrongArgCount("zrevrangebyscore"));
        };
        let key = key
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;
        let (with_scores, limit) = parse_reverse_options(options)?;
        // Redis validates options, then the lower and upper bounds in that
        // order. The replicated ZRangeSpec keeps the original max, min order.
        let second = parse_score_bound_with(min, range_number)?;
        let first = parse_score_bound_with(max, range_number)?;
        Ok(ReadOperation::ZRange(ZRangeParams {
            key,
            spec: ZRangeSpec::Score { first, second },
            reverse: true,
            limit,
            with_scores,
        }))
    }
}

#[async_trait]
impl Command for ZRevRangeByScoreCommand {
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError> {
        execute_reverse_range(self, client, items, server).await
    }
}

fn range_number(bytes: &[u8]) -> Option<f64> {
    parse_f64(bytes).or_else(|| legacy_number(bytes))
}

/// Redis 6.2/7 zslParseRange checks only the byte where strtod stopped
/// and NaN. An empty C string consequently denotes zero, even after '('.
#[cold]
fn legacy_number(bytes: &[u8]) -> Option<f64> {
    let bytes = bytes.split(|&b| b == 0).next()?;
    if bytes.is_empty() {
        return Some(0.0);
    }
    let start = bytes
        .iter()
        .position(|b| !matches!(b, b' ' | b'\t'..=b'\r'))?;
    let bytes = &bytes[start..];
    let unsigned = bytes
        .strip_prefix(b"-")
        .or_else(|| bytes.strip_prefix(b"+"))
        .unwrap_or(bytes);
    if let [b'0', b'x' | b'X', hex @ ..] = unsigned {
        let value = hex_number(hex)?;
        return Some(if bytes[0] == b'-' { -value } else { value });
    }
    parse_f64(bytes)
}

/// Hexadecimal strtod accepts an optional binary exponent. Keep a bounded
/// significand and a sticky bit so even long inputs round once to binary64.
fn hex_number(hex: &[u8]) -> Option<f64> {
    use rustc_apfloat::ieee::{Double, X87DoubleExtended};
    use rustc_apfloat::{Float, FloatConvert};

    let mut parts = hex.splitn(2, |b| matches!(b, b'p' | b'P'));
    let mut significand = 0u64;
    let mut scale = 0i64;
    let mut point = false;
    let mut digits = false;
    for &byte in parts.next()? {
        if byte == b'.' && !point {
            point = true;
            continue;
        }
        let digit = u64::from(char::from(byte).to_digit(16)?);
        digits = true;
        if point {
            scale -= 4;
        }
        if significand <= u64::MAX >> 4 {
            significand = (significand << 4) | digit;
        } else {
            significand |= u64::from(digit != 0);
            scale += 4;
        }
    }
    if !digits {
        return None;
    }
    if let Some(exp) = parts.next() {
        let (negative, exp) = match exp {
            [b'-', rest @ ..] => (true, rest),
            [b'+', rest @ ..] => (false, rest),
            _ => (false, exp),
        };
        if exp.is_empty() {
            return None;
        }
        let mut exponent = 0i64;
        for &b in exp {
            let digit = char::from(b).to_digit(10)?;
            exponent = exponent.saturating_mul(10).saturating_add(i64::from(digit));
        }
        scale = scale.saturating_add(if negative { -exponent } else { exponent });
    }
    // All 64 bits fit exactly in the software significand. Beyond these
    // exponents every nonzero significand overflows or rounds to zero.
    let exact = X87DoubleExtended::from_u128(significand.into())
        .value
        .scalbn(scale.clamp(-2048, 2048) as i32);
    let rounded: Double = exact.convert(&mut false).value;
    Some(f64::from_bits(rounded.to_bits() as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocha::EntrySnapshot;
    use crate::protocol::raft_command::{RaftCommand, RaftCommandFactory};
    use crate::raft::types::core::mocha::core::MyValue;
    use crate::raft::types::core::mocha::read_command::ReadCommand;
    use crate::raft::types::core::value_object::ValueObject;
    use crate::raft::types::entry::request::Operation;
    use bytes::Bytes;

    fn args(parts: &[&'static str]) -> Vec<Value> {
        parts
            .iter()
            .map(|s| Value::BulkString(Some((*s).into())))
            .collect()
    }

    fn params(parts: &[&'static str]) -> Result<ZRangeParams, ProtocolError> {
        let op = ZRevRangeByScoreCommand.read_operation(&args(parts))?;
        let ReadOperation::ZRange(query) = op else {
            panic!("expected a range read")
        };
        Ok(query)
    }

    #[test]
    fn zrevrangebyscore_uses_the_same_log_bytes_as_zrange_rev_byscore() {
        let factory = RaftCommandFactory::init_lua();
        let key = Value::BulkString(Some(Bytes::from_static(b"z\0\xff")));
        let mut request = args(&[
            "zRevRangeByScore",
            "",
            "(2.5",
            "-iNf",
            "LiMiT",
            "0",
            "0",
            "withscores",
            "LIMIT\0tail",
            "7",
            "-2",
            "WITHSCORES\0suffix",
        ]);
        request[1] = key.clone();
        let op = factory.parse_request(&request).unwrap();
        let Operation::Read(ReadOperation::ZRange(query)) = &op else {
            panic!("expected a single ZRANGE read");
        };
        assert_eq!(query.key().as_ref(), b"z\0\xff");
        assert_eq!(query.limit, Some((7, -2)));
        assert!(query.reverse && query.with_scores);
        let ZRangeSpec::Score { first, second } = &query.spec else {
            panic!("expected score bounds")
        };
        assert_eq!((first.value, first.exclusive), (2.5, true));
        assert_eq!((second.value, second.exclusive), (f64::NEG_INFINITY, false));
        let mut equivalent = args(&[
            "ZRANGE",
            "",
            "(2.5",
            "-inf",
            "REV",
            "BYSCORE",
            "WITHSCORES",
            "LIMIT",
            "7",
            "-2",
        ]);
        equivalent[1] = key;
        assert_eq!(
            bincode2::serialize(&op).unwrap(),
            bincode2::serialize(&factory.parse_request(&equivalent).unwrap()).unwrap()
        );
    }

    #[test]
    fn zrevrangebyscore_checks_arity_options_and_limits_before_scores() {
        let args = args(&["ZREVRANGEBYSCORE", "z", "1", "0"]);
        for n in 0..4 {
            assert_eq!(
                ZRevRangeByScoreCommand
                    .raft_request(&args[..n])
                    .unwrap_err(),
                ProtocolError::WrongArgCount("zrevrangebyscore")
            );
        }
        for option in [
            "REV",
            "BYSCORE",
            "BYLEX",
            "WITHSCORE",
            "WITH\0SCORES",
            "LIMIT",
            "",
        ] {
            assert_eq!(
                params(&["ZREVRANGEBYSCORE", "z", "bad", "bad", option]).unwrap_err(),
                ProtocolError::SyntaxError,
                "{option:?}"
            );
        }
        assert_eq!(
            params(&["ZREVRANGEBYSCORE", "z", "bad", "bad", "LIMIT", "bad"]).unwrap_err(),
            ProtocolError::SyntaxError
        );
        for invalid in [
            "+1",
            "01",
            "-0",
            "1.0",
            "1\0",
            "9223372036854775808",
            "-9223372036854775809",
        ] {
            for (offset, count) in [(invalid, "1"), ("0", invalid)] {
                assert_eq!(
                    params(&[
                        "ZREVRANGEBYSCORE",
                        "z",
                        "bad",
                        "bad",
                        "LIMIT",
                        offset,
                        count
                    ])
                    .unwrap_err(),
                    ProtocolError::NotAnInteger
                );
            }
        }
        for bad in [
            "nan", "(NaN", "--1", "1 ", "  ", "((", "1e", "0x.", "0x1p-", "0x1p1x",
        ] {
            for (max, min) in [(bad, "-inf"), ("+inf", bad)] {
                assert_eq!(
                    params(&["ZREVRANGEBYSCORE", "z", max, min])
                        .unwrap_err()
                        .to_string(),
                    "ERR min or max is not a float",
                    "{bad:?}"
                );
            }
        }
    }

    #[test]
    fn zrevrangebyscore_matches_redis_7_numeric_endpoints() {
        for (s, want) in [
            ("", 0.0),
            ("\0suffix", 0.0),
            ("(\0", 0.0),
            ("(", 0.0),
            ("( 1.25", 1.25),
            ("+3e2\0tail", 300.0),
            ("-Infinity", f64::NEG_INFINITY),
            ("1e1000", f64::INFINITY),
            ("-1e-1000", -0.0),
            ("-0X1.8p+1", -3.0),
            ("0x.8", 0.5),
            ("0x1p1024", f64::INFINITY),
            ("0x1p-1074", f64::from_bits(1)),
            ("0x1p-1075", 0.0),
            ("0x1.00000000000000001p-1075", f64::from_bits(1)),
            ("0x1.00000000000008", 1.0),
            ("0x1.000000000000080001", 1.0 + f64::EPSILON),
        ] {
            let bound =
                parse_score_bound_with(&Value::SimpleString(s.into()), range_number).unwrap();
            assert_eq!(bound.value.to_bits(), want.to_bits(), "{s}");
            assert_eq!(bound.exclusive, s.starts_with('('));
        }
    }

    #[test]
    fn zrevrangebyscore_returns_binary_ties_in_reverse_order_and_shares_bytes() {
        let value = ValueObject::ZSet(Default::default());
        let ValueObject::ZSet(set) = &value else {
            unreachable!()
        };
        let binary = Bytes::from(vec![0xff, 0]);
        for (m, s) in [
            (Bytes::new(), f64::NEG_INFINITY),
            ("low".into(), -1.0),
            ("a".into(), 1.5),
            ("a\0".into(), 1.5),
            (binary.clone(), 1.5),
            ("top".into(), f64::INFINITY),
        ] {
            set.lock().zincrby(m, s).unwrap();
        }
        let entry = EntrySnapshot {
            value: MyValue::new(value),
            expire_at: Some(200),
        };
        let read = |parts: &[&'static str]| params(parts).unwrap().execute(Some(entry.clone()));
        let reply = read(&["ZREVRANGEBYSCORE", "z", "1.5", "1.5"]);
        assert_eq!(
            reply.encode(),
            b"*3\r\n$2\r\n\xff\0\r\n$2\r\na\0\r\n$1\r\na\r\n"
        );
        let Value::Array(Some(values)) = &reply else {
            panic!("expected array")
        };
        let Value::BulkString(Some(first)) = &values[0] else {
            panic!("expected member")
        };
        assert_eq!(first.as_ptr(), binary.as_ptr());
        let scored = read(&[
            "ZREVRANGEBYSCORE",
            "z",
            "+inf",
            "(-1",
            "LIMIT",
            "1",
            "2",
            "WITHSCORES",
        ]);
        assert_eq!(
            scored.encode_proto(2),
            b"*4\r\n$2\r\n\xff\0\r\n$3\r\n1.5\r\n$2\r\na\0\r\n$3\r\n1.5\r\n"
        );
        assert_eq!(
            scored.encode_proto(3),
            b"*2\r\n*2\r\n$2\r\n\xff\0\r\n,1.5\r\n*2\r\n$2\r\na\0\r\n,1.5\r\n"
        );
        assert_eq!(
            read(&["ZREVRANGEBYSCORE", "z", "(+inf", "(-1", "LIMIT", "0", "-2"]).encode(),
            reply.encode()
        );
        for (max, min) in [("1.5", "(1.5"), ("(1.5", "1.5"), ("-inf", "+inf")] {
            assert_eq!(
                read(&["ZREVRANGEBYSCORE", "z", max, min]).encode(),
                b"*0\r\n"
            );
        }
        for (offset, count) in [("-1", "2"), ("0", "0"), ("9223372036854775807", "1")] {
            assert_eq!(
                read(&[
                    "ZREVRANGEBYSCORE",
                    "z",
                    "+inf",
                    "-inf",
                    "LIMIT",
                    offset,
                    count
                ])
                .encode(),
                b"*0\r\n"
            );
        }
    }

    #[test]
    fn zrevrangebyscore_allocates_for_matches_after_the_offset_only() {
        let value = ValueObject::ZSet(Default::default());
        let ValueObject::ZSet(set) = &value else {
            unreachable!()
        };
        {
            let mut set = set.lock();
            for i in 0..8192 {
                set.zincrby(Bytes::from(format!("m{i:04}")), (i / 4) as f64)
                    .unwrap();
            }
        }
        let entry = EntrySnapshot {
            value: MyValue::new(value),
            expire_at: None,
        };
        // (2000 through 1 includes 7996 members. Only three remain after skipping.
        let query = [
            "ZREVRANGEBYSCORE",
            "z",
            "(2000",
            "1",
            "LIMIT",
            "7993",
            "9223372036854775807",
        ];
        let reply = params(&query).unwrap().execute(Some(entry.clone()));
        assert_eq!(
            reply.encode(),
            b"*3\r\n$5\r\nm0006\r\n$5\r\nm0005\r\n$5\r\nm0004\r\n"
        );
        let Value::Array(Some(values)) = reply else {
            panic!("expected members")
        };
        assert_eq!(values.capacity(), values.len());

        let mut query = query.to_vec();
        query.push("WITHSCORES");
        let reply = params(&query).unwrap().execute(Some(entry));
        let Value::MemberScores(pairs) = reply else {
            panic!("expected scores")
        };
        assert_eq!(pairs.capacity(), 3);
        assert_eq!(pairs.len(), 3);
        assert!(pairs.iter().all(|(_, score)| *score == 1.0));
    }
}
