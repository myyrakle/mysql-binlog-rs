//! RSA 공개키 암호화 (RSAES-OAEP, SHA-1/MGF1-SHA-1)
//!
//! MySQL 서버는 TLS 가 없는 연결에서 `caching_sha2_password` full authentication 을 할 때
//! 서버 RSA 공개키로 `(password + '\0') XOR scramble` 을 OAEP 패딩해서 보내도록 요구한다.
//! 공개키 연산(e 는 보통 65537)만 필요하므로 단순한 big integer 로 충분하다.

use super::{base64, random, sha1::sha1};
use crate::error::{CdcError, Result};
use std::cmp::Ordering;

/// 부호 없는 큰 정수 (little-endian u32 limb)
#[derive(Debug, Clone, PartialEq, Eq)]
struct BigUint {
    limbs: Vec<u32>,
}

impl BigUint {
    fn zero() -> Self {
        BigUint { limbs: Vec::new() }
    }

    fn from_be_bytes(bytes: &[u8]) -> Self {
        let mut limbs = Vec::with_capacity(bytes.len() / 4 + 1);
        for chunk in bytes.rchunks(4) {
            let mut v = 0u32;
            for b in chunk {
                v = (v << 8) | *b as u32;
            }
            limbs.push(v);
        }
        let mut n = BigUint { limbs };
        n.normalize();
        n
    }

    /// 정확히 `len` 바이트 big-endian 으로 직렬화 (앞을 0 으로 채움)
    fn to_be_bytes(&self, len: usize) -> Vec<u8> {
        let mut out = vec![0u8; len];
        for (i, limb) in self.limbs.iter().enumerate() {
            for j in 0..4 {
                let idx = i * 4 + j;
                if idx < len {
                    out[len - 1 - idx] = (limb >> (8 * j)) as u8;
                }
            }
        }
        out
    }

    fn normalize(&mut self) {
        while self.limbs.last() == Some(&0) {
            self.limbs.pop();
        }
    }

    fn bits(&self) -> usize {
        match self.limbs.last() {
            Some(top) => (self.limbs.len() - 1) * 32 + (32 - top.leading_zeros() as usize),
            None => 0,
        }
    }

    fn bit(&self, i: usize) -> bool {
        self.limbs
            .get(i / 32)
            .map(|l| (l >> (i % 32)) & 1 == 1)
            .unwrap_or(false)
    }

    fn cmp(&self, other: &Self) -> Ordering {
        if self.limbs.len() != other.limbs.len() {
            return self.limbs.len().cmp(&other.limbs.len());
        }
        for i in (0..self.limbs.len()).rev() {
            match self.limbs[i].cmp(&other.limbs[i]) {
                Ordering::Equal => continue,
                o => return o,
            }
        }
        Ordering::Equal
    }

    /// self -= other (self >= other 가정)
    fn sub_assign(&mut self, other: &Self) {
        let mut borrow = 0i64;
        for i in 0..self.limbs.len() {
            let o = *other.limbs.get(i).unwrap_or(&0) as i64;
            let mut v = self.limbs[i] as i64 - o - borrow;
            if v < 0 {
                v += 1 << 32;
                borrow = 1;
            } else {
                borrow = 0;
            }
            self.limbs[i] = v as u32;
        }
        self.normalize();
    }

    /// self = self * 2 + bit
    fn shl1_with(&mut self, bit: bool) {
        let mut carry = bit as u32;
        for limb in self.limbs.iter_mut() {
            let next = *limb >> 31;
            *limb = (*limb << 1) | carry;
            carry = next;
        }
        if carry != 0 {
            self.limbs.push(carry);
        }
    }

    fn mul(&self, other: &Self) -> Self {
        if self.limbs.is_empty() || other.limbs.is_empty() {
            return BigUint::zero();
        }
        let mut out = vec![0u32; self.limbs.len() + other.limbs.len()];
        for (i, a) in self.limbs.iter().enumerate() {
            let mut carry = 0u64;
            for (j, b) in other.limbs.iter().enumerate() {
                let t = (*a as u64) * (*b as u64) + out[i + j] as u64 + carry;
                out[i + j] = t as u32;
                carry = t >> 32;
            }
            let mut k = i + other.limbs.len();
            while carry != 0 {
                let t = out[k] as u64 + carry;
                out[k] = t as u32;
                carry = t >> 32;
                k += 1;
            }
        }
        let mut n = BigUint { limbs: out };
        n.normalize();
        n
    }

    /// self mod m (비트 단위 long division)
    fn rem(&self, m: &Self) -> Self {
        let mut r = BigUint::zero();
        for i in (0..self.bits()).rev() {
            r.shl1_with(self.bit(i));
            if r.cmp(m) != Ordering::Less {
                r.sub_assign(m);
            }
        }
        r
    }

    fn modpow(&self, exp: &Self, m: &Self) -> Self {
        let mut result = BigUint { limbs: vec![1] }.rem(m);
        let base = self.rem(m);
        for i in (0..exp.bits()).rev() {
            result = result.mul(&result).rem(m);
            if exp.bit(i) {
                result = result.mul(&base).rem(m);
            }
        }
        result
    }
}

/// RSA 공개키
#[derive(Debug, Clone)]
pub struct RsaPublicKey {
    n: BigUint,
    e: BigUint,
}

impl RsaPublicKey {
    /// 모듈러스 바이트 길이 (k)
    pub fn size(&self) -> usize {
        self.n.bits().div_ceil(8)
    }

    /// PEM (`BEGIN PUBLIC KEY` 또는 `BEGIN RSA PUBLIC KEY`) 파싱
    pub fn from_pem(pem: &str) -> Result<Self> {
        let body: String = pem
            .lines()
            .filter(|l| !l.starts_with("-----"))
            .collect::<Vec<_>>()
            .join("");
        let der = base64::decode(&body)?;
        Self::from_der(&der)
    }

    /// DER 파싱: SubjectPublicKeyInfo 또는 PKCS#1 RSAPublicKey
    pub fn from_der(der: &[u8]) -> Result<Self> {
        let (tag, outer, _) = der_tlv(der)?;
        if tag != 0x30 {
            return Err(CdcError::protocol("RSA key: expected SEQUENCE"));
        }

        let (first_tag, first, rest) = der_tlv(outer)?;
        match first_tag {
            // PKCS#1: SEQUENCE { INTEGER n, INTEGER e }
            0x02 => {
                let (_, e, _) = der_tlv(rest)?;
                Ok(Self::from_parts(first, e))
            }
            // SPKI: SEQUENCE { AlgorithmIdentifier, BIT STRING { RSAPublicKey } }
            0x30 => {
                let (bs_tag, bitstring, _) = der_tlv(rest)?;
                if bs_tag != 0x03 || bitstring.is_empty() {
                    return Err(CdcError::protocol("RSA key: expected BIT STRING"));
                }
                Self::from_der(&bitstring[1..])
            }
            _ => Err(CdcError::protocol("RSA key: unexpected ASN.1 structure")),
        }
    }

    fn from_parts(n: &[u8], e: &[u8]) -> Self {
        RsaPublicKey {
            n: BigUint::from_be_bytes(n),
            e: BigUint::from_be_bytes(e),
        }
    }

    /// RSAES-OAEP-ENCRYPT (RFC 8017 7.1.1), 해시 SHA-1, 레이블 없음
    pub fn encrypt_oaep(&self, msg: &[u8]) -> Result<Vec<u8>> {
        let k = self.size();
        let h_len = 20;
        if msg.len() + 2 * h_len + 2 > k {
            return Err(CdcError::AuthError(
                "message too long for RSA-OAEP".to_string(),
            ));
        }

        let l_hash = sha1(b"");
        let mut db = Vec::with_capacity(k - h_len - 1);
        db.extend_from_slice(&l_hash);
        db.resize(k - msg.len() - h_len - 2, 0);
        db.push(0x01);
        db.extend_from_slice(msg);

        let mut seed = [0u8; 20];
        random::fill(&mut seed);

        let db_mask = mgf1_sha1(&seed, db.len());
        for (d, m) in db.iter_mut().zip(db_mask) {
            *d ^= m;
        }
        let seed_mask = mgf1_sha1(&db, h_len);
        for (s, m) in seed.iter_mut().zip(seed_mask) {
            *s ^= m;
        }

        let mut em = Vec::with_capacity(k);
        em.push(0);
        em.extend_from_slice(&seed);
        em.extend_from_slice(&db);

        Ok(self.raw_encrypt(&em))
    }

    fn raw_encrypt(&self, em: &[u8]) -> Vec<u8> {
        let m = BigUint::from_be_bytes(em);
        m.modpow(&self.e, &self.n).to_be_bytes(self.size())
    }
}

fn mgf1_sha1(seed: &[u8], len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len + 20);
    let mut counter = 0u32;
    while out.len() < len {
        let mut input = seed.to_vec();
        input.extend_from_slice(&counter.to_be_bytes());
        out.extend_from_slice(&sha1(&input));
        counter += 1;
    }
    out.truncate(len);
    out
}

/// DER TLV 하나 읽기: (tag, value, 나머지)
fn der_tlv(data: &[u8]) -> Result<(u8, &[u8], &[u8])> {
    let err = || CdcError::protocol("RSA key: truncated DER");
    let tag = *data.first().ok_or_else(err)?;
    let first_len = *data.get(1).ok_or_else(err)?;
    let (len, header) = if first_len & 0x80 == 0 {
        (first_len as usize, 2)
    } else {
        let n = (first_len & 0x7f) as usize;
        if n == 0 || n > 4 {
            return Err(CdcError::protocol("RSA key: unsupported DER length"));
        }
        let bytes = data.get(2..2 + n).ok_or_else(err)?;
        let len = bytes.iter().fold(0usize, |acc, b| (acc << 8) | *b as usize);
        (len, 2 + n)
    };
    let value = data.get(header..header + len).ok_or_else(err)?;
    Ok((tag, value, &data[header + len..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bigint_modpow() {
        // 4^13 mod 497 = 445
        let r = BigUint::from_be_bytes(&[4]).modpow(
            &BigUint::from_be_bytes(&[13]),
            &BigUint::from_be_bytes(&[0x01, 0xf1]),
        );
        assert_eq!(r.to_be_bytes(2), vec![0x01, 0xbd]);
    }

    #[test]
    fn bigint_mul_rem_large() {
        let a = BigUint::from_be_bytes(&[0xff; 64]);
        let m = BigUint::from_be_bytes(&[0x7f; 33]);
        let r = a.mul(&a).rem(&m);
        assert_eq!(r.cmp(&m), Ordering::Less);
        // (a*a) mod m == ((a mod m) * (a mod m)) mod m
        let am = a.rem(&m);
        assert_eq!(am.mul(&am).rem(&m), r);
    }

    // 테스트용 512-bit 공개키 (openssl genrsa 512 로 생성)
    const TEST_PEM: &str = "-----BEGIN PUBLIC KEY-----
MFwwDQYJKoZIhvcNAQEBBQADSwAwSAJBAKwkVx6ugOaS4wnTvCJssSRRev9ejEq/
ArfVr7vKIAEKtnP8+yJi1nbSFdf19P2K89hcF5DLEzzpsVv2jb3CG+kCAwEAAQ==
-----END PUBLIC KEY-----";

    #[test]
    fn parses_spki_pem_and_encrypts() {
        let key = RsaPublicKey::from_pem(TEST_PEM).unwrap();
        assert_eq!(key.size(), 64);
        assert_eq!(key.e, BigUint::from_be_bytes(&[0x01, 0x00, 0x01]));
        let c1 = key.encrypt_oaep(b"secret").unwrap();
        let c2 = key.encrypt_oaep(b"secret").unwrap();
        assert_eq!(c1.len(), 64);
        // 랜덤 seed 때문에 매번 달라야 한다
        assert_ne!(c1, c2);
        assert!(key.encrypt_oaep(&[0u8; 40]).is_err());
    }
}
