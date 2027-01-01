//! Pure-Rust BIP-340 Schnorr signature verification and test signing over
//! secp256k1 using `sha2`.
//!
//! Keeps `order-up-core` free of additional external cryptography crates while
//! verifying authentic owner-signed Nostr `kind: 24212` workflow draft
//! authorizations offline.

use sha2::{Digest, Sha256};

/// secp256k1 field prime: p = 2^256 - 2^32 - 977
const P: U256 = U256([
    0xFFFF_FFFE_FFFF_FC2F,
    0xFFFF_FFFF_FFFF_FFFF,
    0xFFFF_FFFF_FFFF_FFFF,
    0xFFFF_FFFF_FFFF_FFFF,
]);

/// secp256k1 group order n.
const N: U256 = U256([
    0xBFD2_5E8C_D036_4141,
    0xBAAE_DCE6_AF48_A03B,
    0xFFFF_FFFF_FFFF_FFFE,
    0xFFFF_FFFF_FFFF_FFFF,
]);

/// (p + 1) / 4 for square roots mod p (since p == 3 mod 4).
const P_PLUS_1_DIV_4: U256 = U256([
    0xFFFF_FFFF_BFFF_FF0C,
    0xFFFF_FFFF_FFFF_FFFF,
    0xFFFF_FFFF_FFFF_FFFF,
    0x3FFF_FFFF_FFFF_FFFF,
]);

/// p - 2 for Fermat inversion mod p.
const P_MINUS_2: U256 = U256([
    0xFFFF_FFFE_FFFF_FC2D,
    0xFFFF_FFFF_FFFF_FFFF,
    0xFFFF_FFFF_FFFF_FFFF,
    0xFFFF_FFFF_FFFF_FFFF,
]);

/// Generator G.x
const GX: U256 = U256([
    0x59F2_815B_16F8_1798,
    0x029B_FCDB_2DCE_28D9,
    0x55A0_6295_CE87_0B07,
    0x79BE_667E_F9DC_BBAC,
]);

/// Generator G.y
const GY: U256 = U256([
    0x9C47_D08F_FB10_D4B8,
    0xFD17_B448_A685_5419,
    0x5DA4_FBFC_0E11_08A8,
    0x483A_DA77_26A3_C465,
]);

/// 2^256 mod p = 0x1000003D1
const REDUCE_C: u64 = 0x1_0000_03D1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct U256([u64; 4]);

impl U256 {
    const ZERO: Self = Self([0, 0, 0, 0]);
    const ONE: Self = Self([1, 0, 0, 0]);

    fn from_be_bytes(bytes: &[u8; 32]) -> Self {
        Self([
            u64::from_be_bytes(bytes[24..32].try_into().unwrap_or([0; 8])),
            u64::from_be_bytes(bytes[16..24].try_into().unwrap_or([0; 8])),
            u64::from_be_bytes(bytes[8..16].try_into().unwrap_or([0; 8])),
            u64::from_be_bytes(bytes[0..8].try_into().unwrap_or([0; 8])),
        ])
    }

    fn to_be_bytes(self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out[0..8].copy_from_slice(&self.0[3].to_be_bytes());
        out[8..16].copy_from_slice(&self.0[2].to_be_bytes());
        out[16..24].copy_from_slice(&self.0[1].to_be_bytes());
        out[24..32].copy_from_slice(&self.0[0].to_be_bytes());
        out
    }

    fn is_zero(self) -> bool {
        self.0 == [0, 0, 0, 0]
    }

    fn is_odd(self) -> bool {
        (self.0[0] & 1) == 1
    }

    fn bit(self, idx: usize) -> bool {
        let limb = idx / 64;
        let offset = idx % 64;
        ((self.0[limb] >> offset) & 1) == 1
    }

    fn cmp_val(self, other: Self) -> std::cmp::Ordering {
        for i in (0..4).rev() {
            match self.0[i].cmp(&other.0[i]) {
                std::cmp::Ordering::Equal => continue,
                ord => return ord,
            }
        }
        std::cmp::Ordering::Equal
    }

    fn gte(self, other: Self) -> bool {
        !matches!(self.cmp_val(other), std::cmp::Ordering::Less)
    }

    fn add_with_carry(self, rhs: Self) -> (Self, bool) {
        let mut out = [0u64; 4];
        let mut carry = 0u128;
        for (i, slot) in out.iter_mut().enumerate() {
            let sum = u128::from(self.0[i]) + u128::from(rhs.0[i]) + carry;
            *slot = sum as u64;
            carry = sum >> 64;
        }
        (Self(out), carry != 0)
    }

    fn sub_with_borrow(self, rhs: Self) -> (Self, bool) {
        let mut out = [0u64; 4];
        let mut borrow = 0i128;
        for (i, slot) in out.iter_mut().enumerate() {
            let diff = i128::from(self.0[i]) - i128::from(rhs.0[i]) - borrow;
            if diff < 0 {
                *slot = (diff + (1i128 << 64)) as u64;
                borrow = 1;
            } else {
                *slot = diff as u64;
                borrow = 0;
            }
        }
        (Self(out), borrow != 0)
    }

    fn mul_wide(self, rhs: Self) -> [u64; 8] {
        let mut out = [0u64; 8];
        for i in 0..4 {
            let mut carry = 0u128;
            for j in 0..4 {
                let prod =
                    u128::from(self.0[i]) * u128::from(rhs.0[j]) + u128::from(out[i + j]) + carry;
                out[i + j] = prod as u64;
                carry = prod >> 64;
            }
            out[i + 4] = carry as u64;
        }
        out
    }

    fn add_mod(self, rhs: Self, modulus: Self) -> Self {
        let (sum, carry) = self.add_with_carry(rhs);
        if carry || sum.gte(modulus) {
            sum.sub_with_borrow(modulus).0
        } else {
            sum
        }
    }

    fn sub_mod(self, rhs: Self, modulus: Self) -> Self {
        let (diff, borrow) = self.sub_with_borrow(rhs);
        if borrow {
            diff.add_with_carry(modulus).0
        } else {
            diff
        }
    }

    fn reduce_mod_n(self) -> Self {
        if self.gte(N) {
            self.sub_with_borrow(N).0
        } else {
            self
        }
    }

    fn mul_mod_n(self, rhs: Self) -> Self {
        let a = self.reduce_mod_n();
        let b = rhs.reduce_mod_n();
        let mut acc = Self::ZERO;
        for bit_idx in (0..256).rev() {
            acc = acc.add_mod(acc, N);
            if b.bit(bit_idx) {
                acc = acc.add_mod(a, N);
            }
        }
        acc
    }

    fn neg_mod_n(self) -> Self {
        let a = self.reduce_mod_n();
        if a.is_zero() {
            Self::ZERO
        } else {
            N.sub_with_borrow(a).0
        }
    }
}

/// Element of F_p (always canonical: 0 <= val < P).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Fe(U256);

impl Fe {
    const ZERO: Self = Self(U256::ZERO);
    const ONE: Self = Self(U256::ONE);
    const SEVEN: Self = Self(U256([7, 0, 0, 0]));

    fn from_bytes(bytes: &[u8; 32]) -> Option<Self> {
        let v = U256::from_be_bytes(bytes);
        if v.gte(P) {
            None
        } else {
            Some(Self(v))
        }
    }

    fn to_bytes(self) -> [u8; 32] {
        self.0.to_be_bytes()
    }

    fn is_zero(self) -> bool {
        self.0.is_zero()
    }

    fn is_odd(self) -> bool {
        self.0.is_odd()
    }

    fn add(self, rhs: Self) -> Self {
        Self(self.0.add_mod(rhs.0, P))
    }

    fn sub(self, rhs: Self) -> Self {
        Self(self.0.sub_mod(rhs.0, P))
    }

    fn neg(self) -> Self {
        if self.is_zero() {
            self
        } else {
            Self(P.sub_with_borrow(self.0).0)
        }
    }

    fn mul(self, rhs: Self) -> Self {
        let wide = self.0.mul_wide(rhs.0);
        // Reduce 512-bit value modulo p = 2^256 - REDUCE_C.
        // Step 1: low + high * REDUCE_C -> up to 290 bits (5 limbs).
        let mut r = [0u64; 5];
        let mut carry = 0u128;
        for (i, slot) in r[..4].iter_mut().enumerate() {
            let sum = u128::from(wide[i]) + u128::from(wide[i + 4]) * u128::from(REDUCE_C) + carry;
            *slot = sum as u64;
            carry = sum >> 64;
        }
        r[4] = carry as u64;

        // Step 2: fold r[4] * REDUCE_C into r[0..4].
        let extra = u128::from(r[4]) * u128::from(REDUCE_C);
        let mut out = [0u64; 4];
        let s0 = u128::from(r[0]) + (extra & 0xFFFF_FFFF_FFFF_FFFF);
        out[0] = s0 as u64;
        let s1 = u128::from(r[1]) + (extra >> 64) + (s0 >> 64);
        out[1] = s1 as u64;
        let s2 = u128::from(r[2]) + (s1 >> 64);
        out[2] = s2 as u64;
        let s3 = u128::from(r[3]) + (s2 >> 64);
        out[3] = s3 as u64;
        let mut overflow = (s3 >> 64) as u64;

        let mut val = U256(out);
        while overflow > 0 {
            let (next, c) = val.add_with_carry(U256([overflow * REDUCE_C, 0, 0, 0]));
            val = next;
            overflow = u64::from(c);
        }
        if val.gte(P) {
            val = val.sub_with_borrow(P).0;
        }
        if val.gte(P) {
            val = val.sub_with_borrow(P).0;
        }
        Self(val)
    }

    fn sqr(self) -> Self {
        self.mul(self)
    }

    fn pow(self, exp: U256) -> Self {
        let mut result = Self::ONE;
        let mut base = self;
        for bit_idx in 0..256 {
            if exp.bit(bit_idx) {
                result = result.mul(base);
            }
            base = base.sqr();
        }
        result
    }

    fn inv(self) -> Self {
        self.pow(P_MINUS_2)
    }

    fn sqrt(self) -> Option<Self> {
        let candidate = self.pow(P_PLUS_1_DIV_4);
        if candidate.sqr() == self {
            Some(candidate)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AffinePoint {
    x: Fe,
    y: Fe,
}

#[derive(Debug, Clone, Copy)]
struct JacobianPoint {
    x: Fe,
    y: Fe,
    z: Fe,
}

impl JacobianPoint {
    const INFINITY: Self = Self {
        x: Fe::ZERO,
        y: Fe::ONE,
        z: Fe::ZERO,
    };

    fn from_affine(p: AffinePoint) -> Self {
        Self {
            x: p.x,
            y: p.y,
            z: Fe::ONE,
        }
    }

    fn is_infinity(&self) -> bool {
        self.z.is_zero()
    }

    fn to_affine(self) -> Option<AffinePoint> {
        if self.is_infinity() {
            return None;
        }
        let z_inv = self.z.inv();
        let z_inv2 = z_inv.sqr();
        let z_inv3 = z_inv2.mul(z_inv);
        Some(AffinePoint {
            x: self.x.mul(z_inv2),
            y: self.y.mul(z_inv3),
        })
    }

    fn double(self) -> Self {
        if self.is_infinity() || self.y.is_zero() {
            return Self::INFINITY;
        }
        // a = 0 for secp256k1: dbl-2009-l formulas.
        let a = self.x.sqr();
        let b = self.y.sqr();
        let c = b.sqr();
        let x_plus_b = self.x.add(b);
        let d_inner = x_plus_b.sqr().sub(a).sub(c);
        let d = d_inner.add(d_inner);
        let e = a.add(a).add(a);
        let f = e.sqr();
        let x3 = f.sub(d).sub(d);
        let eight_c = c.add(c);
        let eight_c = eight_c.add(eight_c);
        let eight_c = eight_c.add(eight_c);
        let y3 = e.mul(d.sub(x3)).sub(eight_c);
        let yz = self.y.mul(self.z);
        let z3 = yz.add(yz);
        Self {
            x: x3,
            y: y3,
            z: z3,
        }
    }

    fn add(self, other: Self) -> Self {
        if self.is_infinity() {
            return other;
        }
        if other.is_infinity() {
            return self;
        }
        let z1z1 = self.z.sqr();
        let z2z2 = other.z.sqr();
        let u1 = self.x.mul(z2z2);
        let u2 = other.x.mul(z1z1);
        let s1 = self.y.mul(other.z).mul(z2z2);
        let s2 = other.y.mul(self.z).mul(z1z1);
        if u1 == u2 {
            if s1 == s2 {
                return self.double();
            }
            return Self::INFINITY;
        }
        let h = u2.sub(u1);
        let two_h = h.add(h);
        let i = two_h.sqr();
        let j = h.mul(i);
        let s2_minus_s1 = s2.sub(s1);
        let r = s2_minus_s1.add(s2_minus_s1);
        let v = u1.mul(i);
        let x3 = r.sqr().sub(j).sub(v).sub(v);
        let s1j = s1.mul(j);
        let y3 = r.mul(v.sub(x3)).sub(s1j).sub(s1j);
        let z1_plus_z2 = self.z.add(other.z);
        let z3 = z1_plus_z2.sqr().sub(z1z1).sub(z2z2).mul(h);
        Self {
            x: x3,
            y: y3,
            z: z3,
        }
    }

    fn mul_scalar(self, scalar: U256) -> Self {
        let mut acc = Self::INFINITY;
        for bit_idx in (0..256).rev() {
            acc = acc.double();
            if scalar.bit(bit_idx) {
                acc = acc.add(self);
            }
        }
        acc
    }
}

fn generator() -> JacobianPoint {
    JacobianPoint::from_affine(AffinePoint {
        x: Fe(GX),
        y: Fe(GY),
    })
}

fn lift_x(x_bytes: &[u8; 32]) -> Option<AffinePoint> {
    let x = Fe::from_bytes(x_bytes)?;
    let y2 = x.sqr().mul(x).add(Fe::SEVEN);
    let y = y2.sqrt()?;
    let even_y = if y.is_odd() { y.neg() } else { y };
    Some(AffinePoint { x, y: even_y })
}

fn tagged_hash(tag: &str, parts: &[&[u8]]) -> [u8; 32] {
    let tag_hash = Sha256::digest(tag.as_bytes());
    let mut hasher = Sha256::new();
    hasher.update(tag_hash);
    hasher.update(tag_hash);
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

/// Derives the 32-byte x-only BIP-340 public key for a non-zero secret key `< n`.
pub fn xonly_pubkey_from_secret(secret: &[u8; 32]) -> Option<[u8; 32]> {
    let d = U256::from_be_bytes(secret);
    if d.is_zero() || d.gte(N) {
        return None;
    }
    let p = generator().mul_scalar(d).to_affine()?;
    Some(p.x.to_bytes())
}

/// Verifies a 64-byte BIP-340 Schnorr signature against a 32-byte x-only
/// public key and 32-byte message digest.
pub fn verify_schnorr(pubkey: &[u8; 32], msg: &[u8; 32], sig: &[u8; 64]) -> bool {
    let Some(p_affine) = lift_x(pubkey) else {
        return false;
    };
    let r_bytes: [u8; 32] = match sig[0..32].try_into() {
        Ok(b) => b,
        Err(_) => return false,
    };
    let s_bytes: [u8; 32] = match sig[32..64].try_into() {
        Ok(b) => b,
        Err(_) => return false,
    };
    let Some(r_fe) = Fe::from_bytes(&r_bytes) else {
        return false;
    };
    let s = U256::from_be_bytes(&s_bytes);
    if s.gte(N) {
        return false;
    }
    let e_hash = tagged_hash("BIP0340/challenge", &[&r_bytes, pubkey, msg]);
    let e = U256::from_be_bytes(&e_hash).reduce_mod_n();
    let neg_e = e.neg_mod_n();

    let sg = generator().mul_scalar(s);
    let neg_ep = JacobianPoint::from_affine(p_affine).mul_scalar(neg_e);
    let Some(r_point) = sg.add(neg_ep).to_affine() else {
        return false;
    };
    !r_point.y.is_odd() && r_point.x == r_fe
}

/// Signs a 32-byte message digest using BIP-340 Schnorr with deterministic `aux_rand`.
/// Used for offline test fixtures and golden vectors (never for live production keys).
pub fn sign_schnorr(secret: &[u8; 32], msg: &[u8; 32], aux_rand: &[u8; 32]) -> Option<[u8; 64]> {
    let d_prime = U256::from_be_bytes(secret);
    if d_prime.is_zero() || d_prime.gte(N) {
        return None;
    }
    let p = generator().mul_scalar(d_prime).to_affine()?;
    let d = if p.y.is_odd() {
        N.sub_with_borrow(d_prime).0
    } else {
        d_prime
    };
    let d_bytes = d.to_be_bytes();
    let px_bytes = p.x.to_bytes();

    let aux_hash = tagged_hash("BIP0340/aux", &[aux_rand]);
    let mut t = [0u8; 32];
    for (i, slot) in t.iter_mut().enumerate() {
        *slot = d_bytes[i] ^ aux_hash[i];
    }
    let rand = tagged_hash("BIP0340/nonce", &[&t, &px_bytes, msg]);
    let k_prime = U256::from_be_bytes(&rand).reduce_mod_n();
    if k_prime.is_zero() {
        return None;
    }
    let r_point = generator().mul_scalar(k_prime).to_affine()?;
    let k = if r_point.y.is_odd() {
        N.sub_with_borrow(k_prime).0
    } else {
        k_prime
    };
    let rx_bytes = r_point.x.to_bytes();
    let e_hash = tagged_hash("BIP0340/challenge", &[&rx_bytes, &px_bytes, msg]);
    let e = U256::from_be_bytes(&e_hash).reduce_mod_n();
    let ed = e.mul_mod_n(d);
    let s = k.add_mod(ed, N);

    let mut sig = [0u8; 64];
    sig[0..32].copy_from_slice(&rx_bytes);
    sig[32..64].copy_from_slice(&s.to_be_bytes());
    if !verify_schnorr(&px_bytes, msg, &sig) {
        return None;
    }
    Some(sig)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_32(hex_str: &str) -> [u8; 32] {
        let bytes = hex::decode(hex_str).expect("valid hex");
        bytes.try_into().expect("32 bytes")
    }

    fn decode_64(hex_str: &str) -> [u8; 64] {
        let bytes = hex::decode(hex_str).expect("valid hex");
        bytes.try_into().expect("64 bytes")
    }

    #[test]
    fn bip340_official_test_vectors() {
        // BIP-340 test vector 0
        let sk0 = decode_32("0000000000000000000000000000000000000000000000000000000000000003");
        let pk0 = decode_32("F9308A019258C31049344F85F89D5229B531C845836F99B08601F113BCE036F9");
        let aux0 = decode_32("0000000000000000000000000000000000000000000000000000000000000000");
        let msg0 = decode_32("0000000000000000000000000000000000000000000000000000000000000000");
        let sig0 = decode_64(
            "E907831F80848D1069A5371B402410364BDF1C5F8307B0084C55F1CE2DCA8215\
             25F66A4A85EA8B71E482A74F382D2CE5EBEEE8FDB2172F477DF4900D310536C0",
        );
        assert_eq!(xonly_pubkey_from_secret(&sk0), Some(pk0));
        assert_eq!(sign_schnorr(&sk0, &msg0, &aux0), Some(sig0));
        assert!(verify_schnorr(&pk0, &msg0, &sig0));

        // BIP-340 test vector 1
        let sk1 = decode_32("B7E151628AED2A6ABF7158809CF4F3C762E7160F38B4DA56A784D9045190CFEF");
        let pk1 = decode_32("DFF1D77F2A671C5F36183726DB2341BE58FEAE1DA2DECED843240F7B502BA659");
        let aux1 = decode_32("0000000000000000000000000000000000000000000000000000000000000001");
        let msg1 = decode_32("243F6A8885A308D313198A2E03707344A4093822299F31D0082EFA98EC4E6C89");
        let sig1 = decode_64(
            "6896BD60EEAE296DB48A229FF71DFE071BDE413E6D43F917DC8DCF8C78DE3341\
             8906D11AC976ABCCB20B091292BFF4EA897EFCB639EA871CFA95F6DE339E4B0A",
        );
        assert_eq!(xonly_pubkey_from_secret(&sk1), Some(pk1));
        assert_eq!(sign_schnorr(&sk1, &msg1, &aux1), Some(sig1));
        assert!(verify_schnorr(&pk1, &msg1, &sig1));

        // Tampered signature / message / pubkey rejected.
        let mut bad_sig = sig1;
        bad_sig[63] ^= 1;
        assert!(!verify_schnorr(&pk1, &msg1, &bad_sig));
        let mut bad_msg = msg1;
        bad_msg[0] ^= 1;
        assert!(!verify_schnorr(&pk1, &bad_msg, &sig1));
        assert!(!verify_schnorr(&pk0, &msg1, &sig1));

        // BIP-340 test vector 5 (pubkey >= p -> invalid).
        let pk_ge_p = decode_32("EEFDEA4CDB677750A420FEE807EACF21EB9898AE79B9768766E4FAA04A2D4A34");
        let msg5 = decode_32("243F6A8885A308D313198A2E03707344A4093822299F31D0082EFA98EC4E6C89");
        let sig5 = decode_64(
            "6CFF5C3BA86C69EA4B7376F31A9BCB4F74C1976089B2D9963DA2E5543E177769\
             69E89B4C5564D00349106B8497785DD7D1D713A8AE82B32FA79D5F7FC407D39B",
        );
        assert!(!verify_schnorr(&pk_ge_p, &msg5, &sig5));
    }
}
