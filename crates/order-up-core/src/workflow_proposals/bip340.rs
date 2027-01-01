//! BIP-340 Schnorr signature verification backed by RustCrypto's `k256`
//! (`Apache-2.0 OR MIT`).
//!
//! Production builds expose ONLY signature verification (`verify_schnorr`).
//! Signing helpers for offline golden fixtures and unit/integration tests are
//! gated strictly behind `#[cfg(any(test, feature = "test-support"))]`.

use k256::schnorr::{Signature, VerifyingKey};

/// Verifies a 64-byte BIP-340 Schnorr signature against a 32-byte x-only
/// public key and 32-byte message digest (verification-only, no signing keys).
pub fn verify_schnorr(pubkey: &[u8; 32], msg: &[u8; 32], sig: &[u8; 64]) -> bool {
    let Ok(vk) = VerifyingKey::from_bytes(pubkey) else {
        return false;
    };
    let Ok(signature) = Signature::try_from(sig.as_slice()) else {
        return false;
    };
    vk.verify_raw(msg, &signature).is_ok()
}

/// Derives the 32-byte x-only BIP-340 public key for a non-zero test secret key.
#[cfg(any(test, feature = "test-support"))]
pub fn xonly_pubkey_from_secret(secret: &[u8; 32]) -> Option<[u8; 32]> {
    let sk = k256::schnorr::SigningKey::from_bytes(secret).ok()?;
    let bytes: [u8; 32] = sk.verifying_key().to_bytes().into();
    Some(bytes)
}

/// Signs a 32-byte message digest using BIP-340 Schnorr with deterministic `aux_rand`.
/// Strictly test-only; never compiled into production binaries.
#[cfg(any(test, feature = "test-support"))]
pub fn sign_schnorr(secret: &[u8; 32], msg: &[u8; 32], aux_rand: &[u8; 32]) -> Option<[u8; 64]> {
    let sk = k256::schnorr::SigningKey::from_bytes(secret).ok()?;
    let sig = sk.sign_raw(msg, aux_rand).ok()?;
    let sig_bytes = sig.to_bytes();
    let pk_bytes = xonly_pubkey_from_secret(secret)?;
    if !verify_schnorr(&pk_bytes, msg, &sig_bytes) {
        return None;
    }
    Some(sig_bytes)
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
