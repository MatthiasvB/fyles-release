//! The bytes `curve25519` owns, as ed25519-dalek 2 and x25519-dalek 2 first wrote them. Stored
//! identities, license certificates and older peers hold them, so they must never change.

use std::fmt::Debug;

use ed25519_dalek::Signer;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{
    BINCODE_CONFIG, Ed25519Signature, Ed25519SigningKey, Ed25519VerifyingKey, X25519PublicKey,
};

const SECRET: [u8; 32] = [7; 32];
const SIGNED_MESSAGE: &[u8] = b"fyles";

const SIGNING_KEY: &str = "200707070707070707070707070707070707070707070707070707070707070707";
const VERIFYING_KEY: &str = "20ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";
const SIGNATURE: &str = "629dc35588e5792e599c96bfe24964d8365848694c5a434f2912a31cdb0b730cbd7964d98ef413541c06c72a514d5ae1eb3039d073e769b159cdb33ec904ff08";
const X25519_PUBLIC_KEY: &str = "0909090909090909090909090909090909090909090909090909090909090909";

fn from_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn assert_stored_encoding<T: Serialize + DeserializeOwned + PartialEq + Debug>(
    value: T,
    stored: &str,
) {
    let stored = from_hex(stored);
    let (decoded, _): (T, usize) =
        bincode::serde::decode_from_slice(&stored, BINCODE_CONFIG).unwrap();
    assert_eq!(
        decoded, value,
        "the stored bytes no longer decode to the same value"
    );
    assert_eq!(
        bincode::serde::encode_to_vec(&value, BINCODE_CONFIG).unwrap(),
        stored,
        "the value no longer encodes to the stored bytes"
    );
}

#[test]
fn an_ed25519_signing_key_keeps_its_stored_encoding() {
    let signing = ed25519_dalek::SigningKey::from_bytes(&SECRET);
    assert_stored_encoding(Ed25519SigningKey::from(signing), SIGNING_KEY);
}

#[test]
fn an_ed25519_verifying_key_keeps_its_stored_encoding() {
    let verifying = ed25519_dalek::SigningKey::from_bytes(&SECRET).verifying_key();
    assert_stored_encoding(Ed25519VerifyingKey::from(verifying), VERIFYING_KEY);
}

#[test]
fn an_ed25519_signature_keeps_its_stored_encoding() {
    let signing = ed25519_dalek::SigningKey::from_bytes(&SECRET);
    let signature = signing.sign(SIGNED_MESSAGE);
    assert_stored_encoding(Ed25519Signature::from(signature), SIGNATURE);
    signing
        .verifying_key()
        .verify_strict(SIGNED_MESSAGE, &signature)
        .expect("a stored signature still verifies");
}

#[test]
fn an_x25519_public_key_keeps_its_stored_encoding() {
    let public = x25519_dalek::PublicKey::from([9; 32]);
    assert_stored_encoding(X25519PublicKey::from(public), X25519_PUBLIC_KEY);
}
