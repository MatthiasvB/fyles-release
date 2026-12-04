//! Curve25519 keys and signatures in an encoding Fyles owns. Identities in the database and in
//! backups, license certificates and other devices hold these bytes, so a dalek release that
//! changes its own serde encoding must not change them. `stored_encoding_tests` pins the bytes.

use std::ops::Deref;

use serde::de::{self, SeqAccess, Visitor};
use serde::ser::SerializeTuple;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Encoded as a length-prefixed byte string of the 32-byte secret. Its `Debug` shows only the
/// public key, so a logged identity never leaks the secret.
#[derive(Clone, PartialEq, Eq)]
pub struct Ed25519SigningKey(ed25519_dalek::SigningKey);

impl std::fmt::Debug for Ed25519SigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Ed25519SigningKey(public: {:?})",
            self.0.verifying_key().as_bytes()
        )
    }
}

/// Encoded as a length-prefixed byte string of the 32-byte compressed point.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Ed25519VerifyingKey(ed25519_dalek::VerifyingKey);

/// Encoded as a tuple of its 64 bytes, without a length prefix.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ed25519Signature(ed25519_dalek::Signature);

/// Encoded as a tuple of its 32 bytes, without a length prefix.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct X25519PublicKey(x25519_dalek::PublicKey);

macro_rules! owned_wrapper {
    ($owned:ident, $inner:ty) => {
        impl Deref for $owned {
            type Target = $inner;

            fn deref(&self) -> &$inner {
                &self.0
            }
        }

        impl From<$inner> for $owned {
            fn from(inner: $inner) -> Self {
                Self(inner)
            }
        }
    };
}

owned_wrapper!(Ed25519SigningKey, ed25519_dalek::SigningKey);
owned_wrapper!(Ed25519VerifyingKey, ed25519_dalek::VerifyingKey);
owned_wrapper!(Ed25519Signature, ed25519_dalek::Signature);
owned_wrapper!(X25519PublicKey, x25519_dalek::PublicKey);

fn deserialize_byte_string<'de, D: Deserializer<'de>, const N: usize>(
    deserializer: D,
) -> Result<[u8; N], D::Error> {
    let bytes = serde_bytes::ByteBuf::deserialize(deserializer)?;
    <[u8; N]>::try_from(bytes.as_slice())
        .map_err(|_| de::Error::invalid_length(bytes.len(), &format!("{N} bytes").as_str()))
}

fn serialize_byte_tuple<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    let mut tuple = serializer.serialize_tuple(bytes.len())?;
    for byte in bytes {
        tuple.serialize_element(byte)?;
    }
    tuple.end()
}

fn deserialize_byte_tuple<'de, D: Deserializer<'de>, const N: usize>(
    deserializer: D,
) -> Result<[u8; N], D::Error> {
    struct ByteTuple<const N: usize>;

    impl<'de, const N: usize> Visitor<'de> for ByteTuple<N> {
        type Value = [u8; N];

        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "a tuple of {N} bytes")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut bytes = [0; N];
            for (index, byte) in bytes.iter_mut().enumerate() {
                *byte = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(index, &self))?;
            }
            Ok(bytes)
        }
    }

    deserializer.deserialize_tuple(N, ByteTuple::<N>)
}

impl Serialize for Ed25519SigningKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0.as_bytes())
    }
}

impl<'de> Deserialize<'de> for Ed25519SigningKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let secret =
            deserialize_byte_string::<D, { ed25519_dalek::SECRET_KEY_LENGTH }>(deserializer)?;
        Ok(Self(ed25519_dalek::SigningKey::from_bytes(&secret)))
    }
}

impl Serialize for Ed25519VerifyingKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0.as_bytes())
    }
}

impl<'de> Deserialize<'de> for Ed25519VerifyingKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let point =
            deserialize_byte_string::<D, { ed25519_dalek::PUBLIC_KEY_LENGTH }>(deserializer)?;
        ed25519_dalek::VerifyingKey::from_bytes(&point)
            .map(Self)
            .map_err(de::Error::custom)
    }
}

impl Serialize for Ed25519Signature {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_byte_tuple(&self.0.to_bytes(), serializer)
    }
}

impl<'de> Deserialize<'de> for Ed25519Signature {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let bytes =
            deserialize_byte_tuple::<D, { ed25519_dalek::Signature::BYTE_SIZE }>(deserializer)?;
        Ok(Self(ed25519_dalek::Signature::from_bytes(&bytes)))
    }
}

impl Serialize for X25519PublicKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_byte_tuple(self.0.as_bytes(), serializer)
    }
}

impl<'de> Deserialize<'de> for X25519PublicKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let bytes = deserialize_byte_tuple::<D, 32>(deserializer)?;
        Ok(Self(x25519_dalek::PublicKey::from(bytes)))
    }
}
