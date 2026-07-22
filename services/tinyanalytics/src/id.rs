use std::fmt::{Display, Formatter};

pub(crate) const ID_BYTES: usize = 16;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Id128([u8; ID_BYTES]);

impl Id128 {
    pub(crate) fn from_bytes(bytes: [u8; ID_BYTES]) -> Result<Self, String> {
        if bytes.iter().all(|byte| *byte == 0) {
            return Err("identifier cannot be all zeroes".to_string());
        }
        Ok(Self(bytes))
    }

    #[cfg(test)]
    pub(crate) fn as_bytes(&self) -> &[u8; ID_BYTES] {
        &self.0
    }

    pub(crate) fn parse_hex(value: &str) -> Result<Self, String> {
        if value.len() != ID_BYTES * 2 {
            return Err("identifier must contain 32 hexadecimal characters".to_string());
        }
        let mut bytes = [0u8; ID_BYTES];
        for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
            let high = decode_hex(pair[0])?;
            let low = decode_hex(pair[1])?;
            bytes[index] = (high << 4) | low;
        }
        Self::from_bytes(bytes)
    }
}

impl Display for Id128 {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

fn decode_hex(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("identifier contains a non-hexadecimal character".to_string()),
    }
}
