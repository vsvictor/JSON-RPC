// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::{event, frame::ExtensionTag, varint::VarInt};
use s2n_codec::{Encoder, EncoderValue};

/// RFC 10069 PATH_ABANDON. The two-byte varint of `0x3e75` is `7e 75`.
const TAG: VarInt = VarInt::from_u32(0x3e75);

macro_rules! path_abandon_tag {
    () => {
        0x3e75u64
    };
}

//# PATH_ABANDON Frame {
//#   Type (i) = 0x3e75,
//#   Path ID (i),
//#   Error Code (i),
//# }

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PathAbandon {
    pub path_id: VarInt,
    pub error_code: VarInt,
}

impl PathAbandon {
    pub const fn tag(&self) -> ExtensionTag {
        TAG
    }

    pub const fn new(path_id: VarInt, error_code: VarInt) -> Self {
        Self {
            path_id,
            error_code,
        }
    }
}

impl<'a> ::s2n_codec::DecoderParameterizedValue<'a> for PathAbandon {
    type Parameter = ExtensionTag;

    #[inline]
    fn decode_parameterized(
        _tag: Self::Parameter,
        buffer: ::s2n_codec::DecoderBuffer<'a>,
    ) -> ::s2n_codec::DecoderBufferResult<'a, Self> {
        let (path_id, buffer) = buffer.decode::<VarInt>()?;
        let (error_code, buffer) = buffer.decode::<VarInt>()?;
        Ok((
            PathAbandon {
                path_id,
                error_code,
            },
            buffer,
        ))
    }
}

impl<'a> ::s2n_codec::DecoderParameterizedValueMut<'a> for PathAbandon {
    type Parameter = ExtensionTag;

    #[inline]
    fn decode_parameterized_mut(
        _tag: Self::Parameter,
        buffer: ::s2n_codec::DecoderBufferMut<'a>,
    ) -> ::s2n_codec::DecoderBufferMutResult<'a, Self> {
        let (path_id, buffer) = buffer.decode::<VarInt>()?;
        let (error_code, buffer) = buffer.decode::<VarInt>()?;
        Ok((
            PathAbandon {
                path_id,
                error_code,
            },
            buffer,
        ))
    }
}

impl EncoderValue for PathAbandon {
    fn encode<E: Encoder>(&self, buffer: &mut E) {
        buffer.encode(&TAG);
        buffer.encode(&self.path_id);
        buffer.encode(&self.error_code);
        #[cfg(feature = "std")]
        crate::witness::note_abandon_wire(self.path_id.as_u64(), self.error_code.as_u64());
    }
}

impl crate::frame::ack_elicitation::AckElicitable for PathAbandon {}
impl crate::frame::congestion_controlled::CongestionControlled for PathAbandon {}
impl crate::frame::path_validation::Probing for PathAbandon {}

impl event::IntoEvent<event::builder::Frame> for &PathAbandon {
    #[inline]
    fn into_event(self) -> event::builder::Frame {
        event::builder::Frame::PathAbandon {
            path_id: self.path_id.as_u64(),
            error_code: self.error_code.as_u64(),
        }
    }
}
