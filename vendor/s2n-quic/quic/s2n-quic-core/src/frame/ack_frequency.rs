// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::{event, frame::ExtensionTag, varint::VarInt};
use s2n_codec::{Encoder, EncoderValue};

/// `draft-ietf-quic-ack-frequency-14` ACK_FREQUENCY. The two-byte varint of `0xaf` is `40 af`.
const TAG: VarInt = VarInt::from_u32(0xaf);

macro_rules! ack_frequency_tag {
    () => {
        0xafu64
    };
}

//# ACK_FREQUENCY Frame {
//#   Type (i) = 0xaf,
//#   Sequence Number (i),
//#   Ack-Eliciting Threshold (i),
//#   Request Max Ack Delay (i),
//#   Reordering Threshold (i),
//# }

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AckFrequency {
    pub sequence: VarInt,
    pub ack_eliciting_threshold: VarInt,
    pub request_max_ack_delay: VarInt,
    pub reordering_threshold: VarInt,
}

impl AckFrequency {
    pub const fn tag(&self) -> ExtensionTag {
        TAG
    }

    /// One draft frame. `request_max_ack_delay` is the peer `min_ack_delay` in microseconds.
    pub fn draft(request_max_ack_delay: u64) -> Self {
        Self {
            sequence: VarInt::from_u8(0),
            ack_eliciting_threshold: VarInt::from_u8(1),
            request_max_ack_delay: VarInt::new(request_max_ack_delay).unwrap_or(VarInt::ZERO),
            reordering_threshold: VarInt::from_u8(1),
        }
    }
}

impl<'a> ::s2n_codec::DecoderParameterizedValue<'a> for AckFrequency {
    type Parameter = ExtensionTag;

    #[inline]
    fn decode_parameterized(
        _tag: Self::Parameter,
        buffer: ::s2n_codec::DecoderBuffer<'a>,
    ) -> ::s2n_codec::DecoderBufferResult<'a, Self> {
        let (sequence, buffer) = buffer.decode::<VarInt>()?;
        let (ack_eliciting_threshold, buffer) = buffer.decode::<VarInt>()?;
        let (request_max_ack_delay, buffer) = buffer.decode::<VarInt>()?;
        let (reordering_threshold, buffer) = buffer.decode::<VarInt>()?;
        Ok((
            AckFrequency {
                sequence,
                ack_eliciting_threshold,
                request_max_ack_delay,
                reordering_threshold,
            },
            buffer,
        ))
    }
}

impl<'a> ::s2n_codec::DecoderParameterizedValueMut<'a> for AckFrequency {
    type Parameter = ExtensionTag;

    #[inline]
    fn decode_parameterized_mut(
        _tag: Self::Parameter,
        buffer: ::s2n_codec::DecoderBufferMut<'a>,
    ) -> ::s2n_codec::DecoderBufferMutResult<'a, Self> {
        let (sequence, buffer) = buffer.decode::<VarInt>()?;
        let (ack_eliciting_threshold, buffer) = buffer.decode::<VarInt>()?;
        let (request_max_ack_delay, buffer) = buffer.decode::<VarInt>()?;
        let (reordering_threshold, buffer) = buffer.decode::<VarInt>()?;
        Ok((
            AckFrequency {
                sequence,
                ack_eliciting_threshold,
                request_max_ack_delay,
                reordering_threshold,
            },
            buffer,
        ))
    }
}

impl EncoderValue for AckFrequency {
    fn encode<E: Encoder>(&self, buffer: &mut E) {
        buffer.encode(&TAG);
        buffer.encode(&self.sequence);
        buffer.encode(&self.ack_eliciting_threshold);
        buffer.encode(&self.request_max_ack_delay);
        buffer.encode(&self.reordering_threshold);
        #[cfg(feature = "std")]
        if !core::any::type_name::<E>().contains("EncoderLenEstimator") {
            crate::witness::note_ack_frequency_frame(
                self.sequence.as_u64(),
                self.ack_eliciting_threshold.as_u64(),
                self.request_max_ack_delay.as_u64(),
                self.reordering_threshold.as_u64(),
            );
        }
    }
}

impl crate::frame::ack_elicitation::AckElicitable for AckFrequency {}
impl crate::frame::congestion_controlled::CongestionControlled for AckFrequency {}
impl crate::frame::path_validation::Probing for AckFrequency {}

impl event::IntoEvent<event::builder::Frame> for &AckFrequency {
    #[inline]
    fn into_event(self) -> event::builder::Frame {
        event::builder::Frame::AckFrequency {
            sequence: self.sequence.as_u64(),
            ack_eliciting_threshold: self.ack_eliciting_threshold.as_u64(),
            request_max_ack_delay: self.request_max_ack_delay.as_u64(),
            reordering_threshold: self.reordering_threshold.as_u64(),
        }
    }
}
