use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use rand::{RngExt, SeedableRng};
use rand_pcg::Pcg32;

use crate::congestion::ControllerMetrics;
use crate::congestion::bbr::bw_estimation::BandwidthEstimation;
use crate::congestion::bbr::min_max::MinMax;
use crate::connection::RttEstimator;
use crate::{AckFrequencyConfig, Duration, Instant};

use super::{BASE_DATAGRAM_SIZE, Controller, ControllerFactory};

mod bw_estimation;
mod min_max;

/// Congestion controller kept from the quiche BBR sender.
///
/// The automaton is not a full rewrite of
/// [draft-ietf-ccwg-bbr-07](https://datatracker.ietf.org/doc/html/draft-ietf-ccwg-bbr-07).
/// That draft is Experimental, published 2026-11-02, and expires 2027-05-06. It is not an RFC.
/// The four ProbeBW phases, their gains, the boolean cycle, and the inflight_longterm
/// increment are pure functions. The packet path remains an incomplete `-07`.
/// `window` keeps Startup, the ProbeBw gain cycle, ProbeRtt, and recovery, then raises
/// the result with the §5.5.8.2 QUIC offload budget. The ACK-frequency increment is part of
/// that budget only after [`BbrConfig::ack_frequency_offload`].
#[derive(Debug, Clone)]
pub struct Bbr {
    config: Arc<BbrConfig>,
    current_mtu: u64,
    max_bandwidth: BandwidthEstimation,
    acked_bytes: u64,
    mode: Mode,
    loss_state: LossState,
    recovery_state: RecoveryState,
    recovery_window: u64,
    is_at_full_bandwidth: bool,
    pacing_gain: f32,
    high_gain: f32,
    drain_gain: f32,
    cwnd_gain: f32,
    high_cwnd_gain: f32,
    last_cycle_start: Option<Instant>,
    current_cycle_offset: u8,
    init_cwnd: u64,
    min_cwnd: u64,
    prev_in_flight_count: u64,
    exit_probe_rtt_at: Option<Instant>,
    probe_rtt_last_started_at: Option<Instant>,
    min_rtt: Duration,
    exiting_quiescence: bool,
    pacing_rate: u64,
    max_acked_packet_number: u64,
    max_sent_packet_number: u64,
    end_recovery_at_packet_number: u64,
    cwnd: u64,
    current_round_trip_end_packet_number: u64,
    round_count: u64,
    bw_at_last_round: u64,
    round_wo_bw_gain: u64,
    ack_aggregation: AckAggregationState,
    random_number_generator: Pcg32,
    probe_bw_numbers: Option<ProbeBwNumbers>,
    probe_bw_phase: Option<ProbeBwPhase>,
    stored_headroom: Option<u64>,
    stored_short_term: Option<u64>,
    stored_undo: Option<UndoState>,
}

impl Bbr {
    /// Construct a state using the given `config` and current time `now`
    pub fn new(config: Arc<BbrConfig>, current_mtu: u16) -> Self {
        let initial_window = config.initial_window;
        Self {
            config,
            current_mtu: current_mtu as u64,
            max_bandwidth: BandwidthEstimation::default(),
            acked_bytes: 0,
            mode: Mode::Startup,
            loss_state: Default::default(),
            recovery_state: RecoveryState::NotInRecovery,
            recovery_window: 0,
            is_at_full_bandwidth: false,
            pacing_gain: K_DEFAULT_HIGH_GAIN,
            high_gain: K_DEFAULT_HIGH_GAIN,
            drain_gain: 1.0 / K_DEFAULT_HIGH_GAIN,
            cwnd_gain: K_DEFAULT_HIGH_GAIN,
            high_cwnd_gain: K_DEFAULT_HIGH_GAIN,
            last_cycle_start: None,
            current_cycle_offset: 0,
            init_cwnd: initial_window,
            min_cwnd: calculate_min_window(current_mtu as u64),
            prev_in_flight_count: 0,
            exit_probe_rtt_at: None,
            probe_rtt_last_started_at: None,
            min_rtt: Default::default(),
            exiting_quiescence: false,
            pacing_rate: 0,
            max_acked_packet_number: 0,
            max_sent_packet_number: 0,
            end_recovery_at_packet_number: 0,
            cwnd: initial_window,
            current_round_trip_end_packet_number: 0,
            round_count: 0,
            bw_at_last_round: 0,
            round_wo_bw_gain: 0,
            ack_aggregation: AckAggregationState::default(),
            random_number_generator: Pcg32::from_rng(&mut rand::rng()),
            probe_bw_numbers: None,
            probe_bw_phase: None,
            stored_headroom: None,
            stored_short_term: None,
            stored_undo: None,
        }
    }

    fn enter_startup_mode(&mut self) {
        self.mode = Mode::Startup;
        self.pacing_gain = self.high_gain;
        self.cwnd_gain = self.high_cwnd_gain;
    }

    fn enter_probe_bandwidth_mode(&mut self, now: Instant) {
        if let Some(numbers) = self.collected_probe_bw_numbers() {
            self.enter_collected_probe_bw(numbers);
            return;
        }
        self.mode = Mode::ProbeBw;
        self.cwnd_gain = K_DERIVED_HIGH_CWNDGAIN;
        self.last_cycle_start = Some(now);
        // Pick a random offset for the gain cycle out of {0, 2..7} range. 1 is
        // excluded because in that case increased gain and decreased gain would not
        // follow each other.
        let mut rand_index = self
            .random_number_generator
            .random_range(0..K_PACING_GAIN.len() as u8 - 1);
        if rand_index >= 1 {
            rand_index += 1;
        }
        self.current_cycle_offset = rand_index;
        self.pacing_gain = K_PACING_GAIN[rand_index as usize];
    }

    fn update_recovery_state(&mut self, is_round_start: bool) {
        // Exit recovery when there are no losses for a round.
        if self.loss_state.has_losses() {
            self.end_recovery_at_packet_number = self.max_sent_packet_number;
        }
        match self.recovery_state {
            // Enter conservation on the first loss.
            RecoveryState::NotInRecovery if self.loss_state.has_losses() => {
                self.recovery_state = RecoveryState::Conservation;
                // This will cause the |recovery_window| to be set to the
                // correct value in CalculateRecoveryWindow().
                self.recovery_window = 0;
                // Since the conservation phase is meant to be lasting for a whole
                // round, extend the current round as if it were started right now.
                self.current_round_trip_end_packet_number = self.max_sent_packet_number;
            }
            RecoveryState::Growth | RecoveryState::Conservation => {
                if self.recovery_state == RecoveryState::Conservation && is_round_start {
                    self.recovery_state = RecoveryState::Growth;
                }
                // Exit recovery if appropriate.
                if !self.loss_state.has_losses()
                    && self.max_acked_packet_number > self.end_recovery_at_packet_number
                {
                    self.recovery_state = RecoveryState::NotInRecovery;
                }
            }
            _ => {}
        }
    }

    fn update_gain_cycle_phase(&mut self, now: Instant, in_flight: u64) {
        if let Some(numbers) = self.collected_probe_bw_numbers() {
            if let Some(phase) = self.probe_bw_phase {
                self.update_collected_probe_bw(numbers, phase);
                return;
            }
        }
        // In most cases, the cycle is advanced after an RTT passes.
        let mut should_advance_gain_cycling = self
            .last_cycle_start
            .map(|last_cycle_start| now.duration_since(last_cycle_start) > self.min_rtt)
            .unwrap_or(false);
        // If the pacing gain is above 1.0, the connection is trying to probe the
        // bandwidth by increasing the number of bytes in flight to at least
        // pacing_gain * BDP.  Make sure that it actually reaches the target, as
        // long as there are no losses suggesting that the buffers are not able to
        // hold that much.
        if self.pacing_gain > 1.0
            && !self.loss_state.has_losses()
            && self.prev_in_flight_count < self.get_target_cwnd(self.pacing_gain)
        {
            should_advance_gain_cycling = false;
        }

        // If pacing gain is below 1.0, the connection is trying to drain the extra
        // queue which could have been incurred by probing prior to it.  If the
        // number of bytes in flight falls down to the estimated BDP value earlier,
        // conclude that the queue has been successfully drained and exit this cycle
        // early.
        if self.pacing_gain < 1.0 && in_flight <= self.get_target_cwnd(1.0) {
            should_advance_gain_cycling = true;
        }

        if should_advance_gain_cycling {
            self.current_cycle_offset = (self.current_cycle_offset + 1) % K_PACING_GAIN.len() as u8;
            self.last_cycle_start = Some(now);
            // Stay in low gain mode until the target BDP is hit.  Low gain mode
            // will be exited immediately when the target BDP is achieved.
            if DRAIN_TO_TARGET
                && self.pacing_gain < 1.0
                && (K_PACING_GAIN[self.current_cycle_offset as usize] - 1.0).abs() < f32::EPSILON
                && in_flight > self.get_target_cwnd(1.0)
            {
                return;
            }
            self.pacing_gain = K_PACING_GAIN[self.current_cycle_offset as usize];
        }
    }

    /// `Some` only when the number record is collected.
    /// A spurious record with no saved Undo is not collected yet.
    fn collected_probe_bw_numbers(&self) -> Option<ProbeBwNumbers> {
        let numbers = self.probe_bw_numbers?;
        if numbers.spurious && numbers.saved.is_none() {
            None
        } else {
            Some(numbers)
        }
    }

    /// One ProbeBW entry from already collected numbers. Does not read `now`
    /// and does not advance `current_cycle_offset`.
    fn enter_collected_probe_bw(&mut self, numbers: ProbeBwNumbers) {
        self.stored_short_term = inflight_shortterm(numbers.short_term);
        self.stored_headroom = headroom(numbers.limit, numbers.smss);
        if let Some(restored) = restore_collected_undo(&numbers) {
            self.stored_undo = Some(restored);
        } else if numbers.loss && !numbers.spurious {
            self.stored_undo = Some(save_undo(
                None,
                numbers.bw_shortterm,
                self.stored_short_term,
                numbers.limit,
            ));
        }
        let limit = collected_cruise_limit(&numbers);
        let (cruise, down) = collected_cruise_and_down(&numbers, limit);
        let entered = advance_collected(ProbeBwStep::Enter, &numbers, cruise, down);
        let phase = advance_collected(ProbeBwStep::In(entered), &numbers, cruise, down);
        self.probe_bw_phase = Some(phase);
        self.mode = Mode::ProbeBw;
        self.pacing_gain = probe_bw_gains(phase).0 as f32 / 1000.0;
    }

    /// Recompute the phase from the record. Does not read `now`, does not run
    /// `K_PACING_GAIN`, and does not write the stored Undo again.
    fn update_collected_probe_bw(&mut self, numbers: ProbeBwNumbers, phase: ProbeBwPhase) {
        let limit = collected_cruise_limit(&numbers);
        let (cruise, down) = collected_cruise_and_down(&numbers, limit);
        let phase = advance_collected(ProbeBwStep::In(phase), &numbers, cruise, down);
        self.probe_bw_phase = Some(phase);
        self.pacing_gain = probe_bw_gains(phase).0 as f32 / 1000.0;
    }

    fn maybe_exit_startup_or_drain(&mut self, now: Instant, in_flight: u64) {
        if self.mode == Mode::Startup && self.is_at_full_bandwidth {
            self.mode = Mode::Drain;
            self.pacing_gain = self.drain_gain;
            self.cwnd_gain = self.high_cwnd_gain;
        }
        if self.mode == Mode::Drain && in_flight <= self.get_target_cwnd(1.0) {
            self.enter_probe_bandwidth_mode(now);
        }
    }

    fn is_min_rtt_expired(&self, now: Instant, app_limited: bool) -> bool {
        !app_limited
            && self
                .probe_rtt_last_started_at
                .map(|last| now.saturating_duration_since(last) > Duration::from_secs(10))
                .unwrap_or(true)
    }

    fn maybe_enter_or_exit_probe_rtt(
        &mut self,
        now: Instant,
        is_round_start: bool,
        bytes_in_flight: u64,
        app_limited: bool,
    ) {
        let min_rtt_expired = self.is_min_rtt_expired(now, app_limited);
        if min_rtt_expired && !self.exiting_quiescence && self.mode != Mode::ProbeRtt {
            self.mode = Mode::ProbeRtt;
            self.pacing_gain = 1.0;
            // Do not decide on the time to exit ProbeRtt until the
            // |bytes_in_flight| is at the target small value.
            self.exit_probe_rtt_at = None;
            self.probe_rtt_last_started_at = Some(now);
        }

        if self.mode == Mode::ProbeRtt {
            match self.exit_probe_rtt_at {
                None => {
                    // If the window has reached the appropriate size, schedule exiting
                    // ProbeRtt.  The CWND during ProbeRtt is
                    // kMinimumCongestionWindow, but we allow an extra packet since QUIC
                    // checks CWND before sending a packet.
                    if bytes_in_flight < self.get_probe_rtt_cwnd() + self.current_mtu {
                        const K_PROBE_RTT_TIME: Duration = Duration::from_millis(200);
                        self.exit_probe_rtt_at = Some(now + K_PROBE_RTT_TIME);
                    }
                }
                Some(exit_time) if is_round_start && now >= exit_time => {
                    if !self.is_at_full_bandwidth {
                        self.enter_startup_mode();
                    } else {
                        self.enter_probe_bandwidth_mode(now);
                    }
                }
                Some(_) => {}
            }
        }

        self.exiting_quiescence = false;
    }

    fn get_target_cwnd(&self, gain: f32) -> u64 {
        let bw = self.max_bandwidth.get_estimate();
        let bdp = self.min_rtt.as_micros() as u64 * bw;
        let bdpf = bdp as f64;
        let cwnd = ((gain as f64 * bdpf) / 1_000_000f64) as u64;
        // BDP estimate will be zero if no bandwidth samples are available yet.
        if cwnd == 0 {
            return self.init_cwnd;
        }
        cwnd.max(self.min_cwnd)
    }

    fn get_probe_rtt_cwnd(&self) -> u64 {
        const K_MODERATE_PROBE_RTT_MULTIPLIER: f32 = 0.75;
        if PROBE_RTT_BASED_ON_BDP {
            return self.get_target_cwnd(K_MODERATE_PROBE_RTT_MULTIPLIER);
        }
        self.min_cwnd
    }

    fn calculate_pacing_rate(&mut self) {
        let bw = self.max_bandwidth.get_estimate();
        if bw == 0 {
            return;
        }
        let target_rate = (bw as f64 * self.pacing_gain as f64) as u64;
        if self.is_at_full_bandwidth {
            self.pacing_rate = target_rate;
            return;
        }

        // Pace at the rate of initial_window / RTT as soon as RTT measurements are
        // available.
        if self.pacing_rate == 0 && self.min_rtt.as_nanos() != 0 {
            self.pacing_rate =
                BandwidthEstimation::bw_from_delta(self.init_cwnd, self.min_rtt).unwrap();
            return;
        }

        // Do not decrease the pacing rate during startup.
        if self.pacing_rate < target_rate {
            self.pacing_rate = target_rate;
        }
    }

    fn calculate_cwnd(&mut self, bytes_acked: u64, excess_acked: u64) {
        if self.mode == Mode::ProbeRtt {
            return;
        }
        let mut target_window = self.get_target_cwnd(self.cwnd_gain);
        if self.is_at_full_bandwidth {
            // Add the max recently measured ack aggregation to CWND.
            target_window += self.ack_aggregation.max_ack_height.get();
        } else {
            // Add the most recent excess acked.  Because CWND never decreases in
            // STARTUP, this will automatically create a very localized max filter.
            target_window += excess_acked;
        }
        // Instead of immediately setting the target CWND as the new one, BBR grows
        // the CWND towards |target_window| by only increasing it |bytes_acked| at a
        // time.
        if self.is_at_full_bandwidth {
            self.cwnd = target_window.min(self.cwnd + bytes_acked);
        } else if (self.cwnd_gain < target_window as f32) || (self.acked_bytes < self.init_cwnd) {
            // If the connection is not yet out of startup phase, do not decrease
            // the window.
            self.cwnd += bytes_acked;
        }

        // Enforce the limits on the congestion window.
        if self.cwnd < self.min_cwnd {
            self.cwnd = self.min_cwnd;
        }
    }

    fn calculate_recovery_window(&mut self, bytes_acked: u64, bytes_lost: u64, in_flight: u64) {
        if !self.recovery_state.in_recovery() {
            return;
        }
        // Set up the initial recovery window.
        if self.recovery_window == 0 {
            self.recovery_window = self.min_cwnd.max(in_flight + bytes_acked);
            return;
        }

        // Remove losses from the recovery window, while accounting for a potential
        // integer underflow.
        if self.recovery_window >= bytes_lost {
            self.recovery_window -= bytes_lost;
        } else {
            // k_max_segment_size = current_mtu
            self.recovery_window = self.current_mtu;
        }
        // In CONSERVATION mode, just subtracting losses is sufficient.  In GROWTH,
        // release additional |bytes_acked| to achieve a slow-start-like behavior.
        if self.recovery_state == RecoveryState::Growth {
            self.recovery_window += bytes_acked;
        }

        // Sanity checks.  Ensure that we always allow to send at least an MSS or
        // |bytes_acked| in response, whichever is larger.
        self.recovery_window = self
            .recovery_window
            .max(in_flight + bytes_acked)
            .max(self.min_cwnd);
    }

    /// <https://datatracker.ietf.org/doc/html/draft-cardwell-iccrg-bbr-congestion-control#section-4.3.2.2>
    fn check_if_full_bw_reached(&mut self, app_limited: bool) {
        if app_limited {
            return;
        }
        let target = (self.bw_at_last_round as f64 * K_STARTUP_GROWTH_TARGET as f64) as u64;
        let bw = self.max_bandwidth.get_estimate();
        if bw >= target {
            self.bw_at_last_round = bw;
            self.round_wo_bw_gain = 0;
            self.ack_aggregation.max_ack_height.reset();
            return;
        }

        self.round_wo_bw_gain += 1;
        if self.round_wo_bw_gain >= K_ROUND_TRIPS_WITHOUT_GROWTH_BEFORE_EXITING_STARTUP as u64
            || (self.recovery_state.in_recovery())
        {
            self.is_at_full_bandwidth = true;
        }
    }

    fn quic_offload_budget(&self) -> u64 {
        let delay_us = self
            .config
            .max_ack_delay
            .map(|delay| u64::try_from(delay.as_micros()).unwrap_or(u64::MAX));
        offload_budget(
            self.pacing_rate,
            self.current_mtu,
            self.config.ack_frequency,
            self.config.ack_eliciting_threshold,
            delay_us,
            self.max_bandwidth.get_estimate(),
        )
    }
}

impl Controller for Bbr {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
        self.max_sent_packet_number = last_packet_number;
        self.max_bandwidth.on_sent(now, bytes);
    }

    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        rtt: &RttEstimator,
    ) {
        self.max_bandwidth
            .on_ack(now, sent, bytes, self.round_count, app_limited);
        self.acked_bytes += bytes;
        if self.is_min_rtt_expired(now, app_limited) || self.min_rtt > rtt.min() {
            self.min_rtt = rtt.min();
        }
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        let bytes_acked = self.max_bandwidth.bytes_acked_this_window();
        let excess_acked = self.ack_aggregation.update_ack_aggregation_bytes(
            bytes_acked,
            now,
            self.round_count,
            self.max_bandwidth.get_estimate(),
        );
        self.max_bandwidth.end_acks(self.round_count, app_limited);
        if let Some(largest_acked_packet) = largest_packet_num_acked {
            self.max_acked_packet_number = largest_acked_packet;
        }

        let mut is_round_start = false;
        if bytes_acked > 0 {
            is_round_start =
                self.max_acked_packet_number > self.current_round_trip_end_packet_number;
            if is_round_start {
                self.current_round_trip_end_packet_number = self.max_sent_packet_number;
                self.round_count += 1;
            }
        }

        self.update_recovery_state(is_round_start);

        if self.mode == Mode::ProbeBw {
            self.update_gain_cycle_phase(now, in_flight);
        }

        if is_round_start && !self.is_at_full_bandwidth {
            self.check_if_full_bw_reached(app_limited);
        }

        self.maybe_exit_startup_or_drain(now, in_flight);

        self.maybe_enter_or_exit_probe_rtt(now, is_round_start, in_flight, app_limited);

        // After the model is updated, recalculate the pacing rate and congestion window.
        self.calculate_pacing_rate();
        self.calculate_cwnd(bytes_acked, excess_acked);
        self.calculate_recovery_window(bytes_acked, self.loss_state.lost_bytes, in_flight);

        self.prev_in_flight_count = in_flight;
        self.loss_state.reset();
    }

    fn on_congestion_event(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _is_persistent_congestion: bool,
        lost_bytes: u64,
    ) {
        self.loss_state.lost_bytes += lost_bytes;
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.current_mtu = new_mtu as u64;
        self.min_cwnd = calculate_min_window(self.current_mtu);
        self.init_cwnd = self.config.initial_window.max(self.min_cwnd);
        self.cwnd = self.cwnd.max(self.min_cwnd);
    }

    fn window(&self) -> u64 {
        let cwnd = if self.mode == Mode::ProbeRtt {
            self.get_probe_rtt_cwnd()
        } else if self.recovery_state.in_recovery() && self.mode != Mode::Startup {
            self.cwnd.min(self.recovery_window)
        } else {
            self.cwnd
        };
        cwnd.max(quantization_budget(
            cwnd,
            self.quic_offload_budget(),
            self.min_cwnd,
        ))
    }

    fn metrics(&self) -> ControllerMetrics {
        ControllerMetrics {
            congestion_window: self.window(),
            ssthresh: None,
            pacing_rate: Some(self.pacing_rate * 8),
        }
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.config.initial_window
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// Configuration for the [`Bbr`] congestion controller
#[derive(Debug, Clone)]
pub struct BbrConfig {
    initial_window: u64,
    /// draft-ietf-ccwg-bbr-07 §5.5.8.2. False leaves the ACK-frequency increment at 0.
    ack_frequency: bool,
    /// Ack-eliciting packet count from draft-ietf-quic-ack-frequency-14 §4.
    ack_eliciting_threshold: u64,
    /// Requested Max Ack Delay. `None` makes the delay volume 0.
    max_ack_delay: Option<Duration>,
}

impl BbrConfig {
    /// Default limit on the amount of outstanding data in bytes.
    ///
    /// Recommended value: `min(10 * max_datagram_size, max(2 * max_datagram_size, 14720))`
    pub fn initial_window(&mut self, value: u64) -> &mut Self {
        self.initial_window = value;
        self
    }

    /// Record the ACK-frequency increment. The numbers are ignored while this
    /// was not called, and a missing delay still yields an increment of 0.
    pub fn ack_frequency_offload(&mut self, config: &AckFrequencyConfig) -> &mut Self {
        self.ack_frequency = true;
        self.ack_eliciting_threshold = config.ack_eliciting_threshold.into_inner();
        self.max_ack_delay = config.max_ack_delay;
        self
    }
}

impl Default for BbrConfig {
    fn default() -> Self {
        Self {
            initial_window: K_MAX_INITIAL_CONGESTION_WINDOW * BASE_DATAGRAM_SIZE,
            ack_frequency: false,
            ack_eliciting_threshold: 0,
            max_ack_delay: None,
        }
    }
}

impl ControllerFactory for BbrConfig {
    fn build(self: Arc<Self>, _now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(Bbr::new(self, current_mtu))
    }
}

#[derive(Debug, Default, Copy, Clone)]
struct AckAggregationState {
    max_ack_height: MinMax,
    aggregation_epoch_start_time: Option<Instant>,
    aggregation_epoch_bytes: u64,
}

impl AckAggregationState {
    fn update_ack_aggregation_bytes(
        &mut self,
        newly_acked_bytes: u64,
        now: Instant,
        round: u64,
        max_bandwidth: u64,
    ) -> u64 {
        // Compute how many bytes are expected to be delivered, assuming max
        // bandwidth is correct.
        let expected_bytes_acked = max_bandwidth
            * now
                .saturating_duration_since(self.aggregation_epoch_start_time.unwrap_or(now))
                .as_micros() as u64
            / 1_000_000;

        // Reset the current aggregation epoch as soon as the ack arrival rate is
        // less than or equal to the max bandwidth.
        if self.aggregation_epoch_bytes <= expected_bytes_acked {
            // Reset to start measuring a new aggregation epoch.
            self.aggregation_epoch_bytes = newly_acked_bytes;
            self.aggregation_epoch_start_time = Some(now);
            return 0;
        }

        // Compute how many extra bytes were delivered vs max bandwidth.
        // Include the bytes most recently acknowledged to account for stretch acks.
        self.aggregation_epoch_bytes += newly_acked_bytes;
        let diff = self.aggregation_epoch_bytes - expected_bytes_acked;
        self.max_ack_height.update_max(round, diff);
        diff
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Mode {
    // Startup phase of the connection.
    Startup,
    // After achieving the highest possible bandwidth during the startup, lower
    // the pacing rate in order to drain the queue.
    Drain,
    // Cruising mode.
    ProbeBw,
    // Temporarily slow down sending in order to empty the buffer and measure
    // the real minimum RTT.
    ProbeRtt,
}

// Indicates how the congestion control limits the amount of bytes in flight.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum RecoveryState {
    // Do not limit.
    NotInRecovery,
    // Allow an extra outstanding byte for each byte acknowledged.
    Conservation,
    // Allow two extra outstanding bytes for each byte acknowledged (slow
    // start).
    Growth,
}

impl RecoveryState {
    pub(super) fn in_recovery(&self) -> bool {
        !matches!(self, Self::NotInRecovery)
    }
}

#[derive(Debug, Clone, Default)]
struct LossState {
    lost_bytes: u64,
}

impl LossState {
    pub(super) fn reset(&mut self) {
        self.lost_bytes = 0;
    }

    pub(super) fn has_losses(&self) -> bool {
        self.lost_bytes != 0
    }
}

fn calculate_min_window(current_mtu: u64) -> u64 {
    4 * current_mtu
}

/// `C.send_quantum` from draft-ietf-ccwg-bbr-07 §5.5.8.2.
///
/// `pacing_rate` is bytes per second. The product with 1 ms is capped at 65536
/// bytes and then raised to `2 * SMSS`. A zero rate is `2 * SMSS`.
fn send_quantum(pacing_rate: u64, smss: u64) -> u64 {
    let floor = 2 * smss;
    if pacing_rate == 0 {
        return floor;
    }
    (pacing_rate / 1_000).min(65_536).max(floor)
}

/// Byte volume `min(threshold * SMSS, delay_us * max_bw / 1_000_000)`.
///
/// The switch stays off unless this profile recorded ACK frequency. A missing
/// requested delay makes the delay volume 0, so the increment is 0.
fn ack_frequency_increment(
    ack_frequency: bool,
    ack_eliciting_threshold: u64,
    requested_max_ack_delay_us: Option<u64>,
    max_bw: u64,
    smss: u64,
) -> u64 {
    if !ack_frequency {
        return 0;
    }
    let Some(delay_us) = requested_max_ack_delay_us else {
        return 0;
    };
    let threshold_bytes = ack_eliciting_threshold.saturating_mul(smss);
    let delay_bytes = delay_us.saturating_mul(max_bw) / 1_000_000;
    threshold_bytes.min(delay_bytes)
}

/// QUIC offload budget. This stack has no pacing offload, so the budget is
/// `send_quantum` plus the ACK-frequency increment. The TCP factor `3 * send_quantum`
/// is not used.
fn offload_budget(
    pacing_rate: u64,
    smss: u64,
    ack_frequency: bool,
    ack_eliciting_threshold: u64,
    requested_max_ack_delay_us: Option<u64>,
    max_bw: u64,
) -> u64 {
    send_quantum(pacing_rate, smss).saturating_add(ack_frequency_increment(
        ack_frequency,
        ack_eliciting_threshold,
        requested_max_ack_delay_us,
        max_bw,
        smss,
    ))
}

/// `max(inflight, offload_budget)` then `max(..., MinPipeCwnd)`.
fn quantization_budget(inflight: u64, offload_budget: u64, min_pipe_cwnd: u64) -> u64 {
    inflight.max(offload_budget).max(min_pipe_cwnd)
}

/// Numbers already collected for one ProbeBW decision.
///
/// The packet path does not read the controller clock to choose a phase.
/// `spurious` with `saved == None` means the record is not collected yet.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct ProbeBwNumbers {
    inflight: u64,
    limit: Option<u64>,
    bdp: u64,
    smss: u64,
    bw_shortterm: Option<u64>,
    short_term: Option<u64>,
    loss: bool,
    elapsed: u64,
    down_bound: u64,
    round_start: bool,
    spurious: bool,
    saved: Option<UndoState>,
}

/// Four ProbeBW phases from draft-ietf-ccwg-bbr-07 §5.3.3. Separate from [`Mode`].
///
/// A collected [`ProbeBwNumbers`] record makes the packet path take these phases.
/// Without that record the `K_PACING_GAIN` cycle stays. Startup `2.77` and Drain
/// `0.5` are not represented here and do not replace `K_DEFAULT_HIGH_GAIN`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ProbeBwPhase {
    Down,
    Cruise,
    Refill,
    Up,
}

/// Pacing and cwnd gains in thousandths of one. `900` is `0.90`, `2250` is `2.25`.
fn probe_bw_gains(phase: ProbeBwPhase) -> (u32, u32) {
    match phase {
        ProbeBwPhase::Down => (900, 2000),
        ProbeBwPhase::Cruise => (1000, 2000),
        ProbeBwPhase::Refill => (1000, 2000),
        ProbeBwPhase::Up => (1250, 2250),
    }
}

/// Where the §5.3.3.9 cycle is entered. The function does not measure time,
/// inflight, or loss.
enum ProbeBwStep {
    /// Entering ProbeBW. The result is ProbeBW_DOWN.
    Enter,
    In(ProbeBwPhase),
    /// Leaving ProbeRTT. Without `full_bw_reached` none of the four phases is returned.
    ExitProbeRtt,
}

/// One step of the ProbeBW cycle. Flags are explicit; branches do not fall through.
fn advance_probe_bw(
    step: ProbeBwStep,
    time_to_probe: bool,
    time_to_cruise: bool,
    round_start: bool,
    time_to_go_down: bool,
    full_bw_reached: bool,
) -> Option<ProbeBwPhase> {
    match step {
        ProbeBwStep::Enter => Some(ProbeBwPhase::Down),
        ProbeBwStep::ExitProbeRtt => full_bw_reached.then_some(ProbeBwPhase::Cruise),
        ProbeBwStep::In(ProbeBwPhase::Down) => Some(if time_to_probe {
            ProbeBwPhase::Refill
        } else if time_to_cruise {
            ProbeBwPhase::Cruise
        } else {
            ProbeBwPhase::Down
        }),
        ProbeBwStep::In(ProbeBwPhase::Cruise) => Some(if time_to_probe {
            ProbeBwPhase::Refill
        } else {
            ProbeBwPhase::Cruise
        }),
        // `time_to_probe` does not cut a REFILL round short.
        ProbeBwStep::In(ProbeBwPhase::Refill) => Some(if round_start {
            ProbeBwPhase::Up
        } else {
            ProbeBwPhase::Refill
        }),
        ProbeBwStep::In(ProbeBwPhase::Up) => Some(if time_to_go_down {
            ProbeBwPhase::Down
        } else {
            ProbeBwPhase::Up
        }),
    }
}

/// `inflight_longterm`. `None` is the draft's Infinity, not `0` and not `u64::MAX`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct InflightLongterm {
    limit: Option<u64>,
    accumulated: u64,
    /// `None` or `Some(0)` skips the division. The slope may still replace this.
    per_inc: Option<u64>,
    rounds: u32,
}

/// §5.3.3.9 `ProbeInflightLongtermUpward`, then the slope when `round_start` is set
/// and the call did not return early.
fn probe_inflight_longterm_upward(
    state: &mut InflightLongterm,
    cwnd_limited: bool,
    cwnd: u64,
    newly_acked: u64,
    smss: u64,
    round_start: bool,
) {
    let below_limit = match state.limit {
        None => true,
        Some(limit) => cwnd < limit,
    };
    if !cwnd_limited || below_limit {
        return;
    }
    state.accumulated = state.accumulated.saturating_add(newly_acked);
    if let Some(per_inc) = state.per_inc.filter(|per_inc| *per_inc > 0) {
        if state.accumulated >= per_inc {
            let delta = state.accumulated / per_inc;
            state.accumulated -= delta * per_inc;
            let limit = state.limit.expect("limit is present when the flow is not below it");
            state.limit = Some(limit.saturating_add(delta.saturating_mul(smss)));
        }
    }
    if round_start {
        raise_inflight_longterm_slope(state, cwnd, smss);
    }
}

/// `RaiseInflightLongtermSlope`. `growth` is `1 << rounds` before the counter moves.
fn raise_inflight_longterm_slope(state: &mut InflightLongterm, cwnd: u64, smss: u64) {
    let rounds = state.rounds.min(30);
    let growth = 1u64 << rounds;
    state.rounds = (rounds + 1).min(30);
    state.per_inc = Some((cwnd / growth).max(smss));
}

/// §5.6.4.2 ceiling: `max(inflight, offload budget, MinPipeCwnd)`, plus `2 * SMSS`
/// only in ProbeBW_UP.
fn probe_bw_ceiling(
    phase: ProbeBwPhase,
    inflight: u64,
    offload_budget: u64,
    min_pipe_cwnd: u64,
    smss: u64,
) -> u64 {
    let ceiling = inflight.max(offload_budget).max(min_pipe_cwnd);
    if phase == ProbeBwPhase::Up {
        ceiling.saturating_add(smss.saturating_mul(2))
    } else {
        ceiling
    }
}

/// Label stored in an Undo record. This is not written into [`Mode`].
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum UndoLabel {
    Startup,
    ProbeBwUp,
}

/// One Undo record. A label `None` is the draft's None.
/// A bound `None` is Infinity, not `0` and not `u64::MAX`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct UndoState {
    label: Option<UndoLabel>,
    bw_shortterm: Option<u64>,
    inflight_shortterm: Option<u64>,
    inflight_longterm: Option<u64>,
}

/// `inflight_shortterm` from draft-ietf-ccwg-bbr-07 §2.9.2.
///
/// The bound is returned as passed. `None` stays absent. `Some(0)` stays zero.
/// `Some(u64::MAX)` stays that number.
fn inflight_shortterm(bound: Option<u64>) -> Option<u64> {
    bound
}

/// Copy the four fields. This does not zero them and does not write `u64::MAX`.
fn save_undo(
    label: Option<UndoLabel>,
    bw_shortterm: Option<u64>,
    inflight_shortterm: Option<u64>,
    inflight_longterm: Option<u64>,
) -> UndoState {
    UndoState {
        label,
        bw_shortterm,
        inflight_shortterm,
        inflight_longterm,
    }
}

/// Saved label, then `max` of each bound with Infinity.
///
/// Any `None` stays `None`. Two `Some` values keep the larger number.
/// This does not write [`Mode`].
fn restore_undo(
    saved: UndoState,
    bw_shortterm: Option<u64>,
    inflight_shortterm: Option<u64>,
    inflight_longterm: Option<u64>,
) -> UndoState {
    UndoState {
        label: saved.label,
        bw_shortterm: max_bound(saved.bw_shortterm, bw_shortterm),
        inflight_shortterm: max_bound(saved.inflight_shortterm, inflight_shortterm),
        inflight_longterm: max_bound(saved.inflight_longterm, inflight_longterm),
    }
}

/// `None` is Infinity and wins over every number, including `0` and `u64::MAX`.
fn max_bound(saved: Option<u64>, current: Option<u64>) -> Option<u64> {
    match (saved, current) {
        (Some(saved), Some(current)) => Some(saved.max(current)),
        _ => None,
    }
}

/// `limit * numerator / 100`, truncated. The product is a `u128`.
fn percent(limit: u64, numerator: u64) -> u64 {
    u64::try_from(u128::from(limit) * u128::from(numerator) / 100)
        .expect("a percent of a u64 fits in u64")
}

/// Headroom `max(SMSS, limit * 15 / 100)`. A missing limit stays missing.
fn headroom(limit: Option<u64>, smss: u64) -> Option<u64> {
    let limit = limit?;
    Some(smss.max(percent(limit, 15)))
}

/// CRUISE ceiling `limit * 85 / 100`. A missing limit stays missing, not `u64::MAX`.
/// This does not subtract headroom and does not apply `MinPipeCwnd`.
fn cruise_ceiling(limit: Option<u64>) -> Option<u64> {
    Some(percent(limit?, 85))
}

/// True when `inflight` is at most `bdp` and, when a ceiling is present, at most that ceiling.
/// A missing ceiling skips that check. It is not compared with `u64::MAX`.
fn time_to_cruise(inflight: u64, ceiling: Option<u64>, bdp: u64) -> bool {
    if inflight > bdp {
        return false;
    }
    match ceiling {
        None => true,
        Some(ceiling) => inflight <= ceiling,
    }
}

/// True on loss, or when the elapsed time has reached the bound.
fn time_to_go_down(loss: bool, elapsed: u64, bound: u64) -> bool {
    loss || elapsed >= bound
}

/// Restored Undo when a collected record is a spurious loss with a saved state.
/// `None` means the CRUISE ceiling stays on `numbers.limit`.
fn restore_collected_undo(numbers: &ProbeBwNumbers) -> Option<UndoState> {
    if !numbers.spurious {
        return None;
    }
    Some(restore_undo(
        numbers
            .saved
            .expect("a collected spurious record has a saved undo"),
        numbers.bw_shortterm,
        inflight_shortterm(numbers.short_term),
        numbers.limit,
    ))
}

/// Long bound for the CRUISE ceiling. A restored Undo contributes its long bound,
/// which may be absent. Otherwise the bound is the record's limit.
fn collected_cruise_limit(numbers: &ProbeBwNumbers) -> Option<u64> {
    match restore_collected_undo(numbers) {
        Some(restored) => restored.inflight_longterm,
        None => numbers.limit,
    }
}

fn collected_cruise_and_down(numbers: &ProbeBwNumbers, limit: Option<u64>) -> (bool, bool) {
    let ceiling = cruise_ceiling(limit);
    (
        time_to_cruise(numbers.inflight, ceiling, numbers.bdp),
        time_to_go_down(numbers.loss, numbers.elapsed, numbers.down_bound),
    )
}

/// `false` is `time_to_probe` only. This path has no probe-wait time.
/// `cruise` is the call of [`time_to_cruise`], not a hardcoded flag.
fn advance_collected(
    step: ProbeBwStep,
    numbers: &ProbeBwNumbers,
    cruise: bool,
    down: bool,
) -> ProbeBwPhase {
    advance_probe_bw(step, false, cruise, numbers.round_start, down, true)
        .expect("the ProbeBW cycle stays inside the four phases")
}

// The gain used for the STARTUP, equal to 2/ln(2).
const K_DEFAULT_HIGH_GAIN: f32 = 2.885;
// The newly derived CWND gain for STARTUP, 2.
const K_DERIVED_HIGH_CWNDGAIN: f32 = 2.0;
// The cycle of gains used during the ProbeBw stage.
const K_PACING_GAIN: [f32; 8] = [1.25, 0.75, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0];

const K_STARTUP_GROWTH_TARGET: f32 = 1.25;
const K_ROUND_TRIPS_WITHOUT_GROWTH_BEFORE_EXITING_STARTUP: u8 = 3;

// Do not allow initial congestion window to be greater than 200 packets.
const K_MAX_INITIAL_CONGESTION_WINDOW: u64 = 200;

const PROBE_RTT_BASED_ON_BDP: bool = true;
const DRAIN_TO_TARGET: bool = true;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{Duration, Instant};

    use super::{
        Bbr, BbrConfig, Controller, InflightLongterm, K_DEFAULT_HIGH_GAIN, K_PACING_GAIN, Mode,
        ProbeBwNumbers, ProbeBwPhase, ProbeBwStep, UndoLabel, UndoState, ack_frequency_increment,
        advance_probe_bw, cruise_ceiling, headroom, inflight_shortterm, offload_budget,
        probe_bw_ceiling, probe_bw_gains, probe_inflight_longterm_upward, quantization_budget,
        raise_inflight_longterm_slope, restore_undo, save_undo, send_quantum, time_to_cruise,
        time_to_go_down,
    };

    const SMSS: u64 = 1200;

    #[test]
    fn bbr_offload_budget_is_send_quantum_plus_the_ack_frequency_increment() {
        assert_eq!(send_quantum(2_400_000, SMSS), 2400);
        assert_eq!(send_quantum(0, SMSS), 2 * SMSS);
        assert_eq!(send_quantum(100_000_000, SMSS), 65_536);

        assert_eq!(
            offload_budget(2_400_000, SMSS, false, 10, Some(25_000), 1_000_000),
            2400
        );
        assert_eq!(
            ack_frequency_increment(true, 10, Some(25_000), 1_000_000, SMSS),
            12_000
        );
        assert_eq!(
            offload_budget(2_400_000, SMSS, true, 10, Some(25_000), 1_000_000),
            14_400
        );
        assert_eq!(
            offload_budget(2_400_000, SMSS, true, 10, None, 1_000_000),
            2400
        );
    }

    #[test]
    fn bbr_offload_quantization_floor_enters_the_window() {
        assert_eq!(quantization_budget(100, 2400, 4 * SMSS), 4800);
        assert_eq!(quantization_budget(10_000, 2400, 4 * SMSS), 10_000);

        let mut bbr = Bbr::new(Arc::new(BbrConfig::default()), SMSS as u16);
        bbr.cwnd = 100;
        bbr.prev_in_flight_count = 100;
        assert_eq!(Controller::window(&bbr), 4800);
        bbr.prev_in_flight_count = 10_000;
        assert_eq!(Controller::window(&bbr), 4800);
        bbr.cwnd = 10_000;
        assert_eq!(Controller::window(&bbr), 10_000);
    }

    #[test]
    fn bbr_probe_bw_gains_match_the_thousandths() {
        assert_eq!(probe_bw_gains(ProbeBwPhase::Down), (900, 2000));
        assert_eq!(probe_bw_gains(ProbeBwPhase::Cruise), (1000, 2000));
        assert_eq!(probe_bw_gains(ProbeBwPhase::Refill), (1000, 2000));
        assert_eq!(probe_bw_gains(ProbeBwPhase::Up), (1250, 2250));
    }

    #[test]
    fn bbr_probe_bw_cycle_follows_the_explicit_booleans() {
        let step = |step, probe, cruise, round, down, full| {
            advance_probe_bw(step, probe, cruise, round, down, full)
        };
        assert_eq!(
            step(ProbeBwStep::Enter, true, true, true, true, true),
            Some(ProbeBwPhase::Down)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Down), true, true, false, false, false),
            Some(ProbeBwPhase::Refill)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Down), false, true, false, false, false),
            Some(ProbeBwPhase::Cruise)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Down), false, false, false, false, false),
            Some(ProbeBwPhase::Down)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Cruise), true, false, false, false, false),
            Some(ProbeBwPhase::Refill)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Cruise), false, true, false, false, false),
            Some(ProbeBwPhase::Cruise)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Refill), true, false, true, false, false),
            Some(ProbeBwPhase::Up)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Refill), true, false, false, false, false),
            Some(ProbeBwPhase::Refill)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Up), false, false, false, true, false),
            Some(ProbeBwPhase::Down)
        );
        assert_eq!(
            step(ProbeBwStep::In(ProbeBwPhase::Up), true, false, false, false, false),
            Some(ProbeBwPhase::Up)
        );
        assert_eq!(
            step(ProbeBwStep::ExitProbeRtt, false, false, false, false, true),
            Some(ProbeBwPhase::Cruise)
        );
        assert_eq!(
            step(ProbeBwStep::ExitProbeRtt, false, false, false, false, false),
            None
        );
    }

    fn longterm(limit: Option<u64>, accumulated: u64, per_inc: Option<u64>, rounds: u32) -> InflightLongterm {
        InflightLongterm {
            limit,
            accumulated,
            per_inc,
            rounds,
        }
    }

    #[test]
    fn bbr_probe_bw_inflight_longterm_grows_by_delta_smss() {
        let mut state = longterm(Some(2400), 0, Some(1200), 0);
        probe_inflight_longterm_upward(&mut state, true, 2400, 2400, SMSS, false);
        assert_eq!(state.limit, Some(4800));
        assert_eq!(state.accumulated, 0);
        assert_eq!(state.per_inc, Some(1200));

        let mut held = longterm(Some(2400), 0, Some(1200), 0);
        probe_inflight_longterm_upward(&mut held, false, 2400, 2400, SMSS, false);
        assert_eq!(held, longterm(Some(2400), 0, Some(1200), 0));

        let mut below = longterm(Some(2400), 0, Some(1200), 0);
        probe_inflight_longterm_upward(&mut below, true, 2399, 2400, SMSS, true);
        assert_eq!(below, longterm(Some(2400), 0, Some(1200), 0));

        let mut absent = longterm(None, 0, Some(1200), 0);
        probe_inflight_longterm_upward(&mut absent, true, 2400, 2400, SMSS, true);
        assert_eq!(absent, longterm(None, 0, Some(1200), 0));

        let mut partial = longterm(Some(2400), 0, Some(1200), 0);
        probe_inflight_longterm_upward(&mut partial, true, 2400, 1000, SMSS, false);
        assert_eq!(partial.accumulated, 1000);
        assert_eq!(partial.limit, Some(2400));

        let mut carried = longterm(Some(2400), 500, Some(1200), 0);
        probe_inflight_longterm_upward(&mut carried, true, 2400, 1900, SMSS, false);
        assert_eq!(carried.accumulated, 0);
        assert_eq!(carried.limit, Some(4800));

        let mut sloped = longterm(Some(2400), 500, Some(1200), 0);
        probe_inflight_longterm_upward(&mut sloped, true, 4800, 1900, SMSS, true);
        assert_eq!(sloped.limit, Some(4800));
        assert_eq!(sloped.rounds, 1);
        assert_eq!(sloped.per_inc, Some(4800));
    }

    #[test]
    fn bbr_probe_bw_longterm_slope_raises_per_inc() {
        let mut rounds_0 = longterm(Some(2400), 0, None, 0);
        raise_inflight_longterm_slope(&mut rounds_0, 4800, SMSS);
        assert_eq!(rounds_0.rounds, 1);
        assert_eq!(rounds_0.per_inc, Some(4800));

        let mut rounds_2 = longterm(Some(2400), 0, None, 2);
        raise_inflight_longterm_slope(&mut rounds_2, 4800, SMSS);
        assert_eq!(rounds_2.rounds, 3);
        assert_eq!(rounds_2.per_inc, Some(1200));

        let mut rounds_30 = longterm(Some(2400), 0, None, 30);
        raise_inflight_longterm_slope(&mut rounds_30, 4800, SMSS);
        assert_eq!(rounds_30.rounds, 30);
        assert_eq!(rounds_30.per_inc, Some(1200));
    }

    #[test]
    fn bbr_probe_bw_up_ceiling_adds_two_smss() {
        for phase in [ProbeBwPhase::Down, ProbeBwPhase::Cruise, ProbeBwPhase::Refill] {
            assert_eq!(probe_bw_ceiling(phase, 100, 2400, 4800, SMSS), 4800);
        }
        assert_eq!(probe_bw_ceiling(ProbeBwPhase::Up, 100, 2400, 4800, SMSS), 7200);
    }

    #[test]
    fn bbr_inflight_shortterm_keeps_the_bound() {
        assert_eq!(inflight_shortterm(None), None);
        assert_eq!(inflight_shortterm(Some(0)), Some(0));
        assert_eq!(inflight_shortterm(Some(4_000)), Some(4_000));
        assert_eq!(inflight_shortterm(Some(u64::MAX)), Some(u64::MAX));
    }

    #[test]
    fn bbr_undo_keeps_a_missing_bound_and_takes_the_larger_number() {
        let startup = save_undo(
            Some(UndoLabel::Startup),
            Some(1_000),
            Some(4_000),
            Some(8_000),
        );
        assert_eq!(
            restore_undo(startup, Some(700), Some(2_000), Some(3_000)),
            UndoState {
                label: Some(UndoLabel::Startup),
                bw_shortterm: Some(1_000),
                inflight_shortterm: Some(4_000),
                inflight_longterm: Some(8_000),
            }
        );

        let refill = save_undo(Some(UndoLabel::ProbeBwUp), Some(1_000), Some(4_000), None);
        assert_eq!(
            restore_undo(refill, Some(5_000), Some(9_000), Some(8_000)),
            UndoState {
                label: Some(UndoLabel::ProbeBwUp),
                bw_shortterm: Some(5_000),
                inflight_shortterm: Some(9_000),
                inflight_longterm: None,
            }
        );

        let absent = save_undo(None, None, None, None);
        assert_eq!(absent.bw_shortterm, None);
        assert_ne!(absent.bw_shortterm, Some(0));
        assert_ne!(absent.bw_shortterm, Some(u64::MAX));
        assert_eq!(
            restore_undo(absent, Some(1), Some(1), Some(1)),
            UndoState {
                label: None,
                bw_shortterm: None,
                inflight_shortterm: None,
                inflight_longterm: None,
            }
        );

        let zeros = save_undo(None, Some(0), Some(0), Some(0));
        assert_eq!(restore_undo(zeros, Some(0), Some(0), Some(0)), zeros);

        let wide = save_undo(None, Some(u64::MAX), Some(1), Some(1));
        let restored = restore_undo(wide, Some(1), Some(u64::MAX), Some(u64::MAX));
        assert_eq!(
            restored,
            UndoState {
                label: None,
                bw_shortterm: Some(u64::MAX),
                inflight_shortterm: Some(u64::MAX),
                inflight_longterm: Some(u64::MAX),
            }
        );
        assert!(restored.inflight_longterm.is_some());
    }

    #[test]
    fn bbr_headroom_and_cruise_ceiling_use_integer_percent() {
        assert_eq!(headroom(None, SMSS), None);
        assert_eq!(headroom(Some(10_000), SMSS), Some(1_500));
        assert_eq!(headroom(Some(0), SMSS), Some(1_200));
        assert_eq!(headroom(Some(10), 1), Some(1));
        assert_eq!(headroom(Some(u64::MAX), SMSS), Some(2_767_011_611_056_432_742));
        assert_eq!(cruise_ceiling(None), None);
        assert_ne!(cruise_ceiling(None), Some(u64::MAX));
        assert_eq!(cruise_ceiling(Some(10_000)), Some(8_500));
        assert_eq!(cruise_ceiling(Some(0)), Some(0));
        assert_eq!(cruise_ceiling(Some(10)), Some(8));
        assert_eq!(
            cruise_ceiling(Some(u64::MAX)),
            Some(15_679_732_462_653_118_872)
        );
    }

    #[test]
    fn bbr_time_to_cruise_and_time_to_go_down_use_the_given_numbers() {
        assert!(time_to_cruise(7_999, Some(8_500), 8_000));
        assert!(time_to_cruise(8_000, Some(8_500), 8_000));
        assert!(!time_to_cruise(8_001, Some(8_500), 8_000));
        assert!(time_to_cruise(8_500, Some(8_500), 9_000));
        assert!(!time_to_cruise(8_501, Some(8_500), 9_000));
        assert!(time_to_cruise(100, None, 100));
        assert!(!time_to_cruise(101, None, 100));
        assert!(time_to_cruise(1, None, 100));
        assert!(time_to_go_down(true, 0, 1_000_000));
        assert!(time_to_go_down(false, 1_000_000, 1_000_000));
        assert!(!time_to_go_down(false, 999_999, 1_000_000));
    }

    fn probe_bw_record(inflight: u64) -> ProbeBwNumbers {
        ProbeBwNumbers {
            inflight,
            limit: Some(10_000),
            bdp: 8_000,
            smss: SMSS,
            bw_shortterm: None,
            short_term: None,
            loss: false,
            elapsed: 0,
            down_bound: 1,
            round_start: false,
            spurious: false,
            saved: None,
        }
    }

    fn fresh_bbr() -> Bbr {
        Bbr::new(Arc::new(BbrConfig::default()), SMSS as u16)
    }

    #[test]
    fn bbr_collected_probe_bw_enters_cruise_or_down_from_the_numbers() {
        let mut cruise = fresh_bbr();
        assert_eq!(cruise.mode, Mode::Startup);
        assert_eq!(cruise.pacing_gain, K_DEFAULT_HIGH_GAIN);
        cruise.probe_bw_numbers = Some(probe_bw_record(7_999));
        cruise.enter_probe_bandwidth_mode(Instant::now());
        assert_eq!(cruise.mode, Mode::ProbeBw);
        assert_eq!(cruise.probe_bw_phase, Some(ProbeBwPhase::Cruise));
        assert_eq!(cruise.pacing_gain, 1000.0 / 1000.0);
        assert_ne!(cruise.pacing_gain, 900.0 / 1000.0);
        assert_eq!(cruise.stored_headroom, Some(1_500));
        assert_eq!(cruise.stored_short_term, None);
        assert_eq!(cruise.stored_undo, None);
        assert_eq!(cruise.current_cycle_offset, 0);

        let mut down = fresh_bbr();
        down.probe_bw_numbers = Some(probe_bw_record(8_001));
        down.enter_probe_bandwidth_mode(Instant::now());
        assert_eq!(down.probe_bw_phase, Some(ProbeBwPhase::Down));
        assert_eq!(down.pacing_gain, 900.0 / 1000.0);
        assert_eq!(down.stored_headroom, Some(1_500));
        assert_eq!(down.current_cycle_offset, 0);

        let mut loss = fresh_bbr();
        let mut numbers = probe_bw_record(7_999);
        numbers.loss = true;
        loss.probe_bw_numbers = Some(numbers);
        loss.enter_probe_bandwidth_mode(Instant::now());
        assert_eq!(loss.probe_bw_phase, Some(ProbeBwPhase::Cruise));
        assert_eq!(
            loss.stored_undo,
            Some(save_undo(None, None, None, Some(10_000)))
        );
    }

    #[test]
    fn bbr_collected_probe_bw_restores_the_saved_long_bound() {
        let mut bbr = fresh_bbr();
        bbr.probe_bw_numbers = Some(ProbeBwNumbers {
            inflight: 2_000,
            limit: Some(1_000),
            bdp: 8_000,
            smss: SMSS,
            bw_shortterm: Some(700),
            short_term: Some(2_000),
            loss: false,
            elapsed: 0,
            down_bound: 1,
            round_start: false,
            spurious: true,
            saved: Some(UndoState {
                label: None,
                bw_shortterm: None,
                inflight_shortterm: None,
                inflight_longterm: Some(10_000),
            }),
        });
        bbr.enter_probe_bandwidth_mode(Instant::now());
        assert_eq!(bbr.probe_bw_phase, Some(ProbeBwPhase::Cruise));
        assert_eq!(bbr.pacing_gain, 1000.0 / 1000.0);
        assert_eq!(bbr.stored_short_term, Some(2_000));
        assert_eq!(
            bbr.stored_undo.map(|undo| undo.inflight_longterm),
            Some(Some(10_000))
        );
    }

    #[test]
    fn bbr_without_a_number_record_keeps_the_pacing_gain_cycle() {
        let mut bbr = fresh_bbr();
        assert_eq!(bbr.mode, Mode::Startup);
        assert!(bbr.probe_bw_numbers.is_none());
        assert!(bbr.probe_bw_phase.is_none());
        assert!(bbr.stored_headroom.is_none());
        assert!(bbr.stored_short_term.is_none());
        assert!(bbr.stored_undo.is_none());
        bbr.enter_probe_bandwidth_mode(Instant::now());
        assert_eq!(bbr.mode, Mode::ProbeBw);
        assert!(bbr.probe_bw_phase.is_none());
        assert_eq!(
            bbr.pacing_gain,
            K_PACING_GAIN[bbr.current_cycle_offset as usize]
        );

        let mut uncollected = fresh_bbr();
        let mut numbers = probe_bw_record(7_999);
        numbers.spurious = true;
        numbers.saved = None;
        uncollected.probe_bw_numbers = Some(numbers);
        uncollected.enter_probe_bandwidth_mode(Instant::now());
        assert!(uncollected.probe_bw_phase.is_none());
        assert_eq!(
            uncollected.pacing_gain,
            K_PACING_GAIN[uncollected.current_cycle_offset as usize]
        );
    }

    #[test]
    fn bbr_probe_bw_update_follows_the_collected_numbers() {
        let mut bbr = fresh_bbr();
        bbr.probe_bw_numbers = Some(probe_bw_record(8_001));
        bbr.enter_probe_bandwidth_mode(Instant::now());
        assert_eq!(bbr.probe_bw_phase, Some(ProbeBwPhase::Down));
        bbr.probe_bw_numbers = Some(probe_bw_record(7_999));
        let offset = bbr.current_cycle_offset;
        bbr.update_gain_cycle_phase(Instant::now(), 7_999);
        assert_eq!(bbr.probe_bw_phase, Some(ProbeBwPhase::Cruise));
        assert_eq!(bbr.pacing_gain, 1000.0 / 1000.0);
        assert_eq!(bbr.current_cycle_offset, offset);
        assert!(bbr.last_cycle_start.is_none());

        bbr.probe_bw_phase = Some(ProbeBwPhase::Up);
        let mut loss = probe_bw_record(7_999);
        loss.loss = true;
        bbr.probe_bw_numbers = Some(loss);
        bbr.update_gain_cycle_phase(Instant::now(), 7_999);
        assert_eq!(bbr.probe_bw_phase, Some(ProbeBwPhase::Down));
        assert_eq!(bbr.pacing_gain, 900.0 / 1000.0);
        assert_eq!(bbr.current_cycle_offset, offset);

        let mut cycling = fresh_bbr();
        cycling.probe_bw_numbers = Some(probe_bw_record(7_999));
        cycling.probe_bw_phase = None;
        cycling.pacing_gain = 1.0;
        cycling.min_rtt = Duration::from_millis(1);
        cycling.last_cycle_start = Some(
            Instant::now()
                .checked_sub(Duration::from_secs(10))
                .expect("the test clock reaches ten seconds back"),
        );
        cycling.update_gain_cycle_phase(Instant::now(), 0);
        assert!(cycling.probe_bw_phase.is_none());
        assert_eq!(cycling.current_cycle_offset, 1);
        assert_eq!(cycling.pacing_gain, K_PACING_GAIN[1]);
    }
}
