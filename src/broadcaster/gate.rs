//! Holding fundings back from a mapi-lite that has stopped answering (CS-753).
//!
//! A submit mapi-lite does not answer in time ends as an unknown outcome, and
//! an unknown outcome holds the funding's inputs for the whole reservation
//! window (SR-FUND-012): ten minutes. Under overload that is every submit in
//! flight. On a load run past the stack's limit, mapi-lite slowed, FS's
//! submits timed out one after another, and 9.6 to 20 BSV of a 20 BSV wallet
//! ended up held, so every funding failed for ten minutes after the load
//! itself had stopped. Each timeout also left one more request piled on the
//! inputs that were left.
//!
//! The gate stops sending into that. A funding it holds back is refused
//! before anything leaves (`BroadcastError::NotSent`), so its inputs go
//! straight back, and the caller gets a refusal worth retrying instead of an
//! unknown outcome after the whole submit deadline. It holds back:
//!
//! * **while mapi-lite is not answering.** It stops answering in time either
//!   way it can be seen: a submit ended in an unknown outcome, or one still in
//!   flight has waited longer than mapi-lite's own submit ceiling, past which
//!   mapi-lite answers `504` itself, and the margin an attempt is given over
//!   it for the network ([`SUBMIT_CEILING_MARGIN`]). Then one submission at a
//!   time is sent, as a probe, and the rest are held back until mapi-lite
//!   gives a verdict on one sent since.
//!   The probe can still end unknown and hold its inputs; that is one
//!   funding's inputs per submit deadline, instead of every request's;
//! * **when `mapi_lite.max_submits_in_flight` are already waiting**, so a
//!   mapi-lite that is slowing down but still answering cannot gather more
//!   submissions than that before the first of them times out. Those sent
//!   before the last hold began do not count, as below.
//!
//! A verdict on the transaction, a refusal included, is mapi-lite answering,
//! and ends the hold if it is on a submission sent since the hold began. A
//! failure to reach mapi-lite, or an error status from it, is not (#186
//! review): under overload a connect that times out or is refused says
//! nothing about whether mapi-lite has caught up, and taking it for an answer
//! sent every waiting funding into the stall. Earlier
//! ones do not end it: they were sent before mapi-lite fell behind, and say
//! nothing about whether it has caught up. Nor, once it has ended, do they
//! start another, still waiting past the ceiling or ending unknown, or count
//! against `max_submits_in_flight`: the hold they were part of already
//! counted them.
//!
//! How long a submission has waited counts from when it was let through, its
//! retries included: uls-client retries a refused connection or a `5xx` within
//! the submit deadline. A mapi-lite answering `503` to every attempt can so
//! start a hold, but those submissions fail anyway, and the hold ends with the
//! first verdict.
//!
//! Pure bookkeeping, with the time passed in, so it is tested without waiting.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::config::SUBMIT_CEILING_MARGIN;

/// What a submission let through ended as, for [`SubmitGate::finish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// mapi-lite gave its verdict on the transaction: accepted, or refused.
    Answered,
    /// The submit ended without an answer that can be believed: the outcome
    /// is unknown, and its inputs are held.
    Unknown,
    /// Nothing was delivered -- mapi-lite could not be reached, answered an
    /// error status, or signs with an untrusted key -- or the submit was
    /// dropped before it ended. Says nothing about whether mapi-lite is
    /// answering in time.
    Neutral,
}

/// A change in whether fundings are held back, for the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transition {
    /// Holding back from now, because a submit ended unknown.
    HoldingAfterUnknown,
    /// Holding back from now, because a submit has waited this long.
    HoldingAfterWait(Duration),
    /// No longer holding back, after this long.
    Resumed(Duration),
}

/// Why a submission was held back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldBack {
    /// Holding, and this many seconds ago; the probe is still waiting.
    ProbeWaiting { holding_for: Duration },
    /// Holding from now: a submission has waited this long, past the ceiling
    /// and the margin over it.
    Stalled {
        waited: Duration,
        ceiling: Duration,
        margin: Duration,
    },
    /// This many submissions are waiting already, the configured most.
    Full { in_flight: usize },
}

impl std::fmt::Display for HeldBack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HeldBack::ProbeWaiting { holding_for } => write!(
                f,
                "held back: mapi-lite has not answered in time for {}s, so one funding at a time \
                 is sent until it does, and that one is still waiting (CS-753)",
                holding_for.as_secs()
            ),
            HeldBack::Stalled {
                waited,
                ceiling,
                margin,
            } => write!(
                f,
                "held back: a submission has waited {}s on mapi-lite, past its {}s submit \
                 ceiling and {}s for the network, so one funding at a time is sent until it \
                 answers again (CS-753)",
                waited.as_secs(),
                ceiling.as_secs(),
                margin.as_secs()
            ),
            HeldBack::Full { in_flight } => write!(
                f,
                "held back: {in_flight} submissions are already waiting on mapi-lite \
                 (mapi_lite.max_submits_in_flight, CS-753)"
            ),
        }
    }
}

/// The submissions in flight to mapi-lite, and whether to hold more back.
#[derive(Debug)]
pub struct SubmitGate {
    /// The most submissions in flight at once; 0 is no limit.
    max_in_flight: usize,
    /// How much longer than mapi-lite's ceiling a submission may wait before
    /// it counts as stalled: what crossing the network adds to mapi-lite's own
    /// clock, the margin an attempt is given (#186 review). Without it, a
    /// submission mapi-lite answered just inside its ceiling could be seen
    /// past it here and start a hold.
    margin: Duration,
    next_id: u64,
    /// When each submission in flight was let through, by its id.
    in_flight: HashMap<u64, Instant>,
    /// Since when fundings have been held back, if they are.
    holding_since: Option<Instant>,
    /// When the last hold began. A submission sent before it has already been
    /// accounted for by that hold: still waiting past the ceiling, or ending
    /// unknown, it says nothing new about mapi-lite, so it starts no hold of
    /// its own once that one has ended (#186 review). Otherwise each one still
    /// in flight from before a hold -- up to `total_timeout_seconds` -- started
    /// a new hold the moment a probe ended the last, and the gate stayed one at
    /// a time until they had all drained.
    last_hold_began: Option<Instant>,
}

impl SubmitGate {
    pub fn new(max_in_flight: usize) -> Self {
        Self::with_margin(max_in_flight, SUBMIT_CEILING_MARGIN)
    }

    /// [`Self::new`] with another margin over the ceiling.
    pub fn with_margin(max_in_flight: usize, margin: Duration) -> Self {
        SubmitGate {
            max_in_flight,
            margin,
            next_id: 0,
            in_flight: HashMap::new(),
            holding_since: None,
            last_hold_began: None,
        }
    }

    /// Whether a submission let through at `admitted` can still start a hold:
    /// it was sent since the last one began, or there has been none.
    fn unaccounted(&self, admitted: Instant) -> bool {
        self.last_hold_began.is_none_or(|began| admitted >= began)
    }

    fn hold(&mut self, now: Instant) {
        self.holding_since = Some(now);
        self.last_hold_began = Some(now);
    }

    /// Whether fundings are being held back, and since when.
    #[cfg(test)]
    pub fn holding_since(&self) -> Option<Instant> {
        self.holding_since
    }

    /// Lets a submission through, returning its id for [`Self::finish`], or
    /// says why it is held back. `ceiling` is mapi-lite's submit ceiling: no
    /// submission it is answering in time waits longer.
    ///
    /// The transition is `Some` when this call started the hold.
    pub fn admit(
        &mut self,
        now: Instant,
        ceiling: Duration,
    ) -> (Result<u64, HeldBack>, Option<Transition>) {
        match self.holding_since {
            Some(since) => {
                // A probe is a submission sent since the hold began.
                if self.in_flight.values().any(|at| *at >= since) {
                    return (
                        Err(HeldBack::ProbeWaiting {
                            holding_for: now.saturating_duration_since(since),
                        }),
                        None,
                    );
                }
            }
            None => {
                let oldest = self
                    .in_flight
                    .values()
                    .copied()
                    .filter(|at| self.unaccounted(*at))
                    .min();
                if let Some(oldest) = oldest {
                    let waited = now.saturating_duration_since(oldest);
                    if waited > ceiling + self.margin {
                        self.hold(now);
                        return (
                            Err(HeldBack::Stalled {
                                waited,
                                ceiling,
                                margin: self.margin,
                            }),
                            Some(Transition::HoldingAfterWait(waited)),
                        );
                    }
                }
                // Nor do they count against the cap (#186 review): with it
                // filled by them, every funding after a hold ended was
                // refused until they had drained, up to
                // `total_timeout_seconds`, where the hold had still let one
                // at a time through. Together with them, the submissions
                // waiting can briefly pass the cap; they are not coming back
                // in time anyway.
                let waiting = self
                    .in_flight
                    .values()
                    .filter(|at| self.unaccounted(**at))
                    .count();
                if self.max_in_flight > 0 && waiting >= self.max_in_flight {
                    return (Err(HeldBack::Full { in_flight: waiting }), None);
                }
            }
        }
        let id = self.next_id;
        self.next_id += 1;
        self.in_flight.insert(id, now);
        (Ok(id), None)
    }

    /// Records how submission `id` ended. The transition is `Some` when this
    /// started or ended the hold.
    pub fn finish(&mut self, id: u64, now: Instant, outcome: Outcome) -> Option<Transition> {
        let admitted = self.in_flight.remove(&id)?;
        match (outcome, self.holding_since) {
            (Outcome::Answered, Some(since)) if admitted >= since => {
                self.holding_since = None;
                Some(Transition::Resumed(now.saturating_duration_since(since)))
            }
            (Outcome::Unknown, None) if self.unaccounted(admitted) => {
                self.hold(now);
                Some(Transition::HoldingAfterUnknown)
            }
            _ => None,
        }
    }

    #[cfg(test)]
    fn in_flight(&self) -> usize {
        self.in_flight.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CEILING: Duration = Duration::from_secs(10);

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn admit(gate: &mut SubmitGate, now: Instant) -> u64 {
        gate.admit(now, CEILING).0.expect("let through")
    }

    fn held(gate: &mut SubmitGate, now: Instant) -> HeldBack {
        gate.admit(now, CEILING).0.expect_err("held back")
    }

    #[test]
    fn cs_753_a_mapi_lite_answering_in_time_is_never_held_back() {
        let mut gate = SubmitGate::new(0);
        let t0 = Instant::now();
        for i in 0..1000 {
            let now = t0 + Duration::from_millis(i * 20);
            let id = admit(&mut gate, now);
            // Some answered with a refusal: still an answer.
            assert_eq!(
                gate.finish(id, now + Duration::from_millis(50), Outcome::Answered),
                None
            );
        }
        assert_eq!(gate.holding_since(), None);
        assert_eq!(gate.in_flight(), 0);
    }

    #[test]
    fn cs_753_an_unknown_outcome_holds_back_all_but_one_probe() {
        let mut gate = SubmitGate::new(0);
        let t0 = Instant::now();
        let first = admit(&mut gate, t0);
        let second = admit(&mut gate, t0);
        assert_eq!(
            gate.finish(first, t0 + secs(42), Outcome::Unknown),
            Some(Transition::HoldingAfterUnknown)
        );

        // The submission sent before the hold does not count as a probe, so
        // one is let through though it is still waiting...
        let probe = admit(&mut gate, t0 + secs(43));
        // ...and every other is held back while the probe waits.
        assert_eq!(
            held(&mut gate, t0 + secs(44)),
            HeldBack::ProbeWaiting {
                holding_for: secs(2)
            }
        );
        // An answer to the one sent before the hold does not end it.
        assert_eq!(gate.finish(second, t0 + secs(45), Outcome::Answered), None);
        assert!(matches!(
            held(&mut gate, t0 + secs(45)),
            HeldBack::ProbeWaiting { .. }
        ));

        // The probe's answer does.
        assert_eq!(
            gate.finish(probe, t0 + secs(46), Outcome::Answered),
            Some(Transition::Resumed(secs(4)))
        );
        admit(&mut gate, t0 + secs(46));
        admit(&mut gate, t0 + secs(46));
    }

    #[test]
    fn cs_753_a_probe_that_ends_unknown_keeps_the_hold_and_the_next_one_goes() {
        let mut gate = SubmitGate::new(0);
        let t0 = Instant::now();
        let first = admit(&mut gate, t0);
        gate.finish(first, t0 + secs(42), Outcome::Unknown);

        let probe = admit(&mut gate, t0 + secs(43));
        assert_eq!(gate.finish(probe, t0 + secs(85), Outcome::Unknown), None);
        assert!(gate.holding_since().is_some());
        // The next funding is the next probe.
        let next = admit(&mut gate, t0 + secs(86));
        held(&mut gate, t0 + secs(86));
        assert!(matches!(
            gate.finish(next, t0 + secs(87), Outcome::Answered),
            Some(Transition::Resumed(_))
        ));
    }

    #[test]
    fn cs_753_a_submission_waiting_past_the_ceiling_starts_the_hold() {
        let mut gate = SubmitGate::new(0);
        let t0 = Instant::now();
        let stuck = admit(&mut gate, t0);
        // Past the 10s ceiling, but within the 3s margin over it for the
        // network: mapi-lite may have answered in time by its own clock (#186
        // review). Others go.
        admit(&mut gate, t0 + secs(13));

        let (verdict, transition) = gate.admit(t0 + secs(14), CEILING);
        assert_eq!(
            verdict,
            Err(HeldBack::Stalled {
                waited: secs(14),
                ceiling: CEILING,
                margin: SUBMIT_CEILING_MARGIN,
            })
        );
        assert_eq!(transition, Some(Transition::HoldingAfterWait(secs(14))));

        // Holding now, with no probe out: the next one is the probe.
        let probe = admit(&mut gate, t0 + secs(15));
        held(&mut gate, t0 + secs(15));
        // The stuck one ending unknown changes nothing: already holding.
        assert_eq!(gate.finish(stuck, t0 + secs(42), Outcome::Unknown), None);
        assert!(matches!(
            gate.finish(probe, t0 + secs(43), Outcome::Answered),
            Some(Transition::Resumed(_))
        ));
    }

    /// #186 review: once a probe has ended a hold, submissions sent before it
    /// began start no new one, though they are still waiting past the ceiling,
    /// and when they end unknown, as they will. They were accounted for by the
    /// hold they were part of.
    #[test]
    fn cs_753_submissions_from_before_a_hold_do_not_start_another_once_it_ends() {
        let mut gate = SubmitGate::new(0);
        let t0 = Instant::now();
        let stuck: Vec<u64> = (0..3).map(|_| admit(&mut gate, t0)).collect();
        assert!(matches!(
            held(&mut gate, t0 + secs(14)),
            HeldBack::Stalled { .. }
        ));
        let probe = admit(&mut gate, t0 + secs(15));
        assert!(matches!(
            gate.finish(probe, t0 + secs(16), Outcome::Answered),
            Some(Transition::Resumed(_))
        ));

        // Still waiting, 17s in: fundings go regardless, and no hold starts.
        let (verdict, transition) = gate.admit(t0 + secs(17), CEILING);
        let next = verdict.expect("let through");
        assert_eq!(transition, None);
        assert_eq!(gate.holding_since(), None);
        gate.finish(next, t0 + secs(17), Outcome::Answered);
        admit(&mut gate, t0 + secs(30));

        // Their deadline runs out: unknown, and still no hold.
        for id in stuck {
            assert_eq!(gate.finish(id, t0 + secs(45), Outcome::Unknown), None);
        }
        assert_eq!(gate.holding_since(), None);
    }

    /// Submissions sent after a hold has begun still start the next one:
    /// by waiting past the ceiling, or by ending unknown.
    #[test]
    fn cs_753_a_submission_sent_after_a_hold_began_can_start_the_next() {
        let mut gate = SubmitGate::new(0);
        let t0 = Instant::now();
        let first = admit(&mut gate, t0);
        gate.finish(first, t0 + secs(42), Outcome::Unknown);
        let probe = admit(&mut gate, t0 + secs(43));
        gate.finish(probe, t0 + secs(44), Outcome::Answered);
        assert_eq!(gate.holding_since(), None);

        // Sent after that hold began, and waiting past the ceiling.
        let slow = admit(&mut gate, t0 + secs(50));
        assert!(matches!(
            gate.admit(t0 + secs(64), CEILING),
            (
                Err(HeldBack::Stalled { .. }),
                Some(Transition::HoldingAfterWait(_))
            )
        ));
        let probe = admit(&mut gate, t0 + secs(65));
        gate.finish(probe, t0 + secs(66), Outcome::Answered);
        // `slow` was part of the hold that just ended, so its unknown end is not
        // a new one; a submission sent since is.
        assert_eq!(gate.finish(slow, t0 + secs(92), Outcome::Unknown), None);
        let later = admit(&mut gate, t0 + secs(93));
        assert_eq!(
            gate.finish(later, t0 + secs(136), Outcome::Unknown),
            Some(Transition::HoldingAfterUnknown)
        );
    }

    #[test]
    fn cs_753_at_most_max_in_flight_wait_at_once() {
        let mut gate = SubmitGate::new(3);
        let t0 = Instant::now();
        let ids: Vec<u64> = (0..3).map(|_| admit(&mut gate, t0)).collect();
        assert_eq!(held(&mut gate, t0), HeldBack::Full { in_flight: 3 });
        // Not a hold: one answering frees a place at once.
        assert_eq!(gate.holding_since(), None);
        gate.finish(ids[0], t0 + secs(1), Outcome::Answered);
        admit(&mut gate, t0 + secs(1));
        assert_eq!(
            held(&mut gate, t0 + secs(1)),
            HeldBack::Full { in_flight: 3 }
        );
    }

    /// #186 review: once a hold has ended, the submissions from before it do
    /// not count against `max_submits_in_flight` either. With the cap filled
    /// by them, every funding was refused as `Full` until they drained.
    #[test]
    fn cs_753_submissions_from_before_a_hold_do_not_fill_the_cap_once_it_ends() {
        let mut gate = SubmitGate::new(3);
        let t0 = Instant::now();
        let stuck: Vec<u64> = (0..3).map(|_| admit(&mut gate, t0)).collect();
        assert!(matches!(
            held(&mut gate, t0 + secs(14)),
            HeldBack::Stalled { .. }
        ));
        let probe = admit(&mut gate, t0 + secs(15));
        assert!(matches!(
            gate.finish(probe, t0 + secs(16), Outcome::Answered),
            Some(Transition::Resumed(_))
        ));

        // The three from before the hold still wait, and fundings go.
        let sent: Vec<u64> = (0..3).map(|_| admit(&mut gate, t0 + secs(17))).collect();
        // The cap counts the ones sent since.
        assert_eq!(
            held(&mut gate, t0 + secs(17)),
            HeldBack::Full { in_flight: 3 }
        );
        assert_eq!(gate.holding_since(), None);
        gate.finish(sent[0], t0 + secs(18), Outcome::Answered);
        admit(&mut gate, t0 + secs(18));
        for id in stuck {
            gate.finish(id, t0 + secs(45), Outcome::Unknown);
        }
        assert_eq!(gate.holding_since(), None);
    }

    /// A submission that never reached mapi-lite, or that it answered with an
    /// error status, is no verdict on the transaction: it neither starts a
    /// hold nor ends one (#186 review).
    #[test]
    fn cs_753_a_submission_that_never_left_says_nothing_about_mapi_lite() {
        let mut gate = SubmitGate::new(0);
        let t0 = Instant::now();
        let id = admit(&mut gate, t0);
        assert_eq!(gate.finish(id, t0 + secs(1), Outcome::Neutral), None);
        assert_eq!(gate.holding_since(), None);

        // Nor does it end a hold.
        let first = admit(&mut gate, t0 + secs(2));
        gate.finish(first, t0 + secs(3), Outcome::Unknown);
        let probe = admit(&mut gate, t0 + secs(4));
        assert_eq!(gate.finish(probe, t0 + secs(5), Outcome::Neutral), None);
        assert!(gate.holding_since().is_some());
    }

    #[test]
    fn cs_753_finishing_an_unknown_id_is_ignored() {
        let mut gate = SubmitGate::new(0);
        assert_eq!(gate.finish(7, Instant::now(), Outcome::Unknown), None);
        assert_eq!(gate.holding_since(), None);
    }

    #[test]
    fn cs_753_the_messages_name_the_cause_and_the_setting() {
        let full = HeldBack::Full { in_flight: 100 }.to_string();
        assert!(full.contains("mapi_lite.max_submits_in_flight"), "{full}");
        let stalled = HeldBack::Stalled {
            waited: secs(14),
            ceiling: CEILING,
            margin: SUBMIT_CEILING_MARGIN,
        }
        .to_string();
        assert!(stalled.contains("waited 14s"), "{stalled}");
        assert!(
            stalled.contains("10s submit ceiling and 3s for the network"),
            "{stalled}"
        );
    }
}
