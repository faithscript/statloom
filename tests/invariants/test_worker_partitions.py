"""Component 6, P2: the partition tracker: which offsets may be committed (pure; no Kafka).

Navigation:
  generations   assign/revoke/lost change the generation; an older receipt can never commit
  contiguity    commits follow the last finished offset; gaps are re-read once, never committed over
  redelivery    a finished offset is ignored, never committed twice
  property      random interleavings never produce an ineligible or backwards commit
"""
import random

from core.worker.partitions import Decision, Kind, PartitionTracker


def done(t, p, o):
    """Deliver then finish an offset (the tracker only completes offsets that were delivered in this generation)."""
    t.classify(p, o)
    return t.complete(t.receipt(p, o))


def tracker(*parts):
    t = PartitionTracker()
    t.on_assign(parts or (0,))
    return t


def test_a_message_for_a_partition_we_do_not_own_is_ignored():
    t = tracker(0, 1)
    assert t.classify(2, 5).kind is Kind.NOT_OWNED
    t.on_revoke()
    assert t.classify(0, 5).kind is Kind.NOT_OWNED


def test_the_first_message_of_a_generation_defines_the_start_wherever_it_is():
    t = tracker()
    assert t.classify(0, 4711).kind is Kind.ACCEPT
    assert t.complete(t.receipt(0, 4711)) == 4712


def test_in_order_messages_commit_one_past_each():
    t = tracker()
    for o in range(10, 15):
        assert t.classify(0, o).kind is Kind.ACCEPT
        assert t.complete(t.receipt(0, o)) == o + 1


def test_a_gap_is_re_read_once_and_never_committed_over():
    t = tracker()
    done(t, 0, 10)
    assert t.classify(0, 13) == Decision(Kind.REWIND, seek_to=11)       # 11 and 12 never arrived: go and fetch them
    assert t.classify(0, 11).kind is Kind.ACCEPT                         # the rewind delivered the missing offset
    assert t.complete(t.receipt(0, 11)) == 12                            # and only 12 is committed, not 14
    assert t.complete(t.receipt(0, 13)) is None, "13 was delivered but rewound: it must be delivered again before completing"


def test_offsets_that_no_longer_exist_are_accepted_on_the_second_occurrence():
    t = tracker()
    done(t, 0, 10)
    assert t.classify(0, 20).kind is Kind.REWIND            # first time: look for 11
    assert t.classify(0, 20).kind is Kind.ACCEPT_AFTER_GAP  # still 20: retention removed 11..19; do not loop forever
    assert t.complete(t.receipt(0, 20)) == 21
    assert t.classify(0, 21).kind is Kind.ACCEPT            # and normal service resumes


def test_a_finished_offset_is_ignored_and_never_committed_again():
    t = tracker()
    done(t, 0, 5)
    assert t.classify(0, 5).kind is Kind.ALREADY_DONE and t.classify(0, 3).kind is Kind.ALREADY_DONE
    assert t.complete(t.receipt(0, 5)) is None and t.complete(t.receipt(0, 4)) is None


def test_a_receipt_from_an_older_generation_cannot_commit_even_if_the_partition_returns():
    t = tracker(0)
    r = t.receipt(0, 7)
    t.on_revoke()
    t.on_assign([0])                                        # the same partition is ours again
    assert t.owned == {0} and t.complete(r) is None         # stale: the committed offset could move backwards
    assert done(t, 0, 7) == 8                               # delivered again in the new generation: fine


def test_a_receipt_for_a_revoked_partition_cannot_commit():
    t = tracker(0, 1)
    r = t.receipt(1, 3)
    t.on_revoke([1])                                        # only partition 1 goes (cooperative-style revoke)
    assert 1 not in t.owned and 0 in t.owned and t.complete(r) is None


def test_every_assignment_change_increments_the_generation():
    t = PartitionTracker()
    seen = [t.generation]
    t.on_assign([0, 1]); seen.append(t.generation)
    t.on_revoke(); seen.append(t.generation)
    t.on_assign([0]); seen.append(t.generation)
    t.on_revoke([0]); seen.append(t.generation)             # lost
    assert seen == sorted(set(seen)) and len(seen) == 5


def test_a_new_generation_forgets_progress_so_the_first_message_defines_the_start_again():
    t = tracker()
    done(t, 0, 100)
    t.on_revoke()
    t.on_assign([0])
    assert t.classify(0, 50).kind is Kind.ACCEPT            # the group's committed position decides, not our memory


def test_partitions_are_tracked_independently():
    t = tracker(0, 1)
    done(t, 0, 10)
    assert done(t, 1, 99) == 100
    assert t.classify(0, 12).kind is Kind.REWIND and t.classify(1, 100).kind is Kind.ACCEPT


def test_random_interleavings_never_yield_an_ineligible_or_backwards_commit():
    """A reference model of 'what may be committed' against the tracker under random callbacks, deliveries
    (in order, duplicated, gapped, stale) and completions."""
    commits = 0
    for seed in range(300):
        rng = random.Random(seed)
        t = PartitionTracker()
        t.on_assign({0, 1})
        processed = {0: set(), 1: set()}            # offsets processed in the CURRENT generation
        in_flight = None
        for _ in range(200):
            action = rng.choice(["msg", "msg", "msg", "complete", "revoke", "assign"])
            if action == "revoke":
                t.on_revoke()
                processed = {0: set(), 1: set()}
            elif action == "assign":
                t.on_assign(rng.choice([{0}, {1}, {0, 1}]))
                processed = {0: set(), 1: set()}
            elif action == "msg" and in_flight is None:
                p, o = rng.choice([0, 1]), rng.randint(0, 40)
                d = t.classify(p, o)
                if d.kind in (Kind.ACCEPT, Kind.ACCEPT_AFTER_GAP):
                    in_flight = t.receipt(p, o)
                elif d.kind is Kind.REWIND:
                    assert max(processed[p], default=-1) < d.seek_to <= o
            elif action == "complete" and in_flight is not None:
                r, in_flight = in_flight, None
                eligible = r.generation == t.generation and r.partition in t.owned
                off = t.complete(r)
                if off is None:
                    continue
                commits += 1
                assert eligible, "committed for an ineligible receipt"
                assert off == r.offset + 1
                assert off > max((o + 1 for o in processed[r.partition]), default=0), "backwards or repeated commit"
                processed[r.partition].add(r.offset)
    assert commits > 1000                           # the model really exercised commits


# --- delivered-but-unprocessed offsets (review findings B2 / C3) ------------------------------------------------------
def test_a_receipt_for_an_offset_never_delivered_in_this_generation_cannot_commit():
    t = tracker()
    assert t.complete(t.receipt(0, 4)) is None


def test_a_receipt_for_an_offset_that_was_delivered_but_not_accepted_cannot_commit():
    t = tracker()
    done(t, 0, 10)
    assert t.classify(0, 13).kind is Kind.REWIND             # a gap: 13 delivered, not accepted
    assert done(t, 0, 11) == 12
    assert t.complete(t.receipt(0, 13)) is None, "12 may exist: 13 is not contiguous and was never accepted"


def test_nothing_is_accepted_or_completed_past_an_earlier_delivered_but_unprocessed_offset():
    t = tracker()
    done(t, 0, 10)
    assert t.classify(0, 11).kind is Kind.ACCEPT             # delivered, but (say) the slot was busy: not processed
    assert t.classify(0, 12) == Decision(Kind.REWIND, seek_to=11)    # a later delivery sends us back to 11
    assert t.classify(0, 12) == Decision(Kind.REWIND, seek_to=11)    # even twice (no "retention gap" over a delivered offset)
    assert t.complete(t.receipt(0, 12)) is None              # and 12 can never be completed before 11
    assert done(t, 0, 11) == 12
    assert t.classify(0, 12).kind is Kind.ACCEPT and t.complete(t.receipt(0, 12)) == 13


def test_the_first_message_of_a_generation_cannot_skip_an_earlier_delivered_one():
    t = tracker()
    assert t.classify(0, 50).kind is Kind.ACCEPT             # delivered, not processed (returned)
    assert t.classify(0, 51) == Decision(Kind.REWIND, seek_to=50)
    assert t.complete(t.receipt(0, 51)) is None
