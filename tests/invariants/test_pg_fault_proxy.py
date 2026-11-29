"""Component 6, P3: the TEST-ONLY Postgres fault proxy does what the reconciliation tests rely on.

Navigation:
  cut after commit    the server COMMITS, the client gets a real driver error (a real lost acknowledgement)
  cut before commit   the server never sees the COMMIT: nothing is stored, the client gets a real driver error
  hold                the client dies, the server keeps the transaction open (and its locks); release late or abort
  blackhole           connections hang; a connect timeout fires
  does not fire       an armed fault never fires without a COMMIT (so a never-firing proxy cannot pass a test vacuously)
Every test also asserts is_unknown_outcome() on the error the real driver produced: that classifier is what the
worker uses, so it must agree with the driver's actual exception, not only with a simulated one.
"""
import time

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError

from core.worker.reconcile import is_retryable_definite, is_unknown_outcome
from tests.pg_fault_proxy import PgFaultProxy


@pytest.fixture
def rig(db_url):
    u = make_url(db_url)
    proxy = PgFaultProxy(u.host, u.port)
    direct = create_engine(db_url)
    via = create_engine(proxy.url_for(db_url), pool_pre_ping=False)
    with direct.begin() as c:
        c.execute(text("CREATE TABLE pt (k int PRIMARY KEY, v text)"))
    yield proxy, direct, via
    via.dispose()
    direct.dispose()
    proxy.close()


def broken(proxy, fn):
    """Run fn, which must fail because the armed fault broke the connection; on a miss, show what the proxy saw."""
    try:
        fn()
    except DBAPIError as e:
        return e
    pytest.fail("the armed fault did not break the connection: " + proxy.diagnostics())


def rows(direct):
    with direct.connect() as c:
        return c.execute(text("SELECT k, v FROM pt ORDER BY k")).all()


def insert(via, k, v="x"):
    with via.begin() as c:
        c.execute(text("INSERT INTO pt VALUES (:k, :v)"), {"k": k, "v": v})


def test_it_forwards_normally(rig):
    proxy, direct, via = rig
    insert(via, 1)
    assert [tuple(r) for r in rows(direct)] == [(1, "x")] and proxy.connections >= 1


def test_cut_after_commit_commits_on_the_server_and_the_client_hears_nothing(rig):
    proxy, direct, via = rig
    proxy.arm_cut_after_commit()
    e = broken(proxy, lambda: insert(via, 1))
    assert proxy.fired.wait(5), proxy.diagnostics()
    assert is_unknown_outcome(e) and not is_retryable_definite(e)
    assert [tuple(r) for r in rows(direct)] == [(1, "x")], "the server must have committed"
    insert(via, 2)                                          # a fresh connection works afterwards: the fault was one-shot
    assert [r[0] for r in rows(direct)] == [1, 2]


def test_cut_before_commit_leaves_nothing_stored(rig):
    proxy, direct, via = rig
    proxy.arm_cut_before_commit()
    e = broken(proxy, lambda: insert(via, 1))
    assert proxy.fired.wait(5), proxy.diagnostics()
    assert is_unknown_outcome(e)                            # the client cannot tell this from the "after" case
    assert rows(direct) == []
    insert(via, 2)
    assert [r[0] for r in rows(direct)] == [2]


def test_a_held_commit_keeps_the_servers_transaction_open_then_commits_or_aborts_on_release(rig):
    proxy, direct, via = rig
    proxy.arm_hold_commit()
    e = broken(proxy, lambda: insert(via, 1))
    assert proxy.fired.wait(5), proxy.diagnostics()
    assert is_unknown_outcome(e)
    assert rows(direct) == []                               # not committed yet: the server is still waiting for the COMMIT
    with direct.connect() as c:                             # and its row lock is held: a competing write must wait
        c.execute(text("SET lock_timeout = '300ms'"))
        with pytest.raises(DBAPIError) as blocked:
            c.execute(text("INSERT INTO pt VALUES (1, 'competitor')"))
        assert is_retryable_definite(blocked.value) and not is_unknown_outcome(blocked.value)    # 55P03: rolled back, try again
    proxy.release_held_commit(forward=True)                 # the late COMMIT finally reaches the server
    assert [tuple(r) for r in rows(direct)] == [(1, "x")]

    proxy.arm_hold_commit()
    broken(proxy, lambda: insert(via, 2))
    assert proxy.fired.wait(5), proxy.diagnostics()
    proxy.release_held_commit(forward=False)                # the connection dies: the server aborts the transaction
    deadline = time.monotonic() + 10
    with direct.connect() as c:                             # once the backend notices, the lock is gone
        c.execute(text("SET lock_timeout = '1s'"))
        while True:
            try:
                c.execute(text("INSERT INTO pt VALUES (2, 'after-abort')"))
                c.commit()
                break
            except DBAPIError:
                c.rollback()
                assert time.monotonic() < deadline, "the aborted transaction never released its lock"
    assert [tuple(r) for r in rows(direct)] == [(1, "x"), (2, "after-abort")]


def test_an_armed_fault_does_not_fire_without_a_commit(rig):
    proxy, direct, via = rig
    proxy.arm_cut_after_commit()
    with via.connect() as c:
        c.execute(text("SELECT 1"))
        c.rollback()
    assert not proxy.fired.wait(0.3)
    broken(proxy, lambda: insert(via, 1))                   # now the first COMMIT trips it
    assert proxy.fired.wait(5), proxy.diagnostics()


def test_a_blackholed_server_makes_a_connect_timeout_fire(rig, db_url):
    proxy, direct, via = rig
    proxy.blackhole(True)
    bh = create_engine(proxy.url_for(db_url), connect_args={"connect_timeout": 1})
    t0 = time.monotonic()
    with pytest.raises(DBAPIError) as e:
        bh.connect()
    assert time.monotonic() - t0 < 10                       # a "did not hang" ceiling, not a timing claim
    assert is_unknown_outcome(e.value)
    bh.dispose()
