import { test } from 'node:test';
import assert from 'node:assert/strict';
import { routerFixture, deferred, flush } from './helpers/router-fixture.js';
import { createDeliveryBackoff } from '../router/delivery-backoff.js';

const launched = f => f.calls.filter(([kind]) => kind === 'launch').map(([, input]) => input.sessionGroup ?? 'origin');
// Tick without waiting for lanes: A's launch is held open by the test.
async function pump(f, count = 3) { for (let i = 0; i < count; i++) { f.router.tick(); await flush(); } }
const stops = f => f.calls.filter(([kind]) => kind === 'stop').length;

// Launches leave a present, not-yet-READY session until the test marks it READY.
function notReadyLaunches(f) {
  f.deps.session.launch = async input => {
    f.calls.push(['launch', input]);
    f.put(input.sessionGroup ?? 'origin', { ready: false, runId: input.runId });
  };
}
function markReady(f, group) {
  const live = f.scene.get(group);
  f.put(group, { ready: true, runId: live.runId });
}

test('fresh-session launches are capped and queued groups launch in FIFO order as positions free', async t => {
  const f = routerFixture(t, { poolSize: 4, readyTimeoutMs: 60000 });
  f.options.launchConcurrency = 2;
  f.put('origin');
  notReadyLaunches(f);
  const rows = ['a', 'b', 'c', 'd'].map(group => f.add(group));
  await f.create().initialize();
  await f.rounds(4);
  assert.deepEqual(launched(f), ['a', 'b']);
  assert.ok(f.events.some(row => row.event === 'launch_queued' && row.session_group === 'c'));
  // READY frees a position even before the activation's message is delivered.
  markReady(f, 'a');
  await f.rounds(4);
  assert.deepEqual(launched(f), ['a', 'b', 'c']);
  assert.equal(f.row(rows[0].id).status, 'delivered');
  markReady(f, 'b');
  await f.rounds(4);
  assert.deepEqual(launched(f), ['a', 'b', 'c', 'd']);
});

test('queued wait does not count against the ready timeout', async t => {
  const f = routerFixture(t, { poolSize: 4, readyTimeoutMs: 1000 });
  f.options.launchConcurrency = 1;
  f.put('origin');
  const slowA = deferred();
  f.deps.session.launch = async input => {
    f.calls.push(['launch', input]);
    if (input.sessionGroup === 'a') await slowA.promise;
    f.put(input.sessionGroup, { ready: false, runId: input.runId });
  };
  f.add('a'); const b = f.add('b');
  await f.create().initialize();
  await pump(f);
  assert.deepEqual(launched(f), ['a']);
  // B waits behind A's still-pending launch call for most of a READY deadline.
  for (let i = 0; i < 4; i++) { f.advance(200); await pump(f, 1); }
  assert.deepEqual(launched(f), ['a']);
  // Once A's launch is past its READY deadline it no longer holds the position.
  f.advance(400); await pump(f, 2);
  assert.deepEqual(launched(f), ['a', 'b']);
  const granted = f.events.find(row => row.event === 'launch_slot_granted' && row.session_group === 'b');
  assert.ok(granted.wait_ms >= 1000, `b waited ${granted.wait_ms} ms`);
  assert.ok(f.events.some(row => row.event === 'launch_slot_released_past_deadline' && row.session_group === 'a'));
  // B still gets its full deadline measured from its own launch.
  f.advance(900); await pump(f, 2);
  assert.equal(f.router.state.activations.has('b'), true);
  assert.equal(f.events.some(row => row.event === 'activate_timeout' && row.session_group === 'b'), false);
  markReady(f, 'b');
  slowA.resolve();
  await f.rounds(3);
  assert.equal(f.row(b.id).status, 'delivered');
  assert.equal(f.events.some(row => row.event === 'activate_timeout' && row.session_group === 'b'), false);
});

for (const failure of ['ready_timeout', 'launch_error']) {
  test(`a ${failure} releases the launch position to the next queued group`, async t => {
    const f = routerFixture(t, { poolSize: 4, readyTimeoutMs: 1000 });
    f.options.launchConcurrency = 1;
    f.put('origin');
    f.deps.session.launch = async input => {
      f.calls.push(['launch', input]);
      if (input.sessionGroup === 'a' && failure === 'launch_error') throw Object.assign(Error('injected'), { code: 'START_FAILED' });
      f.put(input.sessionGroup, { ready: false, runId: input.runId });
    };
    f.add('a'); f.add('b');
    await f.create().initialize();
    await f.rounds(3);
    if (failure === 'ready_timeout') {
      assert.deepEqual(launched(f), ['a']);
      f.advance(1000); await f.rounds(3);
      assert.equal(stops(f), 1);
    }
    await f.rounds(2);
    assert.deepEqual(launched(f).slice(0, 2), ['a', 'b']);
  });
}

test('stopping the router cancels a queued launch and returns its pool slot', async t => {
  const f = routerFixture(t, { poolSize: 4, readyTimeoutMs: 60000 });
  f.options.launchConcurrency = 1;
  f.put('origin');
  notReadyLaunches(f);
  f.add('a'); const b = f.add('b');
  const router = f.create(); await router.initialize();
  await f.rounds(3);
  assert.deepEqual(launched(f), ['a']);
  assert.ok(f.db.listSlotOccupancy().some(row => row.sessionGroup === 'b'));
  await router.stop();
  assert.deepEqual(launched(f), ['a']);
  assert.equal(f.db.listSlotOccupancy().some(row => row.sessionGroup === 'b'), false);
  assert.equal(f.row(b.id).status, 'pending');
});

test('retry backoff is jittered with the injected random source and stays within bounds', () => {
  let clock = 1800000000000;
  const values = [0, 0.999999];
  const backoff = createDeliveryBackoff({ deps: { random: () => values.shift() }, now: () => clock,
    diagnostic() {}, options: { retryJitter: 0.25 } });
  // Two groups fail at the same moment.
  backoff.failed('a', 'claude', 'could_not_restart', { kind: 'timeout', seconds: 30 });
  backoff.failed('b', 'claude', 'could_not_restart', { kind: 'timeout', seconds: 30 });
  clock += 45000;
  assert.equal(backoff.mayAttempt('a'), true);
  assert.equal(backoff.mayAttempt('b'), false);
  clock += 75000 - 45000;
  assert.equal(backoff.mayAttempt('b'), true);

  for (const r of [0, 0.1, 0.5, 0.9, 0.999999]) {
    let at = 0;
    const one = createDeliveryBackoff({ deps: { random: () => r }, now: () => at, diagnostic() {}, options: { retryJitter: 0.25 } });
    one.failed('g', 'claude', 'could_not_restart', {});
    let earliest = 0;
    while (!one.mayAttempt('g')) earliest = at += 1000;
    assert.ok(earliest >= 45000 && earliest <= 75000, `r=${r} retried at ${earliest}`);
  }
});

test('a group with a waiting message gets one owner notice per failure streak: the new alert only logs once the backoff alert has gone out', async t => {
  const f = routerFixture(t, { poolSize: 4, readyTimeoutMs: 1000 });
  f.options.launchFailureAlertThreshold = 3;
  f.put('origin');
  let ready = false;
  // Report delivery so a READY session clears the group's retry backoff.
  f.deps.deliverConversation = async (row, live) => ({ delivered: f.db.markDelivered(row.id, { sessionId: live.sessionId }) });
  f.deps.session.launch = async input => {
    f.calls.push(['launch', input]);
    f.put(input.sessionGroup, { ready, runId: input.runId });
  };
  const ownerNotices = () => f.calls.filter(([kind, event]) => kind === 'alert' && (event === 'session_launch_failing_repeatedly' || event === 'delivery_backoff'));
  const repeated = () => f.events.filter(row => row.event === 'session_launch_failing_repeatedly');
  async function attempt(waitMs) {
    const before = launched(f).length;
    f.advance(waitMs); await f.rounds(3);
    assert.equal(launched(f).length, before + 1);
    if (!ready) { f.advance(1000); await f.rounds(3); }
  }
  f.add('a');
  await f.create().initialize();
  await attempt(0);
  assert.equal(ownerNotices().length, 0);
  await attempt(60000);
  assert.deepEqual(ownerNotices().map(([, event]) => event), ['delivery_backoff']);
  await attempt(300000);
  // Third consecutive READY timeout: recorded, but the owner is not told twice.
  assert.equal(repeated().length, 1);
  assert.equal(repeated()[0].failures, 3);
  assert.equal(repeated()[0].owner_notified_by, 'delivery_backoff');
  assert.deepEqual(ownerNotices().map(([, event]) => event), ['delivery_backoff']);
  await attempt(1500000);
  assert.equal(repeated().length, 1, 'once per streak');
  assert.equal(ownerNotices().length, 1);

  // A READY ends the streak; a new streak again yields exactly one notice.
  ready = true;
  await attempt(3600000);
  const live = f.scene.get('a');
  f.scene.delete('a'); f.current.delete('a');
  await f.rounds(1);
  assert.equal(f.db.releaseSlot('a', { runId: live.runId, prior: null }).released, true);
  ready = false;
  f.add('a');
  await attempt(0);
  await attempt(60000);
  await attempt(300000);
  assert.equal(repeated().length, 2);
  assert.deepEqual(ownerNotices().map(([, event]) => event), ['delivery_backoff', 'delivery_backoff']);
});

test('a group with no waiting message (Origin) gets the repeated READY timeout alert once at N, not at N-1', async t => {
  const f = routerFixture(t, { poolSize: 4, readyTimeoutMs: 1000 });
  f.options.launchFailureAlertThreshold = 3;
  notReadyLaunches(f);
  const alerts = () => f.calls.filter(([kind, event]) => kind === 'alert' && event === 'session_launch_failing_repeatedly');
  // Origin starts only when it has work: an unbound control, not a conversation message.
  f.db.insertControl('Role instruction', { sessionGroup: 'origin', appendAckSuffix: false });
  await f.create().initialize();
  const originLaunches = () => launched(f).filter(group => group === 'origin').length;
  for (let i = 0; i < 150 && originLaunches() < 4; i++) {
    const before = originLaunches();
    f.advance(1100); await f.rounds(3);
    if (originLaunches() === 3 && before === 3) continue;
    if (originLaunches() === 2) assert.equal(alerts().length, 0, 'no alert after 2 timeouts');
  }
  assert.ok(originLaunches() >= 4, `origin relaunched ${originLaunches()} times`);
  assert.equal(alerts().length, 1);
  assert.equal(alerts()[0][2].sessionGroup, 'origin');
  assert.equal(alerts()[0][2].failures, 3);
});

test('launches stuck past their READY deadline (stop unconfirmed) stop holding positions: a 4th group and Origin still launch', async t => {
  const f = routerFixture(t, { poolSize: 6, readyTimeoutMs: 1000 });
  f.options.launchConcurrency = 3;
  f.put('origin');
  notReadyLaunches(f);
  const stuck = new Set(['a', 'b', 'c']);
  const stop = f.deps.session.stop;
  // The stop of a stuck session cannot be confirmed; the activation stays.
  f.deps.session.stop = async input => {
    if ([...stuck].some(group => input.tmuxName.endsWith(group))) { f.calls.push(['stop-failed', input]); throw Object.assign(Error('tmux unreachable'), { code: 'TMUX_TIMEOUT' }); }
    return stop(input);
  };
  for (const group of stuck) f.add(group);
  await f.create().initialize();
  await f.rounds(3);
  assert.deepEqual(launched(f).sort(), ['a', 'b', 'c']);
  f.add('d');
  await f.rounds(2);
  assert.deepEqual(launched(f).sort(), ['a', 'b', 'c'], 'd queues while three launches are in flight');
  f.advance(1000); await f.rounds(4);
  assert.ok(f.calls.some(([kind]) => kind === 'stop-failed'), 'stops were attempted and failed');
  assert.ok(f.events.some(row => row.event === 'stop_unconfirmed'));
  assert.ok(f.events.some(row => row.event === 'launch_slot_released_past_deadline'));
  assert.ok(launched(f).includes('d'), `d launches once the stuck ones are past their deadline; launched=${launched(f)}`);
  // Origin also restarts while the three stuck activations remain.
  f.scene.delete('origin'); f.current.delete('origin');
  await f.rounds(2); // the router observes Origin absent before work for it arrives
  f.db.insertControl('Role instruction', { sessionGroup: 'origin', appendAckSuffix: false });
  for (let i = 0; i < 20 && !launched(f).includes("origin"); i++) { f.advance(1000); await f.rounds(3); }
  assert.ok(launched(f).includes('origin'), `origin relaunches; launched=${launched(f)}`);
  assert.deepEqual([...f.router.state.activations.keys()].filter(group => stuck.has(group)).sort(), ['a', 'b', 'c'], 'the stuck activations are still there');
});
