/** Bounds how many fresh-session launches run their startup chain at once.
 * A ticket is taken before the activation exists, so a queued group's wait
 * never counts against its READY deadline. Once attached to an activation, the
 * ticket is held until that activation is READY or no longer owns its group;
 * pump() reconciles holders against the activation map, so a path that drops
 * an activation without calling release cannot leak a launch position. */
export function createLaunchGate({ state, options, diagnostic, now }) {
  const holders = new Set();
  const queue = [];
  let listeners = [];
  let stopped = false;
  const limit = () => options.launchConcurrency;

  function holding(ticket) {
    if (ticket.released) return false;
    const activation = ticket.activation;
    if (!activation) return true;
    if (state.activations.get(activation.group) !== activation || activation.launchReady) return false;
    // Past its READY deadline a launch stops holding a position even when its
    // stop cannot be confirmed (or its launch call never returns); otherwise a
    // few stuck sessions would block every launch, Origin included.
    const pastDeadline = activation.pastDeadline
      || (!activation.launchSettled && now() - activation.startedAt >= options.readyTimeoutMs);
    if (pastDeadline) {
      diagnostic('launch_slot_released_past_deadline', { session_group: activation.group, runId: activation.runId,
        launch_settled: activation.launchSettled === true });
      return false;
    }
    return true;
  }
  function pump() {
    for (const ticket of holders) if (!holding(ticket)) { ticket.released = true; holders.delete(ticket); }
    while (!stopped && queue.length && holders.size < limit()) {
      const ticket = queue.shift();
      holders.add(ticket);
      ticket.granted = true;
      diagnostic('launch_slot_granted', { session_group: ticket.group, wait_ms: Math.max(0, now() - ticket.queuedAt),
        in_flight: holders.size, launch_limit: limit() });
      ticket.resolve(ticket);
    }
  }
  /** Resolves to a ticket; `granted` is false only when the gate stopped. */
  function acquire(group) {
    const ticket = { group, granted: false, waited: false, released: false, activation: null, queuedAt: now() };
    if (stopped) return Promise.resolve(ticket);
    pump();
    if (!queue.length && holders.size < limit()) { holders.add(ticket); ticket.granted = true; return Promise.resolve(ticket); }
    ticket.waited = true;
    diagnostic('launch_queued', { session_group: group, queue_position: queue.length + 1, in_flight: holders.size, launch_limit: limit() });
    const waiting = new Promise(resolve => { ticket.resolve = resolve; queue.push(ticket); });
    for (const listener of listeners.splice(0)) listener();
    return waiting;
  }
  /** Transfer the launch position to the activation that now owns the launch. */
  function attach(ticket, activation) { if (ticket?.granted && !ticket.released) ticket.activation = activation; }
  /** Release a ticket that did not become (or is no longer) an in-flight launch. */
  function release(ticket) {
    if (!ticket || ticket.released) return;
    ticket.released = true;
    holders.delete(ticket);
    pump();
  }
  function stop() {
    stopped = true;
    for (const ticket of queue.splice(0)) { ticket.released = true; ticket.resolve(ticket); }
    for (const listener of listeners.splice(0)) listener();
  }
  /** Resolves when another group starts waiting for a launch position. */
  function nextQueued() { return new Promise(resolve => listeners.push(resolve)); }
  return { acquire, attach, release, pump, stop, nextQueued, queuedGroups: () => queue.map(ticket => ticket.group),
    get inFlight() { return holders.size; }, get queued() { return queue.length; } };
}
