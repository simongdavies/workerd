// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

import assert from 'node:assert/strict';

export const transferReentanglesAndPreservesIdentity = {
  async test() {
    const transport = new MessageChannel();
    const payload = new MessageChannel();
    const { promise, resolve } = Promise.withResolvers();
    transport.port2.onmessage = resolve;
    payload.port1.postMessage('queued before transfer');

    const bytes = new Uint8Array([0, 42, 255]);
    const data = {
      port: payload.port2,
      ports: new Map([['port', payload.port2]]),
      bytes,
    };
    data.self = data;
    transport.port1.postMessage(data, [payload.port2, bytes.buffer]);
    assert.equal(bytes.byteLength, 0);

    const event = await promise;
    const transferred = event.ports[0];
    assert.notEqual(transferred, payload.port2);
    assert.equal(event.data.port, transferred);
    assert.equal(event.data.ports.get('port'), transferred);
    assert.equal(event.data.self, event.data);
    assert.deepEqual([...event.data.bytes], [0, 42, 255]);
    assert.equal(event.source, null);
    assert.equal(event.isTrusted, true);
    assert.equal(event.ports, event.ports);
    assert(Object.isFrozen(event.ports));

    const incoming = Promise.withResolvers();
    transferred.onmessage = (message) => incoming.resolve(message.data);
    assert.equal(await incoming.promise, 'queued before transfer');

    const reply = Promise.withResolvers();
    payload.port1.onmessage = (message) => reply.resolve(message.data);
    payload.port2.postMessage('detached');
    transferred.postMessage('reply from transferred port');
    assert.equal(await reply.promise, 'reply from transferred port');
  },
};

export const failedCloneLeavesPortsAndBuffersAttached = {
  async test() {
    const transport = new MessageChannel();
    const payload = new MessageChannel();
    const other = new MessageChannel();
    const buffer = new ArrayBuffer(4);
    assert.throws(() => transport.port1.postMessage(payload.port2), {
      name: 'DataCloneError',
    });
    assert.throws(
      () => transport.port1.postMessage(null, [payload.port2, payload.port2]),
      { name: 'DataCloneError' }
    );
    assert.throws(
      () => transport.port1.postMessage(() => {}, [payload.port2, buffer]),
      { name: 'DataCloneError' }
    );
    assert.throws(
      () => transport.port1.postMessage({
          get reentrantClose() {
            other.port2.close();
            return 42;
          },
        }, [payload.port2, other.port2, buffer]),
      { name: 'DataCloneError' }
    );
    assert.equal(buffer.byteLength, 4);
    const { promise, resolve } = Promise.withResolvers();
    payload.port1.onmessage = (event) => resolve(event.data);
    payload.port2.postMessage('still attached');
    assert.equal(await promise, 'still attached');
  },
};

export const queueRequiresStartAndCloseNotifiesOnlyThePeer = {
  async test() {
    const { port1, port2 } = new MessageChannel();
    const messages = [];
    port2.addEventListener('message', (event) => {
      messages.push(event.data);
    }, { once: true });
    port1.postMessage('first');
    await scheduler.wait(1);
    assert.deepEqual(messages, []);
    port2.start();
    await scheduler.wait(1);
    assert.deepEqual(messages, ['first']);
    port1.postMessage('consumed without a listener');
    await scheduler.wait(1);
    port2.addEventListener('message', (event) => {
      messages.push(event.data);
    });
    port1.postMessage('last');
    await scheduler.wait(1);
    assert.deepEqual(messages, ['first', 'last']);

    const closed = [];
    port1.addEventListener('close', () => { closed.push('local'); });
    port2.addEventListener('close', () => { closed.push('peer'); });
    port1.close();
    assert.deepEqual(closed, ['peer']);
  },
};

export const globalErrorHandlerKeepsItsPositionAndCanCancel = {
  test() {
    assert.equal(globalThis.onerror, null);
    const order = [];
    const error = new Error('test report');
    const before = () => { order.push('before'); };
    let observed;
    const after = (event) => {
      order.push('after');
      observed = event;
    };
    addEventListener('error', before);
    globalThis.onerror = () => order.push('replaced');
    addEventListener('error', after);
    let args;
    const replacement = function (...values) {
      order.push('attribute');
      args = [this, ...values];
      return true;
    };
    globalThis.onerror = replacement;
    try {
      assert.equal(globalThis.onerror, replacement);
      reportError(error);
      assert.deepEqual(order, ['before', 'attribute', 'after']);
      assert.deepEqual(args, [globalThis, observed.message, observed.filename,
        observed.lineno, observed.colno, error]);
      assert.equal(observed.isTrusted, true);
      assert.equal(observed.defaultPrevented, true);
    } finally {
      globalThis.onerror = null;
      removeEventListener('error', before);
      removeEventListener('error', after);
    }
  },
};

export const rejectionHandlersReceiveBothEvents = {
  async test() {
    assert.equal(globalThis.onunhandledrejection, null);
    assert.equal(globalThis.onrejectionhandled, null);
    const unhandled = Promise.withResolvers();
    const handled = Promise.withResolvers();
    globalThis.onunhandledrejection = function (event) {
      event.preventDefault();
      unhandled.resolve([this, event]);
    };
    globalThis.onrejectionhandled = handled.resolve;
    try {
      const rejected = Promise.reject('unhandled');
      const [receiver, event] = await unhandled.promise;
      assert.equal(receiver, globalThis);
      assert.equal(event.promise, rejected);
      assert.equal(event.reason, 'unhandled');
      assert.equal(event.cancelable, true);
      assert.equal(event.defaultPrevented, true);
      await rejected.catch(() => {});
      const handledEvent = await handled.promise;
      assert.equal(handledEvent.promise, rejected);
      assert.equal(handledEvent.cancelable, false);
    } finally {
      globalThis.onunhandledrejection = null;
      globalThis.onrejectionhandled = null;
    }
  },
};
