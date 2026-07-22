"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const test = require("node:test");
const vm = require("node:vm");

const trackerSource = fs.readFileSync(
  require.resolve("./tinyanalytics-v0.autotrack.js"),
  "utf8"
);

function readLong(bytes, state) {
  let encoded = 0n;
  let shift = 0n;
  while (true) {
    const byte = BigInt(bytes[state.offset]);
    state.offset += 1;
    encoded |= (byte & 0x7fn) << shift;
    if ((byte & 0x80n) === 0n) {
      return Number((encoded >> 1n) ^ -(encoded & 1n));
    }
    shift += 7n;
  }
}

function readString(bytes, state) {
  const length = readLong(bytes, state);
  const value = new TextDecoder().decode(bytes.slice(state.offset, state.offset + length));
  state.offset += length;
  return value;
}

function readId(bytes, state) {
  const value = bytes.slice(state.offset, state.offset + 16);
  state.offset += 16;
  return value;
}

function response(status) {
  return { ok: status >= 200 && status < 300, status };
}

async function settle() {
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) => setImmediate(resolve));
}

function loadTracker(fetchResponses = []) {
  const requests = [];
  const listeners = new Map();
  const storage = new Map();
  const location = {
    origin: "https://site.example",
    pathname: "/landing",
    search: "?utm_source=test",
    hash: "#top",
  };
  const history = {
    pushState(_state, _unused, path) {
      location.pathname = path;
      location.search = "";
      location.hash = "";
    },
    replaceState(_state, _unused, path) {
      location.pathname = path;
      location.search = "";
      location.hash = "";
    },
  };
  const window = {
    location,
    screen: { width: 1440, height: 900 },
    addEventListener(name, listener) {
      listeners.set(name, listener);
    },
  };
  const document = {
    currentScript: null,
    readyState: "complete",
    referrer: "https://referrer.example/start",
    visibilityState: "visible",
    querySelector() {
      return null;
    },
    addEventListener(name, listener) {
      listeners.set(name, listener);
    },
  };
  let randomByte = 1;
  const context = {
    BigInt,
    Date,
    Intl,
    Number,
    TextEncoder,
    Uint8Array,
    clearInterval() {},
    console,
    crypto: {
      getRandomValues(bytes) {
        bytes.fill(randomByte);
        randomByte += 1;
        return bytes;
      },
    },
    document,
    fetch(url, options) {
      requests.push({ url, body: new Uint8Array(options.body) });
      return Promise.resolve(fetchResponses.shift() || response(201));
    },
    history,
    localStorage: {
      getItem(key) {
        return storage.get(key) || null;
      },
      setItem(key, value) {
        storage.set(key, value);
      },
    },
    navigator: {
      language: "en-AU",
      sendBeacon: null,
      userAgent: "TinyBrowser/1.0",
    },
    setInterval() {
      return 1;
    },
    window,
  };
  window.window = window;
  vm.runInNewContext(trackerSource, context);
  return { history, requests };
}

test("session creation contains the initial page and navigation dimensions", async () => {
  const { history, requests } = loadTracker();
  await settle();

  assert.equal(requests.length, 1);
  assert.match(requests[0].url, /\/sessions$/);
  const create = requests[0].body;
  const state = { offset: 0 };
  assert.ok(readLong(create, state) > 0);
  assert.equal(readLong(create, state), 1);
  readId(create, state);
  readId(create, state);
  assert.equal(readString(create, state), "/landing?utm_source=test#top");
  assert.equal(readString(create, state), "https://referrer.example/start");
  assert.equal(readString(create, state), "TinyBrowser/1.0");
  assert.equal(readString(create, state), "en-AU");
  assert.equal(readString(create, state), Intl.DateTimeFormat().resolvedOptions().timeZone);
  assert.equal(readLong(create, state), 1440);
  assert.equal(readLong(create, state), 900);
  assert.equal(state.offset, create.length);

  history.pushState(null, "", "/pricing");
  await settle();
  assert.equal(requests.length, 2);
  assert.match(requests[1].url, /\/events$/);
  const page = requests[1].body;
  state.offset = 0;
  assert.ok(readLong(page, state) > 0);
  assert.equal(readLong(page, state), 3);
  assert.equal(readString(page, state), "/pricing");
  assert.equal(state.offset, page.length);
});

test("an expired session is recreated without replaying the page view", async () => {
  const { history, requests } = loadTracker([response(201), response(404), response(201)]);
  await settle();
  history.pushState(null, "", "/pricing");
  await settle();

  assert.equal(requests.length, 3);
  assert.match(requests[0].url, /\/sessions$/);
  assert.match(requests[1].url, /\/events$/);
  assert.match(requests[2].url, /\/sessions$/);
});
