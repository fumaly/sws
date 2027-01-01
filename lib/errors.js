'use strict';

/** Base class for errors emitted by `speedywebsockets`. Mirrors `ws`. */
class WebSocketError extends Error {
  constructor(message, code) {
    super(message);
    this.code = code;
    Error.captureStackTrace(this, this.constructor);
  }
}

module.exports = {
  WebSocketError,
};
