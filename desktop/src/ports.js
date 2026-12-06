'use strict'

const net = require('node:net')

// Loopback ports, for the bundled stack and the browser host alike. Kept out of
// stack/, which the hosted edition does not ship.

/** Does anything accept a TCP connection there. */
function canConnect(port, host = '127.0.0.1', timeoutMs = 1000) {
  return new Promise((resolve) => {
    const socket = net.connect({ port, host })
    const finish = (ok) => { socket.destroy(); resolve(ok) }
    socket.setTimeout(timeoutMs, () => finish(false))
    socket.once('connect', () => finish(true))
    socket.once('error', () => finish(false))
  })
}

/** A port free right now, from the OS. Whoever uses it still has to survive losing the race for it. */
function freePort(host = '127.0.0.1') {
  return new Promise((resolve, reject) => {
    const server = net.createServer()
    server.once('error', reject)
    server.listen(0, host, () => {
      const { port } = server.address()
      server.close(() => resolve(port))
    })
  })
}

function canBind(port, host = '127.0.0.1') {
  return new Promise((resolve) => {
    const server = net.createServer()
    server.once('error', () => resolve(false))
    server.listen(port, host, () => server.close(() => resolve(true)))
  })
}

module.exports = { canConnect, freePort, canBind }
