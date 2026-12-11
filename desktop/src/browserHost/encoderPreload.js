'use strict'

// The encoder page's one way in (video.js): main hands it a port, which goes
// on to the page's own world. The page loads nothing but its own files.
const { ipcRenderer } = require('electron')

ipcRenderer.once('browser-video:port', (event) => {
  window.postMessage('langalpha-video-port', '*', event.ports)
})
