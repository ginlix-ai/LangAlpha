// Prepended to the bundle by build.mjs, so it runs before any of the CLI's own
// code. Keep it ES5 and free of imports: it has to parse and run on a Node far
// older than the floor, which is the case it exists for.
// The CLI runs on Node 20 or newer. Node 22.20 and 24.5 are the first releases
// of their lines with OpenSSL 3.5, whose default TLS 1.3 groups include the
// hybrid post-quantum X25519MLKEM768; an older Node works, without it.
// The floor is `engines` in package.json (a test checks).
var laNodeProblem = function (version) {
  var m = /^v?(\d+)/.exec(version);
  var major = m ? Number(m[1]) : 0;
  return major >= 20
    ? ""
    : laProgram + " needs Node.js 20 or newer (this is v" +
        version.replace(/^v/, "") +
        "). Install a current Node.js LTS: https://nodejs.org";
};
var laNodeNote = function (version) {
  var m = /^v?(\d+)\.(\d+)/.exec(version);
  var major = m ? Number(m[1]) : 0;
  var minor = m ? Number(m[2]) : 0;
  var pq = major === 22 ? minor >= 20 : major === 24 ? minor >= 5 : major > 24;
  return pq
    ? ""
    : "Node.js " +
        version.replace(/^v/, "") +
        " lacks post-quantum TLS key exchange. 22.20 or newer in the 22 line, or 24.5 or newer, adds it.";
};
(function () {
  var problem = laNodeProblem(process.versions.node);
  if (problem) {
    process.stderr.write(problem + "\n");
    process.exit(1);
    return;
  }
  var note = laNodeNote(process.versions.node);
  if (note && process.stderr.isTTY) process.stderr.write(note + "\n");
})();
