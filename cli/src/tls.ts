import tls from "node:tls";

// The TLS key exchange groups the CLI offers, the post-quantum hybrid
// (X25519MLKEM768, ML-KEM from FIPS 203) first.
export const TLS_GROUPS = "X25519MLKEM768:X25519:P-256:P-384";

/**
 * Has every TLS connection the CLI makes offer the hybrid group first. Node's
 * own builds (22.20 and 24.5 on, with OpenSSL 3.5) do by default; the Node
 * inside Electron, which the desktop app runs the CLI with, is built on
 * BoringSSL, which has the group but offers it only when asked.
 */
export function preferPostQuantumTls(
  versions: NodeJS.ProcessVersions = process.versions,
): void {
  if (versions.electron) tls.DEFAULT_ECDH_CURVE = TLS_GROUPS;
}
