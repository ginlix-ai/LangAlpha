import tls from "node:tls";
import { afterEach, describe, expect, it } from "vitest";
import { preferPostQuantumTls, TLS_GROUPS } from "../src/tls.js";

const original = tls.DEFAULT_ECDH_CURVE;

afterEach(() => {
  tls.DEFAULT_ECDH_CURVE = original;
});

describe("post-quantum TLS", () => {
  it("offers the hybrid first under Electron, whose BoringSSL does not by default", () => {
    preferPostQuantumTls({ ...process.versions, electron: "43.4.0" });
    expect(tls.DEFAULT_ECDH_CURVE).toBe(TLS_GROUPS);
    expect(TLS_GROUPS.split(":")[0]).toBe("X25519MLKEM768");
  });

  it("leaves Node's own default alone, which already leads with it", () => {
    const versions = { ...process.versions };
    delete versions.electron;
    preferPostQuantumTls(versions);
    expect(tls.DEFAULT_ECDH_CURVE).toBe(original);
  });

  // An older Node never sets the group (only Electron's does), and its OpenSSL does not know it.
  const knowsGroup = process.versions.openssl.split(".").slice(0, 2).join(".") >= "3.5";
  it.skipIf(!knowsGroup)("names only groups this Node's TLS knows", () => {
    expect(() => tls.createSecureContext({ ecdhCurve: TLS_GROUPS })).not.toThrow();
  });
});
